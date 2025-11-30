/*
 Cross-platform (Linux + Windows) single-file example:
 - Minimal MQTT 3.1.1 client with raw sockets (CONNECT / SUBSCRIBE / PUBLISH QoS0)
 - Crow HTTP server
 - Routes:
      POST /publish    { "topic":"...", "payload":"..." }
      GET  /messages?limit=50
      GET  /status
 - Passes crow::SimpleApp& between threads
 - Fully corrected JSON list handling for Crow
*/
#include "crow.h"
#include <iostream>
#include <string>
#include <thread>
#include <vector>
#include <mutex>
#include <atomic>
#include <chrono>
#include <queue>
#include <condition_variable>
#include <cstring>

#if defined(_WIN32)
#define _WINSOCK_DEPRECATED_NO_WARNINGS
#include <winsock2.h>
#include <ws2tcpip.h>
#pragma comment(lib,"Ws2_32.lib")
using sock_t = SOCKET;
#define SOCK_INVALID INVALID_SOCKET
#define SOCK_CLOSE(s) closesocket(s)
#define SOCK_ERRNO WSAGetLastError()
#else
#include <sys/socket.h>
#include <arpa/inet.h>
#include <unistd.h>
using sock_t = int;
#define SOCK_INVALID (-1)
#define SOCK_CLOSE(s) close(s)
#define SOCK_ERRNO errno
#endif



/* =============== MQTT PACKET HELPERS =============== */

static void mqtt_write_u16(std::vector<uint8_t>& b, uint16_t v) {
    b.push_back((v >> 8) & 0xFF);
    b.push_back(v & 0xFF);
}

static void mqtt_write_str(std::vector<uint8_t>& b, const std::string& s) {
    mqtt_write_u16(b, (uint16_t)s.size());
    b.insert(b.end(), s.begin(), s.end());
}

static void mqtt_encode_rem_len(std::vector<uint8_t>& out, int len) {
    do {
        uint8_t c = len % 128;
        len /= 128;
        if (len > 0) c |= 0x80;
        out.push_back(c);
    } while (len > 0);
}


/* ================= SIMPLE MQTT SOCKET CLIENT ================= */

class SimpleMQTT {
public:
    std::string host;
    int port;
    sock_t sock;
    std::atomic<bool> running;

    std::vector<std::pair<std::string, std::string>> store;
    std::mutex mstore;

    std::thread reader;

    SimpleMQTT(const std::string& h, int p)
        : host(h), port(p), sock(SOCK_INVALID), running(false) {}

    bool platform_init() {
#if defined(_WIN32)
        WSADATA wsa;
        if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
            std::cerr << "WSAStartup failed\n";
            return false;
        }
#endif
        return true;
    }

    void platform_cleanup() {
#if defined(_WIN32)
        WSACleanup();
#endif
    }

    bool connect_broker(int timeout_seconds = 5) {
        platform_init();

        sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        if (sock == SOCK_INVALID) {
            std::cerr << "socket() failed\n";
            return false;
        }

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        inet_pton(AF_INET, host.c_str(), &addr.sin_addr);

        if (connect(sock, (sockaddr*)&addr, sizeof(addr)) < 0) {
            std::cerr << "connect() failed\n";
            SOCK_CLOSE(sock);
            sock = SOCK_INVALID;
            return false;
        }

        return send_connect();
    }

    bool send_all(const uint8_t* data, size_t len) {
        size_t sent = 0;
        while (sent < len) {
            int n = send(sock, (const char*)data + sent, (int)(len - sent), 0);
            if (n <= 0) return false;
            sent += n;
        }
        return true;
    }

    bool recv_exact(uint8_t* buf, size_t len) {
        size_t got = 0;
        while (got < len) {
            int n = recv(sock, (char*)buf + got, (int)(len - got), 0);
            if (n <= 0) return false;
            got += n;
        }
        return true;
    }

    bool send_connect() {
        std::string cid = "cpp_socket_client";

        std::vector<uint8_t> vh;
        mqtt_write_str(vh, "MQTT");
        vh.push_back(4);      // protocol 3.1.1
        vh.push_back(2);      // clean session
        vh.push_back(0); vh.push_back(60); // keep-alive 60s

        std::vector<uint8_t> payload;
        mqtt_write_str(payload, cid);

        std::vector<uint8_t> pkt;
        pkt.push_back(0x10);
        std::vector<uint8_t> rem;
        mqtt_encode_rem_len(rem, (int)(vh.size() + payload.size()));
        pkt.insert(pkt.end(), rem.begin(), rem.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());

        if (!send_all(pkt.data(), pkt.size())) return false;

        uint8_t h;
        if (!recv_exact(&h, 1)) return false;
        if (h != 0x20) return false;

        uint8_t rl;
        if (!recv_exact(&rl, 1)) return false;

        uint8_t rest[2];
        if (!recv_exact(rest, 2)) return false;
        if (rest[1] != 0) {
            std::cerr << "CONNACK error\n";
            return false;
        }
        return true;
    }

    bool subscribe_topic(const std::string& topic) {
        static uint16_t pid = 1;

        std::vector<uint8_t> vh;
        mqtt_write_u16(vh, pid++);

        std::vector<uint8_t> payload;
        mqtt_write_str(payload, topic);
        payload.push_back(0);

        std::vector<uint8_t> pkt;
        pkt.push_back(0x82);

        std::vector<uint8_t> rem;
        mqtt_encode_rem_len(rem, (int)(vh.size() + payload.size()));

        pkt.insert(pkt.end(), rem.begin(), rem.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());

        return send_all(pkt.data(), pkt.size());
    }

    bool publish(const std::string& topic, const std::string& msg) {
        std::vector<uint8_t> vh;
        mqtt_write_str(vh, topic);

        std::vector<uint8_t> payload(msg.begin(), msg.end());

        std::vector<uint8_t> pkt;
        pkt.push_back(0x30);

        std::vector<uint8_t> rem;
        mqtt_encode_rem_len(rem, (int)(vh.size() + payload.size()));

        pkt.insert(pkt.end(), rem.begin(), rem.end());
        pkt.insert(pkt.end(), vh.begin(), vh.end());
        pkt.insert(pkt.end(), payload.begin(), payload.end());

        return send_all(pkt.data(), pkt.size());
    }

    void start_reader() {
        running = true;
        reader = std::thread([this]() { read_loop(); });
    }

    void read_loop() {
        while (running) {
            uint8_t h;
            if (!recv_exact(&h, 1)) break;

            int rem_len = 0, mult = 1;
            while (true) {
                uint8_t c;
                if (!recv_exact(&c, 1)) return;
                rem_len += (c & 127) * mult;
                if ((c & 128) == 0) break;
                mult *= 128;
            }

            std::vector<uint8_t> data(rem_len);
            if (rem_len > 0 && !recv_exact(data.data(), rem_len)) break;

            if ((h & 0xF0) == 0x30) { // PUBLISH
                int pos = 0;
                uint16_t tlen = (data[pos] << 8) | data[pos + 1];
                pos += 2;

                std::string topic((char*)data.data() + pos, tlen);
                pos += tlen;

                std::string payload;
                if (pos < rem_len)
                    payload.assign((char*)data.data() + pos, rem_len - pos);

                std::lock_guard<std::mutex> lk(mstore);
                store.emplace_back(topic, payload);
                if (store.size() > 1000)
                    store.erase(store.begin(), store.begin() + 200);
            }
        }
        running = false;
    }

    void stop() {
        running = false;
        if (sock != SOCK_INVALID) {
            uint8_t d[2] = { 0xE0, 0x00 };
            send(sock, (char*)d, 2, 0);
            SOCK_CLOSE(sock);
        }
        if (reader.joinable()) reader.join();
        platform_cleanup();
    }
};


/* ========= GLOBAL MQTT POINTER (shared by all routes) ========= */

SimpleMQTT* g_mqtt = nullptr;


/* ====================== ROUTES SETUP ====================== */

void setup_routes(crow::SimpleApp& app)
{
    /* ----------- POST /publish ----------- */

    CROW_ROUTE(app, "/publish").methods("POST"_method)
        ([](const crow::request& req) {
        auto j = crow::json::load(req.body);
        if (!j || !j.has("topic") || !j.has("payload"))
            return crow::response(400, "need topic & payload");

        if (!g_mqtt || !g_mqtt->running)
            return crow::response(500, "mqtt not connected");

        bool ok = g_mqtt->publish(j["topic"].s(), j["payload"].s());
        return crow::response(ok ? 200 : 500);
            });


    /* ----------- GET /messages?limit=50 ----------- */

    /* ----------- POST /sendmessage ----------- */

    CROW_ROUTE(app, "/sendmessage").methods("POST"_method)
        ([](const crow::request& req) {

        auto j = crow::json::load(req.body);
        if (!j) return crow::response(400, "invalid json");


        // -------- extract optional fields --------
        std::string topic = j.has("topic") ? j["topic"].s() : std::string("");
        std::string idcode = j.has("IDCodeAppariel") ? j["IDCodeAppariel"].s() : std::string("");
        std::string idclient = j.has("IDClient") ? j["IDClient"].s() : std::string("");
        std::string arg = j.has("arg") ? j["arg"].s() : std::string("") ;
        std::string partition = j.has("IDPARTITION") ? j["IDPARTITION"].s() : std::string("");

        if (topic.empty())
            return crow::response(400, "missing topic");

        if (!g_mqtt || !g_mqtt->running)
            return crow::response(500, "mqtt not connected");

        // --------- Build JSON payload to publish ---------
        crow::json::wvalue payload;
        payload["IDCodeAppariel"] = idcode;
        payload["IDClient"] = idclient;
        payload["arg"] = arg;
        payload["IDPARTITION"] = partition;
        payload["timestamp"] = (int)time(nullptr);

        std::string json_payload = payload.dump();

        // ---------- Publish ----------
        bool ok = g_mqtt->publish(topic, json_payload);

        crow::json::wvalue out;
        out["published"] = ok;
        out["topic"] = topic;
        out["payload"] = json_payload;

        return crow::response(out);
            });





    /* ----------- GET /status ----------- */

    CROW_ROUTE(app, "/status")
        ([] {
        crow::json::wvalue s;
        s["connected"] = (g_mqtt && g_mqtt->running);
        return crow::response(s);
            });
}


/* ======================= THREAD FUNCTIONS ======================= */

void maineqmxv2(crow::SimpleApp& app)
{
    g_mqtt = new SimpleMQTT("127.0.0.1", 1883);

    if (!g_mqtt->connect_broker()) {
        std::cerr << "MQTT connect failed\n";
        return;
    }

    g_mqtt->subscribe_topic("test/socket");
    g_mqtt->start_reader();
}

void run_webv2(crow::SimpleApp& app)
{
    std::cout << "Starting Crow on http://0.0.0.0:18080\n";
    app.port(18080).multithreaded().run();
}


/* ======================= YOUR MAINAPP ======================= */

int mainappv2()
{
    crow::SimpleApp app;

    setup_routes(app);

    std::thread tw(maineqmxv2, std::ref(app));

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    run_webv2(app);

    tw.join();

    if (g_mqtt) {
        g_mqtt->stop();
        delete g_mqtt;
    }

    return 0;
}


