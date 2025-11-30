#pragma once

#include "crow.h"
#include "AsyncTaskManager.h"
#include <iostream>
#include <fstream>
#include <sstream>
#include <thread>
#include <mutex>
#include <queue>
#include <condition_variable>
#include <atomic>
#include <vector>
#include <map>
#include <algorithm>
#include <chrono>
#include <deque>
#include <cctype>
#include <cstring>
#include <sys/types.h>
#include "Processcmd.h"
#include "AppSql10.h"
#define LOGLOG_FILE "eqmx_logv2.txt"
#include  <ctime>
#if defined(_WIN32)
#include <winsock2.h>
#include <ws2tcpip.h>
typedef SOCKET socket_t;
#define close_socket closesocket
#pragma comment(lib, "Ws2_32.lib")
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
typedef int socket_t;
#define INVALID_SOCKET (-1)
#define close_socket close
#endif
//#include "AppSQlversion1.h"
// -----------------------------
// Simple Process Command Handler
// -----------------------------
// Replace with the real implementation or include Processcmd.h instead.

#include "../include/routes/system.h"
#include "../include/routes/partition.h"
#include "../include/routes/zone.h"
#include "../include/routes/device.h"
#include "../include/models/cmd.h"
#include "Processcmd.h"
#include "commandes.h"

// -----------------------------
// Globals & Structures
// -----------------------------

std::mutex qmtxv2;


DEV_CMD *cmd {} ; 



void comandeprocess_(int code) {
    // Example behaviours by code:
    // 1000 -> do A; 2000 -> do B; fallback -> log only
    if (code == 0) {
        // nothing
        std::cout << "[PROC] comandeprocess(0) no-op\n";
    }
    else {
        std::cout << "[PROC] comandeprocess(" << code << ") called\n";
        // Insert your real execution logic here (system calls, device control, etc)
    }
}

// -----------------------------
// Globals & Structures
// -----------------------------
std::queue<std::string> senderQueue;
std::mutex qmtx;
std::condition_variable qcv;
std::atomic<bool> running(true);
std::deque<std::string> messagesweb;
std::mutex msg_mutex_v;


// logging
std::mutex logmtx;
std::deque<std::string> logBuffer;
const size_t LOG_BUFFER_MAX = 400;
const std::string LOG_FILE = "eqmx_log.txt";

// Helper function to read last N lines of a file
std::vector<std::string> read_last_n_lines(const std::string& filename, int n = 10) {
    std::deque<std::string> lines;
    std::ifstream infile(filename);
    if (!infile.is_open()) return {};

    std::string line;
    while (std::getline(infile, line)) {
        lines.push_back(line);
        if ((int)lines.size() > n)
            lines.pop_front();
    }
    return std::vector<std::string>(lines.begin(), lines.end());
}

// track connected clients (receiver)
std::mutex clients_mtx;
std::vector<std::string> connected_clients; // peer strings
void append_log_v2(const std::string& msg, const std::string _msgIDclient) {
    std::ofstream of_("eqmx_logv2.txt", std::ios::app);
    if (of_.is_open())
        of_ << "[" << std::chrono::system_clock::to_time_t(std::chrono::system_clock::now())
        << "] " << msg << "\n";
    logBuffer.push_back(std::move(msg + "  "  + _msgIDclient));
    
    of_.close();
}
// config structure
struct Config {
    std::string broker = "163.172.99.182";
    int broker_port = 1886;
    std::string client_id = "eqmx_default_client";
    std::string topic_prefix = "device";
    int web_port = 18080;
    std::string sender_user = "salt_apkmobile";
    std::string sender_login = "aP5kMob$$ile";
    std::string receiver_user = "sdkf1";
    std::string receiver_login = "SdkF1sdkf1";
} conf;

// Build a small JSON payload using crow's wvalue
std::string mapToJsonString(const std::map<std::string, std::string>& m) {
    crow::json::wvalue w;
    for (auto& p : m) w[p.first] = p.second;
    std::ostringstream os; os << w.dump();
    return os.str();
}
// --- Data structures ---
struct Message {
    std::string id;
    std::string status;
    std::string command;
    std::string username;
    std::string login;
};

struct Outgoing {
    std::string topic;
    std::string payload;
};

std::queue<Message> senderQueuev2;         // posted by web (sender) -> mqtt publisher
std::queue<Outgoing> mqttOutQueue;      // messages sent to broker
std::queue<Message> receiverExecQueue;  // messages delivered to receiver (after mqtt publish)
std::mutex mtx;
Message lastReceived;
std::mutex lastReceivedMtx;
std::condition_variable  cv_mqtt_to_receiver;
std::condition_variable cv_sender_to_mqtt;
// receiver thread: waits until mqtt publishes a message then executes it
void receiver_thread() {
    while (running) {
        Message msg;
        {
            std::unique_lock<std::mutex> lock(mtx);
            cv_mqtt_to_receiver.wait_for(lock, std::chrono::milliseconds(300),
                [] { return !receiverExecQueue.empty() || !running; });
            if (!running) break;
            if (receiverExecQueue.empty()) continue;
            msg = receiverExecQueue.front();
            receiverExecQueue.pop();
        }

        // simulate "execute" only after last mqtt publish occurred for this msg
        // (we are notified only after publish above)
        std::cout << "[RECEIVER] Executing command for id=" << msg.id << " cmd=" << msg.command << "\n";

        // simulate work:
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        // update lastReceived for UI
        {
            std::lock_guard<std::mutex> lk(lastReceivedMtx);
            lastReceived = msg;
        }

        // Prepare a response message to publish by send_receiver_thread
        {
            std::lock_guard<std::mutex> lk(mtx);
            // pack into mqttOutQueue with topic "device/<id>/resp"
            std::map<std::string, std::string> resp;
            resp["id"] = msg.id;
            resp["status"] = msg.status;
            resp["command"] = msg.command;
            resp["execute"] = "true";
            std::string respJson = mapToJsonString(resp);
            Outgoing o; o.topic = "device/" + msg.id + "/resp"; o.payload = respJson;
            mqttOutQueue.push(o);
        }
        // notify any thread that sends receiver responses
        cv_sender_to_mqtt.notify_one();
    }
    std::cout << "[RECEIVER] stopped\n";
}
// -----------------------------
// Utilities
// -----------------------------
static inline std::string trim(const std::string& s) {
    size_t a = s.find_first_not_of(" \t\r\n");
    if (a == std::string::npos) return "";
    size_t b = s.find_last_not_of(" \t\r\n");
    return s.substr(a, b - a + 1);
}

static inline std::vector<std::string> split_tokens(const std::string& s, char delim = ' ') {
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string token;
    while (std::getline(ss, token, delim)) out.push_back(token);
    return out;
}

void append_log(const std::string& line) {
    std::lock_guard<std::mutex> lk(logmtx);
    std::ostringstream os;
    tm tt;
    auto t = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

    os << std::time(&t) << "\n";// std::put_time(std::asctime(&tt), "%Y-%m-%d %H:%M:%S") << " " << line;
    std::string s = os.str();
    if (logBuffer.size() >= LOG_BUFFER_MAX) logBuffer.pop_front();
    logBuffer.push_back(s);
    // append persistently
    std::ofstream out(LOG_FILE, std::ios::app);
    if (out.is_open()) out << s << "\n";
    std::cout << s << std::endl;
}

// -----------------------------
// INI parser (reads config.ini or CONF.txt)
// -----------------------------
bool read_config_ini(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) return false;
    std::string line, section;
    while (std::getline(f, line)) {
        line = trim(line);
        if (line.empty() || line[0] == '#') continue;
        if (line.size() > 1 && line.front() == '[' && line.back() == ']') {
            section = line.substr(1, line.size() - 2);
            std::transform(section.begin(), section.end(), section.begin(), [](unsigned char c) { return std::tolower(c); });
            continue;
        }
        auto pos = line.find('=');
        if (pos == std::string::npos) continue;
        std::string key = trim(line.substr(0, pos));
        std::string val = trim(line.substr(pos + 1));
        std::string skey = key;
        std::transform(skey.begin(), skey.end(), skey.begin(), [](unsigned char c) { return std::tolower(c); });
        if (section == "conf_glob" || section == "conf" || section == "conf_glob ") {
            if (skey == "broker") conf.broker = val;
            else if (skey == "broker_port") conf.broker_port = std::stoi(val);
            else if (skey == "client_id") conf.client_id = val;
            else if (skey == "topic_prefix") conf.topic_prefix = val;
            else if (skey == "web_port") conf.web_port = std::stoi(val);
        }
        else if (section == "sender") {
            if (skey == "username") conf.sender_user = val;
            else if (skey == "login") conf.sender_login = val;
        }
        else if (section == "receiver" || section == "reciver") {
            if (skey == "username") conf.receiver_user = val;
            else if (skey == "login") conf.receiver_login = val;
        }
        else {
            // tolerate key outside section
            if (skey == "broker") conf.broker = val;
            else if (skey == "broker_port") conf.broker_port = std::stoi(val);
            else if (skey == "web_port") conf.web_port = std::stoi(val);
        }
    }
    return true;
}

// create default config if missing
void ensure_default_config(const std::string& path) {
    std::ifstream f(path);
    if (f.is_open()) { f.close(); return; }
    std::ofstream out(path);
    out << "[conf_glob]\n";
    out << "broker=127.0.0.1\n";
    out << "broker_port=1883\n";
    out << "client_id=eqmx_default_client\n";
    out << "topic_prefix=device\n";
    out << "web_port=18084\n\n";
    out << "[sender]\n";
    out << "username=testsender\n";
    out << "login=sender12\n\n";
    out << "[receiver]\n";
    out << "username=testreceiver\n";
    out << "login=testreceiver12\n";
    out.close();
}

// -----------------------------
// TCP Receiver (accept & parse)
// -----------------------------
void handle_client_socket(socket_t client_sock, std::string peer) {
    {
        std::lock_guard<std::mutex> lk(clients_mtx);
        connected_clients.push_back(peer);
    }
    append_log("[RECV] Connected: " + peer);

    char buf[4096];
    std::string buffer;
    while (running) {
        size_t r = recv(client_sock, buf, sizeof(buf) - 1, 0);
        if (r <= 0) break;
        buf[r] = 0;
        buffer.append(buf, buf + r);

        size_t pos;
        while ((pos = buffer.find('\n')) != std::string::npos) {
            std::string line = trim(buffer.substr(0, pos));
            buffer.erase(0, pos + 1);
            if (line.empty()) continue;
            append_log("[RECV] " + line);

            // parse tokens like IDCodeAppariel=... IDClient=... arg=... IDPARTITION=...
            std::istringstream iss(line);
            std::string tok;
            std::map<std::string, std::string> fields;
            while (iss >> tok) {
                auto p = tok.find('=');
                if (p != std::string::npos) {
                    std::string k = tok.substr(0, p);
                    std::string v = tok.substr(p + 1);
                    fields[k] = v;
                }
            }

            // optional: run command immediately here
            if (fields.count("arg")) {
                int argval = std::atoi(fields["arg"].c_str());
                append_log("[RECV] executing arg -> " + std::to_string(argval));
                // run command in a separate thread to avoid blocking the receiver socket loop
                std::thread([argval]() { comandeprocess(argval); }).detach();
                //std::thread([argval]() { process_run(argval); }).detach();
            }
        }
    }

    close_socket(client_sock);
    {
        std::lock_guard<std::mutex> lk(clients_mtx);
        auto it = std::find(connected_clients.begin(), connected_clients.end(), peer);
        if (it != connected_clients.end()) connected_clients.erase(it);
    }
    append_log("[RECV] Disconnected: " + peer);
}

void tcp_receiver_thread(int port) {
#if defined(_WIN32)
    WSADATA wsa; WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    socket_t listen_sock = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_sock == INVALID_SOCKET) {
        append_log("[RECV] socket() failed");
        return;
    }
    int opt = 1;
    setsockopt(listen_sock, SOL_SOCKET, SO_REUSEADDR, (char*)&opt, sizeof(opt));
    sockaddr_in serv{}; serv.sin_family = AF_INET; serv.sin_addr.s_addr = INADDR_ANY; serv.sin_port = htons(port);
    if (bind(listen_sock, (sockaddr*)&serv, sizeof(serv)) < 0) {
        append_log("[RECV] bind() failed on port " + std::to_string(port));
        close_socket(listen_sock);
        return;
    }
    listen(listen_sock, 10);
    append_log("[RECV] Listening on port " + std::to_string(port));
    while (running) {
        sockaddr_in client; socklen_t len = sizeof(client);
        socket_t csock = accept(listen_sock, (sockaddr*)&client, &len);
        if (csock < 0) continue;
        char peerbuf[64] = { 0 };
        inet_ntop(AF_INET, &client.sin_addr, peerbuf, sizeof(peerbuf));
        std::string peer = std::string(peerbuf) + ":" + std::to_string(ntohs(client.sin_port));
        std::thread(handle_client_socket, csock, peer).detach();
    }
    close_socket(listen_sock);
#if defined(_WIN32)
    WSACleanup();
#endif
    append_log("[RECV] Receiver thread stopped");
}

// -----------------------------
// TCP Sender thread (connects to broker and sends queued messages)
// -----------------------------
void tcp_sender_thread(const std::string& host, int port) {
#if defined(_WIN32)
    WSADATA wsa; WSAStartup(MAKEWORD(2, 2), &wsa);
#endif
    while (running) {
        socket_t sock = socket(AF_INET, SOCK_STREAM, 0);
        if (sock == INVALID_SOCKET) {
            append_log("[SENDER] socket() failed");
            std::this_thread::sleep_for(std::chrono::seconds(1));
            continue;
        }
        sockaddr_in serv{}; serv.sin_family = AF_INET; serv.sin_port = htons(port);
        if (inet_pton(AF_INET, host.c_str(), &serv.sin_addr) <= 0) {
            append_log("[SENDER] inet_pton failed for host " + host);
            close_socket(sock);
            std::this_thread::sleep_for(std::chrono::seconds(2));
            continue;
        }
        if (connect(sock, (sockaddr*)&serv, sizeof(serv)) < 0) {
            append_log("[SENDER] connect failed to " + host + ":" + std::to_string(port) + " â€” waiting...");
            close_socket(sock);
            std::this_thread::sleep_for(std::chrono::seconds(2));
            continue;
        }
        append_log("[SENDER] Connected to broker " + host + ":" + std::to_string(port));
        while (running) {
            std::unique_lock<std::mutex> lk(qmtx);
            qcv.wait_for(lk, std::chrono::milliseconds(300), [] { return !senderQueue.empty() || !running; });
            if (!running) break;
            if (senderQueue.empty()) continue;
            std::string msg = senderQueue.front(); senderQueue.pop();
            lk.unlock();
            // append newline
            msg.push_back('\n');
            size_t sent = send(sock, msg.c_str(), (int)msg.size(), 0);
            if (sent <= 0) {
                append_log("[SENDER] send failed, will reconnect");
                break;
            }
            append_log("[SENDER] Sent: " + msg);
            // optional: inspect arg and run process locally
            auto tokens = split_tokens(msg, ' ');
            for (auto& t : tokens) {
                if (t.rfind("arg=", 0) == 0) {
                    std::string sval = t.substr(4);
                    int v = std::atoi(sval.c_str());
                    append_log("[SENDER] executing local comandeprocess(" + std::to_string(v) + ")");
                    comandeprocess(v);
                    std::cout << v << std::endl;
                }
            }
        }
        close_socket(sock);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
#if defined(_WIN32)
    WSACleanup();
#endif
    append_log("[SENDER] Sender thread stopped");
}
// Global queue & synchronization
std::deque<std::string> senderQueuesms;

std::condition_variable qcvv2;
bool stopReceiver = false;

// Logging helper
void append_log_v3(const std::string& msg) {
    std::cout << "[" << std::chrono::system_clock::to_time_t(std::chrono::system_clock::now())
        << "] " << msg << std::endl;
}

// Fake insert_cmd function (replace with actual DB insert)
void insert_cmd_v2(const std::string& idcode, const std::string& idclient, int arg, const std::string& rawArg) {
    append_log("Inserted command into DB: IDCode=" + idcode + ", IDClient=" + idclient + ", arg=" + rawArg);
}

// Receiver / Consumer thread
void receiver_thread_v2() {
    while (!stopReceiver) {
        std::unique_lock<std::mutex> lk(qmtx);
        qcv.wait(lk, [] { return !senderQueue.empty() || stopReceiver; });

        while (!senderQueue.empty()) {
            std::string msg = senderQueue.front();
            senderQueue.front();
            lk.unlock(); // Unlock while processing

            // Simulate sending to EQMX device
            append_log("[RECEIVER] Sending to EQMX: " + msg);
            std::this_thread::sleep_for(std::chrono::milliseconds(500)); // simulate delay

            lk.lock(); // Re-lock before checking queue again
        }
    }
    append_log("Receiver stopped");
}

// -----------------------------
// Web (Crow) server thread
// -----------------------------
std::string read_file_default(const std::string& path, const std::string& fallback) {
    std::ifstream f(path);
    if (!f.is_open()) return fallback;
    std::ostringstream ss; ss << f.rdbuf(); return ss.str();
}

void web_thread_func(int web_port, crow::SimpleApp& app) {
    std::thread receiver(receiver_thread_v2);
    crow::mustache::set_base("./templates");
   std::thread receiver(receiver_thread_v2);

    CROW_ROUTE(app, "/api/eqmx")([&]() {
        crow::mustache::context ctx;
        ctx["username"] = "ax eqmx";
        ctx["lastname"] = "eqmx test";
        ctx["role"] = "admin";
        crow::json::wvalue res;
        std::lock_guard<std::mutex> lk(qmtx);
        int count = 0;
        {
            std::lock_guard<std::mutex> lk(db_mtx);
            std::vector<crow::json::wvalue> cmds;
            for (auto& r : last10) {
                crow::json::wvalue c;
                c["ID_DB"] = r["ID_DB"];
                c["date"] = r["date"];
                c["ID_code_Appareil"] = r["ID_code_Appareil"];
                c["ID_Client"] = r["ID_Client"];
                c["cmd_code"] = r["cmd_code"];
                c["cmd_arg"] = r["cmd_arg"];
                cmds.push_back(c);
            }
            res["msg"] = std::move(cmds);


        }
     
       
        return res;

       
        });

    // Serve static sender.html if present; fallback to embedded form
    CROW_ROUTE(app, "/sender")([&]() {
        crow::mustache::context ctx;
        ctx["username"] = "ax eqmx";
        ctx["lastname"] = "eqmx test";
        ctx["role"] = "admin";
        {
            std::lock_guard<std::mutex> lk(db_mtx);
            std::vector<crow::mustache::context> cmds;
            for (auto& r : last10) {
                crow::mustache::context c;
                c["ID_DB"] = r["ID_DB"];
                c["date"] = r["date"];
                c["ID_code_Appareil"] = r["ID_code_Appareil"];
                c["ID_Client"] = r["ID_Client"];
                c["cmd_code"] = r["cmd_code"];
                c["cmd_arg"] = r["cmd_arg"];
                cmds.push_back(c);
            }
            ctx["last10"] = std::move(cmds);
        }
      
        auto page = crow::mustache::load("eqmxsenderrecv.html");
        return page.render(ctx);
        });

    // Dashboard page - UI + AJAX to fetch logs and status (non-blocking)
    CROW_ROUTE(app, "/dashboard")([&]() {
        std::ostringstream html;
        auto page = crow::mustache::load("dasheqmx.html");
        crow::mustache::context ctx;
        ctx["broker"] = conf.broker;
        return page.render(ctx);
        });


    CROW_ROUTE(app, "/approle") ([] {

        auto page = crow::mustache::load("appfinal.html");
        crow::mustache::context ctx;
        ctx["userame"] = "ayoub smayen";
        ctx["lastname"] = "smayen";
        ctx["role"] = "dev";
        ctx["countlinked"] = 10;
        ctx["count"] = 4;
        ctx["serial"] = "app";
        ctx["client"] = "ax pro ";
        return page.render(ctx);
        });


    // API: send message (from web UI) -> validate -> enqueue
    CROW_ROUTE(app, "/api/send").methods("POST"_method)([&](const crow::request& req) {
        auto j = crow::json::load(req.body);
        if (!j) return crow::response(400, "invalid json");
        std::string idcode = j.has("IDCodeAppariel") ? j["IDCodeAppariel"].s() : std::string("");
        std::string idclient = j.has("IDClient") ? j["IDClient"].s() : std::string("");
        std::string arg = j.has("arg") ? j["arg"].s() : std::string("");
        std::string part = j.has("IDPARTITION") ? j["IDPARTITION"].s() : std::string("");

        if (idcode.empty() || idclient.empty() || arg.empty() || part.empty()) {
            return crow::response(400, "missing fields");
        }
        // basic numeric checks for numeric fields
        for (char c : idclient) if (!isdigit((unsigned char)c)) return crow::response(400, "IDClient must be numeric");
        for (char c : arg) if (!isdigit((unsigned char)c)) return crow::response(400, "arg must be numeric");
        for (char c : part) if (!isdigit((unsigned char)c)) return crow::response(400, "IDPARTITION must be numeric");

        std::ostringstream msg;
        msg << "IDCodeAppariel=" << idcode << " "
            << "IDClient=" << idclient << " "
            << "arg=" << arg << " "
            << "IDPARTITION=" << part;

        {
            std::lock_guard<std::mutex> lk(qmtx);
            senderQueue.push(msg.str());
            ::messagesweb.push_back(std::move(msg.str()));
        }
        insert_cmd(idcode, idclient,std::atoi(arg.c_str()), arg);
        qcv.notify_one();
        append_log("[WEB] queued: " + msg.str());
        append_log_v2("[WEB] queued: " + msg.str(), idclient);
        return crow::response(200, "queued");
        });
    // messages endpoint: returns JSON array of recent messages
    CROW_ROUTE(app, "/messages")([]() {
        crow::json::wvalue out;
        std::lock_guard<std::mutex> lock(msg_mutex_v);
        // return up to 200 recent messages
        int idx = 0;
        out = crow::json::wvalue::list();
        for (auto& m : ::messagesweb) {
            out[idx++] = m;
            if (idx >= 200) break;
        }
        return out;
        });

    // Optionally: API to fetch last N queued commands (for web UI)
    CROW_ROUTE(app, "/api/last10").methods("GET"_method)([]() {
        crow::json::wvalue res;
        std::lock_guard<std::mutex> lk(qmtx);
        int count = 0;
        if(!senderQueue.empty())
       
        while (!senderQueue.empty()) {
            std::string item = senderQueue.front(); // get front item
            res[count]["msg"] = item;
            senderQueue.pop();                       // remove it from queue
            std::cout << "Processing: " << item << std::endl;
        }
        return res;
        });
    // API: return logs text
    CROW_ROUTE(app, "/api/logs")([]() {
        std::lock_guard<std::mutex> lk(logmtx);
        std::ostringstream os;
        for (auto& l : logBuffer) os << l << "\n";
        return crow::response(os.str());
        });

    // API: clear logs (in-memory only)
    CROW_ROUTE(app, "/api/clearlogs").methods("POST"_method)([]() {
        std::lock_guard<std::mutex> lk(logmtx);
        logBuffer.clear();
        std::ofstream out(LOG_FILE, std::ios::trunc);
        out.close();
        return crow::response(200, "ok");
        });

    // Sender page
    CROW_ROUTE(app, "/senderapp")([] {
        auto page = crow::mustache::load("sender.html");
        return page.render();
        });

    // Receiver dashboard
    CROW_ROUTE(app, "/receiver")([] {
        std::ifstream f("recv.html");
        std::ostringstream ss; ss << f.rdbuf();
        auto page = crow::mustache::load("recvdash.html");
        return page.render();
        });

    // API: status (connected clients)
    CROW_ROUTE(app, "/api/status")([]() {
        crow::json::wvalue w;
        std::lock_guard<std::mutex> lk(clients_mtx);
        w["clients"] = (int)connected_clients.size();
        crow::json::wvalue arr = crow::json::wvalue::list();
        for (size_t i = 0; i < connected_clients.size(); ++i) arr[i] = connected_clients[i];
        w["list"] = std::move(arr);
        return crow::response{ w };
        });

    // RECEIVED MESSAGES
    CROW_ROUTE(app, "/recv")([]() {
        std::lock_guard<std::mutex> lock(lastReceivedMtx);
        crow::json::wvalue arr;
        int i = 0;
        //std::deque <std::string> _sender; //= static_cast<std::deque<std::string>>(senderQueue);
        
      
        while (!senderQueue.empty()) {
            std::string item = senderQueue.front(); // get front item
            arr[i]["topic"] = item;
            arr[i]["payload"] = item;
            std::stringstream ss(item);
            std::string line;
            std::vector<std::string > res_vect;
                while (std::getline(ss, line, ' ')) {
                    res_vect.push_back(line);
                    std::cout << line << std::endl;
                }
            senderQueue.pop();                       // remove it from queue
            std::cout << "Processing: " << item << std::endl;
      
        }
        return arr;
        });
    // API: receiver get last
    CROW_ROUTE(app, "/api/last")
        ([]() {
        crow::json::wvalue w;
        {
            std::lock_guard<std::mutex> lk(lastReceivedMtx);
            w["id"] = lastReceived.id;
            w["status"] = lastReceived.status;
            w["command"] = lastReceived.command;
            w["username"] = lastReceived.username;
            w["login"] = lastReceived.login;
        }
        return crow::response{ w };
            });

    /* ================== POST /api/sendmessage ================== */

    CROW_ROUTE(app, "/api/v1/sendmessage").methods("POST"_method)
        ([](const crow::request& req) {

        auto j = crow::json::load(req.body);
        if (!j) {
            return crow::response(400, "JSON invalid");
        }

        std::string idcode = j.has("IDCodeAppariel") ? j["IDCodeAppariel"].s() : std::string("");
        std::string idclient = j.has("IDClient") ? j["IDClient"].s() : std::string("");
        std::string arg = j.has("arg") ? j["arg"].s() : std::string("");
        std::string part = j.has("IDPARTITION") ? j["IDPARTITION"].s() : std::string("");

        if (idcode.empty() || idclient.empty() || arg.empty()) {
            return crow::response(400, "Missing required fields");
        }

        if (!g_mqtt || !g_mqtt->running)
            return crow::response(500, "MQTT not connected");

        // ---- FIRST sender API message ----
        std::string msg1 = "{\"type\":\"cmd\",\"code\":\"" + arg +
            "\",\"dev\":\"" + idcode + "\",\"client\":\"" + idclient + "\"}";

        bool ok1 = g_mqtt->publish("eqmx/cmd", msg1);


        // ---- SECOND sender API message ----
        std::string msg2 = "{\"type\":\"partition\",\"id\":\"" + part +
            "\",\"dev\":\"" + idcode + "\"}";

        bool ok2 = g_mqtt->publish("eqmx/partition", msg2);


        crow::json::wvalue out;
        out["status"] = (ok1 && ok2) ? "ok" : "error";
        out["step1"] = ok1 ? "ok" : "failed";
        out["step2"] = ok2 ? "ok" : "failed";
        out["sent1"] = msg1;
        out["sent2"] = msg2;

        return crow::response(out);
            });

    CROW_ROUTE(app, "/api/last10line")
        ([]() {
        std::vector<std::string> last10 = read_last_n_lines(LOGLOG_FILE, 10);
        crow::json::wvalue x;
        for (size_t i = 0; i < last10.size(); ++i)
            x[i] = last10[i];
        return crow::response(x);
            });

    // root
    CROW_ROUTE(app, "/")([]() { return "<html><body><a href='/dashboard'>Open Dashboard</a></body></html>"; });
    app.port(web_port).multithreaded().run();
    stopReceiver = true;
    qcv.notify_all();
    receiver.join();
   
}

// -----------------------------
// MAIN
// -----------------------------
int maineqmx(crow::SimpleApp& app) {
    const std::string cfgfile = "conf.ini"; // or CONF.txt
    ensure_default_config(cfgfile);
    if (!read_config_ini(cfgfile)) {
        append_log("[MAIN] Could not read config file, using defaults");
    }
    else {
        append_log("[MAIN] Config loaded from " + cfgfile);
    }
    append_log("[MAIN] Broker: " + conf.broker + ":" + std::to_string(conf.broker_port) + " Web port: " + std::to_string(conf.web_port));

    // start receiver thread
    std::thread recv_thr(tcp_receiver_thread, conf.broker_port);
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    // start sender thread
    std::thread sender_thr(tcp_sender_thread, conf.broker, conf.broker_port);
    // start web
    std::thread web_thr(web_thread_func, conf.web_port, std::ref(app));

    std::cout << "Server running. Open http://127.0.0.1:" << conf.web_port << "/dashboard\n";
    std::cout << "Press Enter to stop...\n";
    std::cin.get();

    // shutdown
    running = false;
    qcv.notify_all();

    if (recv_thr.joinable()) recv_thr.join();
    if (sender_thr.joinable()) sender_thr.join();
    // Crow's run() blocks; best-effort: detach web thread so process can exit
    if (web_thr.joinable()) web_thr.detach();

    append_log("[MAIN] Shutdown complete");
    return 0;
}
void  _run_app() {
    //std::shared_ptr<RunApp>runapp = std::make_shared<RunApp>(CONN, "adminpanel");
    //runapp->select_users("configapp");
    std::cout << "sql " << std::endl;
}


int mainapp()
{

    crow::SimpleApp app;
   std::thread tw(maineqmx, std::ref(app));
    std::thread tqsl(_run_app);
    tqsl.join();
    std::this_thread::sleep_for(std::chrono::milliseconds(100));


    setup_routes(app);

    //std::thread twv2(maineqmxv2, std::ref(app));

    std::this_thread::sleep_for(std::chrono::milliseconds(200));

   

    

    if (g_mqtt) {
        g_mqtt->stop();
        delete g_mqtt;
    }
    std::thread watcher(db_watcher);
    watcher.detach();
    run_web(app);
    tw.join();
   // twv2.join();

    //app.port(conf.web_port).multithreaded();

}
