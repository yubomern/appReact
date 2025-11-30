// eqmx_server.cpp
// Build (Linux):
//   g++ -std=c++17 eqmx_server.cpp -pthread -o eqmx_server
// Run:
//   sudo ./eqmx_server
//
// Requires: crow_all.h in include path (https://github.com/ipkn/crow/releases)
// Put your template files in ./templates (sender_app.html, homerecever.html, homedashboard.html)

#include "crow.h"           // single-header Crow build (includes mustache)
#include <iostream>
#include <thread>
#include <mutex>
#include <deque>
#include <vector>
#include <sstream>
#include <cstring>
#include <fstream>
#include <unordered_map>
#include <algorithm>
#include <queue>
#include <functional>
#include <future>
#include <atomic>
#include <condition_variable>

#if defined(_WIN32)
#include <WinSock2.h>
#include <WS2tcpip.h>
#include <Windows.h>
#pragma comment(lib, "Ws2_32.lib")
using sock_t = SOCKET;
#else
#include <unistd.h>
#include <arpa/inet.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <netinet/in.h>
using sock_t = int;
#endif
#include "../include/routes/system.h"
#include "../include/routes/partition.h"
#include "../include/routes/zone.h"
#include "../include/routes/device.h"
#include "../include/models/cmd.h"

extern Device *head;
// ---------- Config / Globals ----------
constexpr int MAX_CLIENTS = 32;
constexpr size_t MAX_BUFFER_SIZE = 4096;

std::mutex msg_mutex;
std::mutex clients_mutex;
std::deque<std::string> messages;
std::vector<sock_t> clients;

std::atomic<bool> running{ true };

// simple config struct loaded from file
struct Config {
    std::string broker = "127.0.0.1";
    int broker_port = 1886;
    std::string client_id = "eqmx_default_client";
    std::string topic_prefix = "device";
    int web_port = 18087;
    std::string sender_user, sender_pass;
    std::string receiver_user, receiver_pass;
} cfg;











// some fake command registry used by listen thread (example)
struct CmdEntry {
    int arg;
    std::string idDevice;
};
std::vector<CmdEntry> cmds = {
    {1310, "Q04555581"},
    {2000, "Q01234567"}
};

std::mutex cmds_mtx;

// ---------- Small INI loader ----------
void load_config(const std::string& path) {
    std::ifstream f(path);
    if (!f.is_open()) return;
    std::string line, section;
    while (std::getline(f, line)) {
        // trim
        line.erase(0, line.find_first_not_of(" \t\r\n"));
        line.erase(line.find_last_not_of(" \t\r\n") + 1);
        if (line.empty() || line[0] == ';' || line[0] == '#') continue;
        if (line.front() == '[' && line.back() == ']') {
            section = line.substr(1, line.size() - 2);
            continue;
        }
        auto eq = line.find('=');
        if (eq == std::string::npos) continue;
        std::string key = line.substr(0, eq);
        std::string val = line.substr(eq + 1);
        key.erase(0, key.find_first_not_of(" \t"));
        key.erase(key.find_last_not_of(" \t") + 1);
        val.erase(0, val.find_first_not_of(" \t"));
        val.erase(val.find_last_not_of(" \t") + 1);

        if (section == "conf_glob") {
            if (key == "broker") cfg.broker = val;
            else if (key == "broker_port") cfg.broker_port = std::stoi(val);
            else if (key == "client_id") cfg.client_id = val;
            else if (key == "topic_prefix") cfg.topic_prefix = val;
            else if (key == "web_port") cfg.web_port = std::stoi(val);
        }
        else if (section == "sender") {
            if (key == "username") cfg.sender_user = val;
            else if (key == "login") cfg.sender_pass = val;
        }
        else if (section == "receiver") {
            if (key == "username") cfg.receiver_user = val;
            else if (key == "login") cfg.receiver_pass = val;
        }
    }
}

// cross-platform close
inline void close_socket(sock_t s) {
#if defined(_WIN32)
    closesocket(s);
#else
    close(s);
#endif
}

// ---------- Thread-safe broadcast ----------
void socket_send_to_all(const std::string& msg) {
    std::lock_guard<std::mutex> lock(clients_mutex);
    for (auto sd : clients) {
        if (sd >= 0) {
            send(sd, msg.c_str(), (int)msg.size(), 0);
        }
    }
}

// ---------- Small split helper ----------
std::vector<std::string> split(const std::string& line, char delim) {
    std::vector<std::string> result;
    std::stringstream ss(line);
    std::string token;
    while (std::getline(ss, token, delim)) {
        if (!token.empty())
            result.push_back(token);
    }
    return result;
}

// ---------- Command queue (producer/consumer) ----------
// When pocket messages arrive from EQMX, we push parsed commands here and a
// worker thread will dispatch them (simulates calling command functions).
std::queue<std::string> command_queue;
std::mutex command_queue_mtx;
std::condition_variable command_queue_cv;



void  process_run(int cmd_code) {
    int test = -1;
   
    std::unique_ptr<DEV_PARTITION_STATUS> status(new DEV_PARTITION_STATUS());
    std::unique_ptr<DEV_PARTITION> partition(new DEV_PARTITION());
    std::unique_ptr<DEV_ZONE> zone(new DEV_ZONE());
    std::unique_ptr<DEV_ZONE_STATUS> status(new DEV_ZONE_STATUS);
    switch (cmd_code)
    {


    
        case 1000: {
            test = GET_PARTITIONS_PARAM(cmd->serial, cmd->login, partition.get());
            break;
        }
        case 1010: {
            test = GET_PARTITIONS_STATUS(cmd->serial, cmd->login, status.get());
            break;
        }
        case 1011: {
            status->id = stringToInt(string(cmd->arg[0]));
            if (status->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = GET_PARTITION_STATUS(cmd->serial, cmd->login, status.get());
            break;
        }
        case 1100: {
            partition->id = stringToInt(string(cmd->arg[0]));
            if (partition->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
            break;
        }
        case 1200: {
            if (cmd->arg.size() != 2) {
                strcpy(cmd->resp, InvalidArg);
                return;
            }
            partition->id = stringToInt(cmd->arg[0]);
            if (partition->id == -1 || cmd->arg[1] == "") {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
            if (test == 2) {
                strcpy(partition->name, cmd->arg[1].c_str());
                test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
            }
            break;
        }
        case 1210: {
            partition->id = stringToInt(string(cmd->arg[0]));
            if (partition->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
            if (test == 2) {
                partition->enabled = 1;
                test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
            }
            break;
        }
        case 1211: {
            partition->id = stringToInt(string(cmd->arg[0]));
            if (partition->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
            if (test == 2) {
                partition->enabled = 0;
                test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
            }
            break;
        }
        case 1300: {
            strcpy(status->arming, "stay");
            status->id = stringToInt(string(cmd->arg[0]));
            if (status->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = CMD_PARTITION1(cmd->serial, cmd->login, status.get(), cmd->resp);

            break;
        }
        case 1301: {
            strcpy(status->arming, "away");
            status->id = stringToInt(string(cmd->arg[0]));
            if (status->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = CMD_PARTITION1(cmd->serial, cmd->login, status.get(), cmd->resp);

            break;
        }
        case 1310: {
            strcpy(status->arming, "disarm");
            status->id = stringToInt(string(cmd->arg[0]));
            if (status->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = CMD_PARTITION(cmd->serial, cmd->login, status.get(), cmd->resp);
            break;
        }
        case 1312: {
            strcpy(status->arming, "disarmAll");
            test = CMD_PARTITION(cmd->serial, cmd->login, status.get(), cmd->resp);
            break;
        }
        case 1311: {
            strcpy(status->arming, "clear");
            status->id = stringToInt(string(cmd->arg[0]));
            if (status->id == -1 || cmd->arg.size() != 1) {
                strcpy(cmd->resp, InvalidArg); return;
            }
            test = CMD_PARTITION(cmd->serial, cmd->login, status.get(), cmd->resp);
            break;
        }
       
  


      
       
    case 2000: {
        std::unique_ptr<ALL_DEVICE> device(new ALL_DEVICE());
        if (cmd->arg.size() != 1) {
            strcpy(cmd->resp, failed);
            return;
        }
        device->serial = cmd->serial;
        device->name = cmd->arg[0];
        test = UPDATE_DEVICE_NAME(device.get(), cmd->login, cmd->resp);
        break;
    }
    case 2100: {
        test = REMOTE_CTRL_CMD(cmd->serial, cmd->login, 1, cmd->resp);
        break;
    }
    case 2200: {
        test = REMOTE_CTRL_CMD(cmd->serial, cmd->login, 2, cmd->resp);
        break;
    }
    case 2400: {
        DEV_STATUS* status = new DEV_STATUS();
        test = GET_DEV_STATUS(cmd->serial, cmd->login, status);
        if (test == 2) strcpy(cmd->resp, succ);
        else if (test == -1) strcpy(cmd->resp, failed);
        break;
    }
    case 2401: {
        std::unique_ptr<Device> dev(new Device());
        //not exist
        if (!GET_LOGIN(cmd->serial, cmd->login, dev.get())) strcpy(cmd->resp, "-1");
        //offline
        else if (dev->LoginID == -1) strcpy(cmd->resp, "0");
        //ok
        else strcpy(cmd->resp, "1");
        //error
        return;
    }
     case 3000: {
            test = GET_ZONES_PARAM(cmd->serial, cmd->login, zone.get());
            if (test == 2) strcpy(cmd->resp, succ);
            else if (test == -1) strcpy(cmd->resp, failed);
            break;
        }
        case 3010: {
            if (cmd->arg.size() != 1) {
                strcpy(cmd->resp, failed);
                return;
            }
            zone->zoneID = stringToInt(string(cmd->arg[0]));
            test = GET_ZONE_PARAM(cmd->serial, cmd->login, zone.get());
            if (test == 2) strcpy(cmd->resp, succ);
            else if (test == -1) strcpy(cmd->resp, failed);
            break;
        }
        case 3100: {
            test = GET_ZONES_STATUS(cmd->serial, cmd->login, status.get());
            if (test == 2) strcpy(cmd->resp, succ);
            else if (test == -1) strcpy(cmd->resp, failed);
            break;
        }
        case 3110: {
            if (cmd->arg.size() != 1) {
                strcpy(cmd->resp, failed);
                return;
            }
            status->zoneID = stringToInt(string(cmd->arg[0]));
            test = GET_ZONE_STATUS(cmd->serial, cmd->login, status.get());
            if (test == 2) strcpy(cmd->resp, succ);
            else if (test == -1) strcpy(cmd->resp, failed);
            break;
        }
        case 3200: {
            //DB_INSERT_DETECTOR_PARAM(cmd->dev,atoi(cmd->arg[0].c_str()),cmd->resp);
            break;
        }
    default:
        strcpy(cmd->resp, "invalidCmd"); return;
    }
    if (test == 0) strcpy(cmd->resp, "notExist");
    else if (test == 1) strcpy(cmd->resp, "deviceOffline");
    else if (test == 2) strcpy(cmd->resp, succ);
    else strcpy(cmd->resp, failed);
}




void command_dispatcher_thread() {
    while (running) {
        std::unique_lock<std::mutex> lock(command_queue_mtx);
        command_queue_cv.wait(lock, [] { return !command_queue.empty() || !running.load(); });
        if (!running && command_queue.empty()) break;

        std::string cmd = std::move(command_queue.front());
        command_queue.pop();
        lock.unlock();

        // Simulate handling command - in real app you'd lookup the cmd and call function
        {
            std::lock_guard<std::mutex> lg(msg_mutex);
            messages.push_front("[DISPATCH] " + cmd);
        }
        std::cout << "[DISPATCH] Handling command: " << cmd << std::endl;

        // Callers might want to broadcast to connected clients:
        // socket_send_to_all(cmd);
        std::this_thread::sleep_for(std::chrono::milliseconds(50)); // simulate work
    }
}

// ---------- Socket server (accepts raw TCP clients) ----------
void socket_server_thread() {
#if defined(_WIN32)
    WSADATA wsa;
    if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) {
        std::cerr << "WSAStartup failed\n";
        return;
    }
#endif

    sock_t server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) {
        perror("socket failed");
        return;
    }

    int opt = 1;
#if defined(_WIN32)
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#else
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(cfg.broker_port);

    if (bind(server_fd, (struct sockaddr*)&addr, sizeof(addr)) < 0) {
        perror("bind failed (try sudo)");
        close_socket(server_fd);
        return;
    }

    listen(server_fd, MAX_CLIENTS);
    {
        std::lock_guard<std::mutex> lock(msg_mutex);
        messages.push_front("[SERVER] EQMX Socket server listening on port " + std::to_string(cfg.broker_port));
    }
    std::cout << "== EQMX Socket server listening on port " << cfg.broker_port << "...\n";

    fd_set readfds;
    char buffer[MAX_BUFFER_SIZE];

    while (running) {
        FD_ZERO(&readfds);
        FD_SET(server_fd, &readfds);
        sock_t max_sd = server_fd;

        {
            std::lock_guard<std::mutex> lock(clients_mutex);
            for (auto sd : clients) {
                FD_SET(sd, &readfds);
                if (sd > max_sd) max_sd = sd;
            }
        }

        // it's OK to block here; use a timeout to break cleanly if desired
        int activity = select((int)max_sd + 1, &readfds, nullptr, nullptr, nullptr);
        if (activity < 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            continue;
        }

        // New connection
        if (FD_ISSET(server_fd, &readfds)) {
            sock_t new_socket = accept(server_fd, nullptr, nullptr);
            if (new_socket >= 0) {
                {
                    std::lock_guard<std::mutex> lock(clients_mutex);
                    if ((int)clients.size() < MAX_CLIENTS) {
                        clients.push_back(new_socket);
                        std::lock_guard<std::mutex> lg(msg_mutex);
                        messages.push_front("[SERVER] New EQMX client connected.");
                    } else {
                        close_socket(new_socket);
                    }
                }
            }
        }

        // Existing clients
        std::vector<sock_t> to_remove;
        {
            std::lock_guard<std::mutex> lock(clients_mutex);
            for (auto sd : clients) {
                if (FD_ISSET(sd, &readfds)) {
                    memset(buffer, 0, sizeof(buffer));
#if defined(_WIN32)
                    int valread = recv(sd, buffer, (int)sizeof(buffer) - 1, 0);
#else
                    ssize_t valread = recv(sd, buffer, sizeof(buffer) - 1, 0);
#endif
                    if (valread <= 0) {
                        to_remove.push_back(sd);
                    } else {
                        std::string msg(buffer, (size_t)valread);
                        {
                            std::lock_guard<std::mutex> lg(msg_mutex);
                            messages.push_front("[RECEIVED] " + msg);
                        }
                        std::cout << "[EQMX RECEIVED] " << msg << std::endl;

                        // Push to command queue for dispatching
                        {
                            std::lock_guard<std::mutex> ql(command_queue_mtx);
                            command_queue.push(msg);
                        }
                        command_queue_cv.notify_one();
                    }
                }
            }

            // remove closed sockets
            for (auto sd : to_remove) {
                close_socket(sd);
                clients.erase(std::remove(clients.begin(), clients.end(), sd), clients.end());
                std::lock_guard<std::mutex> lg(msg_mutex);
                messages.push_front("[SERVER] A client disconnected.");
            }
        } // clients_mutex
    } // while

    // cleanup
    close_socket(server_fd);
#if defined(_WIN32)
    WSACleanup();
#endif
}

// ---------- EQMX client that connects to an external sender (outbound) ----------
void listen_thread_eqmx(sock_t sock) {
    std::vector<char> buffer(MAX_BUFFER_SIZE);
    while (running) {
#if defined(_WIN32)
        int bytes = recv(sock, buffer.data(), (int)buffer.size() - 1, 0);
#else
        ssize_t bytes = recv(sock, buffer.data(), buffer.size() - 1, 0);
#endif
        if (bytes > 0) {
            std::string s(buffer.data(), (size_t)bytes);
            std::cout << "[EQMX Sender] " << s << std::endl;
            {
                std::lock_guard<std::mutex> lg(msg_mutex);
                messages.push_front("[SENDER_RX] " + s);
            }

            // parse for "arg=<num>" tokens and if found push to dispatcher queue
            auto parts = split(s, ' ');
            for (auto &part : parts) {
                auto pos = part.find("arg=");
                if (pos != std::string::npos) {
                    std::string value = part.substr(pos + 4);
                    std::ostringstream ctx;
                    ctx << "arg=" << value;
                    {
                        std::lock_guard<std::mutex> ql(command_queue_mtx);
                        command_queue.push(ctx.str());
                        process_run(value.c_str());
                    }
                    command_queue_cv.notify_one();
                }
            }
        }
        else if (bytes == 0) {
            std::cout << "[INFO] Connection closed by remote sender.\n";
            running = false;
            break;
        }
        else {
            std::cerr << "[ERROR] Receive failed on sender socket.\n";
            running = false;
            break;
        }
    }
}

int _runeqmx_com() {
#if defined(_WIN32)
    WSAData wsa;
    int _m = WSAStartup(MAKEWORD(2, 2), &wsa);
    if (_m < 0) std::cerr << "error  startdup win sock" << std::endl;
#endif

    sock_t sock_ = socket(AF_INET, SOCK_STREAM, 0);
    if (sock_ < 0) {
        std::cerr << "ERROR could not create socket\n";
        return -1;
    }

    sockaddr_in server_{};
    server_.sin_family = AF_INET;
    server_.sin_port = htons(cfg.broker_port);
    if (inet_pton(AF_INET, cfg.broker.c_str(), &server_.sin_addr) <= 0) {
        std::cerr << "Invalid broker IP: " << cfg.broker << std::endl;
#if defined(_WIN32)
        closesocket(sock_);
        WSACleanup();
#else
        close(sock_);
#endif
        return -1;
    }

    std::cout << "Connecting to EQMX sender at " << cfg.broker << ":" << cfg.broker_port << "...\n";
    if (connect(sock_, (struct sockaddr*)&server_, sizeof(server_)) < 0) {
        std::cerr << "Connection failed. Ensure eqmx is running.\n";
#if defined(_WIN32)
        closesocket(sock_);
        WSACleanup();
#else
        close(sock_);
#endif
        return 1;
    }

    std::cout << "Ok -> Connected! Waiting for messages...\n";

    std::thread t(listen_thread_eqmx, sock_);

    // Main loop: read user input so the app can exit gracefully
    std::string cmd;
    while (running) {
        if (!std::getline(std::cin, cmd)) {
            // EOF or input closed - we shut down
            //process_run(cmd.c_str());
            running = false;
            break;
        }
        if (cmd == "exit" || cmd == "quit") {
            running = false;
            break;
        }
        // optionally send raw input to remote party
        if (!cmd.empty()) {
            send(sock_, cmd.c_str(), (int)cmd.size(), 0);
        }
    }

#if defined(_WIN32)
    closesocket(sock_);
    WSACleanup();
#else
    close(sock_);
#endif

    if (t.joinable()) t.join();
    std::cout << "Disconnected from EQMX sender.\n";
    return 0;
}

// ---------- ThreadPool (unchanged, robust) ----------
class ThreadPool {
public:
    ThreadPool(size_t threads) : stop(false) {
        for (size_t i = 0; i < threads; ++i) {
            workers.emplace_back([this] {
                while (true) {
                    std::function<void()> task;
                    { // Lock scope
                        std::unique_lock<std::mutex> lock(this->queue_mutex);
                        this->condition.wait(lock, [this] {
                            return this->stop || !this->tasks.empty();
                            });
                        if (this->stop && this->tasks.empty()) return;
                        task = std::move(this->tasks.front());
                        this->tasks.pop();
                    } // Unlock scope
                    try {
                        task();
                    } catch (const std::exception &e) {
                        std::cerr << "ThreadPool task exception: " << e.what() << std::endl;
                    }
                }
            });
        }
    }

    template<class F, class... Args>
    auto enqueue(F&& f, Args&&... args)
        -> std::future<typename std::invoke_result<F, Args...>::type> {
        using return_type = typename std::invoke_result<F, Args...>::type;
        auto task = std::make_shared<std::packaged_task<return_type()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );
        std::future<return_type> res = task->get_future();
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            if (stop) throw std::runtime_error("enqueue on stopped ThreadPool");
            tasks.emplace([task]() { (*task)(); });
        }
        condition.notify_one();
        return res;
    }

    ~ThreadPool() {
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            stop = true;
        }
        condition.notify_all();
        for (std::thread &worker : workers) if (worker.joinable()) worker.join();
    }

private:
    std::vector<std::thread> workers;
    std::queue<std::function<void()>> tasks;
    std::mutex queue_mutex;
    std::condition_variable condition;
    bool stop;
};

// ---------- small example classes ----------
class MyClass {
public:
    void sayHello(int value) {
        std::cout << "[MyClass] Value: " << value << " thread: " << std::this_thread::get_id() << std::endl;
    }
};

class AppEqmx {
    std::mutex _mtx;
public:
    void _run(int t) {
        std::lock_guard<std::mutex> lk(_mtx);
        _runeqmx_com();
        std::cout << "[AppEqmx] _run finished: " << t << std::endl;
    }
};

// ---------- Auth helpers ----------
bool check_sender_auth(const crow::json::rvalue& fields) {
    if (!fields) return false;
    if (!fields.has("username") || !fields.has("login")) return false;
    std::string u = fields["username"].s();
    std::string p = fields["login"].s();
    return (u == cfg.sender_user && p == cfg.sender_pass);
}

// ---------- main ----------
int main() {
    load_config("conf_glob.ini");


    // start socket server
    std::thread server_thread(socket_server_thread);
    server_thread.detach();

    // start command dispatcher (consumer)
    std::thread dispatcher_thread(command_dispatcher_thread);
    dispatcher_thread.detach();

    // thread pool for background tasks
    ThreadPool thread_pool(5);
    MyClass obj;
    AppEqmx appeqxm;
    auto future_hello = thread_pool.enqueue(&MyClass::sayHello, &obj, 42);
    // enqueue AppEqmx._run if you'd like (commented out because it attempts to connect)
    // auto future_eqmx = thread_pool.enqueue(&AppEqmx::_run, &appeqxm, 10);

    // Start a dedicated thread that connects to an EQMX sender (outbound client)
    std::thread t0([]() {
        _runeqmx_com();
    });
    t0.detach();

    // Start Crow web app
    crow::SimpleApp app;
    crow::mustache::set_base("./templates");

    // static pages
    CROW_ROUTE(app, "/sender")([]() {
        auto page = crow::mustache::load("sender_app.html");
        return page.render();
    });

    CROW_ROUTE(app, "/receiver")([]() {
        auto page = crow::mustache::load("homerecever.html");
        return page.render();
    });

    CROW_ROUTE(app, "/dashboard")([]() {
        auto page = crow::mustache::load("homedashboard.html");
        return page.render();
    });
    CROW_ROUTE(app, "/app")([]() {
        auto page = crow::mustache::load("indexapp.html");
        return page.render();
    });

     CROW_ROUTE(app, "/")([]() {
        auto page = crow::mustache::load("homedashboard.html");
        return page.render();
    });

    // messages endpoint
    CROW_ROUTE(app, "/messages")([]() {
        crow::json::wvalue out;
        std::lock_guard<std::mutex> lock(msg_mutex);
        out = crow::json::wvalue::list();
        int i = 0;
        for (auto& m : messages) {
            out[i++] = m;
            if (i >= 200) break;
        }
        return out;
    });

    // clients count endpoint
    CROW_ROUTE(app, "/clients")([]() {
        crow::json::wvalue out;
        std::lock_guard<std::mutex> lock(clients_mutex);
        out["count"] = (int)clients.size();
        return out;
    });

    // send endpoint
    CROW_ROUTE(app, "/send").methods("POST"_method)
    ([](const crow::request& req) {
        auto fields = crow::json::load(req.body);
        if (!fields) return crow::response(400, "Invalid JSON");
        if (!check_sender_auth(fields)) return crow::response(403, "Invalid sender credentials");

        std::string id = fields.has("IDCodeAppariel") ? fields["IDCodeAppariel"].s() : std::string("");
        std::string client = fields.has("IDClient") ? fields["IDClient"].s() : std::string("");
        std::string cmd = fields.has("arg") ? fields["arg"].s() : std::string("");
        std::string partition = fields.has("IDPARTITION") ? fields["IDPARTITION"].s() : std::string("");

        std::ostringstream payload;
        payload << "{"
            << "\"Device\":\"" << id << "\","
            << "\"Client\":\"" << client << "\","
            << "\"Command\":\"" << cmd << "\","
            << "\"Partition\":\"" << partition << "\"}";
        process_run(cmd.c_str());
        std::string p = payload.str();
        socket_send_to_all(p);

        {
            std::lock_guard<std::mutex> lock(msg_mutex);
            messages.push_front("[SENT] " + p);
        }

        std::cout << "[EQMX SENT] " << p << std::endl;
        return crow::response(200, "Message Sent");
    });

    // login endpoint
    CROW_ROUTE(app, "/login").methods("POST"_method)
    ([](const crow::request& req) {
        auto fields = crow::json::load(req.body);
        if (!fields) return crow::response(400, "Invalid JSON");

        std::string user = fields.has("username") ? fields["username"].s() : std::string("");
        std::string pass = fields.has("login") ? fields["login"].s() : std::string("");
        crow::json::wvalue out;
        if ((user == cfg.receiver_user && pass == cfg.receiver_pass) ||
            (user == cfg.sender_user && pass == cfg.sender_pass)) {
            out["ok"] = true;
            out["msg"] = "ok";
        } else {
            out["ok"] = false;
            out["msg"] = "invalid credentials";
        }
        return crow::response{ out };
    });

    std::cout << "== Web dashboard running on port " << cfg.web_port << " (open /sender /receiver /dashboard)\n";
    app.port(cfg.web_port).multithreaded().run();

    // clean shutdown path (not usually reached because Crow run is blocking)
    running = false;
    command_queue_cv.notify_all();

    future_hello.get();
    return 0;
}
