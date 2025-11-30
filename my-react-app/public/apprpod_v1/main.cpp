#include "../include/handlers/session.h"
#include "../include/handlers/device_handler.h"
#include "../include/handlers/system_handler.h"
#include "../include/handlers/gui_user_handler.h"
#include "../include/handlers/module_handler.h"
#include "../include/handlers/network_handler.h"
#include "../include/handlers/zone_handler.h"
#include "../include/handlers/user_handler.h"
#include "../include/handlers/partition_handler.h"
#include "../include/handlers/facture_handler.h"
#include "../include/handlers/DBtables_handler.h"
#include"../include/models/cms.h"
#include"../include/models/cmd.h"
#include "../include/models/ams.h"
#include"../include/models/ss.h"
#include "crow/middlewares/cors.h"
#include "appwebv1.h"
#include <csignal>
#include "commandes.h"
using namespace std;

LONG lListen = -1;
extern LONG lLoginID;
extern LONG lListenHandle;
Device *head = nullptr;
int PortAMS;
int ProxyAMS;
int PortCMS;
int ProxyCMS;
const char* HostIP;
const char* ProxyIP;
void signal_handler(int signal) {
    Device *ptr=head;
    while(head){
        //UPDATE_DEV_OFF(ptr);
        ptr=ptr->next;
    }
}
//

void web_thread_func_eqmx(int web_port,char* argv[]) {
    
   
     CustomLogger logger;
     crow::logger::setHandler(&logger);
     //for https use .secure()
     using Session = crow::SessionMiddleware<crow::InMemoryStore>;
     crow::App<crow::CookieParser, Session,crow::CORSHandler> app{Session{
     crow::CookieParser::Cookie("session").max_age(24 * 60 * 60).path("/").httponly(),32,
     // init the store
     crow::InMemoryStore{}}};
     CustomSession session1;
 
     // enables all log
     //app.loglevel(crow::LogLevel::INFO);


     //define your endpoint at the root directory
     /*CROW_ROUTE(app, "/")([](){
          auto page = crow::mustache::load_text("login.html");
          return page;
     });*/
     // Customize CORS
     //origin * //any
     auto& cors = app.get_middleware<crow::CORSHandler>();
     cors.global()
     .headers("Access-Control-Expose-Headers", "Set-Cookie")
     .methods("POST"_method, "GET"_method)
     .origin("*");
     CROW_ROUTE(app, "/401")([](){
          crow::mustache::context context;
          context["path"]="";
          auto page = crow::mustache::load("401.html");
          return page.render(context);
     });
      CROW_ROUTE(app, "/sendermq")([&]() {
         
        auto page = crow::mustache::load("sendereqmx.html");
        return page.render();
        });
         
     
     DEVICE_HANDLER device_handler;
     device_handler.DEVICE_ROUTES_HANDLER(app);
     SYSTEM_HANDLER system_handler;
     system_handler.SYSTEM_ROUTES_HANDLER(app);
     GUI_USER_HANDLER gui_user_handler;
     gui_user_handler.GUI_USER_ROUTES_HANDLER(app);
     MODULE_HANDLER module_handler;
     module_handler.MODULE_ROUTES_HANDLER(app);
     NETWORK_HANDLER network_handler;
     network_handler.NETWORK_ROUTES_HANDLER(app);
     PARTITION_HANDLER partition_handler;
     partition_handler.PARTITION_ROUTES_HANDLER(app);
     ZONE_HANDLER zone_handler;
     zone_handler.ZONE_ROUTES_HANDLER(app);
     USER_HANDLER user_handler;
     user_handler.USER_ROUTES_HANDLER(app);
     FACTURE_HANDLER facture_handler;
     facture_handler.FACTURE_ROUTES_HANDLER(app);
     DBtables_HANDLER DBtables_handler;
     DBtables_handler.DBtables_ROUTES_HANDLER(app);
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

    
    // Dashboard showing last 10 commands
    CROW_ROUTE(app, "/dashboardeqmx")([] {
        std::ostringstream html;
        html << "<html><body><h2>Last 10 Commands</h2><table border='1'>";
        html << "<tr><th>ID</th><th>Date</th><th>Device</th><th>Client</th><th>Code</th><th>Arg</th></tr>";
        {
            std::lock_guard<std::mutex> lk(db_mtx);
            for (auto& r : last10) {
                html << "<tr>";
                html << "<td>" << r["ID_DB"] << "</td>";
                html << "<td>" << r["date"] << "</td>";
                html << "<td>" << r["ID_code_Appareil"] << "</td>";
                html << "<td>" << r["ID_Client"] << "</td>";
                html << "<td>" << r["cmd_code"] << "</td>";
                html << "<td>" << r["cmd_arg"] << "</td>";
                html << "</tr>";
            }
        }
        html << "</table></body></html>";
        return html.str();
        });

    // API to insert command
    CROW_ROUTE(app, "/api/insert").methods("POST"_method)([](const crow::request& req) {
        auto j = crow::json::load(req.body);
        if (!j) return crow::response(400, "Invalid JSON");

        std::string codeApp = j["ID_code_Appareil"].s();
        std::string client = j["ID_Client"].s();
        int cmd_code = j["cmd_code"].i();
        std::string arg = j["cmd_arg"].s();

        insert_cmd(codeApp, client, cmd_code, arg);

        return crow::response(200, "Inserted");
        });

    /* ----------- GET /status ----------- */

    CROW_ROUTE(app, "/status")
        ([] {
        crow::json::wvalue s;
        s["connected"] = (g_mqtt && g_mqtt->running);
        return crow::response(s);
            });

               

    
    
    app.port(atoi(argv[6])).multithreaded().run();

     std::this_thread::sleep_for(std::chrono::milliseconds(200));

   
     
    // Crow's run() blocks; best-effort: detach web thread so process can exit
    

 
    
   
     

}

int main(int argc, char* argv[])
{
     if (argc<8) {
          std::cerr << "Not matching arguments" <<"\n";
          return EXIT_FAILURE;
     }
     PortCMS = atoi(argv[1]);
     ProxyCMS = atoi(argv[2]);
     PortAMS = atoi(argv[3]);
     ProxyAMS = atoi(argv[4]);
     HostIP = argv[5];
     ProxyIP=argv[7];
     //printf("cms %d %d ams %d %d host %s\n",PortCMS,ProxyCMS,PortAMS,ProxyAMS,HostIP);
     ///signal handler
     //std::signal(SIGINT, signal_handler);
     //std::signal(SIGTERM, signal_handler);
     ///**** Start Service de gestion des alarmes (AMS) ****/////////
     ////Inistialise AMS
     if (NET_EALARM_Init())
          printf("Initialise AMS\n");
     else
          printf("Error Initialise AMS\n");
     // AMS Logs
     //Log type: 0-enable log function (default), 1-error log, 2-error and debugging log, 3-error,debugging, and information log.
     //if(!NET_EALARM_SetLogToFile(1,(char*)"./SDKLogs",FALSE)) printf("error AMS log %d\n",NET_EALARM_GetLastError());
     AMS_LOCAL_CFG();
     //  Alarm listening parameter
     NET_EHOME_ALARM_LISTEN_PARAM struAMSListenPara = {0};
     size_t ipLength = strlen(HostIP);
     memcpy(struAMSListenPara.struAddress.szIP, HostIP, ipLength+1);
     struAMSListenPara.struAddress.wPort = PortAMS;
     struAMSListenPara.fnMsgCb = AlarmMSGCallBack;
     struAMSListenPara.pUserData = nullptr;
     struAMSListenPara.byProtocolType = 2;
     
     std::vector<std::string> errors ;
     // start alarm listening service
     LONG lHandle = NET_EALARM_StartListen(&struAMSListenPara);
     printf("lhandel%d\n",lHandle);
     if (lHandle < -1)
     {
          printf("NET_AMS_StartListen failed, error code: %d\n",
                    NET_EALARM_GetLastError());
          NET_EALARM_Fini();
         // return 0;
         errors.push_back("NET_AMS_StartListen failed, error code:");
     }
     printf("NET_EALARM_StartListen!\n");
     printf("AMS build version %d\n", NET_EALARM_GetBuildVersion());
     ///**** StartStorage Service (SS) ****/////////
     ////Inistialise SS
     if (NET_ESS_Init())
          printf("Initialise SS\n");
     else
          printf("Error Initialise SS\n");
     // SS Logs

     if(!NET_ESS_SetLogToFile(1,(char*)"./SDKLogs",FALSE)) printf("error SS log %d\n",NET_ESS_GetLastError());
     AMS_LOCAL_CFG();
     //  storage listening parameter
     /*NET_EHOME_SS_LISTEN_PARAM struSSListenParam = { 0 };
     memcpy(struSSListenParam.struAddress.szIP, "188.165.236.167", strlen("188.165.236.167"));
     struSSListenParam.struAddress.wPort = 7661;
     memcpy(struSSListenParam.szKMS_UserName, "test", strlen("test"));
     memcpy(struSSListenParam.szKMS_Password, "12345", strlen("12345"));
     memcpy(struSSListenParam.szAccessKey, "test", strlen("test"));
     memcpy(struSSListenParam.szSecretKey, "12345", strlen("12345"));
     struSSListenParam.fnSSMsgCb = SS_Message_Callback;
     struSSListenParam.fnSStorageCb = SS_Storage_Callback;
     struSSListenParam.pUserData = nullptr;
     long m_lSSHandle = NET_ESS_StartListen(&struSSListenParam);
     if (-1 == m_lSSHandle)
     {
     printf("NET_ESS_StartListen Failed, port:%d\n", struSSListenParam.struAddress.wPort);
     }
     else
     {
     printf("NET_ESS_StartListen succ port:%d\n", struSSListenParam.struAddress.wPort);
     }*/
     ////////////////////////////////////////////
     ///*****Start Stream Media Service (SMS)*******//
     // if(NET_ESTREAM_Init()) printf("Initialise SMS\n");
     // else printf("Error Initialise SMS\n");
     //  CMS logs
     // NET_ECMS_SetLogToFile(3,(char*)"../logs",FALSE);

     ///*****Start Service de gestion centrale (CMS)******///
     // Initialise CMS
     if (NET_ECMS_Init())
          printf("Initialise CMS\n");
     else
          printf("Error Initialise CMS\n");
     // CMS logs
     NET_ECMS_SetLogToFile(1, (char *)"./SDKLogs", FALSE);
     // CMS listen Parameters
     NET_EHOME_CMS_LISTEN_PARAM structCMSListenPara = {0};
     memcpy(structCMSListenPara.struAddress.szIP, "0.0.0.0", sizeof("0.0.0.0"));
     structCMSListenPara.struAddress.wPort = PortCMS;
     structCMSListenPara.dwKeepAliveSec = 15;
     structCMSListenPara.dwTimeOutCount = 6;

     DEV_INIT_REG_INFO dev;
     structCMSListenPara.pUserData=&dev;
     structCMSListenPara.fnCB = DEVICE_REGISTER;
     /* local config */
     CMS_LOCAL_CFG();
     // start CMS listen
     lListen = NET_ECMS_StartListen(&structCMSListenPara);
     if (lListen == -1)
     {
          printf("NET_ECMS_StartListen failed, error code: %d\n",
                    NET_ECMS_GetLastError());
          NET_ECMS_Fini();
         // return 0;
          errors.push_back("NET_ECMS_StartListen failed, error code:");
     }
     printf("NET_ECMS_StartListen!!\n");
     printf("CMS build version %d\n", NET_ECMS_GetBuildVersion());
     ///asyn threads
    // auto fut=std::async(std::launch::async, client);
     auto fut1=std::async(std::launch::async, newDevice);
     /*try {
    

     }catch (const std::exception& e) {
          cerr <<std::string("[") + timestamp() + std::string("]")<<LOGMSG<< "[ERR] threads: " << e.what() << std::endl;
          //fut.wait();
          //fut1.wait();
     }*/
     /********************************************/

     //futapp.get() ;
     const std::string cfgfile = "config.ini"; // or CONF.txts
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
     std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::thread web_thr(web_thread_func_eqmx, conf.web_port, argv);
    
    std::cout << "Server running. Open http://127.0.0.1:" << std::string( argv[6]) << "/\n";
    std::cout << "Press Enter to stop...\n";
    std::cin.get();
    
    // shutdown
    running = false;
    qcv.notify_all();
   
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    if (recv_thr.joinable()) recv_thr.join();
    if (sender_thr.joinable()) sender_thr.join();
    // Crow's run() blocks; best-effort: detach web thread so process can exit
    if (web_thr.joinable()) web_thr.detach();
   
    append_log("[MAIN] Shutdown complete");
     

//     app.stop();
}
