 // Serve static sender.html if present; fallback to embedded form
     CROW_ROUTE(app, "/sender")([&]() {
      crow::mustache::context ctx;
      ctx["username"] = "ax eqmx";
      ctx["lastname"] = "eqmx test";
      ctx["role"] = "admin";
      auto page = crow::mustache::load("appsender.html");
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
        }
        qcv.notify_one();
        append_log("[WEB] queued: " + msg.str());
        return crow::response(200, "queued");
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

    // root
    CROW_ROUTE(app, "/test")([]() { return "<html><body><a href='/dashboard'>Open Dashboard</a></body></html>"; });