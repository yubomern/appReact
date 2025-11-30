#pragma once
#include "crow.h"
#include <cppconn/driver.h>
#include <cppconn/exception.h>
#include <cppconn/resultset.h>
#include <cppconn/statement.h>
#include <iostream>
#include <thread>
#include <mutex>
#include <deque>
#include <chrono>
//local
// #define HOSTNAME "tcp://127.0.0.1:3306"
// #define USER "root"
// #define PASSWD ""
// #define DB "adminpanel"

// Database connection parameters
#define HOSTNAME "tcp://62.210.181.123:3306"
#define USER "useraxpro"
#define PASSWD "#user5axpro#!!"
#define DB "EAGLE_Master"

std::mutex db_mtx;
std::deque<std::map<std::string, std::string>> last10; // last 10 inserted

// Insert a command
void insert_cmd(const std::string& codeApp, const std::string& client, int cmd_code, const std::string& arg)
{
    try {
        sql::Driver* driver = get_driver_instance();
        std::unique_ptr<sql::Connection> conn(driver->connect(HOSTNAME, USER, PASSWD));
        conn->setSchema(DB);

        std::string query = "INSERT INTO cmd_update_axpro (ID_code_Appareil, ID_Client, cmd_code, cmd_arg) VALUES ('" +
            codeApp + "', '" + client + "', " + std::to_string(cmd_code) + ", '" + arg + "')";
        std::unique_ptr<sql::Statement> stmt(conn->createStatement());
        stmt->execute(query);
    }
    catch (sql::SQLException& e) {
        std::cerr << "SQL Error: " << e.what() << std::endl;
    }
}

// Fetch last 10 inserted commands
void fetch_last10() {
    try {
        sql::Driver* driver = get_driver_instance();
        std::unique_ptr<sql::Connection> conn(driver->connect(HOSTNAME, USER, PASSWD));
        conn->setSchema(DB);

        std::unique_ptr<sql::Statement> stmt(conn->createStatement());
        std::unique_ptr<sql::ResultSet> res(stmt->executeQuery("SELECT * FROM cmd_update_axpro ORDER BY ID_DB DESC LIMIT 10"));

        std::lock_guard<std::mutex> lk(db_mtx);
        last10.clear();
        while (res->next()) {
            std::map<std::string, std::string> row;
            row["ID_DB"] = res->getString("ID_DB");
            row["date"] = res->getString("date");
            row["ID_code_Appareil"] = res->getString("ID_code_Appareil");
            row["ID_Client"] = res->getString("ID_Client");
            row["cmd_code"] = res->getString("cmd_code");
            row["cmd_arg"] = res->getString("cmd_arg");
            last10.push_back(row);
        }
    }
    catch (sql::SQLException& e) {
        std::cerr << "SQL Error: " << e.what() << std::endl;
    }
}

// Watcher thread
void db_watcher() {
    while (true) {
        fetch_last10();
        std::this_thread::sleep_for(std::chrono::seconds(2));
    }
}

void run_web(crow::SimpleApp &app) {
    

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

    
}