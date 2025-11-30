#pragma once
#include "../include/routes/system.h"
#include "../include/routes/partition.h"
#include "../include/routes/zone.h"
#include "../include/routes/device.h"
#include "../include/models/cmd.h"

#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <mutex>
#include <queue>
#include <deque>
#include <vector>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <ctime>
#include <memory>

// ---------- External References ----------
extern Device *head;

// ---------- Config / Globals ----------
constexpr int MAX_CLIENTS = 32;
constexpr size_t MAX_BUFFER_SIZE = 4096;
typedef int sock_t ;
std::mutex msg_mutex;
std::mutex clients_mutex;
std::deque<std::string> messages;
std::vector<sock_t> clients;

std::atomic<bool> runningcmd{true};
std::queue<std::string> command_queue;
std::mutex command_queue_mtx;
std::condition_variable command_queue_cv;

// ---------- Thread-safe Logger ----------
std::mutex logger_mtx;

void logger_eqmxvcommande(const std::string &msg) {
    static std::ofstream logFile("log.txt", std::ios::app);
    static std::mutex logger_mtx;

    std::lock_guard<std::mutex> lock(logger_mtx);
    if (!logFile.is_open()) return;

    auto now = std::chrono::system_clock::now();
    std::time_t t_c = std::chrono::system_clock::to_time_t(now);
    std::tm tm_buf;
#if defined(_WIN32)
    localtime_s(&tm_buf, &t_c);
#else
    localtime_r(&t_c, &tm_buf);
#endif

    char timeBuf[64];
    std::strftime(timeBuf, sizeof(timeBuf), "%Y-%m-%d %H:%M:%S", &tm_buf);
    logFile << "[" << timeBuf << "] " << msg << std::endl;
}


// ---------- Command Processor ----------
void process_run(int cmd_code)
{
    int test = -1;

    std::unique_ptr<DEV_PARTITION_STATUS> partition_status(new DEV_PARTITION_STATUS());
    std::unique_ptr<DEV_PARTITION> partition(new DEV_PARTITION());
    std::unique_ptr<DEV_ZONE> zone(new DEV_ZONE());
    std::unique_ptr<DEV_ZONE_STATUS> zone_status(new DEV_ZONE_STATUS());
   DEV_CMD *cmd=new DEV_CMD();
    switch (cmd_code)
    {
    case 1000:
        test = GET_PARTITIONS_PARAM(cmd->serial, cmd->login, partition.get());
        logger_eqmxvcommande("Executed command 1000: GET_PARTITIONS_PARAM");
        break;

    case 1010:
        test = GET_PARTITIONS_STATUS(cmd->serial, cmd->login, partition_status.get());
        logger_eqmxvcommande("Executed command 1010: GET_PARTITIONS_STATUS");
        break;

    case 1011:
        partition_status->id = stringToInt(std::string(cmd->arg[0]));
        if (partition_status->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = GET_PARTITION_STATUS(cmd->serial, cmd->login, partition_status.get());
        logger_eqmxvcommande("Executed command 1011: GET_PARTITION_STATUS");
        break;

    case 1100:
        partition->id = stringToInt(std::string(cmd->arg[0]));
        if (partition->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
        logger_eqmxvcommande("Executed command 1100: GET_PARTITION_PARAM");
        break;

    case 1200:
        if (cmd->arg.size() != 2)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        partition->id = stringToInt(cmd->arg[0]);
        if (partition->id == -1 || cmd->arg[1].empty())
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
        if (test == 2)
        {
            strcpy(partition->name, cmd->arg[1].c_str());
            test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
        }
        logger_eqmxvcommande("Executed command 1200: UPDATE_PARTITION_PARAM");
        break;

    case 1210:
        partition->id = stringToInt(std::string(cmd->arg[0]));
        if (partition->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
        if (test == 2)
        {
            partition->enabled = 1;
            test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
        }
        logger_eqmxvcommande("Executed command 1210: Enable Partition");
        break;

    case 1211:
        partition->id = stringToInt(std::string(cmd->arg[0]));
        if (partition->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = GET_PARTITION_PARAM(cmd->serial, cmd->login, partition.get());
        if (test == 2)
        {
            partition->enabled = 0;
            test = UPDATE_PARTITION_PARAM(cmd->serial, cmd->login, partition.get(), cmd->resp);
        }
        logger_eqmxvcommande("Executed command 1211: Disable Partition");
        break;

    case 1300:
        strcpy(partition_status->arming, "stay");
        partition_status->id = stringToInt(std::string(cmd->arg[0]));
        if (partition_status->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = CMD_PARTITION1(cmd->serial, cmd->login, partition_status.get(), cmd->resp);
        logger_eqmxvcommande("Executed command 1300: Arm Stay");
        break;

    case 1301:
        strcpy(partition_status->arming, "away");
        partition_status->id = stringToInt(std::string(cmd->arg[0]));
        if (partition_status->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = CMD_PARTITION1(cmd->serial, cmd->login, partition_status.get(), cmd->resp);
        logger_eqmxvcommande("Executed command 1301: Arm Away");
        break;

    case 1310:
        strcpy(partition_status->arming, "disarm");
        partition_status->id = stringToInt(std::string(cmd->arg[0]));
        if (partition_status->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = CMD_PARTITION(cmd->serial, cmd->login, partition_status.get(), cmd->resp);
        logger_eqmxvcommande("Executed command 1310: Disarm");
        break;

    case 1311:
        strcpy(partition_status->arming, "clear");
        partition_status->id = stringToInt(std::string(cmd->arg[0]));
        if (partition_status->id == -1 || cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, InvalidArg);
            return;
        }
        test = CMD_PARTITION(cmd->serial, cmd->login, partition_status.get(), cmd->resp);
        logger_eqmxvcommande("Executed command 1311: Clear Partition");
        break;

    case 1312:
        strcpy(partition_status->arming, "disarmAll");
        test = CMD_PARTITION(cmd->serial, cmd->login, partition_status.get(), cmd->resp);
        logger_eqmxvcommande("Executed command 1312: Disarm All");
        break;

    case 2000: {
        std::unique_ptr<ALL_DEVICE> device(new ALL_DEVICE());
        if (cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, failed);
            return;
        }
        device->serial = cmd->serial;
        device->name = cmd->arg[0];
        test = UPDATE_DEVICE_NAME(device.get(), cmd->login, cmd->resp);
        logger_eqmxvcommande("Executed command 2000: UPDATE_DEVICE_NAME");
        break;
    }

    case 2100:
        test = REMOTE_CTRL_CMD(cmd->serial, cmd->login, 1, cmd->resp);
        logger_eqmxvcommande("Executed command 2100: Remote Control 1");
        break;

    case 2200:
        test = REMOTE_CTRL_CMD(cmd->serial, cmd->login, 2, cmd->resp);
        logger_eqmxvcommande("Executed command 2200: Remote Control 2");
        break;

    case 2400: {
        DEV_STATUS *status = new DEV_STATUS();
        test = GET_DEV_STATUS(cmd->serial, cmd->login, status);
        if (test == 2)
            strcpy(cmd->resp, succ);
        else if (test == -1)
            strcpy(cmd->resp, failed);
        delete status;
        logger_eqmxvcommande("Executed command 2400: GET_DEV_STATUS");
        break;
    }

    case 2401: {
        std::unique_ptr<Device> dev(new Device());
        if (!GET_LOGIN(cmd->serial, cmd->login, dev.get()))
            strcpy(cmd->resp, "-1");
        else if (dev->LoginID == -1)
            strcpy(cmd->resp, "0");
        else
            strcpy(cmd->resp, "1");
        logger_eqmxvcommande("Executed command 2401: GET_LOGIN");
        return;
    }

    case 3000:
        test = GET_ZONES_PARAM(cmd->serial, cmd->login, zone.get());
        logger_eqmxvcommande("Executed command 3000: GET_ZONES_PARAM");
        break;

    case 3010:
        if (cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, failed);
            return;
        }
        zone->zoneID = stringToInt(std::string(cmd->arg[0]));
        test = GET_ZONE_PARAM(cmd->serial, cmd->login, zone.get());
        logger_eqmxvcommande("Executed command 3010: GET_ZONE_PARAM");
        break;

    case 3100:
        test = GET_ZONES_STATUS(cmd->serial, cmd->login, zone_status.get());
        logger_eqmxvcommande("Executed command 3100: GET_ZONES_STATUS");
        break;

    case 3110:
        if (cmd->arg.size() != 1)
        {
            strcpy(cmd->resp, failed);
            return;
        }
        zone_status->zoneID = stringToInt(std::string(cmd->arg[0]));
        test = GET_ZONE_STATUS(cmd->serial, cmd->login, zone_status.get());
        logger_eqmxvcommande("Executed command 3110: GET_ZONE_STATUS");
        break;

    default:
        strcpy(cmd->resp, "invalidCmd");
        logger_eqmxvcommande("Received invalid command code: " + std::to_string(cmd_code));
        return;
    }

    // Result status
    if (test == 0)
        strcpy(cmd->resp, "notExist");
    else if (test == 1)
        strcpy(cmd->resp, "deviceOffline");
    else if (test == 2)
        strcpy(cmd->resp, succ);
    else
        strcpy(cmd->resp, failed);

    logger_eqmxvcommande("process_run completed: cmd_code=" + std::to_string(cmd_code));
}
