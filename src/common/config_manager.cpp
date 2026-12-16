
#include "common/config_manager.h"
#include "common/logger.h"

#include <yaml-cpp/yaml.h>

#include <chrono>
#include <iostream>
#include <mutex>
#include <thread>

ConfigManager& ConfigManager::instance()
{
static ConfigManager inst;
return inst;
}

void ConfigManager::load(const std::string& file)
{
file_ = file;

try
{
    YAML::Node config = YAML::LoadFile(file);

    std::unique_lock<std::shared_mutex> lock(mutex_);

    /*
     * 顶层整数配置
     */
    int_configs_.clear();

    for (auto it : config)
    {
        // 只加载顶层标量类型
        // mysql / redis / kafka 等嵌套配置单独处理
        if (it.second.IsScalar())
        {
            try
            {
                int val = it.second.as<int>();

                std::string key =
                    it.first.as<std::string>();

                int_configs_[key] = val;
            }
            catch (...)
            {
                // 非整数标量跳过
            }
        }
    }

    /*
     * MySQL 配置
     */
    if (config["mysql"])
    {
        const auto mysql_node = config["mysql"];

        mysql_cfg_.host =
            mysql_node["host"]
                .as<std::string>(
                    mysql_cfg_.host);

        mysql_cfg_.port =
            mysql_node["port"]
                .as<int>(
                    mysql_cfg_.port);

        mysql_cfg_.user =
            mysql_node["user"]
                .as<std::string>(
                    mysql_cfg_.user);

        mysql_cfg_.password =
            mysql_node["password"]
                .as<std::string>(
                    mysql_cfg_.password);

        mysql_cfg_.db =
            mysql_node["db"]
                .as<std::string>(
                    mysql_cfg_.db);

        mysql_cfg_.pool_size =
            mysql_node["pool_size"]
                .as<int>(
                    mysql_cfg_.pool_size);

        if (mysql_cfg_.port <= 0 ||
            mysql_cfg_.port > 65535)
        {
            mysql_cfg_.port = 3306;
        }

        if (mysql_cfg_.pool_size <= 0)
        {
            mysql_cfg_.pool_size = 8;
        }
    }

    /*
     * Kafka 配置
     */
    if (config["kafka"])
    {
        const auto kafka_node = config["kafka"];

        kafka_cfg_.bootstrap_servers =
            kafka_node["bootstrap_servers"]
                .as<std::string>(
                    kafka_cfg_.bootstrap_servers);

        kafka_cfg_.topic =
            kafka_node["topic"]
                .as<std::string>(
                    kafka_cfg_.topic);

        /*
         * 防止配置文件存在空字符串，
         * 导致 librdkafka 使用无效 broker 地址
         */
        if (kafka_cfg_.bootstrap_servers.empty())
        {
            kafka_cfg_.bootstrap_servers =
                "deploy_kafka:9092";
        }

        if (kafka_cfg_.topic.empty())
        {
            kafka_cfg_.topic =
                "gateway_logs";
        }
    }

    /*
     * 日志配置
     */
    if (config["log"])
    {
        auto log_node = config["log"];

        LogConfig lc;

        lc.level =
            log_node["level"]
                .as<std::string>("info");

        lc.file =
            log_node["file"]
                .as<std::string>(
                    "logs/gateway.log");

        lc.max_size =
            log_node["max_size"]
                .as<size_t>(
                    10 * 1024 * 1024);

        lc.max_files =
            log_node["max_files"]
                .as<size_t>(5);

        lc.console =
            log_node["console"]
                .as<bool>(true);

        log_cfg_ = lc;

        /*
         * 热更新日志级别
         */
        auto logger_ptr = Logger::get();

        if (logger_ptr != nullptr)
        {
            Logger::setLogLevel(lc.level);
        }
    }
}
catch (const std::exception& e)
{
    /*
     * 保持当前配置容错行为：配置加载失败不会直接让 Gateway 崩溃
     */
    (void)e;
}
catch (...)
{
}

}

LogConfig ConfigManager::getLogConfig()
{
std::shared_lock<std::shared_mutex> lock(mutex_);

return log_cfg_;

}

MySQLConfig ConfigManager::getMySQLConfig()
{
std::shared_lock<std::shared_mutex> lock(mutex_);

return mysql_cfg_;

}

KafkaConfig ConfigManager::getKafkaConfig()
{
std::shared_lock<std::shared_mutex> lock(mutex_);

return kafka_cfg_;

}

int ConfigManager::getInt(
const std::string& key,
int default_val)
{
std::shared_lock<std::shared_mutex> lock(mutex_);

auto it = int_configs_.find(key);

if (it != int_configs_.end())
{
    return it->second;
}

return default_val;

}

void ConfigManager::startAutoReload(int interval_sec)
{
if (running_)
{
return;
}

running_ = true;

std::thread(
    [this, interval_sec]()
    {
        reloadLoop(interval_sec);
    })
    .detach();

}

void ConfigManager::reloadLoop(int interval_sec)
{
while (running_)
{
try
{
load(file_);
}
catch (...)
{
}

    std::this_thread::sleep_for(
        std::chrono::seconds(interval_sec));
}

}