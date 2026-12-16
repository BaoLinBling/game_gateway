
#pragma once

#include <atomic>
#include <cstddef>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>

// 日志配置
struct LogConfig
{
std::string level;
std::string file;
size_t max_size = 10 * 1024 * 1024;
size_t max_files = 5;
bool console = true;
};

// MySQL 配置
struct MySQLConfig
{
// 配置缺失时使用 Docker 服务名作为默认值，避免配置加载失败后错误连接宿主机 localhost
std::string host = "deploy_mysql";
int port = 3306;

std::string user = "root";
std::string password = "secret";
std::string db = "game_gateway";

int pool_size = 8;

};

// Kafka 配置
struct KafkaConfig
{
// Docker Compose 网络中的 Kafka 服务名
// 如果 dev.yaml 没有配置，则默认使用 deploy_kafka:9092
std::string bootstrap_servers = "deploy_kafka:9092";

std::string topic = "gateway_logs";

};

class ConfigManager
{
public:
static ConfigManager& instance();

void load(const std::string& file);

void startAutoReload(int interval_sec = 5);

int getInt(
    const std::string& key,
    int default_val);

LogConfig getLogConfig();

MySQLConfig getMySQLConfig();

KafkaConfig getKafkaConfig();

private:
void reloadLoop(int interval_sec);

private:
std::unordered_map<std::string, int> int_configs_;

LogConfig log_cfg_;

MySQLConfig mysql_cfg_;

KafkaConfig kafka_cfg_;

std::shared_mutex mutex_;

std::string file_;

std::atomic<bool> running_{false};

std::thread reload_thread_;

};