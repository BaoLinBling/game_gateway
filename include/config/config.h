#pragma once

#include <string>

struct JwtConfig
{
    std::string secret;
};

struct NetworkConfig
{
    int port = 9000;
    std::string byte_order = "big_endian";
};

struct MysqlConfig
{
    std::string host;
    int port = 3306;
    std::string user;
    std::string password;
    std::string db;
    int pool_size = 8;
};

struct RedisConfig
{
    std::string host;
    int port = 6379;
    int session_ttl = 3600;
};

struct KafkaConfig
{
    std::string bootstrap_servers;
    std::string topic;
};

struct BrpcConfig
{
    std::string endpoint;
};

struct PerfConfig
{
    int target_qps = 10000;
};

struct GatewayConfig
{
    std::string gateway_id = "gw-1";
};

struct AppConfig
{
    JwtConfig jwt;
    NetworkConfig network;
    MysqlConfig mysql;
    RedisConfig redis;
    KafkaConfig kafka;
    BrpcConfig brpc;
    PerfConfig perf;
    GatewayConfig gateway;
};

bool LoadConfig(const std::string& path);

AppConfig& GetConfig();