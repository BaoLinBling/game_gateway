#pragma once

#include <string>

struct GatewayConfig {
    bool zerocopy = true;
    bool ratelimit = true;
    bool circuitbreaker = true;

    int qps = 5000;
    int burst = 10000;

    double breaker_threshold = 0.05;
    int breaker_window_ms = 10000;
    int breaker_open_ms = 5000;

    std::string gateway_id = "gw-1";

    // Redis
    std::string redis_host = "127.0.0.1";
    int redis_port = 6379;
    // Offline/revoked Session retention window for reconnect and stale-token rejection.
    int session_ttl_sec = 3600;
    std::string redis_password;
    int redis_db = 0;

    int redis_pool_size = 8;
    int redis_command_timeout_ms = 200;
    int redis_heartbeat_interval_ms = 3000;
    int redis_reconnect_interval_ms = 3000;
    int redis_circuit_fail_threshold = 10;
    int redis_circuit_open_ms = 5000;
};

class Config {
public:
    static Config& instance();

    bool load(const std::string& file);

    const GatewayConfig& get() const;

private:
    GatewayConfig cfg_;
};