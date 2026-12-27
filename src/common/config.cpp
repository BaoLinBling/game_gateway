#include "common/config.h"
#include <yaml-cpp/yaml.h>


Config& Config::instance() {
    static Config inst;
    return inst;
}


bool Config::load(const std::string& file) {
    try
    {
        YAML::Node root = YAML::LoadFile(file);

        auto g = root["gateway"];
        auto l = root["limiter"];
        auto b = root["breaker"];
        auto r = root["redis"];

        if(g)
        {
            if(g["zerocopy"])
                cfg_.zerocopy = g["zerocopy"].as<bool>();

            if(g["ratelimit"])
                cfg_.ratelimit = g["ratelimit"].as<bool>();

            if(g["circuitbreaker"])
                cfg_.circuitbreaker = g["circuitbreaker"].as<bool>();

            if(g["gateway_id"])
                cfg_.gateway_id = g["gateway_id"].as<std::string>();
        }

        if(l)
        {
            if(l["qps"])
                cfg_.qps = l["qps"].as<int>();

            if(l["burst"])
                cfg_.burst = l["burst"].as<int>();
        }

        if(b)
        {
            if(b["threshold"])
                cfg_.breaker_threshold =
                    b["threshold"].as<double>();

            if(b["window_ms"])
                cfg_.breaker_window_ms =
                    b["window_ms"].as<int>();

            if(b["open_time_ms"])
                cfg_.breaker_open_ms =
                    b["open_time_ms"].as<int>();
        }

        if(r)
        {
            if(r["host"])
                cfg_.redis_host =
                    r["host"].as<std::string>();

            if(r["port"])
                cfg_.redis_port =
                    r["port"].as<int>();

            if(r["session_ttl"])
                cfg_.session_ttl_sec =
                    r["session_ttl"].as<int>();

            if(r["password"])
                cfg_.redis_password =
                    r["password"].as<std::string>();

            if(r["db"])
                cfg_.redis_db =
                    r["db"].as<int>();

            if(r["pool_size"])
                cfg_.redis_pool_size =
                    r["pool_size"].as<int>();

            if(r["command_timeout_ms"])
                cfg_.redis_command_timeout_ms =
                    r["command_timeout_ms"].as<int>();

            if(r["heartbeat_interval_ms"])
                cfg_.redis_heartbeat_interval_ms =
                    r["heartbeat_interval_ms"].as<int>();

            if(r["reconnect_interval_ms"])
                cfg_.redis_reconnect_interval_ms =
                    r["reconnect_interval_ms"].as<int>();

            if(r["circuit_fail_threshold"])
                cfg_.redis_circuit_fail_threshold =
                    r["circuit_fail_threshold"].as<int>();

            if(r["circuit_open_ms"])
                cfg_.redis_circuit_open_ms =
                    r["circuit_open_ms"].as<int>();
        }

        if (cfg_.session_ttl_sec <= 0)
            return false;

        return true;
    }
    catch(const std::exception& e)
    {
        // 这里也可以换成 SPDLOG_ERROR
        return false;
    }
}

const GatewayConfig& Config::get() const {
    return cfg_;
}
