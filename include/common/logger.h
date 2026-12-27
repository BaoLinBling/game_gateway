#pragma once
#include <memory>
#include <spdlog/spdlog.h>
#include "common/config_manager.h"


class Logger {
public:
    static void init(const LogConfig& cfg);
    static std::shared_ptr<spdlog::logger>& get();
    static void setLogLevel(const std::string& level_str);

private:
    static std::shared_ptr<spdlog::logger> logger_;
    static spdlog::level::level_enum strToLevel(const std::string& s);
};