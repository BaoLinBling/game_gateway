#include "common/logger.h"
#include <spdlog/sinks/stdout_color_sinks.h>
#include <spdlog/sinks/rotating_file_sink.h>
#include <filesystem>


std::shared_ptr<spdlog::logger> Logger::logger_ = nullptr;

spdlog::level::level_enum Logger::strToLevel(const std::string& s)
{
    if (s == "trace") return spdlog::level::trace;
    if (s == "debug") return spdlog::level::debug;
    if (s == "info") return spdlog::level::info;
    if (s == "warn") return spdlog::level::warn;
    if (s == "error") return spdlog::level::err;
    if (s == "critical") return spdlog::level::critical;
    return spdlog::level::info;
}

void Logger::init(const LogConfig& cfg) {
    if (logger_) return;

    // 提取日志目录
    std::filesystem::path log_file_path(cfg.file);
    auto log_dir = log_file_path.parent_path();
    std::filesystem::create_directories(log_dir);

    std::vector<spdlog::sink_ptr> sinks;

    if (cfg.console)
    {
        auto console_sink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        sinks.push_back(console_sink);
    }

    auto file_sink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(
        cfg.file,
        cfg.max_size,
        cfg.max_files
    );
    sinks.push_back(file_sink);

    logger_ = std::make_shared<spdlog::logger>("gateway", sinks.begin(), sinks.end());
    logger_->set_level(strToLevel(cfg.level));
    logger_->set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%l] %v");

    spdlog::register_logger(logger_);
}

std::shared_ptr<spdlog::logger>& Logger::get() {
    return logger_;
}

void Logger::setLogLevel(const std::string& level_str)
{
    if (!logger_)
    {
        return;
    }
    auto lvl = strToLevel(level_str);
    logger_->set_level(lvl);
    //logger_->info("Log level hot-reload to: {}", level_str);
    //logger_->debug("Log level hot-reload to: {}", level_str);
}