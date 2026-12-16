
#pragma once

#include <atomic>
#include <mutex>
#include <string>

#include <brpc/channel.h>

class BrpcClient final {
public:
    struct Options {
        int timeout_ms = 500;
        int max_retry = 0;
        std::string protocol = "baidu_std";
        std::string connection_type;
    };

    BrpcClient() = default;
    ~BrpcClient() = default;

    BrpcClient(const BrpcClient&) = delete;
    BrpcClient& operator=(const BrpcClient&) = delete;

    // 初始化真实 bRPC Channel一个 BrpcClient 对应一个服务端 endpoint
    bool Init(
        const std::string& endpoint,
        const Options& options,
        std::string* error = nullptr);

    // 返回已初始化的 Channel，供生成的 Protobuf Service Stub 使用
    // bRPC Channel 支持被多个工作线程并发使用
    brpc::Channel* channel() noexcept;

    bool initialized() const noexcept;

private:
    brpc::Channel channel_;
    std::atomic<bool> initialized_{false};
    std::mutex init_mutex_;
};
