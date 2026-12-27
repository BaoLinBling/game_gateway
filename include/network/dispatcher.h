#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include <muduo/net/TcpConnection.h>
#include "network/codec.h"
#include "network/message_bus.h"

namespace network {

using MsgHandler = MessageTaskHandler;

class Dispatcher {
public:

enum class DispatchResult {
    Accepted,
    InvalidConnection,
    InvalidCommand,
    QueueFull,
    Stopping,
    InternalError
};

    DispatchResult DispatchDetailed(
                uint16_t cmd,
                const muduo::net::TcpConnectionPtr& conn,
                const PacketHeader& header,
                const std::string& payload);

    explicit Dispatcher(std::size_t worker_count = 0,
                        std::size_t max_pending = 65536);
    ~Dispatcher();

    Dispatcher(const Dispatcher&) = delete;
    Dispatcher& operator=(const Dispatcher&) = delete;

    void Register(uint16_t cmd, MsgHandler handler);
    bool Dispatch(uint16_t cmd,
                  const muduo::net::TcpConnectionPtr& conn,
                  const PacketHeader& header,
                  const std::string& payload);
    bool DispatchInline(uint16_t cmd,
                        const muduo::net::TcpConnectionPtr& conn,
                        const PacketHeader& header,
                        const std::string& payload);
    void Shutdown(bool drain = true);

    size_t HandlerCount() const;
    bool HasHandler(uint16_t cmd) const;
    void Clear();
    uint64_t DispatchCount() const noexcept;
    uint64_t DispatchFailCount() const noexcept;
    uint64_t QueueRejectedCount() const noexcept;
    uint64_t AcceptedCount() const noexcept;
    size_t PendingTasks() const;
    size_t ActiveWorkers() const;

private:

    void ExecuteTask(MessageTask task);

    mutable std::shared_mutex mutex_;
    std::unordered_map<uint16_t, MsgHandler> handlers_;
    std::atomic<uint64_t> dispatch_count_{0};
    std::atomic<uint64_t> dispatch_fail_count_{0};
    MessageBus bus_;
};

}  // namespace network
