#pragma once

#include <atomic>
#include <cstddef>
#include <functional>
#include <memory>

#include "network/message_task.h"
#include "network/worker_queue.h"

namespace network {

class MessageBus {
public:

    WorkerQueue::SubmitResult PublishDetailed(MessageTask task);
    using Handler = std::function<void(MessageTask)>;

    MessageBus(std::size_t worker_count,
               std::size_t max_pending,
               Handler handler);
    ~MessageBus();

    MessageBus(const MessageBus&) = delete;
    MessageBus& operator=(const MessageBus&) = delete;

    bool Publish(MessageTask task);
    //void Shutdown(bool drain = true);
    // 必须从非 MessageBus 工作线程调用
    // 返回 true 表示底层 WorkerQueue 已完成关停
    bool Shutdown(bool drain = true);

    std::uint64_t Accepted() const noexcept;
    std::uint64_t Rejected() const noexcept;
    std::size_t Pending() const;
    std::size_t Active() const;

private:
    Handler handler_;
    WorkerQueue workers_;
    std::atomic<bool> stopping_{false};
    std::atomic<std::uint64_t> accepted_{0};
    std::atomic<std::uint64_t> rejected_{0};
};

}  // namespace network
