#include "network/message_bus.h"

#include <cstdint>
#include <functional>
#include <stdexcept>
#include <utility>

#include <spdlog/spdlog.h>

namespace network {

MessageBus::MessageBus(std::size_t worker_count,
                       std::size_t max_pending,
                       Handler handler)
    : handler_(std::move(handler)),
      workers_(worker_count, max_pending) {
    if (!handler_) {
        throw std::invalid_argument("MessageBus handler must be set");
    }
}

MessageBus::~MessageBus() {
    Shutdown(true);
}

bool MessageBus::Publish(MessageTask task)
{
    return PublishDetailed(std::move(task)) ==
           WorkerQueue::SubmitResult::Accepted;
}

WorkerQueue::SubmitResult MessageBus::PublishDetailed(MessageTask task)
{
    if (stopping_.load(std::memory_order_acquire)) {
        rejected_.fetch_add(1, std::memory_order_relaxed);
        return WorkerQueue::SubmitResult::Stopping;
    }

    if (!task.conn || !task.handler) {
        rejected_.fetch_add(1, std::memory_order_relaxed);
        return WorkerQueue::SubmitResult::InvalidTask;
    }

    const auto lane_key = std::hash<const void*>{}(task.conn.get());

    const auto result = workers_.SubmitDetailed(
        lane_key,
        [this, task = std::move(task)]() mutable {
            handler_(std::move(task));
        });

    if (result == WorkerQueue::SubmitResult::Accepted) {
        accepted_.fetch_add(1, std::memory_order_relaxed);
    } else {
        rejected_.fetch_add(1, std::memory_order_relaxed);
    }

    return result;
}

bool MessageBus::Shutdown(bool drain) {
    if (!workers_.Shutdown(drain)) {
        return false;
    }

    stopping_.store(true, std::memory_order_release);
    return true;
}

std::uint64_t MessageBus::Accepted() const noexcept {
    return accepted_.load(std::memory_order_relaxed);
}

std::uint64_t MessageBus::Rejected() const noexcept {
    return rejected_.load(std::memory_order_relaxed);
}

std::size_t MessageBus::Pending() const {
    return workers_.Pending();
}

std::size_t MessageBus::Active() const {
    return workers_.Active();
}

}  // namespace network
