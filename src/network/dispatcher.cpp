
#include "network/dispatcher.h"
#include "middleware/monitor/prometheus.h"
#include <algorithm>
#include <thread>
#include <utility>

namespace network {
namespace {

std::size_t DefaultWorkerCount() {
    return std::max<std::size_t>(
        1, std::thread::hardware_concurrency());
}

}  // namespace

Dispatcher::Dispatcher(std::size_t worker_count,
                       std::size_t max_pending)
    : bus_(worker_count == 0 ? DefaultWorkerCount() : worker_count,
           max_pending,
           [this](MessageTask task) {
               ExecuteTask(std::move(task));
           }) {}

Dispatcher::~Dispatcher() {
    Shutdown(true);
    Clear();
}

void Dispatcher::Register(uint16_t cmd, MsgHandler handler) {
    if (!handler) {
        return;
    }

    std::unique_lock<std::shared_mutex> lock(mutex_);
    handlers_.insert_or_assign(cmd, std::move(handler));
}

bool Dispatcher::Dispatch(
    uint16_t cmd,
    const muduo::net::TcpConnectionPtr& conn,
    const PacketHeader& header,
    const std::string& payload) {
    return DispatchDetailed(cmd, conn, header, payload) ==
           DispatchResult::Accepted;
}

Dispatcher::DispatchResult Dispatcher::DispatchDetailed(
    uint16_t cmd,
    const muduo::net::TcpConnectionPtr& conn,
    const PacketHeader& header,
    const std::string& payload) {
    if (!conn) {
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::InvalidConnection;
    }

    if (header.cmd != cmd) {
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::InvalidCommand;
    }

    MsgHandler handler;

    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = handlers_.find(cmd);

        if (it == handlers_.end()) {
            dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
            return DispatchResult::InvalidCommand;
        }

        handler = it->second;
    }

    MessageTask task;
    task.conn = conn;
    task.header = header;
    task.payload = payload;
    task.handler = std::move(handler);
    task.enqueued_at = std::chrono::steady_clock::now();

    const auto result = bus_.PublishDetailed(std::move(task));

    switch (result) {
    case WorkerQueue::SubmitResult::Accepted:
        return DispatchResult::Accepted;

    case WorkerQueue::SubmitResult::InvalidTask:
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::InternalError;

    case WorkerQueue::SubmitResult::QueueFull:
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::QueueFull;

    case WorkerQueue::SubmitResult::Stopping:
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::Stopping;

    case WorkerQueue::SubmitResult::InternalError:
    default:
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return DispatchResult::InternalError;
    }
}

bool Dispatcher::DispatchInline(
    uint16_t cmd,
    const muduo::net::TcpConnectionPtr& conn,
    const PacketHeader& header,
    const std::string& payload) {
    if (!conn || header.cmd != cmd) {
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    MsgHandler handler;

    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = handlers_.find(cmd);

        if (it == handlers_.end()) {
            dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
            return false;
        }

        handler = it->second;
    }

    try {
        handler(conn, header, payload);
        dispatch_count_.fetch_add(1, std::memory_order_relaxed);
        return true;
    } catch (...) {
        dispatch_fail_count_.fetch_add(1, std::memory_order_relaxed);
        throw;
    }
}

void Dispatcher::ExecuteTask(MessageTask task)
{
    using Clock = std::chrono::steady_clock;

    const auto started_at = Clock::now();

    const double queue_wait_seconds =
        std::chrono::duration<double>(
            started_at - task.enqueued_at).count();

    monitor::PrometheusMetrics::Instance()
        .ObserveWorkerQueueWait(queue_wait_seconds);

    if (!task.conn || !task.handler) {
        dispatch_fail_count_.fetch_add(
            1, std::memory_order_relaxed);
        return;
    }

    // 任务等待期间连接可能已经断开
    if (!task.conn->connected()) {
        dispatch_fail_count_.fetch_add(
            1, std::memory_order_relaxed);
        return;
    }

    const auto handler_started_at = Clock::now();

    try {
        task.handler(task.conn, task.header, task.payload);

        const double handler_seconds =
            std::chrono::duration<double>(
                Clock::now() - handler_started_at).count();

        monitor::PrometheusMetrics::Instance()
            .ObserveHandlerDuration(handler_seconds);

        dispatch_count_.fetch_add(
            1, std::memory_order_relaxed);
    }
    catch (...) {
        const double handler_seconds =
            std::chrono::duration<double>(
                Clock::now() - handler_started_at).count();

        monitor::PrometheusMetrics::Instance()
            .ObserveHandlerDuration(handler_seconds);

        dispatch_fail_count_.fetch_add(
            1, std::memory_order_relaxed);

        throw;
    }
}

void Dispatcher::Shutdown(bool drain) {
    bus_.Shutdown(drain);
}

size_t Dispatcher::HandlerCount() const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return handlers_.size();
}

bool Dispatcher::HasHandler(uint16_t cmd) const {
    std::shared_lock<std::shared_mutex> lock(mutex_);
    return handlers_.find(cmd) != handlers_.end();
}

void Dispatcher::Clear() {
    std::unique_lock<std::shared_mutex> lock(mutex_);
    handlers_.clear();
}

uint64_t Dispatcher::DispatchCount() const noexcept {
    return dispatch_count_.load(std::memory_order_relaxed);
}

uint64_t Dispatcher::DispatchFailCount() const noexcept {
    return dispatch_fail_count_.load(std::memory_order_relaxed);
}

uint64_t Dispatcher::QueueRejectedCount() const noexcept {
    return bus_.Rejected();
}

uint64_t Dispatcher::AcceptedCount() const noexcept {
    return bus_.Accepted();
}

size_t Dispatcher::PendingTasks() const {
    return bus_.Pending();
}

size_t Dispatcher::ActiveWorkers() const {
    return bus_.Active();
}

}  // namespace network
