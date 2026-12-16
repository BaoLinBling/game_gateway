#include "middleware/monitor/prometheus.h"

#include <array>
#include <cstddef>
#include <sstream>

namespace monitor {
namespace {

constexpr std::array<double, 10> kHistogramBounds{
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0
};

constexpr std::array<const char*, 10> kHistogramLabels{
    "0.001",
    "0.0025",
    "0.005",
    "0.01",
    "0.025",
    "0.05",
    "0.1",
    "0.25",
    "0.5",
    "1.0"
};

}  // namespace

PrometheusMetrics&
PrometheusMetrics::Instance()
{
    static PrometheusMetrics m;
    return m;
}

// Connection

void PrometheusMetrics::IncConnection()
{
    ++connections_;
}

void PrometheusMetrics::DecConnection()
{
    --connections_;
}

// Packet

void PrometheusMetrics::IncRecvPackets()
{
    ++recv_packets_;
}

void PrometheusMetrics::IncSendPackets()
{
    ++send_packets_;
}

void PrometheusMetrics::IncRecvBytes(uint64_t bytes)
{
    recv_bytes_ += bytes;
}

void PrometheusMetrics::IncSendBytes(uint64_t bytes)
{
    send_bytes_ += bytes;
}

// Heartbeat

void PrometheusMetrics::IncHeartbeatTimeout()
{
    ++heartbeat_timeout_;
}

// Login

void PrometheusMetrics::IncLoginSuccess()
{
    ++login_success_;
}

void PrometheusMetrics::IncLoginFail()
{
    ++login_fail_;
}

// Reconnect

void PrometheusMetrics::IncReconnectSuccess()
{
    ++reconnect_success_;
}

void PrometheusMetrics::IncReconnectFail()
{
    ++reconnect_fail_;
}

// Kick

void PrometheusMetrics::IncKick()
{
    ++kick_total_;
}

// Queue gauges

void PrometheusMetrics::SetWorkerQueuePending(uint64_t count)
{
    worker_queue_pending_.store(
        static_cast<int64_t>(count),
        std::memory_order_relaxed);
}

void PrometheusMetrics::SetWorkerActive(uint64_t count)
{
    worker_active_.store(
        static_cast<int64_t>(count),
        std::memory_order_relaxed);
}

void PrometheusMetrics::SetResponseQueuePending(uint64_t count)
{
    response_queue_pending_.store(
        static_cast<int64_t>(count),
        std::memory_order_relaxed);
}

// Message pipeline counters

void PrometheusMetrics::SetMessageBusAccepted(uint64_t count)
{
    message_bus_accepted_.store(
        count,
        std::memory_order_relaxed);
}

void PrometheusMetrics::SetMessageBusRejected(uint64_t count)
{
    message_bus_rejected_.store(
        count,
        std::memory_order_relaxed);
}

void PrometheusMetrics::SetDispatchCompleted(uint64_t count)
{
    dispatch_completed_.store(
        count,
        std::memory_order_relaxed);
}

void PrometheusMetrics::SetDispatchFailed(uint64_t count)
{
    dispatch_failed_.store(
        count,
        std::memory_order_relaxed);
}

// Response queue

void PrometheusMetrics::IncResponseEnqueueRejected()
{
    ++response_enqueue_rejected_;
}

// Session

void PrometheusMetrics::SetSessionCount(uint64_t count)
{
    sessions_.store(
        static_cast<int64_t>(count),
        std::memory_order_relaxed);
}

// Histogram implementation

void PrometheusMetrics::Histogram::Observe(double seconds) noexcept
{
    if (seconds < 0.0) {
        return;
    }

    std::size_t index = 0;

    while (index < kHistogramBounds.size() &&
           seconds > kHistogramBounds[index]) {
        ++index;
    }

    buckets[index].fetch_add(
        1,
        std::memory_order_relaxed);

    count.fetch_add(
        1,
        std::memory_order_relaxed);

    // sum.fetch_add(
    //     seconds,
    //     std::memory_order_relaxed);

    double current = sum.load(std::memory_order_relaxed);

    /*
    执行逻辑：读取当前 sum，尝试将 sum 更新为 current + seconds，如果更新成功，退出循环，如果更新失败，compare_exchange_weak() 会把最新的 sum 写回 current，然后重新计算并重试
    */
    while (!sum.compare_exchange_weak(
        current,
        current + seconds,
        std::memory_order_relaxed,
        std::memory_order_relaxed))
    {
        // empty block 空语句块
        // 当compare_exchage_weak()因为并发竞争而失败时
        // 循环会自动测试
        // 不需要在循环体内执行其他操作
    }
}

// Histogram observation

void PrometheusMetrics::ObserveWorkerQueueWait(double seconds) noexcept
{
    worker_queue_wait_.Observe(seconds);
}

void PrometheusMetrics::ObserveHandlerDuration(double seconds) noexcept
{
    handler_duration_.Observe(seconds);
}

void PrometheusMetrics::ObserveResponseQueueWait(double seconds) noexcept
{
    response_queue_wait_.Observe(seconds);
}

void PrometheusMetrics::ObserveRedisOperation(double seconds) noexcept
{
    redis_operation_duration_.Observe(seconds);
}

void PrometheusMetrics::ObserveMySQLQuery(double seconds) noexcept
{
    mysql_query_duration_.Observe(seconds);
}

void PrometheusMetrics::IncRpcRequests() noexcept { ++rpc_requests_; }
void PrometheusMetrics::IncRpcSuccess() noexcept { ++rpc_success_; }
void PrometheusMetrics::IncRpcFailure() noexcept { ++rpc_failed_; }
void PrometheusMetrics::IncRpcBusinessFailure() noexcept { ++rpc_business_failed_; }
void PrometheusMetrics::IncRpcTimeout() noexcept { ++rpc_timeout_; }
void PrometheusMetrics::IncRpcInFlight() noexcept { ++rpc_inflight_; }
void PrometheusMetrics::DecRpcInFlight() noexcept {
    auto current = rpc_inflight_.load(std::memory_order_relaxed);
    while (current > 0 && !rpc_inflight_.compare_exchange_weak(
        current, current - 1, std::memory_order_relaxed,
        std::memory_order_relaxed)) {}
}
void PrometheusMetrics::ObserveRpcDuration(double seconds) noexcept {
    rpc_duration_.Observe(seconds);
}
void PrometheusMetrics::SetGameServerNodeCounts(
    uint64_t total, uint64_t healthy) noexcept {
    gameserver_nodes_.store(static_cast<int64_t>(total), std::memory_order_relaxed);
    gameserver_healthy_nodes_.store(
        static_cast<int64_t>(healthy), std::memory_order_relaxed);
}

// Export

std::string
PrometheusMetrics::Export()
{
    std::stringstream ss;

    // Gauge

    ss
        << "# TYPE gateway_connections gauge\n"
        << "gateway_connections "
        << connections_.load()
        << "\n";

    ss
        << "# TYPE gateway_sessions gauge\n"
        << "gateway_sessions "
        << sessions_.load()
        << "\n";

    ss
        << "# TYPE gateway_worker_queue_pending gauge\n"
        << "gateway_worker_queue_pending "
        << worker_queue_pending_.load()
        << "\n";

    ss
        << "# TYPE gateway_worker_active gauge\n"
        << "gateway_worker_active "
        << worker_active_.load()
        << "\n";

    ss
        << "# TYPE gateway_response_queue_pending gauge\n"
        << "gateway_response_queue_pending "
        << response_queue_pending_.load()
        << "\n";

    ss
        << "# TYPE gateway_gameserver_nodes gauge\n"
        << "gateway_gameserver_nodes " << gameserver_nodes_.load() << "\n"
        << "# TYPE gateway_gameserver_healthy_nodes gauge\n"
        << "gateway_gameserver_healthy_nodes "
        << gameserver_healthy_nodes_.load() << "\n"
        << "# TYPE gateway_rpc_inflight gauge\n"
        << "gateway_rpc_inflight " << rpc_inflight_.load() << "\n";

    // Counter
    ss
        << "# TYPE gateway_rpc_requests_total counter\n"
        << "gateway_rpc_requests_total " << rpc_requests_.load() << "\n"
        << "# TYPE gateway_rpc_success_total counter\n"
        << "gateway_rpc_success_total " << rpc_success_.load() << "\n"
        << "# TYPE gateway_rpc_failed_total counter\n"
        << "gateway_rpc_failed_total " << rpc_failed_.load() << "\n"
        << "# TYPE gateway_rpc_business_failed_total counter\n"
        << "gateway_rpc_business_failed_total "
        << rpc_business_failed_.load() << "\n"
        << "# TYPE gateway_rpc_timeout_total counter\n"
        << "gateway_rpc_timeout_total " << rpc_timeout_.load() << "\n";

    ss
        << "# TYPE gateway_recv_packets counter\n"
        << "gateway_recv_packets "
        << recv_packets_.load()
        << "\n";

    ss
        << "# TYPE gateway_send_packets counter\n"
        << "gateway_send_packets "
        << send_packets_.load()
        << "\n";

    ss
        << "# TYPE gateway_recv_bytes counter\n"
        << "gateway_recv_bytes "
        << recv_bytes_.load()
        << "\n";

    ss
        << "# TYPE gateway_send_bytes counter\n"
        << "gateway_send_bytes "
        << send_bytes_.load()
        << "\n";

    ss
        << "# TYPE gateway_heartbeat_timeout counter\n"
        << "gateway_heartbeat_timeout "
        << heartbeat_timeout_.load()
        << "\n";

    ss
        << "# TYPE gateway_login_success counter\n"
        << "gateway_login_success "
        << login_success_.load()
        << "\n";

    ss
        << "# TYPE gateway_login_fail counter\n"
        << "gateway_login_fail "
        << login_fail_.load()
        << "\n";

    ss
        << "# TYPE gateway_reconnect_success counter\n"
        << "gateway_reconnect_success "
        << reconnect_success_.load()
        << "\n";

    ss
        << "# TYPE gateway_reconnect_fail counter\n"
        << "gateway_reconnect_fail "
        << reconnect_fail_.load()
        << "\n";

    ss
        << "# TYPE gateway_kick_total counter\n"
        << "gateway_kick_total "
        << kick_total_.load()
        << "\n";

    ss
        << "# TYPE gateway_message_bus_accepted_total counter\n"
        << "gateway_message_bus_accepted_total "
        << message_bus_accepted_.load()
        << "\n";

    ss
        << "# TYPE gateway_message_bus_rejected_total counter\n"
        << "gateway_message_bus_rejected_total "
        << message_bus_rejected_.load()
        << "\n";

    ss
        << "# TYPE gateway_dispatch_completed_total counter\n"
        << "gateway_dispatch_completed_total "
        << dispatch_completed_.load()
        << "\n";

    ss
        << "# TYPE gateway_dispatch_failed_total counter\n"
        << "gateway_dispatch_failed_total "
        << dispatch_failed_.load()
        << "\n";

    ss
        << "# TYPE gateway_response_enqueue_rejected_total counter\n"
        << "gateway_response_enqueue_rejected_total "
        << response_enqueue_rejected_.load()
        << "\n";

    // Histogram exporter

    const auto append_histogram =
        [&ss](const char* name, const Histogram& histogram)
    {
        uint64_t cumulative = 0;

        for (std::size_t i = 0; i < kHistogramBounds.size(); ++i) {
            cumulative += histogram.buckets[i].load(
                std::memory_order_relaxed);

            ss << name
               << "_bucket{le=\""
               << kHistogramLabels[i]
               << "\"} "
               << cumulative
               << "\n";
        }

        cumulative += histogram.buckets[10].load(
            std::memory_order_relaxed);

        ss << name
           << "_bucket{le=\"+Inf\"} "
           << cumulative
           << "\n";

        ss << name
           << "_sum "
           << histogram.sum.load(std::memory_order_relaxed)
           << "\n";

        ss << name
           << "_count "
           << histogram.count.load(std::memory_order_relaxed)
           << "\n";
    };

    // WorkerQueue wait time

    ss
        << "# TYPE gateway_worker_queue_wait_seconds histogram\n";

    append_histogram(
        "gateway_worker_queue_wait_seconds",
        worker_queue_wait_);

    // Business Handler duration

    ss
        << "# TYPE gateway_handler_duration_seconds histogram\n";

    append_histogram(
        "gateway_handler_duration_seconds",
        handler_duration_);

    // ResponseQueue wait time

    ss
        << "# TYPE gateway_response_queue_wait_seconds histogram\n";

    append_histogram(
        "gateway_response_queue_wait_seconds",
        response_queue_wait_);

    // Redis operation duration

    ss
        << "# TYPE gateway_redis_operation_duration_seconds histogram\n";

    append_histogram(
        "gateway_redis_operation_duration_seconds",
        redis_operation_duration_);

    // MySQL query duration

    ss
        << "# TYPE gateway_mysql_query_duration_seconds histogram\n";

    append_histogram(
        "gateway_mysql_query_duration_seconds",
        mysql_query_duration_);

    // Gateway -> GameServer RPC duration
    ss
        << "# TYPE gateway_rpc_duration_seconds histogram\n";
    append_histogram("gateway_rpc_duration_seconds", rpc_duration_);

    return ss.str();
}

}  // namespace monitor