#pragma once
#include<array>
#include <atomic>
#include <string>
#include <cstdint>
#include<cstddef>

namespace monitor {

class PrometheusMetrics {
public:

    static PrometheusMetrics& Instance();

    // Connection
    void IncConnection();
    void DecConnection();

    // Packet
    void IncRecvPackets();
    void IncSendPackets();

    void IncRecvBytes(uint64_t bytes);
    void IncSendBytes(uint64_t bytes);

    // Heartbeat
    void IncHeartbeatTimeout();

    // Login
    void IncLoginSuccess();
    void IncLoginFail();

    // Reconnect
    void IncReconnectSuccess();
    void IncReconnectFail();

    // Kick
    void IncKick();

    // Session
    // void IncSession();
    // void DecSession();
    void SetSessionCount(uint64_t count);

    // Export
    std::string Export();

    // Queue gauges
    void SetWorkerQueuePending(uint64_t count);
    void SetWorkerActive(uint64_t count);
    void SetResponseQueuePending(uint64_t count);

    // Message pipeline counters
    void SetMessageBusAccepted(uint64_t count);
    void SetMessageBusRejected(uint64_t count);
    void SetDispatchCompleted(uint64_t count);
    void SetDispatchFailed(uint64_t count);

    // Response queue failures
    void IncResponseEnqueueRejected();

    // Latency histograms, unit: seconds
    void ObserveWorkerQueueWait(double seconds) noexcept;
    void ObserveHandlerDuration(double seconds) noexcept;
    void ObserveResponseQueueWait(double seconds) noexcept;
    void ObserveRedisOperation(double seconds) noexcept;
    void ObserveMySQLQuery(double seconds) noexcept;

    // Gateway -> GameServer RPC metrics.
    void IncRpcRequests() noexcept;
    void IncRpcSuccess() noexcept;
    void IncRpcFailure() noexcept;
    void IncRpcBusinessFailure() noexcept;
    void IncRpcTimeout() noexcept;
    void IncRpcInFlight() noexcept;
    void DecRpcInFlight() noexcept;
    void ObserveRpcDuration(double seconds) noexcept;
    void SetGameServerNodeCounts(uint64_t total, uint64_t healthy) noexcept;

private:
struct Histogram {
    static constexpr std::size_t kBucketCount = 11;

    std::array<std::atomic<uint64_t>, kBucketCount> buckets{};
    std::atomic<uint64_t> count{0};
    std::atomic<double> sum{0.0};

    void Observe(double seconds) noexcept;
};

    Histogram worker_queue_wait_;
    Histogram handler_duration_;
    Histogram response_queue_wait_;
    Histogram redis_operation_duration_;
    Histogram mysql_query_duration_;
    Histogram rpc_duration_;

    // 当前连接数(Gauge)
    std::atomic<int64_t>
        connections_{0};

    // 当前Session数(Gauge)
    std::atomic<int64_t>
        sessions_{0};

    // Counter
    std::atomic<uint64_t>
        recv_packets_{0};

    std::atomic<uint64_t>
        send_packets_{0};

    std::atomic<uint64_t>
        recv_bytes_{0};

    std::atomic<uint64_t>
        send_bytes_{0};

    std::atomic<uint64_t>
        heartbeat_timeout_{0};

    std::atomic<uint64_t>
        login_success_{0};

    std::atomic<uint64_t>
        login_fail_{0};

    std::atomic<uint64_t>
        reconnect_success_{0};

    std::atomic<uint64_t>
        reconnect_fail_{0};

    std::atomic<uint64_t>
        kick_total_{0};

    // Queue gauges
    std::atomic<int64_t> worker_queue_pending_{0};
    std::atomic<int64_t> worker_active_{0};
    std::atomic<int64_t> response_queue_pending_{0};

    // Message pipeline counters
    std::atomic<uint64_t> message_bus_accepted_{0};
    std::atomic<uint64_t> message_bus_rejected_{0};
    std::atomic<uint64_t> dispatch_completed_{0};
    std::atomic<uint64_t> dispatch_failed_{0};

    // Response queue failures
    std::atomic<uint64_t> response_enqueue_rejected_{0};

    std::atomic<uint64_t> rpc_requests_{0};
    std::atomic<uint64_t> rpc_success_{0};
    std::atomic<uint64_t> rpc_failed_{0};
    std::atomic<uint64_t> rpc_business_failed_{0};
    std::atomic<uint64_t> rpc_timeout_{0};
    std::atomic<int64_t> rpc_inflight_{0};
    std::atomic<int64_t> gameserver_nodes_{0};
    std::atomic<int64_t> gameserver_healthy_nodes_{0};
};

}