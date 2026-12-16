#include "middleware/monitor/prometheus.h"

#include <gtest/gtest.h>

TEST(GatewayMetrics, ExportsRpcAndGameServerMetrics) {
    auto& metrics = monitor::PrometheusMetrics::Instance();
    metrics.IncRpcRequests();
    metrics.IncRpcSuccess();
    metrics.IncRpcFailure();
    metrics.IncRpcBusinessFailure();
    metrics.IncRpcTimeout();
    metrics.IncRpcInFlight();
    metrics.DecRpcInFlight();
    metrics.ObserveRpcDuration(0.012);
    metrics.SetGameServerNodeCounts(3, 2);

    const std::string exported = metrics.Export();
    EXPECT_NE(exported.find("gateway_rpc_requests_total"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_success_total"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_failed_total"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_business_failed_total"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_timeout_total"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_duration_seconds_bucket"), std::string::npos);
    EXPECT_NE(exported.find("gateway_rpc_inflight 0"), std::string::npos);
    EXPECT_NE(exported.find("gateway_gameserver_nodes 3"), std::string::npos);
    EXPECT_NE(exported.find("gateway_gameserver_healthy_nodes 2"), std::string::npos);
}
