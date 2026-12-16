#include <muduo/net/EventLoop.h>
#include <muduo/net/EventLoopThread.h>
#include <muduo/net/TcpServer.h>
#include <muduo/net/Buffer.h>
#include <muduo/net/InetAddress.h>

#include <brpc/server.h>

#include "network/session_manager.h"

#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <utility>

#include "common/config_manager.h"
#include "common/context_holder.h"
#include "common/logger.h"
#include "common/request_context.h"
#include "common/signal_handler.h"
#include "common/trace.h"

#include "middleware/breaker/circuit_breaker.h"
#include "middleware/limiter/token_bucket.h"
#include "middleware/monitor/prometheus.h"

#include "network/server.h"
#include "game_server/game_server_node_manager.h"
#include "game_server/gateway_registry_service.h"
#include "common/config.h"

using namespace muduo;
using namespace muduo::net;

void onGatewayMessage(
    const TcpConnectionPtr& conn,
    Buffer* buf,
    Timestamp) {

    RequestContext ctx;

    ctx.trace_id = Trace::generateTraceId();

    ctx.start_time_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();

    ContextHolder::set(&ctx);

    Logger::get()->info(
        "trace_id={} new request",
        ctx.trace_id);

    int rate =
        ConfigManager::instance().getInt("rate_limit", 1000);

    static TokenBucket limiter(rate, rate);

    int threshold =
        ConfigManager::instance().getInt("breaker_threshold", 5);

    int window_ms =
        ConfigManager::instance().getInt("breaker_window", 10000);

    int open_ms =
        ConfigManager::instance().getInt("breaker_open", 5000);

    static CircuitBreaker breaker(
        threshold * 0.01,
        window_ms,
        open_ms);

    if (!limiter.allow()) {
        Logger::get()->warn(
            "trace_id={} rate limited",
            ctx.trace_id);
        return;
    }

    if (!breaker.allow()) {
        Logger::get()->error(
            "trace_id={} breaker open",
            ctx.trace_id);
        return;
    }

    auto start = std::chrono::steady_clock::now();

    std::string data = buf->retrieveAllAsString();

    conn->send(data);

    auto end = std::chrono::steady_clock::now();

    double ms =
        std::chrono::duration<double, std::milli>(end - start).count();

    auto& metrics = monitor::PrometheusMetrics::Instance();

    metrics.IncRecvPackets();
    metrics.IncSendPackets();

    metrics.IncRecvBytes(data.size());
    metrics.IncSendBytes(data.size());

    Logger::get()->info(
        "trace_id={} done cost={}ms",
        ctx.trace_id,
        ms);
}

void onMetricsRequest(
    const TcpConnectionPtr& conn,
    Buffer*,
    Timestamp) {

    auto& metrics = monitor::PrometheusMetrics::Instance();

    metrics.SetSessionCount(
        network::SessionManager::Instance().OnlineCount());

    const auto node_statuses =
        game_server::GameServerNodeManager::Instance().GetStatuses();
    uint64_t registered_nodes = 0;
    uint64_t healthy_nodes = 0;
    for (const auto& status : node_statuses) {
        if (status.enabled && status.registered) ++registered_nodes;
        if (status.enabled && status.registered && status.healthy) ++healthy_nodes;
    }
    metrics.SetGameServerNodeCounts(registered_nodes, healthy_nodes);

    std::string metrics_data = metrics.Export();

    std::string http_response =
        "HTTP/1.1 200 OK\r\n"
        "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
        "Connection: close\r\n"
        "Content-Length: "
        + std::to_string(metrics_data.size())
        + "\r\n\r\n"
        + metrics_data;

    conn->send(http_response);
    conn->shutdown();
}

int main() {

    if (!Config::instance().load("/app/config/dev.yaml")) {
        std::cerr
            << "Failed to load application config: /app/config/dev.yaml"
            << std::endl;
        return 1;
    }

    ConfigManager::instance().load("/app/config/dev.yaml");
    ConfigManager::instance().startAutoReload(5);

    LogConfig log_cfg = ConfigManager::instance().getLogConfig();
    Logger::init(log_cfg);

    Logger::get()->info("Logger initialized");

    auto& game_server_nodes = game_server::GameServerNodeManager::Instance();
    std::string node_manager_error;

    // Load configuration only. Network resolution and health checks run after
    // the Registry RPC listener is accepting GameServer registrations.
    if (!game_server_nodes.LoadFromYaml(
            "/app/config/dev.yaml", &node_manager_error)) {
        std::cerr << "Failed to load GameServerNodeManager configuration: "
                  << node_manager_error << std::endl;
        return 1;
    }

    gameserver::GatewayRegistryServiceImpl registry_service;
    brpc::Server registry_server;
    const int registry_port = game_server_nodes.options().registry_listen_port;

    if (registry_server.AddService(
            &registry_service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0 ||
        registry_server.Start(registry_port, nullptr) != 0) {
        std::cerr << "Failed to start Gateway GameServer registry on port "
                  << registry_port << std::endl;
        return 1;
    }

    // Start node health checks only after Registry is listening.
    if (!game_server_nodes.Start(&node_manager_error)) {
        std::cerr << "Failed to start GameServerNodeManager: "
                  << node_manager_error << std::endl;
        registry_server.Stop(1000);
        registry_server.Join();
        return 1;
    }

    // 游戏网关主事件循环，只负责 8080 业务服务
    EventLoop loop;
    network::Server server(&loop, 8080);

    // 指标服务使用独立线程和独立 EventLoop
    EventLoopThread metrics_loop_thread;
    EventLoop* metrics_loop = metrics_loop_thread.startLoop();

    // TcpServer 必须在其所属 EventLoop 线程中创建和启动
    std::promise<std::unique_ptr<TcpServer>> metrics_server_promise;
    auto metrics_server_future = metrics_server_promise.get_future();

    metrics_loop->runInLoop(
        [metrics_loop, &metrics_server_promise]() {

            auto metrics_server = std::make_unique<TcpServer>(
                metrics_loop,
                InetAddress(9090),
                "metrics");

            // 不再额外创建 IO 线程，直接使用独立的 metrics_loop
            metrics_server->setThreadNum(0);
            metrics_server->setMessageCallback(onMetricsRequest);

            metrics_server->start();

            metrics_server_promise.set_value(
                std::move(metrics_server));
        });

    std::unique_ptr<TcpServer> metrics_server =
        metrics_server_future.get();

    std::shared_ptr<std::function<void()>> shutdown_poll;
    std::atomic<bool> shutdown_requested{false};

    SignalHandler::init(
        [&loop, &server, &shutdown_poll, &shutdown_requested]() {

            if (shutdown_requested.exchange(
                    true,
                    std::memory_order_acq_rel)) {
                return;
            }

            loop.queueInLoop(
                [&loop, &server, &shutdown_poll]() {

                    server.BeginShutdown();

                    shutdown_poll =
                        std::make_shared<std::function<void()>>();

                    *shutdown_poll = [&loop, &server, &shutdown_poll]() {

                        if (server.ShutdownReady()) {
                            server.FinishShutdown();
                            loop.quit();
                            return;
                        }

                        loop.runAfter(0.01, *shutdown_poll);
                    };

                    loop.runAfter(0.01, *shutdown_poll);
                });
        });

    server.Start();

    Logger::get()->info("GameGateway 8080 启动成功");
    Logger::get()->info("Metrics 9090 独立事件循环启动成功");

    // 主线程只运行游戏网关事件循环
    loop.loop();

    server.Stop();

    // Stop accepting registrations before stopping the node registry.
    registry_server.Stop(1000);
    registry_server.Join();
    game_server_nodes.Stop();

    // 在 metrics_loop 所属线程中销毁 TcpServer
    // 销毁完成后再退出独立事件循环
    std::promise<void> metrics_shutdown_promise;
    auto metrics_shutdown_future =
        metrics_shutdown_promise.get_future();

    metrics_loop->runInLoop(
        [&metrics_server,
         metrics_loop,
         &metrics_shutdown_promise]() {

            metrics_server.reset();

            metrics_loop->quit();

            metrics_shutdown_promise.set_value();
        });

    metrics_shutdown_future.wait();

    Logger::get()->info("Server shutdown complete");

    return 0;
}
