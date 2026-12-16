
#include "game_server/game_server_node_manager.h"

#include <chrono>
#include <iostream>
#include <string>
#include <thread>

namespace {

bool WaitForHealthyNode(
    game_server::GameServerNodeManager& manager,
    const std::string& node_id,
    int timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeout_ms);

    while (std::chrono::steady_clock::now() < deadline) {
        if (manager.IsHealthy(node_id)) {
            return true;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    return manager.IsHealthy(node_id);
}

}  // namespace

int main(int argc, char* argv[]) {
    const std::string config_path =
        argc >= 2 ? argv[1] : "config/dev.yaml";

    auto& manager = game_server::GameServerNodeManager::Instance();
    std::string error;

    if (!manager.LoadFromYaml(config_path, &error)) {
        std::cerr << "LoadFromYaml failed: " << error << '\n';
        return 1;
    }

    if (!manager.Start(&error)) {
        std::cerr << "Node manager start failed: " << error << '\n';
        return 1;
    }

    if (!manager.RegisterNode(
            "smoke-node",
            "127.0.0.1:19000",
            "smoke-instance",
            &error)) {
        std::cerr << "RegisterNode failed: " << error << '\n';
        manager.Stop();
        return 1;
    }

    if (!manager.HeartbeatNode(
            "smoke-node", "127.0.0.1:19000",
            "smoke-instance", 1, &error) ||
        !manager.HeartbeatNode(
            "smoke-node", "127.0.0.1:19000",
            "smoke-instance", 2, &error)) {
        std::cerr << "HeartbeatNode failed: " << error << '\n';
        manager.Stop();
        return 1;
    }

    if (manager.HeartbeatNode(
            "smoke-node", "127.0.0.1:19000",
            "smoke-instance", 1, nullptr)) {
        std::cerr << "stale heartbeat sequence was unexpectedly accepted\n";
        manager.Stop();
        return 1;
    }

    // Start() 只启动异步健康检查线程，等待静态节点完成首次健康检查
    const bool gs1_healthy =
        WaitForHealthyNode(manager, "gs-1", 10000);

    bool dynamic_registered = false;
    bool any_healthy = false;

    for (const auto& status : manager.GetStatuses()) {
        if (status.id == "smoke-node") {
            dynamic_registered =
                status.registered &&
                status.heartbeat_required &&
                status.instance_id == "smoke-instance" &&
                status.last_heartbeat.time_since_epoch().count() != 0;
        }

        std::cout << "node=" << status.id
                  << " endpoint=" << status.endpoint
                  << " enabled=" << status.enabled
                  << " registered=" << status.registered
                  << " heartbeat_required=" << status.heartbeat_required
                  << " healthy=" << status.healthy
                  << " error=" << status.last_error
                  << '\n';

        any_healthy = any_healthy || status.healthy;
    }

    const auto selected = manager.SelectHealthyNode();

    const bool lookup_ok =
        selected &&
        manager.FindNode(selected->id()) == selected &&
        manager.FindHealthyNode(selected->id()) == selected;

    manager.Stop();

    if (!gs1_healthy || !any_healthy ||
        !lookup_ok || !dynamic_registered) {
        std::cerr
            << "Node manager smoke test failed:"
            << " gs1_healthy=" << gs1_healthy
            << " any_healthy=" << any_healthy
            << " lookup_ok=" << static_cast<bool>(lookup_ok)
            << " dynamic_registered=" << dynamic_registered
            << '\n';
        return 1;
    }

    std::cout << "NODE MANAGER SUCCESS selected="
              << selected->id() << '\n';

    return 0;
}
