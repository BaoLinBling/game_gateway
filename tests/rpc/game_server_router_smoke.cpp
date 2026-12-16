
#include "game_server/game_server_node_manager.h"
#include "game_server/game_server_router.h"

#include <chrono>
#include <iostream>
#include <string>
#include <thread>

int main(int argc, char* argv[]) {
    const std::string config_path =
        argc >= 2 ? argv[1] : "config/dev.yaml";

    auto& manager = game_server::GameServerNodeManager::Instance();
    std::string error;

    if (!manager.LoadFromYaml(config_path, &error) ||
        !manager.Start(&error)) {
        std::cerr << "Node manager startup failed: " << error << '\n';
        return 1;
    }

    auto& router = game_server::GameServerRouter::Instance();

    // 等待异步健康检查完成，不能在 Start() 返回后立即选节点
    std::shared_ptr<game_server::GameServerClient> selected;

    const auto deadline =
        std::chrono::steady_clock::now() +
        std::chrono::seconds(10);

    while (std::chrono::steady_clock::now() < deadline) {
        selected = router.SelectForNewSession();

        if (selected) {
            break;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }

    if (!selected) {
        manager.Stop();
        std::cerr
            << "No healthy node available for a new Session "
            << "after waiting for health checks\n";
        return 1;
    }

    const auto reconnect_target =
        router.ResolveForReconnect(selected->id());

    const auto forward_target =
        router.ResolveForForward(selected->id());

    const bool pinned_to_same_node =
        reconnect_target &&
        forward_target &&
        reconnect_target->id() == selected->id() &&
        forward_target->id() == selected->id();

    const bool unknown_route_rejected =
        !router.ResolveForReconnect("unknown-game-server") &&
        !router.ResolveForForward("unknown-game-server");

    // gs-2 在 dev.yaml 中被禁用，不允许静默切换到其他节点
    const bool unavailable_route_does_not_failover =
        !router.ResolveForReconnect("gs-2") &&
        !router.ResolveForForward("gs-2");

    const bool configured_node_exists =
        router.HasConfiguredNode(selected->id());

    manager.Stop();

    if (!pinned_to_same_node ||
        !unknown_route_rejected ||
        !unavailable_route_does_not_failover ||
        !configured_node_exists) {
        std::cerr
            << "GameServerRouter consistency test failed:"
            << " pinned=" << pinned_to_same_node
            << " unknown_rejected=" << unknown_route_rejected
            << " no_failover=" << unavailable_route_does_not_failover
            << " configured=" << configured_node_exists
            << '\n';
        return 1;
    }

    std::cout << "GAME SERVER ROUTER SUCCESS selected="
              << selected->id()
              << " endpoint=" << selected->endpoint()
              << '\n';

    return 0;
}
