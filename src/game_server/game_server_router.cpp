#include "game_server/game_server_router.h"

#include "game_server/game_server_node_manager.h"

namespace game_server {

GameServerRouter& GameServerRouter::Instance() {
    static GameServerRouter router;
    return router;
}

std::shared_ptr<GameServerClient>
GameServerRouter::SelectForNewSession() const {
    return GameServerNodeManager::Instance().SelectHealthyNode();
}

std::shared_ptr<GameServerClient>
GameServerRouter::ResolveForReconnect(
    const std::string& game_server_id) const {
    if (game_server_id.empty()) return nullptr;
    // Reconnect must return to the persisted shard; it never selects a replacement.
    return GameServerNodeManager::Instance().FindHealthyNode(game_server_id);
}

std::shared_ptr<GameServerClient>
GameServerRouter::ResolveForForward(
    const std::string& game_server_id) const {
    if (game_server_id.empty()) return nullptr;
    // Business requests are pinned to the Session's original GameServer.
    return GameServerNodeManager::Instance().FindHealthyNode(game_server_id);
}

bool GameServerRouter::HasConfiguredNode(
    const std::string& game_server_id) const {
    if (game_server_id.empty()) return false;
    return static_cast<bool>(
        GameServerNodeManager::Instance().FindNode(game_server_id));
}

}  // namespace game_server
