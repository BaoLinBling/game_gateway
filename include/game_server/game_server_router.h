#pragma once

#include <memory>
#include <string>

#include "game_server/game_server_client.h"

namespace game_server {

// Routes a newly authenticated user to a healthy node and resolves existing
// Sessions strictly by their persisted game_server_id.
class GameServerRouter final {
public:
    static GameServerRouter& Instance();

    GameServerRouter(const GameServerRouter&) = delete;
    GameServerRouter& operator=(const GameServerRouter&) = delete;

    std::shared_ptr<GameServerClient> SelectForNewSession() const;
    std::shared_ptr<GameServerClient> ResolveForReconnect(
        const std::string& game_server_id) const;
    std::shared_ptr<GameServerClient> ResolveForForward(
        const std::string& game_server_id) const;
    bool HasConfiguredNode(const std::string& game_server_id) const;

private:
    GameServerRouter() = default;
};

}  // namespace game_server
