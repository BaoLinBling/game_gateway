#pragma once

#include <functional>
#include <string>

#include "game_server/game_handler_registry.h"

namespace gameserver {

class PlayerInfoHandler final {
public:
    using ProfileLookup = std::function<bool(
        uint64_t, PlayerInfoResponse*, std::string*)>;

    PlayerInfoHandler();
    explicit PlayerInfoHandler(ProfileLookup lookup);

    GameHandlerResult Handle(const ForwardRequest& request) const;

private:
    static bool LoadFromMySQL(
        uint64_t uid, PlayerInfoResponse* response, std::string* error);

    ProfileLookup lookup_;
};

}  // namespace gameserver
