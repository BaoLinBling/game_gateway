#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <unordered_map>

#include "game_server.pb.h"

namespace gameserver {

struct GameHandlerResult {
    int32_t code = 0;
    std::string message = "ok";
    std::string payload;
};

class GameHandlerRegistry final {
public:
    using Handler = std::function<GameHandlerResult(const ForwardRequest&)>;

    bool Register(uint32_t command, Handler handler);
    GameHandlerResult Dispatch(const ForwardRequest& request) const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<uint32_t, Handler> handlers_;
};

}  // namespace gameserver
