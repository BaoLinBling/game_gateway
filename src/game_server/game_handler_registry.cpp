#include "game_server/game_handler_registry.h"

#include <exception>
#include <utility>

namespace gameserver {

bool GameHandlerRegistry::Register(uint32_t command, Handler handler) {
    if (command == 0 || !handler) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    return handlers_.emplace(command, std::move(handler)).second;
}

GameHandlerResult GameHandlerRegistry::Dispatch(
    const ForwardRequest& request) const {
    Handler handler;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = handlers_.find(request.cmd());
        if (it == handlers_.end()) {
            return {404, "unknown GameServer business command", {}};
        }
        handler = it->second;
    }

    try {
        return handler(request);
    } catch (const std::exception& ex) {
        return {500, std::string("business handler exception: ") + ex.what(), {}};
    } catch (...) {
        return {500, "business handler exception", {}};
    }
}

}  // namespace gameserver
