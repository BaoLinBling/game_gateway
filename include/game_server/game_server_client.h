#pragma once

#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include <brpc/channel.h>

#include "game_server.pb.h"

namespace game_server {

class GameServerClient final
    : public std::enable_shared_from_this<GameServerClient> {
public:
    using ForwardCallback =
        std::function<void(bool, const gameserver::ForwardResponse&, const std::string&)>;

    GameServerClient(std::string id, std::string endpoint);
    ~GameServerClient() = default;

    GameServerClient(const GameServerClient&) = delete;
    GameServerClient& operator=(const GameServerClient&) = delete;

    bool Init(int timeout_ms, int max_retry, std::string* error = nullptr);
    bool HealthCheck(int timeout_ms, const std::string& gateway_id, std::string* error = nullptr);
    bool ForwardAsync(const gameserver::ForwardRequest& request,
                      int timeout_ms,
                      ForwardCallback callback,
                      std::string* error = nullptr);

    const std::string& id() const noexcept { return id_; }
    const std::string& endpoint() const noexcept { return endpoint_; }
    bool initialized() const;

private:
    class ForwardCall;

    std::shared_ptr<brpc::Channel> GetChannel() const;
    void InvalidateChannel(const std::shared_ptr<brpc::Channel>& channel);

    const std::string id_;
    const std::string endpoint_;
    mutable std::mutex channel_mutex_;
    std::shared_ptr<brpc::Channel> channel_;
};

}  // namespace game_server
