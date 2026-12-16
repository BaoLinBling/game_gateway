
#pragma once

#include <cstdint>
#include <string>

#include "game_server.pb.h"
#include "game_server/game_handler_registry.h"
#include "game_server/handler/player_info_handler.h"

namespace gameserver {

class GameServerServiceImpl final : public GameServerService {
public:
    explicit GameServerServiceImpl(std::string game_server_id);

    bool RegisterHandler(uint32_t command, GameHandlerRegistry::Handler handler);

    void HealthCheck(
        google::protobuf::RpcController* controller,
        const HealthCheckRequest* request,
        HealthCheckResponse* response,
        google::protobuf::Closure* done) override;

    void Forward(
        google::protobuf::RpcController* controller,
        const ForwardRequest* request,
        ForwardResponse* response,
        google::protobuf::Closure* done) override;

private:
    const std::string game_server_id_;
    GameHandlerRegistry handlers_;
    PlayerInfoHandler player_info_handler_;
};

}  // namespace gameserver

