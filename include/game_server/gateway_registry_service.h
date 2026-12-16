#pragma once

#include "game_server.pb.h"

namespace gameserver {

class GatewayRegistryServiceImpl final : public GatewayRegistryService {
public:
    void RegisterGameServer(
        google::protobuf::RpcController* controller,
        const RegisterGameServerRequest* request,
        RegisterGameServerResponse* response,
        google::protobuf::Closure* done) override;

    void Heartbeat(
        google::protobuf::RpcController* controller,
        const GameServerHeartbeatRequest* request,
        GameServerHeartbeatResponse* response,
        google::protobuf::Closure* done) override;
};

}  // namespace gameserver
