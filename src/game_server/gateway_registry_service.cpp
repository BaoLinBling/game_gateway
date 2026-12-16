#include "game_server/gateway_registry_service.h"

#include <brpc/closure_guard.h>

#include <iostream>

#include "game_server/game_server_node_manager.h"

namespace gameserver {

void GatewayRegistryServiceImpl::RegisterGameServer(
    google::protobuf::RpcController* controller,
    const RegisterGameServerRequest* request,
    RegisterGameServerResponse* response,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    if (controller == nullptr || request == nullptr || response == nullptr ||
        controller->Failed()) {
        return;
    }

    std::string error;
    const bool accepted =
        game_server::GameServerNodeManager::Instance().RegisterNode(
            request->game_server_id(),
            request->endpoint(),
            request->instance_id(),
            &error);

    response->set_accepted(accepted);
    response->set_message(accepted ? "registered" : error);

    std::clog << "[Registry] RegisterGameServer"
              << " id=" << request->game_server_id()
              << " endpoint=" << request->endpoint()
              << " instance_id=" << request->instance_id()
              << " accepted=" << accepted
              << " message=" << response->message()
              << std::endl;
}

void GatewayRegistryServiceImpl::Heartbeat(
    google::protobuf::RpcController* controller,
    const GameServerHeartbeatRequest* request,
    GameServerHeartbeatResponse* response,
    google::protobuf::Closure* done) {
    brpc::ClosureGuard done_guard(done);
    if (controller == nullptr || request == nullptr || response == nullptr ||
        controller->Failed()) {
        return;
    }

    std::string error;
    const bool accepted =
        game_server::GameServerNodeManager::Instance().HeartbeatNode(
            request->game_server_id(),
            request->endpoint(),
            request->instance_id(),
            request->sequence(),
            &error);

    response->set_accepted(accepted);
    response->set_message(accepted ? "ok" : error);

    if (!accepted) {
        std::cerr << "[Registry] Heartbeat rejected"
                  << " id=" << request->game_server_id()
                  << " endpoint=" << request->endpoint()
                  << " instance_id=" << request->instance_id()
                  << " sequence=" << request->sequence()
                  << " message=" << response->message()
                  << std::endl;
    }
}

}  // namespace gameserver
