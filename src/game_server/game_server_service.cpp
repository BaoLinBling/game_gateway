
#include "game_server/game_server_service.h"
#include "game_server/game_commands.h"

#include <brpc/closure_guard.h>
#include <brpc/controller.h>

#include <utility>

namespace gameserver {

GameServerServiceImpl::GameServerServiceImpl(
    std::string game_server_id)
    : game_server_id_(std::move(game_server_id)) {
    handlers_.Register(CMD_GET_PLAYER_INFO,
        [this](const ForwardRequest& request) {
            return player_info_handler_.Handle(request);
        });
}

bool GameServerServiceImpl::RegisterHandler(
    uint32_t command, GameHandlerRegistry::Handler handler) {
    return handlers_.Register(command, std::move(handler));
}


void GameServerServiceImpl::HealthCheck(
    google::protobuf::RpcController* controller,
    const HealthCheckRequest* request,
    HealthCheckResponse* response,
    google::protobuf::Closure* done) {

    brpc::ClosureGuard done_guard(done);
    if (controller == nullptr || request == nullptr || response == nullptr) {
        return;
    }
    if (controller->Failed()) {
        return;
    }
    response->set_healthy(true);
    response->set_game_server_id(game_server_id_);
    response->set_message("ok");
}

void GameServerServiceImpl::Forward(
    google::protobuf::RpcController* controller,
    const ForwardRequest* request,
    ForwardResponse* response,
    google::protobuf::Closure* done) {

    brpc::ClosureGuard done_guard(done);

    if (controller == nullptr || request == nullptr ||
        response == nullptr) {
        return;
    }

    if (controller->Failed()) {
        return;
    }

    response->set_game_server_id(game_server_id_);

    if (request->uid() == 0) {
        response->set_code(400);
        response->set_message("invalid uid");
        return;
    }

    if (request->session_id().empty()) {
        response->set_code(400);
        response->set_message("empty session_id");
        return;
    }

    if (request->cmd() == 0) {
        response->set_code(400);
        response->set_message("invalid cmd");
        return;
    }

    if (request->gateway_id().empty()) {
        response->set_code(400);
        response->set_message("empty gateway_id");
        return;
    }

    const GameHandlerResult result = handlers_.Dispatch(*request);
    response->set_code(result.code);
    response->set_message(result.message);
    response->set_payload(result.payload);
}

}  // namespace gameserver

