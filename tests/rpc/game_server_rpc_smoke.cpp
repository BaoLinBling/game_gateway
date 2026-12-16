#include "game_server.pb.h"
#include "game_server/game_server_client.h"
#include "game_server/game_commands.h"

#include <brpc/channel.h>
#include <brpc/controller.h>

#include <chrono>
#include <future>
#include <iostream>
#include <memory>
#include <string>
#include <tuple>

int main(int argc, char* argv[]) {
    const std::string endpoint =
        argc >= 2 ? argv[1] : "127.0.0.1:9000";

    brpc::Channel channel;
    brpc::ChannelOptions options;
    options.protocol = "baidu_std";
    options.timeout_ms = 1000;
    options.max_retry = 0;

    if (channel.Init(endpoint.c_str(), &options) != 0) {
        std::cerr << "Failed to initialize RPC channel: "
                  << endpoint << '\n';
        return 1;
    }

    gameserver::GameServerService_Stub stub(&channel);

    gameserver::HealthCheckRequest health_request;
    health_request.set_gateway_id("gw-smoke");
    gameserver::HealthCheckResponse health_response;
    brpc::Controller health_controller;
    health_controller.set_timeout_ms(1000);
    stub.HealthCheck(&health_controller, &health_request, &health_response, nullptr);
    if (health_controller.Failed() || !health_response.healthy() ||
        health_response.game_server_id().empty()) {
        std::cerr << "HealthCheck failed: "
                  << (health_controller.Failed() ? health_controller.ErrorText()
                                                 : health_response.message())
                  << '\n';
        return 1;
    }

    gameserver::ForwardRequest request;
    request.set_uid(10001);
    request.set_session_id("gateway-smoke-session");
    request.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    gameserver::PlayerInfoRequest player_request;
    player_request.set_uid(10001);
    if (!player_request.SerializeToString(request.mutable_payload())) {
        std::cerr << "Failed to serialize PlayerInfoRequest\n";
        return 1;
    }
    request.set_gateway_id("gw-1");
    request.set_trace_id("trace-gateway-smoke");

    gameserver::ForwardResponse response;
    brpc::Controller controller;
    controller.set_timeout_ms(1000);
    stub.Forward(&controller, &request, &response, nullptr);

    if (controller.Failed()) {
        std::cerr << "RPC call failed: " << controller.ErrorText() << '\n';
        return 1;
    }
    gameserver::PlayerInfoResponse player_response;
    if (response.code() != 0 ||
        !player_response.ParseFromString(response.payload()) ||
        player_response.uid() != 10001) {
        std::cerr << "GameServer returned an invalid PlayerInfoResponse: "
                  << response.message() << '\n';
        return 1;
    }

    auto async_client = std::make_shared<game_server::GameServerClient>(
        health_response.game_server_id(), endpoint);
    std::string client_error;
    if (!async_client->Init(1000, 0, &client_error)) {
        std::cerr << "GameServerClient init failed: " << client_error << '\n';
        return 1;
    }

    using AsyncResult = std::tuple<bool, gameserver::ForwardResponse, std::string>;
    auto async_promise = std::make_shared<std::promise<AsyncResult>>();
    auto async_future = async_promise->get_future();
    if (!async_client->ForwardAsync(
            request, 1000,
            [async_promise](bool ok,
                             const gameserver::ForwardResponse& async_response,
                             const std::string& error) {
                async_promise->set_value(AsyncResult{ok, async_response, error});
            },
            &client_error)) {
        std::cerr << "ForwardAsync submit failed: " << client_error << '\n';
        return 1;
    }
    if (async_future.wait_for(std::chrono::seconds(3)) != std::future_status::ready) {
        std::cerr << "ForwardAsync timed out waiting for callback\n";
        return 1;
    }

    auto [async_ok, async_response, async_error] = async_future.get();
    gameserver::PlayerInfoResponse async_player_response;
    if (!async_ok || async_response.code() != 0 ||
        !async_player_response.ParseFromString(async_response.payload()) ||
        async_player_response.uid() != 10001) {
        std::cerr << "ForwardAsync failed: " << async_error << '\n';
        return 1;
    }

    std::cout << "========== RPC SMOKE TEST ==========\n";
    std::cout << "endpoint=" << endpoint << '\n';
    std::cout << "health_check=OK\n";
    std::cout << "sync_get_player_info=OK\n";
    std::cout << "async_get_player_info=OK\n";
    std::cout << "game_server_id=" << response.game_server_id() << '\n';
    std::cout << "RPC SUCCESS\n";
    return 0;
}
