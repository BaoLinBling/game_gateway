#include "game_server/gateway_registry_service.h"
#include "game_server/game_server_node_manager.h"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>

#include <iostream>
#include <string>

int main(int argc, char* argv[]) {
    const std::string config_path =
        argc >= 2 ? argv[1] : "config/dev.yaml";

    auto& manager = game_server::GameServerNodeManager::Instance();
    std::string error;
    if (!manager.LoadFromYaml(config_path, &error) ||
        !manager.Start(&error)) {
        std::cerr << "Node manager startup failed: " << error << '\n';
        return 1;
    }

    gameserver::GatewayRegistryServiceImpl service;
    brpc::Server server;
    if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0 ||
        server.Start(19001, nullptr) != 0) {
        std::cerr << "Failed to start registry smoke server\n";
        manager.Stop();
        return 1;
    }

    brpc::Channel channel;
    brpc::ChannelOptions channel_options;
    channel_options.protocol = "baidu_std";
    channel_options.timeout_ms = 1000;
    if (channel.Init("127.0.0.1:19001", &channel_options) != 0) {
        std::cerr << "Failed to initialize registry test channel\n";
        server.Stop(1000);
        server.Join();
        manager.Stop();
        return 1;
    }

    gameserver::GatewayRegistryService_Stub stub(&channel);
    gameserver::RegisterGameServerRequest register_request;
    register_request.set_game_server_id("registry-smoke-node");
    register_request.set_endpoint("127.0.0.1:19002");
    register_request.set_instance_id("instance-A");
    gameserver::RegisterGameServerResponse register_response;
    brpc::Controller register_controller;
    register_controller.set_timeout_ms(1000);
    stub.RegisterGameServer(
        &register_controller, &register_request, &register_response, nullptr);

    bool ok = !register_controller.Failed() && register_response.accepted();

    gameserver::GameServerHeartbeatRequest heartbeat_request;
    heartbeat_request.set_game_server_id("registry-smoke-node");
    heartbeat_request.set_endpoint("127.0.0.1:19002");
    heartbeat_request.set_instance_id("instance-A");
    heartbeat_request.set_sequence(1);
    gameserver::GameServerHeartbeatResponse heartbeat_response;
    brpc::Controller heartbeat_controller;
    heartbeat_controller.set_timeout_ms(1000);
    stub.Heartbeat(
        &heartbeat_controller, &heartbeat_request, &heartbeat_response, nullptr);
    ok = ok && !heartbeat_controller.Failed() && heartbeat_response.accepted();

    gameserver::RegisterGameServerRequest competing_request = register_request;
    competing_request.set_instance_id("instance-B");
    gameserver::RegisterGameServerResponse competing_response;
    brpc::Controller competing_controller;
    competing_controller.set_timeout_ms(1000);
    stub.RegisterGameServer(
        &competing_controller, &competing_request,
        &competing_response, nullptr);
    ok = ok && !competing_controller.Failed() &&
         !competing_response.accepted();

    server.Stop(1000);
    server.Join();
    manager.Stop();

    if (!ok) {
        std::cerr << "Gateway registry RPC test failed\n";
        return 1;
    }

    std::cout << "GAME SERVER REGISTRY SUCCESS\n";
    return 0;
}
