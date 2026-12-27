#include "game_server/game_server_service.h"
#include "common/config_manager.h"
#include "common/logger.h"
#include "game_server/endpoint_resolver.h"
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <iostream>
#include <mutex>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include "game_server.pb.h"


int main(int argc, char* argv[]) {
    const std::string config_path = "/app/config/dev.yaml";
    ConfigManager::instance().load(config_path);
    Logger::init(ConfigManager::instance().getLogConfig());

    int port = 9000;
    std::string game_server_id = "gs-1";
    std::string advertised_endpoint = "127.0.0.1:9000";
    std::string registry_endpoint = "127.0.0.1:9001";

    if (argc >= 2) {
        try {
            port = std::stoi(argv[1]);
        } catch (...) {
            std::cerr << "Invalid port\n";
            return 1;
        }
    }

    if (argc >= 3) game_server_id = argv[2];
    if (argc >= 4) advertised_endpoint = argv[3];
    if (argc >= 5) registry_endpoint = argv[4];

    if (port <= 0 || port > 65535 ||
        game_server_id.empty() ||
        advertised_endpoint.empty() ||
        registry_endpoint.empty()) {
        std::cerr << "Invalid GameServer configuration\n";
        return 1;
    }

    gameserver::GameServerServiceImpl service(game_server_id);
    brpc::Server server;

    if (server.AddService(
            &service,
            brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        std::cerr << "Failed to register GameServerService\n";
        return 1;
    }

    brpc::ServerOptions options;
    options.idle_timeout_sec = -1;

    if (server.Start(port, &options) != 0) {
        std::cerr << "Failed to start GameServer on port "
                  << port << '\n';
        return 1;
    }

    const std::string instance_id =
        std::to_string(::getpid()) + "-" +
        std::to_string(
            std::chrono::steady_clock::now()
                .time_since_epoch().count());

    std::atomic<bool> reporter_running{true};
    std::mutex reporter_mutex;
    std::condition_variable reporter_cv;

    std::thread reporter([&] {
        std::unique_ptr<brpc::Channel> registry_channel;
        bool registered = false;
        uint64_t heartbeat_sequence = 0;

        while (reporter_running.load(std::memory_order_acquire)) {
            // Resolve and create the channel lazily. A temporary Docker DNS
            // failure must not terminate the GameServer process.
            if (!registry_channel) {
                std::string resolved_endpoint;
                std::string resolve_error;

                if (!game_server::ResolveBrpcEndpoint(
                        registry_endpoint,
                        &resolved_endpoint,
                        &resolve_error)) {
                    std::cerr << "Gateway registry DNS resolution failed: "
                              << resolve_error << std::endl;
                } else {
                    auto candidate = std::make_unique<brpc::Channel>();
                    brpc::ChannelOptions channel_options;
                    channel_options.protocol = "baidu_std";
                    channel_options.timeout_ms = 1000;
                    channel_options.max_retry = 0;

                    if (candidate->Init(
                            resolved_endpoint.c_str(),
                            &channel_options) == 0) {
                        registry_channel = std::move(candidate);
                        std::cerr << "Gateway registry channel ready: "
                                  << registry_endpoint
                                  << " resolved=" << resolved_endpoint
                                  << std::endl;
                    } else {
                        std::cerr << "Gateway registry channel initialization "
                                     "failed: "
                                  << registry_endpoint
                                  << " resolved=" << resolved_endpoint
                                  << std::endl;
                    }
                }
            }

            if (registry_channel &&
                reporter_running.load(std::memory_order_acquire)) {
                gameserver::GatewayRegistryService_Stub registry_stub(
                    registry_channel.get());

                if (!registered) {
                    gameserver::RegisterGameServerRequest request;
                    request.set_game_server_id(game_server_id);
                    request.set_endpoint(advertised_endpoint);
                    request.set_instance_id(instance_id);

                    gameserver::RegisterGameServerResponse response;
                    brpc::Controller controller;
                    controller.set_timeout_ms(1000);

                    registry_stub.RegisterGameServer(
                        &controller,
                        &request,
                        &response,
                        nullptr);

                    if (controller.Failed()) {
                        registered = false;
                        registry_channel.reset();
                        std::cerr << "GameServer registration RPC failed: "
                                  << controller.ErrorText()
                                  << "; will resolve and reconnect"
                                  << std::endl;
                    } else if (!response.accepted()) {
                        registered = false;
                        std::cerr << "GameServer registration rejected: "
                                  << response.message()
                                  << std::endl;
                    } else {
                        registered = true;
                        // Keep the sequence across re-registration by this
                        // same process. Gateway also preserves it for the
                        // same instance_id.
                        std::cerr << "GameServer registered"
                                  << " id=" << game_server_id
                                  << " endpoint=" << advertised_endpoint
                                  << " instance_id=" << instance_id
                                  << std::endl;
                    }
                } else {
                    gameserver::GameServerHeartbeatRequest request;
                    request.set_game_server_id(game_server_id);
                    request.set_endpoint(advertised_endpoint);
                    request.set_instance_id(instance_id);
                    request.set_sequence(++heartbeat_sequence);

                    gameserver::GameServerHeartbeatResponse response;
                    brpc::Controller controller;
                    controller.set_timeout_ms(1000);

                    registry_stub.Heartbeat(
                        &controller,
                        &request,
                        &response,
                        nullptr);

                    if (controller.Failed()) {
                        registered = false;
                        registry_channel.reset();
                        std::cerr << "GameServer heartbeat RPC failed: "
                                  << controller.ErrorText()
                                  << "; will resolve and reconnect"
                                  << std::endl;
                    } else if (!response.accepted()) {
                        registered = false;
                        std::cerr << "GameServer heartbeat rejected: "
                                  << response.message()
                                  << "; will register again"
                                  << std::endl;
                    }
                }
            }

            std::unique_lock<std::mutex> lock(reporter_mutex);
            reporter_cv.wait_for(
                lock,
                std::chrono::seconds(1),
                [&] {
                    return !reporter_running.load(
                        std::memory_order_acquire);
                });
        }
    });

    std::cerr << "GameServer started"
              << " id=" << game_server_id
              << " endpoint=" << advertised_endpoint
              << " registry=" << registry_endpoint
              << " port=" << port
              << std::endl;

    server.RunUntilAskedToQuit();

    reporter_running.store(false, std::memory_order_release);
    reporter_cv.notify_all();

    if (reporter.joinable()) {
        reporter.join();
    }

    server.Stop(1000);
    server.Join();

    std::cout << "GameServer stopped\n";
    return 0;
}
