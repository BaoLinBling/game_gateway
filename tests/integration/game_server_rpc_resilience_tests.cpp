#include "game_server/game_server_client.h"

#include <brpc/closure_guard.h>
#include <brpc/server.h>
#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <thread>

namespace {

class SlowGameServer final : public gameserver::GameServerService {
public:
    explicit SlowGameServer(std::string id) : id_(std::move(id)) {}

    void HealthCheck(google::protobuf::RpcController* controller,
                     const gameserver::HealthCheckRequest* request,
                     gameserver::HealthCheckResponse* response,
                     google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        if (!controller || !request || !response || controller->Failed()) return;
        response->set_healthy(true);
        response->set_game_server_id(id_);
        response->set_message("ok");
    }

    void Forward(google::protobuf::RpcController* controller,
                 const gameserver::ForwardRequest* request,
                 gameserver::ForwardResponse* response,
                 google::protobuf::Closure* done) override {
        brpc::ClosureGuard guard(done);
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
        if (!controller || !request || !response || controller->Failed()) return;
        response->set_code(0);
        response->set_game_server_id(id_);
        response->set_message("late response");
    }

private:
    std::string id_;
};

TEST(GameServerRpcFaults, TimeoutUnavailableAndRecovery) {
    constexpr int kPort = 19431;
    SlowGameServer slow_service("gs-fault-test");
    brpc::Server first_server;
    ASSERT_EQ(first_server.AddService(&slow_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(first_server.Start(kPort, nullptr), 0);

    auto client = std::make_shared<game_server::GameServerClient>(
        "gs-fault-test", "127.0.0.1:" + std::to_string(kPort));
    std::string error;
    ASSERT_TRUE(client->Init(100, 0, &error)) << error;

    gameserver::ForwardRequest request;
    request.set_uid(77);
    request.set_session_id("fault-session");
    request.set_cmd(3001);

    auto promise = std::make_shared<std::promise<bool>>();
    auto future = promise->get_future();
    ASSERT_TRUE(client->ForwardAsync(request, 30,
        [promise](bool ok, const gameserver::ForwardResponse&, const std::string&) {
            promise->set_value(ok);
        }, &error)) << error;
    ASSERT_EQ(future.wait_for(std::chrono::seconds(3)), std::future_status::ready);
    EXPECT_FALSE(future.get());

    first_server.Stop(100);
    first_server.Join();
    EXPECT_FALSE(client->HealthCheck(100, "gw-test", &error));

    auto unavailable_promise = std::make_shared<std::promise<bool>>();
    auto unavailable_future = unavailable_promise->get_future();
    ASSERT_TRUE(client->ForwardAsync(request, 100,
        [unavailable_promise](bool ok, const gameserver::ForwardResponse&,
                              const std::string&) {
            unavailable_promise->set_value(ok);
        }, &error)) << error;
    ASSERT_EQ(unavailable_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_FALSE(unavailable_future.get());

    SlowGameServer recovered_service("gs-fault-test");
    brpc::Server recovered_server;
    ASSERT_EQ(recovered_server.AddService(
        &recovered_service, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(recovered_server.Start(kPort, nullptr), 0);
    EXPECT_TRUE(client->HealthCheck(500, "gw-test", &error)) << error;

    auto recovered_promise = std::make_shared<std::promise<bool>>();
    auto recovered_future = recovered_promise->get_future();
    ASSERT_TRUE(client->ForwardAsync(request, 500,
        [recovered_promise](bool ok, const gameserver::ForwardResponse& response,
                            const std::string&) {
            recovered_promise->set_value(ok && response.code() == 0);
        }, &error)) << error;
    ASSERT_EQ(recovered_future.wait_for(std::chrono::seconds(3)),
              std::future_status::ready);
    EXPECT_TRUE(recovered_future.get());

    recovered_server.Stop(100);
    recovered_server.Join();
}

}  // namespace
