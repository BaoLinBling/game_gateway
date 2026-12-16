#include "game_server/game_commands.h"
#include "game_server/game_server_service.h"
#include "game_server/handler/player_info_handler.h"

#include <brpc/controller.h>
#include <gtest/gtest.h>

namespace {

TEST(GameServerBusiness, RegisteredHandlerDispatchesStructuredResponse) {
    gameserver::GameServerServiceImpl service("gs-test");
    ASSERT_TRUE(service.RegisterHandler(3999,
        [](const gameserver::ForwardRequest& request) {
            return gameserver::GameHandlerResult{
                0, "test-ok", "result:" + request.payload()};
        }));

    gameserver::ForwardRequest request;
    request.set_uid(42);
    request.set_session_id("session-42");
    request.set_gateway_id("gw-test");
    request.set_cmd(3999);
    request.set_payload("hello");
    gameserver::ForwardResponse response;
    brpc::Controller controller;

    service.Forward(&controller, &request, &response, nullptr);

    EXPECT_FALSE(controller.Failed());
    EXPECT_EQ(response.code(), 0);
    EXPECT_EQ(response.message(), "test-ok");
    EXPECT_EQ(response.payload(), "result:hello");
    EXPECT_EQ(response.game_server_id(), "gs-test");
}

TEST(GameServerBusiness, UnknownCommandIsRejected) {
    gameserver::GameServerServiceImpl service("gs-test");
    gameserver::ForwardRequest request;
    request.set_uid(42);
    request.set_session_id("session-42");
    request.set_gateway_id("gw-test");
    request.set_cmd(65530);
    gameserver::ForwardResponse response;
    brpc::Controller controller;

    service.Forward(&controller, &request, &response, nullptr);

    EXPECT_EQ(response.code(), 404);
    EXPECT_NE(response.message().find("unknown"), std::string::npos);
}

TEST(GameServerBusiness, PlayerInfoRejectsUidSpoofing) {
    gameserver::GameServerServiceImpl service("gs-test");
    gameserver::PlayerInfoRequest player_request;
    player_request.set_uid(99);
    std::string payload;
    ASSERT_TRUE(player_request.SerializeToString(&payload));

    gameserver::ForwardRequest request;
    request.set_uid(42);
    request.set_session_id("session-42");
    request.set_gateway_id("gw-test");
    request.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    request.set_payload(payload);
    gameserver::ForwardResponse response;
    brpc::Controller controller;

    service.Forward(&controller, &request, &response, nullptr);

    EXPECT_EQ(response.code(), 403);
    EXPECT_NE(response.message().find("does not match"), std::string::npos);
}

TEST(GameServerBusiness, MalformedPlayerInfoPayloadIsRejected) {
    gameserver::GameServerServiceImpl service("gs-test");
    gameserver::ForwardRequest request;
    request.set_uid(42);
    request.set_session_id("session-42");
    request.set_gateway_id("gw-test");
    request.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    request.set_payload("not-a-protobuf");
    gameserver::ForwardResponse response;
    brpc::Controller controller;

    service.Forward(&controller, &request, &response, nullptr);

    EXPECT_EQ(response.code(), 400);
}


TEST(GameServerBusiness, PlayerInfoHandlerReturnsStructuredProfile) {
    gameserver::PlayerInfoHandler handler(
        [](uint64_t uid, gameserver::PlayerInfoResponse* response, std::string*) {
            response->set_uid(uid);
            response->set_nickname("integration-player");
            response->set_level(12);
            response->set_experience(9876);
            response->set_created_at("2026-11-24 10:00:00");
            return true;
        });

    gameserver::PlayerInfoRequest player_request;
    player_request.set_uid(42);
    std::string payload;
    ASSERT_TRUE(player_request.SerializeToString(&payload));

    gameserver::ForwardRequest request;
    request.set_uid(42);
    request.set_session_id("session-42");
    request.set_gateway_id("gw-test");
    request.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    request.set_payload(payload);

    const auto result = handler.Handle(request);
    ASSERT_EQ(result.code, 0) << result.message;
    gameserver::PlayerInfoResponse response;
    ASSERT_TRUE(response.ParseFromString(result.payload));
    EXPECT_EQ(response.uid(), 42);
    EXPECT_EQ(response.nickname(), "integration-player");
    EXPECT_EQ(response.level(), 12);
    EXPECT_EQ(response.experience(), 9876);
}

}  // namespace
