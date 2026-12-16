#include "game_server/game_server_client.h"
#include "game_server/endpoint_resolver.h"

#include <brpc/controller.h>
#include <google/protobuf/stubs/callback.h>

#include <utility>

namespace game_server {

class GameServerClient::ForwardCall final
    : public google::protobuf::Closure {
public:
    ForwardCall(std::shared_ptr<GameServerClient> owner,
                std::shared_ptr<brpc::Channel> channel,
                const gameserver::ForwardRequest& request,
                ForwardCallback callback)
        : owner_(std::move(owner)),
          channel_(std::move(channel)),
          request_(request),
          callback_(std::move(callback)) {}

    void Run() override {
        std::unique_ptr<ForwardCall> self(this);

        const bool ok = !controller_.Failed();
        const std::string error = controller_.Failed()
            ? controller_.ErrorText()
            : std::string{};

        if (!ok && owner_) {
            owner_->InvalidateChannel(channel_);
        }

        if (callback_) {
            try {
                callback_(ok, response_, error);
            } catch (...) {
                // Never allow an application callback exception to escape a bRPC thread.
            }
        }
    }

    brpc::Controller controller_;
    gameserver::ForwardRequest request_;
    gameserver::ForwardResponse response_;

private:
    std::shared_ptr<GameServerClient> owner_;
    std::shared_ptr<brpc::Channel> channel_;
    ForwardCallback callback_;
};

GameServerClient::GameServerClient(
    std::string id,
    std::string endpoint)
    : id_(std::move(id)),
      endpoint_(std::move(endpoint)) {}

bool GameServerClient::Init(
    int timeout_ms,
    int max_retry,
    std::string* error) {

    std::lock_guard<std::mutex> lock(channel_mutex_);
    if (channel_) {
        return true;
    }

    std::string resolved_endpoint;
    if (!ResolveBrpcEndpoint(endpoint_, &resolved_endpoint, error)) {
        return false;
    }

    brpc::ChannelOptions options;
    options.protocol = "baidu_std";
    options.timeout_ms = timeout_ms;
    options.max_retry = max_retry;

    auto candidate = std::make_shared<brpc::Channel>();
    if (candidate->Init(resolved_endpoint.c_str(), &options) != 0) {
        if (error) {
            *error = "failed to initialize bRPC channel for endpoint: " +
                     endpoint_ + " resolved=" + resolved_endpoint;
        }
        return false;
    }

    channel_ = std::move(candidate);
    return true;
}

std::shared_ptr<brpc::Channel> GameServerClient::GetChannel() const {
    std::lock_guard<std::mutex> lock(channel_mutex_);
    return channel_;
}

void GameServerClient::InvalidateChannel(
    const std::shared_ptr<brpc::Channel>& channel) {
    std::lock_guard<std::mutex> lock(channel_mutex_);
    if (channel_ == channel) {
        channel_.reset();
    }
}

bool GameServerClient::initialized() const {
    std::lock_guard<std::mutex> lock(channel_mutex_);
    return static_cast<bool>(channel_);
}

bool GameServerClient::HealthCheck(
    int timeout_ms,
    const std::string& gateway_id,
    std::string* error) {

    if (!Init(timeout_ms, 0, error)) {
        return false;
    }

    auto channel = GetChannel();
    if (!channel) {
        if (error) *error = "bRPC channel is not initialized";
        return false;
    }

    gameserver::GameServerService_Stub stub(channel.get());
    gameserver::HealthCheckRequest request;
    request.set_gateway_id(gateway_id);

    gameserver::HealthCheckResponse response;
    brpc::Controller controller;
    controller.set_timeout_ms(timeout_ms);

    stub.HealthCheck(&controller, &request, &response, nullptr);

    if (controller.Failed()) {
        if (error) *error = controller.ErrorText();
        InvalidateChannel(channel);
        return false;
    }

    if (!response.healthy()) {
        if (error) {
            *error = response.message().empty()
                ? "GameServer reports unhealthy"
                : response.message();
        }
        return false;
    }

    if (response.game_server_id() != id_) {
        if (error) {
            *error = "GameServer ID mismatch: expected " + id_ +
                     ", got " + response.game_server_id();
        }
        return false;
    }

    return true;
}

bool GameServerClient::ForwardAsync(
    const gameserver::ForwardRequest& request,
    int timeout_ms,
    ForwardCallback callback,
    std::string* error) {

    if (!Init(timeout_ms, 0, error)) {
        return false;
    }

    auto channel = GetChannel();
    if (!channel) {
        if (error) *error = "bRPC channel is not initialized";
        return false;
    }

    std::shared_ptr<GameServerClient> self;
    try {
        self = shared_from_this();
    } catch (const std::bad_weak_ptr&) {
        if (error) {
            *error = "GameServerClient must be owned by shared_ptr";
        }
        return false;
    }

    auto* call = new ForwardCall(
        std::move(self),
        channel,
        request,
        std::move(callback));

    call->controller_.set_timeout_ms(timeout_ms);
    gameserver::GameServerService_Stub stub(channel.get());
    stub.Forward(
        &call->controller_,
        &call->request_,
        &call->response_,
        call);

    return true;
}

}  // namespace game_server
