
#include "middleware/brpc/brpc_client.h"

#include <utility>

bool BrpcClient::Init(
    const std::string& endpoint,
    const Options& options,
    std::string* error) {

    std::lock_guard<std::mutex> lock(init_mutex_);

    if (initialized_.load(std::memory_order_acquire)) {
        if (error != nullptr) {
            *error = "bRPC channel has already been initialized";
        }
        return false;
    }

    if (endpoint.empty()) {
        if (error != nullptr) {
            *error = "bRPC endpoint must not be empty";
        }
        return false;
    }

    if (options.timeout_ms <= 0) {
        if (error != nullptr) {
            *error = "bRPC timeout_ms must be greater than zero";
        }
        return false;
    }

    if (options.max_retry < 0) {
        if (error != nullptr) {
            *error = "bRPC max_retry must not be negative";
        }
        return false;
    }

    if (options.protocol.empty()) {
        if (error != nullptr) {
            *error = "bRPC protocol must not be empty";
        }
        return false;
    }

    brpc::ChannelOptions channel_options;
    channel_options.protocol = options.protocol;
    channel_options.connection_type = options.connection_type;
    channel_options.timeout_ms = options.timeout_ms;
    channel_options.max_retry = options.max_retry;

    if (channel_.Init(endpoint.c_str(), &channel_options) != 0) {
        if (error != nullptr) {
            *error = "failed to initialize bRPC channel for endpoint: " +
                     endpoint;
        }
        return false;
    }

    initialized_.store(true, std::memory_order_release);
    return true;
}

brpc::Channel* BrpcClient::channel() noexcept {
    if (!initialized_.load(std::memory_order_acquire)) {
        return nullptr;
    }

    return &channel_;
}

bool BrpcClient::initialized() const noexcept {
    return initialized_.load(std::memory_order_acquire);
}
