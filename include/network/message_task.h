#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <string>

#include <muduo/net/TcpConnection.h>
#include "network/codec.h"

namespace network {

using MessageTaskHandler = std::function<void(
    const muduo::net::TcpConnectionPtr&,
    const PacketHeader&,
    const std::string&)>;

struct MessageTask {
    muduo::net::TcpConnectionPtr conn;
    PacketHeader header{};
    std::string payload;
    MessageTaskHandler handler;
    std::chrono::steady_clock::time_point enqueued_at{
        std::chrono::steady_clock::now()};
};

}  // namespace network
