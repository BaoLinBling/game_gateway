#pragma once

#include <cstddef>
#include <functional>
#include <string>

#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpConnection.h>

namespace network {

class ResponseQueue {
public:
using Callback = std::function<void()>;

// 必须在 EventLoop 开始接收响应前登记
static bool RegisterLoop(muduo::net::EventLoop* loop);

// 关闭该 EventLoop 的响应投递入口；重复调用是安全的
static bool StopAccepting(muduo::net::EventLoop* loop);

// Atomically close response posting on every registered gateway IO loop.
static bool StopAcceptingAll();

// 必须在 EventLoop 已停止运行后调用
static bool UnregisterLoop(muduo::net::EventLoop* loop);

// 只向已登记且仍接受投递的 EventLoop 投递
static bool Post(muduo::net::EventLoop* loop, Callback callback);

static bool Send(
    const muduo::net::TcpConnectionPtr& conn,
    std::string packet);

// 所有已登记 EventLoop 的待处理回调总数
static std::size_t Pending() noexcept;

// 指定 EventLoop 的待处理回调数
static std::size_t Pending(muduo::net::EventLoop* loop) noexcept;

};

}  // namespace network