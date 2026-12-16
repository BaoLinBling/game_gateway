#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include <muduo/base/Timestamp.h>
#include <muduo/net/Buffer.h>
#include <muduo/net/EventLoop.h>
#include <muduo/net/TcpConnection.h>
#include <muduo/net/TcpServer.h>

#include "middleware/kafka/kafka_producer.h"
#include "network/connection.h"
#include "network/dispatcher.h"

namespace network
{

class Server
{
public:

Server(
    muduo::net::EventLoop* loop,
    int port);

~Server();

public:

void Start();

void Stop();
void BeginShutdown();
//bool ShutdownReady() const;
bool ShutdownReady();
void FinishShutdown();

bool Running() const;

public:

void OnConnection(
    const muduo::net::TcpConnectionPtr& conn);

void OnMessage(
    const muduo::net::TcpConnectionPtr& conn,
    muduo::net::Buffer* buf,
    muduo::Timestamp receive_time);

void OnWriteComplete(
    const muduo::net::TcpConnectionPtr& conn);

void OnHighWaterMark(
    const muduo::net::TcpConnectionPtr& conn,
    size_t bytes);

public:

void RegisterHandlers();

public:

void OnTimer();

void OnSecondTimer();

void OnMinuteTimer();

public:

bool AddConnection(
    const muduo::net::TcpConnectionPtr& conn);

void RemoveConnection(
    const muduo::net::TcpConnectionPtr& conn);

std::shared_ptr<Connection> FindConnection(
    const muduo::net::TcpConnectionPtr& conn);

std::shared_ptr<Connection> FindConnection(
    const std::string& conn_name);

size_t ConnectionCount() const;

public:

bool BindSession(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn,
    const std::shared_ptr<Session>& session);

void UnbindSession(
    uint64_t uid);

void RefreshHeartbeat(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn);

void KickConnection(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& target_conn,
    const std::string& reason);

public:

muduo::net::EventLoop* Loop() const
{
    return loop_;
}

Dispatcher& GetDispatcher()
{
    return dispatcher_;
}

private:

class MessageCallbackGuard
{
public:
    explicit MessageCallbackGuard(Server* server) noexcept : server_(server) {}
    ~MessageCallbackGuard();
    MessageCallbackGuard(const MessageCallbackGuard&) = delete;
    MessageCallbackGuard& operator=(const MessageCallbackGuard&) = delete;

private:
    Server* server_;
};

bool EnterMessageCallback();
void LeaveMessageCallback() noexcept;
std::size_t ActiveMessageCallbacks() const noexcept;

bool SendResponse(const muduo::net::TcpConnectionPtr& conn, std::string packet);

bool BindSessionImpl(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn,
    const std::shared_ptr<Session>& session);

void InitCallbacks();

void InitTimers();

private:

muduo::net::EventLoop* loop_ = nullptr;

muduo::net::TcpServer server_;

private:

Dispatcher dispatcher_;

private:

/*
 * Gateway 级共享 Kafka Producer
 * 一个 Server / Gateway 进程只创建一个 KafkaProducer
 * LoginHandler 只持有引用，不负责创建和销毁
 */
KafkaProducer kafka_producer_;

private:

mutable std::shared_mutex conn_mutex_;

std::unordered_map<
    std::string,
    std::shared_ptr<Connection>>
        connections_;

std::unordered_map<
    uint64_t,
    std::weak_ptr<Connection>>
        uid_map_;

private:

mutable std::mutex message_gate_mutex_;
bool accepting_messages_{true};
std::size_t active_message_callbacks_{0};

std::atomic<bool>
    running_{false};

std::atomic<bool>
    shutdown_started_{false};

std::atomic<bool>
    shutdown_finished_{false};

std::atomic<uint64_t>
    connection_count_{0};

std::atomic<uint64_t>
    auth_connection_count_{0};

std::atomic<uint64_t>
    recv_packet_count_{0};

std::atomic<uint64_t>
    send_packet_count_{0};

// Outstanding asynchronous GameServer RPC callbacks; shutdown must drain these.
std::atomic<uint64_t>
    rpc_pending_{0};

private:

std::atomic<uint64_t>
    recv_bytes_{0};

std::atomic<uint64_t>
    send_bytes_{0};

std::atomic<uint64_t>
    login_count_{0};

std::atomic<uint64_t>
    reconnect_count_{0};

std::atomic<uint64_t>
    disconnect_count_{0};

std::atomic<uint64_t>
    timeout_count_{0};

std::atomic<uint64_t>
    kick_count_{0};

std::atomic<uint64_t>
    duplicate_login_count_{0};

private:

int listen_port_ = 0;

std::string gateway_id_;

private:

Server(
    const Server&) = delete;

Server& operator=(
    const Server&) = delete;

Server(
    Server&&) = delete;

Server& operator=(
    Server&&) = delete;

};

}
