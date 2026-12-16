#pragma once
#include <atomic>
#include <mutex>
#include <chrono>
#include <memory>
#include <vector>
#include "network/conn_state.h"
#include "network/session.h"
#include <muduo/net/TcpConnection.h>
#include "network/async_send_queue.h"
#include "network/codec.h"
#include "network/dispatcher.h"
#include<shared_mutex>

namespace network {

class Connection {
public:

    Connection(
        const muduo::net::TcpConnectionPtr& conn,
        Dispatcher* dispatcher);

    void OnMessage(
        muduo::net::Buffer* buf);

    bool IsHeartbeatTimeout() const;

    const std::string& Name() const;

    std::string PeerAddress() const;
    void Close();
    bool IsAuthed() const;

    const muduo::net::TcpConnectionPtr&GetTcpConnection() const;
    bool Connected() const;
    void Shutdown();
    bool SendPacket(std::string&& packet);


public:

    void BindUid(uint64_t uid);
    uint64_t GetUid() const;

public:

    void SetState(ConnState state);
    bool TrySetState(ConnState expected, ConnState desired);
    ConnState GetState() const;

public:
    void AttachSession(const std::shared_ptr<Session>& session);
    std::shared_ptr<Session>GetSession() const;

private:

    muduo::net::TcpConnectionPtr conn_;

    Dispatcher* dispatcher_=nullptr;

    std::vector<char> recv_buffer_;

    std::unique_ptr<AsyncSendQueue>
        send_queue_;

    std::atomic<int64_t>
        last_active_ms_;
public:

    void RefreshActive();
public:
    const muduo::net::TcpConnectionPtr& RawConnection() const
    {
        return conn_;
    }

private:
    std::atomic<uint64_t>uid_{0};
    std::atomic<ConnState>state_
    {
        ConnState::CONNECTED
    };

    std::shared_ptr<Session>session_;
    mutable std::shared_mutex session_mutex_;
     std::mutex lifecycle_mutex_;

public:
    void ForceClose(const std::string& reason);

    // Guards compound UID, Session and connection-state transitions.
    std::mutex& LifecycleMutex() noexcept { return lifecycle_mutex_; }

};

}
