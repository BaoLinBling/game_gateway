#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <muduo/net/TcpConnection.h>
//
//数据模型层（Domain Layer）
//
namespace network {
enum class SessionState : uint8_t
{
    OFFLINE = 0,
    ONLINE,
    KICKING,
    RECONNECTING,
    EXPIRED
};

class Session
{
public:

    Session() = default;   
    // 用户信息
    uint64_t uid = 0;
    std::string jwt;
    std::string session_id;
 
    // 网关信息
    
    std::string gateway_id;

    // 固定的 GameServer 归属；重连时必须恢复，不能重新分配
    std::string game_server_id;

    std::string device_id;

    std::string client_ip;
   
    // 生命周期
    
    std::chrono::steady_clock::time_point login_time;

    std::chrono::steady_clock::time_point last_active;

    std::chrono::steady_clock::time_point expire_time;
 
    // 连接
    
    std::weak_ptr<muduo::net::TcpConnection> conn;
  
    // Session版本（Redis CAS）
    
    uint64_t version = 1;

    
    // 状态
    
    std::atomic<SessionState> state
    {
        SessionState::OFFLINE
    };

    
    // Kick原因
    
    std::string kick_reason;

    
    // 锁
    
    mutable std::mutex mutex;

public:

    void Online()
    {
        state.store(
            SessionState::ONLINE,
            std::memory_order_release);

        login_time =
            std::chrono::steady_clock::now();

        Refresh();
    }

    void Offline()
    {
        state.store(
            SessionState::OFFLINE,
            std::memory_order_release);

        conn.reset();
    }

    void Reconnecting()
    {
        state.store(
            SessionState::RECONNECTING,
            std::memory_order_release);
    }

    void Kicking(
        const std::string& reason)
    {
        kick_reason = reason;

        state.store(
            SessionState::KICKING,
            std::memory_order_release);
    }

    void Expired()
    {
        state.store(
            SessionState::EXPIRED,
            std::memory_order_release);
    }

    bool IsOnline() const
    {
        return state.load(
            std::memory_order_acquire)
            == SessionState::ONLINE;
    }

    bool IsOffline() const
    {
        return state.load(
            std::memory_order_acquire)
            == SessionState::OFFLINE;
    }

    bool IsExpired() const
    {
        return state.load(
            std::memory_order_acquire)
            == SessionState::EXPIRED;
    }

    void Refresh()
    {
        last_active =
            std::chrono::steady_clock::now();
    }

    void IncreaseVersion()
    {
        ++version;
    }

    bool IsTimeout(
        std::chrono::seconds timeout) const
    {
        return
            std::chrono::steady_clock::now()
            - last_active
            > timeout;
    }
    
};

}