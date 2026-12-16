#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>

#include <muduo/net/TcpConnection.h>

#include "middleware/redis/redis_client.h"
#include "network/session.h"

namespace network
{

class SessionManager
{
public:

    static SessionManager& Instance();


    // 登录

    std::shared_ptr<Session> Login(
        uint64_t uid,
        const std::string& jwt,
        const muduo::net::TcpConnectionPtr& conn,
        const std::function<bool()>& connection_is_eligible = {});


    // 重连

    std::shared_ptr<Session> Reconnect(
        uint64_t uid,
        const std::string& jwt,
        const muduo::net::TcpConnectionPtr& conn,
        const std::function<bool()>& connection_is_eligible = {});


    // 断线
    // 必须带当前连接
    // 防止：
    //   old connection A->new connection B 登录->Session(uid) = B->A 断开->错误地把 B 的 Session 清掉
    void OnDisconnect(
        uint64_t uid,
        const muduo::net::TcpConnectionPtr& conn);

    // 兼容旧调用
    void OnDisconnect(uint64_t uid);


    // 定时清理

    void Tick();


    // 踢人

    void Kick(
        uint64_t uid,
        const std::string& reason);


    // Session 查询

    std::shared_ptr<Session> FindByUid(
        uint64_t uid);

    // Run a connection-side operation while this UID's lifecycle lock is held.
    // This serializes BindSession/response enqueue against a concurrent login.
    bool RunIfCurrentSession(
        uint64_t uid,
        const std::shared_ptr<Session>& session,
        const muduo::net::TcpConnectionPtr& conn,
        const std::function<bool()>& operation);

    // Non-blocking ownership snapshot for callbacks running on a Muduo IO loop.
    bool IsCurrentSession(
        uint64_t uid,
        const std::shared_ptr<Session>& session,
        const muduo::net::TcpConnectionPtr& conn);

    bool HasSession(
        uint64_t uid);

    size_t OnlineCount() const;


    // Session 删除

    //
    // 正常连接生命周期不应该直接调用
    // RemoveSession(uid) 删除当前 Session
    // 该接口保留给其他业务场景
    //
    void RemoveSession(
        uint64_t uid);


    // 心跳

    bool RefreshHeartbeat(
        uint64_t uid,
        const muduo::net::TcpConnectionPtr& conn);


    // Kick callback

    //
    // Callback receives the exact connection owned by the retired Session.
    // Server must not rediscover the target through uid_map_.
    using KickCallback =
        std::function<
            void(
                uint64_t,
                const muduo::net::TcpConnectionPtr&,
                const std::string&)>;

    void SetKickCallback(
        KickCallback callback);

private:

    SessionManager();

    SessionManager(
        const SessionManager&) = delete;

    SessionManager& operator=(
        const SessionManager&) = delete;

private:


    // Session map


    bool AddSession(
        const std::shared_ptr<Session>& session);

    std::shared_ptr<std::mutex> GetUidMutex(uint64_t uid);


    // Redis


    bool SaveSessionToRedis(
        const Session& session);

    bool LoadSessionFromRedis(
        uint64_t uid,
        Session& session);


    // Cross gateway kick


    void PublishKick(
        uint64_t uid,
        const std::string& target_gateway,
        const std::string& expected_session_id,
        uint64_t expected_version);

    void StartKickSubscriber();

    void HandleKickMessage(
        const std::string& msg);

    void OnKickMessage(
        uint64_t uid,
        const std::string& expected_session_id,
        uint64_t expected_version);

private:


    // Session storage


    std::unordered_map<
        uint64_t,
        std::shared_ptr<Session>>
            sessions_;

    mutable std::shared_mutex
        mutex_;

    std::mutex uid_mutex_map_mutex_;
    std::unordered_map<uint64_t, std::weak_ptr<std::mutex>> uid_mutexes_;

    std::atomic<uint64_t>
        online_count_{0};


    // Redis


    RedisClient redis_;


    // Gateway


    std::string gateway_id_;


    // Kick callback


    KickCallback kick_cb_;


    // Redis subscriber


    std::atomic<bool>
        subscriber_started_{false};
};

}
