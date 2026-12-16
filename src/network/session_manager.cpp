#include "network/session_manager.h"
#include<stdexcept>
#include <chrono>
#include <functional>
#include <limits>
#include <mutex>
#include <shared_mutex>
#include <vector>
#include <openssl/rand.h>
#include "middleware/monitor/prometheus.h"
#include <spdlog/spdlog.h>

#include "common/config.h"
#include "network/cmd.h"
#include "network/codec.h"
#include "game_server/game_server_router.h"

namespace network
{

namespace
{

constexpr auto kSessionTimeout =
    std::chrono::seconds(60);

std::string GenerateSessionId()
{
    unsigned char bytes[16]{};
    if (RAND_bytes(bytes, static_cast<int>(sizeof(bytes))) != 1)
    {
        return {};
    }

    static constexpr char kHex[] = "0123456789abcdef";
    std::string result(sizeof(bytes) * 2, '0');
    for (std::size_t i = 0; i < sizeof(bytes); ++i)
    {
        result[i * 2] = kHex[(bytes[i] >> 4) & 0x0F];
        result[i * 2 + 1] = kHex[bytes[i] & 0x0F];
    }
    return result;
}

}


// Singleton


SessionManager&
SessionManager::Instance()
{
    static SessionManager instance;
    return instance;
}


// Constructor


SessionManager::SessionManager()
{
    gateway_id_ =
        Config::instance()
            .get()
            .gateway_id;

    SPDLOG_INFO(
        "SessionManager initialize gateway={}",
        gateway_id_);

    // redis_.Start();
    // StartKickSubscriber();
    if (!redis_.Start())
    {
        SPDLOG_CRITICAL(
            "SessionManager initialization failed: Redis unavailable");

        throw std::runtime_error(
            "SessionManager requires Redis to start successfully");
    }

    StartKickSubscriber();
}


// Kick callback


void SessionManager::SetKickCallback(
    KickCallback callback)
{
    kick_cb_ =
        std::move(callback);

    SPDLOG_INFO(
        "SessionManager kick callback registered");
}


std::shared_ptr<std::mutex> SessionManager::GetUidMutex(uint64_t uid)
{
    std::lock_guard<std::mutex> lock(uid_mutex_map_mutex_);

    auto& weak_mutex = uid_mutexes_[uid];
    auto mutex = weak_mutex.lock();
    if (!mutex)
    {
        mutex = std::make_shared<std::mutex>();
        weak_mutex = mutex;
    }

    // Keep expired per-UID lock entries from growing without bound.
    if (uid_mutexes_.size() > 4096)
    {
        for (auto it = uid_mutexes_.begin(); it != uid_mutexes_.end();)
        {
            if (it->second.expired())
            {
                it = uid_mutexes_.erase(it);
            }
            else
            {
                ++it;
            }
        }
    }

    return mutex;
}


std::shared_ptr<Session>
SessionManager::Login(
    uint64_t uid,
    const std::string& jwt,
    const muduo::net::TcpConnectionPtr& conn,
    const std::function<bool()>& connection_is_eligible)
{
    if (uid == 0 || jwt.empty() || !conn || !conn->connected())
    {
        SPDLOG_WARN("[LOGIN] rejected invalid request uid={}", uid);
        return nullptr;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    // A request may have been queued before this connection was kicked and
    // only reach a worker after the kick. Revalidate under the UID lifecycle
    // lock so a stale connection cannot publish a new durable Session.
    if (connection_is_eligible && !connection_is_eligible())
    {
        SPDLOG_INFO("[LOGIN] stale/terminal connection rejected uid={}", uid);
        return nullptr;
    }

    const auto selected_game_server = game_server::GameServerRouter::Instance().SelectForNewSession();
    if (!selected_game_server)
    {
        SPDLOG_ERROR("[LOGIN] no healthy GameServer node available uid={}", uid);
        return nullptr;
    }

    RedisClient::SessionData redis_before;
    const auto load_status =
        redis_.LoadSessionDetailed(uid, redis_before);
    if (load_status != RedisClient::SessionLoadStatus::OK &&
        load_status != RedisClient::SessionLoadStatus::NOT_FOUND)
    {
        SPDLOG_ERROR("[LOGIN] Redis session state unavailable/invalid uid={} status={}",
                     uid, static_cast<int>(load_status));
        return nullptr;
    }
    const bool has_redis_session =
        load_status == RedisClient::SessionLoadStatus::OK;
    const uint64_t expected_version =
        has_redis_session ? redis_before.version : 0;
    if (expected_version == std::numeric_limits<uint64_t>::max())
    {
        SPDLOG_ERROR("[LOGIN] session version exhausted uid={}", uid);
        return nullptr;
    }

    auto session = std::make_shared<Session>();
    session->uid = uid;
    session->jwt = jwt;
    session->session_id = GenerateSessionId();
    if (session->session_id.empty())
    {
        SPDLOG_ERROR("[LOGIN] session id generation failed uid={}", uid);
        return nullptr;
    }
    session->gateway_id = gateway_id_;
    session->game_server_id = selected_game_server->id();
    session->conn = conn;
    session->version = expected_version + 1;
    session->Online();

    try
    {
        session->client_ip = conn->peerAddress().toIpPort();
    }
    catch (...)
    {
        session->client_ip.clear();
    }

    // Redis is the durable authority. A failed/ambiguous write is verified
    // by its unique session_id before deciding whether the commit succeeded.
    if (!SaveSessionToRedis(*session))
    {
        SPDLOG_ERROR("[LOGIN] Redis commit failed uid={} version={}",
                     uid, session->version);
        return nullptr;
    }

    std::shared_ptr<Session> old_session;
    bool had_local_session = false;
    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        auto it = sessions_.find(uid);
        if (it != sessions_.end() && it->second)
        {
            old_session = it->second;
            had_local_session = true;
            it->second = session;
        }
        else
        {
            sessions_[uid] = session;
            ++online_count_;
        }
    }

    if (old_session)
    {
        muduo::net::TcpConnectionPtr old_conn;
        {
            std::lock_guard<std::mutex> lock(old_session->mutex);
            old_conn = old_session->conn.lock();
            if (old_conn && old_conn != conn)
            {
                old_session->Kicking("duplicate login");
            }
        }

        if (old_conn && old_conn != conn && kick_cb_)
        {
            kick_cb_(uid, old_conn, "duplicate login");
        }
    }

    if (has_redis_session &&
        redis_before.online &&
        !redis_before.gateway.empty() &&
        redis_before.gateway != gateway_id_)
    {
        PublishKick(uid, redis_before.gateway, redis_before.session_id, redis_before.version);
    }

    SPDLOG_INFO(
        "session login committed uid={} gateway={} duplicate={}",
        uid, gateway_id_, had_local_session || has_redis_session);
    return session;
}


// Reconnect

std::shared_ptr<Session>
SessionManager::Reconnect(
    uint64_t uid,
    const std::string& jwt,
    const muduo::net::TcpConnectionPtr& conn,
    const std::function<bool()>& connection_is_eligible)
{
    if (uid == 0 || jwt.empty() || !conn || !conn->connected())
    {
        SPDLOG_WARN("[RECONNECT] rejected invalid request uid={}", uid);
        return nullptr;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    // Reject work that was queued before this connection became terminal.
    if (connection_is_eligible && !connection_is_eligible())
    {
        SPDLOG_INFO("[RECONNECT] stale/terminal connection rejected uid={}", uid);
        return nullptr;
    }

    RedisClient::SessionData durable;
    const auto load_status = redis_.LoadSessionDetailed(uid, durable);
    if (load_status != RedisClient::SessionLoadStatus::OK ||
        durable.uid != uid || durable.jwt.empty())
    {
        if (load_status == RedisClient::SessionLoadStatus::NOT_FOUND)
        {
            SPDLOG_WARN("[RECONNECT] durable session not found uid={}", uid);
        }
        else
        {
            SPDLOG_ERROR("[RECONNECT] durable session unavailable/invalid uid={} status={}",
                         uid, static_cast<int>(load_status));
        }
        return nullptr;
    }
    if (!durable.reconnectable)
    {
        SPDLOG_WARN("[RECONNECT] durable session is revoked/non-reconnectable uid={}", uid);
        return nullptr;
    }
    if (durable.game_server_id.empty() ||
        !game_server::GameServerRouter::Instance().ResolveForReconnect(durable.game_server_id))
    {
        SPDLOG_ERROR("[RECONNECT] assigned GameServer node is missing, disabled, or unhealthy uid={} gs={}",
                     uid, durable.game_server_id);
        return nullptr;
    }
    if (durable.version == std::numeric_limits<uint64_t>::max())
    {
        SPDLOG_ERROR("[RECONNECT] session version exhausted uid={}", uid);
        return nullptr;
    }

    const auto tokenMatches = [](const std::string& expected,
                                 const std::string& provided) -> bool
    {
        if (expected.empty() || expected.size() != provided.size())
        {
            return false;
        }
        unsigned char diff = 0;
        for (std::size_t i = 0; i < expected.size(); ++i)
        {
            diff |= static_cast<unsigned char>(
                static_cast<unsigned char>(expected[i]) ^
                static_cast<unsigned char>(provided[i]));
        }
        return diff == 0;
    };

    if (!tokenMatches(durable.jwt, jwt))
    {
        SPDLOG_WARN("[RECONNECT] token mismatch uid={}", uid);
        return nullptr;
    }

    std::shared_ptr<Session> old_session;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it != sessions_.end())
        {
            old_session = it->second;
        }
    }

    // Build a candidate without mutating the currently published Session.
    auto candidate = std::make_shared<Session>();
    candidate->uid = durable.uid;
    candidate->version = durable.version + 1;
    candidate->jwt = durable.jwt;
    // Rotate the session identity on reconnect so delayed kick messages cannot
    // target a session created by a later reconnect/login.
    candidate->session_id = GenerateSessionId();
    if (candidate->session_id.empty())
    {
        return nullptr;
    }
    candidate->gateway_id = gateway_id_;
    candidate->game_server_id = durable.game_server_id;
    candidate->conn = conn;
    candidate->client_ip = durable.client_ip;
    try
    {
        candidate->client_ip = conn->peerAddress().toIpPort();
    }
    catch (...)
    {
    }
    candidate->Online();
    candidate->Refresh();

    if (!SaveSessionToRedis(*candidate))
    {
        SPDLOG_ERROR("[RECONNECT] Redis commit not confirmed uid={} version={}",
                     uid, candidate->version);
        return nullptr;
    }

    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        auto it = sessions_.find(uid);
        if (it != sessions_.end() && it->second)
        {
            old_session = it->second;
            it->second = candidate;
        }
        else
        {
            sessions_[uid] = candidate;
            ++online_count_;
        }
    }

    if (old_session)
    {
        muduo::net::TcpConnectionPtr old_conn;
        {
            std::lock_guard<std::mutex> lock(old_session->mutex);
            old_conn = old_session->conn.lock();
            if (old_conn && old_conn != conn)
            {
                old_session->Kicking("reconnect replaced connection");
            }
        }
        if (old_conn && old_conn != conn && kick_cb_)
        {
            kick_cb_(uid, old_conn, "reconnect replaced connection");
        }
    }

    if (durable.online &&
        !durable.gateway.empty() &&
        durable.gateway != gateway_id_)
    {
        PublishKick(uid, durable.gateway, durable.session_id, durable.version);
    }

    SPDLOG_INFO("[RECONNECT] committed uid={} gateway={} version={}",
                uid, gateway_id_, candidate->version);
    return candidate;
}


// AddSession


bool SessionManager::AddSession(
    const std::shared_ptr<Session>& session)
{
    if (!session)
    {
        return false;
    }

    auto uid_mutex = GetUidMutex(session->uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    RedisClient::SessionData durable;
    uint64_t local_version = 0;
    std::string local_session_id;
    std::string local_jwt;
    std::string local_gateway;
    std::string local_game_server_id;
    {
        std::lock_guard<std::mutex> session_lock(session->mutex);
        local_version = session->version;
        local_session_id = session->session_id;
        local_jwt = session->jwt;
        local_gateway = session->gateway_id;
        local_game_server_id = session->game_server_id;
    }

    if (!redis_.LoadSession(session->uid, durable) ||
        durable.version != local_version ||
        durable.session_id != local_session_id ||
        durable.jwt != local_jwt ||
        durable.gateway != local_gateway ||
        durable.game_server_id != local_game_server_id)
    {
        return false;
    }

    std::unique_lock<
        std::shared_mutex>
            lock(mutex_);

    auto it =
        sessions_.find(
            session->uid);

    if (it != sessions_.end())
    {
        it->second =
            session;

        return true;
    }

    sessions_.emplace(
        session->uid,
        session);

    ++online_count_;

    return true;
}


// RemoveSession


void SessionManager::RemoveSession(uint64_t uid)
{
    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    std::shared_ptr<Session> session;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it == sessions_.end() || !it->second)
        {
            return;
        }
        session = it->second;
    }

    RedisClient::SessionData durable;
    if (!redis_.LoadSession(uid, durable))
    {
        SPDLOG_WARN("[SESSION_REMOVE] unable to read durable session uid={}", uid);
        return;
    }

    if (durable.version == std::numeric_limits<uint64_t>::max())
    {
        SPDLOG_ERROR("[SESSION_REMOVE] session version exhausted uid={}", uid);
        return;
    }

    auto candidate = std::make_shared<Session>();
    muduo::net::TcpConnectionPtr removed_conn;
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        if (session->session_id != durable.session_id ||
            session->version != durable.version ||
            session->gateway_id != gateway_id_ ||
            durable.gateway != gateway_id_ ||
            session->game_server_id.empty() ||
            durable.game_server_id != session->game_server_id)
        {
            SPDLOG_WARN("[SESSION_REMOVE] stale session; removal rejected uid={}", uid);
            return;
        }

        candidate->uid = session->uid;
        candidate->jwt = session->jwt;
        candidate->session_id = session->session_id;
        candidate->gateway_id = session->gateway_id;
        candidate->game_server_id = session->game_server_id;
        candidate->device_id = session->device_id;
        candidate->client_ip = session->client_ip;
        candidate->version = durable.version + 1;
        candidate->login_time = session->login_time;
        candidate->last_active = session->last_active;
        candidate->expire_time = session->expire_time;
        removed_conn = session->conn.lock();
        candidate->state.store(SessionState::EXPIRED, std::memory_order_release);
    }

    if (!SaveSessionToRedis(*candidate))
    {
        SPDLOG_ERROR("[SESSION_REMOVE] durable revoke failed; retaining session uid={}", uid);
        return;
    }

    {
        std::lock_guard<std::mutex> lock(session->mutex);
        session->version = candidate->version;
        session->Expired();
        session->conn.reset();
    }

    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it == sessions_.end() || it->second != session)
        {
            return;
        }
        sessions_.erase(it);
        if (online_count_ > 0)
        {
            --online_count_;
        }
    }

    if (removed_conn)
    {
        removed_conn->shutdown();
    }

    SPDLOG_INFO("session removed and revoked uid={}", uid);
}


// FindByUid


std::shared_ptr<Session>
SessionManager::FindByUid(
    uint64_t uid)
{
    std::shared_lock<
        std::shared_mutex>
            lock(mutex_);

    auto it =
        sessions_.find(uid);

    if (it == sessions_.end())
    {
        return nullptr;
    }

    return it->second;
}


// HasSession


bool SessionManager::RunIfCurrentSession(
    uint64_t uid,
    const std::shared_ptr<Session>& session,
    const muduo::net::TcpConnectionPtr& conn,
    const std::function<bool()>& operation)
{
    if (uid == 0 || !session || !conn || !conn->connected() || !operation)
    {
        return false;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    if (!conn->connected() || FindByUid(uid) != session)
    {
        return false;
    }

    {
        std::lock_guard<std::mutex> session_lock(session->mutex);
        if (session->uid != uid ||
            session->gateway_id != gateway_id_ ||
            session->conn.lock() != conn ||
            !session->IsOnline())
        {
            return false;
        }
    }

    // The UID lifecycle lock remains held until the operation has completed.
    return operation();
}


bool SessionManager::IsCurrentSession(
    uint64_t uid,
    const std::shared_ptr<Session>& session,
    const muduo::net::TcpConnectionPtr& conn)
{
    if (uid == 0 || !session || !conn || !conn->connected() ||
        FindByUid(uid) != session)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(session->mutex);
    return session->uid == uid &&
           session->gateway_id == gateway_id_ &&
           session->conn.lock() == conn &&
           session->IsOnline();
}

bool SessionManager::HasSession(
    uint64_t uid)
{
    std::shared_lock<
        std::shared_mutex>
            lock(mutex_);

    return
        sessions_.find(uid)
        != sessions_.end();
}


// OnlineCount


size_t SessionManager::OnlineCount()
    const
{
    return online_count_.load(
        std::memory_order_relaxed);
}


// OnDisconnect
// 关键：必须校验 Connection 身份
void SessionManager::OnDisconnect(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn)
{
    if (uid == 0 || !conn)
    {
        return;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    std::shared_ptr<Session> session;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it == sessions_.end() || !it->second)
        {
            return;
        }
        session = it->second;
    }

    RedisClient::SessionData durable;
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        const auto current_conn = session->conn.lock();
        if (!current_conn || current_conn != conn)
        {
            SPDLOG_DEBUG("ignore stale disconnect uid={} conn={}",
                         uid, conn->name());
            return;
        }
    }

    // Redis may already contain a newer login from another gateway.
    if (!redis_.LoadSession(uid, durable))
    {
        SPDLOG_WARN("[DISCONNECT] unable to read durable session uid={}", uid);
        return;
    }

    if (durable.version == std::numeric_limits<uint64_t>::max())
    {
        SPDLOG_ERROR("[DISCONNECT] session version exhausted uid={}", uid);
        return;
    }

    auto candidate = std::make_shared<Session>();
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        if (session->conn.lock() != conn ||
            session->version != durable.version ||
            session->session_id != durable.session_id ||
            session->gateway_id != gateway_id_ ||
            durable.gateway != gateway_id_ ||
            session->game_server_id.empty() ||
            durable.game_server_id != session->game_server_id)
        {
            SPDLOG_WARN("[DISCONNECT] session changed before commit uid={}", uid);
            return;
        }

        candidate->uid = session->uid;
        candidate->jwt = session->jwt;
        candidate->session_id = session->session_id;
        candidate->gateway_id = session->gateway_id;
        candidate->game_server_id = session->game_server_id;
        candidate->device_id = session->device_id;
        candidate->client_ip = session->client_ip;
        candidate->version = durable.version + 1;
        candidate->login_time = session->login_time;
        candidate->last_active = session->last_active;
        candidate->expire_time = session->expire_time;
        candidate->state.store(SessionState::OFFLINE, std::memory_order_release);
    }

    if (!SaveSessionToRedis(*candidate))
    {
        SPDLOG_ERROR("[DISCONNECT] Redis commit failed; keeping current session state uid={}",
                     uid);
        return;
    }

    {
        std::lock_guard<std::mutex> lock(session->mutex);
        // UID lock prevents another local lifecycle operation from replacing it.
        if (session->conn.lock() != conn)
        {
            return;
        }
        session->version = candidate->version;
        session->state.store(SessionState::OFFLINE, std::memory_order_release);
        session->conn.reset();
    }

    SPDLOG_INFO("session disconnect committed uid={} conn={}",
                uid, conn->name());
}


// Compatibility overload: still requires the current connection identity.
void SessionManager::OnDisconnect(uint64_t uid)
{
    auto session = FindByUid(uid);
    if (!session)
    {
        return;
    }

    muduo::net::TcpConnectionPtr conn;
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        conn = session->conn.lock();
    }

    if (conn)
    {
        OnDisconnect(uid, conn);
    }
}


// RefreshHeartbeat


bool SessionManager::RefreshHeartbeat(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn)
{
    if (uid == 0 || !conn)
    {
        return false;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    auto session = FindByUid(uid);
    if (!session)
    {
        return false;
    }

    std::lock_guard<std::mutex> lock(session->mutex);
    if (session->uid != uid ||
        session->gateway_id != gateway_id_ ||
        session->conn.lock() != conn ||
        !session->IsOnline())
    {
        return false;
    }

    session->Refresh();
    // Heartbeats are volatile liveness signals; Redis is not rewritten.
    return true;
}


// Tick


void SessionManager::Tick()
{
    std::vector<uint64_t> timeout_list;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        for (const auto& item : sessions_)
        {
            if (!item.second)
            {
                continue;
            }
            std::lock_guard<std::mutex> session_lock(item.second->mutex);
            if (item.second->IsOnline() &&
                item.second->IsTimeout(kSessionTimeout))
            {
                timeout_list.push_back(item.first);
            }
        }
    }

    for (const uint64_t uid : timeout_list)
    {
        auto uid_mutex = GetUidMutex(uid);
        std::lock_guard<std::mutex> uid_lock(*uid_mutex);

        std::shared_ptr<Session> session;
        {
            std::shared_lock<std::shared_mutex> lock(mutex_);
            const auto it = sessions_.find(uid);
            if (it == sessions_.end() || !it->second)
            {
                continue;
            }
            session = it->second;
        }

        RedisClient::SessionData durable;
        if (!redis_.LoadSession(uid, durable))
        {
            continue;
        }

        if (durable.version == std::numeric_limits<uint64_t>::max())
        {
            SPDLOG_ERROR("[TIMEOUT] session version exhausted uid={}", uid);
            continue;
        }

        auto candidate = std::make_shared<Session>();
        muduo::net::TcpConnectionPtr conn;
        {
            std::lock_guard<std::mutex> lock(session->mutex);
            if (!session->IsOnline() || !session->IsTimeout(kSessionTimeout) ||
                session->session_id != durable.session_id ||
                session->version != durable.version ||
                session->gateway_id != gateway_id_ ||
                session->game_server_id.empty() ||
                durable.game_server_id != session->game_server_id)
            {
                continue;
            }

            candidate->uid = session->uid;
            candidate->jwt = session->jwt;
            candidate->session_id = session->session_id;
            candidate->gateway_id = session->gateway_id;
            candidate->game_server_id = session->game_server_id;
            candidate->device_id = session->device_id;
            candidate->client_ip = session->client_ip;
            candidate->version = durable.version + 1;
            candidate->login_time = session->login_time;
            candidate->last_active = session->last_active;
            candidate->expire_time = session->expire_time;
            candidate->state.store(SessionState::EXPIRED, std::memory_order_release);
            conn = session->conn.lock();
        }

        if (!SaveSessionToRedis(*candidate))
        {
            SPDLOG_ERROR("[TIMEOUT] Redis commit failed; session retained uid={}", uid);
            continue;
        }

        {
            std::lock_guard<std::mutex> lock(session->mutex);
            session->version = candidate->version;
            session->Expired();
            session->conn.reset();
        }

        {
            std::unique_lock<std::shared_mutex> lock(mutex_);
            const auto it = sessions_.find(uid);
            if (it == sessions_.end() || it->second != session)
            {
                continue;
            }
            sessions_.erase(it);
            if (online_count_ > 0)
            {
                --online_count_;
            }
            monitor::PrometheusMetrics::Instance().IncHeartbeatTimeout();
        }

        if (conn && kick_cb_)
        {
            kick_cb_(uid, conn, "session timeout");
        }

        SPDLOG_INFO("session timeout committed uid={}", uid);
    }
}


// Kick
// 普通主动踢人 / 跨网关踢人使用
// Duplicate Login 不通过这里找 Session，因为 duplicate login 时 map 已经替换成新 Session
//


void SessionManager::Kick(
    uint64_t uid,
    const std::string& reason)
{
    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    std::shared_ptr<Session> session;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it == sessions_.end() || !it->second)
        {
            SPDLOG_WARN("Kick session not found uid={} reason={}", uid, reason);
            return;
        }
        session = it->second;
    }

    RedisClient::SessionData durable;
    if (!redis_.LoadSession(uid, durable))
    {
        SPDLOG_WARN("[KICK] unable to read durable session uid={} reason={}", uid, reason);
        return;
    }

    if (durable.version == std::numeric_limits<uint64_t>::max())
    {
        SPDLOG_ERROR("[KICK] session version exhausted uid={}", uid);
        return;
    }

    auto candidate = std::make_shared<Session>();
    muduo::net::TcpConnectionPtr target_conn;
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        if (session->session_id != durable.session_id ||
            session->version != durable.version ||
            session->gateway_id != gateway_id_ ||
            durable.gateway != gateway_id_ ||
            session->game_server_id.empty() ||
            durable.game_server_id != session->game_server_id)
        {
            SPDLOG_WARN("[KICK] rejected stale session uid={} reason={}", uid, reason);
            return;
        }
        candidate->uid = session->uid;
        candidate->jwt = session->jwt;
        candidate->session_id = session->session_id;
        candidate->gateway_id = session->gateway_id;
        candidate->game_server_id = session->game_server_id;
        candidate->device_id = session->device_id;
        candidate->client_ip = session->client_ip;
        candidate->version = durable.version + 1;
        candidate->login_time = session->login_time;
        candidate->last_active = session->last_active;
        candidate->expire_time = session->expire_time;
        target_conn = session->conn.lock();
        candidate->state.store(SessionState::KICKING, std::memory_order_release);
        candidate->kick_reason = reason;
    }

    if (!SaveSessionToRedis(*candidate))
    {
        SPDLOG_ERROR("[KICK] Redis commit failed; not kicking uid={} reason={}",
                     uid, reason);
        return;
    }

    {
        std::lock_guard<std::mutex> lock(session->mutex);
        session->version = candidate->version;
        session->Kicking(reason);
    }

    if (kick_cb_ && target_conn)
    {
        kick_cb_(uid, target_conn, reason);
    }
    else
    {
        SPDLOG_ERROR("kick callback not registered uid={} reason={}", uid, reason);
    }
}


// Remote Kick


void SessionManager::OnKickMessage(
    uint64_t uid,
    const std::string& expected_session_id,
    uint64_t expected_version)
{
    if (uid == 0 || expected_session_id.empty() || expected_version == 0)
    {
        return;
    }

    auto uid_mutex = GetUidMutex(uid);
    std::lock_guard<std::mutex> uid_lock(*uid_mutex);

    std::shared_ptr<Session> session;
    {
        std::shared_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it == sessions_.end() || !it->second)
        {
            return;
        }
        session = it->second;
    }

    muduo::net::TcpConnectionPtr conn;
    {
        std::lock_guard<std::mutex> lock(session->mutex);
        // A delayed notification may only retire the exact session it names.
        if (session->session_id != expected_session_id ||
            session->version != expected_version ||
            session->gateway_id != gateway_id_)
        {
            SPDLOG_INFO("ignore stale remote kick uid={} expected_version={}",
                        uid, expected_version);
            return;
        }
        conn = session->conn.lock();
        session->Kicking("remote gateway");
    }

    if (conn && kick_cb_)
    {
        kick_cb_(uid, conn, "remote gateway");
    }
    else if (conn)
    {
        conn->shutdown();
    }

    {
        std::unique_lock<std::shared_mutex> lock(mutex_);
        const auto it = sessions_.find(uid);
        if (it != sessions_.end() && it->second == session)
        {
            sessions_.erase(it);
            if (online_count_ > 0)
            {
                --online_count_;
            }
        }
    }

    SPDLOG_INFO("receive versioned remote kick uid={} gateway={} version={}",
                uid, gateway_id_, expected_version);
}


// PublishKick


void SessionManager::PublishKick(
    uint64_t uid,
    const std::string& target_gateway,
    const std::string& expected_session_id,
    uint64_t expected_version)
{
    if (uid == 0 || target_gateway.empty() || expected_session_id.empty() ||
        expected_version == 0)
    {
        return;
    }

    const std::string channel = "gateway_kick_" + target_gateway;
    // Format: uid|old_session_id|old_version. UID-only messages are unsafe.
    const std::string payload = std::to_string(uid) + "|" +
        expected_session_id + "|" + std::to_string(expected_version);
    if (!redis_.Publish(channel, payload))
    {
        SPDLOG_ERROR("publish versioned kick failed uid={} gateway={} version={}",
                     uid, target_gateway, expected_version);
        return;
    }

    SPDLOG_INFO("publish versioned kick uid={} gateway={} version={}",
                uid, target_gateway, expected_version);
}


bool SessionManager::SaveSessionToRedis(
    const Session& session)
{
    RedisClient::SessionData data;
    {
        std::lock_guard<std::mutex> lock(session.mutex);
        data.uid = session.uid;
        data.version = session.version;
        const auto state = session.state.load(std::memory_order_acquire);
        data.online = state == SessionState::ONLINE;
        data.reconnectable =
            state != SessionState::KICKING && state != SessionState::EXPIRED;
        data.gateway = session.gateway_id;
        data.game_server_id = session.game_server_id;
        data.session_id = session.session_id;
        data.jwt = session.jwt;
        data.client_ip = session.client_ip;
        data.login_time =
            std::chrono::duration_cast<std::chrono::seconds>(
                session.login_time.time_since_epoch()).count();
        data.update_time =
            std::chrono::duration_cast<std::chrono::seconds>(
                session.last_active.time_since_epoch()).count();
    }

    if (data.uid == 0 || data.version == 0 ||
        data.session_id.empty() || data.jwt.empty() ||
        data.game_server_id.empty())
    {
        return false;
    }

    // Every transition must compare against exactly the previous durable version.
    // if (redis_.CASSession(data.uid, data.version - 1, data))
    // {
    //     return true;
    // }
    using Clock = std::chrono::steady_clock;
    const auto redis_started_at = Clock::now();

    const bool saved =
        redis_.CASSession(data.uid, data.version - 1, data);

    monitor::PrometheusMetrics::Instance()
        .ObserveRedisOperation(
            std::chrono::duration<double>(
                Clock::now() - redis_started_at).count());
    if (saved) {
        return true;
    }

    // A timeout/network error can happen after Redis executed the Lua script.
    // Confirm only this exact candidate; never blindly retry or roll back Redis.
    // RedisClient::SessionData observed;
    // return redis_.LoadSession(data.uid, observed) &&
    //        observed.version == data.version &&
    //        observed.session_id == data.session_id &&
    //        observed.jwt == data.jwt &&
    //        observed.gateway == data.gateway &&
    //        observed.online == data.online &&
    //        observed.update_time == data.update_time;

    RedisClient::SessionData observed;

    const auto verify_started_at = Clock::now();

    const bool loaded =
        redis_.LoadSession(data.uid, observed);

    monitor::PrometheusMetrics::Instance()
        .ObserveRedisOperation(
            std::chrono::duration<double>(
                Clock::now() - verify_started_at).count());

    return loaded &&
        observed.version == data.version &&
        observed.session_id == data.session_id &&
        observed.jwt == data.jwt &&
        observed.gateway == data.gateway &&
        observed.game_server_id == data.game_server_id &&
        observed.online == data.online &&
        observed.reconnectable == data.reconnectable &&
        observed.update_time == data.update_time;
}


// LoadSessionFromRedis


bool SessionManager::LoadSessionFromRedis(
    uint64_t uid,
    Session& session)
{
    RedisClient::SessionData data;

    if (!redis_.LoadSession(
            uid,
            data))
    {
        return false;
    }

    session.uid =
        data.uid;

    session.version =
        data.version;

    session.jwt =
        data.jwt;

    session.session_id =
        data.session_id;

    session.gateway_id =
        data.gateway;

    session.game_server_id =
        data.game_server_id;

    session.client_ip =
        data.client_ip;

    session.login_time =
        std::chrono::steady_clock::now();

    session.last_active =
        std::chrono::steady_clock::now();

    if (data.online)
    {
        session.Online();
    }
    else
    {
        session.Offline();
    }

    return true;
}


// StartKickSubscriber


void SessionManager::StartKickSubscriber()
{
    bool expected =
        false;

    if (!subscriber_started_
            .compare_exchange_strong(
                expected,
                true))
    {
        return;
    }

    std::string channel =
        "gateway_kick_" +
        gateway_id_;

    redis_.Subscribe(
        channel,
        [this](
            const std::string&,
            const std::string& msg)
        {
            HandleKickMessage(
                msg);
        });

    SPDLOG_INFO(
        "kick subscriber started channel={}",
        channel);
}


// HandleKickMessage


void SessionManager::HandleKickMessage(
    const std::string& msg)
{
    try
    {
        const auto first = msg.find('|');
        const auto second = first == std::string::npos
            ? std::string::npos : msg.find('|', first + 1);
        if (first == std::string::npos || second == std::string::npos ||
            msg.find('|', second + 1) != std::string::npos)
        {
            SPDLOG_WARN("reject unversioned/invalid kick message");
            return;
        }

        const auto uid_text = msg.substr(0, first);
        const auto session_id = msg.substr(first + 1, second - first - 1);
        const auto version_text = msg.substr(second + 1);
        if (uid_text.empty() || session_id.empty() || version_text.empty())
        {
            SPDLOG_WARN("reject incomplete kick message");
            return;
        }

        std::size_t uid_used = 0;
        std::size_t version_used = 0;
        const auto uid = std::stoull(uid_text, &uid_used);
        const auto version = std::stoull(version_text, &version_used);
        if (uid_used != uid_text.size() || version_used != version_text.size())
        {
            SPDLOG_WARN("reject malformed kick message");
            return;
        }
        OnKickMessage(uid, session_id, version);
    }
    catch (const std::exception& e)
    {
        SPDLOG_ERROR("invalid kick message error={}", e.what());
    }
}

}
