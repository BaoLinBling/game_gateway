#include "network/server.h"
#include<stdexcept>
#include <chrono>
#include <exception>
#include <limits>
#include <thread>
#include <utility>

#include <spdlog/spdlog.h>

#include "business/login/login_handler.h"
#include "game_server/game_server_node_manager.h"
#include "game_server/game_server_router.h"
#include "common/trace.h"
#include "game_server.pb.h"
#include "common/config.h"
#include "middleware/monitor/prometheus.h"
#include "network/cmd.h"
#include "network/codec.h"
#include "network/session_manager.h"
#include "network/response_queue.h"
#include "user_service.pb.h"

namespace network
{
namespace
{

class RpcPendingGuard final
{
public:
    explicit RpcPendingGuard(std::atomic<uint64_t>& pending) : pending_(pending) {}
    ~RpcPendingGuard() {
        pending_.fetch_sub(1, std::memory_order_acq_rel);
        monitor::PrometheusMetrics::Instance().DecRpcInFlight();
    }
    RpcPendingGuard(const RpcPendingGuard&) = delete;
    RpcPendingGuard& operator=(const RpcPendingGuard&) = delete;
private:
    std::atomic<uint64_t>& pending_;
};

class ResponseQueueLoopRegistration
{
public:
    void Set(muduo::net::EventLoop* loop) noexcept
    {
        loop_ = loop;
    }

    ~ResponseQueueLoopRegistration()
    {
        if (loop_ != nullptr &&
            !ResponseQueue::UnregisterLoop(loop_))
        {
            SPDLOG_ERROR(
                "IO thread failed to unregister ResponseQueue EventLoop");
        }
    }

private:
    muduo::net::EventLoop* loop_{nullptr};
};

void RegisterResponseQueueIoLoop(muduo::net::EventLoop* loop)
{
    thread_local ResponseQueueLoopRegistration registration;

    if (!ResponseQueue::RegisterLoop(loop))
    {
        SPDLOG_CRITICAL(
            "Failed to register Muduo IO EventLoop with ResponseQueue");
        std::terminate();
    }

    // The thread-local guard unregisters this loop after Muduo's IO thread
    // has stopped. Graceful shutdown waits for all pending callbacks first.
    registration.Set(loop);
}

} // namespace

Server::MessageCallbackGuard::~MessageCallbackGuard()
{
    if (server_ != nullptr)
    {
        server_->LeaveMessageCallback();
    }
}

bool Server::EnterMessageCallback()
{
    std::lock_guard<std::mutex> lock(message_gate_mutex_);
    if (!accepting_messages_)
    {
        return false;
    }
    ++active_message_callbacks_;
    return true;
}

void Server::LeaveMessageCallback() noexcept
{
    std::lock_guard<std::mutex> lock(message_gate_mutex_);
    if (active_message_callbacks_ > 0)
    {
        --active_message_callbacks_;
    }
}

std::size_t Server::ActiveMessageCallbacks() const noexcept
{
    std::lock_guard<std::mutex> lock(message_gate_mutex_);
    return active_message_callbacks_;
}


// Constructor


Server::Server(
    muduo::net::EventLoop* loop,
    int port)

    : loop_(loop),
      server_(
          loop,
          muduo::net::InetAddress(
              "0.0.0.0",
              port),
          "GameGateway"),
      listen_port_(port)
{
    gateway_id_ =
        Config::instance()
            .get()
            .gateway_id;

    server_.setThreadNum(
        std::thread::hardware_concurrency());

    // Every TcpServer IO thread owns a distinct EventLoop. Register each one
    // before it starts accepting connections so ResponseQueue::Send can post
    // to conn->getLoop() regardless of which IO thread owns the connection.
    server_.setThreadInitCallback(
        [](muduo::net::EventLoop* io_loop)
        {
            RegisterResponseQueueIoLoop(io_loop);
        });

    InitCallbacks();

    RegisterHandlers();

    InitTimers();

    SessionManager::Instance()
        .SetKickCallback(
            [this](
                uint64_t uid,
                const muduo::net::TcpConnectionPtr& target_conn,
                const std::string& reason)
            {
                this->KickConnection(
                    uid,
                    target_conn,
                    reason);
            });

    if (!ResponseQueue::RegisterLoop(loop_)) {
        throw std::runtime_error(
            "Server failed to register ResponseQueue EventLoop");
    }
}


// Destructor


Server::~Server()
{
    Stop();
    if (loop_ != nullptr &&
        !ResponseQueue::UnregisterLoop(loop_)) {
        SPDLOG_ERROR(
            "Server failed to unregister ResponseQueue EventLoop");
    }
}


// Start


void Server::Start()
{
    if (running_.exchange(true))
    {
        return;
    }

    server_.start();

    SPDLOG_INFO(
        "gateway start port={} gateway={}",
        listen_port_,
        gateway_id_);
}


// Stop


void Server::Stop()
{
    BeginShutdown();
    // Stop() 是直接关停路径；先关闭响应入口，避免工作线程继续向已停止的 EventLoop 投递响应
    if (!ResponseQueue::StopAcceptingAll()) {
        SPDLOG_ERROR(
            "Server::Stop could not close ResponseQueue posting");
    }
    dispatcher_.Shutdown(true);
    FinishShutdown();
}


// BeginShutdown


void Server::BeginShutdown()
{
    if (shutdown_started_.exchange(true, std::memory_order_acq_rel))
    {
        return;
    }

    {
        std::lock_guard<std::mutex> lock(message_gate_mutex_);
        accepting_messages_ = false;
        running_.store(false, std::memory_order_release);
    }

    // Muduo TcpServer does not expose a public stop-listening API.
    // OnConnection/AddConnection reject and close newly accepted sockets during shutdown.
    SPDLOG_INFO("gateway entered shutdown; new application connections will be rejected");
}


// ShutdownReady


bool Server::ShutdownReady()
{
    // 必须先确保不会再产生新的业务响应
    if (ActiveMessageCallbacks() != 0 ||
        dispatcher_.PendingTasks() != 0 ||
        dispatcher_.ActiveWorkers() != 0 ||
        rpc_pending_.load(std::memory_order_acquire) != 0) {
        return false;
    }

    // 业务处理已排空，此后拒绝所有新的响应投递
    if (!ResponseQueue::StopAcceptingAll()) {
        SPDLOG_ERROR(
            "Server::ShutdownReady could not close ResponseQueue posting");
        return false;
    }

    // Responses can be queued on any TcpServer IO EventLoop, not only loop_.
    // Wait for the global count before allowing Muduo's IO threads to stop.
    return ResponseQueue::Pending() == 0;
}


// FinishShutdown


void Server::FinishShutdown()
{
    if (shutdown_finished_.exchange(true, std::memory_order_acq_rel))
    {
        return;
    }

    std::vector<muduo::net::TcpConnectionPtr> close_list;
    {
        std::shared_lock<std::shared_mutex> lock(conn_mutex_);
        close_list.reserve(connections_.size());
        for (const auto& item : connections_)
        {
            if (!item.second)
            {
                continue;
            }
            auto conn = item.second->GetTcpConnection();
            if (conn)
            {
                close_list.push_back(std::move(conn));
            }
        }
    }

    for (const auto& conn : close_list)
    {
        if (!conn)
        {
            continue;
        }
        RemoveConnection(conn);
        conn->shutdown();
    }

    {
        std::unique_lock<std::shared_mutex> lock(conn_mutex_);
        uid_map_.clear();
        connections_.clear();
    }

    SPDLOG_INFO("gateway stopped");
}


// Running


bool Server::Running() const
{
    return running_.load(
        std::memory_order_acquire);
}


// InitCallbacks


void Server::InitCallbacks()
{
    server_.setConnectionCallback(
        std::bind(
            &Server::OnConnection,
            this,
            std::placeholders::_1));

    server_.setMessageCallback(
        std::bind(
            &Server::OnMessage,
            this,
            std::placeholders::_1,
            std::placeholders::_2,
            std::placeholders::_3));

    server_.setWriteCompleteCallback(
        std::bind(
            &Server::OnWriteComplete,
            this,
            std::placeholders::_1));

    /*
    server_.setHighWaterMarkCallback(
        std::bind(
            &Server::OnHighWaterMark,
            this,
            std::placeholders::_1,
            std::placeholders::_2),
        64 * 1024);
    */
}


// InitTimers


void Server::InitTimers()
{
    loop_->runEvery(
        1.0,
        std::bind(
            &Server::OnSecondTimer,
            this));

    loop_->runEvery(
        5.0,
        std::bind(
            &Server::OnTimer,
            this));

    loop_->runEvery(
        60.0,
        std::bind(
            &Server::OnMinuteTimer,
            this));
}


// AddConnection


bool Server::AddConnection(
    const muduo::net::TcpConnectionPtr& conn)
{
    if (!conn)
    {
        return false;
    }

    if (!Running())
    {
        conn->shutdown();
        return false;
    }

    auto connection =
        std::make_shared<Connection>(
            conn,
            &dispatcher_);

    connection->SetState(
        ConnState::CONNECTED);

    {
        std::unique_lock<
            std::shared_mutex>
                lock(conn_mutex_);

        auto result =
            connections_.emplace(
                conn->name(),
                connection);

        if (!result.second)
        {
            SPDLOG_WARN(
                "connection already exists {}",
                conn->name());

            return false;
        }

        ++connection_count_;
    }

    monitor::PrometheusMetrics::
        Instance()
            .IncConnection();

    SPDLOG_INFO(
        "connection add {}",
        conn->name());

    return true;
}


void Server::RemoveConnection(
    const muduo::net::TcpConnectionPtr& conn)
{
    if (!conn)
        return;

    auto connection = FindConnection(conn);
    if (!connection || connection->GetTcpConnection() != conn)
        return;

    uint64_t uid = 0;
    bool was_authed = false;
    bool removed = false;
    {
        // Do not hold conn_mutex_ while acquiring the lifecycle mutex. All
        // compound transitions use lifecycle_mutex_ -> conn_mutex_.
        std::lock_guard<std::mutex> lifecycle_lock(connection->LifecycleMutex());

        {
            std::unique_lock<std::shared_mutex> map_lock(conn_mutex_);
            const auto it = connections_.find(conn->name());
            if (it == connections_.end() || it->second != connection)
                return;

            uid = connection->GetUid();
            const ConnState state = connection->GetState();
            if (state != ConnState::KICKED && state != ConnState::CLOSED) {
                if (connection->TrySetState(state, ConnState::CLOSED))
                    was_authed = (state == ConnState::AUTHED);
            }

            if (uid != 0) {
                const auto uid_it = uid_map_.find(uid);
                if (uid_it != uid_map_.end()) {
                    const auto mapped = uid_it->second.lock();
                    if (!mapped || mapped == connection)
                        uid_map_.erase(uid_it);
                }
            }

            connections_.erase(it);
            connection_count_.fetch_sub(1, std::memory_order_relaxed);
            removed = true;
        }

        if (was_authed) {
            uint64_t current = auth_connection_count_.load(std::memory_order_relaxed);
            while (current > 0 && !auth_connection_count_.compare_exchange_weak(
                       current, current - 1, std::memory_order_relaxed)) {}
        }

        // Clear this Connection's local identity only after preserving uid for
        // SessionManager::OnDisconnect(uid, conn). Never touch another mapping.
        connection->BindUid(0);
        connection->AttachSession(nullptr);
    }

    if (!removed)
        return;

    if (uid != 0)
        SessionManager::Instance().OnDisconnect(uid, conn);

    disconnect_count_.fetch_add(1, std::memory_order_relaxed);
    monitor::PrometheusMetrics::Instance().DecConnection();
    SPDLOG_INFO("connection remove {}", conn->name());
}

// FindConnection


std::shared_ptr<Connection>
Server::FindConnection(
    const muduo::net::TcpConnectionPtr& conn)
{
    if (!conn)
    {
        return nullptr;
    }

    return FindConnection(
        conn->name());
}


// FindConnection


std::shared_ptr<Connection>
Server::FindConnection(
    const std::string& conn_name)
{
    std::shared_lock<
        std::shared_mutex>
            lock(conn_mutex_);

    auto it =
        connections_.find(
            conn_name);

    if (it ==
        connections_.end())
    {
        return nullptr;
    }

    return it->second;
}


// ConnectionCount


size_t Server::ConnectionCount() const
{
    return connection_count_.load(
        std::memory_order_relaxed);
}


// OnConnection


void Server::OnConnection(
    const muduo::net::TcpConnectionPtr& conn)
{
    if (!conn)
    {
        return;
    }

    if (conn->connected())
    {
        if (AddConnection(conn))
        {
            SPDLOG_INFO(
                "new connection {}",
                conn->name());
        }

        return;
    }

    RemoveConnection(conn);

    SPDLOG_INFO(
        "connection closed {}",
        conn->name());
}


// OnMessage


void Server::OnMessage(
    const muduo::net::TcpConnectionPtr& conn,
    muduo::net::Buffer* buf,
    muduo::Timestamp receive_time)
{
    (void)receive_time;

    if (!conn || !buf || !EnterMessageCallback())
    {
        return;
    }

    MessageCallbackGuard callback_guard(this);

    auto connection =
        FindConnection(conn);

    if (!connection)
    {
        return;
    }

    recv_bytes_ +=
        static_cast<uint64_t>(
            buf->readableBytes());

    ++recv_packet_count_;

    connection->RefreshActive();

    connection->OnMessage(buf);
}


// BindSession
// Login/Reconnect 成功之后调用
// uid_map_ 的写入与 connection 绑定必须保持一致
//


bool Server::BindSession(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn,
    const std::shared_ptr<Session>& session)
{
    return SessionManager::Instance().RunIfCurrentSession(
        uid, session, conn,
        [this, uid, conn, session]()
        {
            return BindSessionImpl(uid, conn, session);
        });
}

bool Server::BindSessionImpl(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn,
    const std::shared_ptr<Session>& session)
{
    if (uid == 0 || !conn || !conn->connected() || !session)
        return false;

    auto connection = FindConnection(conn);
    if (!connection || connection->GetTcpConnection() != conn)
        return false;

    // Lock order: SessionManager UID lock -> Connection lifecycle mutex -> conn_mutex_.
    // RunIfCurrentSession() already owns the UID lock for this whole function.
    std::lock_guard<std::mutex> lifecycle_lock(connection->LifecycleMutex());

    {
        std::lock_guard<std::mutex> session_lock(session->mutex);
        if (session->uid != uid || session->version == 0 ||
            session->session_id.empty() || session->gateway_id != gateway_id_ ||
            session->conn.lock() != conn || !session->IsOnline())
            return false;
    }
    if (!conn->connected() ||
        SessionManager::Instance().FindByUid(uid) != session)
        return false;

    const ConnState state = connection->GetState();
    if (state == ConnState::KICKED || state == ConnState::CLOSED)
        return false;

    const uint64_t old_uid = connection->GetUid();
    const bool was_authed = state == ConnState::AUTHED;

    // A live authenticated TCP connection must not silently change account.
    // That would orphan the old UID's Session while reusing its auth counter.
    if (was_authed && old_uid != uid)
        return false;

    {
        std::unique_lock<std::shared_mutex> map_lock(conn_mutex_);
        const auto existing = connections_.find(conn->name());
        if (existing == connections_.end() || existing->second != connection)
            return false;

        if (old_uid != 0 && old_uid != uid) {
            const auto old_it = uid_map_.find(old_uid);
            if (old_it != uid_map_.end()) {
                const auto mapped = old_it->second.lock();
                if (!mapped || mapped == connection)
                    uid_map_.erase(old_it);
            }
        }
        uid_map_[uid] = connection;
    }

    connection->BindUid(uid);
    connection->AttachSession(session);

    if (!was_authed) {
        // Lifecycle mutex makes the state transition and its counter ownership
        // mutually exclusive with KickConnection/RemoveConnection.
        if (!connection->TrySetState(ConnState::CONNECTED, ConnState::AUTHED)) {
            std::unique_lock<std::shared_mutex> map_lock(conn_mutex_);
            const auto it = uid_map_.find(uid);
            if (it != uid_map_.end() && it->second.lock() == connection)
                uid_map_.erase(it);
            connection->BindUid(0);
            connection->AttachSession(nullptr);
            return false;
        }
        auth_connection_count_.fetch_add(1, std::memory_order_relaxed);
    }

    connection->RefreshActive();
    SPDLOG_INFO("BindSession uid={} conn={} was_authed={}",
                uid, conn->name(), was_authed);
    return true;
}

// UnbindSession

void Server::UnbindSession(uint64_t uid)
{
    if (uid == 0)
        return;

    auto session = SessionManager::Instance().FindByUid(uid);
    if (!session)
        return;

    muduo::net::TcpConnectionPtr raw_conn;
    {
        std::lock_guard<std::mutex> session_lock(session->mutex);
        raw_conn = session->conn.lock();
    }
    if (!raw_conn)
        return;

    SessionManager::Instance().RunIfCurrentSession(
        uid, session, raw_conn,
        [this, uid, session, raw_conn]() -> bool {
            auto connection = FindConnection(raw_conn);
            if (!connection || connection->GetTcpConnection() != raw_conn)
                return false;

            std::lock_guard<std::mutex> lifecycle_lock(connection->LifecycleMutex());
            if (connection->GetUid() != uid || connection->GetSession() != session)
                return false;

            const ConnState state = connection->GetState();
            if (state != ConnState::AUTHED && state != ConnState::CONNECTED)
                return false;

            // Validate ownership before changing state/counters. The UID lock
            // prevents a legitimate replacement from changing this mapping.
            {
                std::unique_lock<std::shared_mutex> map_lock(conn_mutex_);
                const auto it = uid_map_.find(uid);
                if (it != uid_map_.end()) {
                    const auto mapped = it->second.lock();
                    if (mapped && mapped != connection)
                        return false;
                    uid_map_.erase(it);
                }
            }

            if (state == ConnState::AUTHED) {
                if (!connection->TrySetState(ConnState::AUTHED, ConnState::CONNECTED))
                    return false;
                uint64_t current = auth_connection_count_.load(std::memory_order_relaxed);
                while (current > 0 && !auth_connection_count_.compare_exchange_weak(
                           current, current - 1, std::memory_order_relaxed)) {}
            }
            connection->BindUid(0);
            connection->AttachSession(nullptr);
            return true;
        });
}

// RefreshHeartbeat


void Server::RefreshHeartbeat(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& conn)
{
    SessionManager::Instance().RefreshHeartbeat(uid, conn);
}


// RegisterHandlers


void Server::RegisterHandlers()
{
    dispatcher_.Register(CMD_HEARTBEAT_REQ,
        [this](const muduo::net::TcpConnectionPtr& conn,
               const PacketHeader& header,
               const std::string& payload)
        {
            if (!conn || !conn->connected()) return;
            user::HeartbeatRequest req;
            if (!req.ParseFromString(payload)) {
                SPDLOG_WARN("invalid heartbeat payload conn={}", conn->name());
                return;
            }

            auto connection = FindConnection(conn);
            if (!connection ||
                !connection->IsAuthed() ||
                connection->GetUid() == 0 ||
                connection->GetUid() != header.uid ||
                !SessionManager::Instance().RefreshHeartbeat(header.uid, conn))
            {
                SPDLOG_WARN("heartbeat rejected: unauthenticated or stale connection "
                            "uid={} conn={}", header.uid, conn->name());
                return;
            }

            connection->RefreshActive();
            user::HeartbeatResponse resp;
            resp.set_ts(req.ts());
            std::string body;
            if (!resp.SerializeToString(&body)) return;
            auto packet = Codec::Encode(CMD_HEARTBEAT_RESP, header.seq, header.uid, body);
            SendResponse(conn, std::move(packet));
        });



        dispatcher_.Register(CMD_LOGIN_REQ,
            [this](const muduo::net::TcpConnectionPtr& conn,
                const PacketHeader& header,
                const std::string& payload)
            {
                if (!conn || !conn->connected())
                {
                    return;
                }

                const auto connection_is_eligible = [this, conn]()
                {
                    if (!conn->connected())
                    {
                        return false;
                    }
                    const auto current = FindConnection(conn);
                    if (!current)
                    {
                        return false;
                    }
                    const auto state = current->GetState();
                    return state != ConnState::KICKED &&
                           state != ConnState::CLOSED;
                };

                if (!connection_is_eligible())
                {
                    return;
                }

                user::LoginRequest req;

                if (!req.ParseFromString(payload))
                {
                    monitor::PrometheusMetrics::Instance().IncLoginFail();
                    SPDLOG_WARN(
                        "invalid login payload conn={}",
                        conn->name());
                    return;
                }

                user::LoginResponse resp;

                const auto sendLoginFailure =
                    [&](uint64_t response_uid, int err)
                    {
                        monitor::PrometheusMetrics::Instance().IncLoginFail();
                        resp.Clear();
                        resp.set_ok(false);
                        resp.set_err(err);

                        std::string body;

                        if (!resp.SerializeToString(&body))
                        {
                            SPDLOG_ERROR(
                                "serialize login failure failed conn={}",
                                conn->name());
                            return;
                        }

                        SendResponse(
                            conn,
                            Codec::Encode(
                                CMD_LOGIN_RESP,
                                header.seq,
                                response_uid,
                                body));
                    };

                // UID 以数据库校验结果为准，不信任客户端提交的 UID
                LoginHandler login(kafka_producer_);
                auto result = login.Login(
                    req.user_id(),
                    req.phone(),
                    req.pwd());

                if (!result.ok ||
                    result.user_id == 0 ||
                    result.jwt.empty())
                {
                    SPDLOG_WARN(
                        "login authentication failed conn={} err={}",
                        conn->name(),
                        result.err);

                    sendLoginFailure(req.user_id(), 1);
                    return;
                }

                const uint64_t uid = result.user_id;

                auto session =
                    SessionManager::Instance().Login(
                        uid,
                        result.jwt,
                        conn,
                        connection_is_eligible);

                if (!session)
                {
                    if (connection_is_eligible())
                    {
                        SPDLOG_ERROR(
                            "session login failed uid={} conn={}",
                            uid,
                            conn->name());
                        sendLoginFailure(uid, 2);
                    }
                    return;
                }

                // Session 必须与本次登录的 UID、Token 一致
                bool session_matches = false;

                {
                    std::lock_guard<std::mutex> lock(session->mutex);

                    session_matches =
                        session->uid == uid &&
                        session->jwt == result.jwt;
                }
                session_matches =
                    session_matches &&
                    SessionManager::Instance().FindByUid(uid) == session;

                if (!session_matches)
                {
                    SPDLOG_ERROR(
                        "login session mismatch uid={} conn={}",
                        uid, conn->name());

                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SessionManager::Instance().OnDisconnect(uid, conn);
                        sendLoginFailure(uid, 2);
                    }
                    else
                    {
                        SPDLOG_INFO("login completion suppressed: session superseded uid={} conn={}",
                                    uid, conn->name());
                    }
                    return;
                }

                if (!BindSession(uid, conn, session))
                {
                    SPDLOG_ERROR("BindSession failed uid={} conn={}", uid, conn->name());

                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SessionManager::Instance().OnDisconnect(uid, conn);
                        sendLoginFailure(uid, 3);
                    }
                    else
                    {
                        SPDLOG_INFO("login bind suppressed: session superseded uid={} conn={}",
                                    uid, conn->name());
                    }
                    return;
                }

                // 连接可能在业务处理期间断开
                // if (!conn->connected())
                // {
                //     SessionManager::Instance().OnDisconnect(
                //         uid,
                //         conn);
                //     return;
                // }

                auto bound_connection = FindConnection(conn);

                bool owns_session =
                    conn->connected() &&
                    bound_connection &&
                    bound_connection->GetUid() == uid &&
                    bound_connection->GetSession() == session &&
                    SessionManager::Instance().FindByUid(uid) == session;

                {
                    std::lock_guard<std::mutex> lock(session->mutex);
                    owns_session =
                        owns_session &&
                        session->uid == uid &&
                        session->conn.lock() == conn;
                }

                if (!owns_session) {
                    SPDLOG_WARN(
                        "async business completion rejected: session ownership changed "
                        "uid={} conn={}",
                        uid,
                        conn->name());

                    // OnDisconnect 带当前连接，避免清理已经被其他连接接管的 Session
                    SessionManager::Instance().OnDisconnect(uid, conn);
                    return;
                }

                resp.Clear();
                resp.set_ok(true);
                resp.set_user_id(uid);
                resp.set_jwt(result.jwt);
                resp.set_err(0);

                std::string body;

                if (!resp.SerializeToString(&body))
                {
                    SPDLOG_ERROR(
                        "serialize login response failed uid={}",
                        uid);
                    return;
                }

                const auto packet = Codec::Encode(
                    CMD_LOGIN_RESP,
                    header.seq,
                    uid,
                    body);

                // if (SendResponse(conn, packet))
                // {
                //     ++login_count_;

                //     SPDLOG_INFO(
                //         "login success uid={} conn={}",
                //         uid,
                //         conn->name());
                // }

                const bool login_response_enqueued =
                    SessionManager::Instance().RunIfCurrentSession(
                        uid, session, conn,
                        [this, &conn, &packet]()
                        {
                            return SendResponse(conn, packet);
                        });

                if (!login_response_enqueued)
                {
                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SPDLOG_ERROR(
                            "login response enqueue failed; closing connection "
                            "uid={} conn={}", uid, conn->name());
                        conn->shutdown();
                    }
                    else
                    {
                        SPDLOG_INFO(
                            "login response suppressed because session was superseded "
                            "uid={} conn={}", uid, conn->name());
                    }
                    return;
                }

                // Publish only after the success response was accepted while
                // this exact Session still owned the UID.
                try
                {
                    kafka_producer_.send("login success uid=" + std::to_string(uid));
                }
                catch (const std::exception& ex)
                {
                    SPDLOG_ERROR("[LOGIN] Kafka event failed uid={} error={}", uid, ex.what());
                }
                catch (...)
                {
                    SPDLOG_ERROR("[LOGIN] Kafka event failed uid={} unknown error", uid);
                }

                ++login_count_;
                monitor::PrometheusMetrics::Instance().IncLoginSuccess();

                SPDLOG_INFO(
                    "login success uid={} conn={}",
                    uid,
                    conn->name());
        });


            dispatcher_.Register(CMD_RECONNECT_REQ,
            [this](const muduo::net::TcpConnectionPtr& conn,
                const PacketHeader& header,
                const std::string& payload)
            {
                if (!conn || !conn->connected())
                {
                    return;
                }

                const auto connection_is_eligible = [this, conn]()
                {
                    if (!conn->connected())
                    {
                        return false;
                    }
                    const auto current = FindConnection(conn);
                    if (!current)
                    {
                        return false;
                    }
                    const auto state = current->GetState();
                    return state != ConnState::KICKED &&
                           state != ConnState::CLOSED;
                };

                if (!connection_is_eligible())
                {
                    return;
                }

                user::ReconnectRequest req;

                if (!req.ParseFromString(payload))
                {
                    monitor::PrometheusMetrics::Instance().IncReconnectFail();
                    SPDLOG_WARN(
                        "invalid reconnect payload conn={}",
                        conn->name());
                    return;
                }

                user::ReconnectResponse resp;

                const auto sendReconnectFailure =
                    [&](uint64_t response_uid, int err)
                    {
                        monitor::PrometheusMetrics::Instance().IncReconnectFail();
                        resp.Clear();
                        resp.set_ok(false);
                        resp.set_err(err);

                        std::string body;

                        if (!resp.SerializeToString(&body))
                        {
                            SPDLOG_ERROR(
                                "serialize reconnect failure failed conn={}",
                                conn->name());
                            return;
                        }

                        SendResponse(
                            conn,
                            Codec::Encode(
                                CMD_RECONNECT_RESP,
                                header.seq,
                                response_uid,
                                body));
                    };

                const uint64_t uid = req.user_id();
                const std::string& token = req.jwt();

                if (uid == 0 || token.empty())
                {
                    sendReconnectFailure(uid, 1);
                    return;
                }

                auto session =
                    SessionManager::Instance().Reconnect(
                        uid,
                        token,
                        conn,
                        connection_is_eligible);

                if (!session)
                {
                    if (connection_is_eligible())
                    {
                        SPDLOG_WARN(
                            "reconnect rejected uid={} conn={}",
                            uid,
                            conn->name());
                        sendReconnectFailure(uid, 1);
                    }
                    return;
                }

                // 再次确认返回的 Session 与请求身份一致
                bool session_matches = false;

                {
                    std::lock_guard<std::mutex> lock(session->mutex);

                    session_matches =
                        session->uid == uid &&
                        session->jwt == token;
                }
                session_matches =
                    session_matches &&
                    SessionManager::Instance().FindByUid(uid) == session;

                if (!session_matches)
                {
                    SPDLOG_ERROR("reconnect session mismatch uid={} conn={}", uid, conn->name());

                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SessionManager::Instance().OnDisconnect(uid, conn);
                        sendReconnectFailure(uid, 2);
                    }
                    else
                    {
                        SPDLOG_INFO("reconnect completion suppressed: session superseded uid={} conn={}",
                                    uid, conn->name());
                    }
                    return;
                }

                if (!BindSession(uid, conn, session))
                {
                    SPDLOG_ERROR("BindSession reconnect failed uid={} conn={}", uid, conn->name());

                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SessionManager::Instance().OnDisconnect(uid, conn);
                        sendReconnectFailure(uid, 2);
                    }
                    else
                    {
                        SPDLOG_INFO("reconnect bind suppressed: session superseded uid={} conn={}",
                                    uid, conn->name());
                    }
                    return;
                }

                // if (!conn->connected())
                // {
                //     SessionManager::Instance().OnDisconnect(
                //         uid,
                //         conn);
                //     return;
                // }

                auto bound_connection = FindConnection(conn);

                bool owns_session =
                    conn->connected() &&
                    bound_connection &&
                    bound_connection->GetUid() == uid &&
                    bound_connection->GetSession() == session &&
                    SessionManager::Instance().FindByUid(uid) == session;

                {
                    std::lock_guard<std::mutex> lock(session->mutex);
                    owns_session =
                        owns_session &&
                        session->uid == uid &&
                        session->conn.lock() == conn;
                }

                if (!owns_session) {
                    SPDLOG_WARN(
                        "async business completion rejected: session ownership changed "
                        "uid={} conn={}",
                        uid,
                        conn->name());

                    // OnDisconnect 带当前连接，避免清理已经被其他连接接管的 Session
                    SessionManager::Instance().OnDisconnect(uid, conn);
                    return;
                }


                resp.Clear();
                resp.set_ok(true);
                resp.set_user_id(uid);
                resp.set_jwt(token);
                resp.set_err(0);

                std::string body;

                if (!resp.SerializeToString(&body))
                {
                    SPDLOG_ERROR(
                        "serialize reconnect response failed uid={}",
                        uid);
                    return;
                }

                const auto packet = Codec::Encode(
                    CMD_RECONNECT_RESP,
                    header.seq,
                    uid,
                    body);

                // if (SendResponse(conn, packet))
                // {
                //     ++reconnect_count_;

                //     SPDLOG_INFO(
                //         "reconnect success uid={} conn={}",
                //         uid,
                //         conn->name());
                // }

                const bool reconnect_response_enqueued =
                    SessionManager::Instance().RunIfCurrentSession(
                        uid, session, conn,
                        [this, &conn, &packet]()
                        {
                            return SendResponse(conn, packet);
                        });

                if (!reconnect_response_enqueued)
                {
                    if (SessionManager::Instance().FindByUid(uid) == session)
                    {
                        SPDLOG_ERROR(
                            "reconnect response enqueue failed; closing connection "
                            "uid={} conn={}", uid, conn->name());
                        conn->shutdown();
                    }
                    else
                    {
                        SPDLOG_INFO(
                            "reconnect response suppressed because session was superseded "
                            "uid={} conn={}", uid, conn->name());
                    }
                    return;
                }

                ++reconnect_count_;
                monitor::PrometheusMetrics::Instance().IncReconnectSuccess();

                SPDLOG_INFO(
                    "reconnect success uid={} conn={}",
                    uid,
                    conn->name());
            });

    // 客户端 payload 使用 gameserver::ForwardRequest 作为业务封包
    // Gateway 只信任其中的 cmd/payload，身份字段一律从当前 Session 重建
    dispatcher_.Register(CMD_GAME_FORWARD_REQ,
        [this](const muduo::net::TcpConnectionPtr& conn,
               const PacketHeader& header,
               const std::string& payload)
        {
            if (!conn || !conn->connected()) return;
            auto connection = FindConnection(conn);
            if (!connection || !connection->IsAuthed()) return;

            const uint64_t uid = connection->GetUid();
            const auto session = connection->GetSession();
            if (uid == 0 || uid > std::numeric_limits<uint32_t>::max() ||
                header.uid != static_cast<uint32_t>(uid) || !session)
            {
                SPDLOG_WARN("game forward rejected invalid connection identity conn={}",
                            conn->name());
                return;
            }

            gameserver::ForwardRequest client_request;
            if (!client_request.ParseFromString(payload) ||
                client_request.cmd() == 0 ||
                client_request.cmd() == CMD_GAME_FORWARD_REQ ||
                client_request.cmd() == CMD_GAME_FORWARD_RESP)
            {
                SPDLOG_WARN("game forward rejected malformed/invalid business request uid={}", uid);
                return;
            }

            std::string game_server_id;
            std::string session_id;
            {
                std::lock_guard<std::mutex> lock(session->mutex);
                if (session->uid != uid || session->conn.lock() != conn ||
                    !session->IsOnline() || session->game_server_id.empty() ||
                    session->session_id.empty())
                {
                    return;
                }
                game_server_id = session->game_server_id;
                session_id = session->session_id;
            }

            const auto post_response =
                [this, conn, session, uid, seq = header.seq](std::string response_body)
                {
                    return ResponseQueue::Post(
                        conn->getLoop(),
                        [this, conn, session, uid, seq,
                         response_body = std::move(response_body)]() mutable
                        {
                            auto current_connection = FindConnection(conn);
                            const bool owns_session =
                                current_connection &&
                                current_connection->GetUid() == uid &&
                                current_connection->GetSession() == session &&
                                current_connection->IsAuthed() &&
                                SessionManager::Instance().IsCurrentSession(uid, session, conn);
                            if (owns_session)
                            {
                                std::string packet = Codec::Encode(
                                    CMD_GAME_FORWARD_RESP,
                                    seq,
                                    static_cast<uint32_t>(uid),
                                    response_body);
                                const auto bytes = packet.size();
                                conn->send(packet);
                                send_packet_count_.fetch_add(1, std::memory_order_relaxed);
                                send_bytes_.fetch_add(bytes, std::memory_order_relaxed);
                                monitor::PrometheusMetrics::Instance().IncSendPackets();
                                monitor::PrometheusMetrics::Instance().IncSendBytes(bytes);
                            }

                            if (!owns_session)
                            {
                                SPDLOG_DEBUG("GameServer response suppressed for stale/disconnected session uid={}",
                                             uid);
                            }
                        });
                };

            const auto make_error_response =
                [game_server_id](int code, const std::string& message)
                {
                    gameserver::ForwardResponse response;
                    response.set_code(code);
                    response.set_message(message);
                    response.set_game_server_id(game_server_id);
                    return response;
                };

            auto& rpc_metrics = monitor::PrometheusMetrics::Instance();
            rpc_metrics.IncRpcRequests();
            auto game_client =
                game_server::GameServerRouter::Instance().ResolveForForward(game_server_id);
            if (!game_client)
            {
                rpc_metrics.IncRpcFailure();
                auto response = make_error_response(503, "assigned GameServer is unavailable");
                std::string body;
                if (response.SerializeToString(&body) && !post_response(std::move(body)))
                {
                    SPDLOG_WARN("ResponseQueue rejected unavailable-node response uid={} gs={}",
                                uid, game_server_id);
                }
                return;
            }

            gameserver::ForwardRequest rpc_request;
            rpc_request.set_uid(uid);
            rpc_request.set_session_id(session_id);
            rpc_request.set_cmd(client_request.cmd());
            rpc_request.set_payload(client_request.payload());
            rpc_request.set_gateway_id(gateway_id_);
            rpc_request.set_trace_id(Trace::generateTraceId());

            rpc_pending_.fetch_add(1, std::memory_order_acq_rel);
            rpc_metrics.IncRpcInFlight();

            const auto rpc_started_at = std::chrono::steady_clock::now();

            // 一个 RPC 生命周期只能结算一次
            // 回调、提交失败和异常路径共用同一个完成状态
            auto rpc_finished = std::make_shared<std::atomic<bool>>(false);

            auto finish_rpc = [this, rpc_finished, rpc_started_at]() -> bool {
                bool expected = false;

                if (!rpc_finished->compare_exchange_strong(
                        expected,
                        true,
                        std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    return false;
                }

                auto& metrics = monitor::PrometheusMetrics::Instance();

                metrics.ObserveRpcDuration(
                    std::chrono::duration<double>(
                        std::chrono::steady_clock::now() - rpc_started_at).count());

                rpc_pending_.fetch_sub(1, std::memory_order_acq_rel);
                metrics.DecRpcInFlight();

                return true;
            };

            std::string submit_error;
            bool submitted = false;

            try {
                submitted = game_client->ForwardAsync(
                    rpc_request,
                    game_server::GameServerNodeManager::Instance()
                        .options().rpc_timeout_ms,

                    [this,
                    uid,
                    game_server_id,
                    post_response,
                    make_error_response,
                    finish_rpc]
                    (
                        bool transport_ok,
                        const gameserver::ForwardResponse& rpc_response,
                        const std::string& rpc_error
                    ) {
                        // 必须首先完成生命周期结算
                        // 即使回调与提交失败路径交错，也只会结算一次
                        if (!finish_rpc()) {
                            return;
                        }

                        auto& metrics =
                            monitor::PrometheusMetrics::Instance();

                        if (!transport_ok) {
                            metrics.IncRpcFailure();

                            const bool timed_out =
                                rpc_error.find("timeout") != std::string::npos ||
                                rpc_error.find("Timeout") != std::string::npos ||
                                rpc_error.find("timed out") != std::string::npos ||
                                rpc_error.find("Timed out") != std::string::npos ||
                                rpc_error.find("ETIMEDOUT") != std::string::npos;

                            if (timed_out) {
                                metrics.IncRpcTimeout();
                            }

                            const int error_code = timed_out ? 504 : 502;

                            auto response = make_error_response(
                                error_code,
                                "GameServer RPC failed: " + rpc_error);

                            std::string body;

                            if (response.SerializeToString(&body) &&
                                !post_response(std::move(body))) {
                                SPDLOG_WARN(
                                    "ResponseQueue rejected RPC failure response "
                                    "uid={} gs={}",
                                    uid,
                                    game_server_id);
                            }

                            return;
                        }

                        if (rpc_response.game_server_id() != game_server_id) {
                            metrics.IncRpcFailure();

                            auto response = make_error_response(
                                502,
                                "GameServer response node ID mismatch");

                            std::string body;

                            if (response.SerializeToString(&body)) {
                                post_response(std::move(body));
                            }

                            SPDLOG_ERROR(
                                "GameServer response node ID mismatch "
                                "uid={} expected={} actual={}",
                                uid,
                                game_server_id,
                                rpc_response.game_server_id());

                            return;
                        }

                        // 这里的 success 表示 RPC 传输成功，不是业务操作一定成功
                        metrics.IncRpcSuccess();

                        if (rpc_response.code() != 0) {
                            metrics.IncRpcBusinessFailure();
                        }

                        std::string response_body;

                        if (!rpc_response.SerializeToString(&response_body)) {
                            SPDLOG_ERROR(
                                "serialize GameServer RPC response failed "
                                "uid={} gs={}",
                                uid,
                                game_server_id);
                            return;
                        }

                        if (!post_response(std::move(response_body))) {
                            SPDLOG_WARN(
                                "ResponseQueue rejected GameServer callback "
                                "uid={} gs={}",
                                uid,
                                game_server_id);
                        }
                    },

                    &submit_error);

            } catch (const std::exception& ex) {
                submit_error = ex.what();
                submitted = false;

            } catch (...) {
                submit_error = "unknown exception during RPC submission";
                submitted = false;
            }

            if (!submitted) {
                // 与异步回调共用 finish_rpc，避免重复递减 InFlight
                if (finish_rpc()) {
                    rpc_metrics.IncRpcFailure();

                    auto response = make_error_response(
                        503,
                        "GameServer RPC submission failed: " + submit_error);

                    std::string body;

                    if (response.SerializeToString(&body) &&
                        !post_response(std::move(body))) {
                        SPDLOG_WARN(
                            "ResponseQueue rejected RPC submission failure "
                            "uid={} gs={}",
                            uid,
                            game_server_id);
                    }

                    SPDLOG_WARN(
                        "submit GameServer RPC failed "
                        "uid={} gs={} error={}",
                        uid,
                        game_server_id,
                        submit_error);
                }
            }
        });
}


bool Server::SendResponse(
    const muduo::net::TcpConnectionPtr& conn,
    std::string packet)
{
    auto& metrics =
        monitor::PrometheusMetrics::Instance();

    if (!conn || packet.empty())
    {
        metrics.IncResponseEnqueueRejected();
        return false;
    }

    const auto bytes = packet.size();

    if (!ResponseQueue::Send(conn, std::move(packet)))
    {
        metrics.IncResponseEnqueueRejected();

        SPDLOG_WARN(
            "response queue rejected conn={}",
            conn->name());

        return false;
    }

    send_packet_count_.fetch_add(
        1,
        std::memory_order_relaxed);

    send_bytes_.fetch_add(
        bytes,
        std::memory_order_relaxed);

    return true;
}

// OnWriteComplete


void Server::OnWriteComplete(
    const muduo::net::TcpConnectionPtr& conn)
{
    if (!conn)
    {
        return;
    }

    auto connection =
        FindConnection(conn);

    if (!connection)
    {
        return;
    }

    connection->RefreshActive();

    SPDLOG_DEBUG(
        "write complete {}",
        conn->name());
}


// OnHighWaterMark


void Server::OnHighWaterMark(
    const muduo::net::TcpConnectionPtr& conn,
    size_t bytes)
{
    if (!conn)
    {
        return;
    }

    SPDLOG_WARN(
        "high water mark conn={} bytes={}",
        conn->name(),
        bytes);

    auto connection =
        FindConnection(conn);

    if (connection)
    {
        connection->RefreshActive();
    }

    if (bytes >
        16 * 1024 * 1024)
    {
        SPDLOG_ERROR(
            "close connection because "
            "send buffer too large "
            "conn={} bytes={}",
            conn->name(),
            bytes);

        conn->shutdown();
    }
}


// OnTimer


void Server::OnTimer()
{
    SessionManager::
        Instance()
            .Tick();
}


// OnSecondTimer


void Server::OnSecondTimer()
{
    auto& metrics =
        monitor::PrometheusMetrics::Instance();

    // WorkerQueue 当前状态
    metrics.SetWorkerQueuePending(
        dispatcher_.PendingTasks());

    metrics.SetWorkerActive(
        dispatcher_.ActiveWorkers());

    // ResponseQueue 当前积压
    metrics.SetResponseQueuePending(
        ResponseQueue::Pending());

    // MessageBus 累计统计
    metrics.SetMessageBusAccepted(
        dispatcher_.AcceptedCount());

    metrics.SetMessageBusRejected(
        dispatcher_.QueueRejectedCount());

    // Dispatcher 累计统计
    metrics.SetDispatchCompleted(
        dispatcher_.DispatchCount());

    metrics.SetDispatchFailed(
        dispatcher_.DispatchFailCount());

    SPDLOG_DEBUG(
        "gateway stat "
        "conn={} "
        "auth={} "
        "recv_pkt={} "
        "send_pkt={} "
        "recv_bytes={} "
        "send_bytes={}",
        connection_count_.load(),
        auth_connection_count_.load(),
        recv_packet_count_.load(),
        send_packet_count_.load(),
        recv_bytes_.load(),
        send_bytes_.load());
}


// OnMinuteTimer


void Server::OnMinuteTimer()
{
    SPDLOG_INFO(
        "gateway minute stat "
        "gateway={} "
        "conn={} "
        "auth={} "
        "login={} "
        "reconnect={} "
        "disconnect={} "
        "timeout={} "
        "kick={} "
        "duplicate_login={} "
        "recv_pkt={} "
        "send_pkt={} "
        "recv_bytes={} "
        "send_bytes={}",
        gateway_id_,
        connection_count_.load(),
        auth_connection_count_.load(),
        login_count_.load(),
        reconnect_count_.load(),
        disconnect_count_.load(),
        timeout_count_.load(),
        kick_count_.load(),
        duplicate_login_count_.load(),
        recv_packet_count_.load(),
        send_packet_count_.load(),
        recv_bytes_.load(),
        send_bytes_.load());
}

void Server::KickConnection(
    uint64_t uid,
    const muduo::net::TcpConnectionPtr& target_conn,
    const std::string& reason)
{
    if (uid == 0 || !target_conn)
        return;

    auto connection = FindConnection(target_conn);
    if (!connection || connection->GetTcpConnection() != target_conn) {
        target_conn->shutdown();
        return;
    }

    bool was_authed = false;
    {
        std::lock_guard<std::mutex> lifecycle_lock(connection->LifecycleMutex());
        const uint64_t bound_uid = connection->GetUid();
        if (bound_uid != 0 && bound_uid != uid)
            return;

        const ConnState state = connection->GetState();
        if (state == ConnState::KICKED || state == ConnState::CLOSED)
            return;
        if (!connection->TrySetState(state, ConnState::KICKED))
            return;
        was_authed = state == ConnState::AUTHED;

        if (was_authed) {
            uint64_t current = auth_connection_count_.load(std::memory_order_relaxed);
            while (current > 0 && !auth_connection_count_.compare_exchange_weak(
                       current, current - 1, std::memory_order_relaxed)) {}
        }

        {
            std::unique_lock<std::shared_mutex> map_lock(conn_mutex_);
            const auto it = uid_map_.find(uid);
            if (it != uid_map_.end()) {
                const auto mapped = it->second.lock();
                if (!mapped || mapped == connection)
                    uid_map_.erase(it);
            }
        }
    }

    user::KickResponse resp;
    resp.set_reason(reason);
    std::string body;
    if (!resp.SerializeToString(&body)) {
        target_conn->shutdown();
        return;
    }

    auto packet = Codec::Encode(CMD_KICK, 0, uid, body);
    const auto packet_bytes = packet.size();
    if (!SendResponse(target_conn, std::move(packet))) {
        target_conn->shutdown();
        return;
    }

    kick_count_.fetch_add(1, std::memory_order_relaxed);
    if (reason == "duplicate login")
        duplicate_login_count_.fetch_add(1, std::memory_order_relaxed);
    monitor::PrometheusMetrics::Instance().IncKick();

    SPDLOG_WARN("kick response enqueued uid={} conn={} reason={} bytes={}",
                uid, target_conn->name(), reason, packet_bytes);
    target_conn->getLoop()->queueInLoop([connection, reason]() {
        connection->ForceClose(reason);
    });
}


}
