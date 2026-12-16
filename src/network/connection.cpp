
#include "network/connection.h"

#include <algorithm>
#include <mutex>
#include <utility>

#include <spdlog/spdlog.h>

#include "middleware/monitor/prometheus.h"
#include "network/cmd.h"
#include "network/session_manager.h"
#include "user_service.pb.h"

namespace network {
namespace {

constexpr size_t kMaxBufferSize = 4 * 1024 * 1024;

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

}  // namespace

Connection::Connection(const muduo::net::TcpConnectionPtr& conn,
                       Dispatcher* dispatcher)
    : conn_(conn),
      dispatcher_(dispatcher),
      send_queue_(std::make_unique<AsyncSendQueue>(conn)),
      last_active_ms_(NowMs()) {
    recv_buffer_.reserve(64 * 1024);
}

void Connection::OnMessage(muduo::net::Buffer* buf) {
    if (buf == nullptr || !conn_) {
        return;
    }

    const ConnState initial_state = GetState();
    if (initial_state == ConnState::KICKED ||
        initial_state == ConnState::CLOSED) {
        recv_buffer_.clear();
        buf->retrieveAll();
        return;
    }

    const size_t readable = buf->readableBytes();
    monitor::PrometheusMetrics::Instance().IncRecvBytes(readable);

    // 防止接收缓冲区无限增长
    if (recv_buffer_.size() > kMaxBufferSize ||
        readable > kMaxBufferSize - recv_buffer_.size()) {
        recv_buffer_.clear();
        //state_.store(ConnState::CLOSED, std::memory_order_relaxed);
        buf->retrieveAll();
        conn_->shutdown();

        SPDLOG_WARN("receive buffer limit exceeded conn={}", conn_->name());
        return;
    }

    recv_buffer_.insert(
        recv_buffer_.end(), buf->peek(), buf->peek() + readable);
    buf->retrieveAll();

    PacketHeader header;
    std::string payload;

    while (Codec::Decode(recv_buffer_, header, payload)) {
        const ConnState current_state = GetState();
        if (current_state == ConnState::KICKED ||
            current_state == ConnState::CLOSED) {
            recv_buffer_.clear();
            return;
        }

        monitor::PrometheusMetrics::Instance().IncRecvPackets();
        RefreshActive();

        // Refresh heartbeat under the same per-UID lifecycle lock used by
        // SessionManager::Tick(). A direct Session::Refresh() here races with
        // timeout commit: Tick could snapshot an expired Session, then commit
        // EXPIRED to Redis after this IO thread refreshed it.
        if (header.cmd == CMD_HEARTBEAT_REQ &&
            GetState() == ConnState::AUTHED &&
            GetUid() != 0 && GetUid() == header.uid) {
            user::HeartbeatRequest heartbeat;
            if (heartbeat.ParseFromString(payload)) {
                SessionManager::Instance().RefreshHeartbeat(header.uid, conn_);
            }
        }

        if (!dispatcher_) {
            SPDLOG_WARN(
                "message dispatch rejected: dispatcher unavailable conn={} cmd={}",
                conn_->name(),
                header.cmd);

            recv_buffer_.clear();
            //state_.store(ConnState::CLOSED, std::memory_order_relaxed);
            conn_->shutdown();
            return;
        }

        const Dispatcher::DispatchResult result =
            dispatcher_->DispatchDetailed(
                header.cmd, conn_, header, payload);

        if (result == Dispatcher::DispatchResult::Accepted) {
            continue;
        }

        // 记录具体拒绝原因，避免将队列满、服务停止等情况混为一谈
        switch (result) {
        case Dispatcher::DispatchResult::QueueFull:
            SPDLOG_WARN(
                "message dispatch rejected: queue full conn={} cmd={} "
                "pending={} rejected={}",
                conn_->name(),
                header.cmd,
                dispatcher_->PendingTasks(),
                dispatcher_->QueueRejectedCount());
            break;

        case Dispatcher::DispatchResult::Stopping:
            SPDLOG_INFO(
                "message dispatch rejected: dispatcher stopping "
                "conn={} cmd={}",
                conn_->name(),
                header.cmd);
            break;

        case Dispatcher::DispatchResult::InvalidCommand:
            SPDLOG_WARN(
                "message dispatch rejected: invalid or unregistered command "
                "conn={} cmd={}",
                conn_->name(),
                header.cmd);
            break;

        case Dispatcher::DispatchResult::InvalidConnection:
            SPDLOG_WARN(
                "message dispatch rejected: invalid connection "
                "conn={} cmd={}",
                conn_->name(),
                header.cmd);
            break;

        case Dispatcher::DispatchResult::InternalError:
            SPDLOG_ERROR(
                "message dispatch rejected: internal error "
                "conn={} cmd={}",
                conn_->name(),
                header.cmd);
            break;

        case Dispatcher::DispatchResult::Accepted:
            break;
        }

        // 当前策略：分发失败后清理缓冲区并关闭连接，
        // 防止客户端持续发送请求导致队列过载或协议状态不一致
        recv_buffer_.clear();
        //state_.store(ConnState::CLOSED, std::memory_order_relaxed);
        conn_->shutdown();
        return;
    }
}

bool Connection::SendPacket(std::string&& packet) {
    if (!send_queue_) {
        return false;
    }

    const size_t packet_size = packet.size();

    if (!send_queue_->Push(std::move(packet))) {
        return false;
    }

    auto& metrics = monitor::PrometheusMetrics::Instance();
    metrics.IncSendPackets();
    metrics.IncSendBytes(packet_size);

    return true;
}

bool Connection::IsHeartbeatTimeout() const {
    return NowMs() -
               last_active_ms_.load(std::memory_order_relaxed) >
           30000;
}

const muduo::net::TcpConnectionPtr&
Connection::GetTcpConnection() const {
    return conn_;
}

bool Connection::Connected() const {
    return conn_ && conn_->connected();
}

void Connection::BindUid(uint64_t uid) {
    uid_.store(uid, std::memory_order_relaxed);
}

uint64_t Connection::GetUid() const {
    return uid_.load(std::memory_order_relaxed);
}

void Connection::AttachSession(const std::shared_ptr<Session>& session) {
    std::unique_lock<std::shared_mutex> lock(session_mutex_);
    session_ = session;
}

std::shared_ptr<Session> Connection::GetSession() const {
    std::shared_lock<std::shared_mutex> lock(session_mutex_);
    return session_;
}

void Connection::SetState(ConnState state) {
    state_.store(state, std::memory_order_release);
}

bool Connection::TrySetState(ConnState expected, ConnState desired) {
    return state_.compare_exchange_strong(
        expected, desired, std::memory_order_acq_rel, std::memory_order_acquire);
}

ConnState Connection::GetState() const {
    return state_.load(std::memory_order_acquire);
}

void Connection::RefreshActive() {
    last_active_ms_.store(NowMs(), std::memory_order_relaxed);
}

void Connection::Shutdown() {
    if (conn_) {
        conn_->shutdown();
    }
}

const std::string& Connection::Name() const {
    static const std::string null_name = "null";
    return conn_ ? conn_->name() : null_name;
}

std::string Connection::PeerAddress() const {
    return conn_ ? conn_->peerAddress().toIpPort() : std::string{};
}

void Connection::Close() {
    //SetState(ConnState::CLOSED);
    Shutdown();
}

bool Connection::IsAuthed() const {
    return GetState() == ConnState::AUTHED;
}

void Connection::ForceClose(const std::string& reason) {
    if (conn_) {
        SPDLOG_WARN("force close uid={} reason={}", GetUid(), reason);
        conn_->shutdown();
    }

    //SetState(ConnState::CLOSED);
}

}  // namespace network
