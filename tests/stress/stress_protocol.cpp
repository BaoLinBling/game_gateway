#include "stress_protocol.h"
#include "network/codec.h"
#include "network/cmd.h"
#include "user_service.pb.h"
#include "game_server.pb.h"
#include "game_server/game_commands.h"
#include <errno.h>
#include <cstring>
#include <sys/socket.h>
#include <unistd.h>
#include <iostream>
#include <mutex>
#include <deque>
#include <iomanip>
#include <sstream>
#include <string>
#include <unordered_map>
#include <algorithm>
#include <chrono>
#include <cstdint>


extern std::atomic<uint64_t> connect_fail;
extern std::atomic<uint64_t> active_conn;
extern std::atomic<uint64_t> connect_success;
extern std::atomic<uint64_t> send_count;
extern std::atomic<uint64_t> fail_count;
extern std::atomic<uint64_t> recv_count;
extern std::atomic<uint64_t> total_rtt_us;
extern std::atomic<uint64_t> rtt_count;
extern std::atomic<uint64_t> max_rtt_us;
extern std::atomic<uint64_t> kick_count;
extern std::atomic<uint64_t> duplicate_login_count;
extern std::unordered_map<std::string, uint64_t> kick_reason_counts;
extern std::atomic<uint64_t> login_response_count;
extern std::atomic<uint64_t> login_success_count;
extern std::atomic<uint64_t> login_fail_count;
extern std::atomic<uint64_t> reconnect_response_count;
extern std::atomic<uint64_t> reconnect_business_success_count;
extern std::atomic<uint64_t> reconnect_business_fail_count;
extern std::deque<uint64_t> rtt_samples;
extern std::mutex rtt_mutex;
extern std::atomic<uint64_t> game_rpc_sent;
extern std::atomic<uint64_t> game_rpc_responses;
extern std::atomic<uint64_t> game_rpc_failed;
extern std::atomic<uint64_t> game_rpc_timeouts;
extern std::atomic<uint64_t> game_rpc_total_rtt_us;
extern std::atomic<uint64_t> game_rpc_rtt_count;
extern std::deque<uint64_t> game_rpc_rtt_samples;
extern std::mutex game_rpc_rtt_mutex;

bool HandleConnect(ClientConn& c, int epfd)
{
    if (c.State() != ConnState::CONNECTING)
        return true;

    int err = 0;
    socklen_t len = sizeof(err);

    if (getsockopt(
            c.Fd(),
            SOL_SOCKET,
            SO_ERROR,
            &err,
            &len) < 0)
    {
        c.SetState(ConnState::CLOSED);
        return false;
    }

    if (err != 0)
    {
        connect_fail++;
        return false;
    }

    // 必须在清零 ReconnectTimes() 之前判断
    const bool is_reconnect =
        c.ReconnectTimes() > 0;

    c.SetState(ConnState::ACTIVE);

    c.LastReconnect() =
        std::chrono::steady_clock::now();

    active_conn++;
    c.SetCountedActive(true);

    connect_success++;

    if (is_reconnect)
    {
        reconnect_count++;
    }

    // 本次连接已经成功建立，重连计数清零
    c.SetReconnectTimes(0);

    const bool send_ok =
        is_reconnect && !c.Jwt().empty()
            ? SendReconnect(c)
            : SendLogin(c);
    if (!send_ok)
    {
        return false;
    }

    return true;
}

namespace
{

constexpr std::size_t kMaxPendingSendBytes = 256 * 1024;
constexpr std::size_t kMaxPendingRpcPerConnection = 64;

enum class PacketQueueResult
{
    Sent,
    Queued,
    Deferred,
    ConnectionError
};

struct PendingGameRpc
{
    bool sent = false;

    std::chrono::steady_clock::time_point sent_at{};

    uint64_t uid = 0;
};

std::unordered_map<
    int,
    std::unordered_map<uint32_t, PendingGameRpc>
> g_pending_game_rpc;

std::unordered_map<
    int,
    std::chrono::steady_clock::time_point
> g_last_game_rpc_send;


std::size_t PendingSendBytes(ClientConn& c)
{
    std::size_t total = 0;

    for (const auto& item : c.SendQueue())
    {
        total += item.data.size();
    }

    return total;
}


// 只有 RPC 数据包完整写入 socket 后，才启动超时计时
void MarkGameRpcPacketSent(int fd, uint32_t seq)
{
    auto fd_it = g_pending_game_rpc.find(fd);

    if (fd_it == g_pending_game_rpc.end())
    {
        return;
    }

    auto request_it = fd_it->second.find(seq);

    if (request_it == fd_it->second.end())
    {
        return;
    }

    auto& request = request_it->second;

    if (request.sent)
    {
        return;
    }

    request.sent = true;
    request.sent_at = std::chrono::steady_clock::now();

    ++game_rpc_sent;
}


// 详细发送队列刷新结果
PacketQueueResult FlushSendQueueDetailed(ClientConn& c)
{
    while (!c.SendQueue().empty())
    {
        auto& item = c.SendQueue().front();

        const ssize_t n = send(
            c.Fd(),
            item.data.data(),
            item.data.size(),
            MSG_NOSIGNAL);

        if (n > 0)
        {
            const auto sent = static_cast<std::size_t>(n);

            if (sent < item.data.size())
            {
                item.data.erase(0, sent);
                continue;
            }

            const bool tracks_rpc = item.tracks_game_rpc;
            const uint32_t rpc_seq = item.rpc_seq;

            c.SendQueue().pop_front();

            if (tracks_rpc)
            {
                MarkGameRpcPacketSent(c.Fd(), rpc_seq);
            }

            continue;
        }

        if (n < 0 && errno == EINTR)
        {
            continue;
        }

        if (n < 0 &&
            (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            return PacketQueueResult::Deferred;
        }

        return PacketQueueResult::ConnectionError;
    }

    return PacketQueueResult::Sent;
}


// 兼容原有登录、心跳和收包处理接口
bool FlushSendQueue(ClientConn& c)
{
    return FlushSendQueueDetailed(c) !=
           PacketQueueResult::ConnectionError;
}


// 发送或排队一个完整数据包
PacketQueueResult QueueOrSendPacket(
    ClientConn& c,
    std::string packet,
    bool tracks_game_rpc = false,
    uint32_t rpc_seq = 0)
{
    if (c.Fd() < 0)
    {
        return PacketQueueResult::ConnectionError;
    }

    // 必须先刷新旧数据，保证 TCP 字节顺序
    const auto flush_result = FlushSendQueueDetailed(c);

    if (flush_result == PacketQueueResult::ConnectionError)
    {
        return PacketQueueResult::ConnectionError;
    }

    // 旧数据仍然没有发完，新数据只能排队
    if (!c.SendQueue().empty())
    {
        const std::size_t pending_bytes = PendingSendBytes(c);

        if (packet.size() >
            kMaxPendingSendBytes -
                std::min(pending_bytes, kMaxPendingSendBytes))
        {
            return PacketQueueResult::Deferred;
        }

        PendingSendPacket item;

        item.data = std::move(packet);
        item.tracks_game_rpc = tracks_game_rpc;
        item.rpc_seq = rpc_seq;

        c.SendQueue().push_back(std::move(item));

        ++send_count;

        return PacketQueueResult::Queued;
    }

    std::size_t sent = 0;

    while (sent < packet.size())
    {
        const ssize_t n = send(
            c.Fd(),
            packet.data() + sent,
            packet.size() - sent,
            MSG_NOSIGNAL);

        if (n > 0)
        {
            sent += static_cast<std::size_t>(n);
            continue;
        }

        if (n < 0 && errno == EINTR)
        {
            continue;
        }

        if (n < 0 &&
            (errno == EAGAIN || errno == EWOULDBLOCK))
        {
            const std::size_t remaining = packet.size() - sent;

            if (remaining > kMaxPendingSendBytes)
            {
                // 已经发送了部分数据，不能丢弃剩余字节
                return PacketQueueResult::ConnectionError;
            }

            PendingSendPacket item;

            item.data = packet.substr(sent);
            item.tracks_game_rpc = tracks_game_rpc;
            item.rpc_seq = rpc_seq;

            c.SendQueue().push_back(std::move(item));

            ++send_count;

            return PacketQueueResult::Queued;
        }

        return PacketQueueResult::ConnectionError;
    }

    ++send_count;

    if (tracks_game_rpc)
    {
        MarkGameRpcPacketSent(c.Fd(), rpc_seq);
    }

    return PacketQueueResult::Sent;
}

} // namespace

bool SendLogin(ClientConn& c)
{
    user::LoginRequest req;
    req.set_user_id(c.Uid());

    // Keep the account phone stable even if the database's authenticated UID
    // differs from the synthetic UID supplied when this client was created.
    if (c.Phone().empty())
    {
        const std::string phone_number = std::to_string(100 + c.Uid());
        if (phone_number.size() > 8)
            return false;

        c.SetPhone("138" +
                   std::string(8 - phone_number.size(), '0') +
                   phone_number);
    }
    req.set_phone(c.Phone());
    req.set_pwd("123456");
    std::string body;
    if (!req.SerializeToString(&body))
        return false;

    const auto seq = c.NextSeq();
    auto packet = network::Codec::Encode(network::CMD_LOGIN_REQ, seq, c.Uid(), body);
    //return QueueOrSendPacket(c, std::move(packet));
    const auto result =
    QueueOrSendPacket(c, std::move(packet));

    return result == PacketQueueResult::Sent ||
        result == PacketQueueResult::Queued;
}

bool SendReconnect(ClientConn& c)
{
    if (c.Jwt().empty())
    {
        return SendLogin(c);
    }

    user::ReconnectRequest req;
    req.set_user_id(c.Uid());
    req.set_jwt(c.Jwt());
    std::string body;
    if (!req.SerializeToString(&body))
    {
        return false;
    }

    const auto seq = c.NextSeq();
    auto packet = network::Codec::Encode(network::CMD_RECONNECT_REQ, seq, c.Uid(), body);
    //return QueueOrSendPacket(c, std::move(packet));
    const auto result =
    QueueOrSendPacket(c, std::move(packet));

    return result == PacketQueueResult::Sent ||
        result == PacketQueueResult::Queued;
}

bool SendHeartbeat(ClientConn& c)
{
    if (c.State() != ConnState::ACTIVE || !c.Authenticated())
        return true;

    if (!FlushSendQueue(c))
    {
        fail_count++;
        return false;
    }
    // Do not enqueue heartbeats behind a blocked send queue: their RTT clock
    // must start when the heartbeat can actually enter the socket.
    if (!c.SendQueue().empty())
    {
        c.LastSend() = std::chrono::steady_clock::now();
        return true;
    }

    user::HeartbeatRequest req;
    req.set_ts(time(nullptr));
    std::string body;
    if (!req.SerializeToString(&body))
        return false;

    const auto seq = c.NextSeq();
    if (c.SendTimeMap().size() > 10000)
    {
        c.SendTimeMap().clear();
    }
    c.SendTimeMap()[seq] = std::chrono::steady_clock::now();
    auto packet = network::Codec::Encode(network::CMD_HEARTBEAT_REQ, seq, c.Uid(), body);
    const auto result =
        QueueOrSendPacket(c, std::move(packet));
    if (result != PacketQueueResult::Sent &&
        result != PacketQueueResult::Queued)
    {
        c.SendTimeMap().erase(seq);
        return false;
    }
    c.LastSend() = std::chrono::steady_clock::now();
    return true;
}

GameRpcSendResult SendGameRpc(
    ClientConn& c,
    int interval_ms)
{
    if (interval_ms <= 0 ||
        c.State() != ConnState::ACTIVE ||
        !c.Authenticated())
    {
        return GameRpcSendResult::NotDue;
    }

    const int fd = c.Fd();

    if (fd < 0)
    {
        return GameRpcSendResult::ConnectionError;
    }

    const auto now = std::chrono::steady_clock::now();

    auto last_it = g_last_game_rpc_send.find(fd);

    if (last_it != g_last_game_rpc_send.end() &&
        now - last_it->second <
            std::chrono::milliseconds(interval_ms))
    {
        return GameRpcSendResult::NotDue;
    }

    auto pending_it = g_pending_game_rpc.find(fd);

    // 单连接最多允许 64 个尚未完成的 RPC
    if (pending_it != g_pending_game_rpc.end() &&
        pending_it->second.size() >=
            kMaxPendingRpcPerConnection)
    {
        g_last_game_rpc_send[fd] = now;
        return GameRpcSendResult::Deferred;
    }

    gameserver::PlayerInfoRequest player_request;
    player_request.set_uid(c.Uid());

    std::string player_payload;

    if (!player_request.SerializeToString(&player_payload))
    {
        ++game_rpc_failed;
        return GameRpcSendResult::Invalid;
    }

    gameserver::ForwardRequest envelope;

    envelope.set_cmd(gameserver::CMD_GET_PLAYER_INFO);
    envelope.set_payload(player_payload);

    std::string envelope_payload;

    if (!envelope.SerializeToString(&envelope_payload))
    {
        ++game_rpc_failed;
        return GameRpcSendResult::Invalid;
    }

    // 生成当前连接唯一的 RPC seq
    uint32_t seq = 0;
    bool unique_seq = false;

    for (int i = 0; i < 16; ++i)
    {
        seq = static_cast<uint32_t>(c.NextSeq());

        pending_it = g_pending_game_rpc.find(fd);

        if (pending_it == g_pending_game_rpc.end() ||
            pending_it->second.find(seq) ==
                pending_it->second.end())
        {
            unique_seq = true;
            break;
        }
    }

    if (!unique_seq)
    {
        ++game_rpc_failed;
        return GameRpcSendResult::Invalid;
    }

    auto packet = network::Codec::Encode(
        network::CMD_GAME_FORWARD_REQ,
        seq,
        static_cast<uint32_t>(c.Uid()),
        envelope_payload);

    // 必须先注册 pending
    // 因为 QueueOrSendPacket 可能立即发送完成，MarkGameRpcPacketSent 会在发送完成时查找该记录
    g_pending_game_rpc[fd].emplace(
        seq,
        PendingGameRpc{
            false,
            {},
            c.Uid()
        });

    const auto result = QueueOrSendPacket(
        c,
        std::move(packet),
        true,
        seq);

    if (result == PacketQueueResult::Sent)
    {
        // MarkGameRpcPacketSent 已记录真实发送完成时间
        g_last_game_rpc_send[fd] =
            std::chrono::steady_clock::now();

        return GameRpcSendResult::Sent;
    }

    if (result == PacketQueueResult::Queued)
    {
        // 已经进入发送队列，但还没有真正发送完成
        // 暂不计入 game_rpc_sent，也不启动超时
        g_last_game_rpc_send[fd] =
            std::chrono::steady_clock::now();

        return GameRpcSendResult::Queued;
    }

    // 没有成功接收该 RPC 请求，删除刚刚创建的 pending
    auto fd_it = g_pending_game_rpc.find(fd);

    if (fd_it != g_pending_game_rpc.end())
    {
        fd_it->second.erase(seq);

        if (fd_it->second.empty())
        {
            g_pending_game_rpc.erase(fd_it);
        }
    }

    if (result == PacketQueueResult::Deferred)
    {
        // 队列暂时无法接收新请求
        // 不重连、不计失败，稍后重新尝试
        g_last_game_rpc_send[fd] =
            std::chrono::steady_clock::now();

        return GameRpcSendResult::Deferred;
    }

    // 只有连接级发送错误才交给主循环重连
    ++game_rpc_failed;

    return GameRpcSendResult::ConnectionError;
}

void CheckGameRpcTimeouts(ClientConn& c, int timeout_ms)
{
    if (timeout_ms <= 0 || c.Fd() < 0)
    {
        return;
    }

    const int fd = c.Fd();

    auto fd_it = g_pending_game_rpc.find(fd);

    if (fd_it == g_pending_game_rpc.end())
    {
        return;
    }

    const auto now =
        std::chrono::steady_clock::now();

    auto& pending = fd_it->second;

    for (auto it = pending.begin(); it != pending.end();)
    {
        // 尚未完整写入 socket 的 RPC 不参与超时计算
        if (!it->second.sent)
        {
            ++it;
            continue;
        }
        const auto elapsed =
            std::chrono::duration_cast<
                std::chrono::milliseconds>(
                now - it->second.sent_at);

        if (elapsed.count() >= timeout_ms)
        {
            ++game_rpc_timeouts;
            ++game_rpc_failed;

            it = pending.erase(it);
        }
        else
        {
            ++it;
        }
    }

    if (pending.empty())
    {
        g_pending_game_rpc.erase(fd_it);
    }
}

void ClearGameRpcState(int fd)
{
    if (fd < 0)
    {
        return;
    }

    auto it = g_pending_game_rpc.find(fd);

    if (it != g_pending_game_rpc.end())
    {
        // 连接断开时，尚未收到响应的请求算失败，但不算超时
        //game_rpc_failed.fetch_add(it->second.size());

        // 只统计已经完整发送、但连接断开前没有收到响应的 RPC
        // 尚未发送完成的排队请求不计入 RPC 失败
        for (const auto& [seq, request] : it->second)
        {
            if (request.sent)
            {
                ++game_rpc_failed;
            }
        }

        g_pending_game_rpc.erase(it);
    }

    g_last_game_rpc_send.erase(fd);
}

void HandleGameRpcResponse(
    ClientConn& c,
    const network::PacketHeader& header,
    const std::string& payload)
{
    const int fd = c.Fd();

    auto fd_it = g_pending_game_rpc.find(fd);

    if (fd_it == g_pending_game_rpc.end())
    {
        return;
    }

    auto& pending = fd_it->second;

    auto request_it = pending.find(header.seq);

    // 已经超时的请求可能迟到返回，不能重复结算
    if (request_it == pending.end())
    {
        return;
    }

    // const auto request = request_it->second;
    // pending.erase(request_it);
    const auto request = request_it->second;

    // 尚未完整发送的 RPC 不应该收到合法响应
    if (!request.sent)
    {
        return;
    }

        pending.erase(request_it);

    if (pending.empty())
    {
        g_pending_game_rpc.erase(fd_it);
    }

    const auto now =
        std::chrono::steady_clock::now();

    const uint64_t rtt_us =
        std::chrono::duration_cast<
            std::chrono::microseconds>(
            now - request.sent_at).count();

    ++game_rpc_responses;

    game_rpc_total_rtt_us.fetch_add(rtt_us);
    ++game_rpc_rtt_count;

    {
        std::lock_guard<std::mutex> lock(game_rpc_rtt_mutex);

        game_rpc_rtt_samples.push_back(rtt_us);

        if (game_rpc_rtt_samples.size() > 10000)
        {
            game_rpc_rtt_samples.pop_front();
        }
    }

    bool success =
        header.uid == request.uid &&
        request.uid == c.Uid();

    gameserver::ForwardResponse forward_response;

    if (!forward_response.ParseFromString(payload))
    {
        success = false;
    }
    else if (forward_response.code() != 0 ||
             forward_response.game_server_id().empty())
    {
        success = false;
    }
    else
    {
        gameserver::PlayerInfoResponse player_response;

        if (!player_response.ParseFromString(
                forward_response.payload()) ||
            player_response.uid() != request.uid)
        {
            success = false;
        }
    }

    if (!success)
    {
        ++game_rpc_failed;
    }
}

bool HandleRead(ClientConn& c)
{
    char buf[8192];
    bool peer_closed = false;

    // Drain the socket first, but do not return on EOF before decoding bytes
    // already received. A server may send CMD_KICK and close immediately.
    while (true)
    {
        const ssize_t n = recv(c.Fd(), buf, sizeof(buf), 0);
        if (n > 0)
        {
            c.RecvBuffer().insert(c.RecvBuffer().end(), buf, buf + n);
            continue;
        }
        if (n == 0)
        {
            peer_closed = true;
            break;
        }
        if (errno == EINTR)
        {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK)
        {
            break;
        }

        std::cout << "[RECV ERROR] uid=" << c.Uid()
                  << " fd=" << c.Fd()
                  << " errno=" << errno
                  << " msg=" << strerror(errno) << std::endl;
        peer_closed = true;
        break;
    }

    network::PacketHeader header;
    std::string payload;
    while (network::Codec::Decode(c.RecvBuffer(), header, payload))
    {
        recv_count++;
        if (header.cmd == network::CMD_LOGIN_RESP)
        {
            user::LoginResponse login_resp;
            login_response_count++;
            if (!login_resp.ParseFromString(payload))
            {
                c.SetAuthenticated(false);
                login_fail_count++;
                std::cout << "[LOGIN RESP INVALID] uid=" << c.Uid() << std::endl;
                continue;
            }

            if (login_resp.ok() &&
                login_resp.user_id() != 0 &&
                login_resp.user_id() == header.uid &&
                !login_resp.jwt().empty())
            {
                c.SetUid(login_resp.user_id());
                c.SetJwt(login_resp.jwt());
                c.SetAuthenticated(true);
                login_success_count++;
            }
            else
            {
                c.SetAuthenticated(false);
                login_fail_count++;
            }
        }
        else if (header.cmd == network::CMD_RECONNECT_RESP)
        {
            user::ReconnectResponse reconnect_resp;
            reconnect_response_count++;
            if (reconnect_resp.ParseFromString(payload) &&
                reconnect_resp.ok() &&
                reconnect_resp.user_id() == c.Uid() &&
                reconnect_resp.user_id() == header.uid &&
                !reconnect_resp.jwt().empty())
            {
                c.SetJwt(reconnect_resp.jwt());
                c.SetAuthenticated(true);
                reconnect_business_success_count++;
            }
            else
            {
                c.SetAuthenticated(false);
                reconnect_business_fail_count++;
                std::cout << "[RECONNECT RESP FAIL] uid=" << c.Uid() << std::endl;
                // Count the reconnect failure, then re-authenticate so the
                // simulated client can continue the stability run.
                if (!SendLogin(c))
                {
                    return false;
                }
            }
        }
        else if (header.cmd == network::CMD_HEARTBEAT_RESP)
        {
            auto it = c.SendTimeMap().find(header.seq);
            if (it == c.SendTimeMap().end())
                continue;
            auto now = std::chrono::steady_clock::now();
            uint64_t rtt_us = std::chrono::duration_cast<std::chrono::microseconds>(now - it->second).count();
            total_rtt_us += rtt_us;
            rtt_count++;
            {
                std::lock_guard<std::mutex> lock(rtt_mutex);
                rtt_samples.push_back(rtt_us);
                if (rtt_samples.size() > 10000)
                {
                    rtt_samples.pop_front();
                }
            }
            uint64_t old = max_rtt_us.load();
            while (rtt_us > old && !max_rtt_us.compare_exchange_weak(old, rtt_us)) {}
            c.SendTimeMap().erase(it);
        }
        else if (header.cmd == network::CMD_GAME_FORWARD_RESP)
        {
            HandleGameRpcResponse(c, header, payload);
        }
        else if (header.cmd == network::CMD_KICK)
        {
            kick_count++;

            user::KickResponse kick_resp;

            if (!kick_resp.ParseFromString(payload))
            {
                ++kick_reason_counts["<invalid-kick-payload>"];
                std::cout
                    << "[KICK] uid="
                    << c.Uid()
                    << " invalid response"
                    << std::endl;

                /*
                * 即使 KickResponse 解析失败，CMD_KICK 本身仍然代表服务器主动踢下线
                */
                c.SetAuthenticated(false);
                c.SetState(ConnState::KICK);

                return true;
            }
            const std::string reason = kick_resp.reason();
            ++kick_reason_counts[reason];
            std::cout
                << "[KICK] uid="
                << c.Uid()
                << " reason="
                << reason
                << std::endl;

            if (reason == "duplicate login")
            {
                duplicate_login_count++;

                std::cout
                    << "[DUPLICATE_LOGIN] uid="
                    << c.Uid()
                    << std::endl;
            }
            /*
            * KICK 是终态，不能继续保持 ACTIVE
            * main loop 看到 KICK 后会：CloseConn()，而不是：Reconnect()
            */
            c.SetAuthenticated(false);
            c.SetState(ConnState::KICK);
            return true;
        }

    }
    if (peer_closed)
    {
        return false;
    }

    if (!FlushSendQueue(c))
    {
        fail_count++;
        return false;
    }

    return true;
}