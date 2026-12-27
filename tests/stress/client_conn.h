#ifndef TESTS_STRESS_CLIENT_CONN_H
#define TESTS_STRESS_CLIENT_CONN_H
#include <atomic>
#include <chrono>
#include <deque>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <cstdint>


enum class ConnState {
    CONNECTING,
    ACTIVE,
    CLOSED,
    NONE,
    PEER_CLOSE,
    KICK,
    DUP_LOGIN,
    NETWORK_ERROR,
    HEARTBEAT_TIMEOUT
};

struct PendingSendPacket
{
    std::string data;

    // 只有 GameServer RPC 请求需要追踪发送完成时间
    bool tracks_game_rpc = false;
    uint32_t rpc_seq = 0;
};
class ClientConn
{
public:
    int Fd() const
    {
        return fd_;
    }

    uint64_t Uid() const
    {
        return uid_;
    }

    const std::string& Jwt() const
    {
        return jwt_;
    }

    void SetJwt(std::string jwt)
    {
        jwt_ = std::move(jwt);
    }

    const std::string& Phone() const
    {
        return phone_;
    }

    void SetPhone(std::string phone)
    {
        phone_ = std::move(phone);
    }

    bool Authenticated() const
    {
        return authenticated_;
    }

    void SetAuthenticated(bool value)
    {
        authenticated_ = value;
    }

    uint64_t Seq() const
    {
        return seq_;
    }
     void SetSeq(uint64_t seq)
    {
        seq_ = seq;
    }

    ConnState State() const
    {
        return state_;
    }
    void SetFd(int fd)
    {
        fd_ = fd;
    }

    void SetUid(uint64_t uid)
    {
        uid_ = uid;
    }

    void SetState(
        ConnState state)
    {
        state_ = state;
    }
    std::vector<char>&
    RecvBuffer()
    {
        return recv_buffer_;
    }

    std::unordered_map<
        uint64_t,
        std::chrono::steady_clock::time_point>&
    SendTimeMap()
    {
        return send_time_map_;
    }

    std::deque<PendingSendPacket>&
    SendQueue()
    {
        return send_queue_;
    }
    std::chrono::steady_clock::time_point&
    LastSend()
    {
        return last_send_;
    }

    std::chrono::steady_clock::time_point&
    LastReconnect()
    {
        return last_reconnect_;
    }

    bool HeartbeatDelayScheduled() const
    {
        return heartbeat_delay_scheduled_;
    }

    std::chrono::steady_clock::time_point& HeartbeatDelayUntil()
    {
        return heartbeat_delay_until_;
    }

    void SetHeartbeatDelayScheduled(bool value)
    {
        heartbeat_delay_scheduled_ = value;
    }
    std::atomic<bool>&
    Reconnecting()
    {
        return reconnecting_;
    }

    int&
    ReconnectTimes()
    {
        return reconnect_times_;
    }
    void SetReconnectTimes(int value)
    {
        reconnect_times_ = value;
    }
    uint64_t NextSeq()
    {
        return seq_++;
    }

    void ResetSeq()
    {
        seq_ = 0;
    }

    bool CountedActive() const
    {
        return counted_active;
    }

    void SetCountedActive(bool v)
    {
        counted_active=v;
    }
public:

    bool counted_active=false;

private:
    int fd_ = -1;
    uint64_t uid_ = 0;
    uint64_t seq_ = 0;
    std::string jwt_;
    std::string phone_;
    bool authenticated_ = false;
    ConnState state_ =
        ConnState::CONNECTING;

    int reconnect_times_ = 0;

    std::chrono::steady_clock::time_point
        last_send_;

    std::chrono::steady_clock::time_point
        last_reconnect_ =
            std::chrono::steady_clock::now();

    // Per-connection scheduled delay; never sleep the single global IO loop.
    std::chrono::steady_clock::time_point heartbeat_delay_until_{};
    bool heartbeat_delay_scheduled_ = false;

    std::atomic<bool>
        reconnecting_{false};

    std::vector<char>
        recv_buffer_;

    std::unordered_map<
        uint64_t,
        std::chrono::steady_clock::time_point>
            send_time_map_;

    std::deque<PendingSendPacket>
    send_queue_;
};

#endif
