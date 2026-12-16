#ifndef TESTS_STRESS_STRESS_PROTOCOL_H
#define TESTS_STRESS_STRESS_PROTOCOL_H

#include <atomic>
#include <deque>
#include <mutex>
#include "client_conn.h"
enum class GameRpcSendResult
{
    NotDue,             // 尚未到下一次发送时间
    Sent,               // 已经完整写入 socket
    Queued,             // 已进入发送队列，尚未完整写入 socket
    Deferred,           // 暂时无法接收新请求，下次再尝试
    ConnectionError,    // socket 发生连接级错误
    Invalid             // protobuf 序列化或请求构造失败
};
GameRpcSendResult SendGameRpc(
    ClientConn& c,
    int interval_ms);

void CheckGameRpcTimeouts(
    ClientConn& c,
    int timeout_ms);

void ClearGameRpcState(int fd);

extern std::atomic<uint64_t> send_count;
extern std::atomic<uint64_t> recv_count;
extern std::atomic<uint64_t> fail_count;

extern std::atomic<uint64_t> active_conn;

extern std::atomic<uint64_t> connect_success;
extern std::atomic<uint64_t> connect_fail;
extern std::atomic<uint64_t> reconnect_count;

extern std::atomic<uint64_t> total_rtt_us;
extern std::atomic<uint64_t> max_rtt_us;
extern std::atomic<uint64_t> rtt_count;

extern std::deque<uint64_t> rtt_samples;
extern std::mutex rtt_mutex;

extern std::atomic<uint64_t> kick_count;
extern std::atomic<uint64_t> duplicate_login_count;
extern std::atomic<uint64_t> login_response_count;
extern std::atomic<uint64_t> login_success_count;
extern std::atomic<uint64_t> login_fail_count;
extern std::atomic<uint64_t> reconnect_response_count;
extern std::atomic<uint64_t> reconnect_business_success_count;
extern std::atomic<uint64_t> reconnect_business_fail_count;

bool HandleConnect(ClientConn& c,int epfd);
bool SendLogin(ClientConn& c);
bool SendReconnect(ClientConn& c);
bool SendHeartbeat(ClientConn& c);
bool HandleRead(ClientConn& c);
//bool FlushSendQueue(ClientConn& c);

#endif
