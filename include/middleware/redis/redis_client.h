#pragma once
#include <hiredis/hiredis.h>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <queue>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include<poll.h>
//
//中间件
//
class RedisClient
{
public:

    using SubscribeCallback=
        std::function<void(
            const std::string&,
            const std::string&)>;

    using ReplyPtr=
        std::shared_ptr<redisReply>;

public:

    enum class Result
    {
        OK,
        TIMEOUT,
        NETWORK_ERROR,
        REDIS_ERROR,
        CIRCUIT_OPEN,
        INVALID_REPLY
    };

public:

    struct RedisReplyDeleter
    {
        void operator()(redisReply* r) const
        {
            if(r)
            {
                freeReplyObject(r);
            }
        }
    };

public:

    struct PipelineCommand
    {
        std::string cmd;
        std::vector<std::string> argv;
    };

public:

    struct Connection
    {
        redisContext* ctx=nullptr;
        bool busy=false;
        uint64_t id=0;
        int64_t last_active_ms=0;
        int64_t last_ping_ms=0;
        //std::atomic<bool> healthy{true};
        bool healthy = true;
    };

public:

    struct PipelineResult
    {
        bool ok=false;
        std::vector<ReplyPtr> replies;
    };

public:

    struct SessionData
    {
        uint64_t uid=0;
        uint64_t version=0;
        bool online=false;
        // ONLINE/OFFLINE sessions may be resumed; KICKING/EXPIRED records are tombstones.
        bool reconnectable=true;
        std::string gateway;
        std::string game_server_id;
        std::string session_id;
        std::string jwt;
        std::string client_ip;
        int64_t login_time=0;
        int64_t update_time=0;
    };

public:

    RedisClient();

    ~RedisClient();

public:

    bool Start();

    void Stop();

public:

    bool Set(
        const std::string& key,
        const std::string& value,
        int ttl_sec=0);

    std::string Get(
        const std::string& key);

    bool Del(
        const std::string& key);

    bool Exists(
        const std::string& key);

    bool Expire(
        const std::string& key,
        int ttl_sec);

    long long TTL(
        const std::string& key);

    bool Incr(
        const std::string& key);

    bool Decr(
        const std::string& key);

public:

    bool HSet(
        const std::string& key,
        const std::string& field,
        const std::string& value);

    bool HMSet(
        const std::string& key,
        const std::unordered_map<
            std::string,
            std::string>& kvs);

    std::string HGet(
        const std::string& key,
        const std::string& field);

    std::unordered_map<
        std::string,
        std::string>
    HGetAll(
        const std::string& key);

    bool HDel(
        const std::string& key,
        const std::string& field);

    bool HExists(
        const std::string& key,
        const std::string& field);

public:

    enum class SessionLoadStatus
    {
        OK,
        NOT_FOUND,
        REDIS_ERROR,
        INVALID_DATA
    };

    bool SaveSession(
        const SessionData& session);

    SessionLoadStatus LoadSessionDetailed(
        uint64_t uid,
        SessionData& session);

    bool LoadSession(
        uint64_t uid,
        SessionData& session);

    bool DeleteSession(
        uint64_t uid);

    bool CASSession(
        uint64_t uid,
        uint64_t old_version,
        const SessionData& session);

public:

    bool Eval(
        const std::string& script,
        const std::vector<std::string>& keys,
        const std::vector<std::string>& args);

    bool EvalSha(
        const std::string& sha,
        const std::vector<std::string>& keys,
        const std::vector<std::string>& args);

    std::string LoadScript(
        const std::string& script);

public:

    bool AcquireLock(
        const std::string& key,
        int ttl_ms=3000);

    bool RenewLock(
        const std::string& key,
        int ttl_ms=3000);

    bool ReleaseLock(
        const std::string& key);

public:

    bool Publish(
        const std::string& channel,
        const std::string& msg);

    void Subscribe(
        const std::string& channel,
        SubscribeCallback cb);

    void Unsubscribe(
        const std::string& channel);

public:

    void BeginPipeline();

    bool AppendPipeline(
        const std::string& command);

    PipelineResult CommitPipeline();

    void ClearPipeline();

    bool AppendPipelineArgv(
    const std::vector<std::string>& argv);

public:

    // 原始命令接口，仅允许传入可信的完整 Redis 命令
    ReplyPtr Command(const std::string& cmd);

    // 参数化命令接口，参数中可包含空格、换行和二进制数据
    ReplyPtr CommandArgv(const std::vector<std::string>& argv);

public:

    bool Reconnect();

    bool HealthCheck();

    void StartHeartbeat(
        int interval_ms=3000);

    void StopHeartbeat();

public:

    bool CircuitOpen() const;

    void ResetCircuit();

public:

    size_t ConnectionCount() const;

    size_t FailCount() const;

    size_t ReconnectCount() const;

    size_t CommandCount() const;

    size_t PipelineQueueSize() const;

    size_t LuaCacheSize() const;
private:
    bool LoadConfig();

    Connection* GetConnection();

    void ReleaseConnection(Connection* conn);

    bool Connect(Connection* conn);

    bool CreateConnectionPool();

    void DestroyConnectionPool();

private:

    ReplyPtr Execute(const std::string& cmd);

    ReplyPtr ExecuteArgv(const std::vector<std::string>& argv);

    bool ExecuteInternal(redisContext* ctx,const std::string& cmd,redisReply** reply);

    bool WaitReply(redisContext* ctx,redisReply** reply);

private:
    /*
        Redis Pub/Sub connection
        sub_ctx_ 只能由 subscribe_thread_
        一个线程访问
        其它线程禁止直接操作 redisContext
    */

    bool ConnectSubscriber();

    void DisconnectSubscriber();

    bool ReconnectSubscriber();

    /*
        Redis 重连成功以后，
        自动恢复之前所有 SUBSCRIBE
    */
    bool RestoreSubscriptions();


    /*
        Redis IO线程
        负责：
        1. redisGetReply()
        2. subscribe/unsubscribe命令处理
        3. reconnect
        4. message入队
    */
    void SubscribeLoop();


    /*
        业务分发线程
        负责：
        message_queue_->callback
        防止业务阻塞Redis线程
    */
    void DispatchLoop();

private:

    void HeartbeatLoop(int interval_ms);

    int64_t NowMs() const;

private:

    bool AllowRequest();

    void RecordSuccess();

    void RecordFailure();

private:

    bool LoadScriptCache(const std::string& script,std::string& sha);

    void SaveScriptCache(const std::string& script,const std::string& sha);

private:

    std::string BuildSessionKey(uint64_t uid) const;

private:

    std::vector<Connection> pool_;

    //size_t pool_size_=8;

    std::mutex pool_mutex_;

    std::condition_variable pool_cv_;

private:
/*
        Redis Pub/Sub context
        只允许 subscribe_thread_使用
        不允许 Subscribe()直接访问
    */
    redisContext* sub_ctx_=nullptr;

    int sub_fd_=-1;

     /*
        订阅连接保护，用于：
        ConnectSubscriber()
        DisconnectSubscriber()
        生命周期保护
    */
    std::mutex sub_conn_mutex_;

private:

/*
        channel -> callback
        DispatchThread读取
    */
    std::unordered_map<
        std::string,
        SubscribeCallback>
            sub_callbacks_;

    std::shared_mutex sub_mutex_;
     /*
        当前已经订阅的频道
        Redis断线以后：依靠这个集合恢复订阅
    */
    std::unordered_set<std::string>
        subscribed_channels_;


    /*
        订阅频道锁
    */
    std::mutex subscribed_mutex_;
private:


    /*
        Subscribe / Unsubscribe 请求队列
        pair:
        first:
            true  = SUBSCRIBE
            false = UNSUBSCRIBE
        second:
            channel
    */

    std::queue<
        std::pair<bool,std::string>>
            sub_cmd_queue_;


    std::mutex sub_cmd_mutex_;


    std::condition_variable sub_cmd_cv_;

private:


    struct SubscribeMessage
    {
        std::string channel;

        std::string payload;
    };

    /*
        Redis线程产生消息
        Dispatch线程消费
    */

    std::queue<SubscribeMessage>
        message_queue_;


    std::mutex message_mutex_;


    std::condition_variable message_cv_;
private:

    std::unordered_map<
        std::string,
        std::string>
            lua_cache_;

    mutable std::mutex lua_mutex_;

private:

    std::vector<
        PipelineCommand>
            pipeline_cmds_;

    mutable std::mutex pipeline_mutex_;
    /*
    为什么必须 mutable，因为这些 mutex 不是业务状态，它们是“线程同步工具”，const 函数只是“逻辑只读”，但允许锁，所以 industry rule：mutex / atomic / cache lock → 必须 mutable
    */

    bool pipeline_mode_=false;

private:
/*
        Redis Pub/Sub IO线程
        唯一拥有sub_ctx_
    */
    std::thread subscribe_thread_;
/*callback执行线程，不阻塞Redis*/

    std::thread dispatch_thread_;
    //redis健康检查线程
    std::thread heartbeat_thread_;

private:

    std::atomic<bool> running_{false};
private:


    /*
        控制Pub/Sub退出
        避免Stop时 redisGetReply阻塞
    */

    std::atomic<bool>
        subscriber_running_{false};
private:

    std::atomic<size_t> conn_count_{0};

    std::atomic<size_t> fail_count_{0};

    std::atomic<size_t> reconnect_count_{0};

    std::atomic<size_t> command_count_{0};

private:

    std::atomic<int> fail_window_{0};

    std::atomic<int64_t> last_fail_ts_{0};

    std::atomic<bool> circuit_open_{false};

private:

    std::string redis_host_ = "127.0.0.1";

    int redis_port_ = 6379;

    std::string redis_password_;

    int redis_db_ = 0;

    size_t pool_size_ = 8;

    int cmd_timeout_ms_ = 200;

    int heartbeat_interval_ms_ = 3000;

    int reconnect_interval_ms_ = 3000;

    int circuit_fail_threshold_ = 10;

    int circuit_open_ms_ = 5000;

    // Offline/revoked Session retention window loaded from redis.session_ttl.
    int session_ttl_sec_ = 3600;
};