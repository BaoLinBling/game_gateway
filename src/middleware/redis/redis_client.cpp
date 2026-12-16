#include "middleware/redis/redis_client.h"
#include "common/config.h"
#include <hiredis/hiredis.h>
#include <spdlog/spdlog.h>
#include <chrono>
#include <cstring>
#include <unistd.h>
#include<algorithm>
#include<limits>

namespace {

constexpr int kDefaultTimeoutMs=200;
constexpr int kMaxRetry=3;
}

RedisClient::RedisClient()
{
    running_=false;
    //add
    LoadConfig();
}

bool RedisClient::LoadConfig()
{
    const auto& cfg = Config::instance().get();

    redis_host_ = cfg.redis_host;
    redis_port_ = cfg.redis_port;
    redis_password_ = cfg.redis_password;
    redis_db_ = cfg.redis_db;

    pool_size_ = cfg.redis_pool_size;
    cmd_timeout_ms_ = cfg.redis_command_timeout_ms;
    heartbeat_interval_ms_ =
        cfg.redis_heartbeat_interval_ms;

    reconnect_interval_ms_ =
        cfg.redis_reconnect_interval_ms;

    circuit_fail_threshold_ =
        cfg.redis_circuit_fail_threshold;

    circuit_open_ms_ =
        cfg.redis_circuit_open_ms;

    session_ttl_sec_ = cfg.session_ttl_sec;
    if (session_ttl_sec_ <= 0)
    {
        SPDLOG_ERROR("Redis session_ttl must be positive, got {}", session_ttl_sec_);
        return false;
    }

    SPDLOG_INFO(
        "Redis config host={} port={} db={} pool_size={} "
        "timeout_ms={} heartbeat_ms={} session_ttl_sec={}",
        redis_host_,
        redis_port_,
        redis_db_,
        pool_size_,
        cmd_timeout_ms_,
        heartbeat_interval_ms_,
        session_ttl_sec_);

    return true;
}

RedisClient::~RedisClient()
{
    Stop();
}


bool RedisClient::Start()
{
    if (running_.load())
    {
        return true;
    }

    if (!LoadConfig())
    {
        SPDLOG_ERROR("RedisClient load config failed");
        return false;
    }

    running_ = true;

    constexpr int kMaxStartupAttempts = 10;
    bool pool_created = false;

    for (int attempt = 1; attempt <= kMaxStartupAttempts; ++attempt)
    {
        if (CreateConnectionPool())
        {
            pool_created = true;
            break;
        }

        SPDLOG_WARN(
            "Redis connection pool startup attempt {}/{} failed; retry in {} ms",
            attempt,
            kMaxStartupAttempts,
            reconnect_interval_ms_);

        if (attempt < kMaxStartupAttempts)
        {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(reconnect_interval_ms_));
        }
    }

    if (!pool_created)
    {
        running_ = false;
        SPDLOG_ERROR(
            "RedisClient startup failed after {} attempts",
            kMaxStartupAttempts);
        return false;
    }

    subscriber_running_ = true;

    try
    {
        subscribe_thread_ = std::thread(
            [this] { SubscribeLoop(); });

        dispatch_thread_ = std::thread(
            [this] { DispatchLoop(); });

        heartbeat_thread_ = std::thread(
            [this] { HeartbeatLoop(heartbeat_interval_ms_); });
    }
    catch (const std::exception& e)
    {
        SPDLOG_ERROR(
            "RedisClient thread startup failed: {}",
            e.what());

        Stop();
        return false;
    }

    SPDLOG_INFO(
        "RedisClient started pool_size={} host={} port={}",
        pool_size_,
        redis_host_,
        redis_port_);

    return true;
}

void RedisClient::Stop()
{
    if(!running_.exchange(false))
    {
        return;
    }
    /*
        唤醒普通Redis连接等待
    */

    {
        std::lock_guard<std::mutex> lk(
            pool_mutex_);

        pool_cv_.notify_all();
    }
    /*
        停止 Pub/Sub 系统
        dispatch
             ↓
        subscribe IO
             ↓
        redis context
    */

    subscriber_running_=false;

    /*唤醒 SubscribeLoop*/

    sub_cmd_cv_.notify_all();
    /*
    主动关闭subscriber连接，唤醒redisGetReply(), 防止subscribe_thread死等，redisGetReply阻塞时 需要释放socket
    {
        std::lock_guard<std::mutex> lk(
            sub_conn_mutex_);
        if(sub_ctx_)
        {
            redisFree(sub_ctx_);
            sub_ctx_=nullptr;
        }
    }
*/
    /*唤醒 DispatchLoop*/
    message_cv_.notify_all();
    /*
        等待 callback线程退出
    */
    if(dispatch_thread_.joinable())
    {
        dispatch_thread_.join();
    }
    /*
        等待Redis IO线程退出
    */
    if(subscribe_thread_.joinable())
    {
        subscribe_thread_.join();
    }
    /*
        heartbeat退出
    */
    if(heartbeat_thread_.joinable())
    {
        heartbeat_thread_.join();
    }
    /*
        最后释放资源
    */
    //DisconnectSubscriber();
    DestroyConnectionPool();
    /*
        清空队列
    */
    {
        std::lock_guard<std::mutex> lk(
            message_mutex_);

        while(!message_queue_.empty())
        {
            message_queue_.pop();
        }
    }

    {
        std::lock_guard<std::mutex> lk(
            sub_cmd_mutex_);

        while(!sub_cmd_queue_.empty())
        {
            sub_cmd_queue_.pop();
        }
    }

    SPDLOG_INFO("RedisClient stopped");
}


bool RedisClient::CreateConnectionPool()
{
    std::lock_guard<std::mutex> lk(pool_mutex_);

    pool_.clear();
    pool_.resize(pool_size_);

    size_t created = 0;

    for(size_t i = 0; i < pool_size_; ++i)
    {
        pool_[i].id = i;

        if(!Connect(&pool_[i]))
        {
            SPDLOG_ERROR(
                "redis connection pool initialization failed "
                "index={} created={} host={} port={}",
                i,
                created,
                redis_host_,
                redis_port_);

            for(size_t j = 0; j < i; ++j)
            {
                if(pool_[j].ctx)
                {
                    redisFree(pool_[j].ctx);
                    pool_[j].ctx = nullptr;
                }

                pool_[j].healthy = false;
                pool_[j].busy = false;
            }

            pool_.clear();
            conn_count_ = 0;

            return false;
        }

        ++created;
    }

    conn_count_ = pool_size_;

    SPDLOG_INFO(
        "redis connection pool created size={} host={} port={}",
        pool_size_,
        redis_host_,
        redis_port_);

    return true;
}

void RedisClient::DestroyConnectionPool()
{
    std::lock_guard<std::mutex> lk(pool_mutex_);

    for(auto& c:pool_)
    {
        if(c.ctx)
        {
            redisFree(c.ctx);
            c.ctx=nullptr;
        }
    }

    pool_.clear();
}


RedisClient::Connection* RedisClient::GetConnection()
{
    std::unique_lock<std::mutex> lock(pool_mutex_);

    while (running_)
    {
        for (auto& conn : pool_)
        {
            if (!conn.busy && conn.healthy && conn.ctx)
            {
                conn.busy = true;
                return &conn;
            }
        }

        Connection* reconnect_target = nullptr;

        for (auto& conn : pool_)
        {
            if (!conn.busy && !conn.healthy)
            {
                conn.busy = true;
                reconnect_target = &conn;
                break;
            }
        }

        if (reconnect_target)
        {
            lock.unlock();

            const bool reconnected = Connect(reconnect_target);

            lock.lock();

            reconnect_target->busy = false;
            pool_cv_.notify_all();

            if (reconnected)
            {
                SPDLOG_INFO(
                    "Redis connection recovered id={}",
                    reconnect_target->id);
            }
            else
            {
                pool_cv_.wait_for(
                    lock,
                    std::chrono::milliseconds(
                        std::max(1, reconnect_interval_ms_)));
            }

            continue;
        }

        pool_cv_.wait_for(
            lock,
            std::chrono::milliseconds(100));
    }

    return nullptr;
}

void RedisClient::ReleaseConnection(Connection* conn)
{
    if(!conn)
    {
        return;
    }

    std::lock_guard<std::mutex> lk(pool_mutex_);

    conn->busy=false;
    conn->last_active_ms=NowMs();
    pool_cv_.notify_all();

    //pool_cv_.notify_one();
}


bool RedisClient::Connect(Connection* conn)
{
    if(!conn)
    {
        return false;
    }

    redisContext* c =
        redisConnect(
            redis_host_.c_str(),
            redis_port_);

    if(!c)
    {
        SPDLOG_ERROR(
            "redis connect returned null host={} port={}",
            redis_host_,
            redis_port_);

        fail_count_++;
        return false;
    }

    if(c->err)
    {
        SPDLOG_ERROR(
            "redis connect error host={} port={} error={}",
            redis_host_,
            redis_port_,
            c->errstr);

        redisFree(c);

        fail_count_++;
        return false;
    }

    struct timeval tv;

    tv.tv_sec =
        cmd_timeout_ms_ / 1000;

    tv.tv_usec =
        (cmd_timeout_ms_ % 1000) * 1000;

    if(redisSetTimeout(c, tv) != REDIS_OK)
    {
        SPDLOG_ERROR(
            "redisSetTimeout failed host={} port={}",
            redis_host_,
            redis_port_);

        redisFree(c);

        fail_count_++;
        return false;
    }

    if(!redis_password_.empty())
    {
        redisReply* reply =
            static_cast<redisReply*>(
                redisCommand(
                    c,
                    "AUTH %s",
                    redis_password_.c_str()));

        if(!reply)
        {
            SPDLOG_ERROR(
                "redis AUTH failed: null reply");

            redisFree(c);

            fail_count_++;
            return false;
        }

        bool ok =
            reply->type == REDIS_REPLY_STATUS &&
            reply->str != nullptr &&
            std::string(reply->str) == "OK";

        freeReplyObject(reply);

        if(!ok)
        {
            SPDLOG_ERROR(
                "redis AUTH rejected");

            redisFree(c);

            fail_count_++;
            return false;
        }
    }

    if(redis_db_ != 0)
    {
        redisReply* reply =
            static_cast<redisReply*>(
                redisCommand(
                    c,
                    "SELECT %d",
                    redis_db_));

        if(!reply)
        {
            SPDLOG_ERROR(
                "redis SELECT {} failed",
                redis_db_);

            redisFree(c);

            fail_count_++;
            return false;
        }

        bool ok =
            reply->type == REDIS_REPLY_STATUS &&
            reply->str != nullptr &&
            std::string(reply->str) == "OK";

        freeReplyObject(reply);

        if(!ok)
        {
            SPDLOG_ERROR(
                "redis SELECT {} rejected",
                redis_db_);

            redisFree(c);

            fail_count_++;
            return false;
        }
    }

    conn->ctx = c;
    //conn->busy = false;
    conn->healthy = true;
    conn->last_active_ms = NowMs();
    conn->last_ping_ms = NowMs();

    return true;
}

//
//
RedisClient::ReplyPtr RedisClient::Execute(const std::string& cmd)
{
    if(!AllowRequest())
    {
        return nullptr;
    }

    Connection* conn=GetConnection();

    if(!conn || !conn->ctx)
    {
        RecordFailure();
        return nullptr;
    }

    redisReply* reply=nullptr;
    bool ok = ExecuteInternal(conn->ctx, cmd, &reply);
    
    if (!ok)
    {
        if (reply)
        {
            freeReplyObject(reply);
            reply = nullptr;
        }

        conn->healthy = false;

        if (conn->ctx)
        {
            redisFree(conn->ctx);
            conn->ctx = nullptr;
        }

        ReleaseConnection(conn);
        RecordFailure();
        return nullptr;
    }
    ReleaseConnection(conn);
    RecordSuccess();
    return ReplyPtr(reply, RedisReplyDeleter());
}

RedisClient::ReplyPtr RedisClient::ExecuteArgv(
    const std::vector<std::string>& argv)
{
    if (argv.empty() || !AllowRequest())
    {
        return nullptr;
    }

    Connection* conn = GetConnection();

    if (!conn || !conn->ctx)
    {
        RecordFailure();
        return nullptr;
    }

    std::vector<const char*> argv_ptrs;
    std::vector<size_t> argv_lens;

    argv_ptrs.reserve(argv.size());
    argv_lens.reserve(argv.size());

    for (const auto& arg : argv)
    {
        argv_ptrs.push_back(arg.data());
        argv_lens.push_back(arg.size());
    }

    redisReply* reply = nullptr;

    const bool appended =
        redisAppendCommandArgv(
            conn->ctx,
            static_cast<int>(argv.size()),
            argv_ptrs.data(),
            argv_lens.data()) == REDIS_OK;

    const bool ok =
        appended && WaitReply(conn->ctx, &reply);

    if (!ok)
    {
        if (reply)
        {
            freeReplyObject(reply);
            reply = nullptr;
        }

        conn->healthy = false;

        if (conn->ctx)
        {
            redisFree(conn->ctx);
            conn->ctx = nullptr;
        }

        //Connect(conn);
        ReleaseConnection(conn);
        RecordFailure();

        return nullptr;
    }

    ReleaseConnection(conn);
    RecordSuccess();

    return ReplyPtr(reply, RedisReplyDeleter());
}



bool RedisClient::ExecuteInternal(
    redisContext* ctx,
    const std::string& cmd,
    redisReply** reply)
{
    if (!ctx || cmd.empty() || !reply)
    {
        return false;
    }

    *reply = nullptr;
    ++command_count_;

    if (redisAppendCommand(ctx, "%s", cmd.c_str()) != REDIS_OK)
    {
        ++fail_count_;
        return false;
    }

    return WaitReply(ctx, reply);
}


bool RedisClient::WaitReply(
    redisContext* ctx,
    redisReply** reply)
{
    if (!ctx || !reply)
    {
        return false;
    }

    *reply = nullptr;

    struct timeval tv {};
    tv.tv_sec = cmd_timeout_ms_ / 1000;
    tv.tv_usec = (cmd_timeout_ms_ % 1000) * 1000;

    if (redisSetTimeout(ctx, tv) != REDIS_OK)
    {
        SPDLOG_ERROR("Redis set command timeout failed");
        return false;
    }

    if (redisGetReply(
            ctx,
            reinterpret_cast<void**>(reply)) != REDIS_OK)
    {
        SPDLOG_ERROR(
            "Redis receive reply failed: {}",
            ctx->errstr ? ctx->errstr : "unknown error");

        return false;
    }

    if (!*reply)
    {
        SPDLOG_ERROR("Redis returned a null reply");
        return false;
    }

    if ((*reply)->type == REDIS_REPLY_ERROR)
    {
        SPDLOG_ERROR(
            "Redis command error: {}",
            (*reply)->str ? (*reply)->str : "unknown error");
    }

    // Redis 命令错误属于有效回复，不等于连接故障
    return true;
}

bool RedisClient::Set(
    const std::string& key,
    const std::string& value,
    int ttl_sec)
{
    std::vector<std::string> argv{
        "SET", key, value
    };

    if (ttl_sec > 0)
    {
        argv.emplace_back("EX");
        argv.emplace_back(std::to_string(ttl_sec));
    }

    auto r = ExecuteArgv(argv);

    return r && r->type == REDIS_REPLY_STATUS &&
           r->str && std::string(r->str, r->len) == "OK";
}

std::string RedisClient::Get(const std::string& key)
{
    auto r = ExecuteArgv({"GET", key});

    if (!r || r->type != REDIS_REPLY_STRING)
    {
        return "";
    }

    return std::string(r->str, r->len);
}

bool RedisClient::Del(const std::string& key)
{
    auto r = ExecuteArgv({"DEL", key});

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer > 0;
}

bool RedisClient::Exists(const std::string& key)
{
    auto r = ExecuteArgv({"EXISTS", key});

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer > 0;
}

bool RedisClient::Expire(
    const std::string& key,
    int ttl_sec)
{
    auto r = ExecuteArgv({
        "EXPIRE", key, std::to_string(ttl_sec)
    });

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer == 1;
}

long long RedisClient::TTL(const std::string& key)
{
    auto r = ExecuteArgv({"TTL", key});

    if (!r || r->type != REDIS_REPLY_INTEGER)
    {
        return -2;
    }

    return r->integer;
}

bool RedisClient::Incr(const std::string& key)
{
    auto r = ExecuteArgv({"INCR", key});

    return r && r->type == REDIS_REPLY_INTEGER;
}

bool RedisClient::Decr(const std::string& key)
{
    auto r = ExecuteArgv({"DECR", key});

    return r && r->type == REDIS_REPLY_INTEGER;
}

RedisClient::ReplyPtr RedisClient::Command(
    const std::string& cmd)
{
    return Execute(cmd);
}

RedisClient::ReplyPtr RedisClient::CommandArgv(
    const std::vector<std::string>& argv)
{
    return ExecuteArgv(argv);
}

bool RedisClient::HSet(
    const std::string& key,
    const std::string& field,
    const std::string& value)
{
    auto r = ExecuteArgv({
        "HSET", key, field, value
    });

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer >= 0;
}

bool RedisClient::HMSet(
    const std::string& key,
    const std::unordered_map<std::string, std::string>& kvs)
{
    if (kvs.empty())
    {
        return false;
    }

    std::vector<std::string> argv;
    argv.reserve(2 + kvs.size() * 2);

    argv.emplace_back("HMSET");
    argv.emplace_back(key);

    for (const auto& kv : kvs)
    {
        argv.emplace_back(kv.first);
        argv.emplace_back(kv.second);
    }

    auto r = ExecuteArgv(argv);

    return r &&
           r->type == REDIS_REPLY_STATUS &&
           r->str && std::string(r->str, r->len) == "OK";
}

std::string RedisClient::HGet(
    const std::string& key,
    const std::string& field)
{
    auto r = ExecuteArgv({"HGET", key, field});

    if (!r || r->type != REDIS_REPLY_STRING)
    {
        return "";
    }

    return std::string(r->str, r->len);
}

std::unordered_map<std::string, std::string>
RedisClient::HGetAll(const std::string& key)
{
    std::unordered_map<std::string, std::string> res;

    auto r = ExecuteArgv({"HGETALL", key});

    if (!r || r->type != REDIS_REPLY_ARRAY)
    {
        return res;
    }

    for (size_t i = 0; i + 1 < r->elements; i += 2)
    {
        const auto* field = r->element[i];
        const auto* value = r->element[i + 1];

        if (!field || !value ||
            (field->type != REDIS_REPLY_STRING &&
             field->type != REDIS_REPLY_STATUS) ||
            (value->type != REDIS_REPLY_STRING &&
             value->type != REDIS_REPLY_STATUS))
        {
            continue;
        }

        res.emplace(
            std::string(field->str, field->len),
            std::string(value->str, value->len));
    }

    return res;
}

bool RedisClient::HDel(
    const std::string& key,
    const std::string& field)
{
    auto r = ExecuteArgv({"HDEL", key, field});

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer > 0;
}

bool RedisClient::HExists(
    const std::string& key,
    const std::string& field)
{
    auto r = ExecuteArgv({"HEXISTS", key, field});

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer == 1;
}



std::string RedisClient::BuildSessionKey(uint64_t uid) const
{
    return "session:"+std::to_string(uid);
}

bool RedisClient::SaveSession(const SessionData& session)
{
    if (session.uid == 0 || session.version == 0)
    {
        return false;
    }

    // Legacy entry point remains CAS-protected; it may only commit version N
    // over N-1 (or create version 1 when no record exists).
    return CASSession(session.uid, session.version - 1, session);
}


RedisClient::SessionLoadStatus RedisClient::LoadSessionDetailed(
    uint64_t uid,
    SessionData& session)
{
    if (uid == 0)
    {
        return SessionLoadStatus::INVALID_DATA;
    }

    // HGetAll() intentionally collapses an empty hash and Redis failure into
    // the same empty map. Read the reply directly so callers can fail closed.
    auto reply = ExecuteArgv({"HGETALL", BuildSessionKey(uid)});
    if (!reply)
    {
        return SessionLoadStatus::REDIS_ERROR;
    }
    if (reply->type == REDIS_REPLY_ERROR)
    {
        SPDLOG_ERROR("Redis HGETALL session failed uid={} error={}",
                     uid, reply->str ? reply->str : "unknown");
        return SessionLoadStatus::REDIS_ERROR;
    }
    if (reply->type != REDIS_REPLY_ARRAY)
    {
        return SessionLoadStatus::INVALID_DATA;
    }
    if (reply->elements == 0)
    {
        return SessionLoadStatus::NOT_FOUND;
    }
    if ((reply->elements % 2) != 0)
    {
        return SessionLoadStatus::INVALID_DATA;
    }

    std::unordered_map<std::string, std::string> fields;
    fields.reserve(reply->elements / 2);
    for (std::size_t i = 0; i < reply->elements; i += 2)
    {
        const auto* key = reply->element[i];
        const auto* value = reply->element[i + 1];
        if (!key || !value ||
            key->type != REDIS_REPLY_STRING ||
            value->type != REDIS_REPLY_STRING ||
            !key->str || !value->str)
        {
            return SessionLoadStatus::INVALID_DATA;
        }
        fields.emplace(std::string(key->str, key->len),
                       std::string(value->str, value->len));
    }

    const auto get = [&fields](const std::string& key) -> const std::string*
    {
        const auto it = fields.find(key);
        return it == fields.end() ? nullptr : &it->second;
    };

    const auto* stored_uid = get("uid");
    const auto* version = get("version");
    const auto* online = get("online");
    const auto* reconnectable = get("reconnectable");
    const auto* gateway = get("gateway");
    const auto* game_server_id = get("game_server_id");
    const auto* session_id = get("session_id");
    const auto* jwt = get("jwt");
    const auto* client_ip = get("client_ip");
    const auto* login_time = get("login_time");
    const auto* update_time = get("update_time");
    if (!version || !online || !gateway ||
        !session_id || !jwt || !client_ip || !login_time || !update_time ||
        (stored_uid && *stored_uid != std::to_string(uid)))
    {
        SPDLOG_ERROR("Redis session has missing/inconsistent fields uid={}", uid);
        return SessionLoadStatus::INVALID_DATA;
    }

    try
    {
        const auto parse_unsigned = [](const std::string& value) -> uint64_t
        {
            std::size_t used = 0;
            const auto parsed = std::stoull(value, &used);
            if (used != value.size())
            {
                throw std::invalid_argument("trailing characters in unsigned integer");
            }
            return parsed;
        };
        const auto parse_signed = [](const std::string& value) -> int64_t
        {
            std::size_t used = 0;
            const auto parsed = std::stoll(value, &used);
            if (used != value.size())
            {
                throw std::invalid_argument("trailing characters in signed integer");
            }
            return parsed;
        };

        SessionData loaded;
        loaded.uid = uid;
        loaded.version = parse_unsigned(*version);
        if (loaded.version == 0 || (*online != "0" && *online != "1") ||
            session_id->empty() || jwt->empty())
        {
            return SessionLoadStatus::INVALID_DATA;
        }
        loaded.online = (*online == "1");
        // Legacy records without this field fail closed: they must login again
        // before they can be resumed, avoiding resurrection of revoked sessions.
        if (reconnectable && *reconnectable != "0" && *reconnectable != "1")
        {
            return SessionLoadStatus::INVALID_DATA;
        }
        loaded.reconnectable = reconnectable && *reconnectable == "1";
        loaded.gateway = *gateway;
        // Older durable sessions may predate GameServer routing. They remain
        // readable for a fresh login CAS replacement, but reconnect rejects
        // the empty assignment rather than guessing a node.
        loaded.game_server_id = game_server_id ? *game_server_id : std::string{};
        loaded.session_id = *session_id;
        loaded.jwt = *jwt;
        loaded.client_ip = *client_ip;
        loaded.login_time = parse_signed(*login_time);
        loaded.update_time = parse_signed(*update_time);
        session = std::move(loaded);
        return SessionLoadStatus::OK;
    }
    catch (const std::exception& e)
    {
        SPDLOG_ERROR("Redis session data invalid uid={} error={}", uid, e.what());
        return SessionLoadStatus::INVALID_DATA;
    }
}

bool RedisClient::LoadSession(uint64_t uid, SessionData& session)
{
    return LoadSessionDetailed(uid, session) == SessionLoadStatus::OK;
}

bool RedisClient::DeleteSession(uint64_t uid)
{
    return Del(BuildSessionKey(uid));
}

bool RedisClient::LoadScriptCache(const std::string& script,std::string& sha)
{
    std::lock_guard<std::mutex> lk(lua_mutex_);
    auto it=lua_cache_.find(script);
    if(it!=lua_cache_.end())
    {
        sha=it->second;
        return true;
    }
    return false;
}

void RedisClient::SaveScriptCache(const std::string& script,const std::string& sha)
{
    std::lock_guard<std::mutex> lk(lua_mutex_);
    lua_cache_[script]=sha;
}


std::string RedisClient::LoadScript(
    const std::string& script)
{
    std::string sha;

    if (LoadScriptCache(script, sha))
    {
        return sha;
    }

    auto r = ExecuteArgv({"SCRIPT", "LOAD", script});

    if (!r || r->type != REDIS_REPLY_STRING)
    {
        return "";
    }

    sha.assign(r->str, r->len);
    SaveScriptCache(script, sha);

    return sha;
}

bool RedisClient::Eval(
    const std::string& script,
    const std::vector<std::string>& keys,
    const std::vector<std::string>& args)
{
    std::vector<std::string> argv;
    argv.reserve(3 + keys.size() + args.size());

    argv.emplace_back("EVAL");
    argv.emplace_back(script);
    argv.emplace_back(std::to_string(keys.size()));

    argv.insert(argv.end(), keys.begin(), keys.end());
    argv.insert(argv.end(), args.begin(), args.end());

    auto r = ExecuteArgv(argv);

    return r && r->type != REDIS_REPLY_ERROR;
}

bool RedisClient::EvalSha(
    const std::string& sha,
    const std::vector<std::string>& keys,
    const std::vector<std::string>& args)
{
    std::vector<std::string> argv;
    argv.reserve(3 + keys.size() + args.size());

    argv.emplace_back("EVALSHA");
    argv.emplace_back(sha);
    argv.emplace_back(std::to_string(keys.size()));

    argv.insert(argv.end(), keys.begin(), keys.end());
    argv.insert(argv.end(), args.begin(), args.end());

    auto r = ExecuteArgv(argv);

    return r && r->type != REDIS_REPLY_ERROR;
}


bool RedisClient::CASSession(
    uint64_t uid,
    uint64_t old_version,
    const SessionData& session)
{
    if (uid == 0 || session.uid != uid ||
        session.version == 0 || old_version == std::numeric_limits<uint64_t>::max() ||
        session.version != old_version + 1 ||
        session.session_id.empty() || session.jwt.empty() ||
        session.game_server_id.empty() ||
        (session.online && !session.reconnectable))
    {
        return false;
    }

    // Compare version strings exactly; Lua tonumber can lose uint64 precision.
    // expected version 0 means the key must not yet contain a session.
    const std::string script =
        "local key=KEYS[1] "
        "local ver=redis.call('HGET',key,'version') "
        "if not ver then "
        "  if ARGV[1] ~= '0' then return 0 end "
        "else "
        "  if ver ~= ARGV[1] then return 0 end "
        "end "
        "redis.call('HSET',key,"
        "'uid',ARGV[2],"
        "'version',ARGV[3],"
        "'online',ARGV[4],"
        "'reconnectable',ARGV[5],"
        "'gateway',ARGV[6],"
        "'game_server_id',ARGV[7],"
        "'session_id',ARGV[8],"
        "'jwt',ARGV[9],"
        "'client_ip',ARGV[10],"
        "'login_time',ARGV[11],"
        "'update_time',ARGV[12]) "
        // Online sessions must not expire while the client is active. Offline and
        // revoked records retain a bounded reconnect/tombstone window.
        "if ARGV[13] == '0' then "
        "  redis.call('PERSIST',key) "
        "else "
        "  redis.call('PEXPIRE',key,ARGV[13]) "
        "end "
        "return 1";

    const std::vector<std::string> keys{
        BuildSessionKey(uid)
    };

    const std::vector<std::string> args{
        std::to_string(old_version),
        std::to_string(session.uid),
        std::to_string(session.version),
        session.online ? "1" : "0",
        session.reconnectable ? "1" : "0",
        session.gateway,
        session.game_server_id,
        session.session_id,
        session.jwt,
        session.client_ip,
        std::to_string(session.login_time),
        std::to_string(session.update_time),
        session.online ? "0" : std::to_string(
            static_cast<int64_t>(session_ttl_sec_) * 1000)
    };

    std::vector<std::string> argv;
    argv.reserve(3 + keys.size() + args.size());
    argv.emplace_back("EVAL");
    argv.emplace_back(script);
    argv.emplace_back(std::to_string(keys.size()));
    argv.insert(argv.end(), keys.begin(), keys.end());
    argv.insert(argv.end(), args.begin(), args.end());

    auto reply = ExecuteArgv(argv);
    return reply &&
           reply->type == REDIS_REPLY_INTEGER &&
           reply->integer == 1;
}


bool RedisClient::AcquireLock(
    const std::string& key,
    int ttl_ms)
{
    if (ttl_ms <= 0)
    {
        return false;
    }

    auto r = ExecuteArgv({
        "SET", key, "1", "NX", "PX", std::to_string(ttl_ms)
    });

    return r &&
           r->type == REDIS_REPLY_STATUS &&
           r->str && std::string(r->str, r->len) == "OK";
}

bool RedisClient::RenewLock(
    const std::string& key,
    int ttl_ms)
{
    if (ttl_ms <= 0)
    {
        return false;
    }

    const std::string script =
        "if redis.call('GET',KEYS[1]) then "
        "return redis.call('PEXPIRE',KEYS[1],ARGV[1]) "
        "else return 0 end";

    std::vector<std::string> argv{
        "EVAL",
        script,
        "1",
        key,
        std::to_string(ttl_ms)
    };

    auto r = ExecuteArgv(argv);

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer == 1;
}

bool RedisClient::ReleaseLock(const std::string& key)
{
    return Del(key);
}

bool RedisClient::Publish(
    const std::string& channel,
    const std::string& msg)
{
    auto r = ExecuteArgv({"PUBLISH", channel, msg});

    return r &&
           r->type == REDIS_REPLY_INTEGER &&
           r->integer >= 0;
}


bool RedisClient::ConnectSubscriber()
{
    if(sub_ctx_)
    {
        return true;
    }

    redisContext* ctx =
        redisConnect(
            redis_host_.c_str(),
            redis_port_);

    if(!ctx)
    {
        SPDLOG_ERROR(
            "Redis subscriber connect returned null "
            "host={} port={}",
            redis_host_,
            redis_port_);

        return false;
    }

    if(ctx->err)
    {
        SPDLOG_ERROR(
            "Redis subscriber connect failed "
            "host={} port={} error={}",
            redis_host_,
            redis_port_,
            ctx->errstr);

        redisFree(ctx);
        return false;
    }

    struct timeval tv;

    tv.tv_sec =
        cmd_timeout_ms_ / 1000;

    tv.tv_usec =
        (cmd_timeout_ms_ % 1000) * 1000;

    if(redisSetTimeout(ctx, tv) != REDIS_OK)
    {
        SPDLOG_ERROR(
            "Redis subscriber set timeout failed");

        redisFree(ctx);
        return false;
    }

    if(!redis_password_.empty())
    {
        redisReply* reply =
            static_cast<redisReply*>(
                redisCommand(
                    ctx,
                    "AUTH %s",
                    redis_password_.c_str()));

        if(!reply)
        {
            redisFree(ctx);
            return false;
        }

        bool ok =
            reply->type == REDIS_REPLY_STATUS &&
            reply->str != nullptr &&
            std::string(reply->str) == "OK";

        freeReplyObject(reply);

        if(!ok)
        {
            SPDLOG_ERROR(
                "Redis subscriber AUTH rejected");

            redisFree(ctx);
            return false;
        }
    }

    if(redis_db_ != 0)
    {
        redisReply* reply =
            static_cast<redisReply*>(
                redisCommand(
                    ctx,
                    "SELECT %d",
                    redis_db_));

        if(!reply)
        {
            redisFree(ctx);
            return false;
        }

        bool ok =
            reply->type == REDIS_REPLY_STATUS &&
            reply->str != nullptr &&
            std::string(reply->str) == "OK";

        freeReplyObject(reply);

        if(!ok)
        {
            SPDLOG_ERROR(
                "Redis subscriber SELECT {} rejected",
                redis_db_);

            redisFree(ctx);
            return false;
        }
    }

    sub_ctx_ = ctx;

    SPDLOG_INFO(
        "Redis subscriber connected host={} port={}",
        redis_host_,
        redis_port_);

    return true;
}

void RedisClient::DisconnectSubscriber()
{
    /*
        只有 SubscribeLoop 调用且不加锁，因为：
        sub_ctx_只有一个owner，Stop():不再直接free，由SubscribeLoop退出时释放
    */
    if(sub_ctx_)
    {

        redisFree(sub_ctx_);

        sub_ctx_=nullptr;


        SPDLOG_INFO(
            "Redis subscriber disconnected");
    }
}

bool RedisClient::ReconnectSubscriber()
{
    /*
        subscribe线程内部调用
        流程:
        old ctx
        disconnect
        connect
        restore channels
    */
    DisconnectSubscriber();
    int retry = 0;
    while(subscriber_running_)
    {

        if(ConnectSubscriber())
        {

            reconnect_count_++;


            if(RestoreSubscriptions())
            {
                SPDLOG_INFO(
                    "Redis subscriber restored");


                return true;
            }
            DisconnectSubscriber();
        }
        retry++;
        SPDLOG_WARN(
            "Redis subscriber reconnect failed retry={}",
            retry);
        std::this_thread::sleep_for(
            std::chrono::milliseconds(
                reconnect_interval_ms_));
    }
    return false;
}

bool RedisClient::RestoreSubscriptions()
{
    if(!sub_ctx_)
    {
        return false;
    }
    std::vector<std::string> channels;

    {
        std::lock_guard<std::mutex> lk(
            subscribed_mutex_);


        for(auto& c:
            subscribed_channels_)
        {
            channels.push_back(c);
        }
    }
    for(auto& channel:channels)
    {

        std::string cmd =
            "SUBSCRIBE "
            + channel;



        if(redisAppendCommand(
                sub_ctx_,
                cmd.c_str())
            !=REDIS_OK)
        {

            SPDLOG_ERROR(
                "restore subscribe failed {}",
                channel);


            return false;
        }
        /*
            读取SUBSCRIBE确认回复
            防止命令堆积
        */
        redisReply* reply=nullptr;
        if(redisGetReply(
                sub_ctx_,
                (void**)&reply)
            !=REDIS_OK)
        {

            if(reply)
            {
                freeReplyObject(reply);
            }
            return false;
        }

        if(reply)
        {
            freeReplyObject(reply);
        }
    }
    return true;
}

void RedisClient::Subscribe(const std::string& channel,SubscribeCallback cb)
{
    if(channel.empty())
    {
        return;
    }
    /*
        callback是业务层数据
        立即保存
        DispatchLoop使用
    */

    {
        std::unique_lock<std::shared_mutex> lk(
            sub_mutex_);

        sub_callbacks_[channel]=std::move(cb);
    }

    /*
        不直接操作redis
        只投递命令
    */
    {
        std::lock_guard<std::mutex> lk(
            sub_cmd_mutex_);

        sub_cmd_queue_.push(
            {
                true,
                channel
            });
    }


    sub_cmd_cv_.notify_one();
}

void RedisClient::Unsubscribe(
    const std::string& channel)
{
    if(channel.empty())
    {
        return;
    }
    /*
        删除业务callback
        防止继续分发
    */
    {
        std::unique_lock<std::shared_mutex> lk(
            sub_mutex_);
        sub_callbacks_.erase(channel);
    }

    /*
        Redis操作进入IO线程
    */
    {
        std::lock_guard<std::mutex> lk(
            sub_cmd_mutex_);

        sub_cmd_queue_.push(
            {
                false,
                channel
            });
    }
    sub_cmd_cv_.notify_one();
}


void RedisClient::SubscribeLoop()
{
    while(subscriber_running_)
    {
        if(!sub_ctx_)
        {
            if(!ConnectSubscriber())
            {
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(
                        reconnect_interval_ms_));
                continue;
            }

            if(!RestoreSubscriptions())
            {
                DisconnectSubscriber();
                continue;
            }
        }

        {
            std::unique_lock<std::mutex> lk(
                sub_cmd_mutex_);

            if(sub_cmd_queue_.empty())
            {
                sub_cmd_cv_.wait_for(
                    lk,
                    std::chrono::milliseconds(100));
            }

            while(!sub_cmd_queue_.empty())
            {
                auto cmd=sub_cmd_queue_.front();
                sub_cmd_queue_.pop();

                lk.unlock();

                if(!sub_ctx_)
                {
                    lk.lock();
                    sub_cmd_queue_.push(cmd);
                    break;
                }

                std::string redis_cmd;

                if(cmd.first)
                {
                    redis_cmd=
                        "SUBSCRIBE "+
                        cmd.second;
                }
                else
                {
                    redis_cmd=
                        "UNSUBSCRIBE "+
                        cmd.second;
                }

                if(redisAppendCommand(
                        sub_ctx_,
                        redis_cmd.c_str())
                    !=REDIS_OK)
                {
                    DisconnectSubscriber();
                    lk.lock();
                    break;
                }

                redisReply* ack=nullptr;

                if(redisGetReply(
                        sub_ctx_,
                        (void**)&ack)
                    !=REDIS_OK)
                {
                    if(ack)
                    {
                        freeReplyObject(ack);
                    }

                    DisconnectSubscriber();
                    lk.lock();
                    break;
                }

                if(ack)
                {
                    freeReplyObject(ack);
                }

                if(cmd.first)
                {
                    std::lock_guard<std::mutex> slk(
                        subscribed_mutex_);

                    subscribed_channels_.insert(
                        cmd.second);
                }
                else
                {
                    std::lock_guard<std::mutex> slk(
                        subscribed_mutex_);

                    subscribed_channels_.erase(
                        cmd.second);
                }

                lk.lock();
            }
        }

        if(!sub_ctx_)
        {
            continue;
        }

        struct pollfd pfd;
        pfd.fd=sub_ctx_->fd;
        pfd.events=POLLIN;
        pfd.revents=0;

        int ret=poll(
            &pfd,
            1,
            100);

        if(ret<0)
        {
            DisconnectSubscriber();
            continue;
        }

        if(ret==0)
        {
            continue;
        }

        if(pfd.revents&(POLLERR|POLLHUP|POLLNVAL))
        {
            SPDLOG_WARN(
                "Redis subscriber socket error");

            DisconnectSubscriber();
            continue;
        }

        redisReply* reply=nullptr;

        if(redisGetReply(
                sub_ctx_,
                (void**)&reply)
            !=REDIS_OK)
        {
            if(reply)
            {
                freeReplyObject(reply);
            }

            SPDLOG_WARN(
                "Redis subscriber recv failed");

            DisconnectSubscriber();
            continue;
        }

        if(!reply)
        {
            continue;
        }

        if(reply->type!=REDIS_REPLY_ARRAY ||
           reply->elements<3)
        {
            freeReplyObject(reply);
            continue;
        }

        redisReply* type_reply=
            reply->element[0];

        redisReply* channel_reply=
            reply->element[1];

        redisReply* payload_reply=
            reply->element[2];

        if(!type_reply ||
           !channel_reply ||
           !payload_reply)
        {
            freeReplyObject(reply);
            continue;
        }

        if(type_reply->type!=REDIS_REPLY_STRING ||
           !type_reply->str ||
           channel_reply->type!=REDIS_REPLY_STRING ||
           !channel_reply->str)
        {
            freeReplyObject(reply);
            continue;
        }

        std::string type=
            type_reply->str;

        if(type=="message")
        {
            std::string channel=
                channel_reply->str;

            std::string payload;

            if(payload_reply->type==REDIS_REPLY_STRING &&
               payload_reply->str)
            {
                payload=
                    payload_reply->str;
            }

            {
                std::lock_guard<std::mutex> lk(
                    message_mutex_);

                message_queue_.push(
                    {
                        channel,
                        payload
                    });
            }

            message_cv_.notify_one();
        }

        freeReplyObject(reply);
    }

    DisconnectSubscriber();
}

void RedisClient::HeartbeatLoop(int interval_ms)
{
    while(running_)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
        if(!running_) break;
        HealthCheck();
        if(circuit_open_)
        {
            auto now=NowMs();
            if(now-last_fail_ts_>circuit_open_ms_)
            {
                ResetCircuit();
            }
        }
    }
}

void RedisClient::BeginPipeline()
{
    std::lock_guard<std::mutex> lk(pipeline_mutex_);
    pipeline_mode_=true;
    pipeline_cmds_.clear();
}


bool RedisClient::AppendPipeline(const std::string& command)
{
    std::lock_guard<std::mutex> lk(pipeline_mutex_);

    if (!pipeline_mode_ || command.empty())
    {
        return false;
    }

    pipeline_cmds_.push_back({command, {}});
    return true;
}

bool RedisClient::AppendPipelineArgv(
    const std::vector<std::string>& argv)
{
    if (argv.empty())
    {
        return false;
    }

    std::lock_guard<std::mutex> lk(pipeline_mutex_);

    if (!pipeline_mode_)
    {
        return false;
    }

    pipeline_cmds_.push_back({"", argv});
    return true;
}

RedisClient::PipelineResult RedisClient::CommitPipeline()
{
    PipelineResult res;
    std::vector<PipelineCommand> cmds;

    {
        std::lock_guard<std::mutex> lk(pipeline_mutex_);

        if (!pipeline_mode_)
        {
            res.ok = false;
            return res;
        }

        cmds.swap(pipeline_cmds_);
        pipeline_mode_ = false;
    }

    if (cmds.empty())
    {
        res.ok = true;
        return res;
    }

    Connection* conn = GetConnection();

    if (!conn || !conn->ctx)
    {
        RecordFailure();
        res.ok = false;
        return res;
    }

    size_t appended = 0;
    bool append_ok = true;

    for (const auto& command : cmds)
    {
        int rc = REDIS_ERR;

        if (!command.argv.empty())
        {
            std::vector<const char*> argv_ptrs;
            std::vector<size_t> argv_lens;

            argv_ptrs.reserve(command.argv.size());
            argv_lens.reserve(command.argv.size());

            for (const auto& arg : command.argv)
            {
                argv_ptrs.push_back(arg.data());
                argv_lens.push_back(arg.size());
            }

            if (command.argv.size() >
                static_cast<size_t>(std::numeric_limits<int>::max()))
            {
                append_ok = false;
                break;
            }

            rc = redisAppendCommandArgv(
                conn->ctx,
                static_cast<int>(argv_ptrs.size()),
                argv_ptrs.data(),
                argv_lens.data());
        }
        else if (!command.cmd.empty())
        {
            // 兼容旧接口；这里只允许可信的完整命令文本
            rc = redisAppendCommand(
                conn->ctx,
                command.cmd.c_str());
        }

        if (rc != REDIS_OK)
        {
            append_ok = false;
            break;
        }

        ++appended;
        ++command_count_;
    }

    bool receive_ok = true;

    for (size_t i = 0; i < appended; ++i)
    {
        redisReply* reply = nullptr;

        if (redisGetReply(
                conn->ctx,
                reinterpret_cast<void**>(&reply)) != REDIS_OK ||
            !reply)
        {
            if (reply)
            {
                freeReplyObject(reply);
            }

            receive_ok = false;
            break;
        }

        res.replies.emplace_back(reply, RedisReplyDeleter());
    }

    if (!append_ok || !receive_ok)
    {
        conn->healthy = false;

        if (conn->ctx)
        {
            redisFree(conn->ctx);
            conn->ctx = nullptr;
        }

        RecordFailure();
    }
    else
    {
        RecordSuccess();
    }

    ReleaseConnection(conn);

    res.ok = append_ok &&
             receive_ok &&
             res.replies.size() == appended;

    return res;
}

void RedisClient::ClearPipeline()
{
    std::lock_guard<std::mutex> lk(pipeline_mutex_);
    pipeline_cmds_.clear();
    pipeline_mode_=false;
}

bool RedisClient::AllowRequest()
{
    if(circuit_open_)
    {
        auto now=NowMs();
        if(now-last_fail_ts_<circuit_open_ms_)
        {
            return false;
        }
    }
    return true;
}

void RedisClient::RecordSuccess()
{
    fail_window_=0;
    circuit_open_=false;
}

void RedisClient::RecordFailure()
{
    fail_count_++;
    int win=fail_window_.fetch_add(1)+1;
    last_fail_ts_=NowMs();
    if(win>=circuit_fail_threshold_)
    {
        circuit_open_=true;
    }
}

bool RedisClient::Reconnect()
{
    std::vector<Connection*> reconnect_list;

    {
        std::lock_guard<std::mutex> lk(pool_mutex_);

        for(auto& c : pool_)
        {
            reconnect_list.push_back(&c);

            if(c.ctx)
            {
                redisFree(c.ctx);
                c.ctx = nullptr;
            }

            c.healthy = false;
        }
    }

    bool ok = true;

    for(auto* conn : reconnect_list)
    {
        if(!Connect(conn))
        {
            ok = false;
        }
    }

    if(ok)
    {
        reconnect_count_++;
    }

    {
        std::lock_guard<std::mutex> lk(pool_mutex_);

        pool_cv_.notify_all();
    }

    return ok;
}

bool RedisClient::HealthCheck()
{
    auto r=Execute("PING");
    if(!r)
    {
        RecordFailure();
        return false;
    }
    if(r->type!=REDIS_REPLY_STATUS)
    {
        RecordFailure();
        return false;
    }
    RecordSuccess();
    return true;
}

void RedisClient::StartHeartbeat(int interval_ms)
{
    heartbeat_interval_ms_=interval_ms;
}

void RedisClient::StopHeartbeat()
{
    heartbeat_interval_ms_=0;
}

bool RedisClient::CircuitOpen() const
{
    return circuit_open_;
}

void RedisClient::ResetCircuit()
{
    circuit_open_=false;
    fail_window_=0;
}

size_t RedisClient::ConnectionCount() const
{
    return conn_count_;
}

size_t RedisClient::FailCount() const
{
    return fail_count_;
}

size_t RedisClient::ReconnectCount() const
{
    return reconnect_count_;
}

size_t RedisClient::CommandCount() const
{
    return command_count_;
}

size_t RedisClient::PipelineQueueSize() const
{
    std::lock_guard<std::mutex> lk(pipeline_mutex_);
    return pipeline_cmds_.size();
}

size_t RedisClient::LuaCacheSize() const
{
    std::lock_guard<std::mutex> lk(lua_mutex_);
    return lua_cache_.size();
}
int64_t RedisClient::NowMs() const
{
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now().time_since_epoch()
    ).count();
}


void RedisClient::DispatchLoop()
{
    while(true)
    {
        SubscribeMessage msg;

        {
            std::unique_lock<std::mutex> lk(
                message_mutex_);

            message_cv_.wait(
                lk,
                [this]()
                {
                    return
                        !running_ ||
                        !message_queue_.empty();
                });

            if(message_queue_.empty())
            {
                if(!running_)
                {
                    break;
                }

                continue;
            }

            msg =
                std::move(
                    message_queue_.front());

            message_queue_.pop();
        }

        SubscribeCallback cb;

        {
            std::shared_lock<std::shared_mutex> lk(
                sub_mutex_);

            auto it =
                sub_callbacks_.find(
                    msg.channel);

            if(it != sub_callbacks_.end())
            {
                cb = it->second;
            }
        }

        if(!cb)
        {
            continue;
        }

        try
        {
            cb(
                msg.channel,
                msg.payload);
        }
        catch(const std::exception& e)
        {
            SPDLOG_ERROR(
                "Redis callback exception channel={} error={}",
                msg.channel,
                e.what());
        }
        catch(...)
        {
            SPDLOG_ERROR(
                "Redis callback unknown exception channel={}",
                msg.channel);
        }
    }

    SPDLOG_INFO(
        "Redis DispatchLoop stopped");
}
