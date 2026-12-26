
# Game Gateway Design

## 1. 系统架构

### 1.1 系统定位

`game_gateway` 是基于 C++20、Muduo、bRPC、Redis、MySQL 和 Kafka 实现的游戏网关服务。

系统包含以下业务层：

- 网络接入层
- 会话连接管理层
- 消息异步调度层
- 网关路由层
- 游戏业务处理层
- 基础设施层
- 链路可观测层【TODO】

### 1.2 系统分层

| 层级 | 核心模块 | 主要组成 |
|---|---|---|
| 网络接入层 | Network | `Server`、`Connection`、`Codec` |
| 会话连接管理层 | Session | `Session`、`SessionManager`、`ConnState` |
| 消息异步调度层 | Message | `Dispatcher`、`MessageTask`、`MessageBus`、`WorkerQueue`、`ResponseQueue` |
| 网关路由层 | Gateway Routing | `GameServerRouter`、`GameServerNodeManager`、`GameServerClient` |
| 游戏业务处理层 | Game Business | `GameServerServiceImpl`、`GameHandlerRegistry`、`PlayerInfoHandler` |
| 基础设施层 | Infrastructure | Redis、MySQL、Kafka、bRPC、Prometheus、Logger、Config |
| 链路可观测层 | Observability | 【TODO】 |

### 1.3 核心消息链路

```text
                         Client
                            |
                            v
                    Network Access
                            |
                     TCP Connection
                            |
                            v
                         Codec
                            |
                     Packet Decode
                            |
                            v
                       Dispatcher
                            |
                       MessageBus
                            |
                       WorkerQueue
                            |
                            v
                     Business Handler
                            |
                  +---------+----------+
                  |                    |
                  v                    v
             SessionManager       GameServerRouter
                  |                    |
                  v                    v
                Redis             GameServerClient
                                       |
                                       v
                                    bRPC
                                       |
                                       v
                              GameServerService
                                       |
                                       v
                                Business Handler
                                       |
                                       v
                                  MySQL
                            |
                            v
                       RPC Callback
                            |
                            v
                      ResponseQueue
                            |
                            v
                       Muduo EventLoop
                            |
                            v
                          Client
```
该图为正常业务请求链路，不含 Kick、超时、校验失败分支。

## 2. 网络接入层

### 2.1 Server

**实现类：** `network::Server`

**源码：** `src/network/server.cpp`

**接口定义：**

| 接口 | 功能 |
|---|---|
| `Start()` | 启动网关服务 |
| `Stop()` | 停止网关服务 |
| `BeginShutdown()` | 开始服务关停 |
| `ShutdownReady()` | 查询关停条件 |
| `FinishShutdown()` | 完成服务关停 |
| `Running()` | 查询运行状态 |
| `OnConnection()` | TCP 连接事件处理 |
| `OnMessage()` | TCP 消息事件处理 |
| `OnWriteComplete()` | TCP 写完成事件处理 |
| `OnHighWaterMark()` | TCP 高水位事件处理 |
| `RegisterHandlers()` | 注册消息处理函数 |
| `AddConnection()` | 注册连接 |
| `RemoveConnection()` | 移除连接 |
| `FindConnection()` | 查询连接 |
| `BindSession()` | 绑定用户会话 |
| `UnbindSession()` | 解除用户会话绑定 |
| `RefreshHeartbeat()` | 刷新用户心跳 |
| `KickConnection()` | 执行连接踢除 |
| `SendResponse()` | 发送业务响应 |

**核心成员：**

| 成员 | 类型 | 定义 |
|---|---|---|
| `loop_` | `muduo::net::EventLoop*` | 网络事件循环 |
| `server_` | `muduo::net::TcpServer` | TCP 服务实例 |
| `dispatcher_` | `Dispatcher` | 消息分发器 |
| `kafka_producer_` | `KafkaProducer` | 网关共享 Kafka Producer |
| `connections_` | `unordered_map<string, shared_ptr<Connection>>` | 连接映射 |
| `uid_map_` | `unordered_map<uint64_t, weak_ptr<Connection>>` | UID 连接映射 |
| `rpc_pending_` | `atomic<uint64_t>` | GameServer RPC 异步回调计数 |
| `active_message_callbacks_` | `size_t` | 活跃消息回调数量 |
| `accepting_messages_` | `bool` | 消息回调接收状态 |
| `running_` | `atomic<bool>` | 服务运行状态 |
| `shutdown_started_` | `atomic<bool>` | 关停启动状态 |
| `shutdown_finished_` | `atomic<bool>` | 关停完成状态 |

**连接管理结构：**

```cpp
std::unordered_map<
    std::string,
    std::shared_ptr<Connection>
> connections_;

std::unordered_map<
    uint64_t,
    std::weak_ptr<Connection>
> uid_map_;
```

**同步机制：**

- `conn_mutex_`：连接映射读写保护。
- `message_gate_mutex_`：消息回调入口及活跃计数保护。
- `rpc_pending_`：异步 RPC 生命周期计数。
- `MessageCallbackGuard`：消息回调生命周期管理。

### 2.2 Connection

**实现类：** `network::Connection`

**源码：** `src/network/connection.cpp`

**职责：**

- TCP 连接封装。
- 协议解码。
- 用户 UID 绑定。
- `Session` 关联。
- 连接状态管理。
- 心跳活动时间维护。
- 异步发送队列管理。
- 连接关闭及生命周期控制。

**核心成员：**

| 成员 | 类型 | 定义 |
|---|---|---|
| `conn_` | `TcpConnectionPtr` | Muduo TCP 连接 |
| `dispatcher_` | `Dispatcher*` | 消息分发器 |
| `recv_buffer_` | `vector<char>` | 接收缓冲区 |
| `send_queue_` | `unique_ptr<AsyncSendQueue>` | 异步发送队列 |
| `last_active_ms_` | `atomic<int64_t>` | 最近活动时间 |
| `uid_` | `atomic<uint64_t>` | 用户 UID |
| `state_` | `atomic<ConnState>` | 连接状态 |
| `session_` | `shared_ptr<Session>` | 关联会话 |
| `session_mutex_` | `shared_mutex` | 会话指针同步 |
| `lifecycle_mutex_` | `mutex` | 连接生命周期同步 |

**接口定义：**

| 接口 | 功能 |
|---|---|
| `OnMessage()` | 接收并处理协议数据 |
| `SendPacket()` | 提交发送数据 |
| `IsHeartbeatTimeout()` | 心跳超时检查 |
| `RefreshActive()` | 更新最近活动时间 |
| `BindUid()` | 绑定 UID |
| `GetUid()` | 获取 UID |
| `AttachSession()` | 关联 Session |
| `GetSession()` | 获取 Session |
| `SetState()` | 设置连接状态 |
| `TrySetState()` | CAS 状态转换 |
| `GetState()` | 获取连接状态 |
| `IsAuthed()` | 查询认证状态 |
| `ForceClose()` | 强制关闭连接 |
| `Shutdown()` | 关闭连接发送队列 |
| `Close()` | 关闭 TCP 连接 |

### 2.3 Codec

**实现类：** `network::Codec`

**源码：**

- `include/network/codec.h`
- `src/network/codec.cpp`

**协议常量：**

| 字段 | 值 |
|---|---|
| `kMagic` | `0x12345678` |
| `kVersion` | `1` |
| `byte_order` | `big_endian` |

**PacketHeader：**

| 字段 | 类型 | 字节数 | 定义 |
|---|---|---:|---|
| `magic` | `uint32_t` | 4 | 协议魔数 |
| `version` | `uint16_t` | 2 | 协议版本 |
| `cmd` | `uint16_t` | 2 | 消息命令 |
| `seq` | `uint32_t` | 4 | 消息序列号 |
| `uid` | `uint32_t` | 4 | 用户 UID |
| `length` | `uint32_t` | 4 | Payload 长度 |
| `checksum` | `uint32_t` | 4 | Payload 校验值 |

**协议结构：**

```text
+----------+---------+-------+-------+-------+--------+----------+
| magic    | version | cmd   | seq   | uid   | length | checksum |
+----------+---------+-------+-------+-------+--------+----------+
|                         Payload                              |
+---------------------------------------------------------------+
```

**协议头长度：** 24 字节。

**接口定义：**

```cpp
class Codec {
public:
    static constexpr uint32_t kMagic = 0x12345678;
    static constexpr uint16_t kVersion = 1;

    static std::string Encode(
        uint16_t cmd,
        uint32_t seq,
        uint32_t uid,
        const std::string& payload);

    static bool Decode(
        std::vector<char>& buffer,
        PacketHeader& header,
        std::string& payload);

private:
    static uint32_t CalcChecksum(
        const std::string& payload);
};
```

### 2.4 命令定义

**源码：** `include/network/cmd.h`

| 命令 | 数值 | 定义 |
|---|---:|---|
| `CMD_HEARTBEAT_REQ` | 1 | 心跳请求 |
| `CMD_HEARTBEAT_RESP` | 2 | 心跳响应 |
| `CMD_LOGIN_REQ` | 1001 | 登录请求 |
| `CMD_LOGIN_RESP` | 1002 | 登录响应 |
| `CMD_RECONNECT_REQ` | 1003 | 重连请求 |
| `CMD_RECONNECT_RESP` | 1004 | 重连响应 |
| `CMD_KICK` | 1005 | 踢除通知 |
| `CMD_DUPLICATE_LOGIN` | 1006 | 顶号通知 |
| `CMD_GAME_FORWARD_REQ` | 2001 | 游戏业务转发请求 |
| `CMD_GAME_FORWARD_RESP` | 2002 | 游戏业务转发响应 |

### 2.5 AsyncSendQueue

**实现类：** `network::AsyncSendQueue`

**源码：**

- `include/network/async_send_queue.h`
- `src/network/async_send_queue.cpp`

**职责：**

- TCP 异步发送任务管理。
- 发送数据排队。
- 发送队列关闭。

**关联对象：**

- `Connection`
- `muduo::net::TcpConnection`

### 2.6 UDP 接入模块

**实现类：** `network::UdpServer`

**源码：**

- `include/network/udp/udp_server.h`
- `src/network/udp/udp_server.cpp`

**职责：**

- UDP 服务实例管理。
- UDP 数据报接收及处理。

## 3. 会话连接管理层

### 3.1 Session

**实现类：** `network::Session`

**源码：** `include/network/session.h`

**SessionState：**

| 状态 | 数值 | 定义 |
|---|---:|---|
| `OFFLINE` | 0 | 离线 |
| `ONLINE` | 1 | 在线 |
| `KICKING` | 2 | 踢除中 |
| `RECONNECTING` | 3 | 重连中 |
| `EXPIRED` | 4 | 已过期 |

**字段定义：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `uid` | `uint64_t` | 用户 UID |
| `jwt` | `string` | 用户认证 Token |
| `session_id` | `string` | Session 唯一标识 |
| `gateway_id` | `string` | 所属 Gateway 标识 |
| `game_server_id` | `string` | 固定 GameServer 归属 |
| `device_id` | `string` | 设备标识 |
| `client_ip` | `string` | 客户端 IP |
| `login_time` | `steady_clock::time_point` | 登录时间 |
| `last_active` | `steady_clock::time_point` | 最近活动时间 |
| `expire_time` | `steady_clock::time_point` | 过期时间字段 |
| `conn` | `weak_ptr<TcpConnection>` | TCP 连接弱引用 |
| `version` | `uint64_t` | Session 版本 |
| `state` | `atomic<SessionState>` | Session 状态 |
| `kick_reason` | `string` | 踢除原因 |
| `mutex` | `mutex` | Session 数据同步 |

**状态操作接口：**

| 接口 | 状态操作 |
|---|---|
| `Online()` | 设置 `ONLINE`，更新登录及活动时间 |
| `Offline()` | 设置 `OFFLINE`，清除连接引用 |
| `Reconnecting()` | 设置 `RECONNECTING` |
| `Kicking()` | 设置 `KICKING`，记录原因 |
| `Expired()` | 设置 `EXPIRED` |
| `IsOnline()` | 查询在线状态 |
| `IsOffline()` | 查询离线状态 |
| `IsExpired()` | 查询过期状态 |
| `Refresh()` | 更新活动时间 |
| `IncreaseVersion()` | 增加版本 |
| `IsTimeout()` | 检查活动超时 |

**Session 生命周期状态：**

```text
                 +----------+
                 | OFFLINE  |
                 +----------+
                      |
                      | Login
                      v
                 +----------+
                 |  ONLINE  |
                 +----------+
                   |   |   |
          Reconnect|   |   |Kick
                   |   |   v
                   |   | +----------+
                   |   | | KICKING  |
                   |   | +----------+
                   |   |
                   |   | Timeout
                   |   v
                   | +----------+
                   | | EXPIRED  |
                   | +----------+
                   |
                   v
             +-------------+
             | RECONNECTING|
             +-------------+
```

状态转换由 Session 成员函数、SessionManager 执行。

### 3.2 ConnState

**实现类：** `network::ConnState`

**源码：** `include/network/conn_state.h`

ConnState：TCP 连接状态；SessionState：用户会话状态。

| 状态 | 定义 |
|---|---|
| `CONNECTING` | TCP 建立中 |
| `CONNECTED` | TCP 已建立 |
| `AUTHED` | 登录成功 |
| `ACTIVE` | 正常活跃 |
| `RECONNECTING` | 重连恢复中 |
| `KICKED` | 被顶号 |
| `CLOSED` | 已关闭 |

**状态存储：**

```cpp
std::atomic<ConnState> state_{
    ConnState::CONNECTED
};
```

**状态操作：**

- `SetState()`：直接设置连接状态。
- `TrySetState()`：基于预期状态执行原子转换。
- `GetState()`：读取当前状态。

### 3.3 SessionManager

**实现类：** `network::SessionManager`

**源码：**

- `include/network/session_manager.h`
- `src/network/session_manager.cpp`

**实例管理：**

- 单例实例。
- 本地 Session 映射。
- Redis 持久化 Session。
- UID 级生命周期互斥锁。
- Redis Kick 订阅线程。
- Gateway Kick 回调。

**核心字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `sessions_` | `unordered_map<uint64_t, shared_ptr<Session>>` | 本地 Session 映射 |
| `mutex_` | `shared_mutex` | Session 映射同步 |
| `uid_mutexes_` | `unordered_map<uint64_t, weak_ptr<mutex>>` | UID 生命周期锁映射 |
| `uid_mutex_map_mutex_` | `mutex` | UID 锁映射同步 |
| `online_count_` | `atomic<uint64_t>` | 在线 Session 数量 |
| `redis_` | `RedisClient` | Redis 客户端 |
| `gateway_id_` | `string` | 当前 Gateway 标识 |
| `kick_cb_` | `KickCallback` | 连接踢除回调 |
| `subscriber_started_` | `atomic<bool>` | Kick 订阅启动状态 |

**接口定义：**

| 接口 | 功能 |
|---|---|
| `Instance()` | 获取单例 |
| `Login()` | 登录并创建 Session |
| `Reconnect()` | 重连并恢复 Session |
| `OnDisconnect()` | 处理连接断开 |
| `Tick()` | Session 超时检查 |
| `Kick()` | 踢除用户 |
| `FindByUid()` | 按 UID 查询 Session |
| `RunIfCurrentSession()` | 当前 Session 生命周期操作 |
| `IsCurrentSession()` | 校验当前 Session 所有权 |
| `HasSession()` | 查询 Session 是否存在 |
| `OnlineCount()` | 获取在线数量 |
| `RemoveSession()` | 删除本地 Session |
| `RefreshHeartbeat()` | 更新 Session 心跳 |
| `SetKickCallback()` | 注册踢除回调 |

### 3.4 登录流程

**入口：** `CMD_LOGIN_REQ`

**处理函数：** `LoginHandler::Login()`

**流程：**

```text
Client
  |
  v
CMD_LOGIN_REQ
  |
  v
LoginHandler::Login
  |
  +---- MySQL 参数化查询
  |
  +---- 数据库账号凭证验证
  |
  +---- RAND_bytes 生成 Token
  |
  v
SessionManager::Login
  |
  +---- UID 生命周期锁
  |
  +---- 连接资格检查
  |
  +---- 选择健康 GameServer
  |
  +---- Redis Session 查询
  |
  +---- 生成 session_id
  |
  +---- version = expected_version + 1
  |
  +---- Redis CAS 提交
  |
  +---- 更新本地 Session
  |
  +---- 旧连接踢除
  |
  +---- 跨 Gateway Kick 发布
  |
  v
Server::BindSession
  |
  v
CMD_LOGIN_RESP
```

**认证字段：**

- 客户端提交的 `user_id` 不作为认证依据。
- 数据库查询结果中的 `user_id` 作为认证 UID。
- 密码验证通过后生成新的随机 Token。
- Token 使用 32 字节随机数生成，十六进制编码长度为 64 字符。
- 登录成功后创建新的 `session_id`。
- 新 Session 保存 `game_server_id`。

**登录失败错误码：**

| 错误码 | 定义 |
|---:|---|
| 400 | 登录参数不完整 |
| 401 | 用户查询或密码验证失败 |
| 500 | Token 生成失败 |

### 3.5 重连流程

**入口：** `CMD_RECONNECT_REQ`

**处理函数：** `SessionManager::Reconnect()`

**流程：**

```text
Client
  |
  v
CMD_RECONNECT_REQ
  |
  v
SessionManager::Reconnect
  |
  +---- UID 生命周期锁
  |
  +---- 连接资格检查
  |
  +---- Redis Session 查询
  |
  +---- reconnectable 检查
  |
  +---- JWT 常量时间比较
  |
  +---- 原 GameServer 健康状态检查
  |
  +---- version 增加
  |
  +---- 重新生成 session_id
  |
  +---- 保留 game_server_id
  |
  +---- Redis CAS 提交
  |
  +---- 更新本地 Session
  |
  +---- 旧连接踢除
  |
  +---- 跨 Gateway Kick 发布
  |
  v
Server::BindSession
  |
  v
CMD_RECONNECT_RESP
```

**重连约束：**

- Redis Session 必须存在。
- Redis Session 必须处于可重连状态。
- 提交 Token 与持久化 Token 必须一致。
- 原 `game_server_id` 必须存在且健康。
- 重连不重新分配 GameServer。
- 重连生成新的 `session_id`。
- 重连递增 Session `version`。
- Redis 提交成功后更新本地 Session。

### 3.6 断线处理

**入口：** `SessionManager::OnDisconnect()`

**处理流程：**

```text
TCP Disconnect
      |
      v
OnDisconnect(uid, conn)
      |
      v
UID Lifecycle Lock
      |
      v
Find Local Session
      |
      v
Verify Current Connection
      |
      v
Load Redis Session
      |
      v
Verify Session ID / Version / Gateway
      |
      v
Build OFFLINE Candidate
      |
      v
Redis CAS Commit
      |
      v
Update Local Session
      |
      v
Clear Session Connection
```

**连接归属校验：**

- 断开连接必须匹配当前 Session 的连接对象。
- 旧连接断开事件不修改新连接对应的 Session。
- Redis Session 版本必须与本地 Session 版本一致。
- Redis Gateway 标识必须与当前 Gateway 一致。
- `game_server_id` 必须与本地 Session 一致。

### 3.7 心跳及超时处理

**心跳接口：**

- `Connection::RefreshActive()`
- `SessionManager::RefreshHeartbeat()`
- `Server::RefreshHeartbeat()`

**Session 超时参数：**

| 参数 | 当前值 |
|---|---:|
| Session 活动超时 | 60 秒 |

**Tick 流程：**

```text
Server Timer
    |
    v
SessionManager::Tick
    |
    v
Scan Local Sessions
    |
    v
Check ONLINE / Timeout
    |
    v
UID Lifecycle Lock
    |
    v
Reload Redis Session
    |
    v
Verify Version / Session ID / Gateway
    |
    v
Create EXPIRED Candidate
    |
    v
Redis CAS Commit
    |
    v
Update Local Session
    |
    v
Remove Local Session
    |
    v
Kick Connection
```

### 3.8 顶号及 Kick

**本地 Kick：**

```text
SessionManager::Kick
        |
        v
UID Lifecycle Lock
        |
        v
Load Redis Session
        |
        v
Verify Session Identity
        |
        v
Build KICKING Candidate
        |
        v
Redis CAS Commit
        |
        v
Update Local Session
        |
        v
KickCallback
        |
        v
Server::KickConnection
```

**Kick 回调定义：**

```cpp
using KickCallback = std::function<void(
    uint64_t,
    const muduo::net::TcpConnectionPtr&,
    const std::string&
)>;
```

**跨 Gateway Kick：**

- Redis Pub/Sub。
- 目标频道：`gateway_kick_<gateway_id>`。
- 消息格式：`uid|session_id|version`。
- 消息处理入口：`HandleKickMessage()`。
- Session 匹配入口：`OnKickMessage()`。

**消息字段：**

| 字段 | 定义 |
|---|---|
| `uid` | 用户 UID |
| `session_id` | 目标 Session 标识 |
| `version` | 目标 Session 版本 |

**远程 Kick 匹配条件：**

- UID 有效。
- `session_id` 非空。
- `version` 非零。
- 本地 Session 的 `session_id` 与消息一致。
- 本地 Session 的 `version` 与消息一致。
- Session 所属 Gateway 为当前 Gateway。

### 3.9 Redis Session 持久化

**实现组件：** `RedisClient`

**Session 数据字段：**

| 字段 | 定义 |
|---|---|
| `uid` | 用户 UID |
| `version` | Session 版本 |
| `online` | 在线标识 |
| `reconnectable` | 可重连标识 |
| `gateway` | Gateway 标识 |
| `game_server_id` | GameServer 归属 |
| `session_id` | Session 标识 |
| `jwt` | 认证 Token |
| `client_ip` | 客户端 IP |
| `login_time` | 登录时间 |
| `update_time` | 活动更新时间 |

**持久化接口：**

- `SaveSessionToRedis()`
- `LoadSessionFromRedis()`
- `RedisClient::CASSession()`
- `RedisClient::LoadSession()`
- `RedisClient::LoadSessionDetailed()`

**版本控制：**

```text
Candidate Version = Current Redis Version + 1
```

**CAS 提交条件：**

```text
Expected Redis Version = Candidate Version - 1
```

**提交结果确认：**

- CAS 提交成功：确认提交。
- CAS 提交失败：重新读取 Redis Session。
- 重新读取结果与候选 Session 的关键字段一致：确认候选版本已提交。
- Redis 结果不匹配：提交失败。

**可重连状态：**

| Session 状态 | Redis reconnectable |
|---|---|
| `ONLINE` | true |
| `OFFLINE` | true |
| `RECONNECTING` | true |
| `KICKING` | false |
| `EXPIRED` | false |

## 4. 消息异步调度层

### 4.1 Dispatcher

**实现类：** `network::Dispatcher`

**源码：**

- `include/network/dispatcher.h`
- `src/network/dispatcher.cpp`

**职责：**

- 命令处理函数注册。
- 消息命令查询。
- 消息任务创建。
- 消息任务提交。
- Worker 执行调度。
- 分发结果统计。
- 调度组件关停。

**核心字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `handlers_` | `unordered_map<uint16_t, MsgHandler>` | 命令处理函数映射 |
| `mutex_` | `shared_mutex` | Handler 映射同步 |
| `dispatch_count_` | `atomic<uint64_t>` | 分发计数 |
| `dispatch_fail_count_` | `atomic<uint64_t>` | 分发失败计数 |
| `bus_` | `MessageBus` | 消息总线 |

**DispatchResult：**

| 状态 | 定义 |
|---|---|
| `Accepted` | 任务已接受 |
| `InvalidConnection` | 连接无效 |
| `InvalidCommand` | 命令无效 |
| `QueueFull` | 队列已满 |
| `Stopping` | 调度组件正在停止 |
| `InternalError` | 内部错误 |

**接口定义：**

- `Register()`
- `Dispatch()`
- `DispatchDetailed()`
- `DispatchInline()`
- `ExecuteTask()`
- `Shutdown()`
- `HandlerCount()`
- `HasHandler()`
- `Clear()`
- `PendingTasks()`
- `ActiveWorkers()`

### 4.2 MessageTask

**实现结构：** `network::MessageTask`

**源码：** `include/network/message_task.h`

**字段定义：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `conn` | `TcpConnectionPtr` | TCP 连接 |
| `header` | `PacketHeader` | 协议头 |
| `payload` | `string` | 消息负载 |
| `handler` | `MessageTaskHandler` | 业务处理函数 |
| `enqueued_at` | `steady_clock::time_point` | 入队时间 |

**处理函数定义：**

```cpp
using MessageTaskHandler = std::function<void(
    const muduo::net::TcpConnectionPtr&,
    const PacketHeader&,
    const std::string&
)>;
```

### 4.3 MessageBus

**实现类：** `network::MessageBus`

**源码：**

- `include/network/message_bus.h`
- `src/network/message_bus.cpp`

**职责：**

- 消息任务发布。
- WorkerQueue 提交。
- 连接级任务调度。
- 任务接收及拒绝计数。
- 消息调度关停。

**核心字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `handler_` | `Handler` | 任务执行入口 |
| `workers_` | `WorkerQueue` | Worker 队列 |
| `stopping_` | `atomic<bool>` | 停止状态 |
| `accepted_` | `atomic<uint64_t>` | 接收任务计数 |
| `rejected_` | `atomic<uint64_t>` | 拒绝任务计数 |

**任务调度键：**

```cpp
const auto lane_key =
    std::hash<const void*>{}(task.conn.get());
```

**任务发布接口：**

- `Publish()`
- `PublishDetailed()`
- `Shutdown()`
- `Accepted()`
- `Rejected()`
- `Pending()`
- `Active()`

### 4.4 WorkerQueue

**实现类：** `network::WorkerQueue`

**源码：**

- `include/network/worker_queue.h`
- `src/network/worker_queue.cpp`

**职责：**

- 多 Worker 线程管理。
- Lane 队列管理。
- 任务提交。
- 队列容量管理。
- Worker 任务执行。
- 优雅关停。
- 立即关停。

**SubmitResult：**

| 状态 | 定义 |
|---|---|
| `Accepted` | 任务接收成功 |
| `InvalidTask` | 任务无效 |
| `QueueFull` | 待处理队列已满 |
| `Stopping` | 队列停止接收 |
| `InternalError` | 内部错误 |

**Lane 字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `mutex` | `mutex` | Lane 同步 |
| `cv` | `condition_variable` | Worker 唤醒条件 |
| `queue` | `deque<Task>` | 待执行任务队列 |
| `worker` | `thread` | Worker 线程 |
| `stopping` | `bool` | 停止状态 |
| `drain` | `bool` | 排空状态 |

**WorkerQueue 核心字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `max_pending_` | `size_t` | 最大待处理任务数 |
| `lanes_` | `vector<unique_ptr<Lane>>` | Lane 集合 |
| `next_lane_` | `atomic<size_t>` | Lane 选择游标 |
| `pending_` | `atomic<size_t>` | 待处理任务数 |
| `active_` | `atomic<size_t>` | 执行中任务数 |
| `shutdown_mutex_` | `mutex` | 关停同步 |
| `shutdown_complete_` | `bool` | 关停完成标识 |

**任务提交接口：**

```cpp
SubmitResult SubmitDetailed(Task task);

SubmitResult SubmitDetailed(
    std::size_t key,
    Task task
);
```

**关停接口：**

```cpp
bool Shutdown(bool drain = true);
```

| 参数 | 定义 |
|---|---|
| `drain = true` | 执行已接受的待处理任务后退出 |
| `drain = false` | 丢弃未执行任务，等待执行中任务退出 |

**队列指标接口：**

- `Pending()`
- `Active()`
- `Capacity()`
- `WorkerCount()`

### 4.5 ResponseQueue

**实现类：** `network::ResponseQueue`

**源码：**

- `include/network/response_queue.h`
- `src/network/response_queue.cpp`

**职责：**

- EventLoop 注册管理。
- EventLoop 响应回调投递。
- EventLoop 关停入口控制。
- 响应发送。
- 待处理回调计数。

**LoopState：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `mutex` | `mutex` | 状态同步 |
| `accepting` | `bool` | 回调接收状态 |
| `pending` | `size_t` | 当前待处理回调数量 |

**全局字段：**

| 字段 | 定义 |
|---|---|
| `g_registry_mutex` | EventLoop 注册表同步 |
| `g_loop_states` | EventLoop 状态映射 |
| `g_pending_callbacks` | 全局待处理回调数量 |

**接口定义：**

| 接口 | 功能 |
|---|---|
| `RegisterLoop()` | 注册 EventLoop |
| `StopAccepting()` | 关闭指定 EventLoop 回调入口 |
| `StopAcceptingAll()` | 关闭全部 EventLoop 回调入口 |
| `UnregisterLoop()` | 注销 EventLoop |
| `Post()` | 投递回调 |
| `Send()` | 投递 TCP 发送操作 |
| `Pending()` | 获取全局待处理回调数 |
| `Pending(loop)` | 获取指定 Loop 待处理回调数 |

**响应投递流程：**

```text
Worker Thread / RPC Callback
             |
             v
      ResponseQueue::Post
             |
             v
      Find EventLoop State
             |
             v
       Check Accepting
             |
             v
       Increment Pending
             |
             v
       queueInLoop()
             |
             v
        EventLoop
             |
             v
       Execute Callback
             |
             v
       Decrement Pending
```

**回调计数约束：**

- 投递前递增待处理计数。
- 回调执行结束后减少待处理计数。
- 投递异常时回滚待处理计数。
- EventLoop 注销时待处理回调数量为零。

## 5. 网关路由层

### 5.1 GameServerRouter

**实现类：** `game_server::GameServerRouter`

**源码：**

- `include/game_server/game_server_router.h`
- `src/game_server/game_server_router.cpp`

**职责：**

- 新 Session 节点选择。
- 重连节点解析。
- 业务转发节点解析。
- GameServer 配置节点查询。

**接口定义：**

| 接口 | 功能 |
|---|---|
| `Instance()` | 获取路由单例 |
| `SelectForNewSession()` | 选择新 Session 节点 |
| `ResolveForReconnect()` | 解析重连归属节点 |
| `ResolveForForward()` | 解析业务转发归属节点 |
| `HasConfiguredNode()` | 查询配置节点 |

**路由规则：**

| 请求类型 | 路由依据 |
|---|---|
| 新登录 | 健康节点集合 |
| 重连 | Session 持久化的 `game_server_id` |
| 业务转发 | Session 持久化的 `game_server_id` |

**新 Session 节点选择：**

- 节点必须启用。
- 节点必须已注册。
- 节点必须健康。
- 节点必须存在 `GameServerClient`。
- 节点按 ID 排序。
- 使用原子游标执行轮询选择。

### 5.2 GameServerNodeManager

**实现类：** `game_server::GameServerNodeManager`

**源码：**

- `include/game_server/game_server_node_manager.h`
- `src/game_server/game_server_node_manager.cpp`

**职责：**

- GameServer 节点配置加载。
- 节点注册。
- 节点心跳。
- 节点健康检查。
- 节点状态管理。
- 健康节点选择。
- 节点生命周期管理。

**Options：**

| 字段 | 类型 | 默认值 |
|---|---|---:|
| `rpc_timeout_ms` | `int` | 500 |
| `health_check_interval_ms` | `int` | 3000 |
| `heartbeat_timeout_ms` | `int` | 5000 |
| `registry_listen_port` | `int` | 9001 |
| `max_retry` | `int` | 0 |
| `gateway_id` | `string` | `gw-1` |

**NodeStatus：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `id` | `string` | GameServer ID |
| `endpoint` | `string` | RPC 地址 |
| `instance_id` | `string` | 实例标识 |
| `last_error` | `string` | 最近错误 |
| `enabled` | `bool` | 启用状态 |
| `registered` | `bool` | 注册状态 |
| `healthy` | `bool` | 健康状态 |
| `heartbeat_required` | `bool` | 心跳要求 |
| `last_check` | `steady_clock::time_point` | 最近健康检查时间 |
| `last_success` | `steady_clock::time_point` | 最近成功检查时间 |
| `last_heartbeat` | `steady_clock::time_point` | 最近心跳时间 |

**Node 内部字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `status` | `NodeStatus` | 节点状态 |
| `client` | `shared_ptr<GameServerClient>` | RPC 客户端 |
| `heartbeat_sequence` | `uint64_t` | 心跳序列号 |
| `generation` | `uint64_t` | 节点代次 |

**核心接口：**

- `LoadFromYaml()`
- `Start()`
- `Stop()`
- `RegisterNode()`
- `HeartbeatNode()`
- `SelectHealthyNode()`
- `FindNode()`
- `FindHealthyNode()`
- `IsHealthy()`
- `GetStatuses()`
- `options()`

**节点管理状态：**

```text
                  YAML Configuration
                          |
                          v
                    LoadFromYaml
                          |
                          v
                    Node Registry
                          |
                          v
                       Start
                          |
                          v
                   HealthCheckLoop
                          |
                          v
                    CheckNodesOnce
                          |
              +-----------+-----------+
              |                       |
              v                       v
         HealthCheck OK          HealthCheck Failed
              |                       |
              v                       v
          healthy=true           healthy=false
```

**静态节点：**

- YAML 节点加载后标记为已注册。
- 启用节点创建 `GameServerClient`。
- 禁用节点不创建 RPC 客户端。
- 健康状态由健康检查线程更新。

**动态节点注册：**

- 注册字段包括 `game_server_id`、`endpoint`、`instance_id`。
- 相同 ID 和 Endpoint 的重复注册具有幂等性。
- 已存在 ID 不接受不同 Endpoint。
- 心跳请求匹配已注册的实例和 Endpoint。

### 5.3 GameServerClient

**实现类：** `game_server::GameServerClient`

**源码：**

- `include/game_server/game_server_client.h`
- `src/game_server/game_server_client.cpp`

**职责：**

- bRPC Channel 创建。
- bRPC Channel 生命周期管理。
- GameServer 健康检查。
- GameServer 异步业务转发。
- Channel 失效处理。
- RPC 回调管理。

**核心字段：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `id_` | `string` | GameServer ID |
| `endpoint_` | `string` | GameServer Endpoint |
| `channel_mutex_` | `mutex` | Channel 同步 |
| `channel_` | `shared_ptr<brpc::Channel>` | bRPC Channel |

**接口定义：**

| 接口 | 功能 |
|---|---|
| `Init()` | 初始化 RPC Channel |
| `HealthCheck()` | 同步健康检查 |
| `ForwardAsync()` | 异步业务转发 |
| `id()` | 获取节点 ID |
| `endpoint()` | 获取节点地址 |
| `initialized()` | 查询 Channel 状态 |

**Channel 参数：**

| 参数 | 配置 |
|---|---|
| `protocol` | `baidu_std` |
| `timeout_ms` | `rpc_timeout_ms` |
| `max_retry` | 初始化配置中的重试参数 |

**异步调用生命周期：**

```text
ForwardAsync
     |
     v
Init Channel
     |
     v
Create ForwardCall
     |
     v
Set RPC Timeout
     |
     v
GameServerService_Stub::Forward
     |
     v
bRPC Async Call
     |
     v
ForwardCall::Run
     |
     v
Check Controller
     |
     +------ Failure ------> InvalidateChannel
     |
     v
Execute Callback
     |
     v
Release ForwardCall
```

## 6. 游戏业务处理层

### 6.1 GameServerServiceImpl

**实现类：** `gameserver::GameServerServiceImpl`

**源码：**

- `include/game_server/game_server_service.h`
- `src/game_server/game_server_service.cpp`

**职责：**

- GameServer RPC 服务实现。
- 健康检查 RPC。
- 业务转发 RPC。
- 请求字段校验。
- 业务 Handler 分发。

**接口：**

| RPC | 请求 | 响应 |
|---|---|---|
| `HealthCheck` | `HealthCheckRequest` | `HealthCheckResponse` |
| `Forward` | `ForwardRequest` | `ForwardResponse` |

**Forward 请求校验：**

| 字段 | 校验条件 |
|---|---|
| `uid` | 非零 |
| `session_id` | 非空 |
| `cmd` | 非零 |
| `gateway_id` | 非空 |

**Forward 处理流程：**

```text
ForwardRequest
      |
      v
Controller Validation
      |
      v
UID Validation
      |
      v
Session ID Validation
      |
      v
Command Validation
      |
      v
Gateway ID Validation
      |
      v
GameHandlerRegistry
      |
      v
Business Handler
      |
      v
ForwardResponse
```

### 6.2 GameHandlerRegistry

**实现类：** `gameserver::GameHandlerRegistry`

**源码：**

- `include/game_server/game_handler_registry.h`
- `src/game_server/game_handler_registry.cpp`

**职责：**

- 游戏业务命令注册。
- 命令与 Handler 映射。
- 业务 Handler 分发。
- Handler 异常转换。

**接口：**

- `Register()`
- `Dispatch()`

**注册约束：**

- Command 不为零。
- Handler 不为空。
- Command 不重复。

**业务返回结构：**

| 字段 | 类型 | 定义 |
|---|---|---|
| `code` | `int32_t` | 业务状态码 |
| `message` | `string` | 业务消息 |
| `payload` | `string` | 序列化业务响应 |

### 6.3 PlayerInfoHandler

**实现类：** `gameserver::PlayerInfoHandler`

**源码：**

- `include/game_server/handler/player_info_handler.h`
- `src/game_server/handler/player_info_handler.cpp`

**命令：**

| 命令 | 数值 | 定义 |
|---|---:|---|
| `CMD_GET_PLAYER_INFO` | 1 | 获取玩家资料 |

**请求结构：**

`PlayerInfoRequest`

| 字段 | 类型 | 定义 |
|---|---|---|
| `uid` | `uint64` | 玩家 UID |

**响应结构：**

`PlayerInfoResponse`

| 字段 | 类型 | 定义 |
|---|---|---|
| `uid` | `uint64` | 玩家 UID |
| `nickname` | `string` | 玩家昵称 |
| `level` | `uint32` | 玩家等级 |
| `experience` | `uint64` | 玩家经验 |
| `created_at` | `string` | 创建时间 |

**业务处理：**

- 校验业务命令。
- 解析 `PlayerInfoRequest`。
- 校验请求 UID 与认证 Session UID。
- 调用 MySQL 查询。
- 序列化 `PlayerInfoResponse`。

**错误码：**

| 错误码 | 定义 |
|---:|---|
| 0 | 成功 |
| 400 | 请求参数无效或 Protobuf 解析失败 |
| 403 | 请求 UID 与认证 Session UID 不一致 |
| 404 | 玩家资料不存在或命令不支持 |
| 500 | 数据库查询或响应序列化失败 |
| 503 | 数据库不可用 |

### 6.4 GameServer 注册服务

**实现类：** `gameserver::GatewayRegistryServiceImpl`

**源码：**

- `include/game_server/gateway_registry_service.h`
- `src/game_server/gateway_registry_service.cpp`

**RPC 接口：**

| RPC | 功能 |
|---|---|
| `RegisterGameServer` | GameServer 动态注册 |
| `Heartbeat` | GameServer 心跳上报 |

**注册处理：**

```text
RegisterGameServerRequest
           |
           v
GatewayRegistryServiceImpl
           |
           v
GameServerNodeManager::RegisterNode
           |
           v
RegisterGameServerResponse
```

**心跳处理：**

```text
GameServerHeartbeatRequest
           |
           v
GatewayRegistryServiceImpl
           |
           v
GameServerNodeManager::HeartbeatNode
           |
           v
GameServerHeartbeatResponse
```

## 7. Gateway 到 GameServer RPC 协议

### 7.1 ForwardRequest

**定义文件：** `proto/game_server.proto`

```protobuf
message ForwardRequest {
    uint64 uid = 1;
    string session_id = 2;
    uint32 cmd = 3;
    bytes payload = 4;
    string gateway_id = 5;
    string trace_id = 6;
}
```

| 字段 | 类型 | 定义 |
|---|---|---|
| `uid` | `uint64` | 用户 UID |
| `session_id` | `string` | Session 标识 |
| `cmd` | `uint32` | 游戏业务命令 |
| `payload` | `bytes` | 业务请求数据 |
| `gateway_id` | `string` | Gateway 标识 |
| `trace_id` | `string` | 链路标识字段 |

### 7.2 ForwardResponse

```protobuf
message ForwardResponse {
    int32 code = 1;
    string message = 2;
    bytes payload = 3;
    string game_server_id = 4;
}
```

| 字段 | 类型 | 定义 |
|---|---|---|
| `code` | `int32` | 业务状态码 |
| `message` | `string` | 响应消息 |
| `payload` | `bytes` | 业务响应数据 |
| `game_server_id` | `string` | GameServer 标识 |

### 7.3 HealthCheck 协议

**请求：**

```protobuf
message HealthCheckRequest {
    string gateway_id = 1;
}
```

**响应：**

```protobuf
message HealthCheckResponse {
    bool healthy = 1;
    string game_server_id = 2;
    string message = 3;
}
```

### 7.4 GameServer 注册协议

**注册请求：**

```protobuf
message RegisterGameServerRequest {
    string game_server_id = 1;
    string endpoint = 2;
    string instance_id = 3;
}
```

**注册响应：**

```protobuf
message RegisterGameServerResponse {
    bool accepted = 1;
    string message = 2;
}
```

### 7.5 GameServer 心跳协议

**请求：**

```protobuf
message GameServerHeartbeatRequest {
    string game_server_id = 1;
    string endpoint = 2;
    string instance_id = 3;
    uint64 sequence = 4;
}
```

**响应：**

```protobuf
message GameServerHeartbeatResponse {
    bool accepted = 1;
    string message = 2;
}
```

### 7.6 RPC 转发完整链路

```text
Client
  |
  v
Gateway TCP
  |
  v
CMD_GAME_FORWARD_REQ
  |
  v
Dispatcher
  |
  v
WorkerQueue
  |
  v
SessionManager
  |
  +---- Find Current Session
  |
  +---- Verify UID / Session
  |
  v
GameServerRouter::ResolveForForward
  |
  v
GameServerClient::ForwardAsync
  |
  v
bRPC Channel
  |
  v
GameServerServiceImpl::Forward
  |
  v
GameHandlerRegistry::Dispatch
  |
  v
PlayerInfoHandler
  |
  v
MySQL
  |
  v
ForwardResponse
  |
  v
ForwardCall::Run
  |
  v
ResponseQueue
  |
  v
Muduo EventLoop
  |
  v
CMD_GAME_FORWARD_RESP
  |
  v
Client
```

**RPC 归属约束：**

- 首次登录时确定 GameServer 归属。
- `Session::game_server_id` 保存归属节点。
- 业务转发依据 Session 归属节点。
- 重连依据 Redis 中的原始归属节点。
- 重连和业务转发不执行新节点分配。
- 归属节点必须处于健康状态。

## 8. 基础设施层

### 8.1 Redis

**实现组件：** `RedisClient`

**源码：**

- `include/middleware/redis/redis_client.h`
- `src/middleware/redis/redis_client.cpp`

**职责：**

- Redis 连接管理。
- Session 持久化。
- Session 查询。
- Session CAS 更新。
- Session TTL 管理。
- Redis Pub/Sub。
- 跨 Gateway Kick 消息订阅。

**Session 相关接口：**

- `Start()`
- `LoadSession()`
- `LoadSessionDetailed()`
- `CASSession()`
- `Publish()`

### 8.2 MySQL

**实现组件：** `MySQLPool`

**职责：**

- 数据库连接池。
- 用户账号查询。
- 用户凭证查询。
- 玩家资料初始化。
- 玩家资料查询。

**用户认证 SQL：**

```sql
SELECT user_id, password
FROM user
WHERE phone = ?
LIMIT 1;
```

**玩家资料初始化 SQL：**

```sql
INSERT INTO player_profiles (
    uid,
    nickname,
    level,
    experience
)
VALUES (?, ?, 1, 0)
ON DUPLICATE KEY UPDATE uid = VALUES(uid);
```

**玩家资料查询 SQL：**

```sql
SELECT
    uid,
    nickname,
    level,
    experience,
    DATE_FORMAT(
        created_at,
        '%Y-%m-%d %H:%i:%s'
    ) AS created_at
FROM player_profiles
WHERE uid = ?
LIMIT 1;
```

### 8.3 Kafka

**实现组件：** `KafkaProducer`

**源码：**

- `include/middleware/kafka/kafka_producer.h`
- `src/middleware/kafka/kafka_producer.cpp`

**职责：**

- Kafka Producer 管理。
- 消息发送。
- Gateway 级 Producer 生命周期管理。

**持有关系：**

```text
Server
  |
  v
KafkaProducer
  |
  v
LoginHandler
```

`Server` 持有共享 `KafkaProducer`，`LoginHandler` 持有引用。

### 8.4 bRPC

**实现组件：** `BrpcClient`

**源码：**

- `include/middleware/brpc/brpc_client.h`
- `src/middleware/brpc/brpc_client.cpp`

**职责：**

- bRPC 客户端封装。

GameServer RPC 业务连接由 `GameServerClient` 管理。

### 8.5 Prometheus

**实现组件：** `monitor::PrometheusMetrics`

**源码：**

- `include/middleware/monitor/prometheus.h`
- `src/middleware/monitor/prometheus.cpp`
- `src/metrics_server.cpp`

**指标分类：**

| 分类 | 指标内容 |
|---|---|
| 连接指标 | 当前连接数 |
| 数据包指标 | 收发数据包数量 |
| 流量指标 | 收发字节数 |
| 会话指标 | 登录、重连、断线、顶号、踢除、心跳超时 |
| Worker 指标 | 活跃 Worker、待处理任务 |
| MessageBus 指标 | 接收任务、拒绝任务 |
| Dispatcher 指标 | 分发成功、分发失败 |
| ResponseQueue 指标 | 待处理回调、响应队列等待时间 |
| Redis 指标 | Redis 操作耗时 |
| MySQL 指标 | MySQL 查询耗时 |

**指标接口：**

- `IncConnection()`
- `DecConnection()`
- `IncRecvPackets()`
- `IncSendPackets()`
- `IncRecvBytes()`
- `IncSendBytes()`
- `IncLogin()`
- `IncReconnect()`
- `IncDisconnect()`
- `IncHeartbeatTimeout()`
- `IncKick()`
- `IncDuplicateLogin()`
- `ObserveRedisOperation()`
- `ObserveMySQLQuery()`
- `ObserveResponseQueueWait()`

**Metrics 服务：**

- 独立 Metrics HTTP 服务。
- Prometheus 文本格式指标暴露。
- 指标监听端口由部署配置确定。

### 8.6 Logger

**实现组件：** `common::Logger`

**源码：**

- `include/common/logger.h`
- `src/common/logger.cpp`

**职责：**

- 日志初始化。
- 日志等级配置。
- 控制台输出。
- 文件输出。
- 文件轮转。

### 8.7 Config

**实现组件：**

- `Config`
- `ConfigManager`
- `common::Config`

**源码：**

- `include/config/config.h`
- `src/config/config.cpp`
- `include/common/config_manager.h`
- `src/common/config_manager.cpp`
- `include/common/config.h`
- `src/common/config.cpp`

**配置职责：**

- YAML 配置读取。
- Gateway 配置管理。
- 网络配置管理。
- 数据库配置管理。
- Redis 配置管理。
- Kafka 配置管理。
- 日志配置管理。
- GameServer 节点配置管理。

### 8.8 TokenBucket

**实现组件：** `middleware::TokenBucket`

**源码：**

- `include/middleware/limiter/token_bucket.h`
- `src/middleware/limiter/token_bucket.cpp`

**职责：**

- 令牌桶状态管理。
- 令牌获取。
- 令牌补充。

### 8.9 CircuitBreaker

**实现组件：** `middleware::CircuitBreaker`

**源码：**

- `include/middleware/breaker/circuit_breaker.h`
- `src/middleware/breaker/circuit_breaker.cpp`

**职责：**

- 断路器状态管理。
- 请求失败计数。
- 熔断阈值管理。
- 熔断时间管理。

### 8.10 MemoryPool

**实现组件：** `MemoryPool`

**源码：**

- `include/memory/memory_pool.h`
- `src/memory/memory_pool.cpp`

**职责：**

- 内存池管理。
- 内存分配。
- 内存释放。

### 8.11 Coroutine

**组件：**

- `CoroutineScheduler`
- `ThreadPool`
- `AdvancedScheduler`
- `Task`

**源码目录：**

- `include/coroutine/`
- `src/coroutine/`
- `include/coroutine_cpp20/`
- `src/coroutine_cpp20/`

**职责：**

- 协程调度。
- 线程池管理。
- C++20 协程任务管理。

### 8.12 Trace

**实现组件：**

- `Trace`
- `RequestContext`
- `ContextHolder`

**源码：**

- `include/common/trace.h`
- `include/common/request_context.h`
- `include/common/context_holder.h`
- `src/common/trace.cpp`
- `src/common/context_holder.cpp`

**链路可观测层：**【TODO】

## 9. 配置定义

**配置文件：** `config/dev.yaml`

### 9.1 JWT 配置

```yaml
jwt:
  secret: "dev_secret_key_change_me"
```

| 字段 | 定义 |
|---|---|
| `secret` | JWT 配置密钥 |

### 9.2 网络配置

```yaml
network:
  port: 8080
  byte_order: "big_endian"
```

| 字段 | 定义 |
|---|---|
| `port` | TCP 网关监听端口 |
| `byte_order` | 协议字节序 |

### 9.3 MySQL 配置

```yaml
mysql:
  host: deploy_mysql
  port: 3306
  user: root
  password: secret
  db: game_gateway
  pool_size: 8
```

| 字段 | 定义 |
|---|---|
| `host` | MySQL 地址 |
| `port` | MySQL 端口 |
| `user` | 数据库用户名 |
| `password` | 数据库密码 |
| `db` | 数据库名称 |
| `pool_size` | 连接池大小 |

### 9.4 Redis 配置

```yaml
redis:
  host: deploy_redis
  port: 6379
  session_ttl: 3600
```

| 字段 | 定义 |
|---|---|
| `host` | Redis 地址 |
| `port` | Redis 端口 |
| `session_ttl` | Session TTL，单位秒 |

### 9.5 Kafka 配置

```yaml
kafka:
  bootstrap_servers: "deploy_kafka:9092"
  topic: "game_events"
```

| 字段 | 定义 |
|---|---|
| `bootstrap_servers` | Kafka Broker 地址 |
| `topic` | Kafka Topic |

### 9.6 Gateway 配置

```yaml
gateway:
  gateway_id: "gw-1"
```

| 字段 | 定义 |
|---|---|
| `gateway_id` | Gateway 唯一标识 |

### 9.7 限流配置

```yaml
rate_limit: 1000
```

| 字段 | 定义 |
|---|---|
| `rate_limit` | 限流配置 |

### 9.8 断路器配置

```yaml
breaker_threshold: 5
breaker_window: 10000
breaker_open: 5000
```

| 字段 | 定义 |
|---|---|
| `breaker_threshold` | 熔断阈值 |
| `breaker_window` | 统计窗口 |
| `breaker_open` | 熔断持续时间 |

### 9.9 日志配置

```yaml
log:
  level: info
  file: "/app/logs/gateway.log"
  max_size: 10485760
  max_files: 5
  console: true
```

| 字段 | 定义 |
|---|---|
| `level` | 日志等级 |
| `file` | 日志文件路径 |
| `max_size` | 单个日志文件最大字节数 |
| `max_files` | 日志文件保留数量 |
| `console` | 控制台输出开关 |

### 9.10 GameServer 配置

```yaml
game_servers:
  rpc_timeout_ms: 500
  health_check_interval_ms: 3000
  heartbeat_timeout_ms: 5000
  registry_listen_port: 9001
  max_retry: 0
  nodes:
    - id: "gs-1"
      endpoint: "game_server:9000"
      enabled: true
    - id: "gs-2"
      endpoint: "127.0.0.1:9002"
      enabled: false
```

| 字段 | 定义 |
|---|---|
| `rpc_timeout_ms` | RPC 超时时间 |
| `health_check_interval_ms` | 健康检查间隔 |
| `heartbeat_timeout_ms` | 心跳超时时间 |
| `registry_listen_port` | 注册服务监听端口 |
| `max_retry` | RPC 最大重试次数 |
| `nodes[].id` | GameServer ID |
| `nodes[].endpoint` | GameServer RPC 地址 |
| `nodes[].enabled` | 节点启用状态 |

## 10. 服务生命周期

### 10.1 Gateway 启动

**入口：** `src/main.cpp`

```text
Process Start
     |
     v
Load Configuration
     |
     v
Initialize Logger
     |
     v
Initialize Infrastructure
     |
     v
Initialize SessionManager
     |
     v
Initialize GameServerNodeManager
     |
     v
Start Health Check Thread
     |
     v
Create Muduo EventLoop
     |
     v
Create Server
     |
     v
Register Message Handlers
     |
     v
Register ResponseQueue EventLoop
     |
     v
Start TCP Server
     |
     v
Start Metrics Server
     |
     v
EventLoop Running
```

### 10.2 Gateway 关停

**入口：** `Server::BeginShutdown()`

```text
Shutdown Signal
      |
      v
BeginShutdown
      |
      v
Stop New Message Acceptance
      |
      v
Drain Message Callbacks
      |
      v
Shutdown Dispatcher
      |
      v
Stop ResponseQueue Acceptance
      |
      v
Drain RPC Callbacks
      |
      v
Drain ResponseQueue
      |
      v
FinishShutdown
      |
      v
Unregister EventLoop
      |
      v
Release Network Resources
```

### 10.3 异步生命周期计数

| 计数 | 所属模块 | 定义 |
|---|---|---|
| `active_message_callbacks_` | `Server` | 活跃消息回调 |
| `rpc_pending_` | `Server` | 未完成 GameServer RPC |
| `pending_` | `WorkerQueue` | 待处理任务 |
| `active_` | `WorkerQueue` | 执行中任务 |
| `g_pending_callbacks` | `ResponseQueue` | 全局待处理响应回调 |
| `LoopState::pending` | `ResponseQueue` | 单个 EventLoop 待处理回调 |

## 11. 数据与状态同步

### 11.1 同步对象

| 同步对象 | 同步方式 | 保护范围 |
|---|---|---|
| Session 映射 | `shared_mutex` | `sessions_` |
| UID 生命周期 | `mutex` | 单 UID Session 操作 |
| Session 字段 | `mutex` | Session 内部字段 |
| Connection Session | `shared_mutex` | `session_` |
| Connection 生命周期 | `mutex` | UID、Session、连接状态复合操作 |
| Connection 映射 | `shared_mutex` | `connections_`、`uid_map_` |
| Dispatcher Handler | `shared_mutex` | `handlers_` |
| Worker Lane | `mutex` | Lane 任务队列 |
| Worker 关停 | `mutex` | WorkerQueue 关停状态 |
| ResponseQueue LoopState | `mutex` | EventLoop 投递状态 |
| GameServer 节点 | `mutex` | `nodes_` |
| GameServer Channel | `mutex` | `channel_` |

### 11.2 Session 持久化版本

```text
Redis Version = N
      |
      v
Create Candidate
      |
      v
Candidate Version = N + 1
      |
      v
CAS(N, Candidate)
      |
      +------ Success ------> Commit
      |
      +------ Failure ------> Reload Redis
                                  |
                                  v
                         Verify Candidate Identity
                                  |
                           +------+------+
                           |             |
                         Match        Mismatch
                           |             |
                           v             v
                        Commit         Reject
```

### 11.3 Session 所有权

**当前 Session 判断条件：**

- UID 对应本地 Session 存在。
- Session 对象指针一致。
- Session 关联 TCP 连接一致。
- Redis 持久化身份与本地身份一致时执行持久化生命周期操作。

**相关接口：**

- `SessionManager::RunIfCurrentSession()`
- `SessionManager::IsCurrentSession()`
- `Server::BindSession()`
- `Server::BindSessionImpl()`

### 11.4 连接生命周期与异步响应

```text
Connection
    |
    v
MessageTask Accepted
    |
    v
Worker Execution
    |
    v
Session Ownership Check
    |
    v
Business Processing
    |
    v
Response Callback
    |
    v
RunIfCurrentSession
    |
    v
ResponseQueue::Post
    |
    v
EventLoop
```

## 12. 链路可观测层

【TODO】

