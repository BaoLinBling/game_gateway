# Game Gateway 详细设计

## 1. 系统范围

Game Gateway 是基于 C++20 的 TCP 游戏接入服务。它接收客户端长连接，解析自定义二进制协议，维护已认证 Session，将业务请求放入异步任务队列，并通过 bRPC / Protocol Buffers 将指定命令转发给独立 GameServer 进程。

项目由 Gateway 和独立 GameServer 进程组成，并集成 Redis Session 存储、MySQL 玩家资料访问、Kafka Producer 和 Prometheus 指标服务。固定尺寸内存池是独立组件，不在 Gateway 主请求链路中。

## 2. 运行拓扑

```text
Game Client -- TCP :8080 --> Game Gateway
                                  |
                   +--------------+----------------+
                   |                              |
             Redis Session                  bRPC Registry :9001
                   |                              |
                   |                         GameServer
                   |                         bRPC :9000
                   |                              |
                   +------------------------- MySQL

Gateway Metrics :9090/metrics --> Prometheus UI :9091
Gateway runtime services: Redis / MySQL / Kafka
Compose Kafka dependency: ZooKeeper (Gateway business code does not connect to ZooKeeper)
```

| 端点 | 进程 / 服务 | 用途 |
|---|---|---|
| `8080` | Gateway | 客户端 TCP 二进制协议 |
| `9090` | Gateway | Prometheus 文本指标，路径 `/metrics` |
| `9001` | Gateway | bRPC 注册服务，GameServer 注册和心跳入口 |
| `9000` | GameServer | bRPC 业务服务 |
| `9091` | Prometheus 容器映射端口 | Web UI / HTTP API |

Compose 网络内通过服务 DNS 名称访问依赖。容器内的 `127.0.0.1` 只指向当前容器，不能用它访问其他容器。ZooKeeper 仅是当前 Compose 中 Kafka 部署所需的服务；Gateway 业务代码不直接连接 ZooKeeper，Compose 编排依赖不等于 Gateway 业务依赖。

## 3. 启动与生命周期

Gateway 入口位于 `src/main.cpp`，主要启动顺序如下：

1. 加载 `/app/config/dev.yaml` 中的应用配置。
2. 加载日志配置并初始化日志系统。
3. 加载 GameServer 静态节点配置。
4. 启动 bRPC Registry Server，监听 `game_servers.registry_listen_port`（当前配置为 `9001`）。
5. Registry 开始监听后启动 `GameServerNodeManager` 健康检查线程。
6. 创建 Gateway 网络服务，监听客户端 TCP `8080`。
7. 创建独立的 Muduo EventLoop 和 Metrics TCP 服务，监听 `9090`。
8. 运行 Gateway 主 EventLoop。

Gateway 配置路径当前固定为容器内 `/app/config/dev.yaml`，Compose 将仓库配置目录挂载到该路径。GameServer 同样从该路径加载公共配置，并通过启动参数接收监听端口、节点 ID、对外 Endpoint 和 Registry Endpoint。

## 4. 网络协议与解码

### 4.1 数据帧格式

`network::PacketHeader` 定义于 `include/network/codec.h`，使用 `#pragma pack(1)`，总长度为 24 字节。多字节字段使用网络字节序。

| 字段 | 长度 | 说明 |
|---|---:|---|
| `magic` | 4 字节 | 固定值 `0x12345678` |
| `version` | 2 字节 | 当前版本 `1` |
| `cmd` | 2 字节 | Gateway 命令字 |
| `seq` | 4 字节 | 请求序列号 |
| `uid` | 4 字节 | 数据帧 UID 字段，不作为认证凭据 |
| `length` | 4 字节 | 数据帧总长度，包含 24 字节包头 |
| `checksum` | 4 字节 | Payload 每字节累加和 |

`Codec::Encode` 负责填充包头并追加 Payload。`Codec::Decode` 在缓冲区不足一个完整包头或完整数据帧时返回等待状态；完整帧到达后检查 magic、version、length 和 checksum，再提取 Payload 并从缓冲区移除该帧。当前只接受协议版本 `1`，不支持的版本会被拒绝，不做降级解析。当前最大数据帧长度为 64 KiB。

**边界与风险**

- checksum 是简单加和校验，只用于发现部分传输错误，不具备抗篡改能力。攻击者可以修改 Payload 后重新计算该值；若要提供消息防篡改能力，需要基于共享密钥使用 HMAC/MAC，并覆盖需要保护的协议头字段和 Payload。
- 客户端包头中的 UID 不可信。登录后业务身份必须来自 Gateway 当前持有的 Session。
- `Connection` 接收缓冲区另有 4 MiB 上限，防止持续输入导致缓冲区无限增长。
- 当前协议不是 TLS；传输加密和强完整性校验不由该包头提供。

### 4.2 命令处理

`Connection` 从 Muduo Buffer 读取字节并追加到连接级接收缓冲区，循环调用 `Codec::Decode` 处理已完整到达的数据帧。每个完整帧交由 `Dispatcher::DispatchDetailed` 查找命令处理器并提交任务。

Dispatcher 使用共享互斥量保护 Handler 表：注册和清理使用独占锁，查找使用共享锁。查找完成后复制 Handler，再释放表锁并提交任务，避免在执行用户回调期间持有 Handler 表锁。

无效命令、无效连接、队列满、Dispatcher 关停和内部提交失败分别映射为不同的 `DispatchResult`，不会都被折叠成一个布尔失败。

## 5. Session 与连接管理

### 5.1 ConnState 与 Session

`ConnState` 表示 TCP 连接侧状态：

| 状态 | 含义 |
|---|---|
| `CONNECTING` | TCP 建立中 |
| `CONNECTED` | TCP 已建立 |
| `AUTHED` | 登录成功 |
| `ACTIVE` | 正常活跃 |
| `RECONNECTING` | 重连恢复中 |
| `KICKED` | 被置换下线 |
| `CLOSED` | 已关闭 |

`Session` 保存用户身份和业务会话状态，包括 UID、JWT、Session ID、版本号、Gateway ID、GameServer ID、连接弱引用、客户端地址、登录及活跃时间等。连接状态与 Session 状态分开维护，避免将 TCP 连接是否存在等同于用户是否在线。

Session 生命周期状态：

| 状态 | 含义 |
|---|---|
| `OFFLINE` | 已离线，仍可能处于重连有效期 |
| `ONLINE` | 当前在线 |
| `KICKING` | 正在撤销或置换 |
| `RECONNECTING` | 正在恢复连接 |
| `EXPIRED` | 已过期或被撤销，不允许重连 |

`SessionManager` 是单例，提供登录、重连、断连、Kick、查询、心跳刷新和 Session 所有权检查接口。在线 Session 存放于 `sessions_`，由 `std::shared_mutex` 保护；`online_count_` 使用原子计数。Session 活跃超时阈值为 60 秒，Gateway 每 5 秒调用一次 `SessionManager::Tick()` 检查超时 Session。心跳刷新只更新本地活跃时间，不为每次心跳写 Redis。

### 5.2 UID 并发控制

Session 生命周期操作按 UID 串行化。`GetUidMutex(uid)` 返回对应 UID 的互斥量，`uid_mutexes_` 保存弱引用；锁对象不再被使用后可回收过期条目，避免 UID 锁表无限增长。

同一 UID 的登录、重连、断连、超时处理和 Kick 需要遵循同一生命周期锁，避免并发请求交错修改持久化状态。Session Map 的共享互斥量只保护容器读写，不替代 UID 生命周期锁。涉及多个锁的路径必须保持统一的获取顺序；不得在持有 Session Map 锁时反向等待 UID 生命周期锁。

**设计取舍**：使用 UID 级锁而不是一把全局生命周期锁，避免不同 UID 的登录和断连互相阻塞；Session Map 仍用共享锁保护查找和替换。

### 5.3 登录与重复登录

登录流程：

1. 校验 UID、JWT、TCP 连接和连接当前是否仍可接受业务操作。
2. 获取该 UID 的生命周期锁。
3. 为新 Session 选择一个健康 GameServer。
4. 读取 Redis 当前 Session，取得预期版本；不存在时以版本 `0` 为起点。
5. 生成新的 Session ID，构造包含 Gateway ID 和 GameServer ID 的候选 Session。
6. 先通过 Redis 版本化 CAS 提交新 Session。
7. CAS 确认成功后，替换本地 `sessions_[uid]`。
8. 锁外通知旧连接 Kick；如果旧 Session 属于其他 Gateway，则发布带 Session ID 和版本号的跨 Gateway Kick 消息。

Redis 是持久化状态的权威来源。本地 Session 只有在 Redis 提交确认后才发布，避免 Redis 写入失败时本地已经把旧会话替换掉。

异地登录置换时，Kick 消息包含目标 Gateway、旧 Session ID 和旧版本。接收端必须再次核对 Session 身份，避免延迟到达的旧 Kick 误伤后续登录创建的新 Session。

### 5.4 重连

重连不创建新的 GameServer 归属，而是从 Redis 读取原 Session：

1. 按 UID 获取生命周期锁，并检查当前连接是否仍有效。
2. 从 Redis 读取持久化 Session，检查记录存在、UID 匹配、JWT 非空且 `reconnectable=true`。
3. 检查持久化 `game_server_id` 非空，并且对应节点当前可用。
4. 对 JWT 做等长逐字节比较，避免普通字符串比较在首次差异处提前退出。
5. 基于旧版本创建候选 Session，版本加一并生成新的 Session ID。
6. Redis CAS 提交候选 Session，成功后替换本地 Session。
7. 置换本地旧连接，并向原 Gateway 发布带旧 Session 身份的 Kick 消息。

新 Session ID 用于隔离延迟到达的 Kick 消息。

### 5.5 断连、Kick 与过期

断连处理必须带上触发事件的具体 TCP 连接。假设连接 A 被连接 B 替换后才收到 A 的断连回调，`OnDisconnect(uid, A)` 会检查 A 是否仍是当前 Session 的连接；若不是，不得删除 B 对应的 Session。

`RunIfCurrentSession` 在 UID 生命周期锁下检查 UID、Session 对象和 TCP 连接是否仍匹配，并在该保护范围内执行连接侧操作。`IsCurrentSession` 用于回调侧进行当前归属快照校验。

Kick 和过期流程先构造新的持久化状态并提交 CAS，提交成功后再更新本地 Session、关闭连接或移除 Map 项。

## 6. Redis Session 持久化

### 6.1 持久化字段

Redis Hash 保存 UID、version、online、reconnectable、gateway_id、game_server_id、session_id、token、client_ip 和时间戳等字段。该记录用于重连认证、Session 归属校验和 GameServer 路由恢复。

### 6.2 CAS 与 TTL

`SaveSessionToRedis` 使用 `CASSession(uid, version - 1, data)`，要求 Redis 当前版本严格等于候选版本的前一版本。状态转换和 TTL 更新在 Redis Lua 脚本中完成。

| 状态 | TTL | 重连资格 |
|---|---|---|
| `ONLINE` | `PERSIST`，不自动过期 | 记录有效且 `reconnectable=1` 时可按原身份恢复 |
| `OFFLINE` | `redis.session_ttl` | TTL 内且 `reconnectable=1` 时可重连 |
| `KICKING` / `EXPIRED` | 有限 TTL 墓碑 | `reconnectable=0`，拒绝重连 |

Redis 请求可能在服务端执行成功后发生网络超时。不能直接重试或回滚，因为第一次 CAS 可能已经提交。当前实现重新读取记录，比较版本、Session ID、JWT、Gateway ID、GameServer ID、在线状态和更新时间；只有记录与本次候选状态完全一致，才确认提交成功。

缺少 `reconnectable` 的旧 Hash 按不可重连处理；缺少 `game_server_id` 的记录不能恢复路由，采用 fail-closed 策略。协议版本不受支持、必要字段缺失或旧 Redis 记录不完整时，服务端拒绝继续处理，不猜测默认值。该策略的代价是部分原本合法的重连、旧版本客户端请求或历史 Session 记录也可能被拒绝；升级时需要明确兼容窗口，并在发布前检查和迁移旧数据。

### 6.3 孤立 ONLINE 记录

**当前局限：** `ONLINE` 使用 `PERSIST`。Gateway 异常退出（例如进程被强制终止或主机掉电）时，正常断连清理流程不会执行，Redis 记录不会自动过期，可能留下长期 ONLINE 记录。当前没有 Gateway Lease、租约续期或孤立 Session 自动 GC。

不能直接给 ONLINE 记录设置固定 TTL，否则正常在线但暂时没有业务请求的玩家也可能被误删。后续需要引入 Gateway 实例级租约，定期续期；GC 只有在确认租约过期后，才能通过 CAS 检查 Gateway 实例 ID、Session ID 和版本等归属字段，再清理仍属于该实例的记录。租约宽限期和网络分区处理也需要明确。

## 7. 异步任务调度

### 7.1 任务流水线

```text
Muduo IO
   |
   v
Codec / Dispatcher
   |
   v
MessageTask
   |
   v
MessageBus
   |
   v
WorkerQueue Lanes
   |
   v
Business Handler
   |
   v
ResponseQueue
   |
   v
Connection EventLoop
   |
   v
TCP Send
```

`MessageTask` 保存连接引用、包头、Payload、Handler 和入队时间。Dispatcher 在 IO 线程完成协议解析及 Handler 查找后，将任务交给 MessageBus。WorkerQueue 执行业务回调，并记录队列等待时间及 Handler 执行耗时。

### 7.2 MessageBus 与 WorkerQueue

MessageBus 对任务做基本校验，并以连接对象地址的哈希值作为 Lane Key。相同连接的任务映射到同一 Lane，其他连接可分布到不同 Lane。WorkerQueue 提供两种提交方式：轮询选择 Lane，或由调用方提供 Key 选择 Lane。Dispatcher 默认使用 `std::thread::hardware_concurrency()` 个 Worker（至少一个），默认 `max_pending` 为 `65536`；实际值由构造参数控制。

WorkerQueue 每个 Lane 包含互斥量、条件变量、任务队列和工作线程。全局 `pending_` 使用原子 CAS 预留容量，`max_pending_` 限制已接收但尚未开始执行的任务数。任务出队后 pending 递减，active 增加。

提交结果区分：

| 结果 | 含义 |
|---|---|
| `Accepted` | 任务已入队 |
| `InvalidTask` | 任务或回调无效 |
| `QueueFull` | pending 已达到容量上限 |
| `Stopping` | 队列正在关停或已停止 |
| `InternalError` | 入队过程发生内部错误 |

**设计取舍**：有界队列在过载时拒绝新任务，而不是无限积压。无限队列会把短时流量峰值转化为持续内存占用和不断增长的排队延迟。容量限制并不等于自动背压；调用方仍需根据拒绝结果决定记录、响应或关闭连接。

### 7.3 Lane 与任务顺序

MessageBus 使用连接指针哈希作为 Lane Key，目的是让同一连接的任务落入同一队列，减少同连接业务并发执行造成的顺序竞争。该策略不提供跨连接顺序，也不保证业务回调完成顺序与网络包到达顺序完全等价；业务 Handler 仍需处理异步 RPC 返回顺序。

### 7.4 ResponseQueue

Worker 线程和 bRPC 回调线程不直接操作连接 Socket。`ResponseQueue` 维护已注册 Muduo EventLoop 的状态，`Post(loop, callback)` 只接受仍处于接收状态的 Loop，并通过 `queueInLoop` 将回调投递到所属 IO 线程。

每个 Loop 维护 pending 计数，全局维护所有 Loop 的待处理回调总数。回调执行或投递失败时通过计数保护逻辑递减 pending，避免重复递减。`Send` 在目标 Loop 检查连接仍然有效后调用 Muduo `send`。

**设计取舍**：不让 Worker 线程直接发送数据，是为了遵守连接所属 EventLoop 的线程归属；同时将业务执行和 Socket 写操作隔离，避免业务线程直接竞争网络层状态。

### 7.5 关停与任务排空

Gateway 关停时先停止接收新的应用消息，再等待活跃消息回调、WorkerQueue pending、active Worker 和 RPC pending 清零。随后关闭 ResponseQueue 的新投递入口，并等待已经排队的响应回调全部执行，最后关闭连接和 EventLoop。

**已知竞态风险：** 当前 bRPC 回调中的 `rpc_pending_` 递减发生在响应投递尝试之前。关闭线程可能观察到 `rpc_pending_ == 0`，先关闭 ResponseQueue 的新投递入口，而尚未完成的 bRPC 回调随后才调用 `ResponseQueue::Post()`，导致响应投递被拒绝。当前排空流程尚未消除这一窗口；应将 RPC 完成计数的递减移到回调完成响应投递尝试之后，并保证每个 RPC 只递减一次。该项属于待修复缺口，不是当前已实现的保证。

WorkerQueue 的 `Shutdown(drain=true)` 会处理完已接受任务再退出；`drain=false` 会丢弃尚未执行的任务，但仍等待正在执行的任务退出。`Shutdown` 不允许从本队列的 Worker 线程调用，以免发生自我 join 或死锁。

## 8. GameServer 注册与健康检查

### 8.1 注册身份

GameServer 向 Gateway Registry 提交：

- `game_server_id`：逻辑节点 ID；
- `endpoint`：Gateway 可访问的 bRPC 地址；
- `instance_id`：进程实例身份。

GameServer 进程启动后先启动 bRPC 业务服务，再异步连接 Registry 注册。注册成功后每秒发送递增的心跳序列号。Registry 连接失败时会重新解析 Endpoint 并重建 Channel，不因一次 DNS 或连接失败直接退出 GameServer。

### 8.2 注册约束

`GameServerNodeManager` 检查节点 ID、Endpoint 和 instance ID 非空且不包含空白字符，Endpoint 需包含主机和端口。重复节点 ID、重复 Endpoint 会被拒绝。运行中的实例不能被另一个实例静默替换；节点 ID 不能静默迁移到其他 Endpoint；配置中禁用的节点不能被动态注册接管。

相同实例重复注册时保留心跳序列；不同实例接管前需要原实例心跳超时。心跳必须匹配已注册的节点 ID、Endpoint、instance ID，且序列号必须递增。

### 8.3 健康状态

节点管理器在独立线程中周期性调用 `HealthCheck`。动态注册节点的健康判断结合注册身份、心跳新鲜度和主动健康检查结果。当前配置参数：

| 配置 | 默认值 | 用途 |
|---|---:|---|
| `rpc_timeout_ms` | `500` | RPC 超时 |
| `health_check_interval_ms` | `3000` | 主动健康检查间隔 |
| `heartbeat_timeout_ms` | `5000` | 心跳失效阈值 |
| `registry_listen_port` | `9001` | Registry 监听端口 |
| `max_retry` | `0` | bRPC Channel 重试配置 |

静态配置节点在加载时建立节点条目，但不要求动态注册心跳；动态节点要求注册和心跳。健康状态由节点管理器更新，路由只选择健康节点。

**安全边界 / 当前局限：** Registry 当前没有注册认证，没有 mTLS 或注册 Token，主要依赖可信内部网络。现有节点 ID、Endpoint、instance ID 和心跳序列校验用于约束注册状态，不能证明请求方身份；能够访问 `9001` 的内网进程仍可能冒充 GameServer 发起注册。`9001` 不应暴露到不可信网络。后续可补充网络 ACL、mTLS 客户端证书校验和绑定节点身份的短期注册凭据。

## 9. GameServer 路由与 RPC

### 9.1 Session 固定路由

新登录调用 `SelectForNewSession()`，从健康节点中选择 GameServer。选中的 `game_server_id` 随 Session 一起写入 Redis CAS。

重连通过 `ResolveForReconnect(game_server_id)` 查找原节点；业务转发通过 `ResolveForForward(game_server_id)` 查找同一节点。两者都不会重新 Hash UID，也不会在原节点不可用时自动选取替代节点。

**设计取舍**：固定路由保持玩家数据归属一致，避免节点故障后把请求发到没有该玩家状态的其他 GameServer。代价是节点不可用期间，该节点上的 Session 无法继续处理业务；恢复依赖原节点重新健康，或另行实现数据迁移和所有权转移。

### 9.2 转发协议

客户端通过 Gateway 外层命令发送 `CMD_GAME_FORWARD_REQ`（`2001`），Payload 为序列化后的 `gameserver::ForwardRequest`。Gateway 不信任客户端传入的 UID、Session ID 和 Gateway ID，而是从已认证 Session 和 Gateway 上下文中填充这些字段。

`ForwardRequest` 字段：

| 字段 | 含义 |
|---|---|
| `uid` | 已认证用户 UID |
| `session_id` | 当前 Session ID |
| `cmd` | GameServer 业务命令 |
| `payload` | 业务 Protobuf 序列化数据 |
| `gateway_id` | 当前 Gateway ID |
| `trace_id` | 本次 RPC Trace ID |

GameServer 返回 `ForwardResponse`，包含业务 code、message、payload 和 GameServer ID。Gateway 使用外层命令 `CMD_GAME_FORWARD_RESP`（`2002`）返回客户端。

### 9.3 GameServer Handler Registry

`GameServerServiceImpl::Forward` 检查 UID、Session ID、cmd 和 Gateway ID 后，调用 `GameHandlerRegistry::Dispatch`。Registry 复制目标 Handler 后释放互斥量，再执行 Handler。未注册命令返回业务码 `404`；Handler 抛出异常时转换为 `500`。

当前注册的具体业务命令为 `CMD_GET_PLAYER_INFO`（`3001`）：

1. 解析 `PlayerInfoRequest`；
2. 校验请求 UID 与 Gateway 传入的已认证 UID 一致；
3. 查询 MySQL `player_profiles` 表；
4. 返回 `PlayerInfoResponse`。

### 9.4 异步 RPC 与响应映射

`GameServerClient::ForwardAsync` 使用 bRPC 异步 Stub 和 Closure。异步调用对象持有请求、响应、Controller、Channel 和 `GameServerClient` 生命周期引用。回调中读取传输状态；传输失败时使对应 Channel 失效，然后调用上层回调。

Gateway 回调更新 RPC 计数，并通过 ResponseQueue 将结果投递到客户端连接所属 EventLoop。RPC 传输成功不代表业务成功；GameServer 返回非零业务 code 时单独计入业务失败。

| 情况 | Gateway 响应 |
|---|---:|
| Session 所属节点不存在或不健康 | `503` |
| RPC 提交或传输失败 | `502` |
| bRPC 超时 | `504` |
| 传输成功但业务 code 非零 | 在 `ForwardResponse` 中返回业务失败 |

RPC 耗时指标在 bRPC 回调中记录，不包含后续客户端 Socket 发送时间。

## 10. 存储与消息系统

### 10.1 MySQL

Compose 初始化时加载 `db/schema.sql` 和 `db/player_profiles.sql`。玩家资料 Handler 访问 `player_profiles` 表。MySQL 数据目录持久化后，修改初始化 SQL 不会自动应用到已有数据库；已有数据目录需要显式执行迁移。

### 10.2 Redis

Redis 保存 Session 状态、版本、Gateway 归属、GameServer 归属和重连凭据，并通过 Pub/Sub 发布跨 Gateway Kick 消息。Redis 同时承担 Session 持久化权威角色，因此 Redis 不可用时 SessionManager 初始化失败。

### 10.3 Kafka

项目包含 Kafka Producer，登录业务使用该 Producer 发送事件。Broker 地址和 Topic 来自 `kafka.bootstrap_servers` 与 `kafka.topic`。当前文档不对 Kafka 端到端投递保证、事务语义或消息 exactly-once 作出承诺。

### 10.4 ZooKeeper

ZooKeeper 仅作为当前 Docker Compose 中 Kafka 部署所需的基础服务。Gateway 业务代码不直接连接 ZooKeeper；Gateway 的 Session 或 GameServer 路由状态也不存放在 ZooKeeper 中。Compose 编排中声明的服务依赖不等于 Gateway 进程的直接业务依赖。

## 11. 固定尺寸内存池

内存池位于 `include/memory/memory_pool.h` 和 `src/memory/memory_pool.cpp`，作为独立组件，不在 Gateway 主请求链路中自动替代标准分配器。

支持的块尺寸为 `64 / 128 / 256 / 512 / 1024 / 4096` Bytes。初始化默认申请 16 MiB `mmap` 区域，并在初始化时建立各尺寸类别的空闲链表。请求按能够容纳它的最小类别分配。

主要接口：

```cpp
bool mp_init(std::size_t size = 0);
void* mp_alloc(std::size_t size);
void mp_free(void* ptr);
```

分配请求为 0、超过 4096 Bytes、内存池未初始化或对应类别耗尽时返回 `nullptr`，不会回退到 `malloc`，也不会自动扩容。初始化后不支持更换容量或释放映射，避免仍在使用的指针失效。

释放时检查指针是否位于映射区域、是否为块起始地址、元数据是否有效、类别是否合法以及块是否已释放。当前通过互斥锁保护空闲链表和块状态，不是无锁内存池。`MemPool.h` 保留兼容封装；该封装使用 `malloc/free`，不重载全局 `new/delete`。

## 12. 可观测性

Gateway 在 `9090/metrics` 暴露 Prometheus 文本指标，覆盖连接、Session、收发包和字节数、队列 pending / active、MessageBus 接收与拒绝、Dispatch 完成与失败、ResponseQueue 回调、Redis / MySQL 操作耗时、GameServer 节点状态和 RPC 指标。

主要 RPC 指标：

| 指标 | 语义 |
|---|---|
| `gateway_rpc_requests_total` | 进入 Gateway RPC 路由流程的请求数 |
| `gateway_rpc_success_total` | RPC 传输成功且响应节点身份匹配的请求数 |
| `gateway_rpc_failed_total` | 节点不可用、提交/传输失败或响应节点不匹配的请求数 |
| `gateway_rpc_timeout_total` | 被归类为超时的 RPC 失败数 |
| `gateway_rpc_business_failed_total` | 传输成功但业务返回非零 code 的请求数 |
| `gateway_rpc_inflight` | 尚未完成的异步 RPC 数量 |
| `gateway_rpc_duration_seconds` | Gateway 侧 RPC 耗时直方图 |
| `gateway_gameserver_nodes` | 已配置或注册的节点数量 |
| `gateway_gameserver_healthy_nodes` | 当前健康节点数量 |

`Trace::generateTraceId()` 生成 Trace ID，Gateway 转发时将其填入 Protobuf 的 `trace_id` 字段；当前实现范围是 Trace ID 生成和字段透传。它不包含完整的 OpenTelemetry 链路：尚未建立完整 Span 生命周期及 Parent/Child 关系，没有覆盖 WorkerQueue、bRPC 服务端、GameServer Handler 和 MySQL 的上下文传播，也没有 OTLP 导出。不能将现有 Trace ID 字段等同于 OpenTelemetry 分布式追踪。

监控工具：

- `gw_monitor.sh`：主机及 Gateway 进程 CPU、内存、FD、线程和 TCP 连接信息。
- `gw_app_monitor.sh`：Gateway 应用指标采集。
- `export_gateway_metrics.py`：通过 Prometheus Range Query 导出 CSV 和元数据。

## 13. 中间件与辅助组件

### 13.1 限流与熔断

项目包含 `TokenBucket` 和 `CircuitBreaker` 两个独立组件：

- `TokenBucket` 使用互斥量保护令牌补充和消费，支持配置 QPS 与 burst。
- `CircuitBreaker` 定义 CLOSED、OPEN、HALF 状态和失败率窗口判断接口；当前状态检查只在 CLOSED 与 OPEN 之间切换，未实现 HALF-OPEN 恢复流程。

这两个组件没有接入当前 Gateway 的 `network::Server` 请求处理链路。`src/main.cpp` 中的 `onGatewayMessage` 辅助回调引用了它们，但 Gateway 实际启动时创建的是 `network::Server`，没有将该回调注册为业务消息回调；当前代码也没有调用 `CircuitBreaker::recordSuccess()` 和 `recordFailure()`。因此不能将其描述为 Gateway 业务请求已经启用的全局限流或熔断策略。

### 13.2 其他辅助组件

代码还包含以下组件，均不应与当前 Gateway 主请求链路混为一谈：

- `AsyncSendQueue`：异步发送队列。
- `LockFreeQueue`：独立队列实现。
- `writev_helper`：`writev` 零拷贝发送辅助。
- UDP Server：独立 UDP 接入实现。
- libco 协程调度器、线程池及 C++20 coroutine 调度模块。

