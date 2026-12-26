# Game Gateway

基于 C++20、Muduo、Protocol Buffers、Apache bRPC 和 Redis 的 TCP 游戏接入网关。Gateway 负责客户端长连接接入、协议解析、Session 管理和业务请求分发；需要访问游戏逻辑时，按 Session 保存的 GameServer 归属通过 bRPC 转发。

## 核心能力

- TCP 长连接接入，自定义二进制包头 + Protobuf 消息体，自带 Checksum 校验，单帧上限 64 KiB。
- `ConnState` 与 `Session` 分离管理，支持 UID 绑定、重复登录置换、断线重连和主动 Kick。
- Redis Session 持久化，版本化 CAS 更新状态，通过 Pub/Sub 实现跨 Gateway Kick 协调。
- `MessageTask`、`MessageBus`、多 Lane `WorkerQueue`、`ResponseQueue` 构成异步任务链路；业务 Worker 与 IO EventLoop 隔离。
- GameServer 动态注册、身份校验、递增心跳与主动健康检查。
- 新 Session 选择健康节点；重连及后续请求固定使用 Session 持久化的 `game_server_id`。
- bRPC 异步转发业务请求，GameServer 通过 Handler Registry 分发命令。
- Prometheus 指标采集，覆盖连接、队列、RPC、节点、存储等维度。
- 内置独立组件：固定尺寸内存池、TokenBucket 令牌桶、CircuitBreaker 熔断；限流、熔断组件暂未接入主请求链路。

## 技术栈

| 分类 | 技术 |
|---|---|
| 语言与构建 | C++20、CMake、GCC |
| TCP 网络 | Muduo |
| 协程模块 | libco、C++20 coroutine |
| RPC / IDL | Apache bRPC 1.8.0、Protocol Buffers 3.21.12 |
| 会话与缓存 | Redis、hiredis |
| 关系型数据库 | MySQL、MariaDB Connector/C |
| 消息系统 | Kafka、librdkafka、ZooKeeper（仅 Kafka 依赖） |
| 配置与日志 | yaml-cpp、spdlog、fmt、OpenSSL |
| 指标 | Prometheus |
| 测试 | GoogleTest、CTest、RPC Smoke、E2E、stress_client |

## 请求链路

```mermaid
flowchart TB
    C[Game Client] --> IO[Muduo TCP IO]
    IO --> D[Codec / Dispatcher]
    D --> MB[MessageBus]
    MB --> WQ[WorkerQueue Lanes]
    WQ --> H[Business Handler]
    H --> S[SessionManager / Redis]
    H --> R[GameServerRouter]
    R --> RPC[bRPC / Protobuf]
    RPC --> GS[GameServer Handler Registry]
    H --> RQ[ResponseQueue]
    GS --> RQ
    RQ --> EL[Connection EventLoop]
    EL --> C
    GW[Gateway Metrics] --> PM[Prometheus]
```

普通业务请求认证后按 Session 固定路由转发；登录、重连、Kick 属于会话控制流程，主要操作 Session、Redis CAS、跨网关通知，不属于业务转发主路径。RPC 回调不直接操作 Socket，响应统一投递到连接所属 EventLoop。完整状态机、同步模型与边界约束见 docs/design.md。

## 性能摘要
WSL2 环境压测验证可支撑上万连接接入；RPC 转发会显著增加 CPU 开销与请求延迟，高连接场景存在队列堆积瓶颈。全部测试环境、指标、快照与瓶颈分析详见 docs/perf.md。

## 代码目录

```text
.
├── config/       # 应用配置
├── db/           # 数据库 schema
├── deploy/       # Docker Compose、Prometheus、Grafana 配置
├── docs/         # 设计文档、性能报告
├── include/      # 模块接口声明
├── proto/        # Protobuf 协议定义
├── scripts/      # 启动、停止、E2E、压测、监控脚本
├── src/          # Gateway、GameServer 和基础模块实现
└── tests/        # Unit、Integration、RPC、E2E、Stress
```

## 快速构建

项目使用 CMake 构建，基于 C++20。提供两种构建模式：本地调试构建、Docker 多阶段 Release 构建。第三方源码（muduo、libco、gtest）需提前放置在 third_party/。

### 1. 本地源码构建（开发模式）

适用于需要修改源码、编译调试、运行测试的场景。项目依赖 Muduo、libco、Protobuf、bRPC、gflags、Redis/hiredis、MariaDB Connector/C、librdkafka、yaml-cpp、spdlog、fmt、OpenSSL 和 GoogleTest 等组件。

```bash
./build.sh
```

常用选项：

```bash
# Debug 构建
./build.sh --build-type Debug --jobs 4

# 只构建 Gateway 和 GameServer
./build.sh --target game_gateway --target game_server --jobs 4

# 使用独立构建目录
./build.sh --build-dir build-clean
```

开发模式下，源码在宿主机编译，Docker Compose 拉起 Gateway、GameServer 以及 Redis、MySQL、Kafka、ZooKeeper 等中间件运行环境，对应配置 `deploy/docker-compose.yml`。

`build.sh` 不会自动清理旧构建目录。如需干净构建，可以指定新目录，或者确认产物不再使用后手动清理。

### 2. Docker 多阶段构建（Release 模式）

适用于构建独立的运行镜像。Dockerfile 在 builder 阶段准备编译环境、拉取依赖并编译项目；最终镜像只保留运行时需要的二进制和库，宿主机不用安装这套 C++ 编译链与开发依赖。

在项目根目录执行：

```bash
# 构建 Gateway Release 镜像
docker buildx build --load \
  --target gateway-runtime \
  -t game_gateway_gateway:release .

# 构建 GameServer Release 镜像
docker buildx build --load \
  --target gameserver-runtime \
  -t game_gateway_gameserver:release .
```

镜像构建完成后，进入 deploy 目录，使用 Release 组合配置启动：

```bash
cd deploy

docker compose \
  -f docker-compose.yml \
  -f docker-compose.release.yml \
  up -d --no-build game_gateway game_server
```

Release 模式使用镜像内部的 `/app/bin` 可执行文件，不挂载宿主机的 `build` 构建目录。`deploy/docker-compose.release.yml` 在基础 Compose 配置上覆盖应用镜像、启动命令和挂载配置；Redis、MySQL、Kafka、ZooKeeper 等中间件仍由基础 Compose 配置提供。

构建 Release 镜像需要 Docker Buildx 和可用的网络环境，以获取 Dockerfile 中声明的构建依赖。

## 端口一览

| 端口 | 用途 |
|---|---|
| 8080 | Gateway TCP 客户端接入 |
| 9090 | Gateway Prometheus /metrics |
| 9000 | GameServer bRPC 服务 |
| 9091 | Prometheus Web UI |
| 3000 | Grafana Web UI |

中间件端口（Redis / MySQL / Kafka / ZooKeeper）见 Compose 配置。

## 启动与部署

Compose 会启动 Gateway、GameServer 和 Redis、MySQL、Kafka 等运行服务；当前 Kafka 部署还需要 ZooKeeper，但 Gateway 业务代码不直接连接 ZooKeeper。Compose 编排依赖不等于 Gateway 业务依赖。启动完整服务栈：

```bash
./scripts/start_all.sh
```

停止服务但保留持久化数据：

```bash
./scripts/stop_all.sh
```

Compose 文件位于 `deploy/docker-compose.yml`，发布配置位于 `deploy/docker-compose.release.yml`。开发配置中的 JWT Secret、数据库密码等不能直接用于生产环境。

## 测试

```bash
ctest --test-dir build --output-on-failure
```

CTest 包含内存池、WorkerQueue、GameServer Handler、RPC 容错和 Gateway Metrics 等测试。这些单元测试不需要启动 Redis、MySQL、Kafka 等中间件。Redis Session 集成测试需要显式启用，并要求测试 Redis 在配置地址可访问：

```bash
RUN_REDIS_INTEGRATION_TESTS=1 \
  ctest --test-dir build --output-on-failure -R '^redis_session_tests$'
```

真实转发和 GameServer 不可用场景需要先启动服务栈，并提供测试账号：

```bash
./scripts/test_gateway_forwarding_e2e.sh <phone> <password>
./scripts/test_game_server_unavailable.sh <phone> <password>
```

## 压测与监控

```bash
./scripts/stress_test.sh <connections> <heartbeat_ms> <ip> <port>
```

参数顺序：`connections heartbeat_ms ip port uid_mode disconnect_mode delay_mode repeat_login_mode rpc_interval_ms`。`rpc_interval_ms=0` 时关闭 GameServer RPC 压测。完整测试参数、原始结果和 Prometheus 查询见 [性能测试报告](docs/perf.md)。

| 工具 | 用途 |
|---|---|
| `./gw_monitor.sh` | Gateway 进程及主机资源监控 |
| `./gw_app_monitor.sh` | Gateway 应用指标采集 |
| `http://127.0.0.1:9090/metrics` | 指标文本端点 |
| `http://127.0.0.1:9091` | Prometheus Web UI |
| `export_gateway_metrics.py` | Prometheus Range Query 数据导出 |

## 文档入口

- [系统设计](docs/design.md)：模块职责、Session 与 Redis 并发控制、任务队列、节点路由、RPC 和故障边界。
- [性能测试报告](docs/perf.md)：压测环境、指标口径、资源快照、延迟数据、瓶颈分析。

## TODO

- 链路可观测：TraceID / RequestID 上下文传播、OpenTelemetry 链路采集
- 接入限流与熔断组件到主请求链路
- Session 租约管理，清理孤立 ONLINE 会话

## License

MIT

