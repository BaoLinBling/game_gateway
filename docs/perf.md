# Game Gateway 性能测试报告

## 1. 测试范围

记录 Gateway TCP 长连接、Session 管理、异步任务队列和 GameServer RPC 的压测方案与结果。测试工具为自研 `stress_client`；系统资源由监控脚本采集，应用指标由 Prometheus 抓取。

本报告保留原始记录中的命令、表格和指标值。不同测试批次、不同客户端参数版本以及不同采集来源的数据分开列示，不拼接为单一统计口径。

## 2. 测试环境

| 项目 | 配置 |
|---|---|
| 编程语言 | C++20 |
| 网络通信 | TCP |
| RPC 框架 | bRPC |
| 内部任务队列 | MessageBus、WorkerQueue |
| Session 存储 | Redis |
| 关系型数据库 | MySQL |
| 监控系统 | Prometheus、Grafana |
| 部署方式 | Docker Compose |
| 压力测试工具 | `stress_client` |
| Prometheus 采集周期 | 15 秒 |
| Gateway TCP | `127.0.0.1:8080` |
| Gateway Metrics | `127.0.0.1:9090/metrics` |
| Prometheus Web UI | `http://localhost:9091` |

8080 是游戏客户端 TCP 端口，不是 HTTP 服务。原始记录未完整提供 CPU 型号、物理核心数、内存规格、操作系统和内核版本；这些结果适合用于同一环境内的趋势比较，不宜直接作为跨机器性能对比依据。CPU 数据来自 `ps %CPU`，表示 Gateway 进程的 CPU 使用率，按进程多核 CPU 时间累计，可能超过 100%；它不是整机 CPU 占比。

## 3. 测试方案

### 3.1 基准压测（baseline）

使用唯一 UID，不主动断线，不注入随机延迟，不周期性重复登录。用于观察连接承载、心跳处理和指定 RPC 间隔下的后端转发情况。

### 3.2 稳定性综合压测（stability）

通过 UID 冲突、主动断线、随机延迟和周期性重复登录覆盖重连、顶号及 Session 竞争。该场景下已认证连接数持续变化，不作为纯 RPC 吞吐量基准。

### 3.3 压力客户端参数

```bash
./stress_client [connections] [heartbeat_ms] [ip] [port] \
                [uid_mode] [disconnect_mode] [delay_mode] \
                [repeat_login_mode] [rpc_interval_ms]
```

| 参数 | 含义 | 取值 / 说明 |
|---|---|---|
| `connections` | 客户端连接数 | 1000、5000、10000 等 |
| `heartbeat_ms` | 心跳间隔 | 毫秒 |
| `ip` | Gateway 地址 | 例如 `127.0.0.1` |
| `port` | Gateway TCP 端口 | 例如 `8080` |
| `uid_mode` | UID 分配方式 | 0、1、2、3 |
| `disconnect_mode` | 主动断线重连 | 0 关闭；1 开启，约 0.5% 随机触发 |
| `delay_mode` | 随机延迟 | 0 关闭；1 心跳前增加 0–49ms 延迟 |
| `repeat_login_mode` | 周期性重复登录 | 0 关闭；1 每秒触发全体客户端重复登录 |
| `rpc_interval_ms` | GameServer RPC 间隔 | 0 关闭；正数表示毫秒间隔 |

UID 模式：

| 值 | 分配方式 |
|---|---|
| 0 | `i % 50`，循环使用 50 个 UID |
| 1 | `rand() % 10`，随机使用 10 个 UID |
| 2 | `i % 10`，循环使用 10 个 UID |
| 3 | 每个客户端使用唯一 UID |

RPC 仅由已认证连接发送。单客户端理论 RPC 频率为 `1000 / rpc_interval_ms` 次/秒；理论总 QPS 还需乘以已认证连接数。该值不是实测 QPS，实际发送量受认证状态、重连、重复登录和服务端处理能力影响。压力客户端 RPC 超时为 5000ms。

### 3.4 指标定义

| 指标 | 定义 |
|---|---|
| TCP 活跃连接 | 采样时刻仍处于活动状态的 TCP 连接数 |
| 已认证连接 | 采样时刻处于 ACTIVE 且完成认证的连接数 |
| 连接成功次数 | 压测期间累计成功建立的 TCP 连接次数，包含重连 |
| RPC QPS | `rate(gateway_rpc_requests_total[窗口])`，单位 requests/s；计数点位于 Gateway RPC 路由入口 |
| RPC P95 / P99 | 延迟样本的 95 / 99 分位数；Prometheus Histogram 计算 P95，客户端记录 P99 |
| RPC 传输失败率 | RPC 传输失败速率 / RPC 请求速率 |
| RPC 超时率 | RPC 超时速率 / RPC 请求速率 |
| RPC 业务失败率 | RPC 业务失败速率 / RPC 请求速率 |
| RPC In Flight | 当前尚未完成的异步 RPC 数量 |
| Worker Pending / Active | 等待执行的任务数 / 正在执行的任务数 |
| RSS / FD / Threads | Gateway 进程常驻内存、文件描述符数和线程数 |

RPC 传输成功与业务成功是两个维度。`gateway_rpc_success_total` 表示传输完成且响应节点身份匹配；业务返回非零 code 单独计入 `gateway_rpc_business_failed_total`。

压力客户端在实际发送、接收和超时路径统计 RPC sent / response / failed / timeout；客户端 RTT 从请求发送计时到客户端收到响应，包含客户端调度、网络往返、Gateway 收包与排队、bRPC / GameServer 处理、ResponseQueue 和响应发送等环节。客户端按自身采样窗口计算 RTT 与 P99。

Gateway 的 `gateway_rpc_duration_seconds` 从 Gateway 发起 bRPC 调用附近开始计时，在 bRPC 异步回调中结束，包含 bRPC 往返及 GameServer 处理，但不包含此前的 WorkerQueue 排队，也不包含回调之后的 ResponseQueue 排队、客户端 Socket 发送和客户端收包处理。Prometheus 的 `gateway_rpc_requests_total` 在 Gateway 进入 RPC 路由处理时递增，包含后续发现节点不可用的请求；Counter 由 Prometheus 按 15 秒抓取周期采样，再通过查询窗口计算速率。两者的统计位置、覆盖范围和时间窗口不同，原始记录存在计数差异，不能直接相减、合并或据此推算统一成功率。客户端 RTT 与 Gateway RPC 耗时不是同一指标。

## 4. 常用测试命令

```bash
# TCP / Session 基准场景，不启用 RPC
./stress_client 1000 1000 127.0.0.1 8080

# Session 稳定性场景，不启用 RPC
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1 0

# RPC 基准场景：每个已认证客户端每秒发送一次
./stress_client 1000 1000 127.0.0.1 8080 3 0 0 0 1000
./stress_client 5000 1000 127.0.0.1 8080 3 0 0 0 1000
./stress_client 10000 1000 127.0.0.1 8080 3 0 0 0 1000

# RPC 稳定性综合场景
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1 1000
```

## 5. 结果与瓶颈分析

### 5.1 连接数与认证数

10000 连接基准记录中，最终活跃 TCP 连接为 10000，已认证连接为 4411。连接成功次数为 642098，是压测期间累计成功建立 TCP 连接的次数，其中包含 632098 次重连建立；它不是同时在线数，也不代表稳定在线规模。报告时应分别列出累计连接成功 / 重连次数、采样结束时的 TCP 活跃连接数和已认证连接数。

### 5.2 RPC 延迟与失败

压力客户端记录的基准 RPC 平均 RTT：1000 连接为 30.7721ms，5000 连接为 309.015ms，10000 连接为 2981.36ms；P99 分别为 79.748ms、1722.23ms 和 4598.61ms。这些是客户端端到端 RTT，不等同于 Gateway 的 `gateway_rpc_duration_seconds`。后者只统计 Gateway 发起 bRPC 到异步回调完成的区间，不包含 WorkerQueue 前置排队和 ResponseQueue 后续排队及客户端收发。

5000 和 10000 连接基准记录均出现大量 RPC 失败；10000 连接记录包含 652994 次 RPC 超时。现有数据说明高并发下 RPC 处理链路出现明显退化，但不能单独归因于 Gateway 调度、bRPC Channel、GameServer Handler 或 MySQL 查询中的某一环节。

### 5.3 稳定性场景

重复 UID、顶号和主动断线会改变已认证连接数，进而改变 RPC 请求发送量。稳定性场景应同时观察已认证连接、Kick、重连、队列积压和 RPC 指标，不能只按最大 TCP 连接数估算理论 RPC QPS。

### 5.4 瓶颈判断

现有记录能确认连接规模上升时 RPC 延迟和失败明显增加，但不足以定位单一瓶颈。以下是待验证的排查假设，不是已测得的结论：

- **Gateway 排队**：检查 WorkerQueue Pending、Active、拒绝速率和任务等待时间，判断业务任务是否在进入 RPC 前积压。
- **RPC 并发与单节点处理能力**：当前 Prometheus 原始记录中的健康 GameServer 数为 1。需要在相同客户端参数下增加 GameServer 节点，才能判断单节点容量是否构成限制。
- **GameServer / MySQL**：`CMD_GET_PLAYER_INFO` 会访问 MySQL。应分别采集 RPC 服务端处理时间、连接池等待时间和 SQL 耗时；现有汇总数据不能证明 MySQL 是延迟来源。
- **压测客户端**：高负载时应同时检查客户端 CPU、内存、FD、连接数和事件处理能力，排除客户端自身成为瓶颈。当前记录没有完整的客户端资源数据。
- **网络栈与主机资源**：检查 TCP 重传、丢包、连接状态分布、FD 限制、网卡吞吐、软中断和容器 CPU / 内存限制；当前记录不足以判断网络栈是否成为瓶颈。

以上均为待验证假设。当前数据只能确认高并发下链路退化，不能据此认定某个组件是单一瓶颈。建议先关闭 RPC 单独测 TCP 和登录，再结合客户端资源、WorkerQueue、bRPC In Flight、GameServer Handler、MySQL 连接池 / SQL 分段耗时及主机网络指标逐层对照。

## 6. 后续优化方向

以下内容是待验证的排查与优化方向，不代表已经实现，也不代表当前数据已证明对应组件存在瓶颈：

1. **RPC 并发上限**：增加 Gateway 到 GameServer 的 in-flight 限制，比较限流前后的 QPS、P95/P99、失败率和队列等待时间。
2. **分段耗时观测**：分别记录 WorkerQueue 等待、Handler 执行、bRPC 调用和 MySQL 查询耗时，区分 Gateway 排队与后端处理时间。
3. **多节点扩展测试**：在相同客户端参数下增加健康 GameServer 数量，比较单节点和多节点的吞吐、延迟及失败率。
4. **失败原因分类**：分别统计节点不可用、Channel 初始化失败、RPC 提交失败、超时、传输错误和业务错误。
5. **压测数据对齐**：每次运行保存完整命令、构建版本、主机资源、时间窗口、客户端 CSV 和 Prometheus 导出数据。
6. **队列参数调优**：结合 Pending、Active、拒绝速率和 CPU 使用率调节 Worker 数量及队列容量，不能仅通过扩大队列掩盖处理能力不足。

## 7. Prometheus 查询

### 7.1 RPC QPS

```promql
rate(gateway_rpc_requests_total[1m])
```

### 7.2 RPC P95

```promql
histogram_quantile(
    0.95,
    sum by (le) (
        rate(gateway_rpc_duration_seconds_bucket[5m])
    )
)
```

### 7.3 RPC 传输失败率

```promql
rate(gateway_rpc_failed_total[5m])
/
clamp_min(rate(gateway_rpc_requests_total[5m]), 1)
```

### 7.4 RPC 超时率

```promql
rate(gateway_rpc_timeout_total[5m])
/
clamp_min(rate(gateway_rpc_requests_total[5m]), 1)
```

### 7.5 RPC 业务失败率

```promql
rate(gateway_rpc_business_failed_total[5m])
/
clamp_min(rate(gateway_rpc_requests_total[5m]), 1)
```

### 7.6 RPC In Flight

```promql
gateway_rpc_inflight
```

### 7.7 队列积压与拒绝

```promql
gateway_worker_queue_pending
gateway_worker_queue_active
gateway_response_queue_pending
rate(gateway_message_bus_rejected_total[5m])
rate(gateway_dispatch_failed_total[5m])
```

## 8. 数据导出

```bash
python3 export_gateway_metrics.py \
    --start "2026-12-01T21:52:00+08:00" \
    --end "2026-12-01T22:04:00+08:00" \
    --step 15s \
    --out /mnt/e/game_gateway_monitoring
```

CSV 包含指标名称、时间戳、指标标签和指标值。Prometheus 采集周期为 15 秒，短于采集间隔的瞬时变化无法从历史采样中完整恢复。

## 附录：原始测试记录

### A.1 连接与会话

#### 1000 连接基准压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080
```

#### 1000 连接基准压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 最大连接数 | 1000 |
| 连接成功次数 | 1107 |
| 连接失败次数 | 0 |
| 重连次数 | 107 |
| Kick 次数 | 164 |
| 重复登录次数 | 164 |
| 最终 fail | 0 |
| CPU 使用率 | 56.1% |
| RSS | 31.25 MB |
| FD 数量 | 912 |
| 线程数 | 39 |

#### 1000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080 1 1 1
```

#### 1000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 15146 |
| 连接失败次数 | 0 |
| 重连次数 | 14146 |
| Kick 次数 | 543 |
| 重复登录次数 | 543 |
| 最终 fail | 0 |
| CPU 使用率 | 28.3% |
| RSS | 32.25 MB |
| FD 数量 | 533 |
| 线程数 | 39 |

### A.2 异步队列

#### 1000 连接基准压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080
```

#### 1000 连接基准压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 1000 |
| 连接失败次数 | 0 |
| Kick 次数 | 9 |
| 重复登录次数 | 0 |
| CPU 使用率 | 12.6% |
| RSS | 28.88 MB |
| FD 数量 | 1077 |
| 线程数 | 42 |
| 最终 fail | 0 |

#### 1000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1
```

#### 1000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 10660 |
| 连接失败次数 | 0 |
| 重连次数 | 9660 |
| Kick 次数 | 117 |
| 重复登录次数 | 117 |
| CPU 使用率 | 5.5% |
| RSS | 28.25 MB |
| FD 数量 | 968 |
| 线程数 | 42 |
| 最终 fail | 0 |

#### 5000 连接基准压测（命令 / 查询）

```bash
./stress_client 5000 1000 127.0.0.1 8080
```

#### 5000 连接基准压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 5000 |
| 连接失败次数 | 0 |
| 最终活跃 TCP 连接 | 5000 |
| 已认证连接 | 4996 |
| Kick 次数 | 0 |
| 重复登录次数 | 0 |
| CPU 使用率 | 83.2% |
| RSS | 67.75 MB |
| FD 数量 | 5085 |
| 线程数 | 42 |
| 最终 fail | 0 |

#### 5000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1
```

#### 5000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 5030 |
| 连接失败次数 | 0 |
| 重连次数 | 30 |
| Kick 次数 | 2994 |
| 重复登录次数 | 2994 |
| 最终活跃 TCP 连接 | 2006 |
| CPU 使用率 | 2.1% |
| RSS | 60.88 MB |
| FD 数量 | 2091 |
| 线程数 | 42 |
| 最终 fail | 0 |

#### Prometheus 队列监控结果（原始数据表）

| 指标 | 作用 |
|---|---|
| gateway_connections | 当前 Gateway 连接数 |
| gateway_worker_queue_pending | WorkerQueue 待处理任务数量 |
| gateway_worker_active | Worker 正在处理的任务数量 |
| gateway_response_queue_pending | ResponseQueue 待处理响应数量 |
| gateway_dispatch_completed_total | 已完成分发的任务数量 |
| gateway_dispatch_failed_total | 分发失败数量 |
| gateway_message_bus_accepted_total | MessageBus 接收任务数量 |
| gateway_message_bus_rejected_total | MessageBus 拒绝任务数量 |
| gateway_handler_duration_seconds | 业务处理耗时 |
| gateway_redis_operation_duration_seconds | Redis 操作耗时 |
| gateway_mysql_query_duration_seconds | MySQL 查询耗时 |

### A.3 GameServer RPC

#### 1000 连接基准压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080 3 0 0 0 1000
```

#### 1000 连接基准压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 最大连接数 | 1000 |
| 连接成功次数 | 1000 |
| 连接失败次数 | 0 |
| 最终活跃 TCP 连接 | 1000 |
| 已认证连接 | 996 |
| GameServer RPC 发送次数 | 614390 |
| GameServer RPC 响应次数 | 614084 |
| GameServer RPC 失败次数 | 4577 |
| GameServer RPC 超时次数 | 0 |
| RPC 平均 RTT | 30.7721 ms |
| RPC P99 RTT | 79.748 ms |
| CPU 使用率 | 43.5% |
| RSS | 52.12 MB |
| FD 数量 | 1091 |
| 线程数 | 62 |

#### 1000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1 1000
```

#### 1000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 1024 |
| 连接失败次数 | 0 |
| 重连次数 | 24 |
| Kick 次数 | 594 |
| 重复登录次数 | 594 |
| GameServer RPC 发送次数 | 4465 |
| GameServer RPC 响应次数 | 3865 |
| GameServer RPC 失败次数 | 600 |
| GameServer RPC 超时次数 | 5 |
| RPC 平均 RTT | 5.44365 ms |
| RPC P99 RTT | 15.331 ms |
| CPU 使用率 | 1.4% |
| RSS | 47.25 MB |
| FD 数量 | 497 |
| 线程数 | 62 |

#### 5000 连接基准压测（命令 / 查询）

```bash
./stress_client 5000 1000 127.0.0.1 8080 3 0 0 0 1000
```

#### 5000 连接基准压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 最大连接数 | 5000 |
| 连接成功次数 | 5000 |
| 连接失败次数 | 0 |
| 最终活跃 TCP 连接 | 5000 |
| 已认证连接 | 4996 |
| GameServer RPC 发送次数 | 2899819 |
| GameServer RPC 响应次数 | 2888598 |
| GameServer RPC 失败次数 | 2190113 |
| GameServer RPC 超时次数 | 11221 |
| RPC 平均 RTT | 309.015 ms |
| RPC P99 RTT | 1722.23 ms |
| CPU 使用率 | 185.0% |
| RSS | 104.24 MB |
| FD 数量 | 5091 |
| 线程数 | 62 |

#### 5000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1 1000
```

#### 5000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 连接成功次数 | 5026 |
| 连接失败次数 | 0 |
| 重连次数 | 26 |
| Kick 次数 | 2994 |
| 重复登录次数 | 2994 |
| GameServer RPC 发送次数 | 6558 |
| GameServer RPC 响应次数 | 3604 |
| GameServer RPC 失败次数 | 2954 |
| GameServer RPC 超时次数 | 0 |
| RPC 平均 RTT | 3.68974 ms |
| RPC P99 RTT | 4.811 ms |
| CPU 使用率 | 3.3% |
| RSS | 80.25 MB |
| FD 数量 | 2097 |
| 线程数 | 62 |

#### 10000 连接基准压测（命令 / 查询）

```bash
./stress_client 10000 1000 127.0.0.1 8080 3 0 0 0 1000
```

#### 10000 连接基准压测（原始数据表）

说明：`连接成功次数` 是整个压测期间累计成功建立 TCP 连接的次数，包含重连；`最终活跃 TCP 连接` 和 `已认证连接` 是记录结束时的状态快照，三者不能互相替代。

| 指标 | 测试结果 |
|---|---:|
| 最大连接数 | 10000 |
| 连接成功次数 | 642098 |
| 连接失败次数 | 0 |
| 最终活跃 TCP 连接 | 10000 |
| 已认证连接 | 4411 |
| 重连 TCP 次数 | 632098 |
| GameServer RPC 发送次数 | 2481410 |
| GameServer RPC 响应次数 | 71630 |
| GameServer RPC 失败次数 | 2410437 |
| GameServer RPC 超时次数 | 652994 |
| RPC 平均 RTT | 2981.36 ms |
| RPC P99 RTT | 4598.61 ms |
| CPU 使用率 | 118.0% |
| RSS | 209.94 MB |
| FD 数量 | 10386 |
| 线程数 | 62 |

#### 10000 连接稳定性综合压测（命令 / 查询）

```bash
./stress_client 10000 1000 127.0.0.1 8080 2 1 1 1 1000
```

#### 10000 连接稳定性综合压测（原始数据表）

| 指标 | 测试结果 |
|---|---:|
| 最大连接数 | 10000 |
| 连接成功次数 | 10027 |
| 连接失败次数 | 0 |
| 重连 TCP 次数 | 27 |
| Kick 次数 | 5994 |
| 重复登录次数 | 5994 |
| GameServer RPC 发送次数 | 9538 |
| GameServer RPC 响应次数 | 3697 |
| GameServer RPC 失败次数 | 5841 |
| GameServer RPC 超时次数 | 0 |
| RPC 平均 RTT | 4.81404 ms |
| RPC P99 RTT | 14.472 ms |
| CPU 使用率 | 3.7% |
| RSS | 121.88 MB |
| FD 数量 | 4097 |
| 线程数 | 62 |

### A.4 同参数配置对比

#### 对比测试命令

```bash
./stress_client 1000 1000 127.0.0.1 8080 3 0 0 0 0
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1 0
./stress_client 5000 1000 127.0.0.1 8080 3 0 0 0 0
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1 0
```

#### 1000 连接基准压测对比（原始数据表）

| 指标 | 异步队列配置 | 服务路由配置 |
|---|---:|---:|
| 连接成功次数 | 1000 | 1000 |
| 连接失败次数 | 0 | 0 |
| CPU 使用率 | 12.6% | 3.8% |
| RSS | 28.88 MB | 47.62 MB |
| FD 数量 | 1077 | 1091 |
| 线程数 | 42 | 62 |
| 最终 fail | 0 | 0 |

#### 1000 连接稳定性综合压测对比（原始数据表）

| 指标 | 异步队列配置 | 服务路由配置 |
|---|---:|---:|
| 连接成功次数 | 10660 | 1019 |
| 连接失败次数 | 0 | 0 |
| 重连次数 | 9660 | 19 |
| Kick 次数 | 117 | 594 |
| 重复登录次数 | 117 | 594 |
| CPU 使用率 | 5.5% | 1.4% |
| RSS | 28.25 MB | 45.50 MB |
| FD 数量 | 968 | 497 |
| 线程数 | 42 | 62 |
| 最终 fail | 0 | 0 |

#### 5000 连接基准压测对比（原始数据表）

| 指标 | 异步队列配置 | 服务路由配置 |
|---|---:|---:|
| 连接成功次数 | 5000 | 5000 |
| 连接失败次数 | 0 | 0 |
| 最终活跃 TCP 连接 | 5000 | 5000 |
| 已认证连接 | 4996 | 4996 |
| CPU 使用率 | 83.2% | 76.1% |
| RSS | 67.75 MB | 86.50 MB |
| FD 数量 | 5085 | 5091 |
| 线程数 | 42 | 62 |
| 最终 fail | 0 | 0 |

#### 5000 连接稳定性综合压测对比（原始数据表）

| 指标 | 异步队列配置 | 服务路由配置 |
|---|---:|---:|
| 连接成功次数 | 5030 | 5028 |
| 连接失败次数 | 0 | 0 |
| 重连次数 | 30 | 28 |
| Kick 次数 | 2994 | 2994 |
| 重复登录次数 | 2994 | 2994 |
| CPU 使用率 | 2.1% | 3.0% |
| RSS | 60.88 MB | 79.12 MB |
| FD 数量 | 2091 | 2097 |
| 线程数 | 42 | 62 |
| 最终 fail | 0 | 0 |

### A.5 Prometheus RPC 监控记录

#### Prometheus RPC 测试结果（原始数据表）

| 测试场景 | RPC Requests Total 最大值 | RPC Failed Total 最大值 | RPC In Flight 峰值 | 健康节点数 |
|---|---:|---:|---:|---:|
| 1000 基准 | 614390 | 4271 | 184 | 1 |
| 1000 稳定性 | 3871 | 0 | 0 | 1 |
| 5000 基准 | 2899819 | 2188422 | 3045 | 1 |
| 5000 稳定性 | 3609 | 0 | 0 | 1 |
| 10000 基准 | 120257 | 1022 | 266 | 1 |
| 10000 稳定性 | 3701 | 0 | 0 | 1 |

### A.6 测试数据与导出记录

#### 测试结果分类（原始数据表）

| 目录 | 内容 |
|---|---|
| 会话连接配置 | 1000 连接基准和稳定性压测 |
| 异步队列配置 | 1000、5000 连接基准和稳定性压测 |
| 服务路由配置 | 1000、5000、10000 连接基准和稳定性压测 |
| 服务路由配置/性能对比 | 异步队列配置 与 服务路由配置 相同参数的对比测试 |
| 异步队列配置/prometheus_graph | WorkerQueue、ResponseQueue、业务延迟等图表 |
| 服务路由配置/prometheus_graph | RPC QPS、P95、失败率、超时率等图表 |
| 监控数据 | Prometheus 导出的原始 CSV 数据 |

#### 文件命名规则（原始数据表）

| 压测类型 | 文件后缀 | 含义 |
|---|---|---|
| 基准压测 | baseline | 基准性能测试 |
| 稳定性综合压测 | stability | 稳定性综合测试 |
