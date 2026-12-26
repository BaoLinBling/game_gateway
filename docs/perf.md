
# 性能测试报告

## 1. 测试环境

### 1.1 构建环境

| 项目 | 版本或配置 |
|---|---|
| 项目名称 | `game_gateway` |
| 源码语言 | C++20 |
| CMake | 3.28.3 |
| 编译器 | g++ 13.3.0 |
| 构建类型 | Docker Release 构建配置 |
| 构建基础镜像 | `ubuntu:24.04` |
| 运行基础镜像 | `ubuntu:24.04` |
| Apache bRPC | 1.8.0 |
| Muduo | 项目内源码 |
| Protobuf | 3.21.12 |
| Redis | `redis:7` |
| MySQL | `mysql:8.0` |
| Kafka | `wurstmeister/kafka:2.13-2.8.1` |
| Prometheus | prom/prometheus:latest |
| Grafana | grafana/grafana:latest |

### 1.2 项目构建版本

| 项目 | 信息 |
|---|---|
| Git Commit | `e28941c84819de17e0d24bd33f50ac0afa31b2ee` |
| C++ 标准 | C++20 |
| Gateway TCP 端口 | 8080 |
| Metrics HTTP 端口 | 9090 |
| GameServer RPC 端口 | 9000 |
| GameServer 注册端口 | 9001 |
| MySQL 容器端口 | 3306 |
| Redis 端口 | 6379 |
| Kafka 端口 | 9092 |
| Prometheus 宿主机端口 | 9091 |

### 1.3 硬件及操作系统信息

| 项目 | 记录情况 |
|---|---|
| CPU 型号 | AMD Ryzen 7 5800H with Radeon Graphics（WSL 虚拟化） |
| CPU 核心数量 | 8 核 16 线程 |
| 物理内存容量 | 7.5 GiB |
| 宿主机操作系统 | Ubuntu 24.04.4 LTS |
| 宿主机内核版本 | 6.6.87.2-microsoft-standard-WSL2 |
| Docker Engine 版本 | 29.1.3 |
| Docker Compose 版本 | 2.40.3+ds1-0ubuntu1~24.04.1 |
| 压测客户端运行环境 | 与服务端共用当前 WSL2 环境 |

### 1.4 运行配置

| 配置项 | 值 |
|---|---|
| Gateway ID | `gw-1` |
| TCP 监听端口 | 8080 |
| Metrics 监听端口 | 9090 |
| Redis Session TTL | 3600 秒 |
| MySQL 连接池 | 8 |
| RPC Timeout | 500 ms |
| GameServer 健康检查间隔 | 3000 ms |
| GameServer 心跳超时 | 5000 ms |
| GameServer 节点数量 | 2 个配置节点 |
| 启用 GameServer 节点 | 1 个 |
| Worker 线程数量 | 按系统指标采集结果记录 |

配置来源：`config/dev.yaml`。

## 2. 测试方案

### 2.1 压测工具

| 项目 | 定义 |
|---|---|
| 压测工具 | `stress_client` |
| 客户端实现 | C++ |
| 网络协议 | Game Gateway 二进制协议 |
| 传输方式 | TCP |
| Gateway 地址 | `127.0.0.1:8080` |
| 心跳间隔 | 1000 ms |
| 单轮压测时长 | 10 分钟 |
| CSV 文件 | `stress_result.csv` |
| 系统指标文件 | `系统指标.txt` |
| Prometheus 采集间隔 | 15 秒 |
| Prometheus 导出格式 | CSV |
| Prometheus Histogram | 累积 Bucket |

### 2.2 压测参数定义

命令格式：

```bash
./stress_client <最大连接数> <心跳间隔_ms> <IP> <端口> \
                 <uid_mode> <disconnect_mode> <delay_mode> \
                 <repeat_login_mode> <rpc_interval_ms>
```

| 参数 | 数值 | 定义 |
|---|---:|---|
| `uid_mode` | 0 | 循环使用 50 个 UID |
| `uid_mode` | 1 | 随机使用 10 个 UID |
| `uid_mode` | 2 | 循环使用 10 个 UID |
| `uid_mode` | 3 | 每个连接使用独立唯一 UID |
| `disconnect_mode` | 0 | 关闭主动断线 |
| `disconnect_mode` | 1 | 开启随机断线重连 |
| `delay_mode` | 0 | 关闭人工延迟 |
| `delay_mode` | 1 | 心跳前随机延迟 0～49 ms |
| `repeat_login_mode` | 0 | 关闭周期性重复登录 |
| `repeat_login_mode` | 1 | 每秒全员重复登录 |
| `rpc_interval_ms` | 0 | 关闭 GameServer RPC |
| `rpc_interval_ms` | 1000 | 每 1000 ms 发送一次 GameServer RPC |

参数默认值：

| 参数 | 默认值 |
|---|---:|
| `uid_mode` | 3 |
| `disconnect_mode` | 0 |
| `delay_mode` | 0 |
| `repeat_login_mode` | 0 |
| `rpc_interval_ms` | 0 |

### 2.3 负载模型

| 测试类型 | UID 模式 | 随机断线 | 人工延迟 | 重复登录 | RPC |
|---|---|---|---|---|---|
| 基准压测 | 独立唯一 UID | 关闭 | 关闭 | 关闭 | 按测试矩阵 |
| 稳定性综合压测 | 循环 10 个 UID | 开启 | 开启 | 开启 | 按测试矩阵 |


### 2.4 指标统计口径

#### 2.4.1 CSV 统计

- 时间序列按照原始文件行顺序读取。
- 稳态区间由连续采样、连接数平台及收发速率、延迟变化情况共同识别。
- 预热爬坡段不纳入稳态统计。
- 收尾衰减段不纳入稳态统计。
- 未识别连续稳态区间的用例不生成稳态指标表。
- 稳态起止时间采用 CSV 时间戳转换为北京时间（UTC+8）。
- 速率类指标统计稳态算术均值和最大值。
- 延迟类指标统计稳态算术均值和最大值。
- 连接数类指标统计稳态算术均值和最大值。
- 计数类指标统计稳态区间首尾累计计数差值。
- 计数类指标不计算变化率。

#### 2.4.2 延迟统计

| 指标 | 统计方式 |
|---|---|
| `avg_rtt_ms` | 稳态区间算术均值、最大值 |
| `p99_rtt_ms` | 稳态区间内各秒 P99 的算术均值、最大值 |
| `max_rtt_ms` | 稳态区间算术均值、最大值 |
| `io_rtt_ms` | 稳态区间算术均值、最大值 |
| `business_rtt_ms` | 稳态区间算术均值、最大值 |
| `total_rtt_ms` | 稳态区间算术均值、最大值 |
| `rpc_avg_rtt_ms` | 稳态区间算术均值、最大值 |
| `rpc_p99_rtt_ms` | 稳态区间内各秒 RPC P99 的算术均值、最大值 |

`p99_rtt_ms` 和 `rpc_p99_rtt_ms` 为单秒采样窗口的分位数，稳态均值不代表整个稳态区间合并样本的 P99。

#### 2.4.3 Prometheus Histogram 统计

- Histogram 使用相邻采样点的 Bucket 累计计数增量。
- P95 根据 Bucket 增量独立计算。
- Histogram P95 单位统一为 ms。
- Histogram P95 与 CSV 秒级 P99 分开记录。
- Histogram 统计区间与对应 CSV 稳态区间对齐。
- 稳态区间内无有效 Bucket 增量的指标不输出。

#### 2.4.4 系统指标统计

- CPU、MEM、RSS、VIRT、FD、Threads、ESTABLISHED 长连接及 TCP 连接数均为系统采集快照。
- 系统负载采用原始文件中的 1、5、15 分钟负载值。
- 系统快照不参与 CSV 稳态均值计算。
- `FINAL` 计数作为单轮压测结束后的补充记录。
- `FINAL` 总计数不参与跨基线变化率计算。

### 2.5 模块指标集合

| 指标类别 | 会话连接管理层 | 消息异步调度层 | 网关路由转发层 |
|---|---|---|---|
| 活跃连接 | `active_conn` | `active_tcp_conn` | `active_tcp_conn` |
| 认证连接 | — | `authenticated_conn` | `authenticated_conn` |
| 收发速率 | 有 | 有 | 有 |
| RTT | 有 | 有 | 有 |
| 登录计数 | — | 有 | 有 |
| 重连计数 | `reconnect` | `reconnect_tcp_count` | `reconnect_tcp_count` |
| Kick 计数 | 有 | 有 | 有 |
| 重复登录计数 | 有 | 有 | 有 |
| IO 延迟 | 有 | 有 | 有 |
| 业务延迟 | 有 | 有 | 有 |
| RPC 速率 | — | — | 有 |
| RPC 延迟 | — | — | 有 |
| RPC 失败计数 | — | — | 有 |
| RPC 超时计数 | — | — | 有 |

## 3. 测试矩阵

### 3.1 会话连接管理层

| 迭代基线 | 目标连接数 | 测试类型 | 压测命令摘要 | CSV 时间范围 | 稳态起止时间 |
|---|---:|---|---|---|---|
| 基线一 | 1000 | baseline | `1000 1000 127.0.0.1 8080` | 10-07 17:16:09～17:26:58 | 未识别 |
| 基线一 | 1000 | stability | `1000 1000 127.0.0.1 8080 1 1 1` | 10-07 17:42:54～17:54:41 | 未识别 |

### 3.2 消息异步调度层

| 迭代基线 | 目标连接数 | 测试类型 | 压测命令摘要 | CSV 时间范围 | 稳态起止时间 |
|---|---:|---|---|---|---|
| 基线二 | 1000 | baseline | `1000 1000 127.0.0.1 8080` | 11-15 22:43:33～22:53:19 | 未识别 |
| 基线二 | 1000 | stability | `1000 1000 127.0.0.1 8080 2 1 1 1` | 11-16 16:29:07～16:39:33 | 未识别 |
| 基线二 | 5000 | baseline | `5000 1000 127.0.0.1 8080` | 11-17 17:28:06～17:38:04 | 未识别 |
| 基线二 | 5000 | stability | `5000 1000 127.0.0.1 8080 2 1 1 1` | 11-17 18:02:17～18:12:07 | 18:03:35～18:04:06 |

### 3.3 网关路由转发层

#### 3.3.1 RPC 开启

| 迭代基线 | 目标连接数 | 测试类型 | 压测命令摘要 | CSV 时间范围 | 稳态起止时间 |
|---|---:|---|---|---|---|
| 基线三 | 1000 | baseline | `1000 1000 127.0.0.1 8080 3 0 0 0 1000` | 12-01 21:53:07～22:03:05 | 21:57:23～21:58:29 |
| 基线三 | 1000 | stability | `1000 1000 127.0.0.1 8080 2 1 1 1 1000` | 12-01 22:30:12～22:40:36 | 22:39:29～22:40:08 |
| 基线三 | 5000 | baseline | `5000 1000 127.0.0.1 8080 3 0 0 0 1000` | 12-01 22:47:29～22:57:02 | 未识别 |
| 基线三 | 5000 | stability | `5000 1000 127.0.0.1 8080 2 1 1 1 1000` | 12-01 23:22:17～23:32:06 | 未识别 |
| 基线三 | 10000 | baseline | `10000 1000 127.0.0.1 8080 3 0 0 0 1000` | 12-02 16:08:12～16:18:34 | 未识别 |
| 基线三 | 10000 | stability | `10000 1000 127.0.0.1 8080 2 1 1 1 1000` | 12-02 16:27:13～16:37:05 | 未识别 |

#### 3.3.2 RPC 关闭对照

| 迭代基线 | 目标连接数 | 测试类型 | 压测命令摘要 | CSV 时间范围 | 稳态起止时间 |
|---|---:|---|---|---|---|
| 基线三 | 1000 | baseline | `1000 1000 127.0.0.1 8080` | 12-01 18:25:11～18:35:01 | 18:33:53～18:34:38 |
| 基线三 | 1000 | stability | `1000 1000 127.0.0.1 8080 2 1 1 1` | 12-01 20:51:20～21:01:44 | 20:59:07～21:00:02 |
| 基线三 | 5000 | baseline | `5000 1000 127.0.0.1 8080` | 12-01 21:16:14～21:26:23 | 未识别 |
| 基线三 | 5000 | stability | `5000 1000 127.0.0.1 8080 2 1 1 1` | 12-01 21:34:11～21:41:21 | 21:39:27～21:40:29 |


## 4. 稳态指标结果

### 4.1 会话连接管理层

本轮测试未识别稳定稳态区间，无稳态指标表。

### 4.2 消息异步调度层

#### 4.2.1 5000 连接稳定性综合压测

<text></text>

- 稳态起止：2026-11-17 18:03:35～18:04:06。
- 连续采样区间：32 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 2006 | 2006 | — |
| `authenticated_conn` | 6 | 6 | — |
| `send_qps` | 11.84 | 12 | — |
| `recv_qps` | 11.81 | 13 | — |
| `avg_rtt_ms` | 1.3111 | 1.339 | — |
| `p99_rtt_ms` | 11.2313 | 11.756 | — |
| `max_rtt_ms` | 24.241 | 24.241 | — |
| `connect_success` | — | — | 0 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 0 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 186 |
| `login_success_count` | — | — | 186 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 0 |
| `reconnect_business_success_count` | — | — | 0 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 1.3111 | 1.339 | — |
| `business_rtt_ms` | 0 | 0 | — |
| `total_rtt_ms` | 1.3111 | 1.339 | — |
| `fail` | — | — | 0 |

### 4.3 网关路由转发层

#### 4.3.1 1000 连接 RPC 开启基准压测

- 稳态起止：2026-12-01 21:57:23～21:58:29。
- 连续采样区间：67 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 1000 | 1000 | — |
| `authenticated_conn` | 996 | 996 | — |
| `send_qps` | 1992 | 1992 | — |
| `recv_qps` | 1992 | 1995 | — |
| `avg_rtt_ms` | 17.6404 | 17.8269 | — |
| `p99_rtt_ms` | 43.956 | 56.291 | — |
| `max_rtt_ms` | 1514.9 | 1514.9 | — |
| `connect_success` | — | — | 0 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 0 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 0 |
| `login_success_count` | — | — | 0 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 0 |
| `reconnect_business_success_count` | — | — | 0 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 17.6404 | 17.8269 | — |
| `business_rtt_ms` | 27.7263 | 27.8116 | — |
| `total_rtt_ms` | 22.6833 | 22.7121 | — |
| `fail` | — | — | 0 |
| `rpc_sent_qps` | 996 | 996 | — |
| `rpc_response_qps` | 996 | 999 | — |
| `rpc_failed_total` | — | — | 0 |
| `rpc_timeout_total` | — | — | 0 |
| `rpc_avg_rtt_ms` | 27.7263 | 27.8116 | — |
| `rpc_p99_rtt_ms` | 69.5729 | 79.176 | — |

#### 4.3.2 1000 连接 RPC 开启稳定性综合压测

- 稳态起止：2026-12-01 22:39:29～22:40:08。
- 连续采样区间：40 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 405.975 | 406 | — |
| `authenticated_conn` | 5.975 | 6 | — |
| `send_qps` | 17.90 | 19 | — |
| `recv_qps` | 17.85 | 19 | — |
| `avg_rtt_ms` | 1.2003 | 1.2033 | — |
| `p99_rtt_ms` | 10.9898 | 11.016 | — |
| `max_rtt_ms` | 13.767 | 13.767 | — |
| `connect_success` | — | — | 4 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 4 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 233 |
| `login_success_count` | — | — | 233 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 4 |
| `reconnect_business_success_count` | — | — | 4 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 1.2003 | 1.2033 | — |
| `business_rtt_ms` | 5.3183 | 5.3362 | — |
| `total_rtt_ms` | 3.2965 | 3.305 | — |
| `fail` | — | — | 0 |
| `rpc_sent_qps` | 6.05 | 7 | — |
| `rpc_response_qps` | 6.025 | 7 | — |
| `rpc_failed_total` | — | — | 0 |
| `rpc_timeout_total` | — | — | 0 |
| `rpc_avg_rtt_ms` | 5.3183 | 5.3362 | — |
| `rpc_p99_rtt_ms` | 15.2438 | 15.279 | — |

#### 4.3.3 1000 连接 RPC 关闭基准压测

- 稳态起止：2026-12-01 18:33:53～18:34:38。
- 连续采样区间：46 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 1000 | 1000 | — |
| `authenticated_conn` | 996 | 996 | — |
| `send_qps` | 998.1304 | 1071 | — |
| `recv_qps` | 996 | 998 | — |
| `avg_rtt_ms` | 4.6847 | 4.7424 | — |
| `p99_rtt_ms` | 8.0001 | 8.941 | — |
| `max_rtt_ms` | 1939.26 | 1939.26 | — |
| `connect_success` | — | — | 0 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 0 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 0 |
| `login_success_count` | — | — | 0 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 0 |
| `reconnect_business_success_count` | — | — | 0 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 4.6847 | 4.7424 | — |
| `business_rtt_ms` | 0 | 0 | — |
| `total_rtt_ms` | 4.6847 | 4.7424 | — |
| `fail` | — | — | 0 |
| `rpc_sent_qps` | 0 | 0 | — |
| `rpc_response_qps` | 0 | 0 | — |
| `rpc_failed_total` | — | — | 0 |
| `rpc_timeout_total` | — | — | 0 |
| `rpc_avg_rtt_ms` | 0 | 0 | — |
| `rpc_p99_rtt_ms` | 0 | 0 | — |

#### 4.3.4 1000 连接 RPC 关闭稳定性综合压测

- 稳态起止：2026-12-01 20:59:07～21:00:02。
- 连续采样区间：56 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 406 | 406 | — |
| `authenticated_conn` | 6 | 6 | — |
| `send_qps` | 11.8393 | 12 | — |
| `recv_qps` | 11.8393 | 12 | — |
| `avg_rtt_ms` | 1.2211 | 1.233 | — |
| `p99_rtt_ms` | 9.0354 | 9.531 | — |
| `max_rtt_ms` | 13.1389 | 13.557 | — |
| `connect_success` | — | — | 3 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 3 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 330 |
| `login_success_count` | — | — | 330 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 3 |
| `reconnect_business_success_count` | — | — | 3 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 1.2211 | 1.233 | — |
| `business_rtt_ms` | 0 | 0 | — |
| `total_rtt_ms` | 1.2211 | 1.233 | — |
| `fail` | — | — | 0 |
| `rpc_sent_qps` | 0 | 0 | — |
| `rpc_response_qps` | 0 | 0 | — |
| `rpc_failed_total` | — | — | 0 |
| `rpc_timeout_total` | — | — | 0 |
| `rpc_avg_rtt_ms` | 0 | 0 | — |
| `rpc_p99_rtt_ms` | 0 | 0 | — |

#### 4.3.5 5000 连接 RPC 关闭稳定性综合压测

- 稳态起止：2026-12-01 21:39:27～21:40:29。
- 连续采样区间：63 秒。
- 指标来源：`stress_result.csv`。

| 指标 | 稳态均值 | 稳态最大值 | 稳态累计值 |
|---|---:|---:|---:|
| `active_tcp_conn` | 2006 | 2006 | — |
| `authenticated_conn` | 6 | 6 | — |
| `send_qps` | 11.8413 | 12 | — |
| `recv_qps` | 11.8254 | 12 | — |
| `avg_rtt_ms` | 1.2594 | 1.2656 | — |
| `p99_rtt_ms` | 11.0754 | 11.147 | — |
| `max_rtt_ms` | 22.539 | 22.539 | — |
| `connect_success` | — | — | 3 |
| `connect_fail` | — | — | 0 |
| `reconnect_tcp_count` | — | — | 3 |
| `kick_count` | — | — | 0 |
| `duplicate_login_count` | — | — | 0 |
| `login_response_count` | — | — | 372 |
| `login_success_count` | — | — | 372 |
| `login_fail_count` | — | — | 0 |
| `reconnect_response_count` | — | — | 3 |
| `reconnect_business_success_count` | — | — | 3 |
| `reconnect_business_fail_count` | — | — | 0 |
| `io_rtt_ms` | 1.2594 | 1.2656 | — |
| `business_rtt_ms` | 0 | 0 | — |
| `total_rtt_ms` | 1.2594 | 1.2656 | — |
| `fail` | — | — | 0 |
| `rpc_sent_qps` | 0 | 0 | — |
| `rpc_response_qps` | 0 | 0 | — |
| `rpc_failed_total` | — | — | 0 |
| `rpc_timeout_total` | — | — | 0 |
| `rpc_avg_rtt_ms` | 0 | 0 | — |
| `rpc_p99_rtt_ms` | 0 | 0 | — |


### 4.4 系统资源指标

系统指标为单次采集快照，非稳态均值；快照时间不与 CSV 稳态逐秒对齐。

#### 4.4.1 会话连接管理层

| 测试类型 | CPU | MEM | RSS MB | VIRT MB | FD | Threads | ESTABLISHED | TCP 总连接 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | 56.1% | 0.4% | 31.25 | 2699.38 | 912 | 39 | 2400 | 2510 |
| stability | 28.3% | 0.4% | 32.25 | 2699.38 | 533 | 39 | 528 | 2554 |

#### 4.4.2 消息异步调度层

| 目标连接数 | 测试类型 | CPU | MEM | RSS MB | VIRT MB | FD | Threads | ESTABLISHED | TCP 总连接 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | baseline | 12.6% | 0.3% | 28.88 | 1891.57 | 1077 | 42 | 2976 | 2980 |
| 1000 | stability | 5.5% | 0.3% | 28.25 | 1891.57 | 968 | 42 | 1842 | 3551 |
| 5000 | baseline | 83.2% | 0.8% | 67.75 | 1903.97 | 5085 | 42 | 15000 | 15002 |
| 5000 | stability | 2.1% | 0.7% | 60.88 | 1903.97 | 2091 | 42 | 6018 | 6032 |

#### 4.4.3 网关路由转发层

| 目标连接数 | RPC | 测试类型 | CPU | MEM | RSS MB | VIRT MB | FD | Threads | ESTABLISHED | TCP 总连接 |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 开启 | baseline | 43.5% | 0.6% | 52.12 | 3380.87 | 1091 | 62 | 3000 | 3002 |
| 1000 | 开启 | stability | 1.4% | 0.6% | 47.25 | 3373.84 | 497 | 62 | 1218 | 1232 |
| 5000 | 开启 | baseline | 185.0% | 1.3% | 104.24 | 3402.28 | 5091 | 62 | 15000 | 15002 |
| 5000 | 开启 | stability | 3.3% | 1.0% | 80.25 | 3387.22 | 2097 | 62 | 6018 | 6020 |
| 10000 | 开启 | baseline | 118.0% | 2.7% | 209.94 | 3446.71 | 10386 | 62 | 29118 | 34117 |
| 10000 | 开启 | stability | 3.7% | 1.5% | 121.88 | 3401.55 | 4097 | 62 | 12018 | 12022 |
| 1000 | 关闭 | baseline | 3.8% | 0.6% | 47.62 | 3372.84 | 1091 | 62 | 3000 | 3002 |
| 1000 | 关闭 | stability | 1.4% | 0.5% | 45.50 | 3364.80 | 497 | 62 | 1218 | 1224 |
| 5000 | 关闭 | baseline | 76.1% | 1.1% | 86.50 | 3378.18 | 5091 | 62 | 15000 | 15002 |
| 5000 | 关闭 | stability | 3.0% | 1.0% | 79.12 | 3378.18 | 2097 | 62 | 6018 | 6028 |

### 4.5 FINAL 计数补充记录

#### 4.5.1 会话连接管理层

| 测试类型 | connect_success | connect_fail | reconnect | send | recv | kick | duplicate_login | fail |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline | 1107 | 0 | 107 | 1171635 | 1121125 | 164 | 164 | 0 |
| stability | 15146 | 0 | 14146 | 74907 | 2441 | 543 | 543 | 0 |

#### 4.5.2 消息异步调度层

| 目标连接数 | 测试类型 | 连接成功 | TCP 重连 | Kick | 重复登录 | 登录响应 | 登录成功 | 登录失败 | 重连响应 | 重连业务成功 | 重连业务失败 | fail |
|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | baseline | 1000 | 0 | 9 | 0 | — | — | — | — | — | — | 0 |
| 1000 | stability | 10660 | 9660 | 117 | 117 | — | — | — | — | — | — | 0 |
| 5000 | baseline | 5000 | 0 | 0 | 0 | 5000 | 4996 | 4 | 0 | 0 | 0 | 0 |
| 5000 | stability | 5030 | 30 | 2994 | 2994 | 8696 | 6696 | 2000 | 30 | 23 | 7 | 0 |

#### 4.5.3 网关路由转发层

| 目标连接数 | RPC | 测试类型 | 连接成功 | TCP 重连 | Kick | 重复登录 | 登录响应 | 登录成功 | 登录失败 | 重连响应 | 重连业务成功 | 重连业务失败 | RPC 发送 | RPC 响应 | RPC 失败 | RPC 超时 | fail |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 | 开启 | baseline | 1000 | 0 | 0 | 0 | 1000 | 996 | 4 | 0 | 0 | 0 | 614390 | 614084 | 4577 | 0 | 0 |
| 1000 | 开启 | stability | 1024 | 24 | 594 | 594 | 4858 | 4458 | 400 | 24 | 23 | 1 | 4465 | 3865 | 600 | 5 | 0 |
| 5000 | 开启 | baseline | 5000 | 0 | 0 | 0 | 5000 | 4996 | 4 | 0 | 0 | 0 | 2899819 | 2888598 | 2190113 | 11221 | 0 |
| 5000 | 开启 | stability | 5026 | 26 | 2994 | 2994 | 8605 | 6605 | 2000 | 26 | 15 | 11 | 6558 | 3604 | 2954 | 0 | 0 |
| 10000 | 开启 | baseline | 642098 | 632098 | 0 | 0 | 10000 | 9996 | 4 | 448429 | 448429 | 0 | 2481410 | 71630 | 2410437 | 652994 | 0 |
| 10000 | 开启 | stability | 10027 | 27 | 5994 | 5994 | 13693 | 9693 | 4000 | 27 | 18 | 9 | 9538 | 3697 | 5841 | 0 | 0 |
| 1000 | 关闭 | baseline | 1000 | 0 | 0 | 0 | 1000 | 996 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 1000 | 关闭 | stability | 1019 | 19 | 594 | 594 | 4911 | 4511 | 400 | 19 | 19 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5000 | 关闭 | baseline | 5000 | 0 | 0 | 0 | 5000 | 4996 | 4 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| 5000 | 关闭 | stability | 5028 | 28 | 2994 | 2994 | 7601 | 5601 | 2000 | 28 | 18 | 10 | 0 | 0 | 0 | 0 | 0 |

## 5. 性能观测结果

### 5.1 网关路由转发层配置观测

#### 5.1.1 1000 连接基准压测

观测条件：

- 目标连接数：1000。
- UID 模式：独立唯一 UID。
- 随机断线：关闭。
- 人工延迟：关闭。
- 重复登录：关闭。
- RPC 关闭组：`rpc_interval_ms=0`。
- RPC 开启组：`rpc_interval_ms=1000`。
- 两组均存在连续区间。

| 指标 | RPC 关闭 | RPC 开启 | 开启相对关闭变化率 |
|---|---:|---:|---:|
| `active_tcp_conn` | 1000 | 1000 | 0.00% |
| `authenticated_conn` | 996 | 996 | 0.00% |
| `send_qps` | 998.1304 | 1992 | +99.57% |
| `recv_qps` | 996 | 1992 | +100.00% |
| `avg_rtt_ms` | 4.6847 | 17.6404 | +276.55% |
| `p99_rtt_ms` | 8.0001 | 43.956 | +449.45% |
| `max_rtt_ms` | 1939.26 | 1514.9 | -21.88% |
| `io_rtt_ms` | 4.6847 | 17.6404 | +276.55% |
| `business_rtt_ms` | 0 | 27.7263 | — |
| `total_rtt_ms` | 4.6847 | 22.6833 | +384.20% |
| `rpc_sent_qps` | 0 | 996 | — |
| `rpc_response_qps` | 0 | 996 | — |
| `rpc_avg_rtt_ms` | 0 | 27.7263 | — |
| `rpc_p99_rtt_ms` | 0 | 69.5729 | — |

计数类指标：

| 指标 | RPC 关闭累计值 | RPC 开启累计值 |
|---|---:|---:|
| `connect_success` | 0 | 0 |
| `connect_fail` | 0 | 0 |
| `reconnect_tcp_count` | 0 | 0 |
| `kick_count` | 0 | 0 |
| `duplicate_login_count` | 0 | 0 |
| `login_response_count` | 0 | 0 |
| `login_success_count` | 0 | 0 |
| `login_fail_count` | 0 | 0 |
| `reconnect_response_count` | 0 | 0 |
| `reconnect_business_success_count` | 0 | 0 |
| `reconnect_business_fail_count` | 0 | 0 |
| `fail` | 0 | 0 |
| `rpc_failed_total` | 0 | 0 |
| `rpc_timeout_total` | 0 | 0 |

#### 5.1.2 1000 连接稳定性综合压测

观测条件：

- 目标连接数：1000。
- UID 模式：循环 10 个 UID。
- 随机断线：开启。
- 人工延迟：开启。
- 重复登录：开启。
- RPC 关闭组：`rpc_interval_ms=0`。
- RPC 开启组：`rpc_interval_ms=1000`。
- 两组均存在连续稳态区间。

| 指标 | RPC 关闭 | RPC 开启 | 开启相对关闭变化率 |
|---|---:|---:|---:|
| `active_tcp_conn` | 406 | 405.975 | -0.01% |
| `authenticated_conn` | 6 | 5.975 | -0.42% |
| `send_qps` | 11.8393 | 17.90 | +51.19% |
| `recv_qps` | 11.8393 | 17.85 | +50.77% |
| `avg_rtt_ms` | 1.2211 | 1.2003 | -1.70% |
| `p99_rtt_ms` | 9.0354 | 10.9898 | +21.63% |
| `max_rtt_ms` | 13.1389 | 13.767 | +4.78% |
| `io_rtt_ms` | 1.2211 | 1.2003 | -1.70% |
| `business_rtt_ms` | 0 | 5.3183 | — |
| `total_rtt_ms` | 1.2211 | 3.2965 | +169.96% |
| `rpc_sent_qps` | 0 | 6.05 | — |
| `rpc_response_qps` | 0 | 6.025 | — |
| `rpc_avg_rtt_ms` | 0 | 5.3183 | — |
| `rpc_p99_rtt_ms` | 0 | 15.2438 | — |

计数类指标：

| 指标 | RPC 关闭累计值 | RPC 开启累计值 |
|---|---:|---:|
| `connect_success` | 3 | 4 |
| `connect_fail` | 0 | 0 |
| `reconnect_tcp_count` | 3 | 4 |
| `kick_count` | 0 | 0 |
| `duplicate_login_count` | 0 | 0 |
| `login_response_count` | 330 | 233 |
| `login_success_count` | 330 | 233 |
| `login_fail_count` | 0 | 0 |
| `reconnect_response_count` | 3 | 4 |
| `reconnect_business_success_count` | 3 | 4 |
| `reconnect_business_fail_count` | 0 | 0 |
| `fail` | 0 | 0 |
| `rpc_failed_total` | 0 | 0 |
| `rpc_timeout_total` | 0 | 0 |

## 6. 观测结果与瓶颈

### 6.1 会话连接管理层

- 基准压测 CSV 中存在连接数平台及持续变化的 RTT 序列。
- 稳定性综合压测 CSV 存在采样间隔不连续。
- `kick_count` 与 `duplicate_login_count` 在稳定性综合压测中均有累计记录。
- 两组测试的系统指标均包含 CPU、内存、FD、线程及 TCP 连接快照。

### 6.2 消息异步调度层

- 1000 连接基准压测存在连接数逐步变化及 RTT 持续变化的时间序列。
- 1000 连接稳定性综合压测的 CSV 采样间隔为 13～18 秒。
- 5000 连接基准压测存在 WorkerQueue Pending 峰值记录。
- 5000 连接稳定性综合压测存在 WorkerQueue Pending 和 Dispatch Failed 记录。
- Prometheus 导出包含 WorkerQueue、ResponseQueue、Handler、Redis、MySQL 指标。
- 5000 连接基准压测系统快照包含较高 CPU 占用记录。

### 6.3 网关路由转发层

- 1000 连接 RPC 开启基准压测包含持续 RPC 请求及响应记录。
- 5000 连接 RPC 开启基准压测包含 RPC In Flight、RPC 失败及超时记录。
- 10000 连接 RPC 开启基准压测存在 WorkerQueue Pending、MessageBus 拒绝、RPC 失败记录。
- 10000 连接 RPC 开启基准压测的 WorkerQueue Pending 时间序列达到队列容量数值。
- 10000 连接 RPC 开启稳定性综合压测包含 Dispatch Failed 和 RPC 请求记录。
- RPC 关闭对照组的 RPC 发送、响应、失败和超时计数均为零。
- GameServer 健康节点数存在 Prometheus 时间序列记录。
- 系统快照中存在不同连接规模下的 CPU、RSS、FD 和 TCP 连接记录。

### 6.4 Prometheus Histogram 结果

Histogram P95 按对应 CSV 稳态时间窗口计算，单位为 ms。

#### 消息异步调度层

| 测试用例 | Handler P95 | WorkerQueue 等待 P95 | ResponseQueue 等待 P95 | Redis 操作 P95 | MySQL 查询 P95 |
|---|---:|---:|---:|---:|---:|
| 5000 连接稳定性综合压测 | 2.448 | 9.216 | 0.950 | 0.950 | 2.259 |

#### 网关路由转发层

| 测试用例 | Handler P95 | WorkerQueue 等待 P95 | ResponseQueue 等待 P95 | Redis 操作 P95 | MySQL 查询 P95 | RPC P95 |
|---|---:|---:|---:|---:|---:|---:|
| 1000 连接 RPC 开启基准压测 | 0.951 | 22.562 | 0.977 | — | — | 45.627 |
| 1000 连接 RPC 开启稳定性综合压测 | 2.300 | 8.714 | 0.950 | 0.950 | 2.114 | 4.575 |

### 6.5 资源开销汇总

系统资源指标为压测稳态采集快照。

#### 1000 连接基准负载
| 模块 | CPU 占比 | RSS (MB) | VIRT (MB) | FD 数量 | Threads | 相对会话连接管理层 CPU 变化 | 相对会话连接管理层 RSS 变化 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 会话连接管理层 | 56.1% | 31.25 | 2699.38 | 912 | 39 | - | - |
| 消息异步调度层 | 12.6% | 28.88 | 1891.57 | 1077 | 42 | -77.5% | -7.6% |
| 网关路由转发层（RPC 开启） | 43.5% | 52.12 | 3380.87 | 1091 | 62 | -22.5% | +66.8% |
| 网关路由转发层（RPC 关闭） | 3.8% | 47.62 | 3372.84 | 1091 | 62 | -93.2% | +52.4% |

#### 1000 连接稳定性负载
| 模块 | CPU 占比 | RSS (MB) | VIRT (MB) | FD 数量 | Threads | 相对会话连接管理层 CPU 变化 | 相对会话连接管理层 RSS 变化 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 会话连接管理层 | 28.3% | 32.25 | 2699.38 | 533 | 39 | - | - |
| 消息异步调度层 | 5.5% | 28.25 | 1891.57 | 968 | 42 | -80.6% | -12.4% |
| 网关路由转发层（RPC 开启） | 1.4% | 47.25 | 3373.84 | 497 | 62 | -95.1% | +46.5% |
| 网关路由转发层（RPC 关闭） | 1.4% | 45.50 | 3364.80 | 497 | 62 | -95.1% | +41.1% |

#### 高连接规模观测
| 模块 | 目标连接数 | 测试类型 | CPU 占比 | RSS (MB) | VIRT (MB) | FD 数量 | Threads |
|---|---:|---|---:|---:|---:|---:|---:|
| 消息异步调度层 | 5000 | baseline | 83.2% | 67.75 | 1903.97 | 5085 | 42 |
| 消息异步调度层 | 5000 | stability | 2.1% | 60.88 | 1903.97 | 2091 | 42 |
| 网关路由转发层（RPC 开启） | 5000 | baseline | 185.0% | 104.24 | 3402.28 | 5091 | 62 |
| 网关路由转发层（RPC 开启） | 5000 | stability | 3.3% | 80.25 | 3387.22 | 2097 | 62 |
| 网关路由转发层（RPC 开启） | 10000 | baseline | 118.0% | 209.94 | 3446.71 | 10386 | 62 |
| 网关路由转发层（RPC 开启） | 10000 | stability | 3.7% | 121.88 | 3401.55 | 4097 | 62 |
| 网关路由转发层（RPC 关闭） | 5000 | baseline | 76.1% | 86.50 | 3378.18 | 5091 | 62 |
| 网关路由转发层（RPC 关闭） | 5000 | stability | 3.0% | 79.12 | 3378.18 | 2097 | 62 |

### 6.6 瓶颈定位与原因分析

#### 队列与消息分发瓶颈
高连接基准压测中，WorkerQueue Pending 出现明显堆积；在 10000 连接、RPC 开启的基准用例下，队列达到容量上限，说明消息流入速率高于 Worker 的消费速率，请求排队并引入排队延迟。持续过载时 MessageBus 执行限流，指标 gateway_message_bus_rejected_total 计数上涨，作为网关过载保护机制。
Dispatch Failed 集中出现在包含重连、重复登录的稳定性扰动场景，一般由会话状态变更、登录冲突、路由目标节点不可用等业务状态问题引发，不属于单纯 CPU 资源耗尽。

#### RPC 链路瓶颈
网关路由转发层启用 RPC 后，端到端延迟明显上升，延迟主要来自 RPC 调用链路。高并发基准压测中观测到较多 RPC In Flight、RPC 失败与 RPC 超时，成因包括下游 GameServer 处理能力饱和、RPC 请求并发堆积、RPC 超时参数与下游实际处理耗时不匹配。关闭 RPC 的对照用例在同等连接规模下，QPS、CPU 占用、延迟指标均更优，证明 RPC 链路是转发路径上的主要开销点。

#### 文件描述符与连接资源瓶颈
FD 数量随活跃 TCP 连接数近似线性增长。10000 连接基准场景下 FD 达到 10386，已接近文件描述符上限风险区间。本网关模型中，客户端长连接、RPC 通道、各类中间件连接均占用 FD，在大规模长连接业务下，文件描述符是核心资源约束之一。

#### CPU 消耗特征
高连接基准压测阶段 CPU 负载较高，开销集中在 TCP 收发、协议编解码、会话状态维护、RPC 序列化及下游调用。稳定性综合压测以低频心跳、断线重连、重复登录等扰动事件为主，请求吞吐低，因此快照 CPU 数值偏低，该值不代表网关极限吞吐能力。

#### 延迟组成分析
开启 RPC 的场景下，平均延迟与 P99 延迟均显著抬升。延迟构成包含 IO 收发耗时、Worker 队列排队耗时、业务处理耗时、RPC 往返耗时。Histogram 指标显示 WorkerQueue 排队是延迟放大的重要因素；少量 max_rtt 瞬时尖刺尚未精确定根，潜在来源包括 WSL 虚拟化调度抖动、偶发锁竞争、慢速外部调用或系统瞬时抢占。

#### 测试边界说明
本次压测客户端与服务端部署在同一 WSL 环境，压测负载会抢占宿主机计算资源，因此测得的极限吞吐与延迟仅为该受限环境下的观测值，不等同于独立物理服务器的性能上限。链路可观测层（完整 TraceId 链路追踪）尚未实现，无法做更细粒度的跨服务耗时拆解。

## 7. 数据来源与局限

### 7.1 原始数据文件

| 数据类型 | 文件 | 数量 |
|---|---|---:|
| 压测时间序列 | `stress_result.csv` | 16 |
| 系统指标 | `系统指标.txt` | 16 |
| Prometheus 原始导出 | `gateway_metrics_*.csv` | 10 |
| Prometheus 导出信息 | `gateway_metrics_*_info.txt` | 10 |
| Prometheus Graph | PNG | 70 |

### 7.2 CSV 字段差异

| 数据来源 | 字段数量 | 指标集合 |
|---|---:|---|
| 会话连接管理层 | 16 | 连接、收发、RTT、重连、Kick、重复登录 |
| 消息异步调度层 | 23 | TCP 连接、认证连接、收发、RTT、登录、重连、调度 |
| 网关路由转发层 | 29 | TCP 连接、认证连接、收发、RTT、登录、重连、RPC |

各模块 CSV 字段集合独立，稳态统计表按对应 CSV 字段生成。

### 7.3 时间序列采样情况

CSV 时间戳差值统计，单位为秒。

| 数据来源 | 记录数 | 最小间隔 | 最大间隔 | 重复时间戳条数 | 时间戳回退条数 | 大于 1 秒间隔 |
|---|---:|---:|---:|---:|---:|---:|
| 会话连接管理层 1000 基准 | 700 | -2 | 2 | 0 | 21 | 1 |
| 会话连接管理层 1000 稳定性 | 95 | 4 | 10 | 0 | 0 | 94 |
| 消息异步调度层 1000 基准 | 585 | 1 | 2 | 0 | 0 | 2 |
| 消息异步调度层 1000 稳定性 | 42 | 13 | 18 | 0 | 0 | 41 |
| 消息异步调度层 5000 基准 | 634 | -1 | 2 | 4 | 16 | 1 |
| 消息异步调度层 5000 稳定性 | 624 | -1 | 2 | 1 | 18 | 4 |
| 网关路由转发层 10000 基准 | 544 | -1 | 3 | 4 | 15 | 106 |
| 网关路由转发层 10000 稳定性 | 632 | -2 | 2 | 0 | 19 | 2 |
| 网关路由转发层 1000 基准 | 617 | -1 | 2 | 14 | 4 | 4 |
| 网关路由转发层 1000 稳定性 | 644 | -1 | 2 | 18 | 1 | 1 |
| 网关路由转发层 5000 基准 | 585 | 0 | 2 | 15 | 0 | 4 |
| 网关路由转发层 5000 稳定性 | 608 | -2 | 2 | 16 | 1 | 1 |
| 网关路由转发层 RPC 关闭 1000 基准 | 619 | -1 | 2 | 4 | 14 | 4 |
| 网关路由转发层 RPC 关闭 1000 稳定性 | 653 | -3 | 2 | 7 | 12 | 5 |
| 网关路由转发层 RPC 关闭 5000 基准 | 638 | -1 | 2 | 8 | 12 | 4 |
| 网关路由转发层 RPC 关闭 5000 稳定性 | 442 | -1 | 2 | 10 | 3 | 5 |

### 7.4 Prometheus 采样情况

| 数据来源 | 采集时间 | 采样间隔 | Series 数量 | Sample 数量 |
|---|---|---:|---:|---:|
| 消息异步调度层 1000 baseline | 11-15 22:42～22:54 | 15 秒 | 90 | 4410 |
| 消息异步调度层 1000 stability | 11-16 16:28～16:40 | 15 秒 | 90 | 4410 |
| 消息异步调度层 5000 baseline | 11-17 17:27～17:39 | 15 秒 | 90 | 4410 |
| 消息异步调度层 5000 stability | 11-17 18:01～18:13 | 15 秒 | 90 | 4410 |
| 网关路由转发层 10000 baseline | 12-02 16:07～16:19 | 15 秒 | 111 | 5439 |
| 网关路由转发层 10000 stability | 12-02 16:26～16:38 | 15 秒 | 111 | 5439 |
| 网关路由转发层 1000 baseline | 12-01 21:52～22:04 | 15 秒 | 111 | 5439 |
| 网关路由转发层 1000 stability | 12-01 22:29～22:41 | 15 秒 | 111 | 5439 |
| 网关路由转发层 5000 baseline | 12-01 22:46～22:58 | 15 秒 | 111 | 5439 |
| 网关路由转发层 5000 stability | 12-01 23:21～23:33 | 15 秒 | 111 | 5328 |

### 7.5 Prometheus 指标集合

#### 消息异步调度层

共 40 个指标名称。

| 指标分类 | Prometheus 指标 |
|---|---|
| 连接及会话 | `gateway_connections`、`gateway_sessions` |
| 消息分发 | `gateway_dispatch_completed_total`、`gateway_dispatch_failed_total` |
| 登录及重连 | `gateway_login_success`、`gateway_login_fail`、`gateway_reconnect_success`、`gateway_reconnect_fail` |
| 心跳及踢除 | `gateway_heartbeat_timeout`、`gateway_kick_total` |
| MessageBus | `gateway_message_bus_accepted_total`、`gateway_message_bus_rejected_total` |
| WorkerQueue | `gateway_worker_active`、`gateway_worker_queue_pending`、`gateway_worker_queue_wait_seconds_bucket`、`gateway_worker_queue_wait_seconds_count`、`gateway_worker_queue_wait_seconds_sum` |
| Handler | `gateway_handler_duration_seconds_bucket`、`gateway_handler_duration_seconds_count`、`gateway_handler_duration_seconds_sum` |
| ResponseQueue | `gateway_response_queue_pending`、`gateway_response_enqueue_rejected_total`、`gateway_response_queue_wait_seconds_bucket`、`gateway_response_queue_wait_seconds_count`、`gateway_response_queue_wait_seconds_sum` |
| Redis | `gateway_redis_operation_duration_seconds_bucket`、`gateway_redis_operation_duration_seconds_count`、`gateway_redis_operation_duration_seconds_sum` |
| MySQL | `gateway_mysql_query_duration_seconds_bucket`、`gateway_mysql_query_duration_seconds_count`、`gateway_mysql_query_duration_seconds_sum` |
| 网络收发 | `gateway_recv_bytes`、`gateway_recv_packets`、`gateway_send_bytes`、`gateway_send_packets` |
| Prometheus 抓取 | `scrape_duration_seconds`、`scrape_samples_post_metric_relabeling`、`scrape_samples_scraped`、`scrape_series_added`、`up` |

#### 网关路由转发层

共 51 个指标名称。

包含消息异步调度层的指标集合，并增加：

| 指标分类 | Prometheus 指标 |
|---|---|
| GameServer 节点 | `gateway_gameserver_nodes`、`gateway_gameserver_healthy_nodes` |
| RPC 请求 | `gateway_rpc_requests_total` |
| RPC 成功 | `gateway_rpc_success_total` |
| RPC 失败 | `gateway_rpc_failed_total` |
| RPC 业务失败 | `gateway_rpc_business_failed_total` |
| RPC 超时 | `gateway_rpc_timeout_total` |
| RPC In Flight | `gateway_rpc_inflight` |
| RPC Histogram | `gateway_rpc_duration_seconds_bucket`、`gateway_rpc_duration_seconds_count`、`gateway_rpc_duration_seconds_sum` |

### 7.6 Prometheus 原始导出指标

本节展示 Prometheus 导出原始数据：取值为各采集窗口内 Gauge 的最大值、Counter 的首尾增量。该结果不等同于稳态窗口统计指标。

#### 消息异步调度层

| 测试用例 | Connections 最大值 | Sessions 最大值 | Worker Pending 最大值 | Response Pending 最大值 | Dispatch Completed 增量 | Dispatch Failed 增量 | MessageBus Accepted 增量 | MessageBus Rejected 增量 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 baseline | 1000 | 996 | 0 | 3 | 583436 | 0 | 583436 | 0 |
| 1000 stability | 883 | 6 | 312 | 1 | 42955 | 19447 | 62402 | 0 |
| 5000 baseline | 5000 | 4996 | 15456 | 6 | 3156063 | 0 | 3156063 | 0 |
| 5000 stability | 4309 | 6 | 4194 | 0 | 12289 | 1022 | 13311 | 0 |

#### 网关路由转发层

| 测试用例 | Connections 最大值 | Sessions 最大值 | Worker Pending 最大值 | Response Pending 最大值 | RPC In Flight 最大值 | Dispatch Completed 增量 | Dispatch Failed 增量 | MessageBus Accepted 增量 | MessageBus Rejected 增量 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1000 baseline | 1000 | 996 | 170 | 8 | 184 | 1229543 | 0 | 1229543 | 0 |
| 1000 stability | 753 | 6 | 855 | 1 | 0 | 12476 | 726 | 13202 | 0 |
| 5000 baseline | 5000 | 4996 | 49572 | 25 | 3045 | 5784600 | 0 | 5784600 | 0 |
| 5000 stability | 2006 | 6 | 0 | 0 | 0 | 15717 | 3935 | 19652 | 0 |
| 10000 baseline | 10069 | 9996 | 65536 | 6 | 266 | 697606 | 4383886 | 4246352 | 835140 |
| 10000 stability | 6083 | 6 | 8429 | 0 | 0 | 20980 | 7574 | 28554 | 0 |

RPC Counter 原始导出增量：

| 测试用例 | RPC Requests | RPC Success | RPC Failed | RPC Timeout |
|---|---:|---:|---:|---:|
| 1000 baseline | 614390 | 610119 | 4271 | 3247 |
| 1000 stability | 3871 | 3871 | 0 | 0 |
| 5000 baseline | 2899819 | 711397 | 2188422 | 947336 |
| 5000 stability | 3609 | 3609 | 0 | 0 |
| 10000 baseline | 120257 | 119235 | 1022 | 1022 |
| 10000 stability | 3701 | 3701 | 0 | 0 |

### 7.7 Prometheus Graph 附件清单

Graph 文件均保留为原始 PNG 附件。

#### 消息异步调度层

每个连接规模及测试类型包含以下 Graph：

- 连接数变化（Connections）。
- WorkerQueue Pending。
- Handler P95（业务处理耗时）。
- ResponseQueue Pending。
- 分发失败速率（Dispatch Failed Rate）。
- Redis 操作 P95。
- MySQL 查询 P95。

| 目标连接数 | baseline Graph | stability Graph |
|---:|---:|---:|
| 1000 | 7 张 | 7 张 |
| 5000 | 7 张 | 7 张 |

合计：28 张。

#### 网关路由转发层

每个连接规模及测试类型包含以下 Graph：

- RPC QPS。
- RPC P95 延迟。
- RPC 传输失败率。
- RPC 超时率。
- RPC 业务失败率。
- RPC In Flight。
- GameServer 健康节点数。

| 目标连接数 | baseline Graph | stability Graph |
|---:|---:|---:|
| 1000 | 7 张 | 7 张 |
| 5000 | 7 张 | 7 张 |
| 10000 | 7 张 | 7 张 |

合计：42 张。

全部 Graph 合计：70 张。


## 8. 附录：全部迭代版本原始压测命令

### 8.1 会话连接管理层

#### 基准压测

```bash
./stress_client 1000 1000 127.0.0.1 8080
```

#### 稳定性综合压测

```bash
./stress_client 1000 1000 127.0.0.1 8080 1 1 1
```

### 8.2 消息异步调度层

#### 1000 连接基准压测

```bash
./stress_client 1000 1000 127.0.0.1 8080
```

#### 5000 连接基准压测

```bash
./stress_client 5000 1000 127.0.0.1 8080
```

#### 1000 连接稳定性综合压测

```bash
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1
```

#### 5000 连接稳定性综合压测

```bash
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1
```

### 8.3 网关路由转发层

#### RPC 开启：基准压测

1000 连接：

```bash
./stress_client 1000 1000 127.0.0.1 8080 3 0 0 0 1000
```

5000 连接：

```bash
./stress_client 5000 1000 127.0.0.1 8080 3 0 0 0 1000
```

10000 连接：

```bash
./stress_client 10000 1000 127.0.0.1 8080 3 0 0 0 1000
```

#### RPC 开启：稳定性综合压测

1000 连接：

```bash
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1 1000
```

5000 连接：

```bash
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1 1000
```

10000 连接：

```bash
./stress_client 10000 1000 127.0.0.1 8080 2 1 1 1 1000
```

#### RPC 关闭：基准压测

1000 连接：

```bash
./stress_client 1000 1000 127.0.0.1 8080
```

5000 连接：

```bash
./stress_client 5000 1000 127.0.0.1 8080
```

#### RPC 关闭：稳定性综合压测

1000 连接：

```bash
./stress_client 1000 1000 127.0.0.1 8080 2 1 1 1
```

5000 连接：

```bash
./stress_client 5000 1000 127.0.0.1 8080 2 1 1 1
```


