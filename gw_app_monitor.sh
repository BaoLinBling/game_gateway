
#!/usr/bin/env bash
# Game Gateway application metrics monitor.
# System metrics (CPU/RSS/FD/threads/TCP) remain in ./gw_monitor.sh.
# Usage: ./gw_app_monitor.sh
# Optional: METRICS_URL=http://127.0.0.1:9090/metrics INTERVAL=2 ./gw_app_monitor.sh

set -uo pipefail

METRICS_URL="${METRICS_URL:-http://127.0.0.1:9090/metrics}"
INTERVAL="${INTERVAL:-2}"
CURL_TIMEOUT="${CURL_TIMEOUT:-3}"

command -v curl >/dev/null 2>&1 || { echo "错误：请先安装 curl"; exit 1; }
command -v awk  >/dev/null 2>&1 || { echo "错误：未找到 awk"; exit 1; }
awk -v n="$INTERVAL" 'BEGIN {exit !(n > 0)}' || { echo "错误：INTERVAL 必须大于 0"; exit 1; }

declare -A METRICS=()
declare -A PREV=()
declare -A PREV_TS=()

value_of() {
    local name="$1"
    if [[ -n "${METRICS[$name]+x}" ]]; then
        printf '%s' "${METRICS[$name]}"
    else
        printf 'N/A'
    fi
}

rate_of() {
    local name="$1" now="$2"
    local cur="${METRICS[$name]:-}"
    local old="${PREV[$name]:-}"
    local old_ts="${PREV_TS[$name]:-}"

    if [[ -z "$cur" ]]; then
        printf 'N/A'
        return
    fi

    if [[ -z "$old" || -z "$old_ts" || "$now" -le "$old_ts" ]]; then
        printf 'warming up'
        return
    fi

    awk -v c="$cur" -v p="$old" -v dt="$((now-old_ts))" 'BEGIN {
        d=c-p
        if (d<0) d=0
        if (dt>0) printf "%.2f/s", d/dt
        else printf "N/A"
    }'
}

gauge() {
    printf '  %-30s %s\n' "$1" "$(value_of "$2")"
}

counter() {
    printf '  %-22s total=%-14s rate=%s\n' \
        "$1" "$(value_of "$2")" "$(rate_of "$2" "$3")"
}

histogram() {
    local label="$1" base="$2"
    local count="${METRICS[${base}_count]:-}"
    local sum="${METRICS[${base}_sum]:-}"

    if [[ -z "$count" || -z "$sum" ]]; then
        printf '  %-28s N/A (metric not exported)\n' "$label"
    elif [[ "$count" == "0" ]]; then
        printf '  %-28s samples=0 | avg=N/A | p95=N/A\n' "$label"
    else
        local avg target bucket val selected=">1s"
        avg="$(awk -v s="$sum" -v c="$count" 'BEGIN {
            printf "%.3f ms", s/c*1000
        }')"

        target="$(awk -v c="$count" 'BEGIN {
            printf "%.0f", c*0.95+0.999999
        }')"

        for bucket in 0.001 0.0025 0.005 0.01 0.025 0.05 0.1 0.25 0.5 1.0 +Inf; do
            bucket_key="${base}_bucket{le=\"${bucket}\"}"
            val="${METRICS[$bucket_key]:-}"

            [[ -z "$val" ]] && continue

            if awk -v v="$val" -v t="$target" 'BEGIN {
                exit !(v>=t)
            }'; then
                selected="$bucket"
                break
            fi
        done

        printf '  %-28s samples=%-9s avg=%-12s p95_bucket<=%ss\n' \
            "$label" "$count" "$avg" "$selected"
    fi
}

while true; do
    scrape_start="$(date +%s)"
    payload="$(curl -fsS --max-time "$CURL_TIMEOUT" "$METRICS_URL" 2>/dev/null)"
    curl_rc=$?
    scrape_end="$(date +%s)"

    if [[ "$curl_rc" -ne 0 || -z "$payload" ]]; then
        clear 2>/dev/null || true
        echo '====================== GAME GATEWAY APP MONITOR ======================'
        echo "错误：无法获取 $METRICS_URL"
        echo '请确认 game_gateway 正在运行，且 9090 指标端口可访问。'
        echo "将在 ${INTERVAL}s 后重试；Ctrl+C 退出。"
        sleep "$INTERVAL"
        continue
    fi

    METRICS=()

    while read -r name val _; do
        [[ -z "${name:-}" || "$name" == \#* || -z "${val:-}" ]] && continue
        METRICS["$name"]="$val"
    done < <(printf '%s\n' "$payload")

    now="$(date +%s)"

    clear 2>/dev/null || true

    echo '====================== GAME GATEWAY APP MONITOR ======================'
    echo "时间：$(date '+%Y-%m-%d %H:%M:%S')"
    echo "数据源：$METRICS_URL"
    echo "刷新间隔：${INTERVAL}s | 本次抓取耗时：$((scrape_end-scrape_start))s | Ctrl+C 退出"
    echo '-----------------------------------------------------------------------'

    echo
    echo '[1] Gateway'
    gauge '当前 TCP Connections' gateway_connections
    gauge '当前 Online Sessions' gateway_sessions

    echo
    echo '[2] Network'
    counter 'Recv Packets' gateway_recv_packets "$now"
    counter 'Send Packets' gateway_send_packets "$now"
    counter 'Recv Bytes' gateway_recv_bytes "$now"
    counter 'Send Bytes' gateway_send_bytes "$now"

    echo
    echo '[3] WorkerQueue / MessageBus'
    gauge 'Worker Pending' gateway_worker_queue_pending
    gauge 'Worker Active' gateway_worker_active
    counter 'MessageBus Accepted' gateway_message_bus_accepted_total "$now"
    counter 'MessageBus Rejected' gateway_message_bus_rejected_total "$now"

    echo
    echo '[4] ResponseQueue'
    gauge 'Response Pending' gateway_response_queue_pending
    counter 'Enqueue Rejected' gateway_response_enqueue_rejected_total "$now"

    echo
    echo '[5] Dispatcher'
    counter 'Dispatch Completed' gateway_dispatch_completed_total "$now"
    counter 'Dispatch Failed' gateway_dispatch_failed_total "$now"

    echo
    echo '[6] GameServer RPC / Nodes'
    gauge 'Registered GameServer Nodes' gateway_gameserver_nodes
    gauge 'Healthy GameServer Nodes' gateway_gameserver_healthy_nodes
    gauge 'RPC In Flight' gateway_rpc_inflight
    counter 'RPC Requests' gateway_rpc_requests_total "$now"
    counter 'RPC Success' gateway_rpc_success_total "$now"
    counter 'RPC Failed' gateway_rpc_failed_total "$now"
    counter 'RPC Business Failed' gateway_rpc_business_failed_total "$now"
    counter 'RPC Timeout' gateway_rpc_timeout_total "$now"

    echo
    echo '[7] Login / Session'
    counter 'Login Success' gateway_login_success "$now"
    counter 'Login Failed' gateway_login_fail "$now"
    counter 'Reconnect Success' gateway_reconnect_success "$now"
    counter 'Reconnect Failed' gateway_reconnect_fail "$now"
    counter 'Kick Total' gateway_kick_total "$now"
    counter 'Heartbeat Timeout' gateway_heartbeat_timeout "$now"

    echo
    echo '[8] Latency Histograms'
    histogram 'WorkerQueue Wait' gateway_worker_queue_wait_seconds
    histogram 'Handler Duration' gateway_handler_duration_seconds
    histogram 'ResponseQueue Wait' gateway_response_queue_wait_seconds
    histogram 'Redis Operation' gateway_redis_operation_duration_seconds
    histogram 'MySQL Query' gateway_mysql_query_duration_seconds
    histogram 'Gateway -> GameServer RPC' gateway_rpc_duration_seconds

    echo
    echo '-----------------------------------------------------------------------'
    echo 'Counter rate：本脚本相邻两次成功采样的平均每秒增量。'
    echo 'p95_bucket：按当前直方图桶估算的上界，不是精确 P95。'
    echo 'N/A：指标未导出；warming up：尚未完成两次采样。'
    echo '注意：已导出的 0 不等于采集链路一定已正确接入。'
    echo 'RPC success 表示 bRPC 传输成功；业务 code 仍需结合客户端响应判断。'
    echo 'CPU/内存/FD/线程/TCP 系统资源请使用 ./gw_monitor.sh。'

    for name in \
        gateway_recv_packets gateway_send_packets gateway_recv_bytes gateway_send_bytes \
        gateway_message_bus_accepted_total gateway_message_bus_rejected_total \
        gateway_response_enqueue_rejected_total gateway_dispatch_completed_total \
        gateway_dispatch_failed_total gateway_login_success gateway_login_fail \
        gateway_reconnect_success gateway_reconnect_fail gateway_kick_total \
        gateway_heartbeat_timeout gateway_rpc_requests_total \
        gateway_rpc_success_total gateway_rpc_failed_total \
        gateway_rpc_business_failed_total gateway_rpc_timeout_total
    do
        if [[ -n "${METRICS[$name]+x}" ]]; then
            PREV["$name"]="${METRICS[$name]}"
            PREV_TS["$name"]="$now"
        fi
    done

    sleep "$INTERVAL"
done

