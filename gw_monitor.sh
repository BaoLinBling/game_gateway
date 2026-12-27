#!/bin/bash
PROCESS="game_gateway"
PORT=8080
INTERVAL=1


while true; do
    clear
    PID=$(pgrep "$PROCESS")
    echo "==================== GAME_GATEWAY 监控仪表盘 ===================="
    if [ -z "$PID" ]; then
        echo "⚠️  $PROCESS 进程不存在！"
        sleep $INTERVAL
        continue
    fi

    echo "进程PID: $PID"
    echo "【系统负载】"
    uptime

    echo -e "\n【进程资源】"
    ps -o %cpu,%mem,rss,vsz -p $PID --no-headers | awk '{
        printf "CPU:%6.1f%% | MEM:%4.1f%% | RSS:%6.2f MB | VIRT:%6.2f MB\n",
        $1,$2,$3/1024,$4/1024
    }'

    echo -e "\n【FD / 线程】"
    FD_NUM=$(ls /proc/$PID/fd | wc -l)
    THREAD_NUM=$(grep Threads /proc/$PID/status)
    echo "FD数量: $FD_NUM"
    echo "$THREAD_NUM"

    echo -e "\n【网络连接】"
    ESTAB=$(ss -ant | grep :$PORT | grep ESTAB | wc -l)
    ALL_CONN=$(ss -ant | grep :$PORT | wc -l)
    echo "ESTABLISHED长连接: $ESTAB"
    echo "端口所有TCP连接:    $ALL_CONN"

    echo -e "\n================================================================="
    echo "刷新间隔 ${INTERVAL}s | Ctrl+C 退出"
    sleep $INTERVAL
done
