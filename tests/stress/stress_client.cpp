#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstring>
#include <deque>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>
#include <unordered_map>
#include <vector>
#include "network/cmd.h"
#include "network/codec.h"
#include "user_service.pb.h"
#include "client_conn.h"
#include "stress_io.h"
#include "stress_protocol.h"
#include "stress_stat.h"


//bool SendGameRpc(ClientConn& c, int interval_ms);
void CheckGameRpcTimeouts(ClientConn& c, int timeout_ms);
double CalcRpcP99Ms();
constexpr int kGameRpcTimeoutMs = 5000;
std::string g_server_ip = "127.0.0.1";
int g_server_port = 8080;
int g_heartbeat_interval_ms = 1000;
// 默认基准模式：每个连接使用独立 UID，不主动断线、不注入延迟
int uid_mode = 3;
int disconnect_mode = 0;
int delay_mode = 0;
int repeat_login_mode = 0;
// 每个已认证连接发送 GameServer RPC 的间隔
// 0 表示关闭 RPC 压测，保持原压测行为
int rpc_interval_ms = 0;

int g_pipefd[2] = {-1, -1};

constexpr int kEpollMaxEvents = 4096;

std::atomic<uint64_t> send_count{0};
std::atomic<uint64_t> recv_count{0};
std::atomic<uint64_t> fail_count{0};
std::atomic<uint64_t> active_conn{0};
std::atomic<uint64_t> rtt_count{0};
std::atomic<uint64_t> connect_success{0};
std::atomic<uint64_t> connect_fail{0};
std::atomic<uint64_t> reconnect_count{0};
std::atomic<uint64_t> total_rtt_us{0};
std::atomic<uint64_t> max_rtt_us{0};
std::atomic<uint64_t> kick_count{0};
std::atomic<uint64_t> duplicate_login_count{0};
std::atomic<uint64_t> login_response_count{0};
std::atomic<uint64_t> login_success_count{0};
std::atomic<uint64_t> login_fail_count{0};
std::atomic<uint64_t> reconnect_response_count{0};
std::atomic<uint64_t> reconnect_business_success_count{0};
std::atomic<uint64_t> reconnect_business_fail_count{0};
std::atomic<uint64_t> io_rtt_us{0};
std::atomic<uint64_t> business_rtt_us{0};
// GameServer RPC 独立统计
std::atomic<uint64_t> game_rpc_sent{0};
std::atomic<uint64_t> game_rpc_responses{0};
std::atomic<uint64_t> game_rpc_failed{0};
std::atomic<uint64_t> game_rpc_timeouts{0};

std::atomic<uint64_t> game_rpc_total_rtt_us{0};
std::atomic<uint64_t> game_rpc_rtt_count{0};

std::deque<uint64_t> game_rpc_rtt_samples;
std::mutex game_rpc_rtt_mutex;

std::deque<uint64_t> rtt_samples;
std::unordered_map<std::string, uint64_t> kick_reason_counts;
std::mutex rtt_mutex;

std::atomic<bool> g_running{true};

std::vector<ClientConn*> g_conn_ptrs;


int main(int argc, char* argv[])
{
    signal(SIGPIPE, SIG_IGN);
    signal(SIGINT, SignalHandler);
    signal(SIGTERM, SignalHandler);

    if (pipe(g_pipefd) != 0)
    {
        std::cerr << "pipe failed\n";
        return 1;
    }

    fcntl(g_pipefd[0], F_SETFL, O_NONBLOCK);
    fcntl(g_pipefd[1], F_SETFL, O_NONBLOCK);

    int max_connections = 1000;

    if (argc > 1)
        max_connections = std::stoi(argv[1]);

    if (argc > 2)
        g_heartbeat_interval_ms = std::stoi(argv[2]);

    if (argc > 3)
        g_server_ip = argv[3];

    if (argc > 4)
        g_server_port = std::stoi(argv[4]);

    if (argc > 5)
        uid_mode = std::stoi(argv[5]);

    if (argc > 6)
        disconnect_mode = std::stoi(argv[6]);

    if (argc > 7)
        delay_mode = std::stoi(argv[7]);

    if (argc > 8)
        repeat_login_mode = std::stoi(argv[8]);

    if (argc > 9)
        rpc_interval_ms = std::stoi(argv[9]);

    if (max_connections <= 0 ||
        g_heartbeat_interval_ms <= 0 ||
        g_server_port <= 0 || g_server_port > 65535 ||
        uid_mode < 0 || uid_mode > 3 ||
        (disconnect_mode != 0 && disconnect_mode != 1) ||
        (delay_mode != 0 && delay_mode != 1) ||
        (repeat_login_mode != 0 && repeat_login_mode != 1) || 
        rpc_interval_ms < 0 ||
        rpc_interval_ms > 3600000 )
    {
        // std::cerr << "invalid arguments\n"
        //           << "usage: ./stress_client [connections] [heartbeat_ms] [ip] [port] "
        //           << "[uid_mode: 0|1|2|3] [disconnect_mode: 0|1] "
        //           << "[delay_mode: 0|1] [repeat_login_mode: 0|1]\n";
        std::cerr << "invalid arguments\n"
                  << "usage: ./stress_client [connections] [heartbeat_ms] [ip] [port] "
                  << "[uid_mode: 0|1|2|3] [disconnect_mode: 0|1] "
                  << "[delay_mode: 0|1] [repeat_login_mode: 0|1] "
                  << "[rpc_interval_ms: 0=disabled]\n";
        return 1;
    }

    std::cout
        << "stress start\n"
        << "connections=" << max_connections
        << "\nheartbeat_ms=" << g_heartbeat_interval_ms
        << "\nip=" << g_server_ip
        << "\nport=" << g_server_port
        << "\nuid_mode=" << uid_mode
        << "\ndisconnect_mode=" << disconnect_mode
        << "\ndelay_mode=" << delay_mode
        << "\nrepeat_login_mode=" << repeat_login_mode
        << "\nrpc_interval_ms=" << rpc_interval_ms
        << std::endl;


    int epfd = epoll_create1(0);

    if (epfd < 0)
    {
        std::cerr << "epoll_create failed\n";
        close(g_pipefd[0]);
        close(g_pipefd[1]);
        return 1;
    }


    std::ofstream csv("stress_result.csv");

    csv
        << "timestamp,"
        << "active_tcp_conn,"
        << "authenticated_conn,"
        << "send_qps,"
        << "recv_qps,"
        << "avg_rtt_ms,"
        << "p99_rtt_ms,"
        << "max_rtt_ms,"
        << "connect_success,"
        << "connect_fail,"
        << "reconnect_tcp_count,"
        << "kick_count,"
        << "duplicate_login_count,"
        << "login_response_count,"
        << "login_success_count,"
        << "login_fail_count,"
        << "reconnect_response_count,"
        << "reconnect_business_success_count,"
        << "reconnect_business_fail_count,"
        << "io_rtt_ms,"
        << "business_rtt_ms,"
        << "total_rtt_ms,"
        << "fail,"
        << "rpc_sent_qps,"
        << "rpc_response_qps,"
        << "rpc_failed_total,"
        << "rpc_timeout_total,"
        << "rpc_avg_rtt_ms,"
        << "rpc_p99_rtt_ms\n";


    std::deque<ClientConn> conns(max_connections);

    g_conn_ptrs.resize(max_connections);

    for (int i = 0; i < max_connections; ++i)
    {
        g_conn_ptrs[i] = &conns[i];
    }


    std::unordered_map<int, int> fd_to_index;

    epoll_event pipe_event{};

    pipe_event.events = EPOLLIN;
    pipe_event.data.fd = g_pipefd[0];

    if (epoll_ctl(
            epfd,
            EPOLL_CTL_ADD,
            g_pipefd[0],
            &pipe_event) != 0)
    {
        std::cerr << "pipe epoll add failed\n";

        close(epfd);
        close(g_pipefd[0]);
        close(g_pipefd[1]);

        return 1;
    }


    /*
     * 创建初始连接
     */
    for (int i = 0; i < max_connections; ++i)
    {
        uint64_t uid = 0;

        if (uid_mode == 0)
        {
            uid = static_cast<uint64_t>(i % 50);
        }
        else if (uid_mode == 1)
        {
            /*
             * 强冲突模式
             */
            uid = static_cast<uint64_t>(rand() % 10);
        }
        else if (uid_mode == 2)
        {
            /* 稳定冲突模式：循环使用 10 个 UID */
            uid = static_cast<uint64_t>(i % 10);
        }
        else if (uid_mode == 3)
        {
            /* 基准模式：每个连接分配独立 UID */
            uid = static_cast<uint64_t>(i);
        }


        if (!Connect(conns[i], uid))
        {
            fail_count++;
            continue;
        }


        epoll_event ev_conn{};

        ev_conn.events =
            EPOLLIN |
            EPOLLOUT |
            EPOLLET |
            EPOLLERR |
            EPOLLHUP;

        ev_conn.data.fd = conns[i].Fd();


        if (epoll_ctl(
                epfd,
                EPOLL_CTL_ADD,
                conns[i].Fd(),
                &ev_conn) < 0)
        {
            CloseConn(conns[i], epfd);
            fail_count++;
            continue;
        }


        fd_to_index[conns[i].Fd()] = i;


        constexpr int kWarmupBatch = 50;
        constexpr int kWarmupSleepMs = 20;

        if ((i + 1) % kWarmupBatch == 0)
        {
            std::this_thread::sleep_for(
                std::chrono::milliseconds(kWarmupSleepMs));
        }
    }


    uint64_t last_send = 0;
    uint64_t last_recv = 0;
    uint64_t last_game_rpc_sent = 0;
    uint64_t last_game_rpc_responses = 0;

    auto last_stat =
        std::chrono::steady_clock::now();

    std::vector<epoll_event> events(
        kEpollMaxEvents);


    /*
     * 每秒重新登录
     */
    auto last_login =
        std::chrono::steady_clock::now();


    while (g_running.load())
    {
        static uint64_t loop_cnt = 0;

        if (++loop_cnt % 100000 == 0)
        {
            std::cout << "[LOOP] alive" << std::endl;
        }


        int nfds = epoll_wait(
            epfd,
            events.data(),
            kEpollMaxEvents,
            10);


        if (nfds < 0)
        {
            if (errno == EINTR)
                continue;

            std::cerr
                << "epoll_wait error: "
                << strerror(errno)
                << std::endl;

            break;
        }


        for (int i = 0; i < nfds; ++i)
        {
            const uint32_t event_flags =
                events[i].events;

            const int fd =
                events[i].data.fd;


            /*
             * Signal wakeup pipe
             */
            if (fd == g_pipefd[0])
            {
                char buf[64];

                while (read(
                           g_pipefd[0],
                           buf,
                           sizeof(buf)) > 0)
                {
                }

                g_running = false;
                break;
            }


            auto it = fd_to_index.find(fd);

            if (it == fd_to_index.end())
            {
                continue;
            }


            const int idx = it->second;

            auto& c = conns[idx];


            /*
             * 防止 fd 已经被当前事件之前的处理逻辑关闭，但旧 epoll event 仍然出现在 events 数组中
             */
            if (c.Fd() != fd)
            {
                continue;
            }


            /*
             * 已经明确关闭的连接不能进入 Reconnect，特别是 KICK
             */
            if (c.State() == ConnState::KICK ||
                c.State() == ConnState::DUP_LOGIN ||
                c.State() == ConnState::CLOSED)
            {
                CloseConn(c, epfd);
                fd_to_index.erase(fd);
                continue;
            }


            /*
             * CONNECTING -> ACTIVE
             */
            if ((event_flags & EPOLLOUT) &&
                c.State() == ConnState::CONNECTING)
            {
                if (!HandleConnect(c, epfd))
                {
                    std::cout
                        << "[CONNECT FAIL] uid="
                        << c.Uid()
                        << std::endl;

                    /*
                     * 当前连接已经失败，Reconnect() 会负责清理旧 fd
                     */
                    Reconnect(
                        c,
                        epfd,
                        fd_to_index,
                        idx);

                    continue;
                }


                /*
                 * CONNECTING 成功后，不再监听 EPOLLOUT
                 */
                epoll_event ev_mod{};

                ev_mod.events =
                    EPOLLIN |
                    EPOLLET |
                    EPOLLERR |
                    EPOLLHUP;

                ev_mod.data.fd = c.Fd();

                if (epoll_ctl(
                        epfd,
                        EPOLL_CTL_MOD,
                        c.Fd(),
                        &ev_mod) != 0)
                {
                    std::cerr
                        << "[EPOLL MOD FAIL] fd="
                        << c.Fd()
                        << " errno="
                        << errno
                        << " "
                        << strerror(errno)
                        << std::endl;

                    CloseConn(c, epfd);
                    fd_to_index.erase(fd);

                    continue;
                }
            }


            /*
             * 处理可读事件
             */
            // Drain readable data on HUP/ERR as well: a final CMD_KICK can
            // arrive together with the peer close notification.
            if (event_flags & (EPOLLIN | EPOLLERR | EPOLLHUP))
            {
                const bool read_ok =
                    HandleRead(c);


                /*
                 * KICK 是一个终态
                 * HandleRead() 收到 CMD_KICK 后会把状态设置为KICK
                 * 此时必须：1. CloseConn 2. 从 fd_to_index 删除 3. 不能 Reconnect
                 */
                if (c.State() == ConnState::KICK ||
                    c.State() == ConnState::DUP_LOGIN)
                {
                    CloseConn(c, epfd);
                    fd_to_index.erase(fd);
                    continue;
                }


                if (!read_ok)
                {
                    /*
                     * 网络断开
                     * 只有非 KICK 状态才允许重连
                     */
                    if (c.State() != ConnState::KICK &&
                        c.State() != ConnState::DUP_LOGIN &&
                        c.State() != ConnState::CLOSED)
                    {
                        Reconnect(
                            c,
                            epfd,
                            fd_to_index,
                            idx);
                    }

                    continue;
                }
            }


            /*
             * 非 KICK 的 HUP / ERR 才允许进入 Reconnect
             */
            if (event_flags &
                (EPOLLERR | EPOLLHUP))
            {
                if (c.State() == ConnState::KICK ||
                    c.State() == ConnState::DUP_LOGIN ||
                    c.State() == ConnState::CLOSED)
                {
                    CloseConn(c, epfd);
                    fd_to_index.erase(fd);
                    continue;
                }


                Reconnect(
                    c,
                    epfd,
                    fd_to_index,
                    idx);
            }
        }


        /*
         * 可选：每秒全员重新登录，仅用于重复登录/顶号场景
         * 默认 repeat_login_mode=0，不执行这段逻辑
         */
        auto curr_time =
            std::chrono::steady_clock::now();

        auto login_diff =
            std::chrono::duration_cast<
                std::chrono::seconds>(
                curr_time - last_login);


        if (repeat_login_mode == 1 && login_diff.count() >= 1)
        {
            last_login = curr_time;


            for (int i = 0;
                 i < max_connections;
                 ++i)
            {
                auto& c = *g_conn_ptrs[i];


                if (c.Fd() > 0 &&
                    c.State() == ConnState::ACTIVE &&
                    c.Authenticated())
                {
                    SendLogin(c);
                }
            }
        }


        /*
         * Heartbeat / mock disconnect
         */
        auto now =
            std::chrono::steady_clock::now();


        for (size_t i = 0;
             i < conns.size();
             ++i)
        {
            auto& c = conns[i];


            if (c.Fd() < 0)
            {
                continue;
            }
            CheckGameRpcTimeouts(c, kGameRpcTimeoutMs);
            if (c.State() != ConnState::ACTIVE || !c.Authenticated())
            {
                continue;
            }
           
            if (rpc_interval_ms > 0)
            {
                const auto rpc_result =
                    SendGameRpc(c, rpc_interval_ms);

                switch (rpc_result)
                {
                case GameRpcSendResult::Sent:
                    // 已经完整发送，等待响应
                    break;

                case GameRpcSendResult::Queued:
                    // 已进入发送队列，等待真正发送完成
                    break;

                case GameRpcSendResult::NotDue:
                    // 尚未到下一次 RPC 调度时间
                    break;

                case GameRpcSendResult::Deferred:
                    // 队列拥塞或并发请求达到上限
                    // 不重连，等待下次调度
                    break;

                case GameRpcSendResult::Invalid:
                    // 请求构造或序列化失败
                    // 记录失败，但不把它误判为 TCP 连接故障
                    break;

                case GameRpcSendResult::ConnectionError:
                    // 只有真正的连接级错误才重连
                    Reconnect(
                        c,
                        epfd,
                        fd_to_index,
                        static_cast<int>(i));

                    continue;
                }
            }


            auto heartbeat_diff =
                std::chrono::duration_cast<
                    std::chrono::milliseconds>(
                    now - c.LastSend());


            if (heartbeat_diff.count() <
                g_heartbeat_interval_ms)
            {
                continue;
            }


            if (delay_mode == 1)
            {
                // Simulate per-client scheduling jitter without blocking the
                // single-threaded epoll loop. Sleeping here serializes delays
                // across all clients (5000 * 25ms ~= 125s per pass), which
                // exceeds the gateway's 60s Session timeout by construction.
                if (!c.HeartbeatDelayScheduled())
                {
                    c.HeartbeatDelayUntil() =
                        now + std::chrono::milliseconds(rand() % 50);
                    c.SetHeartbeatDelayScheduled(true);
                }

                if (now < c.HeartbeatDelayUntil())
                {
                    continue;
                }

                c.SetHeartbeatDelayScheduled(false);
            }


            if (disconnect_mode == 1)
            {
                if (rand() % 1000 < 5)
                {
                    std::cout
                        << "[MOCK DISCONNECT] uid="
                        << c.Uid()
                        << std::endl;


                    /*
                     * 主动模拟网络断开
                     */
                    // CloseConn(c, epfd);

                    // fd_to_index.erase(
                    //     c.Fd());


                    /*
                     * CloseConn 后 Fd 已经是 -1，
                     * Reconnect 会使用新的 socket
                     */
                    Reconnect(
                        c,
                        epfd,
                        fd_to_index,
                        static_cast<int>(i));

                    continue;
                }
            }


            if (!SendHeartbeat(c))
            {
                Reconnect(
                    c,
                    epfd,
                    fd_to_index,
                    static_cast<int>(i));
            }
        }


        /*
         * 统计
         */
        auto now_stat =
            std::chrono::steady_clock::now();

        auto sec =
            std::chrono::duration_cast<
                std::chrono::seconds>(
                now_stat - last_stat);


        if (sec.count() >= 1)
        {
            uint64_t authenticated_conn = 0;
            for (const auto& c : conns)
            {
                if (c.Fd() >= 0 &&
                    c.State() == ConnState::ACTIVE &&
                    c.Authenticated())
                {
                    ++authenticated_conn;
                }
            }

            const uint64_t s =
                send_count.load();

            const uint64_t r =
                recv_count.load();


            const uint64_t rc =
                rtt_count.load();


            double avg_rtt_ms =
                rc == 0
                    ? 0.0
                    : static_cast<double>(
                          total_rtt_us.load()) /
                      static_cast<double>(rc) /
                      1000.0;


            double max_rtt_ms =
                static_cast<double>(
                    max_rtt_us.load()) /
                1000.0;


            double p99 =
                CalcP99Ms();


            double io_rtt_ms =
                avg_rtt_ms;


            // double business_rtt_ms = 0.0;
            // double total_rtt_ms = avg_rtt_ms;
            const uint64_t rpc_sent = game_rpc_sent.load();
            const uint64_t rpc_responses = game_rpc_responses.load();

            const uint64_t rpc_rtt_count =
                game_rpc_rtt_count.load();

            const double business_rtt_ms =
                rpc_rtt_count == 0
                    ? 0.0
                    : static_cast<double>(game_rpc_total_rtt_us.load()) /
                    static_cast<double>(rpc_rtt_count) /
                    1000.0;

            const double rpc_p99_rtt_ms = CalcRpcP99Ms();

            const uint64_t total_rtt_count =
                rc + rpc_rtt_count;

            const double total_rtt_ms =
                total_rtt_count == 0
                    ? 0.0
                    : static_cast<double>(
                        total_rtt_us.load() +
                        game_rpc_total_rtt_us.load()) /
                    static_cast<double>(total_rtt_count) /
                    1000.0;


            std::cout
                << "[STAT]"
                << " active_tcp="
                << active_conn.load()

                << " authenticated="
                << authenticated_conn

                << " send_qps="
                << (s - last_send)

                << " recv_qps="
                << (r - last_recv)

                << " avg_rtt="
                << avg_rtt_ms

                << " p99="
                << p99

                << " max_rtt="
                << max_rtt_ms

                << " connect_ok="
                << connect_success.load()

                << " connect_fail="
                << connect_fail.load()

                << " reconnect_tcp="
                << reconnect_count.load()

                << " kick="
                << kick_count.load()

                << " dup_login="
                << duplicate_login_count.load()

                << " login_resp="
                << login_response_count.load()

                << " login_ok="
                << login_success_count.load()

                << " login_fail="
                << login_fail_count.load()

                << " reconnect_ok="
                << reconnect_business_success_count.load()

                << " reconnect_fail="
                << reconnect_business_fail_count.load()
                << " rpc_send_qps="
                << (rpc_sent - last_game_rpc_sent)

                << " rpc_response_qps="
                << (rpc_responses - last_game_rpc_responses)

                << " rpc_failed="
                << game_rpc_failed.load()

                << " rpc_timeout="
                << game_rpc_timeouts.load()

                << " rpc_avg_rtt="
                << business_rtt_ms

                << " rpc_p99="
                << rpc_p99_rtt_ms

                << std::endl;


            csv
                << time(nullptr)
                << ","
                << active_conn.load()
                << ","
                << authenticated_conn
                << ","
                << (s - last_send)
                << ","
                << (r - last_recv)
                << ","
                << avg_rtt_ms
                << ","
                << p99
                << ","
                << max_rtt_ms
                << ","
                << connect_success.load()
                << ","
                << connect_fail.load()
                << ","
                << reconnect_count.load()
                << ","
                << kick_count.load()
                << ","
                << duplicate_login_count.load()
                << ","
                << login_response_count.load()
                << ","
                << login_success_count.load()
                << ","
                << login_fail_count.load()
                << ","
                << reconnect_response_count.load()
                << ","
                << reconnect_business_success_count.load()
                << ","
                << reconnect_business_fail_count.load()
                << ","
                << io_rtt_ms
                << ","
                << business_rtt_ms
                << ","
                << total_rtt_ms
                << ","
                << fail_count.load()
                << ","
                << (rpc_sent - last_game_rpc_sent)
                << ","
                << (rpc_responses - last_game_rpc_responses)
                << ","
                << game_rpc_failed.load()
                << ","
                << game_rpc_timeouts.load()
                << ","
                << business_rtt_ms
                << ","
                << rpc_p99_rtt_ms
                << "\n";


            csv.flush();


            last_send = s;
            last_recv = r;
            last_stat = now_stat;
            last_game_rpc_sent = rpc_sent;
            last_game_rpc_responses = rpc_responses;
        }
    }


    /*
     * 程序退出
     */
    std::cout
        << "closing all connections..."
        << std::endl;


    const uint64_t active_tcp_before_shutdown = active_conn.load();
    uint64_t authenticated_before_shutdown = 0;
    for (const auto& c : conns)
    {
        if (c.Fd() >= 0 &&
            c.State() == ConnState::ACTIVE &&
            c.Authenticated())
        {
            ++authenticated_before_shutdown;
        }
    }

    for (auto& c : conns)
    {
        CloseConn(c, epfd);
    }


    fd_to_index.clear();


    close(g_pipefd[0]);
    close(g_pipefd[1]);

    close(epfd);


    csv.flush();
    csv.close();


    std::cout
        << "========== FINAL ==========\n"
        << "active_tcp_before_shutdown="
        << active_tcp_before_shutdown

        << "\nauthenticated_before_shutdown="
        << authenticated_before_shutdown

        << "\nconnect_success="
        << connect_success.load()

        << "\nconnect_fail="
        << connect_fail.load()

        << "\nreconnect_tcp="
        << reconnect_count.load()

        << "\nsend="
        << send_count.load()

        << "\nrecv="
        << recv_count.load()

        << "\nkick="
        << kick_count.load()

        << "\nduplicate_login="
        << duplicate_login_count.load()

        << "\nkick_reason_counts="
        << "\ngame_rpc_sent="
        << game_rpc_sent.load()

        << "\ngame_rpc_responses="
        << game_rpc_responses.load()

        << "\ngame_rpc_failed="
        << game_rpc_failed.load()

        << "\ngame_rpc_timeouts="
        << game_rpc_timeouts.load()

        << "\ngame_rpc_avg_rtt_ms="
        << (game_rpc_rtt_count.load() == 0
                ? 0.0
                : static_cast<double>(game_rpc_total_rtt_us.load()) /
                static_cast<double>(game_rpc_rtt_count.load()) /
                1000.0)

        << "\ngame_rpc_p99_rtt_ms="
        << CalcRpcP99Ms();



    for (const auto& [reason, count] : kick_reason_counts)
    {
        std::cout << "\n  " << (reason.empty() ? "<empty>" : reason)
                  << "=" << count;
    }
    std::cout
        << "\nlogin_response="
        << login_response_count.load()

        << "\nlogin_success="
        << login_success_count.load()

        << "\nlogin_fail="
        << login_fail_count.load()

        << "\nreconnect_response="
        << reconnect_response_count.load()

        << "\nreconnect_business_success="
        << reconnect_business_success_count.load()

        << "\nreconnect_business_fail="
        << reconnect_business_fail_count.load()

        << "\nfail="
        << fail_count.load()

        << std::endl;


    return 0;
}