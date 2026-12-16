 #include "client_conn.h"
// #include "stress_io.h"
// #include <arpa/inet.h>
// #include <errno.h>
// #include <fcntl.h>
// #include <signal.h>
// #include <sys/epoll.h>
// #include <sys/socket.h>
// #include <unistd.h>

// #include <cstring>
// #include <iostream>


// extern std::string g_server_ip;
// extern int g_server_port;

// extern std::atomic<uint64_t> connect_fail;
// extern std::atomic<uint64_t> active_conn;
// extern std::atomic<uint64_t> reconnect_count;

// extern int g_pipefd[2];

// extern std::atomic<bool> g_running;


// bool SetNonBlock(int fd)
// {
//     int flags = fcntl(
//         fd,
//         F_GETFL,
//         0);

//     if (flags < 0)
//     {
//         return false;
//     }

//     return fcntl(
//                fd,
//                F_SETFL,
//                flags | O_NONBLOCK) >= 0;
// }


// bool Connect(
//     ClientConn& c,
//     uint64_t uid)
// {
//     /*
//      * Connect() 只负责创建新的 socket
//      *
//      * 如果旧 fd 还存在，
//      * 调用方必须先清理
//      */
//     int fd = socket(
//         AF_INET,
//         SOCK_STREAM,
//         0);


//     if (fd < 0)
//     {
//         connect_fail++;
//         return false;
//     }


//     if (!SetNonBlock(fd))
//     {
//         close(fd);
//         connect_fail++;
//         return false;
//     }


//     sockaddr_in addr{};

//     addr.sin_family = AF_INET;

//     addr.sin_port =
//         htons(g_server_port);


//     if (inet_pton(
//             AF_INET,
//             g_server_ip.c_str(),
//             &addr.sin_addr) != 1)
//     {
//         close(fd);
//         connect_fail++;
//         return false;
//     }


//     int ret =
//         connect(
//             fd,
//             reinterpret_cast<sockaddr*>(&addr),
//             sizeof(addr));


//     if (ret == 0)
//     {
//         /*
//          * connect() 同步成功
//          *
//          * 仍然统一进入 CONNECTING，
//          * 让 epoll 主循环统一走 HandleConnect
//          */
//         c.SetState(
//             ConnState::CONNECTING);
//     }
//     else
//     {
//         if (errno == EINPROGRESS)
//         {
//             c.SetState(
//                 ConnState::CONNECTING);
//         }
//         else
//         {
//             close(fd);
//             connect_fail++;
//             return false;
//         }
//     }


//     c.SetFd(fd);
//     c.SetUid(uid);
//     c.SetSeq(0);

//     c.LastSend() =
//         std::chrono::steady_clock::now();


//     return true;
// }


// void CloseConn(
//     ClientConn& c,
//     int epfd)
// {
//     const int fd = c.Fd();


//     /*
//      * 先从 epoll 删除
//      */
//     if (fd >= 0)
//     {
//         epoll_ctl(
//             epfd,
//             EPOLL_CTL_DEL,
//             fd,
//             nullptr);


//         close(fd);

//         c.SetFd(-1);
//     }


//     /*
//      * active_conn 只能由真正处于 ACTIVE
//      * 的连接贡献
//      *
//      * counted_active 是唯一扣减条件
//      */
//     if (c.CountedActive())
//     {
//         uint64_t current =
//             active_conn.load();

//         while (current > 0 &&
//                !active_conn.compare_exchange_weak(
//                    current,
//                    current - 1))
//         {
//         }

//         c.SetCountedActive(false);
//     }


//     c.SetState(
//         ConnState::CLOSED);
// }


// bool Reconnect(
//     ClientConn& c,
//     int epfd,
//     std::unordered_map<int, int>& fd_to_index,
//     int index)
// {
//     /*
//      * KICK / DUP_LOGIN / CLOSED 都是终态
//      *
//      * 绝不能因为 HUP / ERR 再次重连
//      */
//     if (c.State() == ConnState::KICK ||
//         c.State() == ConnState::DUP_LOGIN ||
//         c.State() == ConnState::CLOSED)
//     {
//         return false;
//     }


//     /*
//      * 节流检查必须在 exchange(true) 之前
//      *
//      * 原来的代码：
//      *
//      *   exchange(true)
//      *   如果 < 500ms return
//      *
//      * 会导致 reconnecting 永久保持 true
//      */
//     // const auto now =
//     //     std::chrono::steady_clock::now();


//     // if (now - c.LastReconnect() <
//     //     std::chrono::milliseconds(500))
//     // {
//     //     return false;
//     // }
//     const bool has_fd = c.Fd() >= 0;
//     const auto now = std::chrono::steady_clock::now();
//     if (has_fd &&
//         now - c.LastReconnect() <
//             std::chrono::milliseconds(500))
//     {
//         return false;
//     }


//     bool expected = false;

//     if (!c.Reconnecting().compare_exchange_strong(
//             expected,
//             true))
//     {
//         /*
//          * 已经有另一个路径正在 Reconnect
//          */
//         return false;
//     }


//     /*
//      * 从这里开始必须负责释放 reconnecting
//      */
//     auto clear_reconnecting =
//         [&c]()
//         {
//             c.Reconnecting() = false;
//         };


//     c.LastReconnect() = now;


//     /*
//      * 旧 fd 必须彻底清理
//      *
//      * 原只：
//      *   fd_to_index.erase(oldfd)
//      * 但没有 epoll DEL + close
//      * 会导致旧 socket 泄漏，
//      * 甚至继续产生旧 epoll event
//      */
//     const int oldfd = c.Fd();


//     if (oldfd >= 0)
//     {
//         epoll_ctl(
//             epfd,
//             EPOLL_CTL_DEL,
//             oldfd,
//             nullptr);


//         close(oldfd);


//         fd_to_index.erase(oldfd);


//         c.SetFd(-1);
//     }


//     /*
//      * 如果旧连接处于 ACTIVE，
//      * 这里必须先减少 active
//      */
//     if (c.CountedActive())
//     {
//         uint64_t current =
//             active_conn.load();

//         while (current > 0 &&
//                !active_conn.compare_exchange_weak(
//                    current,
//                    current - 1))
//         {
//         }

//         c.SetCountedActive(false);
//     }


//     /*
//      * 清掉旧连接上的协议状态
//      */
//     c.SendTimeMap().clear();
//     c.RecvBuffer().clear();
//     c.SendQueue().clear();

//     c.ResetSeq();


//     /*
//      * 保留原 UID
//      */
//     const uint64_t uid =
//         c.Uid();


//     if (!Connect(c, uid))
//     {
//         std::cout
//             << "[RECONNECT] uid="
//             << uid
//             << " connect failed"
//             << std::endl;

//         clear_reconnecting();

//         return false;
//     }


//     const int newfd =
//         c.Fd();


//     epoll_event ev{};

//     ev.events =
//         EPOLLIN |
//         EPOLLOUT |
//         EPOLLET |
//         EPOLLERR |
//         EPOLLHUP;

//     ev.data.fd = newfd;


//     if (epoll_ctl(
//             epfd,
//             EPOLL_CTL_ADD,
//             newfd,
//             &ev) != 0)
//     {
//         std::cout
//             << "[RECONNECT] uid="
//             << uid
//             << " epoll add failed errno="
//             << errno
//             << " "
//             << strerror(errno)
//             << std::endl;


//         close(newfd);

//         c.SetFd(-1);

//         c.SetState(
//             ConnState::CLOSED);

//         clear_reconnecting();

//         return false;
//     }


//     fd_to_index[newfd] =
//         index;


//     /* 重连次数只在 HandleConnect 确认新连接进入 ACTIVE 后增加 */

//     /*
//      * 用于下一次 reconnect 判断
//      */
//     c.SetReconnectTimes(
//         c.ReconnectTimes() + 1);


//     std::cout
//         << "[RECONNECT] uid="
//         << uid
//         << " socket="
//         << newfd
//         << " pending"
//         << std::endl;


//     clear_reconnecting();

//     return true;
// }


// void SignalHandler(int signo)
// {
//     if (signo == SIGINT ||
//         signo == SIGTERM)
//     {
//         std::cout
//             << "\nreceive signal, exiting..."
//             << std::endl;


//         g_running = false;


//         if (g_pipefd[1] != -1)
//         {
//             const char c = 'x';

//             write(
//                 g_pipefd[1],
//                 &c,
//                 1);
//         }
//     }
// }