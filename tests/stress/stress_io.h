#ifndef TESTS_STRESS_STRESS_IO_H
#define TESTS_STRESS_STRESS_IO_H

#include <atomic>
#include <string>
#include <unordered_map>

#include "client_conn.h"

extern std::string g_server_ip;
extern int g_server_port;

extern int g_pipefd[2];

extern std::atomic<bool> g_running;

extern std::atomic<uint64_t> active_conn;
extern std::atomic<uint64_t> connect_fail;
extern std::atomic<uint64_t> reconnect_count;

bool SetNonBlock(int fd);
bool Connect(ClientConn& c, uint64_t uid);
void CloseConn(ClientConn& c, int epfd);
bool Reconnect(
    ClientConn& c,
    int epfd,
    std::unordered_map<int,int>& fd_to_index,
    int index);

void SignalHandler(int signo);

#endif