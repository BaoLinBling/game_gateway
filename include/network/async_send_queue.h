#pragma once

#include <atomic>
#include <mutex>
#include <queue>
#include <string>

#include <muduo/net/TcpConnection.h>

namespace network {

class AsyncSendQueue {
public:

    explicit AsyncSendQueue(
        const muduo::net::
            TcpConnectionPtr& conn);

    bool Push(
        std::string&& data);

    size_t PendingBytes() const;

private:

    void Flush();

private:

    muduo::net::TcpConnectionPtr
        conn_;

    mutable std::mutex mutex_;

    std::queue<std::string>
        queue_;

    std::atomic<bool>
        flushing_;

    std::atomic<size_t>
        pending_bytes_;
};

}
