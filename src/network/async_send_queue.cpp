#include "network/async_send_queue.h"
#include <muduo/net/EventLoop.h>
#include <spdlog/spdlog.h>

namespace network {

namespace {

constexpr size_t
    kMaxPendingBytes =
        16 * 1024 * 1024;

}

AsyncSendQueue::AsyncSendQueue(
    const muduo::net::
        TcpConnectionPtr& conn)

    : conn_(conn),
      flushing_(false),
      pending_bytes_(0) {
}

bool AsyncSendQueue::Push(
    std::string&& data) {

    size_t bytes =
        data.size();

    if (pending_bytes_
            + bytes >
        kMaxPendingBytes) {

        SPDLOG_WARN(
            "send queue overflow conn={}",
            conn_->name());

        return false;
    }

    {
        std::lock_guard lock(
            mutex_);

        pending_bytes_ += bytes;

        queue_.push(
            std::move(data));
    }

    bool expected = false;

    if (flushing_.compare_exchange_strong(
            expected,
            true)) {

        conn_->getLoop()
            ->queueInLoop(
                [this]() {

                    Flush();
                });
    }

    return true;
}

void AsyncSendQueue::Flush() {

    while (true) {

        std::string data;

        {
            std::lock_guard lock(
                mutex_);

            if (queue_.empty()) {

                flushing_ = false;

                return;
            }

            data =
                std::move(
                    queue_.front());

            queue_.pop();

            pending_bytes_ -=
                data.size();
        }

        if (conn_->connected()) {

            conn_->send(data);
        }
    }
}

size_t AsyncSendQueue::PendingBytes()
    const {

    return pending_bytes_;
}

}
