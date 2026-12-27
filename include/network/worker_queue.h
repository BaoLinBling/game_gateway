#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace network {

class WorkerQueue {
public:

enum class SubmitResult {
    Accepted,
    InvalidTask,
    QueueFull,
    Stopping,
    InternalError
};

    using Task = std::function<void()>;

    WorkerQueue(std::size_t worker_count, std::size_t max_pending);
    ~WorkerQueue();

    WorkerQueue(const WorkerQueue&) = delete;
    WorkerQueue& operator=(const WorkerQueue&) = delete;

    SubmitResult SubmitDetailed(Task task);
    SubmitResult SubmitDetailed(std::size_t key, Task task);

    bool Submit(Task task);
    bool Submit(std::size_t key, Task task);
    // 必须从非 WorkerQueue 工作线程调用
    // drain=true：处理完已接受的任务后退出
    // drain=false：丢弃尚未执行的任务，并等待正在执行的任务退出
    // 返回 true 表示关停完成；从本队列的 worker 线程调用时返回 false，且不启动关停
    bool Shutdown(bool drain = true);
    //void Shutdown(bool drain = true);
    std::size_t Pending() const noexcept;
    std::size_t Active() const noexcept;
    std::size_t Capacity() const noexcept;
    std::size_t WorkerCount() const noexcept;

private:
    struct Lane {
        mutable std::mutex mutex;
        std::condition_variable cv;
        std::deque<Task> queue;
        std::thread worker;
        bool stopping{false};
        bool drain{true};
    };

    bool ReservePending() noexcept;
    void WorkerMain(std::size_t lane_index);

    const std::size_t max_pending_;
    std::vector<std::unique_ptr<Lane>> lanes_;
    std::atomic<std::size_t> next_lane_{0};
    std::atomic<std::size_t> pending_{0};
    std::atomic<std::size_t> active_{0};
    std::mutex shutdown_mutex_;
    bool shutdown_complete_{false};
    
};

}  // namespace network
