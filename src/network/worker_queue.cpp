#include "network/worker_queue.h"

#include <algorithm>
#include <stdexcept>
#include <utility>

#include <spdlog/spdlog.h>

namespace network {

WorkerQueue::WorkerQueue(std::size_t worker_count, std::size_t max_pending)
    : max_pending_(max_pending) {
    if (worker_count == 0 || max_pending_ == 0) {
        throw std::invalid_argument("WorkerQueue sizes must be positive");
    }

    worker_count = std::min(worker_count, max_pending_);
    lanes_.reserve(worker_count);

    for (std::size_t i = 0; i < worker_count; ++i) {
        lanes_.emplace_back(std::make_unique<Lane>());
    }

    try {
        for (std::size_t i = 0; i < lanes_.size(); ++i) {
            lanes_[i]->worker = std::thread(&WorkerQueue::WorkerMain, this, i);
        }
    } catch (...) {
        Shutdown(false);
        throw;
    }
}

WorkerQueue::~WorkerQueue() {
    Shutdown(true);
}

bool WorkerQueue::Submit(Task task) {
    return SubmitDetailed(std::move(task)) == SubmitResult::Accepted;
}

bool WorkerQueue::Submit(std::size_t key, Task task) {
    return SubmitDetailed(key, std::move(task)) == SubmitResult::Accepted;
}

WorkerQueue::SubmitResult WorkerQueue::SubmitDetailed(Task task) {
    if (!task) {
        return SubmitResult::InvalidTask;
    }

    if (lanes_.empty()) {
        return SubmitResult::Stopping;
    }

    const auto index =
        next_lane_.fetch_add(1, std::memory_order_relaxed) % lanes_.size();

    return SubmitDetailed(index, std::move(task));
}

bool WorkerQueue::ReservePending() noexcept {
    auto current = pending_.load(std::memory_order_relaxed);

    while (current < max_pending_) {
        if (pending_.compare_exchange_weak(
                current,
                current + 1,
                std::memory_order_acq_rel,
                std::memory_order_relaxed)) {
            return true;
        }
    }

    return false;
}

WorkerQueue::SubmitResult WorkerQueue::SubmitDetailed(
    std::size_t key,
    Task task) {
    if (!task) {
        return SubmitResult::InvalidTask;
    }

    if (lanes_.empty()) {
        return SubmitResult::Stopping;
    }

    auto& lane = *lanes_[key % lanes_.size()];

    {
        std::lock_guard<std::mutex> lock(lane.mutex);

        // 检查目标 lane 是否已经进入关停状态
        if (lane.stopping) {
            return SubmitResult::Stopping;
        }

        // 在 lane 锁内预留容量，避免关停状态检查与入队之间产生竞态
        if (!ReservePending()) {
            return SubmitResult::QueueFull;
        }

        try {
            lane.queue.emplace_back(std::move(task));
        } catch (...) {
            pending_.fetch_sub(1, std::memory_order_acq_rel);
            return SubmitResult::InternalError;
        }
    }

    lane.cv.notify_one();
    return SubmitResult::Accepted;
}

bool WorkerQueue::Shutdown(bool drain) {
    // 禁止 worker 线程调用 Shutdown，避免自我 join 或与外部关停线程死锁
    const auto current_thread_id = std::this_thread::get_id();

    for (const auto& lane_ptr : lanes_) {
        if (lane_ptr->worker.joinable() &&
            lane_ptr->worker.get_id() == current_thread_id) {
            SPDLOG_ERROR(
                "WorkerQueue::Shutdown rejected: "
                "must be called from a non-worker thread");
            return false;
        }
    }

    // 串行化多个外部线程发起的关停操作
    std::lock_guard<std::mutex> shutdown_lock(shutdown_mutex_);

    if (shutdown_complete_) {
        return true;
    }

    // 停止接收新任务，并按 drain 策略处理队列中的任务
    for (auto& lane_ptr : lanes_) {
        auto& lane = *lane_ptr;

        {
            std::lock_guard<std::mutex> lock(lane.mutex);

            lane.stopping = true;
            lane.drain = drain;

            if (!drain) {
                const auto discarded = lane.queue.size();
                lane.queue.clear();

                if (discarded != 0) {
                    pending_.fetch_sub(
                        discarded,
                        std::memory_order_acq_rel);
                }
            }
        }

        lane.cv.notify_all();
    }

    // 只能由非 worker 线程等待 worker 退出
    for (auto& lane_ptr : lanes_) {
        if (lane_ptr->worker.joinable()) {
            lane_ptr->worker.join();
        }
    }

    shutdown_complete_ = true;
    return true;
}

std::size_t WorkerQueue::Pending() const noexcept {
    return pending_.load(std::memory_order_relaxed);
}

std::size_t WorkerQueue::Active() const noexcept {
    return active_.load(std::memory_order_relaxed);
}

std::size_t WorkerQueue::Capacity() const noexcept {
    return max_pending_;
}

std::size_t WorkerQueue::WorkerCount() const noexcept {
    return lanes_.size();
}

void WorkerQueue::WorkerMain(std::size_t lane_index) {
    auto& lane = *lanes_[lane_index];

    for (;;) {
        Task task;

        {
            std::unique_lock<std::mutex> lock(lane.mutex);

            lane.cv.wait(lock, [&lane] {
                return lane.stopping || !lane.queue.empty();
            });

            if (lane.stopping && (!lane.drain || lane.queue.empty())) {
                return;
            }

            task = std::move(lane.queue.front());
            lane.queue.pop_front();

            // 保证关停检查期间，正在执行的任务不会被误认为已全部结束
            active_.fetch_add(1, std::memory_order_acq_rel);
            pending_.fetch_sub(1, std::memory_order_acq_rel);
        }

        try {
            task();
        } catch (const std::exception& ex) {
            SPDLOG_ERROR("WorkerQueue task exception: {}", ex.what());
        } catch (...) {
            SPDLOG_ERROR("WorkerQueue task exception: unknown");
        }

        active_.fetch_sub(1, std::memory_order_relaxed);
    }
}

}  // namespace network
