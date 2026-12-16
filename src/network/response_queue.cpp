#include "network/response_queue.h"
#include<chrono>
#include <atomic>
#include <exception>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>

#include <spdlog/spdlog.h>

#include "middleware/monitor/prometheus.h"

namespace network {
namespace {

struct LoopState {
    std::mutex mutex;
    bool accepting{true};
    std::size_t pending{0};
};

std::mutex g_registry_mutex;
std::unordered_map<
    muduo::net::EventLoop*,
    std::shared_ptr<LoopState>> g_loop_states;

std::atomic<std::size_t> g_pending_callbacks{0};

std::shared_ptr<LoopState> FindLoopState(
    muduo::net::EventLoop* loop) {
    if (loop == nullptr) {
        return {};
    }

    std::lock_guard<std::mutex> lock(g_registry_mutex);
    const auto it = g_loop_states.find(loop);
    if (it == g_loop_states.end()) {
        return {};
    }

    return it->second;
}

}  // namespace

bool ResponseQueue::RegisterLoop(muduo::net::EventLoop* loop) {
    if (loop == nullptr) {
        return false;
    }

    std::lock_guard<std::mutex> lock(g_registry_mutex);

    if (g_loop_states.find(loop) != g_loop_states.end()) {
        SPDLOG_ERROR("ResponseQueue EventLoop registered more than once");
        return false;
    }

    try {
        g_loop_states.emplace(loop, std::make_shared<LoopState>());
    } catch (const std::exception& ex) {
        SPDLOG_ERROR("ResponseQueue register EventLoop failed: {}", ex.what());
        return false;
    } catch (...) {
        SPDLOG_ERROR("ResponseQueue register EventLoop failed: unknown exception");
        return false;
    }

    return true;
}

bool ResponseQueue::StopAccepting(muduo::net::EventLoop* loop) {
    if (loop == nullptr) {
        return false;
    }

    std::lock_guard<std::mutex> registry_lock(g_registry_mutex);

    const auto it = g_loop_states.find(loop);
    if (it == g_loop_states.end()) {
        return false;
    }

    std::lock_guard<std::mutex> state_lock(it->second->mutex);
    it->second->accepting = false;
    return true;
}

bool ResponseQueue::StopAcceptingAll() {
    std::lock_guard<std::mutex> registry_lock(g_registry_mutex);

    for (const auto& item : g_loop_states) {
        if (!item.second) {
            continue;
        }

        std::lock_guard<std::mutex> state_lock(item.second->mutex);
        item.second->accepting = false;
    }

    return true;
}

bool ResponseQueue::UnregisterLoop(muduo::net::EventLoop* loop) {
    if (loop == nullptr) {
        return false;
    }

    std::lock_guard<std::mutex> registry_lock(g_registry_mutex);

    const auto it = g_loop_states.find(loop);
    if (it == g_loop_states.end()) {
        return false;
    }

    auto state = it->second;

    {
        std::lock_guard<std::mutex> state_lock(state->mutex);
        state->accepting = false;

        // 不得把仍有未完成回调的 Loop 从注册表移除，否则会把
        // 未执行的回调伪装成已完成，并丢失生命周期诊断信息
        if (state->pending != 0) {
            SPDLOG_ERROR(
                "ResponseQueue cannot unregister EventLoop "
                "with {} pending callbacks",
                state->pending);
            return false;
        }
    }

    g_loop_states.erase(it);
    return true;
}

bool ResponseQueue::Post(
    muduo::net::EventLoop* loop,
    Callback callback) {
    if (loop == nullptr || !callback) {
        return false;
    }

    auto state = FindLoopState(loop);
    if (!state) {
        SPDLOG_WARN("ResponseQueue rejected unregistered EventLoop");
        return false;
    }

    // 将接受检查、计数和 queueInLoop 串行化，防止关停入口关闭后
    // 仍有新回调被成功登记
    std::lock_guard<std::mutex> state_lock(state->mutex);

    if (!state->accepting) {
        SPDLOG_WARN("ResponseQueue rejected callback during EventLoop shutdown");
        return false;
    }

    ++state->pending;
    g_pending_callbacks.fetch_add(1, std::memory_order_acq_rel);
    const auto enqueued_at = std::chrono::steady_clock::now();

    try {
        loop->queueInLoop(
            [state,
                callback = std::move(callback),
                enqueued_at]() mutable {

                    const double wait_seconds =
                        std::chrono::duration<double>(
                            std::chrono::steady_clock::now() - enqueued_at
                        ).count();

                    monitor::PrometheusMetrics::Instance()
                        .ObserveResponseQueueWait(wait_seconds);
                try {
                    callback();
                } catch (const std::exception& ex) {
                    SPDLOG_ERROR(
                        "ResponseQueue callback exception: {}",
                        ex.what());
                } catch (...) {
                    SPDLOG_ERROR(
                        "ResponseQueue callback exception: unknown");
                }

                bool was_pending = false;
                {
                    std::lock_guard<std::mutex> lock(state->mutex);
                    if (state->pending > 0) {
                        --state->pending;
                        was_pending = true;
                    }
                }

                if (was_pending) {
                    g_pending_callbacks.fetch_sub(
                        1,
                        std::memory_order_acq_rel);
                }

            });
    } catch (const std::exception& ex) {
        --state->pending;
        g_pending_callbacks.fetch_sub(1, std::memory_order_acq_rel);

        SPDLOG_ERROR("ResponseQueue queueInLoop failed: {}", ex.what());
        return false;
    } catch (...) {
        --state->pending;
        g_pending_callbacks.fetch_sub(1, std::memory_order_acq_rel);

        SPDLOG_ERROR("ResponseQueue queueInLoop failed: unknown exception");
        return false;
    }

    return true;
}

bool ResponseQueue::Send(
    const muduo::net::TcpConnectionPtr& conn,
    std::string packet) {
    if (!conn || packet.empty()) {
        return false;
    }

    auto* loop = conn->getLoop();
    if (loop == nullptr) {
        return false;
    }

    return Post(
        loop,
        [conn, packet = std::move(packet)]() mutable {
            if (!conn->connected()) {
                return;
            }

            const auto bytes = packet.size();
            conn->send(packet);

            auto& metrics = monitor::PrometheusMetrics::Instance();
            metrics.IncSendPackets();
            metrics.IncSendBytes(bytes);
        });
}

std::size_t ResponseQueue::Pending() noexcept {
    return g_pending_callbacks.load(std::memory_order_acquire);
}

std::size_t ResponseQueue::Pending(
    muduo::net::EventLoop* loop) noexcept {
    auto state = FindLoopState(loop);
    if (!state) {
        return 0;
    }

    std::lock_guard<std::mutex> lock(state->mutex);
    return state->pending;
}

}  // namespace network