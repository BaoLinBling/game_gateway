#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <unistd.h>

#include <muduo/net/EventLoop.h>

#include "middleware/redis/redis_client.h"
#include "network/response_queue.h"
#include "network/worker_queue.h"

using namespace std::chrono_literals;

namespace {

TEST(WorkerQueueTest, RejectsWhenPendingCapacityIsFull) {
    network::WorkerQueue queue(1, 1);

    std::mutex mutex;
    std::condition_variable cv;
    bool release_first = false;
    std::promise<void> first_started;
    auto started = first_started.get_future();

    ASSERT_EQ(
        queue.SubmitDetailed([&] {
            first_started.set_value();
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait(lock, [&] { return release_first; });
        }),
        network::WorkerQueue::SubmitResult::Accepted);

    ASSERT_EQ(started.wait_for(2s), std::future_status::ready);

    std::atomic<int> queued_ran{0};
    EXPECT_EQ(
        queue.SubmitDetailed([&] { ++queued_ran; }),
        network::WorkerQueue::SubmitResult::Accepted);

    EXPECT_EQ(
        queue.SubmitDetailed([] {}),
        network::WorkerQueue::SubmitResult::QueueFull);
    EXPECT_EQ(queue.Pending(), 1u);
    EXPECT_EQ(queue.Capacity(), 1u);

    {
        std::lock_guard<std::mutex> lock(mutex);
        release_first = true;
    }
    cv.notify_all();

    ASSERT_TRUE(queue.Shutdown(true));
    EXPECT_EQ(queued_ran.load(), 1);
    EXPECT_EQ(queue.Pending(), 0u);
    EXPECT_EQ(queue.Active(), 0u);
}

TEST(WorkerQueueTest, DrainShutdownRunsEveryAcceptedTask) {
    network::WorkerQueue queue(1, 4);

    std::mutex mutex;
    std::condition_variable cv;
    bool release_first = false;
    std::promise<void> first_started;
    auto started = first_started.get_future();
    std::atomic<int> ran{0};

    ASSERT_EQ(
        queue.SubmitDetailed([&] {
            first_started.set_value();
            std::unique_lock<std::mutex> lock(mutex);
            cv.wait(lock, [&] { return release_first; });
            ++ran;
        }),
        network::WorkerQueue::SubmitResult::Accepted);
    ASSERT_EQ(started.wait_for(2s), std::future_status::ready);

    ASSERT_TRUE(queue.Submit([&] { ++ran; }));
    ASSERT_TRUE(queue.Submit([&] { ++ran; }));

    std::promise<bool> shutdown_result;
    auto shutdown_future = shutdown_result.get_future();
    std::thread shutdown_thread([&] {
        shutdown_result.set_value(queue.Shutdown(true));
    });

    // The first task remains blocked while Shutdown starts; releasing it
    // allows the worker to drain the two queued tasks before joining.
    std::this_thread::sleep_for(20ms);
    {
        std::lock_guard<std::mutex> lock(mutex);
        release_first = true;
    }
    cv.notify_all();

    shutdown_thread.join();
    EXPECT_TRUE(shutdown_future.get());

    EXPECT_EQ(ran.load(), 3);
    EXPECT_EQ(queue.Pending(), 0u);
    EXPECT_EQ(queue.Active(), 0u);
    EXPECT_EQ(
        queue.SubmitDetailed([] {}),
        network::WorkerQueue::SubmitResult::Stopping);
}

TEST(WorkerQueueTest, ShutdownFromWorkerIsRejectedWithoutDeadlock) {
    network::WorkerQueue queue(1, 2);
    std::promise<bool> worker_shutdown_result;
    auto result = worker_shutdown_result.get_future();

    ASSERT_TRUE(queue.Submit([&] {
        worker_shutdown_result.set_value(queue.Shutdown(false));
    }));

    ASSERT_EQ(result.wait_for(2s), std::future_status::ready);
    EXPECT_FALSE(result.get());
    EXPECT_TRUE(queue.Shutdown(true));
}

TEST(ResponseQueueTest, ExecutesPostedCallbackAndRejectsAfterStopAccepting) {
    using LoopRegistration = std::pair<muduo::net::EventLoop*, bool>;

    std::promise<LoopRegistration> ready_promise;
    auto ready_future = ready_promise.get_future();
    std::promise<bool> cleanup_promise;
    auto cleanup_future = cleanup_promise.get_future();

    bool callback_ran = false;
    bool stopped_post_rejected = false;
    bool post_after_unregister_rejected = false;

    std::thread loop_thread([&] {
        muduo::net::EventLoop loop;
        const bool registered = network::ResponseQueue::RegisterLoop(&loop);
        ready_promise.set_value({&loop, registered});

        if (!registered) {
            cleanup_promise.set_value(false);
            return;
        }

        loop.loop();

        const bool no_pending =
            network::ResponseQueue::Pending(&loop) == 0u;
        const bool unregistered =
            network::ResponseQueue::UnregisterLoop(&loop);
        post_after_unregister_rejected =
            !network::ResponseQueue::Post(&loop, [] {});
        cleanup_promise.set_value(no_pending && unregistered);
    });

    const auto registration = ready_future.get();
    if (!registration.second) {
        loop_thread.join();
        FAIL() << "ResponseQueue failed to register EventLoop";
    }

    auto* loop = registration.first;
    const bool posted = network::ResponseQueue::Post(loop, [&] {
        callback_ran = true;
        EXPECT_TRUE(network::ResponseQueue::StopAccepting(loop));
        stopped_post_rejected =
            !network::ResponseQueue::Post(loop, [] {});
        loop->quit();
    });

    if (!posted) {
        network::ResponseQueue::StopAccepting(loop);
        loop->quit();
        loop_thread.join();
        (void)cleanup_future.get();
        FAIL() << "ResponseQueue rejected a registered active EventLoop";
    }

    loop_thread.join();

    EXPECT_TRUE(cleanup_future.get());
    EXPECT_TRUE(callback_ran);
    EXPECT_TRUE(stopped_post_rejected);
    EXPECT_TRUE(post_after_unregister_rejected);
    EXPECT_EQ(network::ResponseQueue::Pending(), 0u);
    EXPECT_FALSE(network::ResponseQueue::Post(nullptr, [] {}));
}



} // namespace
