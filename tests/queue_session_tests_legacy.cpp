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


TEST(RedisSessionIntegrationTest, GameServerRouteSurvivesReconnectWindowAndRevocationIsPersisted) {
    if (std::getenv("RUN_REDIS_INTEGRATION_TESTS") == nullptr) {
        GTEST_SKIP() << "Set RUN_REDIS_INTEGRATION_TESTS=1 to run against configured Redis";
    }

    RedisClient writer;
    ASSERT_TRUE(writer.Start());
    const uint64_t uid =
        8100000000000000000ULL + static_cast<uint64_t>(::getpid());
    const std::string key = "session:" + std::to_string(uid);
    writer.DeleteSession(uid);

    RedisClient::SessionData online;
    online.uid = uid;
    online.version = 1;
    online.online = true;
    online.reconnectable = true;
    online.gateway = "gw-stage3-test";
    online.game_server_id = "gs-sticky-test";
    online.session_id = "stage3-session-online";
    online.jwt = "stage3-token";
    online.client_ip = "127.0.0.1";
    online.login_time = 1;
    online.update_time = 1;
    ASSERT_TRUE(writer.CASSession(uid, 0, online));
    EXPECT_EQ(writer.TTL(key), -1) << "online Session must not expire while active";

    // Simulate disconnect: the route remains fixed and the record gets the configured TTL.
    RedisClient::SessionData offline = online;
    offline.version = 2;
    offline.online = false;
    offline.reconnectable = true;
    offline.session_id = "stage3-session-offline";
    offline.update_time = 2;
    ASSERT_TRUE(writer.CASSession(uid, 1, offline));
    const auto offline_ttl = writer.TTL(key);
    EXPECT_GT(offline_ttl, 0) << "offline Session must use a finite TTL";

    // A separate RedisClient instance verifies that the route is Redis-backed,
    // not dependent on the writer's in-memory Session state.
    RedisClient reader;
    ASSERT_TRUE(reader.Start());
    RedisClient::SessionData restored;
    ASSERT_EQ(reader.LoadSessionDetailed(uid, restored),
              RedisClient::SessionLoadStatus::OK);
    EXPECT_EQ(restored.game_server_id, "gs-sticky-test");
    EXPECT_EQ(restored.session_id, "stage3-session-offline");
    EXPECT_TRUE(restored.reconnectable);

    // Reconnect makes the Session online again and must remove the offline TTL.
    RedisClient::SessionData reconnected = offline;
    reconnected.version = 3;
    reconnected.online = true;
    reconnected.reconnectable = true;
    reconnected.session_id = "stage3-session-reconnected";
    reconnected.update_time = 3;
    ASSERT_TRUE(writer.CASSession(uid, 2, reconnected));
    EXPECT_EQ(writer.TTL(key), -1) << "online Session must clear the previous offline TTL";

    // A kick/expiry tombstone must not be accepted as a reconnect source.
    RedisClient::SessionData revoked = reconnected;
    revoked.version = 4;
    revoked.online = false;
    revoked.reconnectable = false;
    revoked.session_id = "stage3-session-revoked";
    revoked.update_time = 4;
    ASSERT_TRUE(writer.CASSession(uid, 3, revoked));
    EXPECT_GT(writer.TTL(key), 0) << "revoked tombstone must have bounded retention";

    RedisClient::SessionData loaded_revoked;
    ASSERT_EQ(reader.LoadSessionDetailed(uid, loaded_revoked),
              RedisClient::SessionLoadStatus::OK);
    EXPECT_FALSE(loaded_revoked.reconnectable);
    EXPECT_EQ(loaded_revoked.game_server_id, "gs-sticky-test");

    EXPECT_TRUE(writer.DeleteSession(uid));
    reader.Stop();
    writer.Stop();
}

TEST(RedisSessionIntegrationTest, ConcurrentFirstLoginCASAllowsOnlyOneWinner) {
    if (std::getenv("RUN_REDIS_INTEGRATION_TESTS") == nullptr) {
        GTEST_SKIP() << "Set RUN_REDIS_INTEGRATION_TESTS=1 to run against configured Redis";
    }

    RedisClient redis;
    ASSERT_TRUE(redis.Start()) << "RedisClient could not connect using project config";

    const uint64_t uid =
        8000000000000000000ULL + static_cast<uint64_t>(::getpid());

    redis.DeleteSession(uid);

    constexpr int kThreads = 16;
    std::atomic<int> winners{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> threads;
    threads.reserve(kThreads);

    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }

            RedisClient::SessionData candidate;
            candidate.uid = uid;
            candidate.version = 1;
            candidate.online = true;
            candidate.reconnectable = true;
            candidate.gateway = "stage2-test";
            candidate.game_server_id = "gs-stage2-test";
            candidate.session_id = "session-" + std::to_string(i);
            candidate.jwt = "token-" + std::to_string(i);
            candidate.client_ip = "127.0.0.1";
            candidate.login_time = 1;
            candidate.update_time = 1;

            if (redis.CASSession(uid, 0, candidate)) {
                winners.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    EXPECT_EQ(winners.load(), 1);

    RedisClient::SessionData stored;
    EXPECT_EQ(
        redis.LoadSessionDetailed(uid, stored),
        RedisClient::SessionLoadStatus::OK);
    EXPECT_EQ(stored.uid, uid);
    EXPECT_EQ(stored.version, 1u);
    EXPECT_EQ(stored.game_server_id, "gs-stage2-test");

    EXPECT_TRUE(redis.DeleteSession(uid));
    redis.Stop();
}

}  // namespace

