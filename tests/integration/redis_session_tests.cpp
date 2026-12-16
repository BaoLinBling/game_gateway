#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

#include <unistd.h>

#include "middleware/redis/redis_client.h"

namespace {

bool RedisIntegrationEnabled() {
    const char* value = std::getenv("RUN_REDIS_INTEGRATION_TESTS");
    return value != nullptr && std::string(value) == "1";
}

class ScopedSessionCleanup {
public:
    ScopedSessionCleanup(RedisClient& client, uint64_t uid)
        : client_(client), uid_(uid) {}
    ~ScopedSessionCleanup() { (void)client_.DeleteSession(uid_); }
    ScopedSessionCleanup(const ScopedSessionCleanup&) = delete;
    ScopedSessionCleanup& operator=(const ScopedSessionCleanup&) = delete;
private:
    RedisClient& client_;
    uint64_t uid_;
};

TEST(RedisSessionIntegrationTest, GameServerRouteSurvivesReconnectWindowAndRevocationIsPersisted) {
    if (!RedisIntegrationEnabled()) {
        GTEST_SKIP() << "Set RUN_REDIS_INTEGRATION_TESTS=1 to run against Redis at 127.0.0.1:6379";
    }

    RedisClient writer;
    ASSERT_TRUE(writer.Start());
    const uint64_t uid =
        8100000000000000000ULL + static_cast<uint64_t>(::getpid());
    const std::string key = "session:" + std::to_string(uid);
    (void)writer.DeleteSession(uid);
    ScopedSessionCleanup cleanup(writer, uid);

    RedisClient::SessionData online;
    online.uid = uid;
    online.version = 1;
    online.online = true;
    online.reconnectable = true;
    online.gateway = "gw-redis-lifecycle-test";
    online.game_server_id = "gs-sticky-test";
    online.session_id = "redis-session-online";
    online.jwt = "redis-session-token";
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
    offline.session_id = "redis-session-offline";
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
    EXPECT_EQ(restored.session_id, "redis-session-offline");
    EXPECT_TRUE(restored.reconnectable);

    // Reconnect makes the Session online again and must remove the offline TTL.
    RedisClient::SessionData reconnected = offline;
    reconnected.version = 3;
    reconnected.online = true;
    reconnected.reconnectable = true;
    reconnected.session_id = "redis-session-reconnected";
    reconnected.update_time = 3;
    ASSERT_TRUE(writer.CASSession(uid, 2, reconnected));
    EXPECT_EQ(writer.TTL(key), -1) << "online Session must clear the previous offline TTL";

    // A kick/expiry tombstone must not be accepted as a reconnect source.
    RedisClient::SessionData revoked = reconnected;
    revoked.version = 4;
    revoked.online = false;
    revoked.reconnectable = false;
    revoked.session_id = "redis-session-revoked";
    revoked.update_time = 4;
    ASSERT_TRUE(writer.CASSession(uid, 3, revoked));
    EXPECT_GT(writer.TTL(key), 0) << "revoked tombstone must have bounded retention";

    RedisClient::SessionData loaded_revoked;
    ASSERT_EQ(reader.LoadSessionDetailed(uid, loaded_revoked),
              RedisClient::SessionLoadStatus::OK);
    EXPECT_FALSE(loaded_revoked.reconnectable);
    EXPECT_EQ(loaded_revoked.game_server_id, "gs-sticky-test");

    reader.Stop();
}

TEST(RedisSessionIntegrationTest, ConcurrentFirstLoginCASAllowsOnlyOneWinner) {
    if (!RedisIntegrationEnabled()) {
        GTEST_SKIP() << "Set RUN_REDIS_INTEGRATION_TESTS=1 to run against Redis at 127.0.0.1:6379";
    }

    RedisClient redis;
    ASSERT_TRUE(redis.Start()) << "RedisClient could not connect using project config";

    const uint64_t uid =
        8000000000000000000ULL + static_cast<uint64_t>(::getpid());

    (void)redis.DeleteSession(uid);
    ScopedSessionCleanup cleanup(redis, uid);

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
            candidate.gateway = "gw-redis-cas-test";
            candidate.game_server_id = "gs-redis-cas-test";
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
    EXPECT_EQ(stored.game_server_id, "gs-redis-cas-test");

}


} // namespace
