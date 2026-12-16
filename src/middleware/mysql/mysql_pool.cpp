#include "middleware/mysql/mysql_pool.h"

#include "common/config_manager.h"
#include "common/logger.h"

#include <chrono>
#include <ctime>
#include <exception>
#include <memory>
#include <thread>
#include <utility>

MySQLPool::MySQLPool(int size)
    : state_(std::make_shared<SharedState>())
{
    MySQLConfig config =
        ConfigManager::instance().getMySQLConfig();

    if (config.pool_size > 0) {
        size = config.pool_size;
    }
    if (size <= 0) {
        size = 8;
    }

    state_->capacity = static_cast<std::size_t>(size);

    SPDLOG_INFO(
        "MySQLPool initializing host={} port={} db={} pool_size={}",
        config.host,
        config.port,
        config.db,
        state_->capacity);

    std::size_t created = 0;
    for (int i = 0; i < size; ++i) {
        auto conn = std::make_unique<MySQLConn>();

        if (!conn->connect(
                config.host,
                config.port,
                config.user,
                config.password,
                config.db)) {
            SPDLOG_ERROR(
                "MySQLPool connection initialization failed "
                "host={} port={} db={} index={}",
                config.host,
                config.port,
                config.db,
                i);
            continue;
        }

        conn->setLastUsed(std::time(nullptr));
        state_->available.push(std::move(conn));
        ++created;
    }

    SPDLOG_INFO(
        "MySQLPool initialized capacity={} available_connections={} "
        "missing_connections={}",
        state_->capacity,
        created,
        state_->capacity - created);

    startIdleCheckThread();
}

MySQLPool& MySQLPool::getInstance()
{
    static MySQLPool instance(8);
    return instance;
}

MySQLPool::~MySQLPool()
{
    running_.store(false, std::memory_order_release);

    if (check_thread_.joinable()) {
        check_thread_.join();
    }

    if (!state_) {
        return;
    }

    {
        std::lock_guard<std::mutex> lock(state_->mutex);
        state_->shutting_down = true;

        // Idle connections can be destroyed immediately. Checked-out
        // connections keep SharedState alive through their lease deleter.
        while (!state_->available.empty()) {
            state_->available.pop();
        }
    }

    state_->cv.notify_all();
}


void MySQLPool::startIdleCheckThread()
{
    check_thread_ = std::thread(
        &MySQLPool::checkIdleConnections,
        this);
}

void MySQLPool::checkIdleConnections()
{
    while (running_.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(std::chrono::seconds(3));

        if (!running_.load(std::memory_order_acquire)) {
            break;
        }

        const MySQLConfig config =
            ConfigManager::instance().getMySQLConfig();

        std::size_t candidates = 0;
        {
            std::lock_guard<std::mutex> lock(state_->mutex);
            candidates = state_->available.size();
        }

        // Remove one idle connection at a time. The potentially slow
        // mysql_real_connect() is deliberately performed without holding
        // the pool mutex, so borrowers are not blocked by reconnects.
        for (std::size_t i = 0; i < candidates; ++i) {
            std::unique_ptr<MySQLConn> old_connection;

            {
                std::lock_guard<std::mutex> lock(state_->mutex);
                if (state_->shutting_down ||
                    state_->available.empty()) {
                    break;
                }

                old_connection =
                    std::move(state_->available.front());
                state_->available.pop();
            }

            if (!old_connection) {
                continue;
            }

            const auto idle_seconds =
                std::time(nullptr) - old_connection->getLastUsed();

            if (idle_seconds > idle_timeout_sec_) {
                auto replacement = std::make_unique<MySQLConn>();

                if (replacement->connect(
                        config.host,
                        config.port,
                        config.user,
                        config.password,
                        config.db)) {
                    replacement->setLastUsed(std::time(nullptr));
                    old_connection = std::move(replacement);
                } else {
                    SPDLOG_ERROR(
                        "MySQLPool idle connection refresh failed "
                        "host={} port={} db={} idle_seconds={}",
                        config.host,
                        config.port,
                        config.db,
                        idle_seconds);
                }
            }

            {
                std::lock_guard<std::mutex> lock(state_->mutex);
                if (!state_->shutting_down &&
                    state_->available.size() < state_->capacity) {
                    state_->available.push(std::move(old_connection));
                }
            }

            state_->cv.notify_one();
        }
    }
}

std::shared_ptr<MySQLConn>
MySQLPool::getConnection(long timeoutMs)
{
    const auto state = state_;
    if (!state || timeoutMs < 0) {
        return {};
    }

    std::unique_ptr<MySQLConn> owned_connection;

    {
        std::unique_lock<std::mutex> lock(state->mutex);

        ++state->waiters;
        const bool ready = state->cv.wait_for(
            lock,
            std::chrono::milliseconds(timeoutMs),
            [&state]() {
                return state->shutting_down ||
                       !state->available.empty();
            });
        --state->waiters;

        if (!ready || state->shutting_down ||
            state->available.empty()) {
            SPDLOG_ERROR(
                "MySQLPool getConnection timeout "
                "timeout_ms={} available={} in_use={} capacity={} waiters={}",
                timeoutMs,
                state->available.size(),
                state->in_use,
                state->capacity,
                state->waiters);
            return {};
        }

        owned_connection = std::move(state->available.front());
        state->available.pop();
        ++state->in_use;
    }

    if (!owned_connection) {
        std::lock_guard<std::mutex> lock(state->mutex);
        if (state->in_use > 0) {
            --state->in_use;
        }
        state->cv.notify_one();
        return {};
    }

    owned_connection->setLastUsed(std::time(nullptr));
    MySQLConn* raw_connection = owned_connection.release();

    // The deleter is the single connection-return path. It captures the
    // shared pool state rather than `this`, so a lease cannot call a
    // destroyed MySQLPool object during process shutdown.
    return std::shared_ptr<MySQLConn>(
        raw_connection,
        [state](MySQLConn* connection) noexcept {
            if (connection == nullptr) {
                return;
            }

            std::unique_ptr<MySQLConn> owned(connection);

            try {
                {
                    std::lock_guard<std::mutex> lock(state->mutex);

                    if (state->in_use > 0) {
                        --state->in_use;
                    }

                    if (!state->shutting_down &&
                        state->available.size() < state->capacity) {
                        owned->setLastUsed(std::time(nullptr));
                        state->available.push(std::move(owned));
                    }
                }

                state->cv.notify_one();
            } catch (const std::exception& ex) {
                SPDLOG_ERROR(
                    "MySQLPool failed to return connection: {}",
                    ex.what());
                // `owned` destroys the connection if re-queueing failed.
            } catch (...) {
                SPDLOG_ERROR(
                    "MySQLPool failed to return connection: unknown exception");
            }
        });
}

bool MySQLPool::exec(const std::string& sql)
{
    auto conn = getConnection();
    if (!conn) {
        return false;
    }

    // Connection lease returns automatically, including exceptional exits.
    return conn->exec(sql);
}

bool MySQLPool::execPrepared(
    const std::string& sql,
    const std::vector<std::string>& params)
{
    auto conn = getConnection();
    if (!conn) return false;
    return conn->execPrepared(sql, params);
}

std::vector<std::map<std::string, std::string>>
MySQLPool::query(const std::string& sql)
{
    auto conn = getConnection();
    if (!conn) {
        SPDLOG_ERROR(
            "MySQLPool query failed: connection unavailable");
        return {};
    }

    return conn->query(sql);
}

std::vector<std::map<std::string, std::string>>
MySQLPool::queryPrepared(
    const std::string& sql,
    const std::vector<std::string>& params)
{
    auto conn = getConnection();
    if (!conn) {
        SPDLOG_ERROR(
            "MySQLPool queryPrepared failed: connection unavailable");
        return {};
    }

    return conn->queryPrepared(sql, params);
}

bool MySQLPool::transaction(
    std::function<bool(MySQLConn&)> func)
{
    if (!func) {
        return false;
    }

    auto conn = getConnection();
    if (!conn) {
        return false;
    }

    if (!conn->exec("START TRANSACTION")) {
        SPDLOG_ERROR("MySQLPool transaction failed to begin");
        return false;
    }

    bool operation_ok = false;
    try {
        operation_ok = func(*conn);
    } catch (const std::exception& ex) {
        SPDLOG_ERROR(
            "MySQLPool transaction callback exception: {}",
            ex.what());
        conn->exec("ROLLBACK");
        return false;
    } catch (...) {
        SPDLOG_ERROR(
            "MySQLPool transaction callback exception: unknown");
        conn->exec("ROLLBACK");
        return false;
    }

    if (!operation_ok) {
        if (!conn->exec("ROLLBACK")) {
            SPDLOG_ERROR("MySQLPool transaction rollback failed");
        }
        return false;
    }

    if (!conn->exec("COMMIT")) {
        SPDLOG_ERROR("MySQLPool transaction commit failed; attempting rollback");
        conn->exec("ROLLBACK");
        return false;
    }

    return true;
}
