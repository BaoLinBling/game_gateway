#pragma once

#include "middleware/mysql/mysql_conn.h"

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

class MySQLPool {
public:
    static MySQLPool& getInstance();
    ~MySQLPool();

    // The returned shared_ptr is a connection lease. The connection is
    // automatically returned to the pool when the last copy is destroyed.
    std::shared_ptr<MySQLConn> getConnection(long timeoutMs = 3000);

    bool exec(const std::string& sql);
    bool execPrepared(const std::string& sql,
                      const std::vector<std::string>& params);

    std::vector<std::map<std::string, std::string>> query(
        const std::string& sql);

    std::vector<std::map<std::string, std::string>> queryPrepared(
        const std::string& sql,
        const std::vector<std::string>& params);

    bool transaction(std::function<bool(MySQLConn&)> func);

private:
    explicit MySQLPool(int size = 8);

    MySQLPool(const MySQLPool&) = delete;
    MySQLPool& operator=(const MySQLPool&) = delete;

    void startIdleCheckThread();
    void checkIdleConnections();

    struct SharedState {
        std::mutex mutex;
        std::condition_variable cv;
        std::queue<std::unique_ptr<MySQLConn>> available;
        std::size_t capacity{0};
        std::size_t in_use{0};
        std::size_t waiters{0};
        bool shutting_down{false};
    };

    std::shared_ptr<SharedState> state_;
    std::atomic<bool> running_{true};
    std::thread check_thread_;
    int idle_timeout_sec_{30};
};
