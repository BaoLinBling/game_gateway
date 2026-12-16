#pragma once

#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace coroutine {

class ThreadPool {
public:

    explicit ThreadPool(
        size_t thread_num =
            std::thread::hardware_concurrency());

    ~ThreadPool();

    void Stop();

    template<typename F, typename... Args>
    auto Submit(
        F&& f,
        Args&&... args)
        -> std::future<
            typename std::invoke_result<
                F,
                Args...>::type> {

        using ReturnType =
            typename std::invoke_result<
                F,
                Args...>::type;

        auto task =
            std::make_shared<
                std::packaged_task<
                    ReturnType()>>(
                        std::bind(
                            std::forward<F>(f),
                            std::forward<Args>(args)...));

        std::future<ReturnType> res =
            task->get_future();

        {
            std::unique_lock lock(
                mutex_);

            tasks_.emplace(
                [task]() {

                    (*task)();
                });
        }

        cond_.notify_one();

        return res;
    }

private:

    void WorkerLoop();

private:

    std::vector<std::thread>
        workers_;

    std::queue<
        std::function<void()>>
            tasks_;

    std::mutex mutex_;

    std::condition_variable cond_;

    bool stop_ = false;
};

}