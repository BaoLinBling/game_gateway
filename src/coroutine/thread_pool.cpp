#include "coroutine/thread_pool.h"

namespace coroutine {

ThreadPool::ThreadPool(
    size_t thread_num) {

    for (size_t i = 0;
         i < thread_num;
         ++i) {

        workers_.emplace_back(
            [this]() {

                WorkerLoop();
            });
    }
}

ThreadPool::~ThreadPool() {

    Stop();
}

void ThreadPool::Stop() {

    {
        std::unique_lock lock(
            mutex_);

        stop_ = true;
    }

    cond_.notify_all();

    for (auto& t : workers_) {

        if (t.joinable()) {

            t.join();
        }
    }
}

void ThreadPool::WorkerLoop() {

    while (true) {

        std::function<void()> task;

        {
            std::unique_lock lock(
                mutex_);

            cond_.wait(
                lock,
                [this]() {

                    return stop_
                        || !tasks_.empty();
                });

            if (stop_
                && tasks_.empty()) {

                return;
            }

            task =
                std::move(
                    tasks_.front());

            tasks_.pop();
        }

        task();
    }
    
}

}