#include <chrono>
#include <iostream>
#include <thread>

#include "coroutine_cpp20/advanced_scheduler.h"

using namespace coroutine_cpp20;

namespace {

void FakeWork() {
    volatile int value = 0;
    for (int i = 0; i < 100; ++i) {
        value += i;
    }
    (void)value;
}


int RunSchedulerTest() {
    auto& scheduler = AdvancedScheduler::instance();
    const auto start = std::chrono::steady_clock::now();

    for (int i = 0; i < 10000; ++i) {
        scheduler.schedule(FakeWork);
    }

    // Preserve the original benchmark's fixed observation window.
    std::this_thread::sleep_for(std::chrono::seconds(1));
    const auto end = std::chrono::steady_clock::now();
    return static_cast<int>(
        std::chrono::duration_cast<std::chrono::microseconds>(end - start).count());
}

}  // namespace

int main() {
    const int elapsed_us = RunSchedulerTest();
    // Emit machine-readable CSV to stdout. Callers choose the output path;
    // this executable must not write to a developer-specific absolute path.
    std::cout << "type,ops,time_us\n";
    std::cout << "cpp20_scheduler,10000," << elapsed_us << '\n';
    return 0;
}
