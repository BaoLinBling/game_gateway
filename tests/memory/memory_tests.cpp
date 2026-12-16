#include <gtest/gtest.h>

#include "memory/memory_pool.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <mutex>
#include <set>
#include <thread>
#include <vector>

namespace {

constexpr std::size_t kTestPoolSize = 8ULL * 1024ULL * 1024ULL;

TEST(MemoryPoolTest, InitializationIsOneShotAndIdempotent) {
    EXPECT_TRUE(memory::mp_init(kTestPoolSize));
    EXPECT_FALSE(memory::mp_init(kTestPoolSize / 2));
}

TEST(MemoryPoolTest, AllocatesEverySizeClassWithCorrectAlignment) {
    constexpr std::array<std::size_t, 12> sizes{{
        1, 64, 65, 128, 129, 256, 257, 512, 513, 1024, 1025, 4096
    }};

    std::vector<void*> allocations;
    std::set<void*> unique_pointers;
    allocations.reserve(sizes.size());

    for (const std::size_t size : sizes) {
        void* ptr = memory::mp_alloc(size);
        ASSERT_NE(ptr, nullptr) << "allocation failed for size " << size;
        EXPECT_EQ(reinterpret_cast<std::uintptr_t>(ptr) % alignof(std::max_align_t), 0U);
        EXPECT_TRUE(unique_pointers.insert(ptr).second);
        allocations.push_back(ptr);
    }

    for (void* ptr : allocations) {
        memory::mp_free(ptr);
    }
}

TEST(MemoryPoolTest, RejectsUnsupportedSizes) {
    EXPECT_EQ(memory::mp_alloc(0), nullptr);
    EXPECT_EQ(memory::mp_alloc(4097), nullptr);
}

TEST(MemoryPoolTest, EverySizeClassCanBeExhaustedAndFullyReused) {
    constexpr std::array<std::size_t, 6> sizes{{64, 128, 256, 512, 1024, 4096}};

    for (const std::size_t size : sizes) {
        std::vector<void*> allocations;
        for (;;) {
            void* ptr = memory::mp_alloc(size);
            if (ptr == nullptr) {
                break;
            }
            allocations.push_back(ptr);
        }

        ASSERT_FALSE(allocations.empty()) << "size class " << size << " had no capacity";
        EXPECT_EQ(memory::mp_alloc(size), nullptr);

        for (void* ptr : allocations) {
            memory::mp_free(ptr);
        }

        std::vector<void*> reused;
        reused.reserve(allocations.size());
        for (std::size_t i = 0; i < allocations.size(); ++i) {
            void* ptr = memory::mp_alloc(size);
            ASSERT_NE(ptr, nullptr) << "size class " << size << " lost capacity after free";
            reused.push_back(ptr);
        }
        EXPECT_EQ(memory::mp_alloc(size), nullptr);

        for (void* ptr : reused) {
            memory::mp_free(ptr);
        }
    }
}

TEST(MemoryPoolTest, ExhaustionReturnsNullAndFreedBlocksCanBeReused) {
    std::vector<void*> allocations;
    for (;;) {
        void* ptr = memory::mp_alloc(4096);
        if (ptr == nullptr) {
            break;
        }
        allocations.push_back(ptr);
    }

    ASSERT_FALSE(allocations.empty());
    EXPECT_EQ(memory::mp_alloc(4096), nullptr);

    for (void* ptr : allocations) {
        memory::mp_free(ptr);
    }

    void* reused = memory::mp_alloc(4096);
    ASSERT_NE(reused, nullptr);
    memory::mp_free(reused);
}

TEST(MemoryPoolTest, IgnoresForeignInteriorAndDuplicateFrees) {
    void* ptr = memory::mp_alloc(128);
    ASSERT_NE(ptr, nullptr);

    memory::mp_free(static_cast<unsigned char*>(ptr) + 1);
    int foreign_stack_value = 0;
    memory::mp_free(&foreign_stack_value);

    void* foreign_heap_value = std::malloc(128);
    ASSERT_NE(foreign_heap_value, nullptr);
    memory::mp_free(foreign_heap_value);
    std::free(foreign_heap_value);

    memory::mp_free(ptr);
    memory::mp_free(ptr); // A duplicate free must not insert the same block twice.

    void* first = memory::mp_alloc(128);
    void* second = memory::mp_alloc(128);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    EXPECT_NE(first, second);
    memory::mp_free(first);
    memory::mp_free(second);
}

TEST(MemoryPoolTest, SupportsConcurrentAllocateAndFree) {
    constexpr int kThreadCount = 8;
    constexpr int kIterations = 3000;

    std::mutex active_mutex;
    std::set<void*> active_allocations;
    std::atomic<bool> failed{false};
    std::vector<std::thread> threads;
    threads.reserve(kThreadCount);

    for (int thread_index = 0; thread_index < kThreadCount; ++thread_index) {
        threads.emplace_back([&]() {
            for (int iteration = 0; iteration < kIterations; ++iteration) {
                void* ptr = memory::mp_alloc(128);
                if (ptr == nullptr) {
                    failed.store(true, std::memory_order_relaxed);
                    continue;
                }

                {
                    std::lock_guard<std::mutex> lock(active_mutex);
                    if (!active_allocations.insert(ptr).second) {
                        failed.store(true, std::memory_order_relaxed);
                    }
                }

                static_cast<unsigned char*>(ptr)[0] = 0xA5;

                {
                    std::lock_guard<std::mutex> lock(active_mutex);
                    active_allocations.erase(ptr);
                }
                memory::mp_free(ptr);
            }
        });
    }

    for (std::thread& thread : threads) {
        thread.join();
    }

    EXPECT_TRUE(active_allocations.empty());
    EXPECT_FALSE(failed.load(std::memory_order_relaxed));
}

} // namespace

int main(int argc, char** argv) {
    if (!memory::mp_init(kTestPoolSize)) {
        return EXIT_FAILURE;
    }

    testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
