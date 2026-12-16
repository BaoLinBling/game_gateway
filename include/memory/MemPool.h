#pragma once

#include <cstdlib>

// Legacy compatibility wrapper. The old implementation exposed global
// operator new/delete overloads from this header and maintained only one free
// slot, which was not a valid allocator. Keep the class API for source
// compatibility, but delegate to the standard allocator. New code that needs
// the fixed-size pool should use memory/memory_pool.h explicitly.
class MemPool {
public:
    static MemPool& instance() {
        static MemPool pool;
        return pool;
    }

    void* malloc(std::size_t size) noexcept {
        return std::malloc(size == 0 ? 1 : size);
    }

    void free(void* ptr) noexcept {
        std::free(ptr);
    }

private:
    MemPool() = default;
};

// Intentionally no global operator new/delete overloads here.
