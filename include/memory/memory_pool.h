#pragma once

#include <cstddef>

namespace memory {

// Initialize the process-wide fixed-size allocator.
// size == 0 selects the 16 MiB default. Initialization is one-shot:
// repeating the same size succeeds; requesting a different size fails.
// The mapping remains valid until process exit.
bool mp_init(std::size_t size = 0);

// Allocate up to 4096 bytes from the matching size class.
// Returns nullptr before initialization, for size == 0, for requests > 4096,
// or when the requested size class is exhausted. Returned storage is aligned
// to alignof(std::max_align_t).
void* mp_alloc(std::size_t size);

// Return a pointer allocated by mp_alloc. Null, foreign, interior, and already
// freed pointers are ignored. The allocator is thread-safe.
void mp_free(void* ptr);

} // namespace memory
