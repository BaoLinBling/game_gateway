#include "memory/memory_pool.h"

#include <array>
#include <cstdint>
#include <mutex>
#include <sys/mman.h>

namespace memory {
namespace {

constexpr std::size_t kDefaultPoolSize = 16ULL * 1024ULL * 1024ULL;
constexpr std::array<std::size_t, 6> kBlockSizes{{64, 128, 256, 512, 1024, 4096}};
constexpr std::uint64_t kBlockMagic = 0x4D504F4F4C424C4FULL; // "MPOOLBLO"
constexpr std::size_t kAlignment = alignof(std::max_align_t);

constexpr std::size_t align_up(std::size_t value, std::size_t alignment) noexcept {
    return (value + alignment - 1) / alignment * alignment;
}

struct alignas(std::max_align_t) BlockHeader {
    BlockHeader* next;
    std::uint64_t magic;
    std::uint32_t class_index;
    bool in_use;
};

constexpr std::size_t kHeaderSize = sizeof(BlockHeader);

struct SizeClass {
    char* begin{nullptr};
    std::size_t region_size{0};
    std::size_t stride{0};
    std::size_t block_count{0};
    BlockHeader* free_list{nullptr};
};

std::mutex g_mutex;
std::size_t g_size = 0;
bool g_initialized = false;
std::array<SizeClass, kBlockSizes.size()> g_classes{};

int size_to_index(std::size_t size) noexcept {
    if (size == 0) {
        return -1;
    }

    for (std::size_t i = 0; i < kBlockSizes.size(); ++i) {
        if (size <= kBlockSizes[i]) {
            return static_cast<int>(i);
        }
    }
    return -1;
}

} // namespace

bool mp_init(std::size_t size) {
    std::lock_guard<std::mutex> lock(g_mutex);

    if (size == 0) {
        size = kDefaultPoolSize;
    }

    // Initialization is process-wide and intentionally one-shot. Repeating the
    // same request is harmless; changing the pool underneath live pointers is not.
    if (g_initialized) {
        return size == g_size;
    }

    const std::size_t region_size = (size / kBlockSizes.size()) / kAlignment * kAlignment;
    if (region_size == 0) {
        return false;
    }

    for (std::size_t i = 0; i < kBlockSizes.size(); ++i) {
        const std::size_t stride = align_up(kHeaderSize + kBlockSizes[i], kAlignment);
        if (region_size < stride) {
            return false;
        }
    }

    void* mapping = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                         MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mapping == MAP_FAILED) {
        return false;
    }

    auto* base = static_cast<char*>(mapping);
    for (std::size_t i = 0; i < kBlockSizes.size(); ++i) {
        SizeClass& size_class = g_classes[i];
        size_class.begin = base + i * region_size;
        size_class.region_size = region_size;
        size_class.stride = align_up(kHeaderSize + kBlockSizes[i], kAlignment);
        size_class.block_count = region_size / size_class.stride;
        size_class.free_list = nullptr;

        for (std::size_t block = 0; block < size_class.block_count; ++block) {
            auto* header = reinterpret_cast<BlockHeader*>(
                size_class.begin + block * size_class.stride);
            header->next = size_class.free_list;
            header->magic = kBlockMagic;
            header->class_index = static_cast<std::uint32_t>(i);
            header->in_use = false;
            size_class.free_list = header;
        }
    }

    g_size = size;
    g_initialized = true;
    return true;
}

void* mp_alloc(std::size_t size) {
    const int index = size_to_index(size);
    if (index < 0) {
        return nullptr;
    }

    std::lock_guard<std::mutex> lock(g_mutex);
    if (!g_initialized) {
        return nullptr;
    }

    SizeClass& size_class = g_classes[static_cast<std::size_t>(index)];
    BlockHeader* header = size_class.free_list;
    if (header == nullptr) {
        return nullptr;
    }

    size_class.free_list = header->next;
    header->next = nullptr;
    header->in_use = true;
    return reinterpret_cast<char*>(header) + kHeaderSize;
}

void mp_free(void* ptr) {
    if (ptr == nullptr) {
        return;
    }

    std::lock_guard<std::mutex> lock(g_mutex);
    if (!g_initialized) {
        return;
    }

    const auto address = reinterpret_cast<std::uintptr_t>(ptr);

    // Locate the owning size-class region before touching memory preceding ptr.
    for (std::size_t i = 0; i < g_classes.size(); ++i) {
        SizeClass& size_class = g_classes[i];
        const auto region_begin = reinterpret_cast<std::uintptr_t>(size_class.begin);
        const auto region_end = region_begin + size_class.region_size;
        if (address < region_begin + kHeaderSize || address >= region_end) {
            continue;
        }

        const std::size_t payload_offset = static_cast<std::size_t>(address - region_begin);
        if (payload_offset < kHeaderSize) {
            return;
        }
        const std::size_t header_offset = payload_offset - kHeaderSize;
        if (header_offset % size_class.stride != 0) {
            return;
        }

        const std::size_t block_index = header_offset / size_class.stride;
        if (block_index >= size_class.block_count) {
            return;
        }

        auto* header = reinterpret_cast<BlockHeader*>(size_class.begin + header_offset);
        if (reinterpret_cast<char*>(header) + kHeaderSize != ptr ||
            header->magic != kBlockMagic ||
            header->class_index != i ||
            !header->in_use) {
            return;
        }

        header->in_use = false;
        header->next = size_class.free_list;
        size_class.free_list = header;
        return;
    }
    
}

} // namespace memory
