#include "client_buffer.h"

#include <algorithm>
#include <cstdlib>
#include <limits>
#include <optional>
#include <string>
#include <vector>
#include <sys/mman.h>  // For shm_open, mmap, munmap
#include <sys/stat.h>  // For S_IRUSR, S_IWUSR
#include <fcntl.h>     // For O_CREAT, O_RDWR
#include <glog/logging.h>
#include <unistd.h>  // For ftruncate, close, shm_unlink

#include "bool_parser.h"
#include "common/client_buffer_allocation.h"
#include "environ.h"
#include "environment_variables.h"

#if defined(USE_SUNRISE)
#include "sunrise_allocator.h"
#endif

namespace mooncake {

std::shared_ptr<ClientBufferAllocator> ClientBufferAllocator::create(
    size_t size, const std::string& protocol, bool use_hugepage,
    std::shared_ptr<DmaBufferAllocator> dma_allocator) {
    return std::shared_ptr<ClientBufferAllocator>(new ClientBufferAllocator(
        size, protocol, use_hugepage, std::move(dma_allocator)));
}

std::shared_ptr<ClientBufferAllocator> ClientBufferAllocator::create(
    void* addr, size_t size, const std::string& protocol) {
    return std::shared_ptr<ClientBufferAllocator>(
        new ClientBufferAllocator(addr, size, protocol));
}

namespace {

// MC_STORE_MADV_HUGEPAGE opts the owned RDMA client buffer into THP backing.
// Off by default; an unparsable value is ignored with a warning.
bool ClientBufferThpRequested() {
    const std::string value = Environ::ReadOr(
        HugepageEnvironmentVariables::MC_STORE_MADV_HUGEPAGE, std::string{});
    if (value.empty()) return false;
    const std::optional<bool> parsed = TryParseBool(value);
    if (!parsed.has_value()) {
        LOG(WARNING) << "Ignoring invalid MC_STORE_MADV_HUGEPAGE='" << value
                     << "'; accepted values: 1/0, true/false, yes/no, on/off";
        return false;
    }
    return *parsed;
}

}  // namespace

ClientBufferAllocator::ClientBufferAllocator(
    size_t size, const std::string& protocol, bool use_hugepage,
    std::shared_ptr<DmaBufferAllocator> dma_allocator)
    : buffer_size_(size),
      use_hugepage_(use_hugepage),
      protocol(protocol),
      dma_allocator_(std::move(dma_allocator)) {
    if (size == 0) {
        buffer_ = nullptr;
        allocator_ = nullptr;
        return;
    }
    // NoF without SGL requires block-aligned slices. A 4 KiB DMA pool base
    // preserves alignment for block-sized staging allocations; ordinary host
    // pools retain their cache-line alignment.
    const size_t alignment = dma_allocator_ ? 4096 : 64;
    if (use_hugepage_) {
        buffer_ = allocate_buffer_mmap_memory(size, alignment);
#ifndef USE_VRAM_SEGMENT
    } else if (protocol == "rdma" && !dma_allocator_ &&
               get_hugepage_size_from_env() == 0 &&
               ClientBufferThpRequested()) {
        // Opt-in (MC_STORE_MADV_HUGEPAGE): back the registered client buffer
        // with THP, like the base-page RDMA global segment. A 4KB-backed
        // buffer needs 512x more NIC translation entries, and ibv_reg_mr()
        // fails with EINVAL on NICs that budget them per 4KB page (e.g.
        // ionic).
        thp_mapped_size_ = align_up(size, SZ_2MB);
        buffer_ =
            allocate_buffer_thp(thp_mapped_size_, ThpNumaPolicy::kInheritTask);
#endif
    } else {
#if defined(USE_SUNRISE)
        if (protocol == "sunrise_link") {
            buffer_ = sunrise_allocate_memory(size, alignment, false);
        } else
#endif
        {
            buffer_ = allocate_buffer_allocator_memory(
                size, protocol, alignment, dma_allocator_.get());
        }
    }
    if (!buffer_) {
        throw std::bad_alloc();
    }

    allocator_ = mooncake::offset_allocator::OffsetAllocator::create(
        reinterpret_cast<uint64_t>(buffer_), size);
}

ClientBufferAllocator::ClientBufferAllocator(void* addr, size_t size,
                                             const std::string& protocol)
    : buffer_size_(size), protocol(protocol) {
    buffer_ = addr;
    is_external_memory_ = true;
    allocator_ = mooncake::offset_allocator::OffsetAllocator::create(
        reinterpret_cast<uint64_t>(buffer_), size);
}

ClientBufferAllocator::~ClientBufferAllocator() {
    // Free the aligned allocated memory or unmap shared memory
    if (!is_external_memory_ && buffer_) {
        if (use_hugepage_) {
            free_buffer_mmap_memory(buffer_, buffer_size_);
        } else if (thp_mapped_size_ > 0) {
            free_buffer_mmap_memory(buffer_, thp_mapped_size_);
        } else {
            free_memory(protocol, buffer_, dma_allocator_.get());
        }
    }
}

std::optional<BufferHandle> ClientBufferAllocator::allocate(size_t size) {
    if (allocator_ == nullptr) {
        return std::nullopt;
    }
    auto handle = allocator_->allocate(size);
    if (!handle) {
        return std::nullopt;
    }

    return std::make_optional<BufferHandle>(shared_from_this(),
                                            std::move(*handle));
}

BufferHandle::BufferHandle(
    std::shared_ptr<ClientBufferAllocator> allocator,
    mooncake::offset_allocator::OffsetAllocationHandle handle)
    : allocator_(std::move(allocator)), handle_(std::move(handle)) {}

BufferHandle::BufferHandle(void* ptr, size_t size,
                           std::function<void()> release_fn)
    : view_ptr_(ptr), view_size_(size), release_fn_(std::move(release_fn)) {}

BufferHandle::~BufferHandle() { Release(); }

BufferHandle& BufferHandle::operator=(BufferHandle&& other) noexcept {
    if (this != &other) {
        // Returning our own allocation frees capacity, so wake waiters after.
        Release();
        allocator_ = std::move(other.allocator_);
        handle_ = std::move(other.handle_);
        notify_on_release_ = other.notify_on_release_;
        view_ptr_ = other.view_ptr_;
        view_size_ = other.view_size_;
        release_fn_ = std::move(other.release_fn_);
        other.view_ptr_ = nullptr;
        other.view_size_ = 0;
    }
    return *this;
}

void BufferHandle::Release() noexcept {
    if (release_fn_) {
        // View handle: dropping the alias does not return the underlying
        // memory, so the owner signals when it actually frees.
        release_fn_();
        return;
    }
    // Free the allocation before signalling so a woken waiter sees the space.
    // Assigning an empty handle runs OffsetAllocationHandle's move-assign,
    // which deallocates the current region.
    handle_ = offset_allocator::OffsetAllocationHandle();
    if (allocator_ && notify_on_release_) {
        allocator_->NotifyReleased();
    }
}

void* BufferHandle::ptr() const {
    return view_ptr_ ? view_ptr_ : handle_.ptr();
}

size_t BufferHandle::size() const {
    return view_ptr_ ? view_size_ : handle_.size();
}

std::optional<ContiguousSliceRange> GetContiguousSliceRange(
    std::span<const Slice> slices) {
    if (slices.empty()) {
        return std::nullopt;
    }

    uintptr_t expected_ptr = 0;
    uintptr_t start_ptr = 0;
    size_t total_size = 0;
    for (size_t i = 0; i < slices.size(); ++i) {
        const auto& slice = slices[i];
        if (slice.ptr == nullptr) {
            return std::nullopt;
        }

        const auto current_ptr = reinterpret_cast<uintptr_t>(slice.ptr);
        if (i == 0) {
            start_ptr = current_ptr;
            expected_ptr = current_ptr;
        } else if (current_ptr != expected_ptr) {
            return std::nullopt;
        }

        if (slice.size > std::numeric_limits<size_t>::max() - total_size) {
            return std::nullopt;
        }
        if (slice.size > std::numeric_limits<uintptr_t>::max() - current_ptr) {
            return std::nullopt;
        }

        total_size += slice.size;
        expected_ptr = current_ptr + slice.size;
    }

    if (total_size == 0) {
        return std::nullopt;
    }

    return ContiguousSliceRange{.ptr = reinterpret_cast<void*>(start_ptr),
                                .size = total_size};
}

// Utility functions for buffer and slice management
std::vector<Slice> split_into_slices(BufferHandle& handle) {
    auto base = static_cast<uint8_t*>(handle.ptr());
    auto length = handle.size();
    return split_into_slices(base, length);
}

std::vector<Slice> split_into_slices(void* buffer, size_t length) {
    std::vector<Slice> slices;
    auto base = static_cast<uint8_t*>(buffer);
    size_t offset = 0;

    while (offset < length) {
        size_t chunk_size = std::min(length - offset, kMaxSliceSize);
        slices.push_back({base + offset, chunk_size});
        offset += chunk_size;
    }
    return slices;
}

uint64_t calculate_total_size(const Replica::Descriptor& replica) {
    uint64_t total_length = 0;
    if (replica.is_disk_replica()) {
        auto& disk_descriptor = replica.get_disk_descriptor();
        total_length = disk_descriptor.object_size;
    } else if (replica.is_local_disk_replica()) {
        total_length = replica.get_local_disk_descriptor().object_size;
    } else if (replica.is_dfs_replica()) {
        total_length = replica.get_dfs_descriptor().object_size;
    } else if (replica.is_shared_kv_replica()) {
        total_length = replica.get_shared_kv_descriptor().object_size;
    } else if (replica.is_nof_replica()) {
        total_length = replica.get_nof_descriptor().buffer_descriptor.size_;
    } else {
        total_length = replica.get_memory_descriptor().buffer_descriptor.size_;
    }
    return total_length;
}

int allocateSlices(std::vector<Slice>& slices,
                   const Replica::Descriptor& replica, void* buffer_ptr) {
    if (replica.is_disk_replica()) {
        // For disk-based replica, split into slices based on file size
        uint64_t offset = 0;
        uint64_t total_length = replica.get_disk_descriptor().object_size;
        while (offset < total_length) {
            auto chunk_size = std::min(total_length - offset, kMaxSliceSize);
            void* chunk_ptr = static_cast<char*>(buffer_ptr) + offset;
            slices.emplace_back(Slice{chunk_ptr, chunk_size});
            offset += chunk_size;
        }
    } else if (replica.is_local_disk_replica()) {
        slices.emplace_back(
            Slice{buffer_ptr, replica.get_local_disk_descriptor().object_size});
    } else if (replica.is_dfs_replica()) {
        slices.emplace_back(
            Slice{buffer_ptr, replica.get_dfs_descriptor().object_size});
    } else if (replica.is_shared_kv_replica()) {
        slices.emplace_back(
            Slice{buffer_ptr, replica.get_shared_kv_descriptor().object_size});
    } else if (replica.is_nof_replica()) {
        auto& handle = replica.get_nof_descriptor().buffer_descriptor;
        void* chunk_ptr = buffer_ptr;
        slices.emplace_back(Slice{chunk_ptr, handle.size_});
    } else {
        // For memory-based replica, split into slices based on buffer
        // descriptors
        auto& handle = replica.get_memory_descriptor().buffer_descriptor;
        void* chunk_ptr = buffer_ptr;
        slices.emplace_back(Slice{chunk_ptr, handle.size_});
    }
    return 0;
}

}  // namespace mooncake
