#include "client_buffer.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <limits>
#include <optional>
#include <string>
#include <vector>
#include <sys/mman.h>  // For shm_open, mmap, munmap
#include <sys/stat.h>  // For S_IRUSR, S_IWUSR
#include <fcntl.h>     // For O_CREAT, O_RDWR
#include <glog/logging.h>
#include <unistd.h>  // For ftruncate, close, shm_unlink

#include "common/client_buffer_allocation.h"

namespace mooncake {

std::shared_ptr<ClientBufferAllocator> ClientBufferAllocator::create(
    size_t size, const std::string& protocol, bool use_hugepage) {
    return std::shared_ptr<ClientBufferAllocator>(
        new ClientBufferAllocator(size, protocol, use_hugepage));
}

// The caller retains ownership of the external buffer.
tl::expected<std::shared_ptr<ClientBufferAllocator>, ErrorCode>
ClientBufferAllocator::create(void* addr, size_t size,
                              const std::string& /*protocol*/) {
    const auto base = reinterpret_cast<uintptr_t>(addr);
    if (!addr || size == 0 ||
        size > std::numeric_limits<uintptr_t>::max() - base) {
        LOG(ERROR) << "Invalid external buffer, addr=" << addr
                   << ", size=" << size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    try {
        return std::shared_ptr<ClientBufferAllocator>(
            new ClientBufferAllocator(addr, size));
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to create external buffer allocator: "
                   << e.what();
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

ClientBufferAllocator::ClientBufferAllocator(size_t size,
                                             const std::string& protocol,
                                             bool use_hugepage)
    : owned_buffer_(nullptr, BufferDeleter{protocol}), buffer_size_(size) {
    if (size == 0) return;

    constexpr size_t ALIGNMENT = 64;
    if (use_hugepage) {
        auto& mapped_size = owned_buffer_.get_deleter().mapped_size;
        owned_buffer_.reset(
            allocate_buffer_mmap_memory(size, ALIGNMENT, mapped_size));
    } else {
        owned_buffer_.reset(
            allocate_buffer_allocator_memory(size, protocol, ALIGNMENT));
    }
    if (!owned_buffer_) {
        LOG(ERROR) << "Failed to allocate client buffer, size=" << size
                   << ", protocol=" << protocol << ", mmap=" << use_hugepage;
        throw std::bad_alloc();
    }

    // The owner also releases the buffer if offset allocator creation throws.
    try {
        allocator_ = offset_allocator::OffsetAllocator::create(
            reinterpret_cast<uint64_t>(owned_buffer_.get()), size);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to create buffer offset allocator, size=" << size
                   << ": " << e.what();
        throw;
    }
}

ClientBufferAllocator::ClientBufferAllocator(void* addr, size_t size)
    : owned_buffer_(nullptr, BufferDeleter{}),
      external_buffer_(addr),
      buffer_size_(size),
      allocator_(offset_allocator::OffsetAllocator::create(
          reinterpret_cast<uint64_t>(addr), size)) {}

void ClientBufferAllocator::BufferDeleter::operator()(
    void* ptr) const noexcept {
    if (mapped_size != 0) {
        free_buffer_mmap_memory(ptr, mapped_size);
    } else {
        free_memory(protocol, ptr);
    }
}

ClientBufferAllocator::~ClientBufferAllocator() = default;

std::optional<BufferHandle> ClientBufferAllocator::allocate(size_t size) {
    // Reject oversized requests before the offset allocator rounds them up.
    if (allocator_ == nullptr || size > buffer_size_) {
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

BufferHandle::~BufferHandle() {
    // The OffsetAllocationHandle destructor will automatically deallocate
    // No need to manually call deallocate
}

void* BufferHandle::ptr() const { return handle_.ptr(); }

size_t BufferHandle::size() const { return handle_.size(); }

// Utility functions for buffer and slice management
size_t CalculateSliceSize(std::span<const Slice> slices) {
    size_t slice_size = 0;
    for (const auto& slice : slices) {
        slice_size += slice.size;
    }
    return slice_size;
}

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

}  // namespace mooncake
