#pragma once

#include <optional>
#include <memory>
#include <span>
#include <vector>
#include <string>
#include <ylt/util/tl/expected.hpp>

#include "offset_allocator/offset_allocator.h"
#include "common/types.h"

namespace mooncake {

class BufferHandle;

/**
 * ClientBufferAllocator manages a contiguous memory buffer using an
 * offset-based allocation strategy. It provides thread-safe allocation and
 * automatic deallocation through RAII handles.
 *
 * This allocator is designed for client-side memory management where you need:
 * - Efficient sub-allocation within a larger buffer
 * - Automatic memory cleanup via RAII
 * - Thread-safe allocation operations
 * - Support for shared memory allocation
 */
class ClientBufferAllocator
    : public std::enable_shared_from_this<ClientBufferAllocator> {
   public:
    // Create for allocator-owned memory
    static std::shared_ptr<ClientBufferAllocator> create(
        size_t size, const std::string& protocol = "",
        bool use_hugepage = false);

    // Create for caller-owned memory; report allocation failures as errors.
    static tl::expected<std::shared_ptr<ClientBufferAllocator>, ErrorCode>
    create(void* addr, size_t size, const std::string& protocol = "");

    ~ClientBufferAllocator();

    // Disable copy constructor and copy assignment operator
    ClientBufferAllocator(const ClientBufferAllocator&) = delete;
    ClientBufferAllocator& operator=(const ClientBufferAllocator&) = delete;

    // Disable move constructor and move assignment operator
    ClientBufferAllocator(ClientBufferAllocator&&) = delete;
    ClientBufferAllocator& operator=(ClientBufferAllocator&&) = delete;

    [[nodiscard]] void* getBase() const {
        return external_buffer_ ? external_buffer_ : owned_buffer_.get();
    }

    [[nodiscard]] size_t size() const { return buffer_size_; }

    [[nodiscard]] std::optional<BufferHandle> allocate(size_t size);

   private:
    friend class ClientBufferTest;

    ClientBufferAllocator(size_t size, const std::string& protocol,
                          bool use_hugepage);
    ClientBufferAllocator(void* addr, size_t size);

    struct BufferDeleter {
        std::string protocol;
        size_t mapped_size = 0;  // Nonzero only for a successful direct mmap.
        void operator()(void* ptr) const noexcept;
    };

    std::unique_ptr<void, BufferDeleter> owned_buffer_;
    void* external_buffer_ = nullptr;
    size_t buffer_size_;  // Usable bytes, excluding any page padding.
    std::shared_ptr<offset_allocator::OffsetAllocator> allocator_;
};

/**
 * BufferHandle provides RAII management for allocated memory regions within
 * a ClientBufferAllocator. It automatically deallocates the memory when
 * destroyed and provides access to the allocated memory pointer and size.
 *
 * This class is move-only to ensure proper ownership semantics and prevent
 * accidental double-free errors.
 */
class BufferHandle {
   public:
    BufferHandle(std::shared_ptr<ClientBufferAllocator> allocator,
                 offset_allocator::OffsetAllocationHandle handle);
    ~BufferHandle();

    BufferHandle(BufferHandle&&) = default;  // Allow move operations
    BufferHandle& operator=(BufferHandle&&) = default;

    // Disable copy constructor and copy assignment operator
    BufferHandle(const BufferHandle&) = delete;
    BufferHandle& operator=(const BufferHandle&) = delete;

    [[nodiscard]] void* ptr() const;
    [[nodiscard]] size_t size() const;

   private:
    std::shared_ptr<ClientBufferAllocator> allocator_;
    offset_allocator::OffsetAllocationHandle handle_;
};

// Utility functions for buffer and slice management
[[nodiscard]] size_t CalculateSliceSize(std::span<const Slice> slices);

/**
 * @brief Split a BufferHandle into slices of maximum size kMaxSliceSize
 * @param handle The buffer handle to split
 * @return Vector of slices covering the entire buffer
 */
std::vector<Slice> split_into_slices(BufferHandle& handle);

/**
 * @brief Split a buffer into slices of maximum kMaxSliceSize
 * @param buffer The buffer buffer to split
 * @param length The length of the buffer to split
 * @return Vector of slices covering the entire buffer
 */
std::vector<Slice> split_into_slices(void* buffer, size_t length);

}  // namespace mooncake
