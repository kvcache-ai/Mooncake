#pragma once

#include "client_buffer.h"

namespace mooncake {

/**
 * AlignedClientBufferAllocator extends ClientBufferAllocator to provide
 * 4096-byte aligned memory allocation, which is required for O_DIRECT I/O
 * operations with io_uring.
 *
 * This allocator ensures:
 * - Base memory address is aligned to 4096 bytes (page size)
 * - Can be registered with UringFile for zero-copy I/O
 * - Maintains all features of the parent ClientBufferAllocator
 */
class AlignedClientBufferAllocator : public ClientBufferAllocator {
   public:
    // Alignment requirement for O_DIRECT I/O
    static constexpr size_t kDirectIOAlignment = 4096;

    /**
     * Create an AlignedClientBufferAllocator with aligned memory
     * @param size Total size of the buffer to allocate
     * @param protocol Optional protocol string
     * @param use_hugepage Whether to use HugeTLB pages for allocation
     * @param prefer_host_mmap When true and protocol is Ascend (non-fabric,
     *        non-HugeTLB), request OS-pinnable private mmap + THP memory
     *        instead of aclrtMallocHost so O_DIRECT / io_uring can pin pages
     * @return Shared pointer to the allocator, or nullptr on failure
     */
    static std::shared_ptr<AlignedClientBufferAllocator> create(
        size_t size, const std::string& protocol = "",
        bool use_hugepage = false, bool prefer_host_mmap = false);

    /**
     * Get the base pointer of the aligned buffer
     * @return Base address of the allocated buffer
     */
    [[nodiscard]] void* get_base_pointer() const { return getBase(); }

    /**
     * Get the total size of the aligned buffer
     * @return Total size in bytes
     */
    [[nodiscard]] size_t get_total_size() const { return size(); }

    /**
     * Whether create() must take memory for this protocol from the protocol's
     * own allocator and therefore ignores use_hugepage (ubshmem, sunrise_link,
     * and ascend when fabric memory is enabled).
     *
     * Note: This controls the HugeTLB staging allocation policy only. See
     * requires_direct_io_bounce() for O_DIRECT / io_uring pin-ability.
     */
    [[nodiscard]] static bool uses_protocol_allocator(
        const std::string& protocol);

    /**
     * Whether buffers allocated for this protocol live in VMM mappings
     * (VM_PFNMAP | VM_IO) that the kernel cannot pin for O_DIRECT or io_uring
     * fixed-buffer registration (ubshmem, and ascend when fabric memory is
     * enabled), and therefore require host bounce buffers and skipping
     * register_global_buffer()/madvise() on the staging buffer.
     *
     * Protocols such as sunrise_link use their own allocator for HugeTLB
     * policy (uses_protocol_allocator() == true) while remaining pinnable for
     * O_DIRECT (requires_direct_io_bounce() == false).
     */
    [[nodiscard]] static bool requires_direct_io_bounce(
        const std::string& protocol);

    /**
     * Destructor - properly frees the aligned memory
     */
    ~AlignedClientBufferAllocator();

   private:
    // Private constructor - use create() factory method
    AlignedClientBufferAllocator(void* aligned_buffer, size_t size,
                                 const std::string& protocol,
                                 bool use_hugepage);

    // Store whether we own the memory (for cleanup)
    bool owns_memory_;
    size_t allocated_size_;  // Store the actual allocated size for cleanup
    std::string protocol_;
};

}  // namespace mooncake
