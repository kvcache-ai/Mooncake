#ifndef BUFFER_ALLOCATOR_H
#define BUFFER_ALLOCATOR_H

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "cachelib_memory_allocator/MemoryAllocator.h"
#include "client_liveness.h"
#include "offset_allocator/offset_allocator.h"
#include "storage_usage.h"
#include "types.h"

using facebook::cachelib::MemoryAllocator;
using facebook::cachelib::PoolId;

namespace mooncake {

/**
 * @brief Type of buffer allocator used in the system
 */
enum class ReplicaType {
    MEMORY = 0,      // Memory replica
    DISK = 1,        // Disk replica
    LOCAL_DISK = 2,  // Local disk replica
    NOF_SSD = 3,     // Nvme-oF SSD replica
    // Foreground Put finalization: MEMORY, NOF_SSD, DFS and SHARED_NVME_KV.
    ALL = 4,
    DFS = 100,             // Distributed filesystem page-offset replica
    SHARED_NVME_KV = 101,  // Shared NVMe KV replica
};

/**
 * @brief How a reader transfers the contents of an allocated buffer.
 *
 * Mounted segment protocols (TCP, RDMA, NVLink, etc.) need no per-buffer
 * protocol state because the owning allocator already carries them. `kCxl`
 * keeps the client segment name after CXL conversion or restore, while
 * `kOther` preserves a restored protocol that differs from the allocator's
 * own protocol so descriptors round-trip unchanged.
 */
enum class BufferProtocol : uint8_t {
    kTcp = 0,  // Default segment memory, addressed by its allocator
    kCxl = 1,  // CXL memory, addressed by the client's segment name
    kOther = 2,
};

struct LiveAllocation {
    uint64_t offset_from_base{0};
    uint64_t requested_size{0};
};

// Constant for unknown free space in allocators that don't track it precisely
static constexpr size_t kAllocatorUnknownFreeSpace =
    std::numeric_limits<size_t>::max();

// Forward declarations
class BufferAllocatorBase;
class Replica;
class SegmentAllocatorRegistration;
namespace test {
struct AllocatedBufferTestPeer;
}  // namespace test

// Shared ownership of a segment incarnation, including its client session.
// Copies retain the current generation, not future session replacements.
// This is the state a buffer carries: which incarnation it belongs to and
// whether that incarnation is still alive. Whether the segment currently
// accepts new allocations belongs to SegmentAllocatorRegistration instead.
// Default construction yields an unbound lifetime with no heap allocation for
// standalone buffers whose validity follows their allocator alone.
class SegmentLifetime {
   public:
    SegmentLifetime() noexcept = default;
    explicit SegmentLifetime(ClientSessionSharedPtr session);
    // A segment incarnation with no owning session yet, such as a
    // standby-restored segment awaiting remount. Replicas bound to it stay
    // valid until replaced or released, and serve reads only while `serving`.
    static SegmentLifetime Standby(bool serving);

    void SetServing(bool serving) noexcept;

    // Resource validity is independent of whether the owner currently serves.
    // SUSPECTED sessions retain valid resources for recovery.
    [[nodiscard]] bool isValid() const noexcept;
    [[nodiscard]] bool isServing() const noexcept;

   private:
    friend class AllocatedBuffer;
    friend class SegmentAllocatorRegistration;
    struct State;
    [[nodiscard]] const ClientSessionSharedPtr& getClientSession()
        const noexcept;
    void Invalidate() noexcept;
    std::shared_ptr<State> state_;
};

// Buffers can share the allocator, segment lifetime, and transport settings
// recorded here. Each buffer keeps its own address, size, and allocation token.
struct SharedBufferMetadata {
    std::weak_ptr<BufferAllocatorBase> allocator;
    std::weak_ptr<offset_allocator::OffsetAllocator> offset_allocator;
    SegmentLifetime lifetime;
    std::string protocol;
    std::string cxl_endpoint;
    // Foreign offset handles keep their own allocator and release size.
    std::optional<size_t> release_size;
    // Zero until the buffer is published as a CXL offset.
    uintptr_t transfer_address_base{0};

    std::shared_ptr<const SharedBufferMetadata> WithLifetime(
        SegmentLifetime lifetime) const;

    static std::shared_ptr<const SharedBufferMetadata> ForTransport(
        const std::shared_ptr<const SharedBufferMetadata>& source,
        std::string_view protocol, std::string_view cxl_endpoint,
        uintptr_t transfer_address_base);

    // Each registration generation owns its transport variants. Copying the
    // descriptor fields starts a new cache, including when rebinding a session.
    struct TransportVariants {
        TransportVariants() = default;
        TransportVariants(const TransportVariants&) noexcept {}
        std::once_flag first_once;
        std::shared_ptr<const SharedBufferMetadata> first;
        std::mutex mutex;
        std::vector<std::weak_ptr<const SharedBufferMetadata>> others;
    };
    mutable TransportVariants transports;
};

class AllocatedBuffer {
   public:
    friend class CachelibBufferAllocator;
    friend class OffsetBufferAllocator;
    // Forward declaration of the descriptor struct
    struct Descriptor;

    // A buffer carved from an allocator advertises the allocator's transport
    // protocol.
    AllocatedBuffer(std::shared_ptr<BufferAllocatorBase> allocator,
                    void* buffer_ptr, std::size_t size,
                    std::optional<offset_allocator::OffsetAllocationHandle>&&
                        offset_handle = std::nullopt);

    AllocatedBuffer(std::shared_ptr<BufferAllocatorBase> allocator,
                    const Descriptor& descriptor);

    ~AllocatedBuffer();

    AllocatedBuffer(const AllocatedBuffer&) = delete;
    AllocatedBuffer& operator=(const AllocatedBuffer&) = delete;
    AllocatedBuffer(AllocatedBuffer&&) noexcept;
    AllocatedBuffer& operator=(AllocatedBuffer&&) noexcept;

    [[nodiscard]] void* data() const noexcept {
        return reinterpret_cast<void*>(
            reinterpret_cast<uintptr_t>(allocation_address_) -
            shared_metadata_->transfer_address_base);
    }

    [[nodiscard]] std::size_t size() const noexcept { return this->size_; }

    [[nodiscard]] bool isAllocatorValid() const {
        return !shared_metadata_->allocator.expired() &&
               shared_metadata_->lifetime.isValid();
    }

    [[nodiscard]] std::shared_ptr<BufferAllocatorBase> getAllocator() const {
        return shared_metadata_->allocator.lock();
    }

    [[nodiscard]] bool isAvailable() const {
        return !shared_metadata_->allocator.expired() &&
               shared_metadata_->lifetime.isServing();
    }

    // Bind before publication, or while excluding readers of this buffer.
    // Later session changes update the registration, not this fixed snapshot.
    void bindSegmentLifetime(SegmentLifetime lifetime) {
        shared_metadata_ = shared_metadata_->WithLifetime(std::move(lifetime));
    }

    // Preserve the owning session's identity for replica affiliation checks
    // and source admission; a client UUID alone cannot distinguish
    // re-registers.
    [[nodiscard]] const ClientSessionSharedPtr& getClientSession()
        const noexcept {
        return shared_metadata_->lifetime.getClientSession();
    }

    // Serialize the buffer into a descriptor for transfer
    [[nodiscard]] Descriptor get_descriptor(
        std::optional<SegmentLocality>* locality = nullptr) const;

    [[nodiscard]] std::string getSegmentName() const noexcept;

    // The endpoint a reader transfers from, as get_descriptor() reports it.
    [[nodiscard]] std::string getTransportEndpoint(
        std::optional<SegmentLocality>* locality = nullptr) const;

    // Friend declaration for operator<<
    friend std::ostream& operator<<(std::ostream& os,
                                    const AllocatedBuffer& buffer);

    // Represents the serializable state
    struct Descriptor {
        uint64_t size_;
        uintptr_t buffer_address_;
        std::string protocol_;
        std::string transport_endpoint_;
        YLT_REFL(Descriptor, size_, buffer_address_, protocol_,
                 transport_endpoint_);
    };

    void change_to_cxl(std::string client_segment_name);
    void* get_vaddr_from_cxl();

   private:
    std::shared_ptr<const SharedBufferMetadata> shared_metadata_;
    // The address owned by the allocator, including during CXL conversion.
    void* allocation_address_{nullptr};
    std::size_t size_{0};
    offset_allocator::OffsetAllocation allocation_{
        offset_allocator::OffsetAllocation::NO_SPACE,
        offset_allocator::OffsetAllocation::NO_SPACE};

    [[nodiscard]] bool isCxlOffset() const noexcept {
        return shared_metadata_->transfer_address_base != 0;
    }

    void ReleaseOffset() noexcept;

    friend class Replica;
    friend class SegmentAllocatorRegistration;
    friend struct test::AllocatedBufferTestPeer;
};

/**
 * Virtual base class for buffer allocators.
 * Defines the interface that all buffer allocators must implement.
 */
class BufferAllocatorBase {
   public:
    virtual ~BufferAllocatorBase() = default;

    virtual std::unique_ptr<AllocatedBuffer> allocate(size_t size) = 0;
    virtual void deallocate(AllocatedBuffer* handle) = 0;
    virtual size_t capacity() const = 0;
    virtual size_t size() const = 0;
    virtual uintptr_t base() const = 0;
    virtual std::string getSegmentName() const = 0;
    virtual std::string getTransportEndpoint() const = 0;
    // The protocol the segment was mounted with; every buffer allocated from
    // this allocator advertises it to readers.
    virtual std::string getTransportProtocol() const = 0;

    // Publish an immutable value; legacy remounts may enrich unknown locality.
    void SetLocality(std::optional<SegmentLocality> locality) {
        std::atomic_store_explicit(
            &locality_,
            locality
                ? std::make_shared<const SegmentLocality>(std::move(*locality))
                : nullptr,
            std::memory_order_release);
        // Monotonic: a concurrent clear must not hide a later publication.
        if (locality) has_locality_.store(true, std::memory_order_release);
    }
    std::shared_ptr<const SegmentLocality> GetLocalityHandle() const {
        if (!has_locality_.load(std::memory_order_acquire)) return nullptr;
        return std::atomic_load_explicit(&locality_, std::memory_order_acquire);
    }
    std::optional<SegmentLocality> GetLocality() const {
        const auto locality = GetLocalityHandle();
        return locality ? std::optional<SegmentLocality>(*locality)
                        : std::nullopt;
    }

    /**
     * Returns the largest free region available in this allocator.
     * For CacheLib allocators, this returns kAllocatorUnknownFreeSpace as an
     * approximation. For OffsetAllocator, this returns the actual largest free
     * region.
     *
     * Note: This is a best-effort estimate used for filtering. The actual
     * allocation may still fail due to race conditions or fragmentation.
     */
    virtual size_t getLargestFreeRegion() const = 0;

    /**
     * Attach this allocator to a domain usage tracker exactly once, before it
     * is published. Registration is immutable afterward and is released by
     * RAII when the last shared_ptr to the allocator is dropped.
     */
    void AttachUsageTracker(
        const std::shared_ptr<StorageUsageTracker>& usage_tracker);

   protected:
    [[nodiscard]] size_t GetUsageBytes() const noexcept {
        return cur_size_.load(std::memory_order_relaxed);
    }
    void RecordAllocation(size_t bytes) noexcept;
    void RecordDeallocation(size_t bytes) noexcept;
    void SetUsageBytesForRestore(size_t bytes) noexcept {
        cur_size_.store(bytes, std::memory_order_relaxed);
    }

   private:
    friend class AllocatedBuffer;
    friend class SegmentAllocatorRegistration;
    // Standalone allocations use the allocator's default metadata. Each
    // registration shares a copy bound to its own segment lifetime.
    static std::shared_ptr<const SharedBufferMetadata> GetDefaultBufferMetadata(
        const std::shared_ptr<BufferAllocatorBase>& allocator);

    virtual void InitBufferMetadata(SharedBufferMetadata&) const {}
    std::once_flag default_metadata_once_;
    std::shared_ptr<const SharedBufferMetadata> default_metadata_;

    std::atomic_size_t cur_size_{0};
    std::unique_ptr<StorageUsageRegistration> usage_registration_;
    std::shared_ptr<const SegmentLocality> locality_;
    std::atomic<bool> has_locality_{false};
};

/**
 * A no-op buffer allocator used only for keeping standby promotion metadata
 * alive. It does not actually allocate memory - replicas constructed from
 * this allocator are invalid for actual I/O but preserve endpoint info.
 */
class DummyBufferAllocator final : public BufferAllocatorBase {
   public:
    explicit DummyBufferAllocator(std::string segment_name,
                                  std::string transport_endpoint,
                                  SegmentLifetime lifetime = {})
        : segment_name_(std::move(segment_name)),
          transport_endpoint_(std::move(transport_endpoint)),
          lifetime_(std::move(lifetime)) {}

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override {
        return nullptr;
    }
    void deallocate(AllocatedBuffer* handle) override {}
    size_t capacity() const override { return kAllocatorUnknownFreeSpace; }
    size_t getLargestFreeRegion() const override {
        return kAllocatorUnknownFreeSpace;
    }
    size_t size() const override { return 0; }
    uintptr_t base() const override { return 0; }
    std::string getSegmentName() const override { return segment_name_; }
    std::string getTransportEndpoint() const override {
        return transport_endpoint_;
    }
    // Never allocates, so its replicas keep the protocol of the descriptors
    // they were restored from.
    std::string getTransportProtocol() const override { return {}; }

   private:
    void InitBufferMetadata(SharedBufferMetadata& metadata) const override {
        metadata.lifetime = lifetime_;
    }

    std::string segment_name_;
    std::string transport_endpoint_;
    SegmentLifetime lifetime_;
};

/**
 * CachelibBufferAllocator manages memory allocation using CacheLib's slab
 * allocation strategy.
 *
 * The base address and size must both be aligned to CacheLib's slab size.
 *
 * Example usage:
 * ```cpp
 * // Good - properly aligned addresses
 * const size_t base = 0x100000000;  // 4GB aligned
 * const size_t base = 0x200000000;  // 8GB aligned
 *
 * // Bad - Create() returns ErrorCode::INVALID_PARAMS
 * const size_t base = 0x1234;       // Too low, unaligned
 * const size_t base = 0x100000001;  // Not 4MB aligned
 * ```
 */
class CachelibBufferAllocator
    : public BufferAllocatorBase,
      public std::enable_shared_from_this<CachelibBufferAllocator> {
   public:
    static tl::expected<std::shared_ptr<CachelibBufferAllocator>, ErrorCode>
    Create(std::string segment_name, size_t base, size_t size,
           std::string transport_endpoint, std::string transport_protocol,
           ReplicaType replica_type = ReplicaType::MEMORY);

    ~CachelibBufferAllocator() override;

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override;

    void deallocate(AllocatedBuffer* handle) override;

    size_t capacity() const override { return total_size_; }
    size_t size() const override { return GetUsageBytes(); }
    uintptr_t base() const override { return base_; }
    std::string getSegmentName() const override { return segment_name_; }
    std::string getTransportEndpoint() const override {
        return transport_endpoint_;
    }
    std::string getTransportProtocol() const override {
        return transport_protocol_;
    }

    /**
     * For CacheLib, return kAllocatorUnknownFreeSpace as we don't have exact
     * free region info. This ensures CacheLib allocators are always considered
     * for allocation.
     */
    size_t getLargestFreeRegion() const override {
        return kAllocatorUnknownFreeSpace;
    }

   private:
    CachelibBufferAllocator(std::string segment_name, size_t base, size_t size,
                            std::string transport_endpoint,
                            std::string transport_protocol,
                            ReplicaType replica_type);

    void adoptBuffer(AllocatedBuffer& handle, void* buffer);
    // metadata
    const std::string segment_name_;
    const size_t base_;
    const size_t total_size_;
    const std::string transport_endpoint_;
    const std::string transport_protocol_;

    // metrics - removed allocated_bytes_ member
    // ylt::metric::gauge_t* allocated_bytes_{nullptr};
    // cachelib
    std::unique_ptr<char[]> header_region_start_;
    size_t header_region_size_;
    std::unique_ptr<facebook::cachelib::MemoryAllocator> memory_allocator_;
    facebook::cachelib::PoolId pool_id_;

    friend struct RestoredCachelibBufferAllocator;
    friend std::optional<struct RestoredCachelibBufferAllocator>
    ImportCachelibBufferAllocator(
        std::string segment_name, size_t base, size_t size,
        std::string transport_endpoint, std::string transport_protocol,
        const std::vector<LiveAllocation>& allocations,
        ReplicaType replica_type);
};

struct RestoredCachelibBufferAllocator {
    std::shared_ptr<CachelibBufferAllocator> allocator;
    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
};

std::optional<RestoredCachelibBufferAllocator> ImportCachelibBufferAllocator(
    std::string segment_name, size_t base, size_t size,
    std::string transport_endpoint, std::string transport_protocol,
    const std::vector<LiveAllocation>& allocations,
    ReplicaType replica_type = ReplicaType::MEMORY);

/**
 * OffsetBufferAllocator manages memory allocation using the OffsetAllocator
 * strategy, which provides efficient memory allocation with bin-based
 * optimization.
 */
class OffsetBufferAllocator
    : public BufferAllocatorBase,
      public std::enable_shared_from_this<OffsetBufferAllocator> {
   public:
    OffsetBufferAllocator(std::string segment_name, size_t base, size_t size,
                          std::string transport_endpoint,
                          std::string transport_protocol,
                          ReplicaType replica_type = ReplicaType::MEMORY);

    ~OffsetBufferAllocator() override;

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override;

    void deallocate(AllocatedBuffer* handle) override;

    size_t capacity() const override { return total_size_; }
    size_t size() const override { return GetUsageBytes(); }
    uintptr_t base() const override { return base_; }
    std::string getSegmentName() const override { return segment_name_; }
    std::string getTransportEndpoint() const override {
        return transport_endpoint_;
    }
    std::string getTransportProtocol() const override {
        return transport_protocol_;
    }

    /**
     * Returns the actual largest free region from the offset allocator.
     */
    size_t getLargestFreeRegion() const override;

    // Public method to get offset_allocator
    std::shared_ptr<offset_allocator::OffsetAllocator> getOffsetAllocator()
        const {
        return offset_allocator_;
    }

   private:
    // metadata
    const std::string segment_name_;
    const size_t base_;
    const size_t total_size_;
    const std::string transport_endpoint_;
    const std::string transport_protocol_;

    void InitBufferMetadata(SharedBufferMetadata& metadata) const override {
        metadata.offset_allocator = offset_allocator_;
    }

    // offset allocator implementation
    std::shared_ptr<offset_allocator::OffsetAllocator> offset_allocator_;
};

struct RestoredOffsetBufferAllocator {
    std::shared_ptr<OffsetBufferAllocator> allocator;
    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
};

// Reconstructs an empty OffsetBufferAllocator from final live allocations.
// The returned buffers follow allocation input order. No state is exposed on
// validation or allocation failure.
std::optional<RestoredOffsetBufferAllocator> ImportOffsetBufferAllocator(
    std::string segment_name, size_t base, size_t size,
    std::string transport_endpoint, std::string transport_protocol,
    const std::vector<LiveAllocation>& allocations,
    ReplicaType replica_type = ReplicaType::MEMORY);

tl::expected<std::shared_ptr<BufferAllocatorBase>, ErrorCode>
CreateBufferAllocator(BufferAllocatorType allocator_type,
                      std::string segment_name, size_t base, size_t size,
                      std::string transport_endpoint,
                      std::string transport_protocol,
                      ReplicaType replica_type = ReplicaType::MEMORY);

struct RestoredBufferAllocator {
    // Declared before `buffers` so unwinding destroys buffers before releasing
    // the allocator they reference.
    std::shared_ptr<BufferAllocatorBase> allocator;
    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
};

tl::expected<RestoredBufferAllocator, ErrorCode> ImportBufferAllocator(
    BufferAllocatorType allocator_type, std::string segment_name, size_t base,
    size_t size, std::string transport_endpoint, std::string transport_protocol,
    const std::vector<LiveAllocation>& allocations,
    ReplicaType replica_type = ReplicaType::MEMORY);

// The main difference is that it allocates real memory and returns it, while
// BufferAllocator allocates an address
class SimpleAllocator {
   public:
    SimpleAllocator(size_t size);
    ~SimpleAllocator();
    void* allocate(size_t size);
    void deallocate(void* ptr, size_t size);
    void* getBase() const { return base_; }

   private:
    void* base_{nullptr};

    std::unique_ptr<char[]> header_region_start_;
    size_t header_region_size_;

    std::unique_ptr<facebook::cachelib::MemoryAllocator> memory_allocator_;
    facebook::cachelib::PoolId pool_id_;
};

}  // namespace mooncake

#endif  // BUFFER_ALLOCATOR_H
