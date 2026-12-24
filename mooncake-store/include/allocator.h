#ifndef BUFFER_ALLOCATOR_H
#define BUFFER_ALLOCATOR_H

#include <atomic>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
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

inline StorageLevel StorageLevelForAllocator(const std::string& protocol,
                                             ReplicaType type) {
    return type == ReplicaType::NOF_SSD ? StorageLevel::SSD
           : protocol == "cxl"          ? StorageLevel::CXL
                                        : StorageLevel::RAM;
}

/**
 * @brief How a reader transfers the contents of an allocated buffer.
 *
 * Mounted segment protocols (TCP, RDMA, NVLink, etc.) need no per-buffer
 * protocol state because the owning allocator already carries them. `kCxl`
 * keeps the transfer endpoint after CXL conversion or restore, while
 * `kOther` preserves a restored protocol that differs from the allocator's
 * own protocol so descriptors round-trip unchanged.
 */
enum class BufferProtocol : uint8_t {
    kTcp = 0,  // Default segment memory, addressed by its allocator
    kCxl = 1,  // CXL memory, addressed by the client's transfer endpoint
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
class AllocationCandidate;
class BufferAllocatorBase;
class Replica;
namespace test {
struct AllocatedBufferTestPeer;
}  // namespace test

// Shared ownership of a segment incarnation, including its client session.
// Copies retain the current generation, not future session replacements.
// This is the state a buffer carries: which incarnation it belongs to and
// whether that incarnation is still alive. Whether the segment currently
// accepts new allocations belongs to AllocationCandidate / PlacementIndex.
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
    friend class AllocationCandidate;
    struct State;
    [[nodiscard]] const ClientSessionSharedPtr& getClientSession()
        const noexcept;
    void Invalidate() noexcept;
    std::shared_ptr<State> state_;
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

    [[nodiscard]] void* data() const noexcept { return buffer_ptr_; }

    [[nodiscard]] std::size_t size() const noexcept { return this->size_; }

    [[nodiscard]] bool isAllocatorValid() const {
        return !allocator_.expired() && segment_lifetime_.isValid();
    }

    [[nodiscard]] std::shared_ptr<BufferAllocatorBase> getAllocator() const {
        return allocator_.lock();
    }

    [[nodiscard]] bool isAvailable() const {
        return !allocator_.expired() && segment_lifetime_.isServing();
    }

    // Bind before publication, or while excluding readers of this buffer.
    // Later session changes update the registration, not this fixed snapshot.
    void bindSegmentLifetime(SegmentLifetime lifetime) {
        segment_lifetime_ = std::move(lifetime);
    }

    // Preserve the owning session's identity for replica affiliation checks
    // and source admission; a client UUID alone cannot distinguish
    // re-registers.
    [[nodiscard]] const ClientSessionSharedPtr& getClientSession()
        const noexcept {
        return segment_lifetime_.getClientSession();
    }

    // Serialize the buffer into a descriptor for transfer
    [[nodiscard]] Descriptor get_descriptor(
        std::optional<SegmentLocality>* locality = nullptr) const;

    [[nodiscard]] std::string getSegmentName() const noexcept;

    [[nodiscard]] StorageLevel getStorageLevel() const noexcept;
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

    void change_to_cxl(std::string transport_endpoint);
    void* get_vaddr_from_cxl();

   private:
    // Override protocol state for buffers whose descriptor does not simply
    // inherit the owning allocator's mounted protocol: CXL buffers (carrying
    // their client segment name and CXL-offset address) and restored
    // descriptors whose protocol differs from the allocator's own protocol.
    // Normal buffers allocated from any mounted segment (TCP, RDMA, NVLink,
    // etc.) leave this null so they incur no extra heap allocation.
    struct ProtocolState {
        // Only kCxl or kOther; inherited allocator protocol uses nullptr.
        BufferProtocol kind;
        // kCxl: the client segment name the buffer transfers from.
        // kOther: a restored protocol differing from the allocator's protocol.
        std::string value;
    };

    [[nodiscard]] bool isCxlOffset() const noexcept {
        return protocol_ && protocol_->kind == BufferProtocol::kCxl;
    }

    [[nodiscard]] std::string resolveProtocol(
        const BufferAllocatorBase* alloc) const;

    [[nodiscard]] std::string resolveEndpoint(
        const std::shared_ptr<BufferAllocatorBase>& alloc,
        std::optional<SegmentLocality>* locality) const;

    std::weak_ptr<BufferAllocatorBase> allocator_;
    // Set before publication; its validity is atomic and its owner session is
    // immutable.
    SegmentLifetime segment_lifetime_;
    void* buffer_ptr_{nullptr};
    std::size_t size_{0};
    // Null when the buffer inherits its allocator's mounted protocol;
    // allocated only for CXL bindings or mismatched restored descriptors.
    std::unique_ptr<ProtocolState> protocol_;
    // RAII handle for buffer allocated by offset allocator
    std::optional<offset_allocator::OffsetAllocationHandle> offset_handle_{
        std::nullopt};

    friend class Replica;
    friend struct test::AllocatedBufferTestPeer;
};

/**
 * Virtual base class for buffer allocators.
 * Defines the interface that all buffer allocators must implement.
 */
class BufferAllocatorBase {
   public:
    virtual ~BufferAllocatorBase() = default;

    virtual StorageLevel getStorageLevel() const {
        return getTransportProtocol() == "cxl"      ? StorageLevel::CXL
               : getTransportProtocol() == "nvmeof" ? StorageLevel::SSD
                                                    : StorageLevel::RAM;
    }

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
     * Attach this allocator once to a domain usage tracker before publication.
     * DetachUsageTracker removes the allocator's contribution while unmounting;
     * both AttachUsageTracker and DetachUsageTracker are thread-safe against
     * concurrent allocate/deallocate.
     */
    void AttachUsageTracker(
        const std::shared_ptr<StorageUsageTracker>& usage_tracker);
    void DetachUsageTracker() noexcept;

   protected:
    [[nodiscard]] size_t GetUsageBytes() const noexcept {
        return static_cast<size_t>(
            usage_state_.load(std::memory_order_relaxed) &
            StorageUsageRegistration::kUsedBytesMask);
    }
    void RecordAllocation(size_t bytes) noexcept;
    void RecordDeallocation(size_t bytes) noexcept;

   private:
    std::atomic<uint64_t> usage_state_{0};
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
    explicit DummyBufferAllocator(
        std::string segment_name, std::string transport_endpoint,
        StorageLevel storage_level = StorageLevel::RAM)
        : segment_name_(std::move(segment_name)),
          transport_endpoint_(std::move(transport_endpoint)),
          storage_level_(storage_level) {}

    StorageLevel getStorageLevel() const override { return storage_level_; }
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
    std::string segment_name_;
    std::string transport_endpoint_;
    StorageLevel storage_level_;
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
           StorageLevel level = StorageLevel::RAM,
           ReplicaType replica_type = ReplicaType::MEMORY);

    static tl::expected<std::shared_ptr<CachelibBufferAllocator>, ErrorCode>
    Create(std::string segment_name, size_t base, size_t size,
           std::string transport_endpoint, std::string transport_protocol,
           ReplicaType replica_type) {
        const auto level =
            StorageLevelForAllocator(transport_protocol, replica_type);
        return Create(std::move(segment_name), base, size,
                      std::move(transport_endpoint),
                      std::move(transport_protocol), level, replica_type);
    }

    ~CachelibBufferAllocator() override;

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override;

    StorageLevel getStorageLevel() const override { return storage_level_; }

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
                            std::string transport_protocol, StorageLevel level,
                            ReplicaType replica_type);

    std::unique_ptr<AllocatedBuffer> adoptImportedBuffer(
        const LiveAllocation& allocation);
    // metadata
    const std::string segment_name_;
    const size_t base_;
    const size_t total_size_;
    const std::string transport_endpoint_;
    const std::string transport_protocol_;
    StorageLevel storage_level_;
    const ReplicaType replica_type_;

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
        StorageLevel storage_level, ReplicaType replica_type);
};

struct RestoredCachelibBufferAllocator {
    std::shared_ptr<CachelibBufferAllocator> allocator;
    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
};

std::optional<RestoredCachelibBufferAllocator> ImportCachelibBufferAllocator(
    std::string segment_name, size_t base, size_t size,
    std::string transport_endpoint, std::string transport_protocol,
    const std::vector<LiveAllocation>& allocations,
    StorageLevel storage_level = StorageLevel::RAM,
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
                          StorageLevel level = StorageLevel::RAM,
                          ReplicaType replica_type = ReplicaType::MEMORY);

    OffsetBufferAllocator(std::string segment_name, size_t base, size_t size,
                          std::string transport_endpoint,
                          std::string transport_protocol,
                          ReplicaType replica_type)
        : OffsetBufferAllocator(
              std::move(segment_name), base, size,
              std::move(transport_endpoint), transport_protocol,
              StorageLevelForAllocator(transport_protocol, replica_type),
              replica_type) {}

    ~OffsetBufferAllocator() override;

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override;

    StorageLevel getStorageLevel() const override { return storage_level_; }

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
    StorageLevel storage_level_;
    const ReplicaType replica_type_;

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
    StorageLevel storage_level = StorageLevel::RAM,
    ReplicaType replica_type = ReplicaType::MEMORY);

tl::expected<std::shared_ptr<BufferAllocatorBase>, ErrorCode>
CreateBufferAllocator(BufferAllocatorType allocator_type,
                      std::string segment_name, size_t base, size_t size,
                      std::string transport_endpoint,
                      std::string transport_protocol,
                      StorageLevel level = StorageLevel::RAM,
                      ReplicaType replica_type = ReplicaType::MEMORY);

struct RestoredBufferAllocator {
    // Declared before `buffers` so unwinding destroys buffers before releasing
    // the allocator they reference.
    std::shared_ptr<BufferAllocatorBase> allocator;
    std::vector<std::unique_ptr<AllocatedBuffer>> buffers;
};

inline std::optional<RestoredCachelibBufferAllocator>
ImportCachelibBufferAllocator(std::string name, size_t base, size_t size,
                              std::string endpoint, std::string protocol,
                              const std::vector<LiveAllocation>& allocations,
                              ReplicaType type) {
    const auto level = StorageLevelForAllocator(protocol, type);
    return ImportCachelibBufferAllocator(
        std::move(name), base, size, std::move(endpoint), std::move(protocol),
        allocations, level, type);
}

inline std::optional<RestoredOffsetBufferAllocator> ImportOffsetBufferAllocator(
    std::string name, size_t base, size_t size, std::string endpoint,
    std::string protocol, const std::vector<LiveAllocation>& allocations,
    ReplicaType type) {
    const auto level = StorageLevelForAllocator(protocol, type);
    return ImportOffsetBufferAllocator(std::move(name), base, size,
                                       std::move(endpoint), std::move(protocol),
                                       allocations, level, type);
}

inline tl::expected<std::shared_ptr<BufferAllocatorBase>, ErrorCode>
CreateBufferAllocator(BufferAllocatorType allocator_type, std::string name,
                      size_t base, size_t size, std::string endpoint,
                      std::string protocol, ReplicaType type) {
    const auto level = StorageLevelForAllocator(protocol, type);
    return CreateBufferAllocator(allocator_type, std::move(name), base, size,
                                 std::move(endpoint), std::move(protocol),
                                 level, type);
}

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
