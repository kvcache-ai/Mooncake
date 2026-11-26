#pragma once

#include <boost/functional/hash.hpp>
#include <chrono>
#include <map>
#include <ostream>
#include <optional>
#include <set>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "allocation_strategy.h"
#include "allocator.h"
#include "rpc_types.h"
#include "segment/status.h"
#include "segment/usage.h"
#include "storage_usage.h"
#include "types.h"

namespace mooncake {
using HostSegmentIndex =
    std::map<std::string, std::map<std::string, std::set<UUID>>>;

struct MountedSegment {
    Segment segment;
    SegmentStatus status;
    std::shared_ptr<BufferAllocatorBase> buf_allocator;
    std::shared_ptr<SegmentAllocatorRegistration> allocator_registration;
};

struct MountedNoFSegment {
    NoFSegment segment;
    UUID client_id;
    SegmentStatus status;
    std::shared_ptr<BufferAllocatorBase> buf_allocator;
    std::shared_ptr<SegmentAllocatorRegistration> allocator_registration;
};

struct MountedNoFSegmentSnapshot {
    UUID segment_id;
    UUID client_id;
    NoFSegment segment;
    SegmentStatus status;
};

/**
 * @brief Stream operator for MountedNoFSegmentSnapshot
 */
inline std::ostream& operator<<(
    std::ostream& os, const MountedNoFSegmentSnapshot& snapshot) noexcept {
    os << "{segment_id=" << snapshot.segment_id
       << ", client_id=" << snapshot.client_id
       << ", segment.id=" << snapshot.segment.id
       << ", segment.name=" << snapshot.segment.name
       << ", segment.base=" << snapshot.segment.base
       << ", segment.size=" << snapshot.segment.size
       << ", segment.te_endpoint=" << snapshot.segment.te_endpoint
       << ", status=" << snapshot.status << "}";
    return os;
}

// Forward declarations
class SegmentManager;

/**
 * @brief RAII-style access to segment mutex for thread-safe segment operations
 */
class ScopedSegmentAccess {
   public:
    /**
     * @brief Acquires a lock on the segment mutex
     * @param mutex Reference to the segment mutex
     */
    explicit ScopedSegmentAccess(SegmentManager* segment_manager,
                                 std::shared_mutex& mutex)
        : segment_manager_(segment_manager), lock_(mutex) {}
    ~ScopedSegmentAccess();
    ScopedSegmentAccess(const ScopedSegmentAccess&) = delete;
    ScopedSegmentAccess& operator=(const ScopedSegmentAccess&) = delete;
    ScopedSegmentAccess(ScopedSegmentAccess&& other) noexcept
        : segment_manager_(std::exchange(other.segment_manager_, nullptr)),
          lock_(std::move(other.lock_)),
          snapshot_dirty_(std::exchange(other.snapshot_dirty_, false)) {}
    ScopedSegmentAccess& operator=(ScopedSegmentAccess&&) = delete;

    /**
     * @brief Mount a segment under its non-null owner's client ID, optionally
     * adopting a prebuilt allocator (e.g. imported from standby replicas) so a
     * fresh empty allocator does not have to be created and discarded.
     */
    ErrorCode MountSegment(
        const Segment& segment, ClientSessionSharedPtr owner_session,
        std::shared_ptr<BufferAllocatorBase> prebuilt_allocator = nullptr);

    /**
     * @brief Re-mount a segment. To avoid infinite remount trying, only the
     * errors that may be solved by subsequent remount tryings are considered as
     * errors. When encounters unsolvable errors, the segment will not be
     * mounted while the return value will be OK.
     */
    ErrorCode ReMountSegment(const std::vector<Segment>& segments,
                             ClientSessionSharedPtr owner_session);

    ErrorCode ValidateRemountSegment(const Segment& segment,
                                     const UUID& client_id) const;

    bool GetSegment(const UUID& segment_id, Segment& segment) const;

    bool CanCopyWithinFabric(const std::string& source,
                             const std::string& target) const;

    struct AllocatorReplacement {
        UUID segment_id;
        std::shared_ptr<BufferAllocatorBase> expected;
        std::shared_ptr<BufferAllocatorBase> replacement;
    };
    bool ReplaceAllocators(
        const std::vector<AllocatorReplacement>& replacements);

    struct RemountSegmentSpec {
        const Segment* segment = nullptr;
        std::shared_ptr<BufferAllocatorBase> prebuilt_allocator;
        std::vector<std::unique_ptr<AllocatedBuffer>>* buffers = nullptr;
    };

    // Atomically mounts new segments (adopting `prebuilt_allocator` when
    // given), binds `owner_session` and imported buffers, and rolls back any
    // newly mounted segments on failure. Refuses to overwrite an already
    // mounted allocator when `prebuilt_allocator` is supplied.
    ErrorCode ApplyRemountSegments(const std::vector<RemountSegmentSpec>& specs,
                                   const ClientSessionSharedPtr& owner_session);

    std::shared_ptr<BufferAllocatorBase> GetAllocator(
        const UUID& segment_id) const;

    /**
     * @brief Prepare to unmount a segment by deleting its allocator
     */
    ErrorCode PrepareUnmountSegment(const UUID& segment_id,
                                    size_t& metrics_dec_capacity);

    /**
     * @brief Prepare a segment for graceful unmount: remove allocator but keep
     *        segment metadata. Status becomes GRACEFULLY_UNMOUNTING.
     */
    ErrorCode PrepareGracefulUnmountSegment(const UUID& segment_id);

    /**
     * @brief Deleting the segment to complete the unmounting operation
     */
    ErrorCode CommitUnmountSegment(const UUID& segment_id,
                                   const UUID& client_id,
                                   const size_t& metrics_dec_capacity,
                                   bool retain_name_registration = false);

    void ReleaseUnmountedSegmentName(const UUID& segment_id,
                                     const std::string& segment_name);

    /**
     * @brief Get all the segments of a client
     */
    ErrorCode GetClientSegments(const UUID& client_id,
                                std::vector<Segment>& segments) const;

    /**
     * @brief Bind all segments of the owner's client ID to `owner_session`.
     */
    void BindClientSession(const ClientSessionSharedPtr& owner_session);
    void BindBufferToSegment(const UUID& segment_id, AllocatedBuffer& buffer);

    /**
     * @brief Get the names of all the segments
     */
    ErrorCode GetAllSegments(std::vector<std::string>& all_segments);

    /**
     * @brief Get all the segments with their complete information
     */
    ErrorCode GetAllSegments(
        std::vector<std::pair<Segment, UUID>>& all_segments);

    std::vector<std::string> GetHostOrderedSegments(
        const std::string& writer_host_id, const std::string& key) const;

    ErrorCode GetAllSegmentNames(std::vector<std::string>& all_segment_names);

    /**
     * @brief Get the segment by name. If there are multiple segments with the
     * same name, return the first one.
     */
    ErrorCode QuerySegments(const std::string& segment, size_t& used,
                            size_t& capacity);

    /**
     * @brief Check whether any registration under this name still has
     * allocated memory, including those closed to new allocations.
     * @param segment_name Name of the mounted segment to check.
     * @return True if the segment has allocated memory. False if the segment
     * is missing or has no allocated memory.
     */
    bool HasAllocatedMemory(const std::string& segment_name) const;

    /**
     * @brief Get all segments that are not ready (not in OK status)
     * @param[out] unready_segments Vector to store the unready segments
     * pair<segment, client_id>
     * @return ErrorCode OK if successful, error code otherwise
     */
    ErrorCode GetUnreadySegments(
        std::vector<std::pair<Segment, UUID>>& unready_segments) const;
    /**
     * @brief Get the client id by segment name.
     */
    ErrorCode GetClientIdBySegmentName(const std::string& segment_name,
                                       UUID& client_id) const;

    /**
     * @brief Check if a segment name exists
     */
    bool ExistsSegmentName(const std::string& segment_name) const;

    /**
     * @brief Check if a segment can accept new allocations.
     */
    bool IsSegmentAllocatable(const std::string& segment_name) const;

    /**
     * @brief Query the lifecycle status of a segment by name.
     */
    ErrorCode GetSegmentStatusByName(const std::string& segment_name,
                                     SegmentStatus& status) const;

    /**
     * @brief Query the lifecycle status of a segment by id.
     */
    ErrorCode GetSegmentStatusById(const UUID& segment_id,
                                   SegmentStatus& status) const;

    /**
     * @brief Update the lifecycle status of a segment by name.
     */
    ErrorCode SetSegmentStatusByName(const std::string& segment_name,
                                     SegmentStatus status);

    // An explicit job owns the name until it finishes, even if the last
    // registration is removed before the job reaches a terminal state.
    bool IsDrainSourceFenced(const std::string& segment_name) const;
    void FenceDrainSource(const std::string& segment_name);
    void ReleaseDrainSourceFence(const std::string& segment_name);

    // Drain jobs own a source name, which may contain several mounted IDs.
    // Preserve already-drained registrations when closing them to allocation.
    void SetDrainSourceStatus(const std::string& segment_name,
                              SegmentStatus status);

   private:
    ErrorCode SetSegmentStatus(MountedSegment& mounted, SegmentStatus status);
    void ReindexSegmentNameAfterRemoval(const UUID& removed_segment_id,
                                        const std::string& segment_name);

    SegmentManager* segment_manager_;
    std::unique_lock<std::shared_mutex> lock_;
    bool snapshot_dirty_{false};
};

class NoFSegmentManager;

/**
 * @brief RAII-style access to NoF ssd segment mutex for thread-safe segment
 * operations
 */
class ScopedNoFSegmentAccess {
   public:
    /**
     * @brief Acquires a lock on the segment mutex
     * @param mutex Reference to the segment mutex
     */
    explicit ScopedNoFSegmentAccess(NoFSegmentManager* segment_manager,
                                    std::shared_mutex& mutex)
        : nof_segment_manager_(segment_manager), lock_(mutex) {}

    /**
     * @brief Mount a segment
     */
    ErrorCode MountSegment(const NoFSegment& segment, const UUID& client_id);

    /**
     * @brief Re-mount a segment. To avoid infinite remount trying, only the
     * errors that may be solved by subsequent remount tryings are considered as
     * errors. When encounters unsolvable errors, the segment will not be
     * mounted while the return value will be OK.
     */
    ErrorCode ReMountSegment(const std::vector<NoFSegment>& segments,
                             const UUID& client_id);

    /**
     * @brief Prepare to unmount a segment by deleting its allocator
     */
    ErrorCode PrepareUnmountSegment(const UUID& segment_id,
                                    size_t& metrics_dec_capacity);

    /**
     * @brief Deleting the segment to complete the unmounting operation
     */
    ErrorCode CommitUnmountSegment(const UUID& segment_id,
                                   const UUID& client_id,
                                   const size_t& metrics_dec_capacity);

    /**
     * @brief Get all the segments of a client
     */
    ErrorCode GetClientSegments(const UUID& client_id,
                                std::vector<NoFSegment>& segments) const;

    /**
     * @brief Get all mounted NoF segments with owner information
     */
    ErrorCode GetMountedSegments(
        std::vector<MountedNoFSegmentSnapshot>& segments) const;

    /**
     * @brief Get the names of all the segments
     */
    ErrorCode GetAllSegments(std::vector<std::string>& all_segments);

    /**
     * @brief Get the segment by name. If there are multiple segments with the
     * same name, return the first one.
     */
    ErrorCode QuerySegments(const std::string& segment, size_t& used,
                            size_t& capacity);

   private:
    NoFSegmentManager* nof_segment_manager_;
    std::unique_lock<std::shared_mutex> lock_;
};

/**
 * @brief RAII-style access to allocators for thread-safe allocator usage
 */
class ScopedAllocatorAccess {
   public:
    explicit ScopedAllocatorAccess(const AllocatorManager& allocator_manager,
                                   std::shared_mutex& mutex)
        : allocator_manager_(allocator_manager), lock_(mutex) {}

    explicit ScopedAllocatorAccess(
        const AllocatorManager& allocator_manager,
        const HostSegmentIndex& segments_by_host,
        const std::unordered_map<std::string, UUID>& client_by_name,
        std::shared_mutex& mutex,
        const std::unordered_map<UUID, MountedSegment, boost::hash<UUID>>*
            mounted_segments = nullptr,
        const std::unordered_map<std::string, UUID>* segment_id_by_name =
            nullptr,
        const std::shared_ptr<const AllocatorManager>* cached_snapshot =
            nullptr)
        : allocator_manager_(allocator_manager),
          segments_by_host_(&segments_by_host),
          client_by_name_(&client_by_name),
          mounted_segments_(mounted_segments),
          segment_id_by_name_(segment_id_by_name),
          cached_snapshot_(cached_snapshot),
          lock_(mutex) {}

    const AllocatorManager& getAllocatorManager() const {
        return allocator_manager_;
    }

    // A readable source may no longer have an allocation registration while
    // draining. Resolve its identity from mounted records under the same lock.
    AllocatorManager SnapshotAllocatorManager(
        const std::string& source_segment = {}) const;

    // Returns a shared immutable snapshot in O(1) without copying the segment
    // maps, falling back to SnapshotAllocatorManager(source_segment) when the
    // cache is unavailable or when mounted metadata for source_segment is
    // absent from or differs from the cached metadata (e.g., draining or
    // same-name segments).
    std::shared_ptr<const AllocatorManager> GetSharedAllocatorSnapshot(
        const std::string& source_segment = {}) const;

    std::vector<std::string> GetHostOrderedSegments(
        const std::string& writer_host_id, const std::string& key) const;

    std::optional<UUID> GetOwnerClientId(const std::string& segment_name) const;

   private:
    const AllocatorManager& allocator_manager_;
    const HostSegmentIndex* segments_by_host_{nullptr};
    const std::unordered_map<std::string, UUID>* client_by_name_{nullptr};
    const std::unordered_map<UUID, MountedSegment, boost::hash<UUID>>*
        mounted_segments_{nullptr};
    const std::unordered_map<std::string, UUID>* segment_id_by_name_{nullptr};
    const std::shared_ptr<const AllocatorManager>* cached_snapshot_{nullptr};
    std::shared_lock<std::shared_mutex> lock_;
};

class SegmentManager {
   public:
    /**
     * @brief Constructor for SegmentManager
     * @param memory_allocator Type of buffer allocator to use for new segments
     */
    explicit SegmentManager(
        BufferAllocatorType memory_allocator = BufferAllocatorType::CACHELIB,
        bool enable_cxl = false)
        : memory_allocator_(memory_allocator), enable_cxl_(enable_cxl) {}

    /**
     * @brief Releases the capacity metric contribution of segments that
     *        are still mounted. Intended to be called when the owning
     *        MasterService is torn down: MasterMetricManager outlives
     *        MasterService instances (e.g. across HA leadership changes).
     *        This is deliberately not done in the destructor, because other
     *        SegmentManager instances (such as the temporary snapshot
     *        readers) hold deserialized records that never contributed to
     *        the metrics and must not release them.
     */
    void releaseCapacityMetrics();

    /**
     * @brief Get RAII-style access to segment management operations
     * @return ScopedSegmentAccess object that holds the lock
     */
    ScopedSegmentAccess getSegmentAccess() {
        return ScopedSegmentAccess(this, segment_mutex_);
    }

    /**
     * @brief Get RAII-style access to use allocators
     * @return ScopedAllocatorAccess object that holds the lock
     */
    ScopedAllocatorAccess getAllocatorAccess() {
        return ScopedAllocatorAccess(allocator_manager_, segments_by_host_,
                                     client_by_name_, segment_mutex_,
                                     &mounted_segments_, &segment_id_by_name_,
                                     &cached_allocator_snapshot_);
    }

    /**
     * @brief Return current DRAM usage derived from mounted allocators.
     *
     * Shared allocators (for example the global CXL allocator) are counted
     * once even when they are referenced by multiple mounted segments.
     */
    [[nodiscard]] StorageUsageSnapshot GetMemoryUsageSnapshot() const;

    /**
     * @brief Return aggregate DRAM usage in O(1) without segment_mutex_.
     *
     * Best-effort: used/capacity may tear briefly across mount/unmount,
     * matching the previous metric-gauge watermark reads. An unmounted
     * allocator may remain in the aggregate until in-flight allocate or
     * deallocate calls drain and the last shared_ptr is dropped.
     */
    [[nodiscard]] StorageUsage GetMemoryUsage() const noexcept {
        return usage_tracker_->GetUsage();
    }

    ErrorCode initializeCxlAllocator(const std::string& cxl_path,
                                     size_t cxl_size);

    // Endpoint-based segment queries (for standby restore)
    bool HasSegmentByEndpoint(const std::string& endpoint) const;
    bool GetSegmentBasicInfo(const UUID& segment_id, std::string& segment_name,
                             std::string& te_endpoint) const;

   private:
    void AttachMountedUsageTrackers();

    std::shared_ptr<StorageUsageTracker> usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
    mutable std::shared_mutex segment_mutex_;
    std::shared_ptr<AllocationStrategy> allocation_strategy_;
    const BufferAllocatorType
        memory_allocator_;  // Type of buffer allocator to use
    // This singleton allocator is managed by the master
    // Used for unified allocation and recycling of CXL shared memory.
    const bool enable_cxl_;
    std::shared_ptr<BufferAllocatorBase> cxl_global_allocator_;
    // allocator_manager_ only contains allocators whose segment status is OK.
    AllocatorManager allocator_manager_;
    // Cached snapshot of allocator_manager_ containers and segment metadata
    // rebuilt under unique_lock when topology or owner mappings change, so
    // hot-path allocations copy a shared_ptr in O(1). Per-registration serving
    // liveness remains dynamically synchronized on the registration objects.
    std::shared_ptr<const AllocatorManager> cached_allocator_snapshot_ =
        std::make_shared<const AllocatorManager>();
    std::unordered_map<UUID, MountedSegment, boost::hash<UUID>>
        mounted_segments_;  // segment_id -> mounted segment
    std::unordered_map<UUID, std::vector<UUID>, boost::hash<UUID>>
        client_segments_;  // client_id -> segment_ids
    std::unordered_map<std::string, UUID>
        client_by_name_;  // segment name -> client_id
    std::unordered_map<std::string, UUID>
        segment_id_by_name_;             // segment name -> segment_id
    std::unordered_map<std::string, std::set<UUID>> registrations_by_name_;
    std::unordered_set<std::string> fenced_drain_sources_;
    HostSegmentIndex segments_by_host_;  // host_id -> segment name -> segment
                                         // ids for allocatable segments
    friend class ScopedSegmentAccess;
    friend class SegmentTest;  // for unit tests
};

class NoFSegmentManager {
   public:
    /**
     * @brief Constructor for SegmentManager
     * @param memory_allocator Type of buffer allocator to use for new segments
     */
    explicit NoFSegmentManager(
        BufferAllocatorType memory_allocator = BufferAllocatorType::CACHELIB)
        : memory_allocator_(memory_allocator) {}

    /**
     * @brief Get RAII-style access to segment management operations
     * @return ScopedSegmentAccess object that holds the lock
     */
    ScopedNoFSegmentAccess getNoFSegmentAccess() {
        return ScopedNoFSegmentAccess(this, segment_mutex_);
    }

    /**
     * @brief Get RAII-style access to use allocators
     * @return ScopedAllocatorAccess object that holds the lock
     */
    ScopedAllocatorAccess getAllocatorAccess() {
        return ScopedAllocatorAccess(allocator_manager_, segment_mutex_);
    }

    /**
     * @brief Get the number of mounted NoF segments
     * @return the mounted NoF segment count
     */
    int getMountedSegmentCount() const {
        std::shared_lock<std::shared_mutex> lock(segment_mutex_);
        return mounted_segments_.size();
    }

    void GetMountedSegmentsSnapshot(
        std::vector<MountedNoFSegmentSnapshot>& segments) const;

    /**
     * @brief Return current NoF usage derived from mounted allocators.
     */
    [[nodiscard]] StorageUsageSnapshot GetUsageSnapshot() const;

    /**
     * @brief Return aggregate NoF usage in O(1) without segment_mutex_.
     *
     * Best-effort: used/capacity may tear briefly across mount/unmount,
     * matching the previous metric-gauge watermark reads. An unmounted
     * allocator may remain in the aggregate until in-flight allocate or
     * deallocate calls drain and the last shared_ptr is dropped.
     */
    [[nodiscard]] StorageUsage GetUsage() const noexcept {
        return usage_tracker_->GetUsage();
    }

    tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode> GetSegmentsByName(
        const std::string& segment_name) const {
        std::shared_lock<std::shared_mutex> lock(segment_mutex_);
        std::vector<NoFSegmentOwnerInfo> result;
        for (const auto& [segment_id, mounted_segment] : mounted_segments_) {
            if (mounted_segment.segment.name == segment_name) {
                result.emplace_back(segment_id, mounted_segment.client_id);
            }
        }
        if (result.empty()) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        return result;
    }

   private:
    std::shared_ptr<StorageUsageTracker> usage_tracker_ =
        std::make_shared<StorageUsageTracker>();
    mutable std::shared_mutex segment_mutex_;
    std::shared_ptr<AllocationStrategy> allocation_strategy_;
    const BufferAllocatorType
        memory_allocator_;  // Type of buffer allocator to use
    // allocator_manager_ only contains allocators whose segment status is OK.
    AllocatorManager allocator_manager_;
    std::unordered_map<UUID, MountedNoFSegment, boost::hash<UUID>>
        mounted_segments_;  // segment_id -> mounted segment
    std::unordered_map<UUID, std::vector<UUID>, boost::hash<UUID>>
        client_segments_;  // client_id -> segment_ids

    std::unordered_map<std::string, UUID>
        client_by_name_;  // segment name -> client_id

    friend class ScopedNoFSegmentAccess;
    friend class SegmentTest;
};

}  // namespace mooncake
