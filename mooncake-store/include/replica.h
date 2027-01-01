#pragma once

#include <glog/logging.h>

#include <boost/functional/hash.hpp>
#include <boost/locale/utf.hpp>

#include <algorithm>
#include <ylt/struct_pack/compatible.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <unordered_set>
#include <variant>
#include <vector>
#include <unordered_map>
#include <optional>
#include <string_view>
#include <ostream>

#include "kv_cache_kind.h"
#include "local_ssd/mount_state.h"
#include "types.h"
#include "allocator.h"
#include "master_metric_manager.h"

namespace mooncake {

/**
 * @brief Globally unique replica identification.
 */
using ReplicaID = uint64_t;

/**
 * @brief Stream operator for ReplicaType
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ReplicaType& replicaType) noexcept {
    static const std::unordered_map<ReplicaType, std::string_view>
        replica_type_strings{{ReplicaType::MEMORY, "MEMORY"},
                             {ReplicaType::DISK, "DISK"},
                             {ReplicaType::LOCAL_DISK, "LOCAL_DISK"},
                             {ReplicaType::NOF_SSD, "NOF_SSD"},
                             {ReplicaType::ALL, "ALL"},
                             {ReplicaType::DFS, "DFS"},
                             {ReplicaType::SHARED_NVME_KV, "SHARED_NVME_KV"}};

    os << (replica_type_strings.count(replicaType)
               ? replica_type_strings.at(replicaType)
               : "UNKNOWN");
    return os;
}

/**
 * @brief Status of a replica in the system
 */
enum class ReplicaStatus {
    UNDEFINED = 0,  // Uninitialized
    INITIALIZED,    // Space allocated, waiting for write
    PROCESSING,     // Write in progress
    COMPLETE,       // Write complete, replica is available
    REMOVED,        // Replica has been removed
    FAILED,         // Failed state (can be used for reassignment)
};

/**
 * @brief Requested soft-pin transition for a Put or Upsert operation.
 */
enum class SoftPinAction : uint8_t {
    PRESERVE = 0,
    ENABLE = 1,
    DISABLE = 2,
};

inline std::ostream& operator<<(std::ostream& os,
                                const SoftPinAction& action) noexcept {
    switch (action) {
        case SoftPinAction::PRESERVE:
            return os << "PRESERVE";
        case SoftPinAction::ENABLE:
            return os << "ENABLE";
        case SoftPinAction::DISABLE:
            return os << "DISABLE";
    }
    return os << "UNKNOWN";
}

struct ResolvedSoftPinRequest {
    SoftPinAction action{SoftPinAction::PRESERVE};
    std::chrono::milliseconds ttl{0};

    bool operator==(const ResolvedSoftPinRequest&) const = default;
};

/**
 * @brief Stream operator for ReplicaStatus
 */
inline std::ostream& operator<<(std::ostream& os,
                                const ReplicaStatus& status) noexcept {
    static const std::unordered_map<ReplicaStatus, std::string_view>
        status_strings{{ReplicaStatus::UNDEFINED, "UNDEFINED"},
                       {ReplicaStatus::INITIALIZED, "INITIALIZED"},
                       {ReplicaStatus::PROCESSING, "PROCESSING"},
                       {ReplicaStatus::COMPLETE, "COMPLETE"},
                       {ReplicaStatus::REMOVED, "REMOVED"},
                       {ReplicaStatus::FAILED, "FAILED"}};

    os << (status_strings.count(status) ? status_strings.at(status)
                                        : "UNKNOWN");
    return os;
}

/**
 * @brief Configuration for replica management
 */
inline constexpr size_t kMaxSharedKvReplicaCount = 1;

struct ReplicateConfig {
    size_t replica_num{1};
    size_t nof_replica_num{0};
    size_t dfs_replica_num{0};
    size_t shared_nvme_kv_replica_num{0};
    SoftPinAction soft_pin_action{SoftPinAction::PRESERVE};
    // Optional request-level override. When omitted, ENABLE uses the
    // master's default soft-pin TTL.
    std::optional<uint64_t> soft_pin_ttl_ms{};
    bool with_hard_pin{false};  // Hard pin: object cannot be evicted
    std::vector<std::string>
        preferred_segments{};         // Preferred segments for allocation
    std::string preferred_segment{};  // Deprecated: Single preferred segment
                                      // for backward compatibility
    std::vector<std::string>
        preferred_nof_segments{};  // Preferred NoF segments for allocation
    bool prefer_alloc_in_same_node{false};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    std::string host_id{};
    // Optional per-key group IDs. Empty string keeps that key
    // ungrouped. Group IDs tie keys into a lifecycle group: the background
    // eviction treats the group as a unit (all-or-none). Object routing is
    // always hash(tenant, key) and is decoupled from groups.
    std::optional<std::vector<std::string>> group_ids{};
    // Per-key write attribution, independent of key identity and eviction
    // groups. Preserve the session extension already used by main.
    struct_pack::compatible<std::vector<std::string>, 1> session_ids;
    // Best-effort receiver affinity. A matching range is local to every
    // named HCA on that receiver; NUMA IDs are never compared across hosts.
    struct_pack::compatible<std::vector<std::string>, 2> preferred_hca_names;
    // Batch hints follow the key order; an empty entry means no preference.
    struct_pack::compatible<std::vector<std::vector<std::string>>, 3>
        per_key_preferred_hca_names;
    // Per-key opaque residency affinity metadata.
    struct_pack::compatible<std::vector<std::string>, 4> residency_affinity_ids;

    bool HasPerKeyHints() const {
        return group_ids || session_ids || residency_affinity_ids ||
               per_key_preferred_hca_names || kv_cache_kinds ||
               prefix_positions;
    }

    bool ValidKVCacheKinds(size_t key_count) const {
        if (!kv_cache_kinds) return true;
        return kv_cache_kinds->size() == key_count &&
               std::all_of(kv_cache_kinds->begin(), kv_cache_kinds->end(),
                           IsKnownKVCacheKind);
    }

    // The kind selected for one key after SetKeyIds / ForSingleKey. An
    // absent list is UNSPECIFIED.
    KVCacheKind KVCacheKindForKey(size_t key_index) const {
        if (!kv_cache_kinds || key_index >= kv_cache_kinds->size()) {
            return KVCacheKind::UNSPECIFIED;
        }
        return kv_cache_kinds->at(key_index);
    }

    bool HasValidKeyHints(size_t key_count) const {
        return (!group_ids || group_ids->size() == key_count) &&
               (!residency_affinity_ids ||
                residency_affinity_ids->size() == key_count) &&
               (!per_key_preferred_hca_names ||
                per_key_preferred_hca_names->size() == key_count) &&
               ValidKVCacheKinds(key_count) &&
               (!prefix_positions || prefix_positions->size() == key_count);
    }

    ReplicateConfig ForKeySubset(std::span<const size_t> indices) const {
        ReplicateConfig result = *this;
        if (residency_affinity_ids) {
            result.residency_affinity_ids = std::vector<std::string>{};
            for (auto index : indices)
                result.residency_affinity_ids->push_back(
                    residency_affinity_ids->at(index));
        }
        if (group_ids) {
            result.group_ids = std::vector<std::string>{};
            for (auto index : indices)
                result.group_ids->push_back(group_ids->at(index));
        }
        if (session_ids) {
            result.session_ids = std::vector<std::string>{};
            for (auto index : indices)
                result.session_ids->push_back(session_ids->at(index));
        }
        if (prefix_positions) {
            result.prefix_positions = std::vector<uint64_t>{};
            for (auto index : indices)
                result.prefix_positions->push_back(prefix_positions->at(index));
        }
        if (per_key_preferred_hca_names) {
            result.per_key_preferred_hca_names =
                std::vector<std::vector<std::string>>{};
            for (auto index : indices) {
                result.per_key_preferred_hca_names->push_back(
                    per_key_preferred_hca_names->at(index));
            }
        }
        if (kv_cache_kinds) {
            result.kv_cache_kinds = std::vector<KVCacheKind>{};
            for (auto index : indices) {
                result.kv_cache_kinds->push_back(kv_cache_kinds->at(index));
            }
        }
        return result;
    }

    ReplicateConfig ForKeySubset(std::initializer_list<size_t> indices) const {
        return ForKeySubset(
            std::span<const size_t>(indices.begin(), indices.size()));
    }

    ReplicateConfig ForRepeatedKeySubset(const std::vector<size_t>& indices,
                                         size_t shards_per_key) const {
        if (!HasPerKeyHints()) return *this;
        std::vector<size_t> shard_indices;
        shard_indices.reserve(indices.size() * shards_per_key);
        for (size_t index : indices) {
            shard_indices.insert(shard_indices.end(), shards_per_key, index);
        }
        return ForKeySubset(shard_indices);
    }

    // Versioned RPC additions: physical identity is separate from host_id and
    // from the returned replica's routable transport endpoint. Version 4 is
    // reserved for upstream residency affinity; placement starts at version 5.
    struct_pack::compatible<std::string, 5> requester_self_id;
    struct_pack::compatible<std::string, 5> fabric_domain;
    struct_pack::compatible<PhysicalPlacement, 5> requester_placement;
    // Per-key KV cache kind, aligned with the request's keys. Absent means
    // every key is UNSPECIFIED, which keeps the legacy eviction behavior.
    // Version 5 is physical placement on main, so the kind is the next
    // extension and stays behind those fields on the wire.
    struct_pack::compatible<std::vector<KVCacheKind>, 6> kv_cache_kinds;
    // Per-key token offset of the object within the prefix it caches, for
    // prefix KV pages whose later pages are useless without earlier ones.
    struct_pack::compatible<std::vector<uint64_t>, 7> prefix_positions;

    bool ValidSessionIds(size_t key_count) const {
        return !session_ids ||
               (session_ids->size() == key_count &&
                std::all_of(session_ids->begin(), session_ids->end(),
                            [](const auto& id) {
                                if (id.size() > 256) return false;
                                auto it = id.begin();
                                while (it != id.end()) {
                                    namespace utf = boost::locale::utf;
                                    if (!utf::is_valid_codepoint(
                                            utf::utf_traits<char>::decode(
                                                it, id.end()))) {
                                        return false;
                                    }
                                }
                                return true;
                            }));
    }

    bool HasValidBatchPerKeyHints(size_t key_count) const {
        return HasValidKeyHints(key_count) && ValidSessionIds(key_count);
    }

    std::string SessionId() const {
        return session_ids && !session_ids->empty() ? session_ids->front() : "";
    }

    uint64_t PrefixPosition() const {
        return prefix_positions && !prefix_positions->empty()
                   ? prefix_positions->front()
                   : 0;
    }

    // Reuse a copy of the batch config; select metadata from the original
    // batch.
    void SetKeyIds(const ReplicateConfig& batch_config, size_t key_index) {
        if (batch_config.group_ids.has_value()) {
            group_ids =
                std::vector<std::string>{batch_config.group_ids->at(key_index)};
        }
        if (batch_config.session_ids) {
            session_ids = std::vector<std::string>{
                batch_config.session_ids->at(key_index)};
        }
        if (batch_config.prefix_positions) {
            prefix_positions = std::vector<uint64_t>{
                batch_config.prefix_positions->at(key_index)};
        }
        if (batch_config.per_key_preferred_hca_names) {
            preferred_hca_names =
                batch_config.per_key_preferred_hca_names->at(key_index);
            per_key_preferred_hca_names.reset();
        }
        if (batch_config.residency_affinity_ids) {
            residency_affinity_ids = std::vector<std::string>{
                batch_config.residency_affinity_ids->at(key_index)};
        }
        if (batch_config.kv_cache_kinds) {
            kv_cache_kinds = std::vector<KVCacheKind>{
                batch_config.kv_cache_kinds->at(key_index)};
        }
    }

    ReplicateConfig ForSingleKey(size_t key_index) const {
        ReplicateConfig key_config = *this;
        key_config.SetKeyIds(*this, key_index);
        return key_config;
    }

    friend std::ostream& operator<<(std::ostream& os,
                                    const ReplicateConfig& config) noexcept {
        os << "ReplicateConfig: { replica_num: " << config.replica_num
           << ", nof_replica_num: " << config.nof_replica_num
           << ", dfs_replica_num: " << config.dfs_replica_num
           << ", shared_nvme_kv_replica_num: "
           << config.shared_nvme_kv_replica_num
           << ", soft_pin_action: " << config.soft_pin_action
           << ", soft_pin_ttl_ms: ";
        if (config.soft_pin_ttl_ms.has_value()) {
            os << *config.soft_pin_ttl_ms;
        } else {
            os << "default";
        }
        os << ", with_hard_pin: " << config.with_hard_pin
           << ", preferred_segments: [";
        for (size_t i = 0; i < config.preferred_segments.size(); ++i) {
            os << config.preferred_segments[i];
            if (i < config.preferred_segments.size() - 1) os << ", ";
        }
        os << "]";
        if (!config.preferred_segment.empty()) {
            os << ", preferred_segment (deprecated): "
               << config.preferred_segment;
        }
        os << ", preferred_nof_segments: [";
        for (size_t i = 0; i < config.preferred_nof_segments.size(); ++i) {
            os << config.preferred_nof_segments[i];
            if (i < config.preferred_nof_segments.size() - 1) os << ", ";
        }
        os << "]";
        os << ", prefer_alloc_in_same_node: "
           << config.prefer_alloc_in_same_node
           << ", data_type: " << config.data_type;
        if (config.kv_cache_kinds.has_value()) {
            os << ", kv_cache_kinds: [";
            for (size_t i = 0; i < config.kv_cache_kinds->size(); ++i) {
                os << config.kv_cache_kinds->at(i);
                if (i + 1 < config.kv_cache_kinds->size()) os << ", ";
            }
            os << "]";
        }
        if (config.prefix_positions) {
            os << ", prefix_positions: [";
            for (size_t i = 0; i < config.prefix_positions->size(); ++i) {
                if (i) os << ", ";
                os << config.prefix_positions->at(i);
            }
            os << "]";
        }
        if (!config.host_id.empty()) {
            os << ", host_id: " << config.host_id;
        }
        if (config.requester_self_id) {
            os << ", requester_self_id: " << *config.requester_self_id;
        }
        if (config.fabric_domain) {
            os << ", fabric_domain: " << *config.fabric_domain;
        }
        if (config.group_ids.has_value()) {
            os << ", group_ids: [";
            for (size_t i = 0; i < config.group_ids->size(); ++i) {
                os << config.group_ids->at(i);
                if (i + 1 < config.group_ids->size()) os << ", ";
            }
            os << "]";
        }
        if (config.residency_affinity_ids.has_value()) {
            os << ", residency_affinity_ids: [";
            for (size_t i = 0; i < config.residency_affinity_ids->size(); ++i) {
                os << config.residency_affinity_ids->at(i);
                if (i + 1 < config.residency_affinity_ids->size()) os << ", ";
            }
            os << "]";
        }
        os << " }";
        return os;
    }
};

enum class ReplicaWriteMode {
    SINGLE_REPLICA,
    FLEXIBLE_DUAL_REPLICA,
    RELIABLE_MULTI_REPLICA,
};

/**
 * @brief Options for is_exist / batch_is_exist.
 *
 * Mirrors the ReplicateConfig pattern: a struct leaves room for future
 * extensions without changing the function signature each time.
 *
 * prefetch_to_memory requires the client to be configured with
 * enable_ssd_prefetch (and SSD offload for local promotion); otherwise it is
 * silently ignored. See docs/source/design/store/ssd-prefetch.md.
 */
struct ExistOptions {
    bool prefetch_to_memory = false;
    friend std::ostream& operator<<(std::ostream& os,
                                    const ExistOptions& options) noexcept {
        os << "ExistOptions: { prefetch_to_memory: "
           << options.prefetch_to_memory << " }";
        return os;
    }
};

inline ReplicaWriteMode DetermineReplicaWriteMode(
    const ReplicateConfig& config) {
    // One memory replica plus one NoF or shared-KV replica.
    const bool one_secondary =
        (config.nof_replica_num == 1 &&
         config.shared_nvme_kv_replica_num == 0) ||
        (config.nof_replica_num == 0 && config.shared_nvme_kv_replica_num == 1);

    if (config.replica_num == 1 && config.dfs_replica_num == 0 &&
        one_secondary) {
        return ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA;
    }

    const size_t total = config.replica_num + config.nof_replica_num +
                         config.dfs_replica_num +
                         config.shared_nvme_kv_replica_num;

    if (total > 1 || config.dfs_replica_num > 0) {
        return ReplicaWriteMode::RELIABLE_MULTI_REPLICA;
    }

    return ReplicaWriteMode::SINGLE_REPLICA;
}

struct MemoryReplicaData {
    std::unique_ptr<AllocatedBuffer> buffer;
};

struct NoFReplicaData {
    std::unique_ptr<AllocatedBuffer> buffer;
};

struct DiskReplicaData {
    std::string file_path;
    uint64_t object_size = 0;
};

struct LocalDiskReplicaData {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    // Process-local affiliation with the exact Client incarnation. This is
    // rebuilt after restore and deliberately excluded from descriptors. It is
    // set before the replica is published and not changed while readers can
    // see it, so it needs no atomic access.
    ClientSessionSharedPtr owner_session;
    std::shared_ptr<LocalDiskMountState> mount;
    mutable std::atomic<bool> usage_accounted{false};

    LocalDiskReplicaData(UUID client_id, uint64_t object_size,
                         std::string transport_endpoint,
                         ClientSessionSharedPtr owner_session = nullptr,
                         std::shared_ptr<LocalDiskMountState> mount = nullptr,
                         bool usage_accounted = false)
        : client_id(client_id),
          object_size(object_size),
          transport_endpoint(std::move(transport_endpoint)),
          owner_session(std::move(owner_session)),
          mount(std::move(mount)),
          usage_accounted(usage_accounted) {}
    ~LocalDiskReplicaData() { ReleaseUsage(); }

    [[nodiscard]] const ClientSessionSharedPtr& Session() const noexcept {
        return (mount && mount->owner_session) ? mount->owner_session
                                               : owner_session;
    }
    void ReleaseUsage() const noexcept {
        if (mount && usage_accounted.exchange(false, std::memory_order_relaxed))
            mount->ReleaseBytes(object_size);
    }
};

struct DistributedFSDescriptor {
    std::string file_path;
    uint64_t offset = 0;
    uint64_t object_size = 0;
    uint64_t aligned_size = 0;
    int shard_idx = 0;
    YLT_REFL(DistributedFSDescriptor, file_path, offset, object_size,
             aligned_size, shard_idx);
};

// Shared replicas are independent of the writer client lifetime.
struct SharedKvDescriptor {
    // Payload bytes, excluding the inline metadata.
    uint64_t object_size = 0;

    // Assigned by Master in PutStart to construct the physical key.
    // Reused for retries of the same write; recreated objects get a new ID.
    uint64_t allocation_id = 0;
    YLT_REFL(SharedKvDescriptor, object_size, allocation_id);
};

struct SharedKvReplicaData {
    SharedKvDescriptor descriptor;
};

struct DfsReplicaData {
    DistributedFSDescriptor descriptor;
};

struct MemoryDescriptor {
    AllocatedBuffer::Descriptor buffer_descriptor;
    struct_pack::compatible<SegmentLocality, 1> locality;
    YLT_REFL(MemoryDescriptor, buffer_descriptor, locality);
};

struct NoFDescriptor {
    AllocatedBuffer::Descriptor buffer_descriptor;
    YLT_REFL(NoFDescriptor, buffer_descriptor);
};

struct DiskDescriptor {
    std::string file_path{};
    uint64_t object_size = 0;
    YLT_REFL(DiskDescriptor, file_path, object_size);
};

struct LocalDiskDescriptor {
    UUID client_id;
    uint64_t object_size = 0;
    std::string transport_endpoint;
    YLT_REFL(LocalDiskDescriptor, client_id, object_size, transport_endpoint);
};

namespace detail {

// Refcounted pin control block shared between a Replica and all active
// ReplicaPin handles. Allocated lazily on first Replica::Pin() so unpinned
// replicas incur zero heap allocations.
//
// Packed atomic uint64_t layout:
//   - Upper 32 bits: handle_count (1 for the owning Replica + 1 per active
//     ReplicaPin). Deletes itself when handle_count reaches 0.
//   - Lower 32 bits: pin_count (number of active ReplicaPin handles; equals
//     Replica::get_refcnt()).
struct ReplicaPinState {
    static constexpr uint64_t kHandleOne = uint64_t{1} << 32;
    static constexpr uint64_t kPinOne = uint64_t{1};
    static constexpr uint64_t kPinMask = 0xFFFFFFFFULL;

    // Initialized with handle_count = 1 (the owning Replica), pin_count = 0.
    std::atomic<uint64_t> state{kHandleOne};

    void AcquirePin() noexcept {
        state.fetch_add(kHandleOne + kPinOne, std::memory_order_relaxed);
    }

    void ReleasePin() noexcept {
        const uint64_t prev =
            state.fetch_sub(kHandleOne + kPinOne, std::memory_order_acq_rel);
        if (static_cast<uint32_t>(prev >> 32) == 1) {
            delete this;
        }
    }

    void ReleaseReplicaOwner() noexcept {
        const uint64_t prev =
            state.fetch_sub(kHandleOne, std::memory_order_acq_rel);
        if (static_cast<uint32_t>(prev >> 32) == 1) {
            delete this;
        }
    }

    [[nodiscard]] uint32_t PinCount() const noexcept {
        return static_cast<uint32_t>(state.load(std::memory_order_acquire) &
                                     kPinMask);
    }
};

}  // namespace detail

// Move-only RAII handle keeping a Replica busy (protected from eviction,
// in-place overwrite, and move removal) for the lifetime of an async task
// (Copy/Move, Offload, Promotion, etc.).
//
// Destroying or resetting a ReplicaPin atomically unpins the replica from any
// thread without acquiring the key lock or accessing ObjectMetadata, and
// remains safe even if the Replica has already been moved or destroyed.
class ReplicaPin {
   public:
    ReplicaPin() noexcept = default;
    ~ReplicaPin() { Reset(); }

    ReplicaPin(const ReplicaPin&) = delete;
    ReplicaPin& operator=(const ReplicaPin&) = delete;

    ReplicaPin(ReplicaPin&& other) noexcept
        : state_(std::exchange(other.state_, nullptr)),
          replica_id_(std::exchange(other.replica_id_, 0)) {}

    ReplicaPin& operator=(ReplicaPin&& other) noexcept {
        if (this != &other) {
            Reset();
            state_ = std::exchange(other.state_, nullptr);
            replica_id_ = std::exchange(other.replica_id_, 0);
        }
        return *this;
    }

    void Reset() noexcept {
        if (state_ != nullptr) {
            state_->ReleasePin();
            state_ = nullptr;
            replica_id_ = 0;
        }
    }

    [[nodiscard]] bool Active() const noexcept { return state_ != nullptr; }
    explicit operator bool() const noexcept { return Active(); }
    [[nodiscard]] ReplicaID replica_id() const noexcept { return replica_id_; }

   private:
    friend class Replica;
    ReplicaPin(detail::ReplicaPinState* state, ReplicaID replica_id) noexcept
        : state_(state), replica_id_(replica_id) {}

    detail::ReplicaPinState* state_{nullptr};
    ReplicaID replica_id_{0};
};

class Replica {
   public:
    struct Descriptor;

    // memory replica constructor
    Replica(std::unique_ptr<AllocatedBuffer> buffer, ReplicaStatus status)
        : Replica(next_id_.fetch_add(1), std::move(buffer), status) {}

    // nof ssd replica constructor
    Replica(std::unique_ptr<AllocatedBuffer> buffer, ReplicaStatus status,
            ReplicaType replica_type)
        : Replica(next_id_.fetch_add(1), std::move(buffer), status,
                  replica_type) {}

    // disk replica constructor
    Replica(std::string file_path, uint64_t object_size, ReplicaStatus status)
        : Replica(next_id_.fetch_add(1), std::move(file_path), object_size,
                  status) {}

    // local disk replica constructors
    Replica(UUID client_id, uint64_t object_size,
            std::string transport_endpoint, ReplicaStatus status,
            ClientSessionSharedPtr owner_session = nullptr,
            std::shared_ptr<LocalDiskMountState> mount = nullptr,
            bool usage_accounted = false)
        : Replica(next_id_.fetch_add(1), client_id, object_size,
                  std::move(transport_endpoint), status,
                  (mount && mount->owner_session) ? nullptr
                                                  : std::move(owner_session),
                  std::move(mount), usage_accounted) {}

    Replica(UUID client_id, uint64_t object_size,
            std::string transport_endpoint, ReplicaStatus status,
            std::shared_ptr<LocalDiskMountState> mount,
            bool usage_accounted = false)
        : Replica(client_id, object_size, std::move(transport_endpoint), status,
                  nullptr, std::move(mount), usage_accounted) {}

    // shared KV replica constructor
    Replica(SharedKvDescriptor descriptor, ReplicaStatus status)
        : id_(next_id_.fetch_add(1)),
          data_(std::make_unique<SharedKvReplicaData>(
              SharedKvReplicaData{std::move(descriptor)})),
          status_(status) {}

    // dfs replica constructor
    Replica(DistributedFSDescriptor descriptor, ReplicaStatus status)
        : Replica(next_id_.fetch_add(1), std::move(descriptor), status) {}

    ~Replica() {
        if (auto* state =
                pin_state_.exchange(nullptr, std::memory_order_acq_rel);
            state != nullptr) {
            state->ReleaseReplicaOwner();
        }
        if (status_ == ReplicaStatus::UNDEFINED) return;
        if (is_disk_replica()) {
            MasterMetricManager::instance().dec_allocated_file_size(
                DiskData(data_).object_size);
        } else if (is_local_disk_replica()) {
            MasterMetricManager::instance().dec_allocated_file_size(
                LocalDiskData(data_).object_size);
        }
    }

    // Copy-construction is not allowed.
    Replica(const Replica&) = delete;
    Replica& operator=(const Replica&) = delete;

    // Move-construction is allowed.
    Replica(Replica&& src) noexcept
        : id_(src.id_),
          data_(std::move(src.data_)),
          status_(src.status_),
          pin_state_(
              src.pin_state_.exchange(nullptr, std::memory_order_acq_rel)) {
        // Mark the source as moved-from so its destructor doesn't
        // double-decrement metrics.
        src.status_ = ReplicaStatus::UNDEFINED;
    }

    Replica& operator=(Replica&& src) noexcept {
        if (this == &src) {
            // Same object, skip moving.
            return *this;
        }

        // Decrement metric for the current object before overwriting.
        if (status_ != ReplicaStatus::UNDEFINED) {
            if (is_disk_replica()) {
                MasterMetricManager::instance().dec_allocated_file_size(
                    DiskData(data_).object_size);
            } else if (is_local_disk_replica()) {
                MasterMetricManager::instance().dec_allocated_file_size(
                    LocalDiskData(data_).object_size);
            }
        }

        id_ = src.id_;
        data_ = std::move(src.data_);
        status_ = src.status_;
        if (auto* old = pin_state_.exchange(
                src.pin_state_.exchange(nullptr, std::memory_order_acq_rel),
                std::memory_order_acq_rel);
            old != nullptr) {
            old->ReleaseReplicaOwner();
        }
        // Mark src as moved-from.
        src.status_ = ReplicaStatus::UNDEFINED;

        return *this;
    }

    [[nodiscard]] Descriptor get_descriptor() const;

    // Descriptor shifted to a sub-range `[offset, offset + length)` of a
    // memory replica's backing buffer. Callers validate bounds before calling.
    [[nodiscard]] Descriptor get_sliced_descriptor(uint64_t offset,
                                                   uint64_t length) const;

    // The endpoint get_descriptor() would send a reader to, without building
    // the descriptor; none for kinds whose descriptor names no endpoint.
    [[nodiscard]] std::optional<std::string> transport_endpoint() const;

    // True while the replica's storage can serve a read: a buffer still
    // allocated on a live segment whose client is serving, or a local-disk
    // owner that is still serving. Other kinds carry no such state.
    [[nodiscard]] bool is_available() const {
        if (const auto* data = std::get_if<MemoryReplicaData>(&data_)) {
            return data->buffer && data->buffer->isAvailable();
        }
        if (const auto* data = std::get_if<NoFReplicaData>(&data_)) {
            return data->buffer && data->buffer->isAvailable();
        }
        if (const auto* local = LocalDiskDataPtr()) {
            if (local->mount &&
                !local->mount->valid.load(std::memory_order_acquire)) {
                return false;
            }
            const auto& session = local->Session();
            return session != nullptr && session->IsServing();
        }
        return true;
    }

    [[nodiscard]] bool getDescriptorIfAvailable(Descriptor& descriptor) const {
        if (!is_available()) {
            return false;
        }
        descriptor = get_descriptor();
        // Checked again: the storage can go away while the descriptor is
        // built, and a reader must not be handed one that already has.
        return is_available();
    }

    [[nodiscard]] ReplicaID id() const { return id_; }

    [[nodiscard]] ReplicaStatus status() const { return status_; }

    [[nodiscard]] bool is_completed() const {
        return status_ == ReplicaStatus::COMPLETE;
    }

    [[nodiscard]] static bool fn_is_completed(const Replica& replica) {
        return replica.is_completed();
    }

    // Whether a reader may use this replica now: its write finished and its
    // buffer is still reachable. A segment that went away, or one restored from
    // a snapshot and not mounted again, makes its buffers unavailable, so this
    // needs no list of which segments those are.
    [[nodiscard]] bool is_readable() const {
        return is_completed() && is_available();
    }

    [[nodiscard]] bool is_processing() const {
        return status_ == ReplicaStatus::PROCESSING;
    }

    [[nodiscard]] static bool fn_is_processing(const Replica& replica) {
        return replica.is_processing();
    }

    [[nodiscard]] bool is_busy() const noexcept { return get_refcnt() > 0; }

    [[nodiscard]] static bool fn_is_busy(const Replica& replica) {
        return replica.is_busy();
    }

    [[nodiscard]] ReplicaType type() const {
        return std::visit(ReplicaTypeVisitor{}, data_);
    }

    [[nodiscard]] bool is_memory_replica() const {
        return std::holds_alternative<MemoryReplicaData>(data_);
    }

    [[nodiscard]] static bool fn_is_memory_replica(const Replica& replica) {
        return replica.is_memory_replica();
    }

    [[nodiscard]] bool is_live_memory_replica() const {
        return is_memory_replica() && status_ != ReplicaStatus::REMOVED &&
               status_ != ReplicaStatus::FAILED;
    }

    [[nodiscard]] bool is_nof_replica() const {
        return std::holds_alternative<NoFReplicaData>(data_);
    }

    [[nodiscard]] static bool fn_is_nof_replica(const Replica& replica) {
        return replica.is_nof_replica();
    }

    [[nodiscard]] bool is_disk_replica() const {
        return std::holds_alternative<std::unique_ptr<DiskReplicaData>>(data_);
    }

    [[nodiscard]] static bool fn_is_disk_replica(const Replica& replica) {
        return replica.is_disk_replica();
    }

    [[nodiscard]] bool is_local_disk_replica() const {
        return std::holds_alternative<std::unique_ptr<LocalDiskReplicaData>>(
            data_);
    }

    [[nodiscard]] static bool fn_is_local_disk_replica(const Replica& replica) {
        return replica.is_local_disk_replica();
    }

    [[nodiscard]] bool is_shared_kv_replica() const {
        return std::holds_alternative<std::unique_ptr<SharedKvReplicaData>>(
            data_);
    }

    [[nodiscard]] const SharedKvDescriptor& get_shared_kv_descriptor() const {
        return std::get<std::unique_ptr<SharedKvReplicaData>>(data_)
            ->descriptor;
    }

    [[nodiscard]] bool is_dfs_replica() const {
        return std::holds_alternative<std::unique_ptr<DfsReplicaData>>(data_);
    }

    [[nodiscard]] static bool fn_is_dfs_replica(const Replica& replica) {
        return replica.is_dfs_replica();
    }

    [[nodiscard]] const DistributedFSDescriptor& get_dfs_descriptor() const {
        return DfsData(data_).descriptor;
    }

    [[nodiscard]] DistributedFSDescriptor& get_dfs_descriptor() {
        return DfsData(data_).descriptor;
    }

    [[nodiscard]] bool has_invalid_mem_handle() const {
        if (is_memory_replica()) {
            const auto& mem_data = std::get<MemoryReplicaData>(data_);
            return !mem_data.buffer->isAllocatorValid();
        }
        return false;  // DiskReplicaData does not have handles
    }

    bool replace_memory_buffer(std::unique_ptr<AllocatedBuffer> buffer) {
        if (!buffer || !is_memory_replica()) {
            return false;
        }
        auto& memory = std::get<MemoryReplicaData>(data_);
        if (!memory.buffer) {
            return false;
        }
        // The imported buffer carries the protocol its segment was remounted
        // with, which is the one readers must use from now on.
        memory.buffer = std::move(buffer);
        return true;
    }

    [[nodiscard]] bool has_invalid_nof_handle() const {
        if (is_nof_replica()) {
            const auto& nof_data = std::get<NoFReplicaData>(data_);
            return !nof_data.buffer->isAllocatorValid();
        }
        return false;
    }

    // Whether the allocator behind this replica is gone, which makes the
    // replica unusable rather than unreadable for now: a segment that is merely
    // unavailable keeps its allocator, so the object holding the replica is
    // still a real object.
    [[nodiscard]] bool has_dead_handle() const {
        return has_invalid_mem_handle() || has_invalid_nof_handle();
    }

    // Classify the exact registration bound to this replica, not a snapshot
    // of client IDs: a concurrent registration must not look stale, and a
    // replacement with the same UUID must not keep an old incarnation alive.
    // Missing ownership is stale; SUSPECTED owners still retain resources.
    // Read atomic state without taking a transition guard under metadata locks.
    // OFFLINE is terminal, so a stale decision cannot race with recovery.
    [[nodiscard]] bool has_stale_local_disk_client() const noexcept {
        const auto* local = LocalDiskDataPtr();
        return local && (!local->Session() ||
                         !local->Session()->ShouldRetainResources());
    }
    [[nodiscard]] bool has_unmounted_local_disk_mount() const noexcept {
        const auto* local = LocalDiskDataPtr();
        return local && local->mount &&
               !local->mount->valid.load(std::memory_order_acquire);
    }
    [[nodiscard]] bool has_invalid_local_disk_handle() const noexcept {
        return has_unmounted_local_disk_mount() ||
               has_stale_local_disk_client();
    }
    [[nodiscard]] bool has_local_disk_mount() const noexcept {
        const auto* local = LocalDiskDataPtr();
        return local && local->mount != nullptr;
    }

    /**
     * @brief Get the client_id for local_disk replicas.
     * @return The client_id if this is a local_disk replica, std::nullopt
     * otherwise.
     */
    [[nodiscard]] std::optional<UUID> get_local_disk_client_id() const {
        if (is_local_disk_replica()) {
            return LocalDiskData(data_).client_id;
        }
        return std::nullopt;
    }

    // Memory replicas get their session only through the segment lifetime.
    void bindLocalDiskSession(ClientSessionSharedPtr session) {
        if (is_local_disk_replica()) {
            LocalDiskData(data_).owner_session = std::move(session);
        }
    }

    void BindLocalDiskMount(std::shared_ptr<LocalDiskMountState> mount,
                            bool account_usage = false) {
        auto* local = LocalDiskDataPtr();
        if (!local || local->usage_accounted.load(std::memory_order_relaxed))
            return;
        if (mount && mount->owner_session) local->owner_session.reset();
        local->mount = std::move(mount);
        if (account_usage && local->mount &&
            !local->usage_accounted.exchange(true, std::memory_order_relaxed) &&
            local->object_size > 0) {
            local->mount->used_bytes.fetch_add(
                static_cast<int64_t>(local->object_size),
                std::memory_order_relaxed);
        }
    }

    void release_local_disk_usage() const noexcept {
        if (const auto* local = LocalDiskDataPtr()) local->ReleaseUsage();
    }

    void update_local_disk_metadata(const std::string& endpoint,
                                    uint64_t new_size) {
        auto* local = LocalDiskDataPtr();
        if (!local) return;
        if (const uint64_t old_size = local->object_size;
            new_size != old_size) {
            if (local->mount &&
                local->usage_accounted.load(std::memory_order_relaxed)) {
                local->mount->used_bytes.fetch_add(
                    static_cast<int64_t>(new_size) -
                        static_cast<int64_t>(old_size),
                    std::memory_order_relaxed);
            }
            auto& metrics = MasterMetricManager::instance();
            if (new_size > old_size) {
                metrics.inc_allocated_file_size(new_size - old_size);
            } else {
                metrics.dec_allocated_file_size(old_size - new_size);
            }
            local->object_size = new_size;
        }
        local->transport_endpoint = endpoint;
    }

    [[nodiscard]] const ClientSessionSharedPtr& getClientSession()
        const noexcept {
        static const ClientSessionSharedPtr kNoSession;
        if (const auto* data = std::get_if<MemoryReplicaData>(&data_)) {
            return data->buffer ? data->buffer->getClientSession() : kNoSession;
        }
        if (const auto* local = LocalDiskDataPtr()) {
            return local->Session();
        }
        return kNoSession;
    }

    [[nodiscard]] bool isAffiliatedWith(
        const ClientSessionSharedPtr& owner_session) const noexcept {
        return owner_session != nullptr && getClientSession() == owner_session;
    }

    [[nodiscard]] size_t get_memory_buffer_size() const {
        if (is_memory_replica()) {
            const auto& mem_data = std::get<MemoryReplicaData>(data_);
            return mem_data.buffer->size();
        } else {
            LOG(ERROR) << "Invalid replica type: " << type();
            return 0;
        }
    }

    [[nodiscard]] std::vector<std::optional<std::string>> get_segment_names()
        const;

    void mark_complete() {
        if (status_ == ReplicaStatus::PROCESSING) {
            status_ = ReplicaStatus::COMPLETE;
        } else if (status_ == ReplicaStatus::COMPLETE) {
            LOG(WARNING) << "Replica already marked as complete";
        } else {
            LOG(ERROR) << "Invalid replica status: " << status_;
        }
    }

    void mark_processing() {
        if (status_ == ReplicaStatus::COMPLETE) {
            status_ = ReplicaStatus::PROCESSING;
        } else {
            LOG(ERROR) << "Cannot mark_processing from status: " << status_;
        }
    }

    void mark_removed() {
        if (status_ == ReplicaStatus::COMPLETE ||
            status_ == ReplicaStatus::PROCESSING) {
            status_ = ReplicaStatus::REMOVED;
        } else if (status_ == ReplicaStatus::REMOVED) {
            LOG(WARNING) << "Replica already marked as removed";
        } else {
            LOG(ERROR) << "Cannot mark_removed from status: " << status_;
        }
    }

    void cancel_remove() {
        if (status_ == ReplicaStatus::REMOVED) {
            status_ = ReplicaStatus::COMPLETE;
        } else {
            LOG(ERROR) << "Cannot cancel_remove from status: " << status_;
        }
    }

    [[nodiscard]] ReplicaPin Pin() {
        auto* state = GetOrCreatePinState();
        state->AcquirePin();
        return ReplicaPin(state, id_);
    }

    [[nodiscard]] uint32_t get_refcnt() const noexcept {
        const auto* state = pin_state_.load(std::memory_order_acquire);
        return state != nullptr ? state->PinCount() : 0;
    }

    friend std::ostream& operator<<(std::ostream& os, const Replica& replica);

    struct ReplicaTypeVisitor {
        ReplicaType operator()(const MemoryReplicaData&) const {
            return ReplicaType::MEMORY;
        }
        ReplicaType operator()(const NoFReplicaData&) const {
            return ReplicaType::NOF_SSD;
        }
        ReplicaType operator()(const std::unique_ptr<DiskReplicaData>&) const {
            return ReplicaType::DISK;
        }
        ReplicaType operator()(
            const std::unique_ptr<LocalDiskReplicaData>&) const {
            return ReplicaType::LOCAL_DISK;
        }
        ReplicaType operator()(
            const std::unique_ptr<SharedKvReplicaData>&) const {
            return ReplicaType::SHARED_NVME_KV;
        }
        ReplicaType operator()(const std::unique_ptr<DfsReplicaData>&) const {
            return ReplicaType::DFS;
        }
    };

    struct Descriptor {
        ReplicaID id{0};
        std::variant<MemoryDescriptor, NoFDescriptor, DiskDescriptor,
                     LocalDiskDescriptor, DistributedFSDescriptor,
                     SharedKvDescriptor>
            descriptor_variant;
        ReplicaStatus status;
        YLT_REFL(Descriptor, id, descriptor_variant, status);

        // Helper functions
        bool is_memory_replica() noexcept {
            return std::holds_alternative<MemoryDescriptor>(descriptor_variant);
        }

        bool is_memory_replica() const noexcept {
            return std::holds_alternative<MemoryDescriptor>(descriptor_variant);
        }

        bool is_nof_replica() noexcept {
            return std::holds_alternative<NoFDescriptor>(descriptor_variant);
        }

        bool is_nof_replica() const noexcept {
            return std::holds_alternative<NoFDescriptor>(descriptor_variant);
        }

        bool is_disk_replica() noexcept {
            return std::holds_alternative<DiskDescriptor>(descriptor_variant);
        }

        bool is_disk_replica() const noexcept {
            return std::holds_alternative<DiskDescriptor>(descriptor_variant);
        }

        bool is_local_disk_replica() noexcept {
            return std::holds_alternative<LocalDiskDescriptor>(
                descriptor_variant);
        }

        bool is_local_disk_replica() const noexcept {
            return std::holds_alternative<LocalDiskDescriptor>(
                descriptor_variant);
        }

        bool is_dfs_replica() noexcept {
            return std::holds_alternative<DistributedFSDescriptor>(
                descriptor_variant);
        }

        bool is_dfs_replica() const noexcept {
            return std::holds_alternative<DistributedFSDescriptor>(
                descriptor_variant);
        }

        bool is_shared_kv_replica() const noexcept {
            return std::holds_alternative<SharedKvDescriptor>(
                descriptor_variant);
        }

        MemoryDescriptor& get_memory_descriptor() {
            if (auto* desc =
                    std::get_if<MemoryDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected MemoryDescriptor");
        }

        NoFDescriptor& get_nof_descriptor() {
            if (auto* desc = std::get_if<NoFDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected NoFDescriptor");
        }

        DiskDescriptor& get_disk_descriptor() {
            if (auto* desc = std::get_if<DiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DiskDescriptor");
        }

        LocalDiskDescriptor& get_local_disk_descriptor() {
            if (auto* desc =
                    std::get_if<LocalDiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected LocalDiskDescriptor");
        }

        DistributedFSDescriptor& get_dfs_descriptor() {
            if (auto* desc =
                    std::get_if<DistributedFSDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DistributedFSDescriptor");
        }

        SharedKvDescriptor& get_shared_kv_descriptor() {
            return std::get<SharedKvDescriptor>(descriptor_variant);
        }

        const MemoryDescriptor& get_memory_descriptor() const {
            if (auto* desc =
                    std::get_if<MemoryDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected MemoryDescriptor");
        }

        const NoFDescriptor& get_nof_descriptor() const {
            if (auto* desc = std::get_if<NoFDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected NoFDescriptor");
        }

        const DiskDescriptor& get_disk_descriptor() const {
            if (auto* desc = std::get_if<DiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DiskDescriptor");
        }

        const LocalDiskDescriptor& get_local_disk_descriptor() const {
            if (auto* desc =
                    std::get_if<LocalDiskDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected LocalDiskDescriptor");
        }

        const DistributedFSDescriptor& get_dfs_descriptor() const {
            if (auto* desc =
                    std::get_if<DistributedFSDescriptor>(&descriptor_variant)) {
                return *desc;
            }
            throw std::runtime_error("Expected DistributedFSDescriptor");
        }

        const SharedKvDescriptor& get_shared_kv_descriptor() const {
            return std::get<SharedKvDescriptor>(descriptor_variant);
        }
    };

   private:
    // A memory or NoF replica keeps its buffer inline: one pointer, and the
    // case every read goes through. The other kinds are rare and live behind a
    // pointer so they do not size the variant (Disk 40 B, LocalDisk 96 B,
    // DFS 64 B) for the replicas that never use them.
    using Data = std::variant<
        MemoryReplicaData, NoFReplicaData, std::unique_ptr<DiskReplicaData>,
        std::unique_ptr<LocalDiskReplicaData>, std::unique_ptr<DfsReplicaData>,
        std::unique_ptr<SharedKvReplicaData>>;

    static Data MakeBufferedData(std::unique_ptr<AllocatedBuffer> buffer,
                                 ReplicaType replica_type) {
        if (replica_type == ReplicaType::MEMORY) {
            return MemoryReplicaData{std::move(buffer)};
        }
        if (replica_type == ReplicaType::NOF_SSD) {
            return NoFReplicaData{std::move(buffer)};
        }
        LOG(ERROR) << "Invalid buffered replica type: " << replica_type;
        return MemoryReplicaData{nullptr};
    }

    // The out-of-line kinds. The pointer is never null for the kind the
    // variant holds.
    static const DiskReplicaData& DiskData(const Data& data) {
        return *std::get<std::unique_ptr<DiskReplicaData>>(data);
    }
    static DiskReplicaData& DiskData(Data& data) {
        return *std::get<std::unique_ptr<DiskReplicaData>>(data);
    }
    static const LocalDiskReplicaData& LocalDiskData(const Data& data) {
        return *std::get<std::unique_ptr<LocalDiskReplicaData>>(data);
    }
    static LocalDiskReplicaData& LocalDiskData(Data& data) {
        return *std::get<std::unique_ptr<LocalDiskReplicaData>>(data);
    }
    [[nodiscard]] const LocalDiskReplicaData* LocalDiskDataPtr()
        const noexcept {
        const auto* replica_ptr =
            std::get_if<std::unique_ptr<LocalDiskReplicaData>>(&data_);
        return replica_ptr ? replica_ptr->get() : nullptr;
    }
    [[nodiscard]] LocalDiskReplicaData* LocalDiskDataPtr() noexcept {
        auto* replica_ptr =
            std::get_if<std::unique_ptr<LocalDiskReplicaData>>(&data_);
        return replica_ptr ? replica_ptr->get() : nullptr;
    }
    static const DfsReplicaData& DfsData(const Data& data) {
        return *std::get<std::unique_ptr<DfsReplicaData>>(data);
    }
    static DfsReplicaData& DfsData(Data& data) {
        return *std::get<std::unique_ptr<DfsReplicaData>>(data);
    }

    // Restore-only constructors preserve IDs without consuming next_id_.
    Replica(ReplicaID id, std::unique_ptr<AllocatedBuffer> buffer,
            ReplicaStatus status)
        : id_(id),
          data_(MemoryReplicaData{std::move(buffer)}),
          status_(status) {}

    Replica(ReplicaID id, std::unique_ptr<AllocatedBuffer> buffer,
            ReplicaStatus status, ReplicaType replica_type)
        : id_(id),
          data_(MakeBufferedData(std::move(buffer), replica_type)),
          status_(status) {}

    Replica(ReplicaID id, std::string file_path, uint64_t object_size,
            ReplicaStatus status)
        : id_(id),
          data_(std::make_unique<DiskReplicaData>(
              DiskReplicaData{std::move(file_path), object_size})),
          status_(status) {
        MasterMetricManager::instance().inc_allocated_file_size(object_size);
    }

    Replica(ReplicaID id, UUID client_id, uint64_t object_size,
            std::string transport_endpoint, ReplicaStatus status,
            ClientSessionSharedPtr owner_session = nullptr,
            std::shared_ptr<LocalDiskMountState> mount = nullptr,
            bool usage_accounted = false)
        : id_(id),
          data_(std::make_unique<LocalDiskReplicaData>(
              client_id, object_size, std::move(transport_endpoint),
              std::move(owner_session), std::move(mount), usage_accounted)),
          status_(status) {
        MasterMetricManager::instance().inc_allocated_file_size(object_size);
    }

    Replica(ReplicaID id, DistributedFSDescriptor descriptor,
            ReplicaStatus status)
        : id_(id),
          data_(std::make_unique<DfsReplicaData>(
              DfsReplicaData{std::move(descriptor)})),
          status_(status) {}

    detail::ReplicaPinState* GetOrCreatePinState() const {
        if (auto* state = pin_state_.load(std::memory_order_acquire);
            state != nullptr) {
            return state;
        }
        auto* fresh = new detail::ReplicaPinState();
        detail::ReplicaPinState* expected = nullptr;
        if (pin_state_.compare_exchange_strong(expected, fresh,
                                               std::memory_order_acq_rel,
                                               std::memory_order_acquire)) {
            return fresh;
        }
        delete fresh;
        return expected;
    }

    // Process-wide and monotonic. Standby restores bump it past the max
    // restored id and never roll back: a failed restore keeps the counter
    // advanced so ids are never reused.
    inline static std::atomic<ReplicaID> next_id_{1};

    ReplicaID id_;
    Data data_;
    ReplicaStatus status_{ReplicaStatus::UNDEFINED};

    friend class MasterService;  // Standby restore advances next_id_
    mutable std::atomic<detail::ReplicaPinState*> pin_state_{nullptr};
};

inline Replica::Descriptor Replica::get_descriptor() const {
    Replica::Descriptor desc;
    desc.id = id_;
    desc.status = status_;

    if (is_memory_replica()) {
        const auto& mem_data = std::get<MemoryReplicaData>(data_);
        auto& mem_desc = desc.get_memory_descriptor();
        if (mem_data.buffer) {
            mem_desc.buffer_descriptor =
                mem_data.buffer->get_descriptor(&mem_desc.locality);
        } else {
            mem_desc.buffer_descriptor.size_ = 0;
            mem_desc.buffer_descriptor.buffer_address_ = 0;
            mem_desc.buffer_descriptor.transport_endpoint_ = "";
            LOG(ERROR) << "Trying to get invalid memory replica descriptor";
        }
    } else if (is_nof_replica()) {
        const auto& nof_data = std::get<NoFReplicaData>(data_);
        NoFDescriptor nof_desc;
        if (nof_data.buffer) {
            nof_desc.buffer_descriptor = nof_data.buffer->get_descriptor();
        } else {
            nof_desc.buffer_descriptor.size_ = 0;
            nof_desc.buffer_descriptor.buffer_address_ = 0;
            nof_desc.buffer_descriptor.transport_endpoint_ = "";
            LOG(ERROR) << "Trying to get invalid nof replica descriptor";
        }
        desc.descriptor_variant = std::move(nof_desc);
    } else if (is_disk_replica()) {
        const auto& disk_data = DiskData(data_);
        DiskDescriptor disk_desc;
        disk_desc.file_path = disk_data.file_path;
        disk_desc.object_size = disk_data.object_size;
        desc.descriptor_variant = std::move(disk_desc);
    } else if (is_local_disk_replica()) {
        const auto& disk_data = LocalDiskData(data_);
        LocalDiskDescriptor local_disk_desc;
        local_disk_desc.client_id = disk_data.client_id;
        local_disk_desc.object_size = disk_data.object_size;
        local_disk_desc.transport_endpoint = disk_data.transport_endpoint;
        desc.descriptor_variant = std::move(local_disk_desc);
    } else if (is_dfs_replica()) {
        desc.descriptor_variant = DfsData(data_).descriptor;
    } else if (is_shared_kv_replica()) {
        desc.descriptor_variant = get_shared_kv_descriptor();
    }

    return desc;
}

inline Replica::Descriptor Replica::get_sliced_descriptor(
    uint64_t offset, uint64_t length) const {
    auto desc = get_descriptor();
    DCHECK(desc.is_memory_replica());
    if (desc.is_memory_replica()) {
        auto& buf = desc.get_memory_descriptor().buffer_descriptor;
        DCHECK_LE(offset, buf.size_);
        DCHECK_LE(length, buf.size_ - offset);
        buf.buffer_address_ += offset;
        buf.size_ = length;
    }
    return desc;
}

inline std::optional<std::string> Replica::transport_endpoint() const {
    if (const auto* data = std::get_if<MemoryReplicaData>(&data_)) {
        return data->buffer ? data->buffer->getTransportEndpoint()
                            : std::string();
    }
    if (const auto* data = std::get_if<NoFReplicaData>(&data_)) {
        return data->buffer ? data->buffer->getTransportEndpoint()
                            : std::string();
    }
    if (const auto* local =
            std::get_if<std::unique_ptr<LocalDiskReplicaData>>(&data_)) {
        return (*local)->transport_endpoint;
    }
    return std::nullopt;
}

inline std::vector<std::optional<std::string>> Replica::get_segment_names()
    const {
    if (is_memory_replica()) {
        const auto& mem_data = std::get<MemoryReplicaData>(data_);
        std::vector<std::optional<std::string>> segment_names;
        if (mem_data.buffer && mem_data.buffer->isAllocatorValid()) {
            segment_names.push_back(mem_data.buffer->getSegmentName());
        } else {
            segment_names.push_back(std::nullopt);
        }
        return segment_names;
    } else if (is_nof_replica()) {
        const auto& nof_data = std::get<NoFReplicaData>(data_);
        std::vector<std::optional<std::string>> segment_names;
        if (nof_data.buffer && nof_data.buffer->isAllocatorValid()) {
            segment_names.push_back(nof_data.buffer->getSegmentName());
        } else {
            segment_names.push_back(std::nullopt);
        }
        return segment_names;
    }
    return std::vector<std::optional<std::string>>();
}

inline std::ostream& operator<<(std::ostream& os, const Replica& replica) {
    os << "Replica: { id: " << replica.id_ << ", status: " << replica.status_
       << ", ";

    if (replica.is_memory_replica()) {
        const auto& mem_data = std::get<MemoryReplicaData>(replica.data_);
        os << "type: MEMORY, buffers: [";
        if (mem_data.buffer) {
            os << *mem_data.buffer;
        }
        os << "]";
    } else if (replica.is_nof_replica()) {
        const auto& nof_data = std::get<NoFReplicaData>(replica.data_);
        os << "type: NOF_SSD, buffers: [";
        if (nof_data.buffer) {
            os << *nof_data.buffer;
        }
        os << "]";
    } else if (replica.is_disk_replica()) {
        const auto& disk_data = Replica::DiskData(replica.data_);
        os << "type: DISK, file_path: " << disk_data.file_path
           << ", object_size: " << disk_data.object_size;
    } else if (replica.is_local_disk_replica()) {
        const auto& disk_data = Replica::LocalDiskData(replica.data_);
        os << "type: LOCAL_DISK, client_id: " << disk_data.client_id
           << ", object_size: " << disk_data.object_size
           << ", transport_endpoint: " << disk_data.transport_endpoint;
    } else if (replica.is_dfs_replica()) {
        const auto& dfs_data = Replica::DfsData(replica.data_);
        os << "type: DFS, file_path: " << dfs_data.descriptor.file_path
           << ", offset: " << dfs_data.descriptor.offset
           << ", object_size: " << dfs_data.descriptor.object_size
           << ", aligned_size: " << dfs_data.descriptor.aligned_size
           << ", shard_idx: " << dfs_data.descriptor.shard_idx;
    }

    os << ", refcnt: " << replica.get_refcnt() << " }";
    return os;
}

}  // namespace mooncake
