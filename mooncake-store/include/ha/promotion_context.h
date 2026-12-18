#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>

#include "ha/oplog/oplog_batch_types.h"
#include "ha/standby_metadata_store.h"
#include "types.h"

namespace mooncake {

inline constexpr size_t kDefaultBatchOpLogPromotionChunkObjects = 1'000'000;

namespace ha {

enum class PromotionRestoreMode : uint8_t {
    kBoundedFailFast,
    kTolerantRepair,
};

/**
 * Unified context detached from standby at promotion time.
 * Always transfers ownership of StandbyMetadataStore (objects + segments +
 * weight/object-storage state) for both snapshot and non-snapshot OpLog modes.
 */
struct PromotionContext {
    PromotionContext() = default;
    PromotionContext(PromotionContext&&) = default;
    PromotionContext& operator=(PromotionContext&&) = default;
    PromotionContext(const PromotionContext&) = delete;
    PromotionContext& operator=(const PromotionContext&) = delete;

    std::unique_ptr<StandbyMetadataStore> metadata_store;
    uint64_t applied_seq_id{0};
    DurablePrefix applied_cursor;
    ViewVersionId producer_view_version{0};
    std::optional<ReplicaID> max_replica_id;

    bool HasObjectReplicaState() const {
        return metadata_store && metadata_store->HasObjectReplicaState();
    }
};

}  // namespace ha
}  // namespace mooncake
