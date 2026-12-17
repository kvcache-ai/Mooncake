#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "ha/oplog/oplog_batch_storage.h"
#include "ha/standby_metadata_store.h"
#include "metadata_store.h"
#include "types.h"

namespace mooncake {

inline constexpr size_t kDefaultBatchOpLogPromotionChunkObjects = 1'000'000;

struct BatchOpLogPromotionHandoff {
    std::unique_ptr<StandbyMetadataStore> metadata_store;
    std::vector<StandbySegmentInfo> segments;
    DurablePrefix applied_cursor;
    ViewVersionId producer_view_version{0};
    ReplicaID max_replica_id{0};
};

namespace ha {

/**
 * Unified context detached from standby at promotion time.
 * Always transfers ownership of StandbyMetadataStore (objects + segments +
 * weight/object-storage state) for both batch-OpLog and non-snapshot modes.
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
    ReplicaID max_replica_id{0};
    bool is_batch_oplog{false};

    bool HasObjectReplicaState() const {
        return metadata_store && metadata_store->HasObjectReplicaState();
    }

    std::vector<StandbySegmentInfo> Segments() const {
        return metadata_store ? metadata_store->GetAllSegments()
                              : std::vector<StandbySegmentInfo>{};
    }
};

}  // namespace ha
}  // namespace mooncake
