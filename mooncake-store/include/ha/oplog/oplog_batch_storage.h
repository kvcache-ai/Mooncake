#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

class SnapshotObjectStore;

class OpLogBatchStorage {
   public:
    // Optional `external_body_store` enables reading and pruning external
    // batch bodies ("MCOP"). When `external_body_threshold_bytes` is also set,
    // writes whose encoded batch size is >= `*external_body_threshold_bytes`
    // are offloaded to `external_body_store` while storing only a compact
    // ~104 B pointer ("MCOP") inside `backend`.
    // `external_body_store` must outlive this OpLogBatchStorage instance.
    OpLogBatchStorage(
        std::string cluster_id, HaKvBackend& backend,
        SnapshotObjectStore* external_body_store = nullptr,
        std::optional<size_t> external_body_threshold_bytes = std::nullopt);

    ErrorCode InitDurablePrefix(DurablePrefix& prefix);
    ErrorCode ClaimProducerView(ViewVersionId producer_view_version);
    ErrorCode ValidateProducerView(ViewVersionId producer_view_version) const;
    ErrorCode ReadProducerView(ViewVersionId& producer_view_version) const;
    ErrorCode ReadCompactionFloor(uint64_t& floor) const;
    ErrorCode ReadDurablePrefix(DurablePrefix& prefix);
    ErrorCode WriteBatchAndAdvancePrefix(const OpLogBatchRecord& batch,
                                         const DurablePrefix& expected_prefix);
    ErrorCode WriteBatchAndAdvancePrefix(const OpLogBatchRecord& batch,
                                         const DurablePrefix& expected_prefix,
                                         ViewVersionId producer_view_version);
    ErrorCode ReadBatch(uint64_t batch_id, OpLogBatchRecord& batch);
    ErrorCode ReadBatchesAfter(uint64_t after_batch_id, size_t limit,
                               std::vector<OpLogBatchRecord>& batches,
                               bool serializable = false);
    ErrorCode FindOldestBatchId(std::optional<uint64_t>& batch_id);
    // Delete an inclusive bounded range of batch IDs from this cluster only.
    // Caller must first publish a reader-visible floor covering the range.
    // When external_body_store is configured, external body objects are deleted
    // before the KV pointer keys so partial failures remain retryable without
    // leaking external objects.
    ErrorCode DeleteBatchesInRange(uint64_t first_id, uint64_t last_id);

   private:
    bool IsValidClusterId() const;
    ErrorCode WriteBatchAndAdvancePrefixImpl(
        const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
        const ViewVersionId* producer_view_version);
    ErrorCode DecodeStoredRecord(std::string_view raw_value,
                                 uint64_t expected_batch_id,
                                 OpLogBatchRecord& batch) const;
    ErrorCode RejectLegacyLayout() const;
    ErrorCode ValidateDurablePrefixAtStartup(const DurablePrefix& prefix);

    std::string cluster_id_;
    HaKvBackend& backend_;
    SnapshotObjectStore* external_body_store_{nullptr};
    std::optional<size_t> external_body_threshold_bytes_;
    bool cluster_id_valid_{false};
};

}  // namespace mooncake
