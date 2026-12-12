#pragma once

#include <string>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

struct KvcsDeleteBatch {
    std::string intent_key;
    std::vector<std::string> storage_keys;
};

class OpLogBatchStorage {
   public:
    OpLogBatchStorage(std::string cluster_id, HaKvBackend& backend);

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
                               std::vector<OpLogBatchRecord>& batches);
    // Idempotently delete records with id <= batch_id in this cluster only.
    // Caller must first publish a reader-visible compaction floor covering
    // this cutoff. Does not choose/validate the cutoff or retry backend errors.
    ErrorCode DeleteBatchesThrough(uint64_t batch_id);
    ErrorCode ReadKvcsDeletes(size_t limit,
                              std::vector<KvcsDeleteBatch>& deletes);
    ErrorCode CompleteKvcsDelete(std::string_view intent_key);

   private:
    bool IsValidClusterId() const;
    ErrorCode WriteBatchAndAdvancePrefixImpl(
        const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
        const ViewVersionId* producer_view_version);
    ErrorCode RejectLegacyLayout() const;
    ErrorCode ValidateDurablePrefixAtStartup(const DurablePrefix& prefix);

    std::string cluster_id_;
    HaKvBackend& backend_;
    bool cluster_id_valid_{false};
};

}  // namespace mooncake
