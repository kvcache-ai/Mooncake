#pragma once

#include <atomic>
#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

enum class NamespaceInitDisposition {
    kInitializedFresh,
    kValidatedExisting,
    kRetryableFailure,
    kResetRequired,
    kResetFailed,
};

struct NamespaceInitResult {
    NamespaceInitDisposition disposition;
    ErrorCode error;
};

class OpLogBatchStorage {
   public:
    OpLogBatchStorage(std::string cluster_id, HaKvBackend& backend);

    // Standby-only destructive recovery. Producers must use InitDurablePrefix
    // or ClaimProducerView, which never reset or adopt a new incarnation.
    NamespaceInitResult EnsureNamespaceReady(
        const std::function<bool()>& cancelled = {});
    ErrorCode ValidateNamespaceIncarnation() const;
    // Bounded, read-only controls check for polling and promotion.
    ErrorCode ValidateNamespaceControls() const;
    bool cold_start_required() const { return cold_start_required_.load(); }
    ErrorCode BindNamespaceMarker(const std::string& marker);
    const std::string& namespace_marker() const { return namespace_marker_; }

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
    ErrorCode DeleteBatchesInRange(uint64_t first_id, uint64_t last_id);

   private:
    bool IsValidClusterId() const;
    ErrorCode WriteBatchAndAdvancePrefixImpl(
        const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
        const ViewVersionId* producer_view_version);
    ErrorCode RejectLegacyLayout() const;
    ErrorCode ValidateDurablePrefixAtStartup(const DurablePrefix& prefix);
    NamespaceInitResult ValidateNamespaceState(
        NamespaceMarkerCompare& marker, DurablePrefix* prefix = nullptr,
        bool validate_history = true,
        NamespaceResetCompare* reset = nullptr,
        const std::function<bool()>& cancelled = {}) const;
    ErrorCode CaptureNamespaceIncarnation();
    void AddNamespaceCompares(KvTxn& txn) const;

    std::string cluster_id_;
    HaKvBackend& backend_;
    bool cluster_id_valid_{false};
    std::string namespace_marker_;
    mutable std::atomic<bool> cold_start_required_{false};
};

}  // namespace mooncake
