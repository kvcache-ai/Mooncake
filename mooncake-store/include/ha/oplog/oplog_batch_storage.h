#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

class SnapshotObjectStore;

// Pre-encoded (and optionally pre-uploaded to external object storage) batch
// payload produced in Stage 1 of the OpLog write pipeline. Immutable and safe
// to create concurrently across multiple batches before Stage 2 commits them
// strictly in batch_id order.
struct StagedOpLogBatch {
    uint64_t batch_id{0};
    uint64_t first_seq{0};
    uint64_t last_seq{0};
    std::string kv_value;
    std::string uploaded_body_key;
};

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
    ~OpLogBatchStorage();
    OpLogBatchStorage(const OpLogBatchStorage&) = delete;
    OpLogBatchStorage& operator=(const OpLogBatchStorage&) = delete;
    OpLogBatchStorage(OpLogBatchStorage&&) = delete;
    OpLogBatchStorage& operator=(OpLogBatchStorage&&) = delete;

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
    // Two-stage pipelined write API:
    // 1. PrepareBatchPayload() is stateless and thread-safe: it encodes the
    //    batch and, when external offload applies, uploads the immutable body
    //    object without touching the KV backend.
    // 2. CommitPreparedBatch() atomically commits the staged KV value and
    //    advances durable_prefix in strict batch_id order, cleaning up the
    //    staged external body if this attempt did not win.
    // 3. CleanupStagedBatch() best-effort deletes an uncommitted external body
    //    when a prepared pipeline slot is abandoned before commit.
    tl::expected<StagedOpLogBatch, ErrorCode> PrepareBatchPayload(
        const OpLogBatchRecord& batch) const;
    ErrorCode CommitPreparedBatch(
        const OpLogBatchRecord& batch, const StagedOpLogBatch& staged,
        const DurablePrefix& expected_prefix,
        std::optional<ViewVersionId> producer_view_version = std::nullopt);
    void CleanupStagedBatch(const StagedOpLogBatch& staged,
                            bool check_if_committed = false) const;
    ErrorCode ReadBatch(uint64_t batch_id, OpLogBatchRecord& batch);
    ErrorCode ReadBatchesAfter(uint64_t after_batch_id, size_t limit,
                               std::vector<OpLogBatchRecord>& batches,
                               bool serializable = false);
    // Streams batches strictly in ascending batch_id order, overlapping
    // bounded concurrent external-body download/decode with `consumer`.
    // Returning false from `consumer` stops iteration cleanly and cancels any
    // remaining unfetched batches. `fetched_count` reports the total number of
    // batch KV entries enumerated across scanned pages.
    ErrorCode ForEachBatchAfter(
        uint64_t after_batch_id, size_t limit, bool serializable,
        size_t& fetched_count,
        const std::function<bool(OpLogBatchRecord&&)>& consumer);
    ErrorCode FindOldestBatchId(std::optional<uint64_t>& batch_id);
    // Delete an inclusive bounded range of batch IDs from this cluster only.
    // Caller must first publish a reader-visible floor covering the range.
    // When external_body_store is configured, external body objects are deleted
    // before the KV pointer keys so partial failures remain retryable without
    // leaking external objects.
    ErrorCode DeleteBatchesInRange(uint64_t first_id, uint64_t last_id);

   private:
    class ExternalIoPool;
    ExternalIoPool& EnsureIoPool();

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
    std::unique_ptr<ExternalIoPool> io_pool_;
};

}  // namespace mooncake
