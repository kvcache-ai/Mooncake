#pragma once

#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/noncopyable.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_committer.h"
#include "ha/oplog/oplog_batch_types.h"
#include "types.h"

namespace mooncake {

class SnapshotObjectStore;
class ThreadPool;

class OpLogBatchStorage : private NonMovable {
   public:
    // RAII streaming scanner over OpLog batches in strictly ascending batch_id
    // order. When external batch pointers ("MCOP") are encountered, bounded
    // concurrent download/decode tasks overlap transparently with Next().
    // Destroying the stream early cancels pending prefetch and drains any
    // in-flight tasks.
    // Precondition: the owning OpLogBatchStorage must outlive the BatchStream.
    class BatchStream : private NonCopyable {
       public:
        ~BatchStream();
        BatchStream(BatchStream&&) noexcept;
        BatchStream& operator=(BatchStream&&) noexcept;

        std::optional<OpLogBatchRecord> Next();
        ErrorCode status() const noexcept;
        size_t fetched_count() const noexcept;

       private:
        friend class OpLogBatchStorage;
        struct Impl;
        explicit BatchStream(std::unique_ptr<Impl> impl) noexcept;

        std::unique_ptr<Impl> impl_;
    };

    // Pure KV storage (no external batch body store).
    OpLogBatchStorage(
        std::string cluster_id, HaKvBackend& backend,
        OpLogBatchEncoding batch_encoding = OpLogBatchEncoding::kJsonV1);

    // KV storage backed by `external_body_store` for reading/pruning external
    // batch bodies ("MCOP"). When `external_body_threshold_bytes` is also set,
    // writes whose encoded batch size is >= `*external_body_threshold_bytes`
    // are offloaded to `external_body_store` while storing only a compact
    // ~104 B pointer ("MCOP") inside `backend`.
    // `external_body_store` must outlive this OpLogBatchStorage instance.
    OpLogBatchStorage(
        std::string cluster_id, HaKvBackend& backend,
        SnapshotObjectStore& external_body_store,
        std::optional<size_t> external_body_threshold_bytes = std::nullopt,
        OpLogBatchEncoding batch_encoding = OpLogBatchEncoding::kJsonV1);
    ~OpLogBatchStorage();

    ErrorCode InitDurablePrefix(DurablePrefix& prefix);
    ErrorCode ClaimProducerView(ViewVersionId producer_view_version);
    ErrorCode ValidateProducerView(ViewVersionId producer_view_version) const;
    ErrorCode ReadProducerView(ViewVersionId& producer_view_version) const;
    ErrorCode ReadCompactionFloor(uint64_t& floor) const;
    ErrorCode ReadDurablePrefix(DurablePrefix& prefix);
    ErrorCode WriteBatchAndAdvancePrefix(
        const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
        std::optional<ViewVersionId> producer_view_version = std::nullopt);

    // Stage 1 of the two-stage pipelined write API (stateless, thread-safe):
    // encodes `batch` and, when external offload applies, uploads the immutable
    // body object without touching the KV backend. Returns an RAII
    // OpLogBatchWriteTxn whose Commit() atomically commits in strict batch_id
    // order and whose destructor automatically cleans up any uncommitted
    // external body safely.
    tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode>
    PrepareWriteTxn(
        const OpLogBatchRecord& batch,
        std::optional<ViewVersionId> producer_view_version = std::nullopt);

    ErrorCode ReadBatch(uint64_t batch_id, OpLogBatchRecord& batch);
    ErrorCode ReadBatchesAfter(uint64_t after_batch_id, size_t limit,
                               std::vector<OpLogBatchRecord>& batches,
                               bool serializable = false);
    BatchStream ScanBatchesAfter(uint64_t after_batch_id, size_t limit = 0,
                                 bool serializable = false);
    ErrorCode FindOldestBatchId(std::optional<uint64_t>& batch_id);
    // Delete an inclusive bounded range of batch IDs from this cluster only.
    // Caller must first publish a reader-visible floor covering the range.
    // When external_body_store is configured, external body objects are deleted
    // before the KV pointer keys so partial failures remain retryable without
    // leaking external objects.
    ErrorCode DeleteBatchesInRange(uint64_t first_id, uint64_t last_id);

   private:
    enum class TxnState {
        kStaged,
        kCommitAmbiguous,
        kCommitted,
        kCleanedUp,
    };

    struct StagedBatch {
        uint64_t batch_id{0};
        uint64_t first_seq{0};
        uint64_t last_seq{0};
        std::string kv_value;
        std::string uploaded_body_key;
    };
    class StorageWriteTxn;

    ThreadPool& EnsureIoPool();

    bool IsValidClusterId() const;
    ErrorCode ValidateBatchAdvance(
        const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
        std::optional<ViewVersionId> producer_view_version) const;
    tl::expected<StagedBatch, ErrorCode> PrepareBatchPayload(
        const OpLogBatchRecord& batch) const;
    ErrorCode CommitPreparedBatch(
        const OpLogBatchRecord& batch, const StagedBatch& staged,
        const DurablePrefix& expected_prefix,
        std::optional<ViewVersionId> producer_view_version, TxnState& state);
    bool CleanupStagedBatch(const StagedBatch& staged,
                            bool check_if_committed = false) const;
    ErrorCode DecodeStoredRecord(std::string_view raw_value,
                                 uint64_t expected_batch_id,
                                 OpLogBatchRecord& batch) const;
    ErrorCode RejectLegacyLayout() const;
    ErrorCode ValidateDurablePrefixAtStartup(const DurablePrefix& prefix);

    std::string cluster_id_;
    HaKvBackend& backend_;
    SnapshotObjectStore* external_body_store_{nullptr};
    std::optional<size_t> external_body_threshold_bytes_;
    OpLogBatchEncoding batch_encoding_{OpLogBatchEncoding::kJsonV1};
    bool cluster_id_valid_{false};
    std::once_flag io_pool_once_;
    std::unique_ptr<ThreadPool> io_pool_;
};

}  // namespace mooncake
