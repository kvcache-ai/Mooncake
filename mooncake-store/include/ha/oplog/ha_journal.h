#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <async_simple/Future.h>
#include <ylt/util/tl/expected.hpp>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "types.h"

namespace mooncake {

class BatchOpLogPruningWorker;
class OpLogBatchStorage;
class SnapshotObjectStore;

namespace test {
class MasterServiceTestPeer;
}

struct HaJournalConfig {
    bool enabled{false};
    bool multi_tenant{false};
    std::string cluster_id;
    uint32_t max_entries_per_batch{1024};
    size_t max_pending_entries{0};
    size_t max_batch_bytes{0};
    uint32_t batch_linger_ms{0};
    uint32_t max_inflight_uploads{0};
    ViewVersionId view_version{0};
    std::string ha_backend_type;
    std::string ha_backend_connstring;
    uint32_t ha_redis_expected_replicas_per_shard{0};
    bool enable_external_body{false};
    size_t external_body_threshold_bytes{0};
    std::string external_body_object_store_type;
    OpLogBatchEncoding batch_encoding{OpLogBatchEncoding::kJsonV1};
};

// Pure HA OpLog persistence substrate (Layer 0).
//
// Owns the OrderedOpLogWriter, OpLogBatchStorage, HaKvBackend handle, and
// BatchOpLogPruningWorker with zero global state RWLock and zero Observability
// coupling. Construction spawns no background threads; standalone / disabled
// mode is a zero-thread fast-path no-op.
class HaJournal {
   public:
    using DurableCallback = OrderedOpLogWriter::DurableCallback;
    using TerminalCallback = OrderedOpLogWriter::TerminalCallback;
    using WriterFactory = std::function<std::unique_ptr<OrderedOpLogWriter>(
        OrderedOpLogWriterConfig, OrderedOpLogWriter::WriteBatchFn)>;

    // Lightweight RAII reservation bound to the owning HaJournal instance.
    class Reservation {
       public:
        Reservation() = default;
        Reservation(Reservation&& other) noexcept;
        Reservation& operator=(Reservation&& other) noexcept;
        Reservation(const Reservation&) = delete;
        Reservation& operator=(const Reservation&) = delete;
        ~Reservation() = default;

        tl::expected<uint64_t, ErrorCode> Commit(
            OpLogEntry entry, DurableCallback on_durable = nullptr);
        tl::expected<uint64_t, ErrorCode> Commit(
            std::vector<OpLogEntry> entries,
            DurableCallback on_durable = nullptr);

       private:
        friend class HaJournal;
        Reservation(HaJournal* journal, OrderedOpLogWriter::Reservation inner,
                    size_t count) noexcept;

        HaJournal* journal_{nullptr};
        OrderedOpLogWriter::Reservation inner_;
        size_t count_{0};
    };

    explicit HaJournal(HaJournalConfig config,
                       WriterFactory writer_factory = {});
    HaJournal(const HaJournal&) = delete;
    HaJournal& operator=(const HaJournal&) = delete;
    ~HaJournal();

    bool IsEnabled() const noexcept { return config_.enabled; }
    // A writer is installed, possibly awaiting Start() on a private Master.
    bool IsActive() const noexcept {
        return config_.enabled && ordered_oplog_writer_ != nullptr;
    }

    // Prepare fences the producer and installs the writer without starting
    // threads. Call before publishing the journal to concurrent users.
    // - When `backend == nullptr`: builds from config_ (no-op returning OK when
    //   disabled or when cluster_id / ha_backend_connstring is empty).
    // - When `backend != nullptr`: uses the injected backend; requires
    //   config_.enabled == true and single-init (returns
    //   UNAVAILABLE_IN_CURRENT_STATUS if already initialized).
    // Producer-view fencing is enabled whenever config_.view_version > 0.
    ErrorCode Prepare(
        std::shared_ptr<HaKvBackend> backend = nullptr,
        std::shared_ptr<SnapshotObjectStore> external_body_store = nullptr);
    // Idempotent across durable restore repair and normal startup.
    ErrorCode Start();
    // Existing direct journal users prepare and start in one call.
    ErrorCode Initialize(
        std::shared_ptr<HaKvBackend> backend = nullptr,
        std::shared_ptr<SnapshotObjectStore> external_body_store = nullptr);

    // Late binding for MasterServiceSupervisor. Caches the callback if called
    // before Prepare() and applies it once the writer is created.
    void SetTerminalCallback(TerminalCallback callback);

    ErrorCode StartPruning(uint64_t chunk_batch_count,
                           uint64_t max_batches_per_second);

    // Signal both workers without joining. When `graceful_drain` is false,
    // closes OrderedOpLogWriter admission and wakes pending durability waiters
    // immediately. When `graceful_drain` is true, stops pruning immediately
    // while keeping a healthy writer accepting admitted RPCs (aborting retry
    // waits on retryable errors).
    void RequestStop(bool graceful_drain = false);
    // Stage-2 shutdown (blocking, idempotent): joins the pruning worker (if
    // running) and stops OrderedOpLogWriter, failing pending AwaitDurable
    // waiters and draining in-flight durable callbacks.
    void Stop();

    tl::expected<Reservation, ErrorCode> Reserve(size_t count = 1);
    tl::expected<uint64_t, ErrorCode> Append(
        OpLogEntry entry, DurableCallback on_durable = nullptr);

    // Returns a durability future for `sequence_id`.
    // - Standalone (!enabled): immediately-ready OK future.
    // - Enabled without active writer: fail-closed INTERNAL_ERROR future.
    async_simple::Future<ErrorCode> AwaitDurable(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::milliseconds::max());

   private:
    friend class test::MasterServiceTestPeer;

    void SetWriterFactory(WriterFactory factory);
    OpLogBatchStorage* storage() noexcept { return batch_oplog_storage_.get(); }
    const OpLogBatchStorage* storage() const noexcept {
        return batch_oplog_storage_.get();
    }
    OrderedOpLogWriter* writer() noexcept {
        return ordered_oplog_writer_.get();
    }
    const OrderedOpLogWriter* writer() const noexcept {
        return ordered_oplog_writer_.get();
    }

    tl::expected<std::string, ErrorCode> ResolveTenant(
        const std::string& tenant_id) const;

    HaJournalConfig config_;
    WriterFactory writer_factory_;
    TerminalCallback terminal_callback_;
    // Declared in dependency order so reverse destruction tears down
    // pruning_worker_ -> ordered_oplog_writer_ -> batch_oplog_storage_ ->
    // external_body_store_ -> kv_backend_.
    std::shared_ptr<HaKvBackend> kv_backend_;
    std::shared_ptr<SnapshotObjectStore> external_body_store_;
    std::unique_ptr<OpLogBatchStorage> batch_oplog_storage_;
    std::unique_ptr<OrderedOpLogWriter> ordered_oplog_writer_;
    std::unique_ptr<BatchOpLogPruningWorker> pruning_worker_;
    // Leaf lock serializing pruning worker publication with asynchronous stop
    // requests. Never held across worker->Stop() join or blocking I/O.
    // The stop latch is monotonic for this journal instance.
    std::mutex pruning_mutex_;
    bool pruning_stop_requested_{false};
};

}  // namespace mooncake
