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
#include "ha/oplog/batch_oplog_pruning_worker.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_types.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "types.h"

namespace mooncake {

struct HaJournalConfig {
    bool enabled{false};
    bool multi_tenant{false};
    std::string cluster_id;
    uint32_t max_entries_per_batch{1024};
    ViewVersionId view_version{0};
    std::string ha_backend_type;
    std::string ha_backend_connstring;
    uint32_t ha_redis_expected_replicas_per_shard{0};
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
    using Reservation = OrderedOpLogWriter::Reservation;
    using WriterFactory = std::function<std::unique_ptr<OrderedOpLogWriter>(
        OrderedOpLogWriterConfig, OrderedOpLogWriter::WriteBatchFn)>;

    explicit HaJournal(HaJournalConfig config,
                       WriterFactory writer_factory = {});
    HaJournal(const HaJournal&) = delete;
    HaJournal& operator=(const HaJournal&) = delete;
    ~HaJournal();

    bool IsEnabled() const noexcept { return config_.enabled; }
    bool IsActive() const noexcept {
        return config_.enabled && ordered_oplog_writer_ != nullptr;
    }

    // Initializes the HA KV backend and batch OpLog writer from config when
    // enabled with a non-empty cluster_id and ha_backend_connstring. No-op
    // returning OK when disabled or when connstring is empty.
    ErrorCode InitializeFromConfig();

    // Attaches an explicit HA KV backend, initializes durable prefix and
    // optional producer view fencing, and starts the OrderedOpLogWriter.
    ErrorCode Initialize(std::shared_ptr<HaKvBackend> backend,
                         bool require_fenced_writer);

    void SetTerminalCallback(TerminalCallback callback);

    ErrorCode StartPruningWorker(uint64_t chunk_batch_count,
                                 uint64_t max_batches_per_second);
    void RequestStopPruningWorker();
    void StopPruningWorker();

    void StopWriter();
    // Stage-2 shutdown: stops the pruning worker (if running) and stops the
    // OrderedOpLogWriter, failing pending AwaitDurable/AppendAndWait waiters
    // and draining in-flight durable callbacks. Idempotent.
    void Stop();

    tl::expected<Reservation, ErrorCode> Reserve();
    tl::expected<Reservation, ErrorCode> ReserveBatch(size_t entry_count);

    tl::expected<OpLogEntry, ErrorCode> Append(
        OpLogEntry entry, DurableCallback on_durable = nullptr);
    tl::expected<OpLogEntry, ErrorCode> AppendReserved(
        Reservation&& reservation, OpLogEntry entry,
        DurableCallback on_durable = nullptr);

    tl::expected<uint64_t, ErrorCode> AppendBatch(
        std::vector<OpLogEntry> entries, DurableCallback on_durable = nullptr);
    tl::expected<uint64_t, ErrorCode> AppendReservedBatch(
        Reservation&& reservation, std::vector<OpLogEntry> entries,
        DurableCallback on_durable = nullptr);

    // Atomically appends entries as a single indivisible batch record and waits
    // until durability + callback completion (or timeout / Stop() / terminal
    // writer failure).
    // - Standalone (!enabled): no-op returning 0.
    // - Enabled without an active writer: fail-closed INTERNAL_ERROR.
    // - timeout <= 0ms or max(): unbounded wait (still unblocked by Stop() or
    //   terminal writer failure).
    tl::expected<uint64_t, ErrorCode> AppendAndWait(
        std::vector<OpLogEntry> entries,
        std::chrono::milliseconds timeout = std::chrono::milliseconds::max());

    // Returns a durability future for `sequence_id`. In standalone / inactive
    // mode returns an immediately-ready OK future.
    async_simple::Future<ErrorCode> AwaitDurable(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::milliseconds::max());

    // Pre-Initialize writer factory injection (used by tests).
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

   private:
    tl::expected<std::string, ErrorCode> ResolveTenant(
        const std::string& tenant_id) const;

    HaJournalConfig config_;
    WriterFactory writer_factory_;
    std::shared_ptr<HaKvBackend> kv_backend_;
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
