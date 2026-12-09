#include "ha/oplog/ha_journal.h"

#include <async_simple/Promise.h>
#include <glog/logging.h>

#include <cassert>
#include <condition_variable>
#include <utility>

#include "ha/ha_types.h"
#include "ha/kv/ha_kv_backend_factory.h"

namespace mooncake {

namespace {

HaJournal::WriterFactory DefaultWriterFactory() {
    return [](OrderedOpLogWriterConfig writer_config,
              OrderedOpLogWriter::WriteBatchFn write_batch) {
        return std::make_unique<OrderedOpLogWriter>(std::move(writer_config),
                                                    std::move(write_batch));
    };
}

}  // namespace

HaJournal::HaJournal(HaJournalConfig config, WriterFactory writer_factory)
    : config_(std::move(config)),
      writer_factory_(writer_factory ? std::move(writer_factory)
                                     : DefaultWriterFactory()) {}

HaJournal::~HaJournal() { Stop(); }

ErrorCode HaJournal::InitializeFromConfig() {
    if (!config_.enabled || config_.cluster_id.empty()) {
        return ErrorCode::OK;
    }
    if (config_.ha_backend_connstring.empty()) {
        LOG(INFO) << "Skipping automatic batch-record OpLog writer "
                     "initialization; no HA backend connstring configured";
        return ErrorCode::OK;
    }
    auto backend_type = ha::ParseHABackendType(config_.ha_backend_type);
    if (!backend_type.has_value()) {
        LOG(ERROR) << "Failed to create HA batch-record OpLog writer: invalid "
                      "HA backend";
        return ErrorCode::INVALID_PARAMS;
    }
    auto backend = CreateHaKvBackend(ha::HABackendSpec{
        .type = backend_type.value(),
        .connstring = config_.ha_backend_connstring,
        .cluster_namespace = config_.cluster_id,
        .ha_redis_expected_replicas_per_shard =
            config_.ha_redis_expected_replicas_per_shard,
    });
    if (!backend) {
        return backend.error();
    }
    // Direct construction without a leadership session has view_version == 0;
    // supervisor-created services carry a non-zero acquired view.
    return Initialize(std::move(backend.value()),
                      /*require_fenced_writer=*/config_.view_version > 0);
}

ErrorCode HaJournal::Initialize(std::shared_ptr<HaKvBackend> backend,
                                bool require_fenced_writer) {
    if (!backend || !backend->SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (require_fenced_writer && config_.view_version == 0) {
        LOG(ERROR) << "Fenced batch OpLog writer requires a non-zero acquired "
                      "producer view";
        return ErrorCode::INVALID_PARAMS;
    }

    auto storage =
        std::make_unique<OpLogBatchStorage>(config_.cluster_id, *backend);
    DurablePrefix durable_prefix;
    ErrorCode err = storage->InitDurablePrefix(durable_prefix);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (require_fenced_writer) {
        err = storage->ClaimProducerView(config_.view_version);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to claim producer view for batch OpLog "
                       << "writer: " << toString(err);
            return err;
        }
    }

    OrderedOpLogWriterConfig writer_config;
    writer_config.max_entries_per_batch = config_.max_entries_per_batch;
    writer_config.initial_durable_prefix = durable_prefix;
    OpLogBatchStorage* storage_ptr = storage.get();
    const ViewVersionId producer_view_version = config_.view_version;
    OrderedOpLogWriter::WriteBatchFn write_batch =
        [storage_ptr, require_fenced_writer, producer_view_version](
            const OpLogBatchRecord& batch,
            const DurablePrefix& expected_prefix) {
            if (require_fenced_writer) {
                return storage_ptr->WriteBatchAndAdvancePrefix(
                    batch, expected_prefix, producer_view_version);
            }
            return storage_ptr->WriteBatchAndAdvancePrefix(batch,
                                                           expected_prefix);
        };
    auto writer = writer_factory_(writer_config, std::move(write_batch));
    if (!writer) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!writer->IsAccepting()) {
        return writer->LastError();
    }
    writer->Start();

    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->Stop();
    }
    kv_backend_ = std::move(backend);
    batch_oplog_storage_ = std::move(storage);
    ordered_oplog_writer_ = std::move(writer);
    ordered_oplog_writer_->ActivateRuntimeMetrics();
    return ErrorCode::OK;
}

void HaJournal::SetTerminalCallback(TerminalCallback callback) {
    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->SetTerminalCallback(std::move(callback));
    }
}

ErrorCode HaJournal::StartPruningWorker(uint64_t chunk_batch_count,
                                        uint64_t max_batches_per_second) {
    std::lock_guard lock(pruning_mutex_);
    if (pruning_stop_requested_) {
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    if (chunk_batch_count == 0 || max_batches_per_second == 0 ||
        !batch_oplog_storage_) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!pruning_worker_) {
        pruning_worker_ = std::make_unique<BatchOpLogPruningWorker>(
            *batch_oplog_storage_, chunk_batch_count, max_batches_per_second);
    }
    return pruning_worker_->Start();
}

void HaJournal::RequestStopPruningWorker() {
    std::lock_guard lock(pruning_mutex_);
    pruning_stop_requested_ = true;
    if (pruning_worker_) {
        pruning_worker_->RequestStop();
    }
}

void HaJournal::StopPruningWorker() {
    std::unique_ptr<BatchOpLogPruningWorker> worker;
    {
        std::lock_guard lock(pruning_mutex_);
        pruning_stop_requested_ = true;
        if (pruning_worker_) {
            pruning_worker_->RequestStop();
            worker = std::move(pruning_worker_);
        }
    }
    if (worker) {
        worker->Stop();
    }
}

void HaJournal::StopWriter() {
    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->Stop();
    }
}

void HaJournal::Stop() {
    StopPruningWorker();
    StopWriter();
}

void HaJournal::SetWriterFactory(WriterFactory factory) {
    assert(factory);
    assert(!ordered_oplog_writer_);
    writer_factory_ = std::move(factory);
}

tl::expected<std::string, ErrorCode> HaJournal::ResolveTenant(
    const std::string& tenant_id) const {
    const TenantId resolved_tenant(config_.multi_tenant
                                       ? tenant_id
                                       : std::string(TenantId::kDefaultValue));
    if (!resolved_tenant.IsValid()) {
        return tl::unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return resolved_tenant.value();
}

tl::expected<HaJournal::Reservation, ErrorCode> HaJournal::Reserve() {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return ordered_oplog_writer_->Reserve();
}

tl::expected<HaJournal::Reservation, ErrorCode> HaJournal::ReserveBatch(
    size_t entry_count) {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return ordered_oplog_writer_->ReserveBatch(entry_count);
}

tl::expected<OpLogEntry, ErrorCode> HaJournal::Append(
    OpLogEntry entry, DurableCallback on_durable) {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto reservation = Reserve();
    if (!reservation) {
        return tl::unexpected(reservation.error());
    }
    return AppendReserved(std::move(reservation.value()), std::move(entry),
                          std::move(on_durable));
}

tl::expected<OpLogEntry, ErrorCode> HaJournal::AppendReserved(
    Reservation&& reservation, OpLogEntry entry, DurableCallback on_durable) {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto resolved_tenant = ResolveTenant(entry.tenant_id);
    if (!resolved_tenant) {
        return tl::unexpected(resolved_tenant.error());
    }
    entry.tenant_id = std::move(resolved_tenant.value());
    auto pending = ordered_oplog_writer_->Commit(std::move(reservation), entry,
                                                 std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    entry.sequence_id = pending.value().sequence_id();
    return entry;
}

tl::expected<uint64_t, ErrorCode> HaJournal::AppendBatch(
    std::vector<OpLogEntry> entries, DurableCallback on_durable) {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (entries.empty()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (auto& entry : entries) {
        auto resolved_tenant = ResolveTenant(entry.tenant_id);
        if (!resolved_tenant) {
            return tl::unexpected(resolved_tenant.error());
        }
        entry.tenant_id = std::move(resolved_tenant.value());
    }
    auto reservation = ordered_oplog_writer_->ReserveBatch(entries.size());
    if (!reservation) {
        return tl::unexpected(reservation.error());
    }
    auto pending = ordered_oplog_writer_->CommitBatch(
        std::move(reservation.value()), std::move(entries),
        std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().back().sequence_id();
}

tl::expected<uint64_t, ErrorCode> HaJournal::AppendReservedBatch(
    Reservation&& reservation, std::vector<OpLogEntry> entries,
    DurableCallback on_durable) {
    if (!config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (entries.empty()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (auto& entry : entries) {
        auto resolved_tenant = ResolveTenant(entry.tenant_id);
        if (!resolved_tenant) {
            return tl::unexpected(resolved_tenant.error());
        }
        entry.tenant_id = std::move(resolved_tenant.value());
    }
    auto pending = ordered_oplog_writer_->CommitBatch(
        std::move(reservation), std::move(entries), std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().back().sequence_id();
}

tl::expected<uint64_t, ErrorCode> HaJournal::AppendAndWait(
    std::vector<OpLogEntry> entries, std::chrono::milliseconds timeout) {
    if (!config_.enabled) {
        return uint64_t{0};
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (entries.empty()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    struct WaitState {
        std::mutex mutex;
        std::condition_variable cv;
        size_t remaining{0};
        bool failed{false};
        ErrorCode error{ErrorCode::OK};
    };

    auto state = std::make_shared<WaitState>();
    state->remaining = entries.size();

    auto on_durable = [state](const OpLogEntry&) {
        std::lock_guard lock(state->mutex);
        if (state->remaining > 0 && --state->remaining == 0) {
            state->cv.notify_all();
        }
    };

    auto appended = AppendBatch(std::move(entries), std::move(on_durable));
    if (!appended) {
        return tl::unexpected(appended.error());
    }
    const uint64_t last_seq = appended.value();

    // Unblock immediately if Stop() or a terminal writer error prevents
    // durability from ever completing.
    [[maybe_unused]] auto failure_watch =
        ordered_oplog_writer_->AwaitDurable(last_seq).thenValue(
            [state](ErrorCode err) {
                if (err != ErrorCode::OK) {
                    std::lock_guard lock(state->mutex);
                    state->failed = true;
                    state->error = err;
                    state->cv.notify_all();
                }
            });

    std::unique_lock lock(state->mutex);
    const auto done = [&state] {
        return state->remaining == 0 || state->failed;
    };
    if (timeout == std::chrono::milliseconds::max() ||
        timeout <= std::chrono::milliseconds::zero()) {
        state->cv.wait(lock, done);
    } else {
        if (!state->cv.wait_for(lock, timeout, done)) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    if (state->failed) {
        return tl::unexpected(state->error);
    }
    return last_seq;
}

async_simple::Future<ErrorCode> HaJournal::AwaitDurable(
    uint64_t sequence_id, std::chrono::milliseconds timeout) {
    if (!ordered_oplog_writer_) {
        async_simple::Promise<ErrorCode> promise;
        promise.setValue(ErrorCode::OK);
        return promise.getFuture();
    }
    return ordered_oplog_writer_->AwaitDurable(sequence_id, timeout);
}

}  // namespace mooncake
