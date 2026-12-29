#include "ha/oplog/ha_journal.h"

#include <glog/logging.h>

#include <algorithm>
#include <exception>
#include <utility>

#include "ha/ha_types.h"
#include "ha/kv/ha_kv_backend_factory.h"
#include "ha/oplog/batch_oplog_pruning_worker.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/object/snapshot_object_store.h"

namespace mooncake {

HaJournal::Reservation::Reservation(HaJournal* journal,
                                    OrderedOpLogWriter::Reservation inner,
                                    size_t count) noexcept
    : journal_(journal), inner_(std::move(inner)), count_(count) {}

HaJournal::Reservation::Reservation(Reservation&& other) noexcept
    : journal_(std::exchange(other.journal_, nullptr)),
      inner_(std::move(other.inner_)),
      count_(std::exchange(other.count_, 0)) {}

HaJournal::Reservation& HaJournal::Reservation::operator=(
    Reservation&& other) noexcept {
    if (this != &other) {
        journal_ = std::exchange(other.journal_, nullptr);
        inner_ = std::move(other.inner_);
        count_ = std::exchange(other.count_, 0);
    }
    return *this;
}

tl::expected<uint64_t, ErrorCode> HaJournal::Reservation::Commit(
    OpLogEntry entry, DurableCallback on_durable) {
    HaJournal* journal = std::exchange(journal_, nullptr);
    OrderedOpLogWriter::Reservation inner = std::move(inner_);
    const size_t count = std::exchange(count_, 0);
    if (!journal || count != 1) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!journal->config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!journal->ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto resolved_tenant = journal->ResolveTenant(entry.tenant_id);
    if (!resolved_tenant) {
        return tl::unexpected(resolved_tenant.error());
    }
    entry.tenant_id = std::move(resolved_tenant.value());
    auto pending = journal->ordered_oplog_writer_->Commit(
        std::move(inner), std::move(entry), std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().sequence_id();
}

tl::expected<uint64_t, ErrorCode> HaJournal::Reservation::Commit(
    std::vector<OpLogEntry> entries, DurableCallback on_durable) {
    HaJournal* journal = std::exchange(journal_, nullptr);
    OrderedOpLogWriter::Reservation inner = std::move(inner_);
    const size_t count = std::exchange(count_, 0);
    if (!journal || entries.empty() || entries.size() != count) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!journal->config_.enabled) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!journal->ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    for (auto& entry : entries) {
        auto resolved_tenant = journal->ResolveTenant(entry.tenant_id);
        if (!resolved_tenant) {
            return tl::unexpected(resolved_tenant.error());
        }
        entry.tenant_id = std::move(resolved_tenant.value());
    }
    auto pending = journal->ordered_oplog_writer_->CommitBatch(
        std::move(inner), std::move(entries), std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().back().sequence_id();
}

HaJournal::HaJournal(HaJournalConfig config, WriterFactory writer_factory)
    : config_(std::move(config)), writer_factory_(std::move(writer_factory)) {}

HaJournal::~HaJournal() { Stop(); }

ErrorCode HaJournal::Initialize(
    std::shared_ptr<HaKvBackend> backend,
    std::shared_ptr<SnapshotObjectStore> external_body_store) {
    const auto err =
        Prepare(std::move(backend), std::move(external_body_store));
    return err == ErrorCode::OK ? Start() : err;
}

ErrorCode HaJournal::Prepare(
    std::shared_ptr<HaKvBackend> backend,
    std::shared_ptr<SnapshotObjectStore> external_body_store) {
    if (!backend) {
        if (!config_.enabled || config_.cluster_id.empty()) {
            return ErrorCode::OK;
        }
        if (config_.ha_backend_connstring.empty()) {
            LOG(INFO) << "Skipping automatic batch-record OpLog writer "
                         "initialization; no HA backend connstring configured";
            return ErrorCode::OK;
        }
        if (ordered_oplog_writer_ || batch_oplog_storage_) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        auto backend_type = ha::ParseHABackendType(config_.ha_backend_type);
        if (!backend_type.has_value()) {
            LOG(ERROR) << "Failed to create HA batch-record OpLog writer: "
                          "invalid HA backend";
            return ErrorCode::INVALID_PARAMS;
        }
        auto created = CreateHaKvBackend(ha::HABackendSpec{
            .type = backend_type.value(),
            .connstring = config_.ha_backend_connstring,
            .cluster_namespace = config_.cluster_id,
            .ha_redis_expected_replicas_per_shard =
                config_.ha_redis_expected_replicas_per_shard,
        });
        if (!created) {
            return created.error();
        }
        backend = std::move(created.value());
    } else {
        if (!config_.enabled) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (ordered_oplog_writer_ || batch_oplog_storage_) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
    }

    if (!backend->SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }

    if (config_.enable_external_body && !external_body_store) {
        try {
            const auto type = ParseSnapshotObjectStoreType(
                config_.external_body_object_store_type);
            external_body_store = SnapshotObjectStore::Create(type);
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to initialize OpLog external body store: "
                       << e.what();
            return ErrorCode::INVALID_PARAMS;
        }
        if (!external_body_store) {
            LOG(ERROR) << "OpLog external body store creation returned null";
            return ErrorCode::INTERNAL_ERROR;
        }
    }

    const bool require_fenced_writer = config_.view_version > 0;
    const std::optional<size_t> offload_threshold =
        config_.enable_external_body
            ? std::optional<size_t>(config_.external_body_threshold_bytes)
            : std::nullopt;
    auto storage = std::make_unique<OpLogBatchStorage>(
        config_.cluster_id, *backend, external_body_store.get(),
        offload_threshold);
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
    writer_config.max_batch_bytes = config_.max_batch_bytes;
    writer_config.batch_linger =
        std::chrono::milliseconds(config_.batch_linger_ms);
    if (config_.enable_external_body) {
        writer_config.max_pending_entries =
            config_.max_pending_entries > 0
                ? config_.max_pending_entries
                : std::max<size_t>(
                      65536u,
                      static_cast<size_t>(config_.max_entries_per_batch) * 4u);
        writer_config.max_inflight_batches = config_.max_inflight_uploads > 0
                                                 ? config_.max_inflight_uploads
                                                 : 4u;
    } else {
        writer_config.max_pending_entries = config_.max_pending_entries;
        writer_config.max_inflight_batches = config_.max_inflight_uploads > 0
                                                 ? config_.max_inflight_uploads
                                                 : 1u;
    }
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
    std::unique_ptr<OrderedOpLogWriter> writer;
    if (writer_factory_) {
        writer = writer_factory_(writer_config, std::move(write_batch));
    } else {
        OrderedOpLogWriter::PipelineHooks hooks;
        if (writer_config.max_inflight_batches > 1) {
            hooks.prepare_batch = [storage_ptr](const OpLogBatchRecord& batch)
                -> tl::expected<std::shared_ptr<void>, ErrorCode> {
                auto staged = storage_ptr->PrepareBatchPayload(batch);
                if (!staged) {
                    return tl::make_unexpected(staged.error());
                }
                return std::make_shared<StagedOpLogBatch>(std::move(*staged));
            };
            hooks.commit_prepared =
                [storage_ptr, require_fenced_writer, producer_view_version](
                    const OpLogBatchRecord& batch,
                    const std::shared_ptr<void>& token,
                    const DurablePrefix& expected_prefix) -> ErrorCode {
                const auto* staged =
                    static_cast<const StagedOpLogBatch*>(token.get());
                if (staged == nullptr) {
                    return ErrorCode::INVALID_PARAMS;
                }
                return storage_ptr->CommitPreparedBatch(
                    batch, *staged, expected_prefix,
                    require_fenced_writer
                        ? std::optional<ViewVersionId>(producer_view_version)
                        : std::nullopt);
            };
            hooks.cleanup_prepared = [storage_ptr](
                                         const std::shared_ptr<void>& token,
                                         bool commit_attempted) {
                const auto* staged =
                    static_cast<const StagedOpLogBatch*>(token.get());
                if (staged != nullptr) {
                    storage_ptr->CleanupStagedBatch(*staged, commit_attempted);
                }
            };
        }
        writer = std::make_unique<OrderedOpLogWriter>(
            writer_config, std::move(write_batch),
            OrderedOpLogWriter::TerminalCallback{}, std::move(hooks));
    }
    if (!writer) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (terminal_callback_) {
        writer->SetTerminalCallback(terminal_callback_);
    }
    if (!writer->IsAccepting()) {
        return writer->LastError();
    }

    kv_backend_ = std::move(backend);
    external_body_store_ = std::move(external_body_store);
    batch_oplog_storage_ = std::move(storage);
    ordered_oplog_writer_ = std::move(writer);
    ordered_oplog_writer_->ActivateRuntimeMetrics();
    return ErrorCode::OK;
}

ErrorCode HaJournal::Start() {
    if (!ordered_oplog_writer_) return ErrorCode::OK;
    try {
        ordered_oplog_writer_->Start();
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start HA journal writer: " << e.what();
        ordered_oplog_writer_->Stop();
        return ErrorCode::INTERNAL_ERROR;
    }
    if (!ordered_oplog_writer_->IsRunning()) {
        const auto terminal = ordered_oplog_writer_->GetTerminalState();
        return terminal ? terminal->error
                        : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return ErrorCode::OK;
}

void HaJournal::SetTerminalCallback(TerminalCallback callback) {
    terminal_callback_ = callback;
    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->SetTerminalCallback(std::move(callback));
    }
}

ErrorCode HaJournal::StartPruning(uint64_t chunk_batch_count,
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

void HaJournal::RequestStop(bool graceful_drain) {
    {
        std::lock_guard lock(pruning_mutex_);
        pruning_stop_requested_ = true;
        if (pruning_worker_) {
            pruning_worker_->RequestStop();
        }
    }
    if (ordered_oplog_writer_) {
        if (graceful_drain) {
            ordered_oplog_writer_->RequestGracefulDrain();
        } else {
            ordered_oplog_writer_->RequestStop();
        }
    }
}

void HaJournal::Stop() {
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
    if (ordered_oplog_writer_) {
        ordered_oplog_writer_->Stop();
    }
}

void HaJournal::SetWriterFactory(WriterFactory factory) {
    if (!factory || ordered_oplog_writer_) {
        return;
    }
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

tl::expected<HaJournal::Reservation, ErrorCode> HaJournal::Reserve(
    size_t count) {
    if (!config_.enabled || count == 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ordered_oplog_writer_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto inner = count == 1 ? ordered_oplog_writer_->Reserve()
                            : ordered_oplog_writer_->ReserveBatch(count);
    if (!inner && inner.error() == ErrorCode::TASK_PENDING_LIMIT_EXCEEDED &&
        count > config_.max_entries_per_batch) {
        LOG_EVERY_N(WARNING, 100) << "HA journal group of " << count
                                  << " entries exceeds oplog_batch_max_entries="
                                  << config_.max_entries_per_batch;
    }
    if (!inner) {
        return tl::unexpected(inner.error());
    }
    return Reservation(this, std::move(inner.value()), count);
}

tl::expected<uint64_t, ErrorCode> HaJournal::Append(
    OpLogEntry entry, DurableCallback on_durable) {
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
    if (!writer_factory_) {
        auto pending = ordered_oplog_writer_->Append(std::move(entry),
                                                     std::move(on_durable));
        if (!pending) {
            return tl::unexpected(pending.error());
        }
        return pending.value().sequence_id();
    }
    auto inner = ordered_oplog_writer_->Reserve();
    if (!inner) {
        return tl::unexpected(inner.error());
    }
    auto pending = ordered_oplog_writer_->Commit(
        std::move(inner.value()), std::move(entry), std::move(on_durable));
    if (!pending) {
        return tl::unexpected(pending.error());
    }
    return pending.value().sequence_id();
}

async_simple::Future<ErrorCode> HaJournal::AwaitDurable(
    uint64_t sequence_id, std::chrono::milliseconds timeout) {
    if (!config_.enabled) {
        return async_simple::makeReadyFuture<ErrorCode>(ErrorCode::OK);
    }
    if (!ordered_oplog_writer_) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode::INTERNAL_ERROR);
    }
    return ordered_oplog_writer_->AwaitDurable(sequence_id, timeout);
}

}  // namespace mooncake
