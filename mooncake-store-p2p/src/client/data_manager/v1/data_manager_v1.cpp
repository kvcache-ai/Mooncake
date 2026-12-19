#include "client/data_manager/v1/data_manager_v1.h"

#include <algorithm>
#include <cstring>
#include <functional>
#include <glog/logging.h>
#include <thread>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <unordered_map>
#include <vector>
#include "util/transfer_engine_utils.h"
#include "transfer_engine.h"
#include "transport/transport.h"
#include "client/tiered_cache/tiered_backend.h"
#include "client/tiered_cache/tiers/cache_tier.h"
#include "client/tiered_cache/data_copier.h"
#include "common/scoped_vlog_timer.h"
#include "common/client_buffer_allocation.h"
#include "common/utils.h"

#include <async_simple/Promise.h>
#include <async_simple/Try.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <csignal>
#include <ylt/coro_io/coro_io.hpp>

namespace mooncake {

namespace {

constexpr uint32_t kDefaultLeaseDurationMs = 5000;
constexpr uint32_t kDefaultLeaseScanIntervalMs = 1000;
constexpr auto kLeaseDrainReportInterval = std::chrono::seconds(10);
constexpr auto kLeaseDrainPollInterval = std::chrono::milliseconds(100);

async_simple::Future<tl::expected<void, ErrorCode>> MakeReadyExpectedFuture(
    tl::expected<void, ErrorCode> value) {
    async_simple::Promise<tl::expected<void, ErrorCode>> promise;
    auto future = promise.getFuture();
    promise.setValue(std::move(value));
    return future;
}

async_simple::Future<tl::expected<void, ErrorCode>>
MakeCancelledTeWaitFuture() {
    async_simple::Promise<tl::expected<void, ErrorCode>> promise;
    auto future = promise.getFuture();
    promise.setException(
        std::make_exception_ptr(std::runtime_error("task cancelled")));
    return future;
}

template <typename OnComplete>
async_simple::Future<tl::expected<void, ErrorCode>> LaunchExpectedLazy(
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> lazy,
    async_simple::Executor* ex, OnComplete on_complete) {
    auto promise = std::make_shared<
        async_simple::Promise<tl::expected<void, ErrorCode>>>();
    auto future = promise->getFuture();
    auto complete = std::make_shared<OnComplete>(std::move(on_complete));
    auto finish = [promise, complete](
                      async_simple::Try<tl::expected<void, ErrorCode>>&& t) {
        try {
            promise->setValue(t.value());
        } catch (...) {
            try {
                promise->setException(std::current_exception());
            } catch (...) {
            }
        }
        (*complete)();
    };
    try {
        std::move(lazy).via(ex).start(std::move(finish));
    } catch (...) {
        try {
            promise->setException(std::current_exception());
        } catch (...) {
        }
        (*complete)();
    }
    return future;
}

constexpr int64_t kTeWaitTimeoutSeconds = 10;
constexpr int64_t kTeDrainTimeoutSeconds = 10;
constexpr auto kTeWaitPollInterval = std::chrono::microseconds(100);

struct LocalCopyPlan {
    AllocationHandle source_handle;
    const char* source_ptr = nullptr;
    size_t source_size = 0;
    bool use_single_dest = false;
    void* single_dest_ptr = nullptr;
    size_t single_dest_size = 0;
    std::vector<Slice> dest_slices;
};

tl::expected<LocalCopyPlan, ErrorCode> BuildLocalCopyPlan(
    std::string_view key, const AllocationHandle& handle,
    const std::vector<Slice>& slices) {
    if (!handle) {
        LOG(ERROR) << "Invalid local allocation handle for key: " << key;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const auto& loc = handle->loc;
    if (!loc.data.buffer) {
        LOG(ERROR) << "Allocation handle has null buffer for key: " << key;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const char* src = reinterpret_cast<const char*>(loc.data.buffer->data());
    const size_t src_size = loc.data.buffer->size();
    size_t provided_size = 0;
    for (const auto& s : slices) provided_size += s.size;
    if (provided_size < src_size) {
        LOG(ERROR) << "Buffer too small for local key '" << key
                   << "': required=" << src_size
                   << ", provided=" << provided_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    LocalCopyPlan plan;
    plan.source_handle = handle;
    plan.source_ptr = src;
    plan.source_size = src_size;
    if (slices.size() == 1) {
        plan.use_single_dest = true;
        plan.single_dest_ptr = slices[0].ptr;
        plan.single_dest_size = slices[0].size;
    } else {
        plan.dest_slices = slices;
    }
    return plan;
}

ErrorCode ExecuteLocalCopyPlan(const LocalCopyPlan& plan) {
    if (plan.use_single_dest) {
        if (!plan.single_dest_ptr) {
            LOG(ERROR) << "Local copy destination buffer is null";
            return ErrorCode::INVALID_PARAMS;
        }
        if (plan.single_dest_size < plan.source_size) {
            LOG(ERROR) << "Local copy destination is too small, required="
                       << plan.source_size
                       << ", provided=" << plan.single_dest_size;
            return ErrorCode::INVALID_PARAMS;
        }
        if (plan.source_size > 0) {
            std::memcpy(plan.single_dest_ptr, plan.source_ptr,
                        plan.source_size);
        }
        return ErrorCode::OK;
    }

    size_t offset = 0;
    for (const auto& slice : plan.dest_slices) {
        if (offset >= plan.source_size) break;
        const size_t copy_size =
            std::min(slice.size, plan.source_size - offset);
        if (copy_size == 0) continue;
        if (!slice.ptr) {
            LOG(ERROR) << "Local copy destination buffer is null";
            return ErrorCode::INVALID_PARAMS;
        }
        std::memcpy(slice.ptr, plan.source_ptr + offset, copy_size);
        offset += copy_size;
    }

    if (offset != plan.source_size) {
        LOG(ERROR) << "Local copy did not complete, copied=" << offset
                   << ", source_size=" << plan.source_size;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

}  // namespace

// ================================================================
// Constructor
// ================================================================

DataManagerV1::DataManagerV1(std::unique_ptr<TieredBackend> tiered_backend,
                             std::shared_ptr<TransferEngine> transfer_engine,
                             size_t lock_shard_count,
                             const LocalTransferConfig& local_transfer_config,
                             const KeyLeaseConfig& key_lease_config)
    : tiered_backend_(std::move(tiered_backend)),
      transfer_engine_(transfer_engine),
      lock_shard_count_(lock_shard_count > 0 ? lock_shard_count : 1024),
      pending_write_shards_(lock_shard_count_),
      pinned_key_shards_(lock_shard_count_),
      local_transfer_config_(local_transfer_config) {
    if (!tiered_backend_) {
        LOG(FATAL) << "TieredBackend cannot be null";
    }
    if (!transfer_engine_) {
        LOG(FATAL) << "TransferEngine cannot be null";
    }

    if (local_transfer_config_.mode == LocalTransferMode::MEMCPY &&
        local_transfer_config_.local_io_worker_num > 0) {
        async_memcpy_executor_ = std::make_unique<AsyncMemcpyExecutor>(
            local_transfer_config_.local_io_worker_num);
    }
    if (local_transfer_config_.te_async_poll_worker_num > 0) {
        unsigned wait_threads = static_cast<unsigned>(
            local_transfer_config_.te_async_poll_worker_num);
        te_wait_pool_ =
            std::make_shared<coro_io::io_context_pool>(wait_threads);
        std::thread([pool = te_wait_pool_]() { pool->run(); }).detach();
    }
    size_t coro_threads = local_transfer_config_.business_coro_worker_num;
    if (coro_threads == 0) {
        coro_threads = std::thread::hardware_concurrency();
    }
    if (coro_threads == 0) {
        coro_threads = 1;
    }
    coro_executor_pool_ =
        std::make_shared<coro_io::io_context_pool>(coro_threads);
    std::thread([pool = coro_executor_pool_]() { pool->run(); }).detach();

    lease_duration_ = std::chrono::milliseconds(
        key_lease_config.duration_ms > 0 ? key_lease_config.duration_ms
                                         : kDefaultLeaseDurationMs);
    const uint32_t scan_ms = key_lease_config.scan_interval_ms > 0
                                 ? key_lease_config.scan_interval_ms
                                 : kDefaultLeaseScanIntervalMs;
    lease_scan_interval_ =
        std::chrono::milliseconds(std::max<uint32_t>(1, scan_ms));

    LOG(INFO) << "DataManager initialized with " << lock_shard_count_
              << " lock shards, local_transfer_mode="
              << (local_transfer_config_.mode == LocalTransferMode::TE
                      ? "TE"
                      : "MEMCPY")
              << ", te_endpoint=" << local_transfer_config_.te_endpoint
              << ", local_io_workers="
              << local_transfer_config_.local_io_worker_num
              << ", te_async_poll_workers="
              << local_transfer_config_.te_async_poll_worker_num
              << ", coro_executor_threads=" << coro_threads
              << ", p2p_key_lease_duration_ms=" << lease_duration_.count()
              << ", p2p_key_lease_scan_interval_ms="
              << lease_scan_interval_.count();

    // Start background work only after synchronous initialization completes.
    lease_scanner_thread_ = std::thread(&DataManagerV1::LeaseScannerMain, this);
}

DataManagerV1::~DataManagerV1() { Stop(); }

void DataManagerV1::Stop() {
    ShutdownLeaseScanner();
    if (async_memcpy_executor_) {
        async_memcpy_executor_->Shutdown();
    }
    {
        std::unique_lock lock(te_wait_mutex_);
        te_wait_stopped_.store(true, std::memory_order_release);
        // Finish in-flight wait Promises before stopping either coro_io pool.
        // Otherwise a wait posted after stop(), or a hop-back on
        // coro_executor_pool_, can hang forever.
        te_wait_cv_.wait(lock, [this] { return te_wait_inflight_ == 0; });
    }
    ClearLeaseRecords();
    if (te_wait_pool_) {
        te_wait_pool_->stop();
    }
    if (coro_executor_pool_) {
        coro_executor_pool_->stop();
    }
    if (tiered_backend_) {
        tiered_backend_->Stop();
    }
}

void DataManagerV1::WaitForLeaseDrain() {
    // New-operation handlers and local callers have already drained. Only
    // completion RPCs and the lease scanner can now remove these records.
    // Protocol assumption: peers never access a buffer after lease expiry.
    auto next_report =
        std::chrono::steady_clock::now() + kLeaseDrainReportInterval;
    while (true) {
        size_t pending_writes = 0;
        size_t pinned_keys = 0;
        for (const auto& shard : pending_write_shards_) {
            std::shared_lock lock(shard.mutex);
            pending_writes += shard.existed_operation_key_map.size();
        }
        for (const auto& shard : pinned_key_shards_) {
            std::shared_lock lock(shard.mutex);
            pinned_keys += shard.existed_operation_key_map.size();
        }
        if (pending_writes == 0 && pinned_keys == 0) {
            return;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_report) {
            LOG(ERROR) << "Waiting for peer leases to drain: pending_writes="
                       << pending_writes << ", pinned_keys=" << pinned_keys;
            next_report = now + kLeaseDrainReportInterval;
        }
        // Never hold shard locks while waiting for completion or expiry.
        std::this_thread::sleep_for(kLeaseDrainPollInterval);
    }
}

void DataManagerV1::ClearLeaseRecords() {
    for (auto& shard : pending_write_shards_) {
        std::unique_lock lock(shard.mutex);
        shard.existed_operation_key_map.clear();
        shard.ordered_list.clear();
    }
    for (auto& shard : pinned_key_shards_) {
        std::unique_lock lock(shard.mutex);
        shard.existed_operation_key_map.clear();
        shard.ordered_list.clear();
    }
}

DataManagerV1::KeyCtx DataManagerV1::BuildKeyCtx(std::string_view key) const {
    KeyCtx ctx;
    ctx.key = key;
    ctx.hash = StringHash{}(key);
    ctx.pending_write_shard_idx =
        pending_write_shards_.empty()
            ? 0
            : (ctx.hash % pending_write_shards_.size());
    ctx.pinned_key_shard_idx =
        pinned_key_shards_.empty() ? 0 : (ctx.hash % pinned_key_shards_.size());
    return ctx;
}

DataManagerV1::OwnedKeyCtx DataManagerV1::BuildOwnedKeyCtx(
    std::string_view key) const {
    const KeyCtx view = BuildKeyCtx(key);
    OwnedKeyCtx owned;
    owned.key.assign(key.data(), key.size());
    owned.hash = view.hash;
    owned.pending_write_shard_idx = view.pending_write_shard_idx;
    owned.pinned_key_shard_idx = view.pinned_key_shard_idx;
    return owned;
}

DataManagerV1::PendingWriteShard& DataManagerV1::GetPendingWriteShard(
    const KeyCtx& ctx) {
    return pending_write_shards_[ctx.pending_write_shard_idx];
}

DataManagerV1::PinnedKeyShard& DataManagerV1::GetPinnedKeyShard(
    const KeyCtx& ctx) {
    return pinned_key_shards_[ctx.pinned_key_shard_idx];
}

tl::expected<RemoteBufferDesc, ErrorCode> DataManagerV1::BuildRemoteBufferDesc(
    const AllocationHandle& handle) const {
    const auto& loc_data = handle->loc.data;
    if (!loc_data.buffer) {
        LOG(ERROR) << "BuildRemoteBufferDesc: allocation handle has no buffer";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    RemoteBufferDesc remote_buffer;
    remote_buffer.segment_endpoint = local_transfer_config_.te_endpoint;
    remote_buffer.addr = reinterpret_cast<uintptr_t>(loc_data.buffer->data());
    remote_buffer.size = loc_data.buffer->size();
    // A buffer object can exist while exposing no directly addressable memory
    // (e.g. a StorageBuffer whose payload has been flushed to disk returns
    // data() == nullptr). Handing such a descriptor to a peer produces an
    // address that never passes TE registration, so reject it here instead of
    // failing later inside ValidateRemoteBuffers on the requester side.
    if (remote_buffer.addr == 0) {
        LOG(ERROR) << "BuildRemoteBufferDesc: buffer exposes no directly "
                      "addressable memory, type="
                   << static_cast<int>(loc_data.type);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return remote_buffer;
}

template <typename Record>
size_t DataManagerV1::ScanExpiredRecordShard(RecordShard<Record>& shard,
                                             TimePoint now) {
    size_t removed = 0;
    while (!shard.ordered_list.empty()) {
        auto list_it = shard.ordered_list.begin();
        if (list_it->second > now) {
            break;
        }
        auto record_it = shard.existed_operation_key_map.find(list_it->first);
        if (record_it == shard.existed_operation_key_map.end()) {
            LOG(WARNING)
                << "ScanExpiredRecordShard: expired ordered_list entry "
                   "missing from existed_operation_key_map, key="
                << list_it->first;
            shard.ordered_list.erase(list_it);
            continue;
        }
        if (record_it->second.list_it != list_it) {
            LOG(WARNING) << "ScanExpiredRecordShard: existed_operation_key_map "
                            "list_it out of sync with ordered_list, key="
                         << list_it->first;
            shard.ordered_list.erase(list_it);
            continue;
        }
        shard.existed_operation_key_map.erase(record_it);
        shard.ordered_list.erase(list_it);
        ++removed;
    }
    return removed;
}

template size_t
DataManagerV1::ScanExpiredRecordShard<DataManagerV1::PendingWriteRecord>(
    RecordShard<DataManagerV1::PendingWriteRecord>&, TimePoint);
template size_t
DataManagerV1::ScanExpiredRecordShard<DataManagerV1::PinnedKeyRecord>(
    RecordShard<DataManagerV1::PinnedKeyRecord>&, TimePoint);

DataManagerV1::PendingWriteEraseResult DataManagerV1::ErasePendingWriteRecord(
    PendingWriteShard& shard, std::string_view key,
    const UUID& write_operation_id) {
    const auto now = std::chrono::steady_clock::now();
    std::unique_lock lock(shard.mutex);
    auto it = shard.existed_operation_key_map.find(key);
    if (it == shard.existed_operation_key_map.end()) {
        return PendingWriteEraseResult::NotFound;
    }
    if (it->second.deadline <= now) {
        shard.ordered_list.erase(it->second.list_it);
        shard.existed_operation_key_map.erase(it);
        return PendingWriteEraseResult::LeaseExpired;
    }
    if (it->second.write_operation_id != write_operation_id) {
        return PendingWriteEraseResult::WriteOperationIdMismatch;
    }
    shard.ordered_list.erase(it->second.list_it);
    shard.existed_operation_key_map.erase(it);
    return PendingWriteEraseResult::Erased;
}

tl::expected<void, ErrorCode> DataManagerV1::ReservePendingWriteSlot(
    PendingWriteShard& shard, std::string_view key, TimePoint now,
    TimePoint deadline, const UUID& write_operation_id) {
    std::unique_lock lock(shard.mutex);
    auto pending_it = shard.existed_operation_key_map.find(key);
    if (pending_it != shard.existed_operation_key_map.end()) {
        if (pending_it->second.deadline <= now) {
            shard.ordered_list.erase(pending_it->second.list_it);
            shard.existed_operation_key_map.erase(pending_it);
        } else {
            LOG(WARNING) << "PreWrite: replica is processing an in-flight write"
                         << ", key=" << key << ", error="
                         << toString(ErrorCode::REPLICA_IS_PROCESSING);
            return tl::make_unexpected(ErrorCode::REPLICA_IS_PROCESSING);
        }
    }
    auto list_it = shard.ordered_list.emplace(shard.ordered_list.end(),
                                              std::string(key), deadline);
    PendingWriteRecord record;
    record.write_operation_id = write_operation_id;
    record.deadline = deadline;
    record.list_it = list_it;
    shard.existed_operation_key_map.insert_or_assign(std::string(key),
                                                     std::move(record));
    return {};
}

tl::expected<void, ErrorCode> DataManagerV1::AttachPendingWriteHandle(
    PendingWriteShard& shard, std::string_view key,
    const UUID& write_operation_id, const AllocationHandle& handle) {
    // Shard shared_lock only: validates map lookup against concurrent shard
    // readers (lease scan, WriteCommit). Does not change map/ordered_list
    // topology—only PendingWriteRecord::handle on an existing entry.
    //
    // No per-record mutex today: a key under an active pending-write lease is
    // not concurrently updated (second PreWrite gets REPLICA_IS_PROCESSING;
    // WriteCommit matches write_operation_id). Fine-grained record locking can
    // be added later if handle visibility needs stricter isolation.
    std::shared_lock shard_lock(shard.mutex);
    auto it = shard.existed_operation_key_map.find(key);
    if (it == shard.existed_operation_key_map.end()) {
        LOG(ERROR) << "PreWrite: reserved pending write record missing"
                   << ", key=" << key
                   << ", error=" << toString(ErrorCode::OBJECT_NOT_FOUND);
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    if (it->second.write_operation_id != write_operation_id) {
        LOG(ERROR) << "PreWrite: write_operation_id mismatch"
                   << ", key=" << key
                   << ", error=" << toString(ErrorCode::INVALID_WRITE);
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    it->second.handle = handle;
    return {};
}

tl::expected<AllocationHandle, ErrorCode>
DataManagerV1::ValidatePendingWriteForCommit(PendingWriteShard& shard,
                                             std::string_view key,
                                             TimePoint now,
                                             const UUID& write_operation_id) {
    // Hold the pending record through Commit so a new PreWrite cannot reserve
    // the same key in the race window before tiered_backend_->Commit finishes.
    std::shared_lock shard_lock(shard.mutex);
    auto record_it = shard.existed_operation_key_map.find(key);
    if (record_it == shard.existed_operation_key_map.end()) {
        LOG(ERROR) << "WriteCommit: no pending write record for key: " << key;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    if (record_it->second.deadline <= now) {
        LOG(ERROR) << "WriteCommit: pending write lease expired"
                   << ", key=" << key
                   << ", error=" << toString(ErrorCode::LEASE_EXPIRED);
        return tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
    }
    if (record_it->second.write_operation_id != write_operation_id) {
        LOG(ERROR) << "WriteCommit: write_operation_id mismatch"
                   << ", key=" << key
                   << ", error=" << toString(ErrorCode::INVALID_WRITE);
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if (!record_it->second.handle) {
        LOG(ERROR) << "WriteCommit: pending write has no allocation handle"
                   << ", key=" << key
                   << ", error=" << toString(ErrorCode::INVALID_WRITE);
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    return record_it->second.handle;
}

tl::expected<void, ErrorCode> DataManagerV1::WriteRevoke(
    std::string_view key, const UUID& write_operation_id) {
    return WriteRevokeInternal(BuildKeyCtx(key), write_operation_id);
}

tl::expected<void, ErrorCode> DataManagerV1::WriteRevokeInternal(
    const KeyCtx& ctx, const UUID& write_operation_id) {
    ScopedVLogTimer timer(1, "DataManagerV1::WriteRevoke");
    timer.LogRequest("key=", ctx.key);

    if (ctx.key.empty() || IsZeroUUID(write_operation_id)) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto& pending_write_shard = GetPendingWriteShard(ctx);
    switch (ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                    write_operation_id)) {
        case PendingWriteEraseResult::Erased:
            timer.LogResponse("error_code=", ErrorCode::OK,
                              "record_erased=", true);
            return {};
        case PendingWriteEraseResult::NotFound:
            timer.LogResponse("error_code=", ErrorCode::OK,
                              "idempotent=", true);
            return {};
        case PendingWriteEraseResult::LeaseExpired:
            timer.LogResponse("error_code=", ErrorCode::LEASE_EXPIRED);
            return tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
        case PendingWriteEraseResult::WriteOperationIdMismatch:
            timer.LogResponse("error_code=", ErrorCode::INVALID_WRITE);
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    return {};
}

void DataManagerV1::ShutdownLeaseScanner() {
    lease_scanner_stop_requested_.store(true);
    lease_scanner_cv_.notify_all();
    if (lease_scanner_thread_.joinable()) {
        lease_scanner_thread_.join();
    }
}

void DataManagerV1::LeaseScannerMain() {
    while (!lease_scanner_stop_requested_.load()) {
        {
            std::unique_lock<std::mutex> wait_lock(lease_scanner_mutex_);
            lease_scanner_cv_.wait_for(
                wait_lock, lease_scan_interval_,
                [this]() { return lease_scanner_stop_requested_.load(); });
        }
        if (lease_scanner_stop_requested_.load()) {
            break;
        }
        const auto now = std::chrono::steady_clock::now();
        for (auto& shard : pending_write_shards_) {
            std::unique_lock shard_lock(shard.mutex);
            ScanExpiredRecordShard(shard, now);
        }
        for (auto& shard : pinned_key_shards_) {
            std::unique_lock shard_lock(shard.mutex);
            ScanExpiredRecordShard(shard, now);
        }
    }
}

// ================================================================
// Put
// ================================================================

// Both Put paths reserve a pending-write slot before allocation via
// PreWriteInternal; an active write lease rejects competing writes on that key.
tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode> DataManagerV1::Put(
    std::string_view key, std::vector<Slice>& slices) {
    switch (local_transfer_config_.mode) {
        case LocalTransferMode::TE:
            return PutViaTe(key, slices);
        case LocalTransferMode::MEMCPY:
            return PutViaMemcpy(key, slices);
    }
    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
}

// TE wait may offload to te_wait_pool_; copy/commit always run after wait
// on the Wait() caller or WaitAsync resume executor (not on wait workers).
tl::expected<void, ErrorCode> DataManagerV1::FinishPutViaTeAfterWait(
    const KeyCtx& ctx, const UUID& write_operation_id, TeSubmitResult& te_ctx,
    tl::expected<void, ErrorCode> wait_result) {
    ScopedVLogTimer timer(1, "DataManagerV1::PutViaTe");
    timer.LogRequest("key=", ctx.key);
    if (!wait_result) {
        LOG(ERROR) << "WaitAllTransferBatches failed"
                   << ", key=" << ctx.key
                   << ", error_code=" << toString(wait_result.error());
        (void)WriteRevokeInternal(ctx, write_operation_id);
        timer.LogResponse("error_code=", wait_result.error());
        return tl::unexpected(wait_result.error());
    }
    if (te_ctx.handle->loc.data.type != MemoryType::DRAM &&
        te_ctx.temp_buffer) {
        auto& loc_data = te_ctx.handle->loc.data;
        auto copy_result = CopyFromDRAMBuffer(
            te_ctx.temp_buffer.get(),
            reinterpret_cast<void*>(loc_data.buffer->data()), loc_data.type,
            loc_data.buffer->size(), te_ctx.handle->backend);
        if (!copy_result) {
            LOG(ERROR) << "CopyFromDRAMBuffer failed"
                       << ", key=" << ctx.key
                       << ", error_code=" << toString(copy_result.error());
            (void)WriteRevokeInternal(ctx, write_operation_id);
            timer.LogResponse("error_code=", copy_result.error());
            return tl::unexpected(copy_result.error());
        }
    }
    auto commit_result = WriteCommitInternal(ctx, write_operation_id);
    if (!commit_result) {
        LOG(ERROR) << "PutViaTe: WriteCommit failed"
                   << ", key=" << ctx.key
                   << ", error=" << toString(commit_result.error());
        timer.LogResponse("error_code=", commit_result.error());
        return tl::unexpected(commit_result.error());
    }
    timer.LogResponse("error_code=", ErrorCode::OK);
    return {};
}

tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>
DataManagerV1::PutViaTe(std::string_view key, std::vector<Slice>& slices) {
    // using Te, treat local memory as remote memory
    // Owning ctx: the finish step below runs at TaskHandle::Wait() time, after
    // this function returned and possibly after the caller's key storage died.
    const OwnedKeyCtx okey = BuildOwnedKeyCtx(key);
    size_t total_size = 0;
    for (const auto& s : slices) total_size += s.size;
    auto src_buffers = SlicesToRemoteBufferDescs(slices);
    auto validate_result = ValidateRemoteBuffers(src_buffers);
    if (!validate_result) {
        LOG(ERROR) << "Buffer validation failed"
                   << ", error: " << toString(validate_result.error());
        return tl::unexpected(validate_result.error());
    }

    if (!key.empty()) NotifyWriteInput(key, slices);

    // Local Put: pin the local replica to DRAM (strict; evict+retry on a full
    // DRAM, never spill to a slower tier).
    auto prewrite_result = PreWriteInternal(okey.View(), total_size,
                                            std::nullopt, /*dram_only=*/true);
    if (!prewrite_result) {
        LOG(ERROR) << "PutViaTe: PreWrite failed"
                   << ", key=" << key
                   << ", error=" << toString(prewrite_result.error());
        return tl::unexpected(prewrite_result.error());
    }
    const UUID write_operation_id = prewrite_result->write_operation_id;
    AllocationHandle alloc_handle = prewrite_result->handle;

    auto submit_result = SubmitTeTransferInternal(
        alloc_handle, src_buffers, Transport::TransferRequest::READ);
    if (!submit_result) {
        LOG(ERROR) << "SubmitTeTransferInternal failed"
                   << ", key=" << key
                   << ", error_code=" << toString(submit_result.error());
        (void)WriteRevokeInternal(okey.View(), write_operation_id);
        return tl::unexpected(submit_result.error());
    }

    if (te_wait_pool_) {
        auto wait_future = WaitAllTransferBatchesAsync(
            std::move(submit_result->transfer_batches));
        return MakeFutureThenHandle<void>(
            std::move(wait_future),
            [this, okey, write_operation_id, ctx = std::move(*submit_result)](
                tl::expected<void, ErrorCode> wait_result) mutable {
                return FinishPutViaTeAfterWait(okey.View(), write_operation_id,
                                               ctx, std::move(wait_result));
            });
    }

    return CallableTaskHandle<void>::Create(
        [this, ctx = std::move(*submit_result), okey,
         write_operation_id]() mutable -> tl::expected<void, ErrorCode> {
            return FinishPutViaTeAfterWait(
                okey.View(), write_operation_id, ctx,
                WaitAllTransferBatches(ctx.transfer_batches));
        });
}

tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>
DataManagerV1::PutViaMemcpy(std::string_view key, std::vector<Slice>& slices) {
    if (slices.size() != 1) {
        LOG(ERROR) << "PutLocal in memcpy mode only supports a single slice";
        return tl::unexpected(ErrorCode::NOT_IMPLEMENTED);
    }
    // Owning ctx: write_fn / commit_fn below run at TaskHandle::Wait() time or
    // on an async memcpy worker, both of which outlive `key`.
    const OwnedKeyCtx okey = BuildOwnedKeyCtx(key);
    Slice slice = slices[0];
    if (!key.empty()) NotifyWriteInput(key, slice.ptr, slice.size);

    // Same allocation policy as PutViaTe: DRAM-only local replica.
    auto prewrite_result = PreWriteInternal(okey.View(), slice.size,
                                            std::nullopt, /*dram_only=*/true);
    if (!prewrite_result) {
        LOG(ERROR) << "PutViaMemcpy: PreWrite failed"
                   << ", key=" << key
                   << ", error=" << toString(prewrite_result.error());
        return tl::unexpected(prewrite_result.error());
    }
    const UUID write_operation_id = prewrite_result->write_operation_id;
    AllocationHandle alloc_handle = prewrite_result->handle;

    auto write_fn = [this, okey, slice, alloc_handle,
                     write_operation_id]() -> tl::expected<void, ErrorCode> {
        DataSource source;
        source.buffer = std::make_unique<RefBuffer>(slice.ptr, slice.size);
        source.type = MemoryType::DRAM;

        auto write_result = tiered_backend_->Write(source, alloc_handle);
        if (!write_result.has_value()) {
            LOG(ERROR) << "Failed to write data for key: " << okey.key
                       << ", error: " << write_result.error();
            (void)WriteRevokeInternal(okey.View(), write_operation_id);
            return tl::make_unexpected(write_result.error());
        }
        return {};
    };

    auto commit_fn = [this, okey,
                      write_operation_id]() -> tl::expected<void, ErrorCode> {
        auto commit_result =
            WriteCommitInternal(okey.View(), write_operation_id);
        if (!commit_result) {
            LOG(ERROR) << "Failed to commit data for key: " << okey.key
                       << ", error: " << commit_result.error();
            return tl::make_unexpected(commit_result.error());
        }
        return {};
    };

    auto write_and_commit = [write_fn = std::move(write_fn),
                             commit_fn = std::move(commit_fn),
                             okey]() mutable -> tl::expected<void, ErrorCode> {
        ScopedVLogTimer timer(1, "DataManagerV1::PutViaMemcpy");
        timer.LogRequest("key=", okey.key);
        auto write_result = write_fn();
        if (!write_result) {
            LOG(ERROR) << "Failed to write data, error: "
                       << write_result.error();
            return tl::make_unexpected(write_result.error());
        }
        auto commit_result = commit_fn();
        if (!commit_result) {
            LOG(ERROR) << "Failed to commit data, error: "
                       << commit_result.error();
            return tl::make_unexpected(commit_result.error());
        }
        timer.LogResponse("error_code=", ErrorCode::OK);
        return {};
    };

    if (async_memcpy_executor_) {
        auto future = async_memcpy_executor_
                          ->SubmitSingleTask<tl::expected<void, ErrorCode>>(
                              std::move(write_and_commit));
        return FutureHandle<void>::Create(std::shared_ptr<void>{},
                                          std::move(future));
    }
    // No async executor: run synchronously when Wait() is called.
    return CallableTaskHandle<void>::Create(std::move(write_and_commit));
}

// ================================================================
// Get
// ================================================================

tl::expected<ReadTaskHandle, ErrorCode> DataManagerV1::Get(
    std::string_view key, std::shared_ptr<ClientBufferAllocator> allocator) {
    auto handle = tiered_backend_->Get(key);
    if (!handle) {
        if (handle.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to get data for key: " << key
                       << ", error_code=" << handle.error();
        }
        return tl::unexpected(handle.error());
    } else if (!handle.value()->loc.data.buffer) {
        LOG(ERROR) << "Failed to get data for key: " << key;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const size_t local_size = handle.value()->loc.data.buffer->size();

    auto alloc_result = allocator->allocate(local_size);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate space for key: " << key;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    auto read_buf = std::make_shared<BufferHandle>(std::move(*alloc_result));
    const std::vector<Slice> slices = {{read_buf->ptr(), local_size}};

    auto result = BuildDataCopier(handle.value(), key, slices);
    if (!result) {
        LOG(ERROR) << "Failed to build data copier for key: " << key
                   << ", error_code=" << result.error();
    } else {
        result->read_buf = std::move(read_buf);
    }
    return result;
}

tl::expected<ReadTaskHandle, ErrorCode> DataManagerV1::Get(
    std::string_view key, const std::vector<Slice>& slices) {
    auto handle = tiered_backend_->Get(key);
    if (!handle) {
        if (handle.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to get data for key: " << key
                       << ", error_code=" << handle.error();
        }
        return tl::unexpected(handle.error());
    }
    auto result = BuildDataCopier(handle.value(), key, slices);
    if (!result) {
        LOG(ERROR) << "Failed to build data copier for key: " << key
                   << ", error_code=" << result.error();
    }
    return result;
}

tl::expected<ReadTaskHandle, ErrorCode> DataManagerV1::BuildDataCopier(
    const AllocationHandle& handle, std::string_view key,
    const std::vector<Slice>& slices) {
    if (!handle || !handle->loc.data.buffer) {
        LOG(ERROR) << "Failed to get data for key: " << key;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    switch (local_transfer_config_.mode) {
        case LocalTransferMode::TE:
            return BuildDataCopierViaTe(handle, slices);
        case LocalTransferMode::MEMCPY:
            return BuildDataCopierViaMemcpy(handle, key, slices);
    }
    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
}

tl::expected<ReadTaskHandle, ErrorCode> DataManagerV1::BuildDataCopierViaTe(
    const AllocationHandle& handle, const std::vector<Slice>& slices) {
    // using Te, treat local memory as remote memory
    const size_t source_size = handle->loc.data.buffer->size();
    std::vector<RemoteBufferDesc> dest_buffers;
    dest_buffers.reserve(slices.size());
    size_t offset = 0;
    for (const auto& slice : slices) {
        if (offset >= source_size) break;
        const size_t length = std::min(slice.size, source_size - offset);
        if (length == 0) continue;
        dest_buffers.push_back({local_transfer_config_.te_endpoint,
                                reinterpret_cast<uintptr_t>(slice.ptr),
                                length});
        offset += length;
    }
    if (offset != source_size) {
        LOG(ERROR) << "Local TE read destination is too small: required="
                   << source_size << ", provided=" << offset;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto validate_result = ValidateRemoteBuffers(dest_buffers);
    if (!validate_result) {
        LOG(ERROR) << "BuildDataCopierViaTe: Buffer validation failed"
                   << ", error: " << toString(validate_result.error());
        return tl::unexpected(validate_result.error());
    }

    auto submit_result = SubmitTeTransferInternal(
        handle, dest_buffers, Transport::TransferRequest::WRITE);
    if (!submit_result) {
        LOG(ERROR) << "Failed to submit TE read transfer, error_code="
                   << submit_result.error();
        return tl::unexpected(submit_result.error());
    }

    ReadTaskHandle res;
    res.data_size = static_cast<int64_t>(source_size);
    if (te_wait_pool_) {
        // Keep AllocationHandle / temp_buffer alive until Wait/WaitAsync
        // finishes; only transfer_batches are consumed by the poll Future.
        auto storage =
            std::make_shared<TeSubmitResult>(std::move(submit_result.value()));
        auto future =
            WaitAllTransferBatchesAsync(std::move(storage->transfer_batches));
        res.task_handle =
            FutureHandle<void>::Create(std::move(storage), std::move(future));
    } else {
        auto te_wait = [this, ctx = std::move(submit_result.value()),
                        h = handle]() mutable -> tl::expected<void, ErrorCode> {
            ScopedVLogTimer timer(1, "DataManagerV1::BuildDataCopierViaTe");
            auto wait_result = WaitAllTransferBatches(ctx.transfer_batches);
            if (!wait_result) {
                LOG(ERROR) << "Failed to wait TE read transfer, error_code="
                           << wait_result.error();
                return tl::unexpected(wait_result.error());
            }
            timer.LogResponse("error_code=", ErrorCode::OK);
            return {};
        };
        res.task_handle = CallableTaskHandle<void>::Create(std::move(te_wait));
    }
    return res;
}

tl::expected<ReadTaskHandle, ErrorCode> DataManagerV1::BuildDataCopierViaMemcpy(
    const AllocationHandle& handle, std::string_view key,
    const std::vector<Slice>& slices) {
    auto plan_result = BuildLocalCopyPlan(key, handle, slices);
    if (!plan_result) {
        LOG(ERROR) << "Failed to build local copy plan for key: " << key
                   << ", error_code=" << plan_result.error();
        return tl::unexpected(plan_result.error());
    }

    ReadTaskHandle res;
    res.data_size = static_cast<int64_t>(plan_result.value().source_size);

    // Own the key: read_fn runs at TaskHandle::Wait() time or on an async
    // memcpy worker, after Get() returned and possibly after the caller's key
    // storage died.
    auto read_fn =
        [plan = std::move(plan_result.value()),
         key = std::string(key)]() mutable -> tl::expected<void, ErrorCode> {
        ScopedVLogTimer timer(1, "DataManagerV1::BuildDataCopierViaMemcpy");
        timer.LogRequest("key=", key);
        ErrorCode ec = ExecuteLocalCopyPlan(plan);
        if (ec != ErrorCode::OK) {
            LOG(ERROR) << "Failed to execute local copy plan"
                       << ", key=" << key << ", error_code=" << ec;
            return tl::unexpected(ec);
        }
        timer.LogResponse("error_code=", ErrorCode::OK);
        return {};
    };

    if (async_memcpy_executor_) {
        auto future = async_memcpy_executor_
                          ->SubmitSingleTask<tl::expected<void, ErrorCode>>(
                              std::move(read_fn));
        res.task_handle = FutureHandle<void>::Create(std::shared_ptr<void>{},
                                                     std::move(future));
    } else {
        res.task_handle = CallableTaskHandle<void>::Create(std::move(read_fn));
    }

    return res;
}

// ================================================================
// Remote data transfer — called by RPC service layer
// ================================================================

tl::expected<void, ErrorCode> DataManagerV1::ReadRemoteData(
    std::string_view key, const std::vector<RemoteBufferDesc>& dest_buffers) {
    return async_simple::coro::syncAwait(
        ReadRemoteDataAsync(key, dest_buffers));
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
DataManagerV1::ReadRemoteDataAsync(
    std::string_view key, const std::vector<RemoteBufferDesc>& dest_buffers) {
    ScopedVLogTimer timer(1, "DataManagerV1::ReadRemoteData");
    timer.LogRequest("key=", key, "buffer_count=", dest_buffers.size());

    auto validate_result = ValidateRemoteBuffers(dest_buffers);
    if (!validate_result) {
        LOG(ERROR) << "ReadRemoteData: Buffer validation failed for key: "
                   << key << ", error: " << toString(validate_result.error());
        timer.LogResponse("error_code=", validate_result.error());
        co_return tl::make_unexpected(validate_result.error());
    }

    // Reverse transfer read stays on the direct object-handle path. Only
    // forward transfer read uses the 3-phase PinKey -> TE Read -> UnPinKey
    // flow.
    auto handle_result = tiered_backend_->Get(key);
    if (!handle_result) {
        if (handle_result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "ReadRemoteData: Get failed"
                       << ", key=" << key
                       << ", error=" << toString(handle_result.error());
        } else {
            VLOG(1) << "ReadRemoteData: key not found locally, key=" << key;
        }
        timer.LogResponse("error_code=", handle_result.error());
        co_return tl::make_unexpected(handle_result.error());
    }

    auto submit_result = SubmitTeTransferInternal(
        handle_result.value(), dest_buffers, Transport::TransferRequest::WRITE);
    if (!submit_result) {
        LOG(ERROR) << "ReadRemoteData: SubmitTeTransferInternal failed"
                   << ", key=" << key
                   << ", error=" << toString(submit_result.error());
        timer.LogResponse("error_code=", submit_result.error());
        co_return tl::make_unexpected(submit_result.error());
    }
    // Keep TeSubmitResult (AllocationHandle / temp_buffer) alive across await.
    TeSubmitResult ctx = std::move(*submit_result);

    auto wait_result = co_await AwaitExpectedFuture(
        WaitAllTransferBatchesAsync(std::move(ctx.transfer_batches)),
        GetCoroExecutor());
    if (!wait_result) {
        LOG(ERROR) << "ReadRemoteData: WaitAllTransferBatches failed"
                   << ", key=" << key
                   << ", error=" << toString(wait_result.error());
        timer.LogResponse("error_code=", wait_result.error());
        co_return wait_result;
    }
    timer.LogResponse("error_code=", ErrorCode::OK);
    co_return tl::expected<void, ErrorCode>{};
}

tl::expected<void, ErrorCode> DataManagerV1::TransferDataToRemote(
    AllocationHandle handle,
    const std::vector<RemoteBufferDesc>& dest_buffers) {
    auto submit_result = SubmitTeTransferInternal(
        handle, dest_buffers, Transport::TransferRequest::WRITE);
    if (!submit_result) return tl::unexpected(submit_result.error());

    auto wait_result = WaitAllTransferBatches(submit_result->transfer_batches);
    if (!wait_result) {
        LOG(ERROR) << "TransferDataToRemote: WaitAllTransferBatches failed: "
                   << toString(wait_result.error());
        return wait_result;
    }
    return {};
}

tl::expected<UUID, ErrorCode> DataManagerV1::WriteRemoteData(
    std::string_view key, const std::vector<RemoteBufferDesc>& src_buffers,
    std::optional<UUID> tier_id) {
    return async_simple::coro::syncAwait(
        WriteRemoteDataAsync(key, src_buffers, tier_id));
}

async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
DataManagerV1::WriteRemoteDataAsync(
    std::string_view key, const std::vector<RemoteBufferDesc>& src_buffers,
    std::optional<UUID> tier_id) {
    ScopedVLogTimer timer(1, "DataManagerV1::WriteRemoteData");
    timer.LogRequest("key=", key, "buffer_count=", src_buffers.size());
    const KeyCtx kctx = BuildKeyCtx(key);

    auto validate_result = ValidateRemoteBuffers(src_buffers);
    if (!validate_result) {
        LOG(ERROR) << "WriteRemoteData: Buffer validation failed for key: "
                   << key << ", error: " << toString(validate_result.error());
        timer.LogResponse("error_code=", validate_result.error());
        co_return tl::make_unexpected(validate_result.error());
    }

    size_t total_size = 0;
    for (const auto& buf : src_buffers) total_size += buf.size;

    // Reverse transfer path: still one RPC, but internally use the 3-phase
    // write model (PreWrite -> transfer -> WriteCommit). Target tier may be
    // non-DRAM, so best-effort allocation from tier_id (not DRAM-only).
    auto prewrite_result =
        PreWriteInternal(kctx, total_size, tier_id, /*dram_only=*/false);
    if (!prewrite_result) {
        timer.LogResponse("error_code=", prewrite_result.error());
        co_return tl::make_unexpected(prewrite_result.error());
    }
    const UUID write_operation_id = prewrite_result->write_operation_id;
    AllocationHandle handle = prewrite_result->handle;
    UUID result_tier_id = handle->loc.tier->GetTierId();

    auto submit_result = SubmitTeTransferInternal(
        handle, src_buffers, Transport::TransferRequest::READ);
    if (!submit_result) {
        (void)WriteRevokeInternal(kctx, write_operation_id);
        timer.LogResponse("error_code=", submit_result.error());
        co_return tl::make_unexpected(submit_result.error());
    }
    TeSubmitResult ctx = std::move(*submit_result);

    auto wait_result = co_await AwaitExpectedFuture(
        WaitAllTransferBatchesAsync(std::move(ctx.transfer_batches)),
        GetCoroExecutor());
    if (!wait_result) {
        (void)WriteRevokeInternal(kctx, write_operation_id);
        timer.LogResponse("error_code=", wait_result.error());
        co_return tl::make_unexpected(wait_result.error());
    }

    if (ctx.handle->loc.data.type != MemoryType::DRAM && ctx.temp_buffer) {
        auto& loc_data = ctx.handle->loc.data;
        NotifyWriteInput(kctx.key, ctx.temp_buffer.get(),
                         loc_data.buffer->size());
        auto copy_result = CopyFromDRAMBuffer(
            ctx.temp_buffer.get(),
            reinterpret_cast<void*>(loc_data.buffer->data()), loc_data.type,
            loc_data.buffer->size(), ctx.handle->backend);
        if (!copy_result) {
            LOG(ERROR)
                << "WriteRemoteData: Failed to copy from temp DRAM buffer to "
                   "destination tier";
            (void)WriteRevokeInternal(kctx, write_operation_id);
            timer.LogResponse("error_code=", copy_result.error());
            co_return tl::make_unexpected(copy_result.error());
        }
    }

    auto commit_result =
        WriteCommitInternal(kctx, write_operation_id, !ctx.temp_buffer);
    if (!commit_result) {
        timer.LogResponse("error_code=", commit_result.error());
        co_return tl::make_unexpected(commit_result.error());
    }

    timer.LogResponse("error_code=", ErrorCode::OK,
                      "transferred_bytes=", total_size);
    co_return result_tier_id;
}

tl::expected<PreWriteResponse, ErrorCode> DataManagerV1::PreWrite(
    std::string_view key, size_t size_bytes, std::optional<UUID> tier_id) {
    // Public PreWrite backs the cross-node forward TE path, which requires a
    // DRAM handle. Pin to DRAM strictly (evict+retry on a full DRAM) rather
    // than the old allocate-then-reject-if-not-DRAM dance.
    auto internal_result = PreWriteInternal(BuildKeyCtx(key), size_bytes,
                                            tier_id, /*dram_only=*/true);
    if (!internal_result) {
        LOG(WARNING) << "PreWrite failed"
                     << ", key=" << key
                     << ", error=" << toString(internal_result.error());
        return tl::make_unexpected(internal_result.error());
    }
    PreWriteResponse out;
    out.remote_buffer = std::move(internal_result->remote_buffer);
    out.write_operation_id = internal_result->write_operation_id;
    return out;
}

tl::expected<DataManagerV1::PreWriteResult, ErrorCode>
DataManagerV1::PreWriteInternal(const KeyCtx& ctx, size_t size_bytes,
                                std::optional<UUID> tier_id, bool dram_only) {
    ScopedVLogTimer timer(1, "DataManagerV1::PreWrite");
    timer.LogRequest("key=", ctx.key, "size_bytes=", size_bytes);

    if (ctx.key.empty() || size_bytes == 0) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto now = std::chrono::steady_clock::now();
    const auto deadline = now + lease_duration_;
    const UUID write_operation_id = generate_uuid();

    auto& pending_write_shard = GetPendingWriteShard(ctx);

    auto reserve_result = ReservePendingWriteSlot(
        pending_write_shard, ctx.key, now, deadline, write_operation_id);
    if (!reserve_result) {
        timer.LogResponse("error_code=", reserve_result.error());
        return tl::make_unexpected(reserve_result.error());
    }

    // Reserve holds unique_lock because it inserts into
    // existed_operation_key_map and ordered_list. Allocate runs without shard
    // lock so other keys in the shard are not blocked. Attach only fills handle
    // on the reserved record under shared_lock (see AttachPendingWriteHandle);
    // the record itself has no separate lock while the write lease excludes
    // concurrent writers.
    if (tiered_backend_->Exist(ctx.key)) {
        VLOG(1) << "PreWrite: key already exists"
                << ", key=" << ctx.key
                << ", error=" << toString(ErrorCode::OBJECT_ALREADY_EXISTS);
        (void)ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                      write_operation_id);
        timer.LogResponse("error_code=", ErrorCode::OBJECT_ALREADY_EXISTS);
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }

    // Resolve the allocation target. DRAM-only writes pin the local replica to
    // the DRAM/fast tier with a STRICT allocation: a full DRAM then triggers
    // the scheduler's fast-tier eviction + retry (TieredBackend::Allocate),
    // instead of silently spilling the local copy onto a slower tier. Without a
    // DRAM tier configured we fall back to best-effort allocation.
    std::optional<UUID> alloc_tier = tier_id;
    bool strict = false;
    if (dram_only) {
        if (auto dram = tiered_backend_->GetDramTierId()) {
            alloc_tier = *dram;
            strict = true;
        }
    }

    auto handle_result =
        tiered_backend_->Allocate(size_bytes, alloc_tier, strict);
    if (!handle_result) {
        LOG(ERROR) << "PreWrite: Allocate failed"
                   << ", key=" << ctx.key << ", dram_only=" << dram_only
                   << ", error=" << toString(handle_result.error());
        (void)ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                      write_operation_id);
        timer.LogResponse("error_code=", handle_result.error());
        return tl::make_unexpected(handle_result.error());
    }

    auto handle = std::move(handle_result.value());

    auto attach_result = AttachPendingWriteHandle(pending_write_shard, ctx.key,
                                                  write_operation_id, handle);
    if (!attach_result) {
        (void)ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                      write_operation_id);
        timer.LogResponse("error_code=", attach_result.error());
        return tl::make_unexpected(attach_result.error());
    }

    auto remote_buffer_result = BuildRemoteBufferDesc(handle);
    if (!remote_buffer_result) {
        (void)ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                      write_operation_id);
        timer.LogResponse("error_code=", remote_buffer_result.error());
        return tl::make_unexpected(remote_buffer_result.error());
    }

    PreWriteResult result;
    result.remote_buffer = std::move(remote_buffer_result.value());
    result.write_operation_id = write_operation_id;
    result.handle = handle;
    timer.LogResponse("error_code=", ErrorCode::OK);
    return result;
}

tl::expected<void, ErrorCode> DataManagerV1::WriteCommit(
    std::string_view key, const UUID& write_operation_id) {
    return WriteCommitInternal(BuildKeyCtx(key), write_operation_id, true);
}

tl::expected<void, ErrorCode> DataManagerV1::WriteCommitInternal(
    const KeyCtx& ctx, const UUID& write_operation_id,
    bool received_into_dram) {
    ScopedVLogTimer timer(1, "DataManagerV1::WriteCommit");
    timer.LogRequest("key=", ctx.key);

    if (ctx.key.empty() || IsZeroUUID(write_operation_id)) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto now = std::chrono::steady_clock::now();

    auto& pending_write_shard = GetPendingWriteShard(ctx);

    auto handle_result = ValidatePendingWriteForCommit(
        pending_write_shard, ctx.key, now, write_operation_id);
    if (!handle_result) {
        const ErrorCode err = handle_result.error();
        LOG(ERROR) << "WriteCommit: pending write validation failed"
                   << ", key=" << ctx.key << ", error=" << toString(err);
        if (err == ErrorCode::LEASE_EXPIRED) {
            const auto erased = ErasePendingWriteRecord(
                pending_write_shard, ctx.key, write_operation_id);
            if (erased == PendingWriteEraseResult::Erased ||
                erased == PendingWriteEraseResult::LeaseExpired) {
                LOG(ERROR)
                    << "WriteCommit: removed expired pending write record"
                    << ", key=" << ctx.key;
            } else {
                LOG(WARNING) << "WriteCommit: expired pending write record not "
                                "found for cleanup, key="
                             << ctx.key;
            }
        }
        timer.LogResponse("error_code=", err);
        return tl::make_unexpected(err);
    }
    AllocationHandle handle = std::move(handle_result.value());
    const auto& data = handle->loc.data;
    if (received_into_dram && data.type == MemoryType::DRAM && data.buffer) {
        NotifyWriteInput(ctx.key, reinterpret_cast<void*>(data.buffer->data()),
                         data.buffer->size());
    }

    // PendingWriteRecord is erased only after Commit (see Erase below); while
    // it remains in existed_operation_key_map, another PreWrite on this key
    // gets REPLICA_IS_PROCESSING at Reserve. TieredBackend::Commit serializes
    // metadata updates on this key via its internal shard lock.
    auto commit_result = tiered_backend_->Commit(ctx.key, handle);

    const auto erased = ErasePendingWriteRecord(pending_write_shard, ctx.key,
                                                write_operation_id);
    if (erased != PendingWriteEraseResult::Erased) {
        LOG(WARNING) << "WriteCommit: pending write record already removed"
                     << " during commit, key=" << ctx.key;
    }

    if (!commit_result) {
        LOG(ERROR) << "WriteCommit: tier commit failed"
                   << ", key=" << ctx.key
                   << ", error=" << toString(commit_result.error());
        timer.LogResponse(
            "error_code=", commit_result.error(),
            "record_erased=", erased == PendingWriteEraseResult::Erased);
        return tl::make_unexpected(commit_result.error());
    }

    timer.LogResponse("error_code=", ErrorCode::OK, "record_erased=",
                      erased == PendingWriteEraseResult::Erased);
    return {};
}

tl::expected<PinKeyResponse, ErrorCode> DataManagerV1::PinKey(
    std::string_view key, std::optional<UUID> tier_id) {
    auto internal_result = PinKeyInternal(BuildKeyCtx(key), tier_id);
    if (!internal_result) {
        return tl::make_unexpected(internal_result.error());
    }
    PinKeyResponse out;
    out.remote_buffer = std::move(internal_result->remote_buffer);
    out.read_operation_id = internal_result->read_operation_id;
    return out;
}

tl::expected<DataManagerV1::PinKeyResult, ErrorCode>
DataManagerV1::PinKeyInternal(const KeyCtx& ctx, std::optional<UUID> tier_id) {
    ScopedVLogTimer timer(1, "DataManagerV1::PinKey");
    timer.LogRequest("key=", ctx.key);

    if (ctx.key.empty()) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto now = std::chrono::steady_clock::now();
    const auto deadline = now + lease_duration_;

    auto& pin_shard = GetPinnedKeyShard(ctx);

    // Active pin: bump ref_count / renew lease; no tiered_backend::Get.
    const auto bump_existing_pin =
        [&](auto it) -> tl::expected<PinKeyResult, ErrorCode> {
        // TODO:
        // PinKey forward path: DRAM-only for now; non-DRAM replica handling
        if (it->second.handle->loc.data.type != MemoryType::DRAM) {
            LOG(ERROR) << "PinKey: DRAM-only forward path, non-DRAM replica"
                       << ", key=" << ctx.key << ", error="
                       << toString(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            timer.LogResponse("error_code=",
                              ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        auto remote_buffer_result = BuildRemoteBufferDesc(it->second.handle);
        if (!remote_buffer_result) {
            timer.LogResponse("error_code=", remote_buffer_result.error());
            return tl::make_unexpected(remote_buffer_result.error());
        }
        it->second.ref_count++;
        it->second.deadline = deadline;
        auto list_it = it->second.list_it;
        list_it->second = deadline;
        pin_shard.ordered_list.splice(pin_shard.ordered_list.end(),
                                      pin_shard.ordered_list, list_it);

        PinKeyResult result;
        result.remote_buffer = std::move(remote_buffer_result.value());
        result.read_operation_id = it->second.read_operation_id;
        timer.LogResponse("error_code=", ErrorCode::OK,
                          "ref_count=", it->second.ref_count);
        return result;
    };

    // Fast path: valid pin record -> return without tiered_backend::Get.
    {
        std::unique_lock pin_shard_lock(pin_shard.mutex);
        auto record_it = pin_shard.existed_operation_key_map.find(ctx.key);
        if (record_it != pin_shard.existed_operation_key_map.end()) {
            if (record_it->second.deadline <= now) {
                pin_shard.ordered_list.erase(record_it->second.list_it);
                pin_shard.existed_operation_key_map.erase(record_it);
            } else {
                return bump_existing_pin(record_it);
            }
        }
    }

    // Slow path: Get committed object (no pin_shard_lock).
    auto handle_result = tiered_backend_->Get(ctx.key, tier_id);
    if (!handle_result) {
        if (handle_result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "PinKey: Get failed"
                       << ", key=" << ctx.key
                       << ", error=" << toString(handle_result.error());
        } else {
            VLOG(1) << "PinKey: key not found locally, key=" << ctx.key;
        }
        timer.LogResponse("error_code=", handle_result.error());
        return tl::make_unexpected(handle_result.error());
    }

    auto handle = std::move(handle_result.value());
    // PinKey forward path: DRAM-only. This check must happen on the first-pin
    // path too, not only when bumping an existing pin: otherwise a replica
    // that lives on a slower tier would either hand out an addr==0 descriptor
    // or, inside the not-yet-flushed window, a staging address that was never
    // registered with the TransferEngine. No lease is created on this path.
    if (handle->loc.data.type != MemoryType::DRAM) {
        LOG(ERROR) << "PinKey: DRAM-only forward path, non-DRAM replica"
                   << ", key=" << ctx.key << ", error="
                   << toString(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        timer.LogResponse("error_code=",
                          ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    auto remote_buffer_result = BuildRemoteBufferDesc(handle);
    if (!remote_buffer_result) {
        timer.LogResponse("error_code=", remote_buffer_result.error());
        return tl::make_unexpected(remote_buffer_result.error());
    }

    // Re-check after Get: concurrent pin -> bump; else insert new record.
    std::unique_lock pin_shard_lock(pin_shard.mutex);
    auto record_it = pin_shard.existed_operation_key_map.find(ctx.key);
    if (record_it != pin_shard.existed_operation_key_map.end()) {
        if (record_it->second.deadline <= now) {
            pin_shard.ordered_list.erase(record_it->second.list_it);
            pin_shard.existed_operation_key_map.erase(record_it);
        } else {
            return bump_existing_pin(record_it);
        }
    }

    auto list_it = pin_shard.ordered_list.emplace(pin_shard.ordered_list.end(),
                                                  ctx.key, deadline);

    const UUID read_operation_id_value = generate_uuid();
    PinnedKeyRecord record;
    record.read_operation_id = read_operation_id_value;
    record.deadline = deadline;
    record.handle = handle;
    record.ref_count = 1;
    record.list_it = list_it;
    pin_shard.existed_operation_key_map.insert_or_assign(std::string(ctx.key),
                                                         std::move(record));

    PinKeyResult result;
    result.remote_buffer = std::move(remote_buffer_result.value());
    result.read_operation_id = read_operation_id_value;
    timer.LogResponse("error_code=", ErrorCode::OK);
    return result;
}

tl::expected<void, ErrorCode> DataManagerV1::UnPinKey(
    std::string_view key, const UUID& read_operation_id) {
    return UnPinKeyInternal(BuildKeyCtx(key), read_operation_id);
}

tl::expected<void, ErrorCode> DataManagerV1::UnPinKeyInternal(
    const KeyCtx& ctx, const UUID& read_operation_id) {
    ScopedVLogTimer timer(1, "DataManagerV1::UnPinKey");
    timer.LogRequest("key=", ctx.key);

    if (ctx.key.empty() || IsZeroUUID(read_operation_id)) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto now = std::chrono::steady_clock::now();

    auto& pin_shard = GetPinnedKeyShard(ctx);
    std::unique_lock pin_shard_lock(pin_shard.mutex);

    auto record_it = pin_shard.existed_operation_key_map.find(ctx.key);
    if (record_it == pin_shard.existed_operation_key_map.end()) {
        LOG(WARNING) << "UnPinKey: no pinned key record for key: " << ctx.key;
        timer.LogResponse("error_code=", ErrorCode::OK, "idempotent=", true);
        return {};
    }
    if (record_it->second.deadline <= now) {
        pin_shard.ordered_list.erase(record_it->second.list_it);
        pin_shard.existed_operation_key_map.erase(record_it);
        timer.LogResponse("error_code=", ErrorCode::LEASE_EXPIRED);
        return tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
    }
    if (record_it->second.read_operation_id != read_operation_id) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_READ);
        return tl::make_unexpected(ErrorCode::INVALID_READ);
    }

    if (record_it->second.ref_count > 1) {
        record_it->second.ref_count--;
        timer.LogResponse("error_code=", ErrorCode::OK,
                          "ref_count=", record_it->second.ref_count);
        return {};
    }

    pin_shard.ordered_list.erase(record_it->second.list_it);
    pin_shard.existed_operation_key_map.erase(record_it);
    timer.LogResponse("error_code=", ErrorCode::OK, "ref_count=", 0);
    return {};
}

tl::expected<void, ErrorCode> DataManagerV1::TransferDataFromRemote(
    AllocationHandle handle, const std::vector<RemoteBufferDesc>& src_buffers) {
    auto submit_result = SubmitTeTransferInternal(
        handle, src_buffers, Transport::TransferRequest::READ);
    if (!submit_result) return tl::unexpected(submit_result.error());

    auto wait_result = WaitAllTransferBatches(submit_result->transfer_batches);
    if (!wait_result) {
        LOG(ERROR) << "TransferDataFromRemote: WaitAllTransferBatches failed: "
                   << toString(wait_result.error());
        return wait_result;
    }

    if (submit_result->handle->loc.data.type != MemoryType::DRAM &&
        submit_result->temp_buffer) {
        auto& loc_data = submit_result->handle->loc.data;
        void* local_ptr = reinterpret_cast<void*>(loc_data.buffer->data());
        MemoryType local_type = loc_data.type;
        size_t total_size = loc_data.buffer->size();
        auto backend = submit_result->handle->backend;

        auto copy_result =
            CopyFromDRAMBuffer(submit_result->temp_buffer.get(), local_ptr,
                               local_type, total_size, backend);
        if (!copy_result.has_value()) {
            LOG(ERROR)
                << "TransferDataFromRemote: Failed to copy from temp DRAM "
                   "buffer to destination tier";
            return tl::make_unexpected(copy_result.error());
        }
    }
    return {};
}

// ================================================================
// TE transfer internals
// ================================================================

tl::expected<DataManagerV1::TeSubmitResult, ErrorCode>
DataManagerV1::SubmitTeTransferInternal(
    const AllocationHandle& handle,
    const std::vector<RemoteBufferDesc>& remote_buffers,
    Transport::TransferRequest::OpCode opcode) {
    if (!handle) {
        LOG(ERROR) << "Invalid allocation handle";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    const auto& loc_data = handle->loc.data;
    if (!loc_data.buffer) {
        LOG(ERROR) << "Allocation handle has null buffer";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t total_data_size = loc_data.buffer->size();
    size_t total_remote_size = 0;
    for (const auto& buf : remote_buffers) total_remote_size += buf.size;
    if (total_remote_size != total_data_size) {
        LOG(ERROR) << "Remote buffers total size (" << total_remote_size
                   << ") is not equal to local data size (" << total_data_size
                   << ")";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (!IsTransferEngineReady(*transfer_engine_)) {
        LOG(ERROR) << "TransferEngine not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    void* local_ptr = reinterpret_cast<void*>(loc_data.buffer->data());
    MemoryType local_type = loc_data.type;

    void* transfer_ptr = nullptr;
    std::unique_ptr<void, void (*)(void*)> temp_buffer_owner(nullptr,
                                                             [](void*) {});

    if (opcode == Transport::TransferRequest::WRITE) {
        // WRITE opcode: TE writes local data to remote (outbound)
        auto buffer_result = PrepareDRAMTransferBuffer(
            local_ptr, local_type, total_data_size, handle->backend);
        if (!buffer_result) {
            LOG(ERROR) << "PrepareDRAMTransferBuffer failed, error: "
                       << toString(buffer_result.error());
            return tl::unexpected(buffer_result.error());
        }
        std::tie(transfer_ptr, temp_buffer_owner) =
            std::move(buffer_result.value());
    } else {
        // READ opcode: TE reads remote data into local (inbound)
        auto buffer_result =
            PrepareDRAMReceiveBuffer(local_ptr, local_type, total_data_size);
        if (!buffer_result) {
            LOG(ERROR) << "PrepareDRAMReceiveBuffer failed, error: "
                       << toString(buffer_result.error());
            return tl::unexpected(buffer_result.error());
        }
        std::tie(transfer_ptr, temp_buffer_owner) =
            std::move(buffer_result.value());
    }

    auto batches_result = SubmitTeTransferBatches(transfer_ptr, total_data_size,
                                                  remote_buffers, opcode);
    if (!batches_result) {
        LOG(ERROR) << "SubmitTeTransferInternal: SubmitTeTransferBatches "
                      "failed: "
                   << toString(batches_result.error());
        return tl::unexpected(batches_result.error());
    }

    TeSubmitResult result;
    result.transfer_batches = std::move(batches_result.value());
    result.temp_buffer = std::move(temp_buffer_owner);
    result.handle = handle;
    return result;
}

tl::expected<std::vector<std::tuple<Transport::BatchID, size_t, std::string>>,
             ErrorCode>
DataManagerV1::SubmitTeTransferBatches(
    void* transfer_ptr, size_t total_data_size,
    const std::vector<RemoteBufferDesc>& remote_buffers,
    Transport::TransferRequest::OpCode opcode) {
    if (!transfer_ptr || total_data_size == 0) {
        LOG(ERROR) << "SubmitTeTransferBatches: invalid local transfer pointer";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_map<std::string, std::vector<size_t>> segment_buffers;
    for (size_t i = 0; i < remote_buffers.size(); ++i) {
        segment_buffers[remote_buffers[i].segment_endpoint].push_back(i);
    }
    std::vector<size_t> buffer_offsets(remote_buffers.size());
    size_t off = 0;
    for (size_t i = 0; i < remote_buffers.size(); ++i) {
        buffer_offsets[i] = off;
        off += remote_buffers[i].size;
    }

    std::vector<std::tuple<Transport::BatchID, size_t, std::string>>
        submitted_batches;
    for (const auto& [endpoint, indices] : segment_buffers) {
        SegmentHandle seg = transfer_engine_->openSegment(endpoint);
        if (seg == static_cast<uint64_t>(ERR_INVALID_ARGUMENT)) {
            LOG(ERROR) << "Failed to open segment '" << endpoint << "'";
            for (const auto& [bid, n, ep] : submitted_batches) {
                CancelBatchTETask(bid, n);
            }
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }

        std::vector<Transport::TransferRequest> requests;
        requests.reserve(indices.size());
        for (size_t idx : indices) {
            const auto& buf = remote_buffers[idx];
            size_t offset = buffer_offsets[idx];
            if (offset >= total_data_size) {
                LOG(WARNING) << "Buffer offset " << offset
                             << " is out of range (total size "
                             << total_data_size << ")";
                continue;
            }
            size_t length = std::min(buf.size, total_data_size - offset);
            if (length == 0) {
                LOG(WARNING) << "Buffer length " << length << " is zero";
                continue;
            }

            Transport::TransferRequest req;
            req.opcode = opcode;
            req.source = static_cast<char*>(transfer_ptr) + offset;
            req.target_id = seg;
            req.target_offset = buf.addr;
            req.length = length;
            requests.emplace_back(req);
        }

        if (requests.empty()) {
            LOG(WARNING) << "No valid requests for segment " << endpoint;
            continue;
        }

        auto batch_result = SubmitTransferRequests(endpoint, seg, requests);
        if (!batch_result) {
            LOG(ERROR) << "Failed to submit transfer requests for segment "
                       << endpoint;
            for (const auto& [bid, n, ep] : submitted_batches) {
                CancelBatchTETask(bid, n);
            }
            return tl::unexpected(batch_result.error());
        }
        submitted_batches.emplace_back(batch_result.value(), requests.size(),
                                       endpoint);
    }

    if (submitted_batches.empty()) {
        LOG(ERROR) << "No valid batches submitted";
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }

    return submitted_batches;
}

tl::expected<std::vector<std::tuple<Transport::BatchID, size_t, std::string>>,
             ErrorCode>
DataManagerV1::SubmitTransferData(
    void* local_transfer_base, size_t total_size,
    const std::vector<RemoteBufferDesc>& peer_buffers,
    Transport::TransferRequest::OpCode opcode) {
    auto validate_result = ValidateRemoteBuffers(peer_buffers);
    if (!validate_result) {
        LOG(ERROR) << "SubmitTransferData: ValidateRemoteBuffers failed: "
                   << toString(validate_result.error());
        return tl::unexpected(validate_result.error());
    }
    size_t total_remote_size = 0;
    for (const auto& buf : peer_buffers) total_remote_size += buf.size;
    if (total_remote_size != total_size) {
        LOG(ERROR) << "SubmitTransferData: peer buffer size mismatch ("
                   << total_remote_size << " vs " << total_size << ")";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!IsTransferEngineReady(*transfer_engine_)) {
        LOG(ERROR) << "SubmitTransferData: TransferEngine not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto batches = SubmitTeTransferBatches(local_transfer_base, total_size,
                                           peer_buffers, opcode);
    if (!batches) {
        LOG(ERROR) << "SubmitTransferData: SubmitTeTransferBatches failed: "
                   << toString(batches.error());
        return tl::unexpected(batches.error());
    }
    return batches;
}

tl::expected<void, ErrorCode> DataManagerV1::TransferData(
    void* local_transfer_base, size_t total_size,
    const std::vector<RemoteBufferDesc>& peer_buffers,
    Transport::TransferRequest::OpCode opcode) {
    auto batches = SubmitTransferData(local_transfer_base, total_size,
                                      peer_buffers, opcode);
    if (!batches) {
        return tl::unexpected(batches.error());
    }
    auto wait_result = WaitAllTransferBatches(batches.value());
    if (!wait_result) {
        LOG(ERROR) << "TransferData: WaitAllTransferBatches "
                      "failed: "
                   << toString(wait_result.error());
        return wait_result;
    }
    return {};
}

async_simple::Future<tl::expected<void, ErrorCode>>
DataManagerV1::TransferDataAsync(
    void* local_transfer_base, size_t total_size,
    const std::vector<RemoteBufferDesc>& peer_buffers,
    Transport::TransferRequest::OpCode opcode) {
    if (!te_wait_pool_) {
        return MakeReadyExpectedFuture(TransferData(
            local_transfer_base, total_size, peer_buffers, opcode));
    }
    auto batches = SubmitTransferData(local_transfer_base, total_size,
                                      peer_buffers, opcode);
    if (!batches) {
        return MakeReadyExpectedFuture(tl::unexpected(batches.error()));
    }
    return WaitAllTransferBatchesAsync(std::move(batches.value()));
}

async_simple::Executor* DataManagerV1::GetCoroExecutor() const {
    if (coro_executor_pool_) {
        return coro_executor_pool_->get_executor();
    }
    return coro_io::get_global_executor();
}

tl::expected<void, ErrorCode> DataManagerV1::ValidateRemoteBuffers(
    const std::vector<RemoteBufferDesc>& buffers) {
    if (buffers.empty()) {
        LOG(ERROR) << "Empty buffers";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    for (const auto& buffer : buffers) {
        if (buffer.segment_endpoint.empty()) {
            LOG(ERROR) << "Empty segment endpoint in buffers";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (buffer.addr == 0) {
            LOG(ERROR) << "Invalid buffer address (null) in buffers";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (buffer.size == 0) {
            LOG(ERROR) << "Invalid buffer size (zero) in buffers";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    return {};
}

static tl::expected<std::unique_ptr<void, void (*)(void*)>, ErrorCode>
AllocateTempDRAMBuffer(size_t total_size) {
    auto deleter = [](void* ptr) {
        if (ptr) free_memory("", ptr);
    };
    std::unique_ptr<void, void (*)(void*)> buf(
        allocate_buffer_allocator_memory(total_size), deleter);
    if (!buf) {
        LOG(ERROR) << "Failed to allocate temporary DRAM buffer";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return buf;
}

tl::expected<std::pair<void*, std::unique_ptr<void, void (*)(void*)>>,
             ErrorCode>
DataManagerV1::PrepareDRAMTransferBuffer(void* source_ptr,
                                         MemoryType source_type,
                                         size_t total_size,
                                         TieredBackend* backend) {
    if (source_type == MemoryType::DRAM) {
        return std::make_pair(
            source_ptr,
            std::unique_ptr<void, void (*)(void*)>(nullptr, [](void*) {}));
    }

    VLOG(1) << "PrepareDRAMTransferBuffer: Source is non-DRAM (type="
            << static_cast<int>(source_type)
            << "), allocating temp DRAM buffer";

    auto buf_result = AllocateTempDRAMBuffer(total_size);
    if (!buf_result) {
        LOG(ERROR) << "Failed to allocate temp DRAM buffer";
        return tl::make_unexpected(buf_result.error());
    }
    auto temp_buffer = std::move(buf_result.value());

    DataSource temp_source;
    temp_source.buffer = std::make_unique<RefBuffer>(source_ptr, total_size);
    temp_source.type = source_type;

    DataSource temp_dst;
    temp_dst.buffer =
        std::make_unique<RefBuffer>(temp_buffer.get(), total_size);
    temp_dst.type = MemoryType::DRAM;

    const DataCopier& copier = backend->GetDataCopier();
    auto copy_result = copier.Copy(temp_source, temp_dst);
    if (!copy_result.has_value()) {
        LOG(ERROR) << "PrepareDRAMTransferBuffer: Failed to copy data from tier"
                      " to temp buffer";
        return tl::make_unexpected(copy_result.error());
    }

    VLOG(1) << "PrepareDRAMTransferBuffer: Copied " << total_size
            << " bytes from non-DRAM to temp DRAM buffer";

    void* transfer_ptr = temp_buffer.get();
    return std::make_pair(transfer_ptr, std::move(temp_buffer));
}

tl::expected<std::pair<void*, std::unique_ptr<void, void (*)(void*)>>,
             ErrorCode>
DataManagerV1::PrepareDRAMReceiveBuffer(void* dest_ptr, MemoryType dest_type,
                                        size_t total_size) {
    if (dest_type == MemoryType::DRAM) {
        return std::make_pair(dest_ptr, std::unique_ptr<void, void (*)(void*)>(
                                            nullptr, [](void*) {}));
    }

    VLOG(1) << "PrepareDRAMReceiveBuffer: Destination is non-DRAM (type="
            << static_cast<int>(dest_type) << "), allocating temp DRAM buffer";

    auto buf_result = AllocateTempDRAMBuffer(total_size);
    if (!buf_result) {
        LOG(ERROR) << "Failed to allocate temp DRAM buffer";
        return tl::make_unexpected(buf_result.error());
    }
    auto temp_buffer = std::move(buf_result.value());

    void* transfer_ptr = temp_buffer.get();
    return std::make_pair(transfer_ptr, std::move(temp_buffer));
}

tl::expected<Transport::BatchID, ErrorCode>
DataManagerV1::SubmitTransferRequests(
    const std::string& segment_endpoint, Transport::SegmentHandle seg,
    const std::vector<Transport::TransferRequest>& requests) {
    Transport::BatchID batch_id =
        transfer_engine_->allocateBatchID(requests.size());
    if (batch_id == INVALID_BATCH_ID) {
        LOG(ERROR) << "Failed to allocate batch ID";
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }

    Status submit_status = transfer_engine_->submitTransfer(batch_id, requests);
    if (!submit_status.ok()) {
        LOG(ERROR) << "Failed to submit transfers, error: "
                   << submit_status.message();
        // Tasks were never dispatched to hardware and will remain in WAITING
        // state indefinitely, so CancelBatchTETask cannot help here.
        auto free_status = transfer_engine_->freeBatchID(batch_id);
        if (!free_status.ok()) {
            LOG(WARNING) << "freeBatchID failed after submitTransfer error"
                         << ", BatchDesc may leak: " << free_status.message();
        }
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }

    return batch_id;
}

tl::expected<void, ErrorCode> DataManagerV1::WaitAllTransferBatches(
    const std::vector<std::tuple<Transport::BatchID, size_t, std::string>>&
        batches) {
    for (size_t i = 0; i < batches.size(); ++i) {
        Transport::BatchID batch_id = std::get<0>(batches[i]);
        size_t num_tasks = std::get<1>(batches[i]);
        const std::string& segment_endpoint = std::get<2>(batches[i]);
        auto wait_result =
            WaitTransferBatch(batch_id, num_tasks, segment_endpoint);
        if (!wait_result.has_value()) {
            LOG(ERROR) << "Transfer failed for segment endpoint '"
                       << segment_endpoint << "'"
                       << ", error: " << toString(wait_result.error())
                       << ", batch_id: " << batch_id << ", index: " << i
                       << ", total_batches: " << batches.size()
                       << ", num_tasks: " << num_tasks;

            // Cancel remaining batches that haven't been processed yet.
            // Note: WaitTransferBatch already freed the failed batch ID.
            for (size_t j = i + 1; j < batches.size(); ++j) {
                CancelBatchTETask(std::get<0>(batches[j]),
                                  std::get<1>(batches[j]));
            }

            return tl::make_unexpected(wait_result.error());
        }
    }

    return {};
}

async_simple::Future<tl::expected<void, ErrorCode>>
DataManagerV1::WaitAllTransferBatchesAsync(
    std::vector<std::tuple<Transport::BatchID, size_t, std::string>> batches) {
    async_simple::Executor* wait_ex = nullptr;
    {
        std::lock_guard lock(te_wait_mutex_);
        if (te_wait_stopped_.load(std::memory_order_acquire)) {
            return MakeCancelledTeWaitFuture();
        }
        if (te_wait_pool_) {
            ++te_wait_inflight_;
            wait_ex = te_wait_pool_->get_executor();
        }
    }
    if (wait_ex == nullptr) {
        return MakeReadyExpectedFuture(WaitAllTransferBatches(batches));
    }
    return LaunchExpectedLazy(WaitAllTransferBatchesCoro(std::move(batches)),
                              wait_ex, [this]() { ReleaseTeWaitInflight(); });
}

void DataManagerV1::ReleaseTeWaitInflight() {
    std::lock_guard lock(te_wait_mutex_);
    --te_wait_inflight_;
    if (te_wait_inflight_ == 0) {
        te_wait_cv_.notify_all();
    }
}

bool DataManagerV1::IsTeBatchFullyDrained(Transport::BatchID batch_id,
                                          size_t num_tasks, bool uses_tent) {
    for (size_t i = 0; i < num_tasks; ++i) {
        TransferStatus status;
        Status s = transfer_engine_->getTransferStatus(batch_id, i, status);
        if (!s.ok()) return false;
        if (status.s == TransferStatusEnum::COMPLETED ||
            status.s == TransferStatusEnum::FAILED) {
            continue;
        }
        // TENT can retain CANCELED/TIMEOUT after all slices have resolved.
        // Classic MultiTransport::getTransferStatus reports TIMEOUT from an
        // overdue slice timestamp before success+failed reaches slice_count.
        // That timeout does not establish that buffers can be released.
        if (uses_tent && (status.s == TransferStatusEnum::CANCELED ||
                          status.s == TransferStatusEnum::TIMEOUT)) {
            continue;
        }
        return false;
    }
    return true;
}

DataManagerV1::TeBatchPollResult DataManagerV1::PollTransferBatchOnce(
    Transport::BatchID batch_id, size_t num_tasks,
    const std::string& segment_endpoint,
    std::chrono::steady_clock::time_point start_time) {
    auto now = std::chrono::steady_clock::now();
    auto elapsed =
        std::chrono::duration_cast<std::chrono::seconds>(now - start_time)
            .count();
    if (elapsed >= kTeWaitTimeoutSeconds) {
        LOG(ERROR) << "WaitTransferBatch: Timeout after " << elapsed
                   << " seconds for batch " << batch_id
                   << " for segment endpoint '" << segment_endpoint << "'";
        return TeBatchPollResult::kFailed;
    }

    bool all_completed = true;
    for (size_t i = 0; i < num_tasks; ++i) {
        TransferStatus status;
        Status s = transfer_engine_->getTransferStatus(batch_id, i, status);
        if (!s.ok()) {
            LOG(ERROR) << "Failed to get transfer status for task " << i
                       << " for batch " << batch_id << " for segment endpoint '"
                       << segment_endpoint << "', error: " << s.message();
            return TeBatchPollResult::kFailed;
        }

        if (status.s == TransferStatusEnum::COMPLETED) {
            continue;
        }
        if (status.s == TransferStatusEnum::FAILED ||
            status.s == TransferStatusEnum::CANCELED ||
            status.s == TransferStatusEnum::INVALID ||
            status.s == TransferStatusEnum::TIMEOUT) {
            LOG(ERROR) << "Transfer task " << i << " for batch " << batch_id
                       << " for segment endpoint '" << segment_endpoint
                       << "' failed with status " << static_cast<int>(status.s);
            return TeBatchPollResult::kFailed;
        }
        all_completed = false;
    }

    if (all_completed) {
        VLOG(1) << "All transfers completed for batch " << batch_id
                << " for segment endpoint '" << segment_endpoint << "'";
        return TeBatchPollResult::kCompleted;
    }
    return TeBatchPollResult::kPending;
}

tl::expected<void, ErrorCode> DataManagerV1::WaitTransferBatch(
    Transport::BatchID batch_id, size_t num_tasks,
    const std::string& segment_endpoint) {
    auto start_time = std::chrono::steady_clock::now();
    while (true) {
        auto poll = PollTransferBatchOnce(batch_id, num_tasks, segment_endpoint,
                                          start_time);
        if (poll == TeBatchPollResult::kFailed) {
            LOG(ERROR) << "Transfer failed in batch_id " << batch_id;
            CancelBatchTETask(batch_id, num_tasks);
            return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
        }
        if (poll == TeBatchPollResult::kCompleted) {
            transfer_engine_->freeBatchID(batch_id);
            return {};
        }
        std::this_thread::sleep_for(kTeWaitPollInterval);
    }
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
DataManagerV1::WaitTransferBatchCoro(Transport::BatchID batch_id,
                                     size_t num_tasks,
                                     std::string segment_endpoint) {
    auto start_time = std::chrono::steady_clock::now();
    while (true) {
        if (te_wait_stopped_.load(std::memory_order_acquire)) {
            LOG(WARNING) << "WaitTransferBatchCoro cancelled by shutdown"
                         << ", batch_id=" << batch_id;
            co_await CancelBatchTETaskCoro(batch_id, num_tasks);
            co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        auto poll = PollTransferBatchOnce(batch_id, num_tasks, segment_endpoint,
                                          start_time);
        if (poll == TeBatchPollResult::kFailed) {
            LOG(ERROR) << "Transfer failed in batch_id " << batch_id;
            co_await CancelBatchTETaskCoro(batch_id, num_tasks);
            co_return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
        if (poll == TeBatchPollResult::kCompleted) {
            transfer_engine_->freeBatchID(batch_id);
            co_return tl::expected<void, ErrorCode>{};
        }
        (void)co_await coro_io::sleep_for(kTeWaitPollInterval);
    }
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
DataManagerV1::WaitAllTransferBatchesCoro(
    std::vector<std::tuple<Transport::BatchID, size_t, std::string>> batches) {
    for (size_t i = 0; i < batches.size(); ++i) {
        Transport::BatchID batch_id = std::get<0>(batches[i]);
        size_t num_tasks = std::get<1>(batches[i]);
        auto wait_result = co_await WaitTransferBatchCoro(
            batch_id, num_tasks, std::get<2>(batches[i]));
        if (!wait_result) {
            LOG(ERROR) << "Transfer failed for segment endpoint '"
                       << std::get<2>(batches[i]) << "'"
                       << ", error: " << toString(wait_result.error())
                       << ", batch_id: " << batch_id << ", index: " << i
                       << ", total_batches: " << batches.size()
                       << ", num_tasks: " << num_tasks;
            co_await CancelTeWaitBatchesCoro(batches, i + 1);
            co_return tl::unexpected(wait_result.error());
        }
    }
    co_return tl::expected<void, ErrorCode>{};
}

// Classic TE requires is_finished=true on every task (COMPLETED/FAILED).
// TENT additionally reports resolved tasks as CANCELED/TIMEOUT. There is no
// cancel API here, so use the backend-specific drain check before freeBatchID
// or returning to a caller that may release the associated buffers. A timeout
// reports stalled cleanup; it cannot establish that memory is safe to free.
void DataManagerV1::CancelBatchTETask(Transport::BatchID batch_id,
                                      size_t num_tasks) {
    const bool uses_tent = transfer_engine_->isUsingTent();
    auto next_report = std::chrono::steady_clock::now() +
                       std::chrono::seconds(kTeDrainTimeoutSeconds);
    while (true) {
        if (IsTeBatchFullyDrained(batch_id, num_tasks, uses_tent)) {
            break;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_report) {
            LOG(ERROR) << "CancelBatchTETask: still waiting for batch "
                       << batch_id << " — retaining buffers until tasks finish";
            next_report = now + std::chrono::seconds(kTeDrainTimeoutSeconds);
        }
        std::this_thread::sleep_for(kTeWaitPollInterval);
    }
    transfer_engine_->freeBatchID(batch_id);
}

async_simple::coro::Lazy<void> DataManagerV1::CancelBatchTETaskCoro(
    Transport::BatchID batch_id, size_t num_tasks) {
    const bool uses_tent = transfer_engine_->isUsingTent();
    auto next_report = std::chrono::steady_clock::now() +
                       std::chrono::seconds(kTeDrainTimeoutSeconds);
    while (true) {
        if (IsTeBatchFullyDrained(batch_id, num_tasks, uses_tent)) {
            break;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_report) {
            LOG(ERROR) << "CancelBatchTETaskCoro: still waiting for batch "
                       << batch_id << " — retaining buffers until tasks finish";
            next_report = now + std::chrono::seconds(kTeDrainTimeoutSeconds);
        }
        (void)co_await coro_io::sleep_for(kTeWaitPollInterval);
    }
    transfer_engine_->freeBatchID(batch_id);
}

async_simple::coro::Lazy<void> DataManagerV1::CancelTeWaitBatchesCoro(
    const std::vector<std::tuple<Transport::BatchID, size_t, std::string>>&
        batches,
    size_t from_index) {
    for (size_t j = from_index; j < batches.size(); ++j) {
        co_await CancelBatchTETaskCoro(std::get<0>(batches[j]),
                                       std::get<1>(batches[j]));
    }
}

tl::expected<void, ErrorCode> DataManagerV1::CopyFromDRAMBuffer(
    void* temp_buffer, void* dest_ptr, MemoryType dest_type, size_t total_size,
    TieredBackend* backend) {
    VLOG(1) << "Copying from temp DRAM to non-DRAM tier";

    DataSource temp_src;
    temp_src.buffer = std::make_unique<RefBuffer>(temp_buffer, total_size);
    temp_src.type = MemoryType::DRAM;

    DataSource temp_dst;
    temp_dst.buffer = std::make_unique<RefBuffer>(dest_ptr, total_size);
    temp_dst.type = dest_type;

    const DataCopier& copier = backend->GetDataCopier();
    auto copy_result = copier.Copy(temp_src, temp_dst);
    if (!copy_result.has_value()) {
        LOG(ERROR) << "Failed to copy data from temp buffer to tier";
        return tl::make_unexpected(copy_result.error());
    }

    VLOG(1) << "Copied " << total_size
            << " bytes from temp DRAM buffer to non-DRAM tier";
    return {};
}

// ================================================================
// Buffer helpers
// ================================================================
std::vector<RemoteBufferDesc> DataManagerV1::SlicesToRemoteBufferDescs(
    const std::vector<Slice>& slices) const {
    std::vector<RemoteBufferDesc> buffers;
    buffers.reserve(slices.size());
    for (const auto& s : slices) {
        RemoteBufferDesc buf;
        buf.segment_endpoint = local_transfer_config_.te_endpoint;
        buf.addr = reinterpret_cast<uintptr_t>(s.ptr);
        buf.size = s.size;
        buffers.push_back(std::move(buf));
    }
    return buffers;
}

// ================================================================
// Delete / Exist
// ================================================================

tl::expected<std::pair<UUID, uint64_t>, ErrorCode> DataManagerV1::Query(
    std::string_view key) {
    auto handle = tiered_backend_->Get(key);
    if (!handle) {
        if (handle.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to query key: " << key
                       << ", error: " << toString(handle.error());
        }
        return tl::unexpected(handle.error());
    }
    auto& loc = handle.value()->loc;
    UUID segment_id = loc.tier ? loc.tier->GetTierId() : UUID{0, 0};
    uint64_t object_size = loc.data.buffer ? loc.data.buffer->size() : 0;
    return std::make_pair(segment_id, object_size);
}

tl::expected<size_t, ErrorCode> DataManagerV1::QueryObjectSize(
    std::string_view key) {
    auto info = Query(key);
    if (!info) {
        LOG(ERROR) << "Failed to query object size for key: " << key
                   << ", error: " << toString(info.error());
        return tl::unexpected(info.error());
    }
    return info.value().second;
}

tl::expected<void, ErrorCode> DataManagerV1::Delete(std::string_view key,
                                                    std::optional<UUID> tier_id,
                                                    bool notify_master) {
    ScopedVLogTimer timer(1, "DataManagerV1::Delete");
    timer.LogRequest("key=", key);

    // NOTE (weak delete semantics):
    // TieredBackend::Delete only removes the metadata entry (or a replica
    // entry) from the in-memory index. It does NOT directly free underlying
    // memory. The actual buffer lifetime is still governed by
    // AllocationHandle's RAII reference counting.
    auto result = tiered_backend_->Delete(key, tier_id, notify_master);
    if (!result.has_value()) {
        LOG(ERROR) << "Failed to delete key: " << key;
        timer.LogResponse("error_code=", result.error());
        return tl::make_unexpected(result.error());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return {};
}

bool DataManagerV1::Exist(std::string_view key,
                          std::optional<UUID> tier_id) const {
    return tiered_backend_->Exist(key, tier_id);
}

tl::expected<long, ErrorCode> DataManagerV1::RemoveAll() {
    ScopedVLogTimer timer(1, "DataManagerV1::RemoveAll");

    if (!tiered_backend_) {
        LOG(ERROR) << "RemoveAll: tiered_backend_ is null";
        timer.LogResponse("error_code=", ErrorCode::INTERNAL_ERROR);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto result = tiered_backend_->RemoveAll();
    if (!result.has_value()) {
        LOG(ERROR) << "tiered_backend_->RemoveAll failed"
                   << ", error_code=" << result.error();
        timer.LogResponse("error_code=", result.error());
        return tl::make_unexpected(result.error());
    }

    timer.LogResponse("error_code=", ErrorCode::OK,
                      "removed_keys=", result.value());
    return result.value();
}

void DataManagerV1::ForEachKeyBatch(
    const std::function<bool(std::vector<ReplicaLocation>&&)>& callback) const {
    if (tiered_backend_) {
        tiered_backend_->ForEachKeyBatch(callback);
    }
}

AccessStats DataManagerV1::GetHotKeyStats(
    std::optional<size_t> hot_key_num) const {
    if (!tiered_backend_) return {};
    return tiered_backend_->GetHotKeyStats(hot_key_num);
}

std::vector<UUID> DataManagerV1::GetReplicaTierIds(std::string_view key) const {
    if (!tiered_backend_) return {};
    return tiered_backend_->GetReplicaTierIds(key);
}

// ================================================================
// utilities
// ================================================================

// If a client attempts to access data via a read route and the data is not
// found locally, it calls this function to rectify the stale route in master.
void DataManagerV1::RectifyReadRoute(std::string_view key,
                                     std::optional<UUID> tier_id) {
    if (!rectify_wrong_route_fn_) return;

    tiered_backend_->conditionalExecute(
        key, tier_id, []() {},
        [this, key, tier_id]() {
            LOG(WARNING) << "RectifyReadRoute: key not found locally"
                         << (tier_id.has_value()
                                 ? " on tier " +
                                       std::to_string(tier_id.value().first) +
                                       "_" +
                                       std::to_string(tier_id.value().second)
                                 : "")
                         << ", removing replica from master for key: " << key;
            rectify_wrong_route_fn_(key, tier_id);
        });
}

void DataManagerV1::SetRectifyCallback(RectifyRouteCallback fn) {
    rectify_wrong_route_fn_ = std::move(fn);
}

std::vector<TierView> DataManagerV1::GetTierViews() const {
    return tiered_backend_->GetTierViews();
}

}  // namespace mooncake
