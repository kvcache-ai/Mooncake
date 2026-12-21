#include "file_storage.h"

#include <future>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "aligned_client_buffer.h"
#include "storage_backend.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "client_metric.h"
#include "common/client_buffer_allocation.h"
#include "config/bucket_backend_config.h"
#include "config/hugepage_config.h"
#include "device/accelerator_registry.h"
#ifdef USE_URING
#include "file_interface.h"
#endif

namespace mooncake {

namespace {

class CpuStreamingTarget final : public ssd_offload::WriteTarget {
   public:
    explicit CpuStreamingTarget(std::vector<Slice> destinations)
        : destinations_(std::move(destinations)) {}
    ssd_offload::Error Write(const ssd_offload::ReadChunk& chunk,
                             ssd_offload::SlotBuffer buffer) noexcept override {
        for (const auto& fragment : chunk.fragments) {
            const auto& destination = fragment.destination;
            if (destination.destination_index >= destinations_.size())
                return ssd_offload::Error::kInvalidArgument;
            const auto& slice = destinations_[destination.destination_index];
            if (destination.offset > slice.size ||
                destination.length > slice.size - destination.offset ||
                fragment.buffer_offset > buffer.capacity ||
                destination.length > buffer.capacity - fragment.buffer_offset)
                return ssd_offload::Error::kInvalidArgument;
            std::memcpy(static_cast<std::byte*>(slice.ptr) + destination.offset,
                        buffer.data + fragment.buffer_offset,
                        destination.length);
        }
        return ssd_offload::Error::kOk;
    }

   private:
    const std::vector<Slice> destinations_;
};

// syncfs for every failure except a data or metadata read: reads leave the
// log nothing to write (measured: they alone never shut XFS down), and one
// bad file would otherwise flush the whole filesystem on every failed read.
bool CheckNeedsSyncfs(const char* op) {
    const std::string_view op_name(op);
    return op_name != "preadv" && op_name != "read";
}

void AppendFlightKeyUint64(std::string& destination, uint64_t value) {
    for (size_t byte = 0; byte < sizeof(value); ++byte) {
        destination.push_back(static_cast<char>((value >> (byte * 8)) & 0xff));
    }
}

std::optional<std::string> BuildColdReadFlightKey(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    if (keys.empty() || keys.size() != sizes.size()) return std::nullopt;

    std::vector<size_t> order(keys.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(),
              [&](size_t lhs, size_t rhs) { return keys[lhs] < keys[rhs]; });

    size_t encoded_size = sizeof(uint64_t);
    for (const auto& key : keys) {
        encoded_size += 2 * sizeof(uint64_t) + key.size();
    }
    std::string flight_key;
    flight_key.reserve(encoded_size);
    AppendFlightKeyUint64(flight_key, keys.size());
    for (size_t i = 0; i < order.size(); ++i) {
        const size_t index = order[i];
        if (i > 0 && keys[order[i - 1]] == keys[index]) {
            // AllocateBatch's slice table is keyed by object key, so duplicate
            // keys do not have an unambiguous one-to-one pointer mapping.
            return std::nullopt;
        }
        AppendFlightKeyUint64(flight_key, keys[index].size());
        flight_key.append(keys[index]);
        AppendFlightKeyUint64(flight_key, static_cast<uint64_t>(sizes[index]));
    }
    return flight_key;
}

std::vector<OffloadTaskItem> BuildOffloadTasksFromStorageKeys(
    const std::vector<std::string>& storage_keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(storage_keys.size());
    for (size_t i = 0; i < storage_keys.size(); ++i) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(storage_keys[i]);
        const int64_t size =
            i < metadatas.size() ? metadatas[i].data_size : int64_t{0};
        tasks.push_back(OffloadTaskItem{.tenant_id = tenant_id.value(),
                                        .key = std::move(key),
                                        .size = size,
                                        .token = {}});
    }
    return tasks;
}

// Allocates the staging buffer. MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE moves it
// onto the MC_STORE_USE_HUGEPAGE HugeTLB path (MC_STORE_HUGEPAGE_SIZE pages):
// the buffer is registered with the NIC, and NICs that budget
// memory-registration translations per 4 KiB page (e.g. ionic) cannot
// register a multi-GiB base-page buffer. As for the HugeTLB global segment,
// an explicit request never falls back to base pages. When the switch is
// ignored, the allocation is the same as without it.
std::shared_ptr<AlignedClientBufferAllocator> CreateStagingBufferAllocator(
    const FileStorageConfig& config, const std::string& protocol,
    bool (*uring_supported)()) {
    bool use_hugepage = config.staging_use_hugepage;
    if (use_hugepage && !HugepageConfig::IsEnabledFromEnvironment()) {
        LOG(WARNING) << "Ignoring MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE: "
                        "MC_STORE_USE_HUGEPAGE is not set, so the SSD offload "
                        "staging buffer keeps base pages";
        use_hugepage = false;
    }
    if (use_hugepage &&
        AlignedClientBufferAllocator::uses_protocol_allocator(protocol)) {
        LOG(WARNING) << "Ignoring MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE: "
                        "protocol "
                     << protocol << " allocates the staging buffer itself";
        use_hugepage = false;
    }
    if (!use_hugepage) {
        return AlignedClientBufferAllocator::create(
            config.local_buffer_size, protocol, /*use_hugepage=*/false,
            FileStorage::NeedsDirectIOMemory(config, uring_supported));
    }
    if (config.local_buffer_size <= 0) {
        const std::string message =
            "Invalid MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES=" +
            std::to_string(config.local_buffer_size) +
            ": the HugeTLB staging buffer "
            "(MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE) needs a positive size";
        LOG(ERROR) << message;
        throw std::invalid_argument(message);
    }

    const size_t usable = static_cast<size_t>(config.local_buffer_size);
    const size_t page_size = get_hugepage_size_from_env();
    const size_t mapped = align_up(usable, page_size);
    const size_t pages = mapped / page_size;
    auto allocator = AlignedClientBufferAllocator::create(
        usable, protocol, /*use_hugepage=*/true);
    if (!allocator) {
        const std::string message =
            "Failed to allocate the " + std::to_string(usable) +
            "-byte SSD offload staging buffer from HugeTLB pages "
            "(MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE): it needs " +
            std::to_string(pages) +
            " free pages in /sys/kernel/mm/hugepages/hugepages-" +
            std::to_string(page_size / 1024) +
            "kB. Reserve them or unset MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE";
        LOG(ERROR) << message;
        throw std::runtime_error(message);
    }
    if (is_mmap_arena_allocation(allocator->getBase())) {
        // The arena pool is a HugeTLB mapping of the same page size, and the
        // buffer takes only its own bytes from it.
        LOG(INFO) << "SSD offload staging buffer: " << usable
                  << " bytes from the mmap arena's " << page_size / 1024
                  << " kB HugeTLB pool";
        return allocator;
    }
    LOG(INFO) << "SSD offload staging buffer: " << mapped << " bytes mapped in "
              << pages << " HugeTLB pages of " << page_size / 1024 << " kB";
    if (mapped != usable) {
        LOG(WARNING) << "MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES=" << usable
                     << " is not a multiple of the " << page_size / 1024
                     << " kB hugepage size: the staging buffer maps " << mapped
                     << " bytes, " << usable << " of them usable and "
                     << mapped - usable << " wasted";
    }
    return allocator;
}

}  // namespace

bool FileStorageHeartbeatSchedule::ShouldRunMaintenance(
    Clock::time_point now) const {
    return now >= next_maintenance_;
}

void FileStorageHeartbeatSchedule::RecordMaintenance(
    Clock::time_point now, Clock::duration regular_interval) {
    next_maintenance_ = now + regular_interval;
}

void FileStorageHeartbeatSchedule::RecordFailure() { busy_until_ = {}; }

FileStorageHeartbeatSchedule::Clock::time_point
FileStorageHeartbeatSchedule::NextPoll(Clock::time_point now, bool productive,
                                       Clock::duration regular_interval,
                                       Clock::duration busy_interval) {
    if (productive) {
        busy_until_ = now + regular_interval;
        return now;
    }
    if (now < busy_until_) {
        return std::min(now + busy_interval, next_maintenance_);
    }
    return next_maintenance_;
}

bool FileStorage::NeedsDirectIOMemory(const FileStorageConfig& config,
                                      bool (*uring_supported)()) {
#ifdef USE_URING
    if (config.use_uring) {
        const bool supported =
            uring_supported ? uring_supported() : UringFile::is_supported();
        if (supported) {
            return true;
        }
    }
#else
    (void)uring_supported;
#endif
    if (config.storage_backend_type == StorageBackendType::kBucket) {
        const auto bucket_config = BucketBackendConfig::FromEnvironment();
        if (bucket_config.has_value() && bucket_config->aligned_direct_write) {
            return true;
        }
    }
    return false;
}

FileStorage::DiskErrorAction FileStorage::ClassifyDiskErrno(int err) {
    switch (err) {
        case ENODEV:
        case ENXIO:
        case EROFS:
        case ESHUTDOWN:
            return DiskErrorAction::kFence;
        case EIO:
        case EUCLEAN:
        case EBADMSG:
        case ENODATA:
        case EREMOTEIO:
        case EILSEQ:
        case ETIMEDOUT:
        case ENOLINK:
            return DiskErrorAction::kCheckFilesystem;
        default:
            return DiskErrorAction::kIgnore;
    }
}

FileStorage::FileStorage(const FileStorageConfig& config,
                         std::shared_ptr<Client> client,
                         const std::string& local_rpc_addr,
                         SsdMetric* ssd_metric)
#ifdef USE_URING
    : FileStorage(config, std::move(client), local_rpc_addr, ssd_metric,
                  UringFile::is_supported) {
}

FileStorage::FileStorage(const FileStorageConfig& config,
                         std::shared_ptr<Client> client,
                         const std::string& local_rpc_addr,
                         SsdMetric* ssd_metric, bool (*uring_supported)())
#endif
    : config_(config),
      client_(client),
      ssd_metric_(ssd_metric),
      local_rpc_addr_(local_rpc_addr),
      pinned_buffer_pool_(std::make_unique<PinnedBufferPool>()) {
    if (!config_.Validate()) {
        throw std::invalid_argument("Invalid FileStorage configuration");
    }
    client_buffer_allocator_ = CreateStagingBufferAllocator(
        config, client ? client->GetProtocol() : "",
#ifdef USE_URING
        uring_supported
#else
        nullptr
#endif
    );
    if (!client_buffer_allocator_) {
        LOG(ERROR) << "Failed to allocate FileStorage staging buffer of size "
                   << config.local_buffer_size;
        throw std::runtime_error(
            "Failed to allocate FileStorage staging buffer");
    }

#ifdef USE_URING
    if (config_.use_uring && !uring_supported()) {
        LOG(ERROR) << "MOONCAKE_OFFLOAD_USE_URING is set but io_uring is "
                      "unavailable; using POSIX file I/O";
        config_.use_uring = false;
    }
#endif

    if (config.pinned_restore_arena_size > 0) {
        if (config_.use_uring) {
            LOG(WARNING) << "Pinned SSD restore is disabled with io_uring";
        } else if (!client ||
                   !client->CanUseLocalMemcpy(client->GetSegmentEndpoint())) {
            LOG(WARNING)
                << "Pinned SSD restore is disabled: local memcpy unavailable";
        } else {
            auto buffer = PinnedBufferPool::AllocatePinned(
                static_cast<size_t>(config.pinned_restore_arena_size));
            if (buffer.pinned_host.addr) {
                pinned_restore_arena_ = std::move(buffer);
                pinned_restore_arena_allocator_ = ClientBufferAllocator::create(
                    pinned_restore_arena_.data, pinned_restore_arena_.capacity,
                    client->GetProtocol());
                LOG(INFO) << "Initialized pinned SSD restore arena, size="
                          << pinned_restore_arena_.capacity;
            } else {
                LOG(WARNING) << "Failed to allocate pinned SSD restore arena";
            }
        }
    }

    auto create_storage_backend_result = CreateStorageBackend(config_);
    if (!create_storage_backend_result) {
        LOG(ERROR) << "Failed to create storage backend";
        throw std::runtime_error("Failed to create storage backend");
    }

    storage_backend_ = create_storage_backend_result.value();
    auto bucket_backend =
        std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_);
    streaming_bucket_ready_ =
        config_.streaming_read.enabled && client_buffer_allocator_ != nullptr &&
        config_.local_buffer_size > 0 &&
        config_.streaming_read.Validate(
            static_cast<uint64_t>(config_.local_buffer_size)) &&
        bucket_backend != nullptr;
    if (bucket_backend && client_) {
        bucket_backend->SetBucketEvictionHandler(
            [this](const auto& keys, const auto& ends) {
                return client_->BatchEvictLocalDiskBuckets(keys, ends);
            });
    }
    if (auto distributed_backend =
            std::dynamic_pointer_cast<DistributedStorageBackend>(
                storage_backend_)) {
        config_.enable_dfs = !distributed_backend->UsesObjectStorage() ||
                             distributed_backend->UsesKvcs();
        if (config_.enable_dfs && client_) {
            client_->SetDfsStorageBackend(distributed_backend);
        }
    }

    for (auto& path : ResolveOffloadDiskPaths(config_.storage_filepath)) {
        if (path.empty()) continue;
        const int fd = ::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        PLOG_IF(WARNING, fd < 0) << "open " << path;
        disk_roots_.push_back(DiskRoot{std::move(path), fd});
    }
    storage_backend_->SetDiskErrorObserver(
        [this](int err, const char* op) { OnDiskError(err, op); });
    // Export 0 from the start: an unset gauge has no series at all.
    if (ssd_metric_) ssd_metric_->ssd_disk_fenced.update(0);

    // Register the client buffer with the process-wide io_uring fixed-buffer
    // mechanism. This must happen before any I/O threads start so that they
    // can lazily pick up the registration on their first I/O call.
#ifdef USE_URING
    if (config_.use_uring) {
        auto aligned_allocator =
            std::static_pointer_cast<AlignedClientBufferAllocator>(
                client_buffer_allocator_);
        if (aligned_allocator) {
            void* base_ptr = aligned_allocator->get_base_pointer();
            size_t size = aligned_allocator->get_total_size();
            if (UringFile::register_global_buffer(base_ptr, size)) {
                uring_buffer_registered_ = true;
                LOG(INFO) << "Successfully registered buffer with UringFile: "
                          << "base=" << base_ptr << ", size=" << size;
            } else {
                LOG(WARNING) << "Failed to register buffer with UringFile";
            }
        }
    }
#endif
}

FileStorage::~FileStorage() {
    if (!Shutdown())
        LOG(ERROR) << "FileStorage shutdown retained a registered arena";
#ifdef USE_URING
    // client_buffer_allocator_ frees the staging buffer after this body, so
    // unpin it here: the source registration and every I/O thread's clone of
    // it would otherwise keep the freed pages pinned for the process lifetime.
    // The owner stops issuing I/O through this FileStorage before destroying
    // it.
    if (uring_buffer_registered_) UringFile::unregister_global_buffer();
#endif
    for (const auto& root : disk_roots_) {
        if (root.fd >= 0) ::close(root.fd);
    }
}

tl::expected<void, ErrorCode> FileStorage::Shutdown() {
    std::lock_guard shutdown_lock(shutdown_mutex_);
    LOG(INFO) << "Shutdown FileStorage...";
    draining_.store(true);
    {
        std::unique_lock streaming_lock(streaming_mutex_);
        streaming_stopped_ = true;
        streaming_reads_.reset();
    }
    if (background_scheduler_) {
        // Stop() drains in-flight callbacks and makes subsequent Enable()
        // calls no-ops; keep timer handles intact until ~FileStorage() so
        // concurrent I/O threads calling WakeHeartbeat() cannot race with
        // reset().
        background_scheduler_->Stop();
    }
    if (storage_backend_) {
        storage_backend_->StopOffloadWorkers();
    }
    // A metadata rescan can still be reading through the storage backend.
    if (rescan_future_.valid()) rescan_future_.wait();
    if (staging_registered_) {
        auto result = client_->unregisterLocalMemory(
            client_buffer_allocator_->getBase(), true);
        if (!result && result.error() != ErrorCode::NOT_REGISTERED) {
            shutdown_error_ = result.error();
            LOG(ERROR) << "Retaining FileStorage staging arena after "
                          "unregister failure";
            // Keep the intentionally retained arena reachable from a static
            // root so LeakSanitizer does not report it as an unintentional
            // leak, while never destroying the vector at process exit.
            static std::mutex retained_arenas_mutex;
            static auto* retained_arenas =
                new std::vector<std::shared_ptr<ClientBufferAllocator>>();
            std::lock_guard arena_lock(retained_arenas_mutex);
            retained_arenas->push_back(std::move(client_buffer_allocator_));
        }
        staging_registered_ = false;
    }
    // All owned workers have stopped. Release this strong owner while the
    // staging allocator is still alive, so Client's destructor can drain TE.
    client_.reset();
    if (shutdown_error_ != ErrorCode::OK)
        return tl::unexpected(shutdown_error_);
    return {};
}

tl::expected<void, ErrorCode> FileStorage::Init() {
    auto register_memory_result = RegisterLocalMemory();
    if (!register_memory_result) {
        LOG(ERROR) << "Failed to register local memory: "
                   << register_memory_result.error();
        return register_memory_result;
    }
    auto init_storage_backend_result = storage_backend_->Init();
    if (!init_storage_backend_result) {
        LOG(ERROR) << "Failed to init storage backend: "
                   << init_storage_backend_result.error();
        return init_storage_backend_result;
    }
    if (config_.enable_dfs) {
        background_scheduler_.emplace(1);
        client_buffer_gc_timer_ = background_scheduler_->CreateTimer(
            [this](TimerScheduler::Timer& self) {
                RunClientBufferGC();
                self.Enable(std::chrono::seconds(
                    config_.client_buffer_gc_interval_seconds));
            });
        client_buffer_gc_timer_->Enable();
        background_scheduler_->Start();
        return {};
    }
    auto enable_offloading_result = IsEnableOffloading();
    if (enable_offloading_result.has_value()) {
        LOG(INFO) << "IsEnableOffloading result: "
                  << (enable_offloading_result.value() ? "true" : "false");
    } else {
        LOG(INFO) << "IsEnableOffloading result: error: "
                  << enable_offloading_result.error();
    }
    if (!enable_offloading_result) {
        LOG(ERROR) << "Failed to get enable persist result, error : "
                   << enable_offloading_result.error();
        return tl::make_unexpected(enable_offloading_result.error());
    }
    {
        MutexLocker locker(&offloading_mutex_);
        enable_offloading_ = enable_offloading_result.value();
        auto mount_file_storage_result =
            client_->MountLocalDiskSegment(enable_offloading_, local_rpc_addr_);
        if (!mount_file_storage_result) {
            LOG(ERROR) << "Failed to mount file storage: "
                       << mount_file_storage_result.error();
            return mount_file_storage_result;
        }
    }
    // Report configured SSD capacity to Master so it can populate
    // file_total_capacity_ (the denominator in "SSD Storage: X / Y").
    // Called once at init; old Masters that lack this RPC will log an error
    // but FileStorage continues normally.
    if (config_.total_size_limit > 0) {
        auto cap_result = client_->ReportSsdCapacity(config_.total_size_limit);
        if (!cap_result) {
            LOG(WARNING) << "ReportSsdCapacity failed (old Master?): "
                         << cap_result.error();
        }
    }

    cold_write_journal_ =
        std::make_unique<ColdWriteJournal>(config_.storage_filepath);
    auto journal_initialized = cold_write_journal_->Init();
    if (!journal_initialized) return journal_initialized;
    // Backend Init has restored the object index, and no new writes are active.
    // Keep published recovery tokens; discard tokens with no committed file.
    auto entries = cold_write_journal_->List();
    if (!entries) return tl::make_unexpected(entries.error());
    for (const auto& [key, request] : *entries) {
        auto canceled = CancelUnpublishedColdWrite(request);
        if (!canceled) return canceled;
    }

    auto scan_meta_result = storage_backend_->ScanMeta(
        [this](const std::vector<std::string>& keys,
               std::vector<StorageObjectMetadata>& metadatas) {
            for (auto& metadata : metadatas) {
                metadata.transport_endpoint = local_rpc_addr_;
            }
            auto add_object_result = RecoverOffloadedObjects(keys, metadatas);
            if (!add_object_result) {
                LOG(ERROR) << "Failed to add object to master: "
                           << add_object_result.error();
                return add_object_result.error();
            }
            return ErrorCode::OK;
        });

    if (!scan_meta_result) {
        if (scan_meta_result.error() ==
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            scan_meta_result.error() == ErrorCode::RPC_FAIL ||
            scan_meta_result.error() == ErrorCode::INTERNAL_ERROR) {
            // A restarted owner may mount before the old incarnation expires.
            // Reuse the existing heartbeat rescan retry after that fence opens.
            metadata_resync_pending_.store(true);
        } else if (config_.enable_dfs &&
                   scan_meta_result.error() == ErrorCode::NOT_SUPPORTED) {
            LOG(INFO) << "Currently, DFS backend does not support ScanMeta; "
                         "skip re-registering offloaded objects";
        } else {
            LOG(ERROR) << "Failed to scan meta and send to master: "
                       << scan_meta_result.error();
            return scan_meta_result;
        }
    }
    // Replicas of an earlier incarnation make the master's answers
    // untrustworthy, so reclaim stays off on a non-empty directory.
    if (auto bucket_backend =
            std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_);
        bucket_backend && config_.reclaim_interval_seconds != 0) {
        auto store_metadata = bucket_backend->GetStoreMetadata();
        if (!store_metadata || store_metadata->total_keys != 0) {
            reclaim_disabled_ = true;
            LOG(WARNING) << "Reclaim of removed objects is disabled: the "
                            "offload directory was not empty at start";
        }
    }

    LOG(INFO) << "Starting periodic task with regular interval: "
              << config_.heartbeat_interval_seconds << "s, busy poll interval: "
              << config_.heartbeat_busy_poll_interval_ms << "ms";
    background_scheduler_.emplace(2);
    {
        std::lock_guard<std::mutex> lock(heartbeat_wake_mutex_);
        heartbeat_timer_ = background_scheduler_->CreateTimer(
            [this](TimerScheduler::Timer& self) {
                using Clock = FileStorageHeartbeatSchedule::Clock;
                const auto regular_interval =
                    std::chrono::seconds(config_.heartbeat_interval_seconds);
                const auto busy_interval = std::chrono::milliseconds(
                    config_.heartbeat_busy_poll_interval_ms);
                const bool run_maintenance =
                    heartbeat_schedule_.ShouldRunMaintenance(Clock::now());
                bool productive = false;
                auto heartbeat_result = Heartbeat(run_maintenance, &productive);
                const auto finished = Clock::now();
                if (run_maintenance) {
                    heartbeat_schedule_.RecordMaintenance(finished,
                                                          regular_interval);
                }
                if (!heartbeat_result) {
                    heartbeat_schedule_.RecordFailure();
                }
                auto next_poll = heartbeat_schedule_.NextPoll(
                    finished, heartbeat_result.has_value() && productive,
                    regular_interval, busy_interval);
                if (disk_fenced_.load() && !draining_.load()) {
                    next_poll = finished;
                }
                std::lock_guard<std::mutex> wake_lock(heartbeat_wake_mutex_);
                self.EnableAt(next_poll);
            });
        heartbeat_timer_->Enable();
    }
    client_buffer_gc_timer_ =
        background_scheduler_->CreateTimer([this](TimerScheduler::Timer& self) {
            RunClientBufferGC();
            self.Enable(std::chrono::seconds(
                config_.client_buffer_gc_interval_seconds));
        });
    client_buffer_gc_timer_->Enable();
    background_scheduler_->Start();
    return {};
}

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::LoadBatch(const std::vector<std::string>& keys,
                       const std::vector<int64_t>& sizes, bool prefer_pinned) {
    bool used_pinned = prefer_pinned && pinned_restore_arena_allocator_;
    auto& allocator = used_pinned ? *pinned_restore_arena_allocator_
                                  : *client_buffer_allocator_;
    auto allocate_res = AllocateBatch(keys, sizes, allocator);
    if (!allocate_res && used_pinned &&
        allocate_res.error() == ErrorCode::BUFFER_OVERFLOW) {
        VLOG(1) << "Pinned SSD restore arena exhausted; using default arena";
        used_pinned = false;
        allocate_res = AllocateBatch(keys, sizes, *client_buffer_allocator_);
    }
    if (!allocate_res) {
        LOG(ERROR) << "Failed to allocate batch objects";
        return tl::make_unexpected(allocate_res.error());
    }
    auto allocated_batch = std::move(allocate_res.value());
    allocated_batch->from_pinned_arena = used_pinned;
    auto result = BatchLoad(allocated_batch->slices);
    if (!result) {
        LOG(ERROR) << "Batch load object failed,err_code = " << result.error();
        return tl::make_unexpected(result.error());
    }

    // After BatchLoad, slice.ptr may have been adjusted by offset_in_buffer
    // (for O_DIRECT aligned reads). Update pointers to reflect actual data
    // positions.
    for (size_t i = 0; i < keys.size(); ++i) {
        auto it = allocated_batch->slices.find(keys[i]);
        if (it != allocated_batch->slices.end()) {
            allocated_batch->pointers[i] =
                reinterpret_cast<uintptr_t>(it->second.ptr);
        }
    }

    return allocated_batch;
}

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::LoadRanges(const std::vector<std::string>& keys,
                        const std::vector<int64_t>& offsets,
                        const std::vector<int64_t>& lengths,
                        const std::vector<int64_t>& object_sizes,
                        bool prefer_pinned) {
    if (keys.size() != offsets.size() || keys.size() != lengths.size() ||
        keys.size() != object_sizes.size()) {
        LOG(ERROR) << "Mismatched range load arguments";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        if (offsets[i] < 0 || lengths[i] < 0 || object_sizes[i] < 0 ||
            offsets[i] > object_sizes[i] ||
            lengths[i] > object_sizes[i] - offsets[i]) {
            LOG(ERROR) << "Value span out of range for key " << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    bool used_pinned = prefer_pinned && pinned_restore_arena_allocator_;
    auto& allocator = used_pinned ? *pinned_restore_arena_allocator_
                                  : *client_buffer_allocator_;
    auto allocate_res = AllocateBatch(keys, lengths, allocator);
    if (!allocate_res && used_pinned &&
        allocate_res.error() == ErrorCode::BUFFER_OVERFLOW) {
        VLOG(1) << "Pinned SSD restore arena exhausted; using default arena";
        used_pinned = false;
        allocate_res = AllocateBatch(keys, lengths, *client_buffer_allocator_);
    }
    if (!allocate_res) {
        LOG(ERROR) << "Failed to allocate ranged batch objects";
        return tl::make_unexpected(allocate_res.error());
    }
    auto allocated_batch = std::move(allocate_res.value());
    allocated_batch->from_pinned_arena = used_pinned;

    std::unordered_map<std::string, StorageValueSpan> spans;
    spans.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto it = allocated_batch->slices.find(keys[i]);
        if (it == allocated_batch->slices.end()) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        spans.emplace(keys[i],
                      StorageValueSpan{static_cast<uint64_t>(offsets[i]),
                                       static_cast<uint64_t>(object_sizes[i]),
                                       it->second});
    }
    auto result = BatchLoadSpans(spans);
    if (!result) {
        LOG(ERROR) << "Batch load span failed, err_code = " << result.error();
        return tl::make_unexpected(result.error());
    }
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& span = spans.at(keys[i]);
        allocated_batch->slices[keys[i]].ptr = span.slice.ptr;
        allocated_batch->pointers[i] =
            reinterpret_cast<uintptr_t>(span.slice.ptr);
    }
    return allocated_batch;
}

tl::expected<FileStorage::BatchGetResult, ErrorCode> FileStorage::BatchGetOnce(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    auto start_time = std::chrono::steady_clock::now();
    auto lease_timeout =
        start_time + std::chrono::milliseconds(config_.client_buffer_gc_ttl_ms);
    auto load_result = LoadBatch(keys, sizes, false);
    if (!load_result) return tl::make_unexpected(load_result.error());

    auto allocated_batch = std::move(load_result.value());
    uint64_t batch_id = allocated_batch->batch_id;
    BatchGetResult batch_result{batch_id, allocated_batch->pointers};

    auto& shard = ShardFor(batch_id);
    MutexLocker locker(&shard.mutex);
    shard.batches.emplace(
        batch_id, ClientBufferEntry{std::move(allocated_batch), lease_timeout});
    auto end_time = std::chrono::steady_clock::now();
    auto elapsed_time = std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time)
                            .count();
    VLOG(1) << "Time taken for FileStorage::BatchGet: " << elapsed_time
            << "us, key size: " << keys.size() << ", batch_id: " << batch_id;
    return batch_result;
}

void FileStorage::PartitionUnbucketedTasks(
    const std::unordered_map<std::string, OffloadTaskItem>& task_by_storage_key,
    const std::unordered_set<std::string>& all_bucket_keys,
    const std::vector<std::string>& deferred_keys,
    const std::unordered_map<std::string, OffloadTaskItem>& previously_carried,
    const std::unordered_set<std::string>& redrained_carried_keys,
    std::vector<OffloadTaskItem>& failed_tasks,
    std::unordered_map<std::string, OffloadTaskItem>& carried_tasks) {
    for (const auto& storage_key : deferred_keys) {
        auto it = task_by_storage_key.find(storage_key);
        if (it != task_by_storage_key.end()) {
            carried_tasks.emplace(storage_key, it->second);
        } else {
            // A deferred key with no known task can be neither carried nor
            // NACKed; the pool will re-emit it and it will be dropped — the
            // pre-fix behavior. Unreachable while the invariant holds
            // (deferred keys are a subset of this cycle's effective input);
            // logged at WARNING so a caller change that breaks the contract
            // is observable rather than a silent regression.
            LOG(WARNING) << "[OFFLOAD] deferred key has no known task and "
                            "cannot be carried; it will be dropped on "
                            "re-emission (broken caller invariant?): "
                         << storage_key;
        }
    }
    // Retain previously carried keys the backend did not emit this cycle:
    // their pooled copies are still waiting (the pool only moves on a call
    // with non-empty input), so their tasks must stay alive. Keys re-drained
    // this cycle are excluded: the caller dropped their pooled copies on
    // collision, so nothing is waiting for them and the fresh task — already
    // in task_by_storage_key — is the only live one. Retaining a stale task
    // here would both strand it forever and suppress the fresh task's NACK
    // in the sweep below when the backend skipped the key outright.
    for (const auto& [storage_key, task] : previously_carried) {
        if (redrained_carried_keys.find(storage_key) !=
            redrained_carried_keys.end()) {
            continue;
        }
        if (all_bucket_keys.find(storage_key) == all_bucket_keys.end()) {
            carried_tasks.emplace(storage_key, task);
        }
    }
    for (const auto& [storage_key, task] : task_by_storage_key) {
        if (all_bucket_keys.find(storage_key) == all_bucket_keys.end() &&
            carried_tasks.find(storage_key) == carried_tasks.end()) {
            failed_tasks.push_back(task);
        }
    }
}

// Source replacement must not let a later read join pre-mutation staging.
struct FileStorage::ColdReadInvalidation {
    FileStorage& storage;
    explicit ColdReadInvalidation(FileStorage& owner) : storage(owner) {
        storage.inflight_cold_reads_.Clear();
    }
    ~ColdReadInvalidation() { storage.inflight_cold_reads_.Clear(); }
};

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::LoadBatchShared(const std::vector<std::string>& keys,
                             const std::vector<int64_t>& sizes,
                             bool prefer_pinned, std::string flight_key) {
    // Pinned and ordinary staging are separate source-buffer contracts.
    flight_key.push_back(prefer_pinned ? '\1' : '\0');
    auto flight = inflight_cold_reads_.Acquire(flight_key);
    if (!flight.IsLeader()) {
        try {
            return flight.Result().get();
        } catch (const std::future_error&) {
            // Preserve the existing abandoned-producer fallback.
            return LoadBatch(keys, sizes, prefer_pinned);
        }
    }
    const int required_waiters =
        cold_read_waiters_required_for_test_.load(std::memory_order_acquire);
    if (required_waiters > 0) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (flight.WaiterCount() < required_waiters) {
            if (std::chrono::steady_clock::now() >= deadline) {
                LOG(ERROR) << "Cold-read leader timed out waiting for "
                           << required_waiters << " coalesced waiters";
                auto failure = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                flight.Publish(failure);
                return failure;
            }
            std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
    }
    auto result = LoadBatch(keys, sizes, prefer_pinned);
    flight.Publish(result);
    return result;
}

tl::expected<std::vector<uint64_t>, ErrorCode>
FileStorage::StagingPointersInOrder(const AllocatedBatch& batch,
                                    const std::vector<std::string>& keys,
                                    const std::vector<int64_t>& sizes) {
    std::vector<uint64_t> pointers;
    pointers.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto slice = batch.slices.find(keys[i]);
        if (sizes[i] < 0 || slice == batch.slices.end() ||
            slice->second.size != static_cast<size_t>(sizes[i]))
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        pointers.push_back(reinterpret_cast<uintptr_t>(slice->second.ptr));
    }
    return pointers;
}

tl::expected<FileStorage::BatchGetResult, ErrorCode> FileStorage::BatchGet(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    auto key = BuildColdReadFlightKey(keys, sizes);
    if (!key) return BatchGetOnce(keys, sizes);
    auto loaded = LoadBatchShared(keys, sizes, false, std::move(*key));
    if (!loaded) return tl::make_unexpected(loaded.error());
    auto pointers = StagingPointersInOrder(**loaded, keys, sizes);
    if (!pointers) return BatchGetOnce(keys, sizes);
    // Register only the actual consumer's alias, not a hidden producer id.
    return ShareStagingBuffer(*loaded, std::move(*pointers));
}

FileStorage::BatchGetResult FileStorage::ShareStagingBuffer(
    const std::shared_ptr<AllocatedBatch>& staging,
    std::vector<uint64_t> pointers) {
    uint64_t alias_id = next_batch_id_.fetch_add(1, std::memory_order_relaxed);
    auto lease_timeout =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(config_.client_buffer_gc_ttl_ms);
    auto& shard = ShardFor(alias_id);
    MutexLocker locker(&shard.mutex);
    // The alias lease belongs to this table entry, not the shared staging
    // object. Alias ids can land in different shards, so a shared deadline
    // would otherwise be read and written under unrelated mutexes.
    // Alias the leader's batch under a fresh id, so each reader releases its
    // own id and the shared_ptr returns the staging memory to the pool when
    // the last one goes away.
    shard.batches.emplace(alias_id, ClientBufferEntry{staging, lease_timeout});
    VLOG(1) << "Sharing staging buffer of batch_id " << staging->batch_id
            << " as batch_id " << alias_id;
    return BatchGetResult{alias_id, std::move(pointers)};
}

tl::expected<FileStorage::LocalBatchResult, ErrorCode>
FileStorage::BatchGetLocal(const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes,
                           bool prefer_pinned) {
    const bool want_pinned =
        prefer_pinned && pinned_restore_arena_allocator_ != nullptr;
    auto key = BuildColdReadFlightKey(keys, sizes);
    auto loaded = key ? LoadBatchShared(keys, sizes, want_pinned, *key)
                      : LoadBatch(keys, sizes, want_pinned);
    if (!loaded) return tl::make_unexpected(loaded.error());
    LocalBatchResult result;
    if (key) {
        auto pointers = StagingPointersInOrder(**loaded, keys, sizes);
        if (!pointers) return tl::make_unexpected(pointers.error());
        result.pointers = std::move(*pointers);
    } else {
        result.pointers = (*loaded)->pointers;
    }
    result.from_pinned_arena = (*loaded)->from_pinned_arena;
    // Shared metadata must remain immutable for the other readers.
    result.owner = std::move(*loaded);
    return result;
}

tl::expected<FileStorage::BatchGetResult, ErrorCode>
FileStorage::BatchGetRanges(const std::vector<std::string>& keys,
                            const std::vector<int64_t>& offsets,
                            const std::vector<int64_t>& lengths,
                            const std::vector<int64_t>& object_sizes) {
    const auto lease_timeout =
        std::chrono::steady_clock::now() +
        std::chrono::milliseconds(config_.client_buffer_gc_ttl_ms);
    auto load_result = LoadRanges(keys, offsets, lengths, object_sizes, false);
    if (!load_result) return tl::make_unexpected(load_result.error());

    auto allocated_batch = std::move(load_result.value());
    uint64_t batch_id = allocated_batch->batch_id;
    BatchGetResult batch_result{batch_id, allocated_batch->pointers};
    auto& shard = ShardFor(batch_id);
    MutexLocker locker(&shard.mutex);
    shard.batches.emplace(
        batch_id, ClientBufferEntry{std::move(allocated_batch), lease_timeout});
    return batch_result;
}

tl::expected<FileStorage::LocalBatchResult, ErrorCode>
FileStorage::BatchGetLocalRanges(const std::vector<std::string>& keys,
                                 const std::vector<int64_t>& offsets,
                                 const std::vector<int64_t>& lengths,
                                 const std::vector<int64_t>& object_sizes,
                                 bool prefer_pinned) {
    const bool want_pinned =
        prefer_pinned && pinned_restore_arena_allocator_ != nullptr;
    auto load_result =
        LoadRanges(keys, offsets, lengths, object_sizes, want_pinned);
    if (!load_result) return tl::make_unexpected(load_result.error());

    auto batch = std::move(load_result.value());
    LocalBatchResult result;
    result.pointers = std::move(batch->pointers);
    result.from_pinned_arena = batch->from_pinned_arena;
    result.owner = std::move(batch);
    return result;
}

bool FileStorage::SupportsLocalStreamingRead() const {
    if (!streaming_bucket_ready_ || !client_buffer_allocator_) return false;
    std::shared_lock lock(streaming_mutex_);
    return !streaming_stopped_;
}

ssd_offload::BoundedExecutor* FileStorage::GetOrCreateStreamingReadsLocked() {
    std::lock_guard init_lock(streaming_init_mutex_);
    if (!streaming_reads_) {
        const auto& stream = config_.streaming_read;
        auto executor = std::make_unique<ssd_offload::BoundedExecutor>(
            stream.read_workers, stream.max_outstanding);
        if (!executor->valid()) {
            LOG(ERROR) << "Failed to initialize local streaming read pool";
            return nullptr;
        }
        streaming_reads_ = std::move(executor);
    }
    return streaming_reads_.get();
}

void FileStorage::ReapExpiredClientBuffers() {
    auto gc_now = std::chrono::steady_clock::now();
    for (auto& shard : client_buffer_shards_) {
        MutexLocker locker(&shard.mutex);
        for (auto it = shard.batches.begin(); it != shard.batches.end();) {
            if (gc_now >= it->second.lease_timeout) {
                it = shard.batches.erase(it);
            } else {
                ++it;
            }
        }
    }
}

tl::expected<void, ErrorCode> FileStorage::ReadLocalStreaming(
    const std::vector<LocalReadRequest>& requests) {
    using namespace ssd_offload;
    if (!streaming_bucket_ready_)
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    std::shared_lock lock(streaming_mutex_);
    if (streaming_stopped_)
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    if (disk_fenced_.load())
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    const auto start = std::chrono::steady_clock::now();
    const auto& config = config_.streaming_read;
    auto* buckets = dynamic_cast<BucketStorageBackend*>(storage_backend_.get());
    if (!buckets) return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    if (!client_buffer_allocator_)
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    if (config_.local_buffer_size <= 0 ||
        !config.Validate(static_cast<uint64_t>(config_.local_buffer_size)))
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);

    const auto arena_begin =
        reinterpret_cast<uintptr_t>(client_buffer_allocator_->getBase());
    const auto arena_end = arena_begin + client_buffer_allocator_->size();
    size_t non_empty_slices = 0;
    size_t total_slices = 0;
    bool overlaps_staging_arena = false;
    // Validate caller pointer/size parameters on every slice first so nullptr
    // or overflow always surfaces INVALID_PARAMS, while destination buffers
    // overlapping the staging arena return NOT_SUPPORTED for clean fallback.
    for (const auto& request : requests) {
        total_slices += request.destinations.size();
        for (const auto& slice : request.destinations) {
            if (slice.size && !slice.ptr)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            const auto begin = reinterpret_cast<uintptr_t>(slice.ptr);
            if (slice.size > std::numeric_limits<uintptr_t>::max() - begin)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            const auto end = begin + slice.size;
            if (slice.size && begin < arena_end && end > arena_begin) {
                overlaps_staging_arena = true;
            }
            if (slice.size) {
                ++non_empty_slices;
            }
        }
    }
    if (overlaps_staging_arena)
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    if (non_empty_slices > config.max_fragments)
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);

    std::vector<std::vector<DestinationSlice>> request_destinations;
    request_destinations.reserve(requests.size());
    std::vector<Slice> all_destinations;
    all_destinations.reserve(total_slices);
    std::vector<std::pair<uintptr_t, uintptr_t>> intervals;
    intervals.reserve(non_empty_slices);
    // Validate non-overlapping destinations before opening any bucket files.
    // Overlapping destinations return NOT_SUPPORTED so RealClient can fall back
    // to the sequential restore path.
    for (const auto& request : requests) {
        std::vector<DestinationSlice> dst_slices;
        dst_slices.reserve(request.destinations.size());
        for (const auto& slice : request.destinations) {
            if (slice.size) {
                const auto begin = reinterpret_cast<uintptr_t>(slice.ptr);
                intervals.emplace_back(begin, begin + slice.size);
            }
            const size_t dst_index = all_destinations.size();
            all_destinations.push_back(slice);
            dst_slices.push_back({dst_index, 0, slice.size});
        }
        request_destinations.push_back(std::move(dst_slices));
    }
    std::sort(intervals.begin(), intervals.end());
    for (size_t i = 1; i < intervals.size(); ++i) {
        if (intervals[i].first < intervals[i - 1].second)
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // Reserve open-file credits against deduplicated bucket sources before
    // opening any descriptors.
    struct SourceCredits {
        std::atomic<size_t>& active;
        size_t count{0};
        ~SourceCredits() {
            if (count) active.fetch_sub(count, std::memory_order_relaxed);
        }
    } source_credits{active_streaming_sources_};

    std::vector<BucketStorageBackend::ReadSourceRequest> source_requests;
    source_requests.reserve(requests.size());
    for (const auto& request : requests) {
        source_requests.push_back({request.storage_key, request.expected_size});
    }
    auto acquired = buckets->AcquireReadSources(
        source_requests, [&](size_t unique_sources) {
            size_t active =
                active_streaming_sources_.load(std::memory_order_relaxed);
            do {
                if (active > config.max_outstanding ||
                    unique_sources > config.max_outstanding - active)
                    return false;
            } while (!active_streaming_sources_.compare_exchange_weak(
                active, active + unique_sources, std::memory_order_relaxed));
            source_credits.count = unique_sources;
            return true;
        });
    if (!acquired) return tl::make_unexpected(acquired.error());

    std::vector<size_t> chunk_sources;
    ReadPlan batch_plan;
    batch_plan.slot_bytes = config.slot_bytes;
    batch_plan.alignment = 1;
    size_t fragments = 0;
    // Preflight the complete batch before writing any destination, merging all
    // objects into one multi-source plan so small-object batches read in
    // parallel while sharing deduplicated bucket file descriptors.
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& loc = acquired->locations[i];
        bool has_payload = false;
        for (const auto& slice : request_destinations[i]) {
            if (slice.length > 0) {
                has_payload = true;
                break;
            }
        }
        const size_t remaining_chunks =
            config.max_chunks - batch_plan.chunks.size();
        const size_t remaining_fragments = config.max_fragments - fragments;
        if (has_payload && (remaining_chunks == 0 || remaining_fragments == 0))
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        auto result = BuildReadPlan(
            {loc.object_bytes, loc.value_file_offset, requests[i].source_offset,
             std::move(request_destinations[i])},
            {config.slot_bytes, 1, has_payload ? remaining_chunks : size_t{1},
             has_payload ? remaining_fragments : size_t{1}});
        if (result.error == Error::kPlanLimit ||
            result.plan.chunks.size() > remaining_chunks)
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        if (result.error != Error::kOk ||
            result.plan.payload_bytes >
                uint64_t(std::numeric_limits<int64_t>::max()) -
                    batch_plan.payload_bytes ||
            result.plan.io_bytes >
                std::numeric_limits<uint64_t>::max() - batch_plan.io_bytes)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        for (const auto& chunk : result.plan.chunks) {
            if (chunk.fragments.size() > config.max_fragments - fragments)
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            fragments += chunk.fragments.size();
        }
        batch_plan.payload_bytes += result.plan.payload_bytes;
        batch_plan.io_bytes += result.plan.io_bytes;
        for (auto& chunk : result.plan.chunks) {
            batch_plan.chunks.push_back(std::move(chunk));
            chunk_sources.push_back(loc.source_index);
        }
    }
    auto observe_read_metrics = [&](uint64_t bytes) {
        if (!ssd_metric_ || requests.empty()) return;
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        ssd_metric_->ssd_read_ops.inc(requests.size());
        ssd_metric_->ssd_read_bytes.inc(bytes);
        ssd_metric_->ssd_read_latency_us.observe(elapsed);
        ssd_metric_->ssd_read_latency_summary.observe(elapsed);
        ssd_metric_->ssd_total_ops.inc(requests.size());
        ssd_metric_->ssd_total_bytes.inc(bytes);
        ssd_metric_->ssd_total_latency_us.observe(elapsed);
        ssd_metric_->ssd_total_latency_summary.observe(elapsed);
    };
    if (batch_plan.chunks.empty()) {
        observe_read_metrics(0);
        return {};
    }
    if (CoalesceReadPlan(batch_plan, chunk_sources) != Error::kOk) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (disk_fenced_.load())
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);

    size_t max_chunk_read_bytes = 0;
    for (const auto& chunk : batch_plan.chunks) {
        max_chunk_read_bytes = std::max(max_chunk_read_bytes, chunk.read_bytes);
    }
    const size_t effective_slot_bytes =
        std::min(config.slot_bytes, max_chunk_read_bytes);
    batch_plan.slot_bytes = effective_slot_bytes;

    const uint64_t payload_bytes = batch_plan.payload_bytes;
    std::vector<BufferHandle> handles;
    std::vector<SlotBuffer> buffers;
    bool gc_triggered = false;
    const size_t desired_slots =
        std::min(config.slots, batch_plan.chunks.size());
    for (size_t i = 0; i < desired_slots; ++i) {
        auto handle = client_buffer_allocator_->allocate(effective_slot_bytes);
        if (!handle && !gc_triggered) {
            gc_triggered = true;
            ReapExpiredClientBuffers();
            handle = client_buffer_allocator_->allocate(effective_slot_bytes);
        }
        if (!handle) {
            if (handles.empty())
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            // Degrade gracefully to the slots already reserved when concurrent
            // remote leases occupy part of the shared staging arena.
            break;
        }
        buffers.push_back(
            {static_cast<std::byte*>(handle->ptr()), effective_slot_bytes});
        handles.push_back(std::move(*handle));
    }

    auto target =
        std::make_shared<CpuStreamingTarget>(std::move(all_destinations));
    // Declare ownership before the driver so exceptional unwinding drains the
    // driver while its ReadChunk pointers still refer to a live plan.
    // Local CPU memcpy runs inline on this scheduler thread without spawning a
    // separate write thread pool.
    auto* reads = GetOrCreateStreamingReadsLocked();
    if (!reads) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    std::unique_ptr<ReadPipeline> pipeline;
    auto driver = std::make_unique<ThreadedPipelineDriver>(
        std::move(acquired->sources), std::move(chunk_sources), target, *reads,
        buffers.size());
    pipeline =
        std::make_unique<ReadPipeline>(std::move(batch_plan), buffers, *driver);
    const auto start_err = pipeline->Start();
    if (start_err != Error::kOk && !pipeline->inflight()) {
        LOG(ERROR) << "Local streaming read pipeline failed to start: error="
                   << static_cast<int>(start_err)
                   << ", requests=" << requests.size()
                   << ", slots=" << buffers.size();
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    bool logged_completion_error = false;
    while (pipeline->inflight()) {
        IoCompletion completion;
        if (!driver->WaitForEvent(completion, std::chrono::seconds(1)))
            continue;  // A wait timeout never releases an accepted slot.
        if (completion.result != Error::kOk && !logged_completion_error) {
            logged_completion_error = true;
            std::string errno_suffix;
            if (completion.sys_errno != 0) {
                char err_buf[128]{};
                errno_suffix =
                    ", errno=" + std::to_string(completion.sys_errno);
#if (_POSIX_C_SOURCE >= 200112L) && !_GNU_SOURCE
                if (strerror_r(completion.sys_errno, err_buf,
                               sizeof(err_buf)) == 0) {
                    errno_suffix += std::string(" (") + err_buf + ")";
                }
#else
                const char* msg =
                    strerror_r(completion.sys_errno, err_buf, sizeof(err_buf));
                if (msg != nullptr && *msg != '\0') {
                    errno_suffix += std::string(" (") + msg + ")";
                }
#endif
            }
            LOG(ERROR) << "Local streaming read completion failed: stage="
                       << (completion.stage == SlotStage::kReading ? "read"
                                                                   : "write")
                       << ", slot=" << completion.token.slot_index
                       << ", chunk=" << completion.token.chunk_index
                       << ", bytes=" << completion.bytes
                       << ", error=" << static_cast<int>(completion.result)
                       << errno_suffix;
        }
        Error drain_err = Error::kOk;
        if (completion.stage == SlotStage::kReading) {
            if (completion.result == Error::kIoError &&
                completion.sys_errno != 0) {
                OnDiskError(completion.sys_errno, "read");
            }
            drain_err = pipeline->ReadDrained(
                completion.token, completion.bytes, completion.result);
        } else {
            drain_err =
                pipeline->WriteDrained(completion.token, completion.result);
        }
        if (drain_err != Error::kOk) {
            LOG(ERROR) << "Local streaming read drain failed: stage="
                       << (completion.stage == SlotStage::kReading ? "read"
                                                                   : "write")
                       << ", slot=" << completion.token.slot_index
                       << ", chunk=" << completion.token.chunk_index
                       << ", drain_error=" << static_cast<int>(drain_err);
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
    }
    if (pipeline->state() != PipelineState::kSucceeded) {
        if (!logged_completion_error) {
            LOG(ERROR) << "Local streaming read pipeline failed: error="
                       << static_cast<int>(pipeline->error())
                       << ", requests=" << requests.size();
        }
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    observe_read_metrics(payload_bytes);
    return {};
}

bool FileStorage::IsPerBucketSoftOffloadError(ErrorCode error) {
    return error == ErrorCode::INVALID_READ ||
           error == ErrorCode::OBJECT_ALREADY_EXISTS;
}

tl::expected<void, ErrorCode> FileStorage::OffloadObjects(
    const std::vector<OffloadTaskItem>& offloading_objects, bool* productive) {
    if (productive) *productive = false;
    std::lock_guard<std::mutex> cycle_lock(offload_cycle_mutex_);
    if (offloading_objects.empty() && deferred_task_by_storage_key_.empty()) {
        return {};
    }
    if (draining_.load()) {
        NotifyFailedOffloads(offloading_objects);
        if (disk_fenced_.load()) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return {};
    }
    bool stored_any = false;
    for (const auto& task : offloading_objects) {
        if (!task.managed_weight) continue;
        std::unordered_map<std::string, std::vector<Slice>> sources;
        auto queried =
            BatchQuerySegmentSlices({task.key}, task.tenant_id, sources);
        bool success = false;
        auto found = sources.find(task.key);
        if (!disk_fenced_.load() && !draining_.load() && queried &&
            found != sources.end()) {
            auto result = OffloadStream(
                TenantId(task.tenant_id).MakeScopedKey(task.key), task.size,
                [&](int fd, uint64_t offset, uint64_t) {
                    auto deadline =
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count() +
                        300000;
                    return WriteColdLocalSlices(client_, fd, offset,
                                                found->second, deadline);
                },
                [this, &task](const auto&, auto& metadatas) {
                    for (auto& metadata : metadatas)
                        metadata.transport_endpoint = local_rpc_addr_;
                    auto notified =
                        client_->NotifyOffloadSuccess({task}, metadatas);
                    return notified ? ErrorCode::OK : notified.error();
                });
            success = result.has_value();
            if (success) stored_any = true;
        }
        if (!success) {
            StorageObjectMetadata metadata;
            metadata.data_size = -1;
            auto ignored = client_->NotifyOffloadSuccess({task}, {metadata});
        }
    }
    auto bucket_backend =
        std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_);
    std::unordered_map<std::string, int64_t> storage_object_sizes;
    std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key;
    // Bucket backend: this call's storage keys in delivery order, which the
    // buckets follow: enqueue order with the master's
    // --offload_ordered_buckets, its queue's hash order otherwise. Keys
    // carried from an earlier call are not listed; the backend's ungrouped
    // pool opens the first bucket with them.
    std::vector<std::string> storage_key_order;
    storage_object_sizes.reserve(offloading_objects.size());
    task_by_storage_key.reserve(offloading_objects.size());
    if (bucket_backend) {
        storage_key_order.reserve(offloading_objects.size());
    }
    for (const auto& task : offloading_objects) {
        if (task.managed_weight) continue;
        const auto storage_key =
            TenantId(task.tenant_id).MakeScopedKey(task.key);
        storage_object_sizes.emplace(storage_key, task.size);
        task_by_storage_key.emplace(storage_key, task);
        if (bucket_backend) {
            storage_key_order.push_back(storage_key);
        }
    }

    // Merge in tasks carried across a bucket deferral (see
    // deferred_task_by_storage_key_): the backend's ungrouped pool will
    // re-emit those keys in a bucket this call, and they need their original
    // tasks to be queried, stored and success-notified. Collision (a carried
    // key re-drained before re-emission, i.e. re-PUT while deferred): the
    // fresh drain wins entirely -- drop the pooled copy so the key flows
    // through grouping as new input with its current size, under its fresh
    // task. Without this the fresh task would win the task map while the
    // pooled stale size won the packing accounting. Collided keys are recorded
    // so the partition below does not also retain their stale carried tasks —
    // nothing is waiting for a key whose pooled copy we just dropped.
    std::unordered_set<std::string> redrained_carried_keys;
    for (const auto& [storage_key, task] : deferred_task_by_storage_key_) {
        if (storage_object_sizes.find(storage_key) !=
            storage_object_sizes.end()) {
            if (bucket_backend) {
                bucket_backend->RemoveUngroupedOffloadingObject(storage_key);
            }
            redrained_carried_keys.insert(storage_key);
            VLOG(1) << "Deferred offload key re-drained before re-emission; "
                       "fresh task and size supersede the pooled copy: "
                    << storage_key;
            continue;
        }
        storage_object_sizes.emplace(storage_key, task.size);
        task_by_storage_key.emplace(storage_key, task);
    }

    std::vector<std::vector<std::string>> buckets_keys;
    std::vector<std::string> deferred_keys;
    if (bucket_backend) {
        DropStaleCopiesOfOffloadTargets(*bucket_backend, storage_object_sizes);
        auto allocate_res = bucket_backend->AllocateOffloadingBuckets(
            storage_object_sizes, buckets_keys, &deferred_keys,
            &storage_key_order);
        if (!allocate_res) {
            LOG(ERROR) << "AllocateOffloadingBuckets failed with error: "
                       << allocate_res.error();
            return allocate_res;
        }
    } else {
        std::vector<std::string> keys;
        keys.reserve(storage_object_sizes.size());
        for (const auto& it : storage_object_sizes) {
            keys.emplace_back(it.first);
        }
        buckets_keys.emplace_back(std::move(keys));
    }

    auto complete_handler =
        [this, &task_by_storage_key](
            const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas) -> ErrorCode {
        VLOG(1) << "Success to store objects, keys count: " << keys.size();
        for (auto& metadata : metadatas) {
            metadata.transport_endpoint = local_rpc_addr_;
        }
        std::vector<OffloadTaskItem> tasks;
        tasks.reserve(keys.size());
        for (const auto& key : keys) {
            auto it = task_by_storage_key.find(key);
            if (it == task_by_storage_key.end()) {
                LOG(ERROR) << "Offload task not found for storage key";
                return ErrorCode::INVALID_KEY;
            }
            tasks.push_back(it->second);
        }
        auto result = client_->NotifyOffloadSuccess(tasks, metadatas);
        if (!result) {
            LOG(ERROR) << "[OFFLOAD] NotifyOffloadSuccess failed with error: "
                       << result.error() << " keys count: " << keys.size();
            return result.error();
        }
        return ErrorCode::OK;
    };

    // Collect keys drained from master queue but not actually offloaded.
    // Report them back with data_size=-1 sentinel so the master can clean up
    // orphaned offloading tasks and release source replica refcounts.
    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_set<std::string> all_bucket_keys;
    // Set when a whole-cycle error aborts the bucket loop early. We still fall
    // through to the NACK flush below before returning it, so no drained key is
    // left waiting on the TTL reaper.
    std::optional<ErrorCode> abort_error;

    struct BucketOutcome {
        std::unordered_set<std::string> unreported_keys;
        std::optional<ErrorCode> error;
        bool capacity_blocked = false;
    };
    std::vector<BucketOutcome> outcomes(buckets_keys.size());
    for (size_t i = 0; i < buckets_keys.size(); ++i) {
        const auto& keys = buckets_keys[i];
        all_bucket_keys.insert(keys.begin(), keys.end());
        outcomes[i].unreported_keys.insert(keys.begin(), keys.end());
    }
    auto process_bucket = [&](size_t index) -> bool {
        auto& outcome = outcomes[index];
        const bool retrying = outcome.capacity_blocked;
        outcome.capacity_blocked = false;
        const auto& keys = buckets_keys[index];
        if (disk_fenced_.load()) {
            outcome.error = ErrorCode::FILE_WRITE_FAIL;
            return false;
        }
        if (draining_.load()) {
            // Drain waits for active workers before deregistering the disk
            // tier. Unreported keys are NACKed below.
            return false;
        }
        try {
            std::unordered_map<std::string, std::vector<Slice>> batch_object;
            std::unordered_map<std::string, std::vector<std::string>>
                storage_keys_by_tenant;
            for (const auto& storage_key : keys) {
                const auto it = task_by_storage_key.find(storage_key);
                if (it != task_by_storage_key.end()) {
                    storage_keys_by_tenant[it->second.tenant_id].push_back(
                        storage_key);
                }
            }
            for (const auto& [tenant_id, storage_keys] :
                 storage_keys_by_tenant) {
                std::vector<std::string> user_keys;
                user_keys.reserve(storage_keys.size());
                for (const auto& storage_key : storage_keys) {
                    user_keys.push_back(
                        task_by_storage_key.at(storage_key).key);
                }
                std::unordered_map<std::string, std::vector<Slice>>
                    user_batch_object;
                [[maybe_unused]] auto query_result = BatchQuerySegmentSlices(
                    user_keys, tenant_id, user_batch_object);
                // BatchQuerySegmentSlices is now best-effort: it always returns
                // OK. Keys present in user_batch_object go to batch_object; the
                // rest are reported as failed.
                for (const auto& storage_key : storage_keys) {
                    const auto& task = task_by_storage_key.at(storage_key);
                    auto it = user_batch_object.find(task.key);
                    if (it != user_batch_object.end()) {
                        batch_object.emplace(storage_key,
                                             std::move(it->second));
                    }
                }
            }
            if (batch_object.empty()) return true;

            if (retrying && bucket_backend) {
                // A copy failure can leave a smaller batch eligible to write.
                // Use a lower bound on the smallest object.
                size_t min_payload = std::numeric_limits<size_t>::max();
                for (const auto& [_, slices] : batch_object) {
                    min_payload = std::min(
                        min_payload, slices.empty() ? 0 : slices.front().size);
                }
                if (bucket_backend->IsOffloadRetryBlocked(min_payload)) {
                    return true;
                }
            }

            // D2H staging: replace device slices with host memory slices
            // so that storage_backend (ConcatSlicesToString / BuildBucket /
            // WriteBucket) always receives host pointers.
            std::unordered_map<std::string, std::vector<Slice>>
                host_batch_object;
            std::vector<PinnedBufferPool::Buffer> staging_bufs;
            auto runtime_accelerator =
                device::GetAcceleratorRegistry().RuntimeAccelerators();

            for (auto& [obj_key, slices] : batch_object) {
                std::vector<Slice> host_slices;
                bool obj_success = true;
                for (const auto& slice : slices) {
                    device::PointerInfo info{};
                    auto* device = runtime_accelerator.FindDeviceForPointer(
                        slice.ptr, &info);
                    if (device) {
                        device->SetContext(info.device_id);
                        auto buf = pinned_buffer_pool_->Acquire(slice.size);
                        if (!device->Copy(
                                buf.data, slice.ptr, slice.size,
                                device::CopyDirection::kDeviceToHost)) {
                            LOG(ERROR)
                                << "D2H staging failed for key: " << obj_key;
                            pinned_buffer_pool_->Release(std::move(buf));
                            obj_success = false;
                            break;
                        }
                        host_slices.emplace_back(Slice{buf.data, slice.size});
                        staging_bufs.push_back(std::move(buf));
                    } else {
                        host_slices.push_back(slice);
                    }
                }
                if (obj_success) {
                    host_batch_object[obj_key] = std::move(host_slices);
                }
            }

            // Skip empty writes. The coordinator NACKs unreported keys
            // after every worker has finished using its source slices.
            if (host_batch_object.empty()) {
                for (auto& buf : staging_bufs) {
                    pinned_buffer_pool_->Release(std::move(buf));
                }
                return true;
            }

            auto offload_start = std::chrono::steady_clock::now();
            auto bucket_complete_handler =
                [this, offload_start, complete_handler, &outcome](
                    const std::vector<std::string>& keys,
                    std::vector<StorageObjectMetadata>& metadatas)
                -> ErrorCode {
                auto res = complete_handler(keys, metadatas);
                if (res == ErrorCode::OK) {
                    for (const auto& key : keys)
                        outcome.unreported_keys.erase(key);
                }
                if (res == ErrorCode::OK && ssd_metric_) {
                    try {
                        auto elapsed_us = std::chrono::duration_cast<
                                              std::chrono::microseconds>(
                                              std::chrono::steady_clock::now() -
                                              offload_start)
                                              .count();
                        int64_t total_bytes = 0;
                        for (const auto& metadata : metadatas) {
                            total_bytes += metadata.data_size;
                        }
                        ssd_metric_->ssd_write_ops.inc(keys.size());
                        ssd_metric_->ssd_write_bytes.inc(total_bytes);
                        ssd_metric_->ssd_write_latency_us.observe(elapsed_us);
                        ssd_metric_->ssd_write_latency_summary.observe(
                            elapsed_us);
                        ssd_metric_->ssd_total_ops.inc(keys.size());
                        ssd_metric_->ssd_total_bytes.inc(total_bytes);
                        ssd_metric_->ssd_total_latency_us.observe(elapsed_us);
                        ssd_metric_->ssd_total_latency_summary.observe(
                            elapsed_us);
                    } catch (const std::exception& error) {
                        LOG(WARNING)
                            << "Offload metric update failed after success: "
                            << error.what();
                    } catch (...) {
                        LOG(WARNING)
                            << "Offload metric update failed after success";
                    }
                }
                return res;
            };
            auto offload_res = [&] {
                std::shared_lock disk_write_lock(disk_write_mutex_);
                ColdReadInvalidation invalidate(*this);
                return storage_backend_->BatchOffload(
                    host_batch_object, bucket_complete_handler,
                    [this](const std::vector<std::string>& evicted_keys) {
                        return NotifyEvictedDiskReplicas(evicted_keys);
                    });
            }();

            // Release staging buffers back to pool.
            for (auto& buf : staging_bufs) {
                pinned_buffer_pool_->Release(std::move(buf));
            }

            if (!offload_res) {
                if (offload_res.error() == ErrorCode::NO_AVAILABLE_DISK) {
                    outcome.capacity_blocked = true;
                    return true;
                }
                LOG(ERROR) << "Failed to store objects with error: "
                           << offload_res.error();
                // The coordinator reports this bucket's unreported keys
                // after joining the in-flight workers.
                if (offload_res.error() == ErrorCode::KEYS_ULTRA_LIMIT) {
                    // Pause admission until a heartbeat observes capacity.
                    MutexLocker locker(&offloading_mutex_);
                    enable_offloading_ = false;
                }
                if (!IsPerBucketSoftOffloadError(offload_res.error())) {
                    // Whole-cycle error (KEYS_ULTRA_LIMIT or any hard failure):
                    // stop processing further buckets, but fall through to the
                    // NACK flush below after the coordinator joins every
                    // worker.
                    outcome.error = offload_res.error();
                    return false;
                }
                // Soft per-bucket error: keep processing the remaining buckets.
            }

            return true;
        } catch (const std::exception& error) {
            LOG(ERROR) << "Offload bucket worker failed: " << error.what();
        } catch (...) {
            LOG(ERROR) << "Offload bucket worker threw an unknown exception";
        }
        outcome.error = ErrorCode::INTERNAL_ERROR;
        return false;
    };
    try {
        storage_backend_->ExecuteOffloadBatches(buckets_keys.size(),
                                                process_bucket);
    } catch (const std::exception& error) {
        LOG(ERROR) << "Offload worker dispatch failed: " << error.what();
        abort_error = ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG(ERROR) << "Offload worker dispatch threw an unknown exception";
        abort_error = ErrorCode::INTERNAL_ERROR;
    }
    // Joining lets this cycle's reservations and notification pins drain.
    // Retry admission once, without waiting under a backend lock. A bucket
    // that still cannot fit is NACKed below; real failures retain their
    // semantics.
    if (!abort_error &&
        std::none_of(outcomes.begin(), outcomes.end(), [](const auto& outcome) {
            return outcome.error.has_value();
        })) {
        for (size_t i = 0; i < outcomes.size(); ++i) {
            if (outcomes[i].capacity_blocked && !process_bucket(i)) break;
        }
    }
    for (const auto& outcome : outcomes) {
        if (outcome.error &&
            (!abort_error || *outcome.error == ErrorCode::KEYS_ULTRA_LIMIT)) {
            abort_error = outcome.error;
        }
        for (const auto& key : outcome.unreported_keys) {
            auto task = task_by_storage_key.find(key);
            if (task != task_by_storage_key.end())
                failed_tasks.push_back(task->second);
        }
    }

    // Keys absent from every bucket are either (a) deliberately skipped by
    // GroupOffloadingKeysByBucket (size over bucket limit / already on disk)
    // — NACK those so the master releases task + refcount — or (b) DEFERRED
    // to the backend's ungrouped pool for the next cycle. Deferred keys must
    // keep their tasks alive across the deferral instead of being NACKed:
    // the pool carries only key+size, and a re-emitted key without a task
    // was silently dropped above — the deferred-tail leak (upstream #3006).
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    PartitionUnbucketedTasks(task_by_storage_key, all_bucket_keys,
                             deferred_keys, deferred_task_by_storage_key_,
                             redrained_carried_keys, failed_tasks,
                             carried_tasks);
    if (abort_error == ErrorCode::KEYS_ULTRA_LIMIT) {
        // Offloading is now disabled, so no later heartbeat can consume the
        // deferred tail. Release its tasks along with the failed buckets and
        // discard the corresponding pooled keys to keep both states in sync.
        for (const auto& [_, task] : carried_tasks) {
            failed_tasks.push_back(task);
        }
        carried_tasks.clear();
        if (bucket_backend) {
            bucket_backend->ClearUngroupedOffloadingObjects();
        }
    }
    if (!carried_tasks.empty()) {
        VLOG(1) << "Carrying " << carried_tasks.size()
                << " deferred offload task(s) to the next cycle";
    }
    deferred_task_by_storage_key_ = std::move(carried_tasks);
    if (productive) {
        *productive = stored_any;
        // Derived after the workers join: a bucket's unreported set shrank
        // only when complete_handler acknowledged stored keys.
        for (size_t i = 0; i < outcomes.size(); ++i) {
            if (outcomes[i].unreported_keys.size() < buckets_keys[i].size()) {
                *productive = true;
                break;
            }
        }
    }

    NotifyFailedOffloads(failed_tasks);

    if (abort_error) {
        return tl::make_unexpected(*abort_error);
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::NotifyEvictedDiskReplicas(
    const std::vector<std::string>& evicted_keys) {
    if (evicted_keys.empty()) return {};

    std::optional<ErrorCode> first_error;
    std::unordered_map<TenantId, std::vector<std::string>, TenantIdHash>
        keys_by_tenant;
    for (const auto& storage_key : evicted_keys) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(storage_key);
        keys_by_tenant[tenant_id].push_back(key);
    }

    for (const auto& [tenant_id, keys] : keys_by_tenant) {
        auto results = client_->BatchEvictDiskReplica(keys, tenant_id.value(),
                                                      ReplicaType::LOCAL_DISK);
        if (results.size() != keys.size()) {
            LOG(ERROR) << "BatchEvictDiskReplica returned " << results.size()
                       << " result(s) for " << keys.size()
                       << " key(s), tenant_id=" << tenant_id;
            if (!first_error.has_value()) {
                first_error = ErrorCode::INTERNAL_ERROR;
            }
            continue;
        }

        for (size_t i = 0; i < results.size(); ++i) {
            if (!results[i]) {
                if (results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                    VLOG(1)
                        << "Master no longer tracks evicted local disk key: "
                        << keys[i] << ", tenant_id=" << tenant_id;
                    continue;
                }
                if (!first_error.has_value()) {
                    first_error = results[i].error();
                }
                LOG(WARNING)
                    << "Failed to notify master about evicted local disk key: "
                    << keys[i] << ", tenant_id=" << tenant_id
                    << ", error: " << results[i].error();
            }
        }
    }
    if (first_error.has_value()) {
        return tl::make_unexpected(first_error.value());
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::RunDiskWatermarkEviction() {
    if (!config_.enable_disk_watermark_eviction) {
        return {};
    }

    auto eviction_result = [&] {
        ColdReadInvalidation invalidate(*this);
        return storage_backend_->EvictAboveDiskWatermark(
            config_.disk_eviction_high_watermark_ratio,
            config_.disk_eviction_low_watermark_ratio,
            [this](const std::vector<std::string>& evicted_keys) {
                return NotifyEvictedDiskReplicas(evicted_keys);
            });
    }();
    if (!eviction_result) {
        return tl::make_unexpected(eviction_result.error());
    }
    if (!eviction_result.value().empty()) {
        LOG(INFO) << "Disk watermark eviction removed "
                  << eviction_result.value().size() << " LOCAL_DISK key(s)";
    }
    return {};
}

bool FileStorage::MasterKnowsOurObjects() const {
    return !rescan_future_.valid() && !metadata_resync_pending_.load() &&
           rescanned_epoch_.load() == segment_lost_epoch_.load();
}

namespace {
// Per-RPC caps keep requests and replies well under the 4 MiB message limit.
constexpr size_t kReclaimQueryKeys = 10'000;
constexpr size_t kReclaimQueryKeyBytes = 512 * 1024;
// A pass stops querying after this long and resumes from its cursor, so the
// heartbeat stays well inside the master's client TTL.
constexpr auto kReclaimPassBudget = std::chrono::seconds(2);
}  // namespace

bool FileStorage::FindDeadKeys(
    const std::vector<std::pair<int64_t, std::string>>& bucket_keys,
    bool offload_targets,
    std::unordered_map<int64_t, std::vector<std::string>>& dead_keys) {
    std::unordered_map<TenantId, std::vector<size_t>, TenantIdHash>
        indices_by_tenant;
    for (size_t i = 0; i < bucket_keys.size(); ++i) {
        indices_by_tenant[TenantId::ParseScopedKey(bucket_keys[i].second).first]
            .push_back(i);
    }
    const auto is_ours = [this](const Replica::Descriptor& replica) {
        const auto* disk =
            std::get_if<LocalDiskDescriptor>(&replica.descriptor_variant);
        return disk != nullptr && disk->transport_endpoint == local_rpc_addr_;
    };
    for (const auto& [tenant_id, indices] : indices_by_tenant) {
        for (size_t begin = 0, end = 0; begin < indices.size(); begin = end) {
            std::vector<std::string> keys;
            for (size_t bytes = 0;
                 end < indices.size() && keys.size() < kReclaimQueryKeys &&
                 bytes < kReclaimQueryKeyBytes;
                 ++end) {
                keys.push_back(
                    TenantId::ParseScopedKey(bucket_keys[indices[end]].second)
                        .second);
                bytes += keys.back().size();
            }
            auto results = client_->BatchQueryReadOnly(keys, tenant_id.value());
            for (size_t i = 0; i < results.size(); ++i) {
                // Stored key: dead once the object is gone (replica lists omit
                // unreadable replicas). Offload target: dead without ours.
                bool dead = false;
                if (results[i]) {
                    dead = offload_targets &&
                           std::none_of(results[i]->replicas.begin(),
                                        results[i]->replicas.end(), is_ours);
                } else if (results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                    dead = !offload_targets;
                } else if (results[i].error() !=
                           ErrorCode::REPLICA_IS_NOT_READY) {
                    return false;
                }
                if (dead) {
                    const auto& [bucket_id, storage_key] =
                        bucket_keys[indices[begin + i]];
                    dead_keys[bucket_id].push_back(storage_key);
                }
            }
        }
    }
    return true;
}

void FileStorage::DropStaleCopiesOfOffloadTargets(
    BucketStorageBackend& backend,
    const std::unordered_map<std::string, int64_t>& storage_object_sizes) {
    if (config_.reclaim_interval_seconds == 0 || !MasterKnowsOurObjects()) {
        return;
    }
    // A target we still map is a stale copy of a removed object unless the
    // master lists our replica; left mapped, the new value would be skipped.
    const auto mapped = backend.GetMappedBuckets(storage_object_sizes);
    std::unordered_map<int64_t, std::vector<std::string>> stale;
    if (!mapped.empty() &&
        FindDeadKeys(mapped, /*offload_targets=*/true, stale)) {
        ColdReadInvalidation invalidate(*this);
        backend.UnmapKeys(stale);
    }
}

void FileStorage::ReclaimRemovedObjects() {
    auto bucket_backend =
        std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_);
    if (!bucket_backend) {
        return;
    }
    if (config_.reclaim_interval_seconds == 0 || reclaim_disabled_ ||
        !MasterKnowsOurObjects()) {
        reclaim_dead_keys_.clear();
        return;
    }
    auto verdicts = std::move(reclaim_dead_keys_);
    reclaim_dead_keys_.clear();

    const auto now = std::chrono::steady_clock::now();
    auto store_metadata = bucket_backend->GetStoreMetadata();
    if (now >= next_reclaim_at_ && store_metadata) {
        next_reclaim_at_ =
            now + std::chrono::seconds(config_.reclaim_interval_seconds);
        // The share is fixed per lap from the key count at its start, so a
        // lap takes about reclaim_cycle_seconds as buckets go.
        if (reclaim_passes_left_ == 0) {
            reclaim_passes_left_ =
                std::max<uint32_t>(1, config_.reclaim_cycle_seconds /
                                          config_.reclaim_interval_seconds);
            reclaim_keys_per_pass_ = std::max<size_t>(
                1, (store_metadata->total_keys + reclaim_passes_left_ - 1) /
                       reclaim_passes_left_);
        }
        --reclaim_passes_left_;

        auto candidates = bucket_backend->GetReclaimCandidates(
            reclaim_cursor_, reclaim_keys_per_pass_);
        std::vector<std::pair<int64_t, std::string>> bucket_keys;
        for (size_t i = 0; i < candidates.size(); ++i) {
            auto& [bucket_id, storage_keys] = candidates[i];
            reclaim_dead_keys_[bucket_id];
            for (auto& storage_key : storage_keys) {
                bucket_keys.emplace_back(bucket_id, std::move(storage_key));
            }
            if (bucket_keys.size() < kReclaimQueryKeys &&
                i + 1 < candidates.size()) {
                continue;
            }
            // A master that does not answer for every key voids this pass
            // and the previous one's verdicts; a later pass takes them again.
            if (!FindDeadKeys(bucket_keys, /*offload_targets=*/false,
                              reclaim_dead_keys_)) {
                LOG(WARNING) << "Reclaim pass skipped: the master did not "
                                "answer for every key";
                reclaim_dead_keys_.clear();
                return;
            }
            bucket_keys.clear();
            reclaim_cursor_ = bucket_id;
            if (std::chrono::steady_clock::now() >= now + kReclaimPassBudget) {
                break;
            }
        }
    }
    if (!verdicts.empty()) {
        ColdReadInvalidation invalidate(*this);
        bucket_backend->RemoveDeadBuckets(verdicts);
    }
}

tl::expected<bool, ErrorCode> FileStorage::IsEnableOffloading() {
    auto is_enable_offloading_result = storage_backend_->IsEnableOffloading();
    if (!is_enable_offloading_result) {
        LOG(ERROR) << "Failed to get enabling offload: "
                   << is_enable_offloading_result.error();
        return tl::make_unexpected(is_enable_offloading_result.error());
    }

    auto enable_offloading = is_enable_offloading_result.value();

    return enable_offloading;
}

tl::expected<void, ErrorCode> FileStorage::Heartbeat(bool run_maintenance,
                                                     bool* productive) {
    if (productive) *productive = false;
    if (client_ == nullptr) {
        LOG(ERROR) << "client is nullptr";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Released once the offload pass below is over (see offload_pass_mutex_).
    MutexLocker offload_pass(&offload_pass_mutex_);

    ApplyDiskFence();

    // A drain deregistered the disk tier on purpose. Skipping the whole tick
    // matters for the SEGMENT_NOT_FOUND branch below, which would re-mount the
    // segment and re-register every object; there is also no point taking new
    // offload work for a store that is leaving. The client TTL is renewed by
    // Ping on the storage heartbeat thread, not here, so the client stays
    // alive for its memory segments. A disk fence latches the same way.
    if (draining_.load()) {
        UnmountLocalDiskIfPending();
        return {};
    }

    // Join previous rescan if completed
    if (rescan_future_.valid() && rescan_future_.wait_for(std::chrono::seconds(
                                      0)) == std::future_status::ready) {
        rescan_future_ = std::future<void>();
    }

    std::vector<OffloadTaskItem>
        offloading_objects;  // Objects selected for offloading

    // === STEP 1: Send heartbeat and get offloading decisions ===
    {
        MutexLocker locker(&offloading_mutex_);
        // Re-checked under the lock: the entry check above is only a fast
        // path. A drain (which latches and deregisters under this same
        // mutex) may have completed while this tick was parked on it; going
        // on would hit SEGMENT_NOT_FOUND below and re-mount the segment the
        // drain just deregistered.
        if (draining_.load()) {
            return {};
        }
        // A quota stop can outlive a failed registration or a later removal.
        if (!enable_offloading_) {
            auto available = IsEnableOffloading();
            if (!available) return tl::make_unexpected(available.error());
            enable_offloading_ = *available;
        }
        auto fetch_offload_tasks = [&]() -> tl::expected<void, ErrorCode> {
            return client_->OffloadObjectHeartbeat(enable_offloading_,
                                                   offloading_objects);
        };
        auto heartbeat_result = fetch_offload_tasks();
        if (!heartbeat_result) {
            ErrorCode err = heartbeat_result.error();
            if (err == ErrorCode::SEGMENT_NOT_FOUND) {
                // Master lost our LOCAL_DISK segment (likely restarted).
                // Re-register the segment, retry the heartbeat, and
                // trigger async ScanMeta to re-register object metadata.
                LOG(WARNING) << "OffloadObjectHeartbeat returned "
                             << "SEGMENT_NOT_FOUND, attempting to "
                             << "re-register local disk segment and "
                             << "re-register object metadata";
                // A rescan is owed from here on, even if the remount reply
                // or the retried heartbeat below is lost.
                segment_lost_epoch_.fetch_add(1);
                reclaim_dead_keys_.clear();
                auto remount_result = client_->MountLocalDiskSegment(
                    enable_offloading_, local_rpc_addr_);
                if (remount_result) {
                    // Report configured SSD capacity so the Master can
                    // restore file_total_capacity_ (the denominator in
                    // "SSD Storage: X / Y").  This was lost on restart;
                    // re-reporting it here avoids the 0 B display.
                    if (config_.total_size_limit > 0) {
                        auto cap_result = client_->ReportSsdCapacity(
                            config_.total_size_limit);
                        if (!cap_result) {
                            LOG(WARNING)
                                << "ReportSsdCapacity failed during "
                                << "heartbeat recovery: " << cap_result.error();
                        }
                    }
                    heartbeat_result = fetch_offload_tasks();
                    if (!heartbeat_result) {
                        LOG(ERROR) << "Heartbeat failed after re-registration: "
                                   << heartbeat_result.error();
                        return heartbeat_result;
                    }
                    // Master lost all object metadata on restart.
                    // Trigger async ScanMeta to re-register them,
                    // same as what Init() does on startup.
                    if (!rescan_future_.valid()) {
                        LOG(INFO) << "Triggering background metadata rescan "
                                  << "after LOCAL_DISK segment re-registration";
                        metadata_resync_pending_.store(true);
                        rescan_future_ = std::async(
                            std::launch::async,
                            [this, epoch = segment_lost_epoch_.load()]() {
                                auto result = ReRegisterOffloadedObjects();
                                if (!result) {
                                    LOG(ERROR) << "Background metadata rescan "
                                               << "failed: " << result.error();
                                } else {
                                    rescanned_epoch_.store(epoch);
                                    metadata_resync_pending_.store(false);
                                }
                            });
                    }
                } else {
                    LOG(ERROR) << "Failed to re-register local disk segment: "
                               << remount_result.error();
                    return tl::make_unexpected(remount_result.error());
                }
            } else {
                LOG(ERROR) << "Failed to send heartbeat with error: " << err;
                return heartbeat_result;
            }
        }
    }

    // Retry a failed rescan, or one owed to a later segment loss, on regular
    // maintenance ticks; only after a successful heartbeat, as an unmounted
    // segment registers nothing.
    if (run_maintenance &&
        (metadata_resync_pending_.load() ||
         rescanned_epoch_.load() != segment_lost_epoch_.load()) &&
        !rescan_future_.valid()) {
        LOG(INFO) << "Retrying background metadata rescan";
        rescan_future_ = std::async(
            std::launch::async, [this, epoch = segment_lost_epoch_.load()]() {
                auto result = ReRegisterOffloadedObjects();
                if (!result) {
                    LOG(ERROR) << "Background metadata rescan retry "
                               << "failed: " << result.error();
                } else {
                    rescanned_epoch_.store(epoch);
                    metadata_resync_pending_.store(false);
                }
            });
    }

    // Generic removal reclaims files through metadata-checked eviction, not a
    // backend-wide wipe that could remove managed objects or another tenant.
    // === STEP 2: Persist offloaded objects (trigger actual data migration) ===
    bool offload_productive = false;
    auto offload_result =
        OffloadObjects(offloading_objects, &offload_productive);
    if (!offload_result) {
        LOG(ERROR) << "Failed to persist objects with error: "
                   << offload_result.error();
        // A full disk is a reason to reclaim, not to skip it.
        ReclaimRemovedObjects();
        return offload_result;
    }
    if (productive) *productive = offload_productive;

    VLOG(1) << "Completed heartbeat with offloaded objects count: "
            << offloading_objects.size();
    offload_pass.unlock();

    if (run_maintenance) {
        // Reclaim, promotion, and watermark maintenance retain the regular
        // cadence even while offload-only ticks are polling for more work.
        ReclaimRemovedObjects();

        // Drive any pending L2->L1 promotion work for this client. Failures
        // inside ProcessPromotionTasks are logged per-key and do not propagate;
        // promotion is best-effort and must never break offload.
        (void)ProcessPromotionTasks();

        // Proactive disk watermarks keep LOCAL_DISK usage below the configured
        // low watermark even when no new write arrives to trigger reactive
        // eviction.
        auto disk_eviction_result = RunDiskWatermarkEviction();
        if (!disk_eviction_result) {
            LOG(WARNING) << "Disk watermark eviction failed: "
                         << disk_eviction_result.error();
        }
    }
    return {};
}

void FileStorage::NotifyFailedOffloads(
    const std::vector<OffloadTaskItem>& tasks) {
    if (tasks.empty()) return;
    if (!client_) {
        LOG(ERROR) << "[OFFLOAD] cannot NACK tasks without client, count="
                   << tasks.size();
        return;
    }
    std::vector<StorageObjectMetadata> metadata(
        tasks.size(), StorageObjectMetadata{-1, 0, 0, -1, ""});
    const auto result = client_->NotifyOffloadSuccess(tasks, metadata);
    if (!result) {
        LOG(WARNING) << "[OFFLOAD] failed-task NACK error=" << result.error()
                     << " count=" << tasks.size();
    }
}

void FileStorage::CancelDeferredOffloads() {
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(deferred_task_by_storage_key_.size());
    for (const auto& [_, task] : deferred_task_by_storage_key_)
        tasks.push_back(task);
    deferred_task_by_storage_key_.clear();
    if (auto backend =
            std::dynamic_pointer_cast<BucketStorageBackend>(storage_backend_)) {
        backend->ClearUngroupedOffloadingObjects();
    }
    NotifyFailedOffloads(tasks);
}

ColdWriteBuffer::~ColdWriteBuffer() {
    if (fd >= 0) close(fd);
    if (reserved_bytes) reserved_bytes->fetch_sub(size);
}

tl::expected<std::shared_ptr<ColdWriteBuffer>, ErrorCode>
FileStorage::CreateColdWriteBuffer(uint64_t size) {
    const auto limit =
        static_cast<uint64_t>(std::max<int64_t>(0, config_.total_size_limit));
    auto reserved = cold_staging_bytes_->load();
    do {
        if (size == 0 || size > limit || reserved > limit - size)
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    } while (
        !cold_staging_bytes_->compare_exchange_weak(reserved, reserved + size));
    auto buffer = std::make_shared<ColdWriteBuffer>();
    buffer->size = size;
    buffer->reserved_bytes = cold_staging_bytes_;
    for (const auto& root : ResolveOffloadDiskPaths(config_.storage_filepath)) {
        std::error_code ec;
        const auto space = std::filesystem::space(root, ec);
        // Reserve the spool now and leave room for its native-format commit.
        if (ec || size > space.available / 2) continue;
        auto pattern =
            (std::filesystem::path(root) / ".cold-ranges-XXXXXX").string();
        const int fd = mkstemp(pattern.data());
        if (fd < 0) continue;
        if (unlink(pattern.c_str()) != 0) {
            close(fd);
            continue;
        }
        const int error = posix_fallocate(fd, 0, size);
        if (error != 0) {
            close(fd);
            continue;
        }
        buffer->fd = fd;
        return buffer;
    }
    return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
}

tl::expected<void, ErrorCode> FileStorage::PrepareColdWrite(
    const ColdWriteRequest& request) {
    if (!cold_write_journal_)
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    if (request.reservation != 0 && request.group_id.empty())
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    return cold_write_journal_->Put(
        TenantId(request.tenant).MakeScopedKey(request.key), request);
}

tl::expected<void, ErrorCode> FileStorage::CancelUnpublishedColdWrite(
    const ColdWriteRequest& request) {
    if (!cold_write_journal_)
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    // Called before serving writes, or with the ranged session locked and
    // drained. Published data retains its recovery token even when cancel is
    // retried.
    const auto key = TenantId(request.tenant).MakeScopedKey(request.key);
    auto exists = Exists(key);
    if (!exists) return tl::make_unexpected(exists.error());
    if (*exists) return {};
    return cold_write_journal_->Remove(key, request);
}

tl::expected<void, ErrorCode> FileStorage::RecoverOffloadedObjects(
    const std::vector<std::string>& keys,
    std::vector<StorageObjectMetadata>& metadatas) {
    auto entries = cold_write_journal_->List();
    if (!entries) return tl::make_unexpected(entries.error());
    std::optional<ErrorCode> retry_error;
    std::vector<std::string> ordinary_keys;
    std::vector<StorageObjectMetadata> ordinary_metadata;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto found = entries->find(keys[i]);
        if (found != entries->end()) {
            // The journal identifies a committed reservation; only the master
            // may transfer that authority to a new owner incarnation.
            auto recovered = found->second.owner == client_->getClientId()
                                 ? client_->FinishColdWrite(found->second)
                                 : client_->ReattachColdWrite(found->second);
            if (!recovered && (recovered.error() ==
                                   ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
                               recovered.error() == ErrorCode::RPC_FAIL ||
                               recovered.error() == ErrorCode::INTERNAL_ERROR))
                retry_error = recovered.error();
            if (!recovered)
                LOG(WARNING) << "Cold recovery deferred for key=" << keys[i]
                             << ", error=" << recovered.error();
            continue;
        }
        ordinary_keys.push_back(keys[i]);
        ordinary_metadata.push_back(metadatas[i]);
    }
    if (ordinary_keys.empty()) {
        if (retry_error) return tl::make_unexpected(*retry_error);
        return {};
    }
    auto tasks =
        BuildOffloadTasksFromStorageKeys(ordinary_keys, ordinary_metadata);
    auto result = client_->NotifyOffloadSuccess(tasks, ordinary_metadata);
    if (!result) return result;
    if (retry_error) return tl::make_unexpected(*retry_error);
    return {};
}

tl::expected<int64_t, ErrorCode> FileStorage::OffloadStream(
    const std::string& key, uint64_t size,
    const StorageBackendInterface::StreamWriter& writer,
    std::function<ErrorCode(const std::vector<std::string>&,
                            std::vector<StorageObjectMetadata>&)>
        complete) {
    std::unique_lock lock(disk_write_mutex_);
    return storage_backend_->OffloadStream(
        key, size, writer, std::move(complete),
        [this](const std::vector<std::string>& keys) {
            return NotifyEvictedDiskReplicas(keys);
        });
}

void FileStorage::RemoveAll() {
    std::lock_guard<std::mutex> cycle_lock(offload_cycle_mutex_);
    std::unique_lock disk_write_lock(disk_write_mutex_);
    CancelDeferredOffloads();
    // Explicit physical reset: this bypasses per-object metadata protection
    // and clears every tenant sharing the backend. Generic Client::RemoveAll
    // must not request it; callers must ensure no live object depends on the
    // files being removed.
    if (storage_backend_) {
        ColdReadInvalidation invalidate(*this);
        storage_backend_->RemoveAll();
    }
    LOG(INFO) << "FileStorage::RemoveAll: cleared storage backend";
}

tl::expected<void, ErrorCode> FileStorage::DrainLocalDiskSegment(
    uint64_t grace_period_ms) {
    if (client_ == nullptr) {
        LOG(ERROR) << "client is nullptr";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Deregistering ends this store's copies on the master, which may then
    // free their sources (async offload-on-evict), while an offload pass
    // may still be reading them: it holds no lease on them. So latch first,
    // which stops a pass at its next bucket (it NACKs the rest), and wait
    // for the pass to end before deregistering.
    draining_.store(true);
    MutexLocker offload_pass(&offload_pass_mutex_);
    std::unique_lock<std::mutex> cycle_lock(offload_cycle_mutex_);

    // Latch and deregister under offloading_mutex_, the lock Heartbeat holds
    // across its master RPCs and the SEGMENT_NOT_FOUND re-mount. The latch
    // alone is not enough: a heartbeat that read draining_ == false before
    // this store() and was then scheduled out would, on resume, see
    // SEGMENT_NOT_FOUND from the deregistration below and re-mount the
    // segment. Under the mutex, such a tick is either still parked on the
    // lock (it re-checks draining_ once it gets it and skips) or it already
    // finished its RPCs before we latched (anything it mounted or registered
    // is deregistered again right here, and the master refuses registrations
    // that arrive after this call returns -- see
    // MasterService::NotifyOffloadSuccess).
    tl::expected<void, ErrorCode> result;
    {
        MutexLocker locker(&offloading_mutex_);
        draining_.store(true);

        // On failure the latch stays and the heartbeat retries the unmount.
        result = client_->UnmountLocalDiskSegment();
        if (result) {
            local_disk_unmounted_ = true;
        }
    }
    CancelDeferredOffloads();
    cycle_lock.unlock();
    offload_pass.unlock();
    if (!result) {
        LOG(ERROR) << "action=drain_local_disk_segment, error="
                   << result.error();
        return result;
    }
    LOG(INFO) << "action=drain_local_disk_segment, grace_period_ms="
              << grace_period_ms;
    if (grace_period_ms > 0) {
        std::this_thread::sleep_for(std::chrono::milliseconds(grace_period_ms));
    }
    return {};
}

void FileStorage::WakeHeartbeat() {
    std::lock_guard<std::mutex> lock(heartbeat_wake_mutex_);
    if (heartbeat_timer_) {
        heartbeat_timer_->Enable();
    }
}

int FileStorage::CheckFilesystem(bool sync_first) const {
    if (test_filesystem_check_) return test_filesystem_check_(sync_first);
    // On XFS, fstat fails with EIO exactly when the filesystem is shut down,
    // without device I/O (statfs keeps succeeding). XFS shuts down only when
    // a log write fails, which usually comes after the first EIO a store
    // sees, so sync_first forces the log with syncfs; its own result is
    // ignored (it also reports a single bad file's writeback error once).
    // stat on the path gives the same signal if the dir fd failed to open.
    // syncfs runs on the failing I/O thread. A device that fails the
    // triggering call quickly but wedges writeback can park it here; that
    // thread is already stuck on that device, and hang detection is out of
    // scope.
    // The failure does not say which disk it came from, so every root is
    // checked; the master has one LOCAL_DISK segment per client, so any dead
    // root fences the whole disk tier. An errno that does not mean a dead
    // filesystem (ENOENT on a missing root) does not hide one that does.
    for (const auto& root : disk_roots_) {
        if (sync_first && root.fd >= 0) (void)::syncfs(root.fd);
        struct stat st;
        const int rc = root.fd >= 0 ? ::fstat(root.fd, &st)
                                    : ::stat(root.path.c_str(), &st);
        const int err = rc == 0 ? 0 : errno;
        if (ClassifyDiskErrno(err) != DiskErrorAction::kIgnore) return err;
    }
    return 0;
}

std::optional<FileStorage::DiskFailure> FileStorage::RunFilesystemChecks(
    DiskFailure failure, int& check_err) {
    {
        MutexLocker locker(&filesystem_check_mutex_);
        if (filesystem_check_running_) {
            // The running check may have looked before this failure, so the
            // failure gets a check of its own after it. Queued failures share
            // that check, which runs syncfs if any of them needs it.
            if (!queued_disk_failure_ || CheckNeedsSyncfs(failure.op)) {
                queued_disk_failure_ = failure;
            }
            return std::nullopt;
        }
        filesystem_check_running_ = true;
    }
    while (true) {
        const bool sync_first = CheckNeedsSyncfs(failure.op);
        check_err = CheckFilesystem(sync_first);
        const bool filesystem_down =
            ClassifyDiskErrno(check_err) != DiskErrorAction::kIgnore;
        if (!filesystem_down) {
            LOG(WARNING) << "action=disk_error_not_fenced, op=" << failure.op
                         << ", errno=" << failure.err << " ("
                         << strerror(failure.err) << "), check="
                         << (sync_first ? "syncfs+fstat" : "fstat");
        }
        MutexLocker locker(&filesystem_check_mutex_);
        if (filesystem_down || !queued_disk_failure_ || disk_fenced_.load()) {
            // Released under the same lock that queues, so no failure is
            // queued after the last look.
            filesystem_check_running_ = false;
            queued_disk_failure_.reset();
            if (filesystem_down) return failure;
            return std::nullopt;
        }
        failure = *queued_disk_failure_;
        queued_disk_failure_.reset();
    }
}

void FileStorage::OnDiskError(int err, const char* op) {
    const DiskErrorAction action = ClassifyDiskErrno(err);
    if (disk_fenced_.load() || action == DiskErrorAction::kIgnore) return;
    DiskFailure failure{err, op};
    int check_err = 0;
    if (action == DiskErrorAction::kCheckFilesystem) {
        auto fencing = RunFilesystemChecks(failure, check_err);
        if (!fencing) return;
        failure = *fencing;
    }
    if (disk_fenced_.exchange(true)) return;
    LOG(ERROR) << "action=disk_fence, op=" << failure.op
               << ", errno=" << failure.err << " (" << strerror(failure.err)
               << "), fs_check_errno=" << check_err
               << ", path=" << config_.storage_filepath;
    if (ssd_metric_) ssd_metric_->ssd_disk_fenced.update(1);
    WakeHeartbeat();
}

void FileStorage::ApplyDiskFence() {
    if (!disk_fenced_.load() || draining_.load()) return;
    std::lock_guard<std::mutex> cycle_lock(offload_cycle_mutex_);
    MutexLocker locker(&offloading_mutex_);
    if (draining_.load()) return;
    enable_offloading_ = false;
    draining_.store(true);
    CancelDeferredOffloads();
    if (local_disk_unmounted_) return;  // a drain already deregistered
    // Unmounting drops the master's queue of offload tasks for this store but
    // not the source-replica references those tasks hold, which would pin the
    // memory replicas until the master's TTL reaper. A heartbeat with
    // offloading disabled releases both. Best effort: the TTL is the backstop.
    std::vector<OffloadTaskItem> discarded;
    auto result = client_->OffloadObjectHeartbeat(false, discarded);
    LOG(INFO) << "action=release_offload_queue, result="
              << (result ? ErrorCode::OK : result.error());
}

void FileStorage::UnmountLocalDiskIfPending() {
    MutexLocker locker(&offloading_mutex_);
    if (local_disk_unmounted_) return;
    auto result = client_->UnmountLocalDiskSegment();
    if (result) {
        LOG(INFO) << "action=unmount_local_disk_segment, result=OK";
    } else {
        LOG(WARNING) << "action=unmount_local_disk_segment, result="
                     << result.error();
    }
    local_disk_unmounted_ = result.has_value();
}

namespace {

// RAII guard for master-side promotion state: unless dismissed, the
// destructor notifies the master that promotion failed so the staged
// PROCESSING replica and the in-flight slot are released eagerly instead of
// waiting for the reaper TTL. NotifyPromotionFailure is idempotent and
// best-effort - the reaper is the long-stop.
class PromotionStateGuard {
   public:
    PromotionStateGuard(Client* client, std::string key, std::string tenant_id)
        : client_(client),
          key_(std::move(key)),
          tenant_id_(std::move(tenant_id)) {}

    ~PromotionStateGuard() {
        if (dismissed_ || client_ == nullptr) {
            return;
        }
        auto release = client_->NotifyPromotionFailure(key_, tenant_id_);
        if (!release) {
            VLOG(1) << "Promotion: NotifyPromotionFailure failed for key="
                    << key_ << ", error=" << release.error()
                    << "; master reaper will reclaim on TTL expiry";
        }
    }

    void Dismiss() { dismissed_ = true; }

    PromotionStateGuard(const PromotionStateGuard&) = delete;
    PromotionStateGuard& operator=(const PromotionStateGuard&) = delete;

   private:
    Client* client_;
    std::string key_;
    std::string tenant_id_;
    bool dismissed_{false};
};

}  // namespace

tl::expected<void, ErrorCode> FileStorage::PromoteOneKeyFromLocalDisk(
    const std::string& key, const std::string& tenant_id, int64_t size,
    bool* dram_pressure) {
    const auto storage_key = TenantId(tenant_id).MakeScopedKey(key);
    if (size <= 0) {
        LOG(WARNING) << "Promotion: skipping key=" << key
                     << " with non-positive size=" << size;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // No segment preference from the client: let master pick from any
    // DRAM segment.
    const std::vector<std::string> preferred_segments;

    auto alloc_result = client_->PromotionAllocStart(
        key, tenant_id, static_cast<uint64_t>(size), preferred_segments);
    if (!alloc_result) {
        // AllocStart failed (typically NO_AVAILABLE_HANDLE under
        // DRAM pressure). No staged buffer to release, but the
        // task entry already claimed a promotion_in_flight_ slot
        // at admission. Notify the master to release it
        // immediately; otherwise the slot stays pinned for the
        // reaper TTL (~10 min default), turning transient DRAM
        // pressure into a sustained outage of promotion_queue_limit_.
        // Notify is idempotent and handles alloc_id == 0 correctly.
        if (alloc_result.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
            if (dram_pressure != nullptr) {
                *dram_pressure = true;
            }
            VLOG(1) << "PromotionAllocStart hit DRAM pressure for key=" << key
                    << ", error=" << alloc_result.error()
                    << "; releasing master slot";
        } else {
            LOG_EVERY_N(WARNING, 100)
                << "PromotionAllocStart failed for key=" << key
                << ", error=" << alloc_result.error()
                << "; releasing master slot";
        }
        auto release = client_->NotifyPromotionFailure(key, tenant_id);
        if (!release) {
            VLOG(1) << "Promotion: NotifyPromotionFailure failed for key="
                    << key << ", error=" << release.error()
                    << "; master reaper will reclaim on TTL expiry";
        }
        return tl::make_unexpected(alloc_result.error());
    }

    // Every failure path past this point has a master-side staged
    // PROCESSING MEMORY buffer and an incremented in-flight slot.
    // The guard eagerly notifies the master on failure so the buffer is
    // reclaimed and the slot is freed; otherwise transient SSD
    // throttling or RDMA flakes saturate promotion_queue_limit_
    // for the full reaper TTL.
    PromotionStateGuard guard(client_.get(), key, tenant_id);

    // (a) Allocate an O_DIRECT-aligned staging buffer and read the bytes
    // from the local SSD backend into it. AllocateBatch returns a
    // shared_ptr<AllocatedBatch> whose BufferHandles RAII-release the
    // staging space when the local goes out of scope.
    std::vector<std::string> single_key{storage_key};
    std::vector<int64_t> single_size{size};
    auto allocate_res =
        AllocateBatch(single_key, single_size, *client_buffer_allocator_);
    if (!allocate_res) {
        LOG(WARNING) << "Promotion: AllocateBatch failed for key=" << key
                     << ", error=" << allocate_res.error();
        return tl::make_unexpected(allocate_res.error());
    }
    auto staging = allocate_res.value();
    auto load_res = BatchLoad(staging->slices);
    if (!load_res) {
        LOG(WARNING) << "Promotion: BatchLoad failed for key=" << key
                     << ", error=" << load_res.error();
        return tl::make_unexpected(load_res.error());
    }

    // (b) TE-write from the staging slice into the freshly-allocated
    // MEMORY replica. Slice ptr may have been bumped by O_DIRECT offset
    // correction in BatchLoad, so re-read it from the slice map.
    auto slice_it = staging->slices.find(storage_key);
    if (slice_it == staging->slices.end()) {
        LOG(WARNING) << "Promotion: staging slice missing for key=" << key;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    std::vector<Slice> tx_slices{slice_it->second};
    ErrorCode write_err = client_->PromotionWrite(
        alloc_result.value().memory_descriptor, tx_slices);
    if (write_err != ErrorCode::OK) {
        LOG(WARNING) << "Promotion: TransferWrite failed for key=" << key
                     << ", error=" << write_err;
        return tl::make_unexpected(write_err);
    }

    // (c) Commit. Master flips the PROCESSING replica to COMPLETE and it
    // becomes visible to readers.
    auto notify_res = client_->NotifyPromotionSuccess(key, tenant_id);
    if (!notify_res) {
        // The write landed but the commit failed. We can't retry the
        // commit (the success path is one-shot via alloc_id), and we
        // don't know whether the failure was transient or structural.
        // Release the master-side state so the slot is reusable; the
        // bytes we wrote become stranded under a soon-to-be-erased
        // PROCESSING replica, which is harmless.
        LOG(WARNING) << "Promotion: NotifyPromotionSuccess failed for key="
                     << key << ", error=" << notify_res.error();
        return tl::make_unexpected(notify_res.error());
    }

    guard.Dismiss();
    VLOG(1) << "Promotion completed for key=" << key << ", size=" << size;
    return {};
}

tl::expected<void, ErrorCode> FileStorage::PrefetchKeys(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
    bool* dram_pressure, PrefetchKeyCallback on_key_done,
    const std::string& tenant_id) {
    if (client_ == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (keys.size() != sizes.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Default (empty) means the holder's own tenant; a delegated prefetch
    // carries the requester's tenant explicitly.
    const std::string effective_tenant =
        tenant_id.empty() ? client_->tenant_id() : tenant_id;
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& key = keys[i];
        const int64_t size = sizes[i];
        bool key_dram_pressure = false;
        auto result = PromoteOneKeyFromLocalDisk(key, effective_tenant, size,
                                                 &key_dram_pressure);
        if (key_dram_pressure && dram_pressure != nullptr) {
            *dram_pressure = true;
        }
        if (ssd_metric_ != nullptr) {
            if (result) {
                ssd_metric_->prefetch_complete_total.fetch_add(
                    1, std::memory_order_relaxed);
            } else {
                ssd_metric_->prefetch_fail_total.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
        if (on_key_done) {
            on_key_done(key, result.has_value());
        }
        if (key_dram_pressure) {
            // DRAM saturated: stop the batch here. Each further key would
            // burn the same doomed alloc round-trip while eviction fights
            // for the same memory; the caller enters cooldown instead.
            VLOG(1) << "PrefetchKeys: DRAM pressure at key=" << key
                    << ", skipping " << (keys.size() - i - 1)
                    << " remaining keys";
            break;
        }
    }
    return {};
}

void FileStorage::RecordPrefetchFailure() {
    if (ssd_metric_ != nullptr) {
        ssd_metric_->prefetch_fail_total.fetch_add(1,
                                                   std::memory_order_relaxed);
    }
}

std::optional<int64_t> FileStorage::LookupLocalObjectSize(
    const std::string& key, const std::string& tenant_id) const {
    if (!storage_backend_) {
        return std::nullopt;
    }
    if (auto size = storage_backend_->GetObjectDataSize(key);
        size && *size > 0) {
        return size;
    }
    // Tenant-scoped fallback: bucket keys are stored scoped by tenant.
    const std::string& lookup_tenant = tenant_id.empty() && client_ != nullptr
                                           ? client_->tenant_id()
                                           : tenant_id;
    if (!lookup_tenant.empty()) {
        const auto scoped = TenantId(lookup_tenant).MakeScopedKey(key);
        if (scoped != key) {
            if (auto size = storage_backend_->GetObjectDataSize(scoped);
                size && *size > 0) {
                return size;
            }
        }
    }
    return std::nullopt;
}

tl::expected<void, ErrorCode> FileStorage::ProcessPromotionTasks() {
    if (client_ == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<PromotionTaskItem> promotion_objects;
    auto heartbeat_result =
        client_->PromotionObjectHeartbeat(promotion_objects);
    if (!heartbeat_result) {
        // SEGMENT_NOT_FOUND happens between MountLocalDiskSegment and the
        // first heartbeat tick if the master forgets us (e.g. across a master
        // restart): benign no-op until next ReMount.
        if (heartbeat_result.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            return {};
        }
        LOG(WARNING) << "PromotionObjectHeartbeat failed: "
                     << heartbeat_result.error();
        return tl::make_unexpected(heartbeat_result.error());
    }
    if (promotion_objects.empty()) {
        return {};
    }

    VLOG(1) << "ProcessPromotionTasks pulled " << promotion_objects.size()
            << " promotion candidate(s) from master";

    // The master caps per-heartbeat work via PromotionObjectHeartbeat,
    // returning at most one task per call so the heartbeat thread stays
    // within the client-liveness window even for large objects. Leftover
    // work stays queued in the master's promotion_objects map and is
    // returned on subsequent heartbeats; we process whatever we received
    // here without a second client-side cap.
    for (const auto& task : promotion_objects) {
        PromoteOneKeyFromLocalDisk(task.key, task.tenant_id, task.size,
                                   nullptr);
    }

    return {};
}

tl::expected<void, ErrorCode> FileStorage::BatchLoad(
    std::unordered_map<std::string, Slice>& batch_object) {
    if (disk_fenced_) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    auto start_time = std::chrono::steady_clock::now();
    auto result = storage_backend_->BatchLoad(batch_object);
    auto end_time = std::chrono::steady_clock::now();
    auto elapsed_time = std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time)
                            .count();
    VLOG(1) << "Time taken for BatchStore: " << elapsed_time
            << "us,with keys count: " << batch_object.size();
    if (!result) {
        LOG(ERROR) << "Batch load object failed,err_code = " << result.error();
    } else if (ssd_metric_) {
        int64_t total_bytes = 0;
        for (const auto& [key, slice] : batch_object) {
            total_bytes += slice.size;
        }
        ssd_metric_->ssd_read_ops.inc(batch_object.size());
        ssd_metric_->ssd_read_bytes.inc(total_bytes);
        ssd_metric_->ssd_read_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_read_latency_summary.observe(elapsed_time);
        ssd_metric_->ssd_total_ops.inc(batch_object.size());
        ssd_metric_->ssd_total_bytes.inc(total_bytes);
        ssd_metric_->ssd_total_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_total_latency_summary.observe(elapsed_time);
    }
    return result;
}

tl::expected<void, ErrorCode> FileStorage::BatchLoadSpans(
    std::unordered_map<std::string, StorageValueSpan>& spans) {
    if (disk_fenced_) return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    auto start_time = std::chrono::steady_clock::now();
    auto result = storage_backend_->BatchLoadSpans(spans);
    auto elapsed_time = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - start_time)
                            .count();
    if (!result) {
        LOG(ERROR) << "Batch load span failed, err_code = " << result.error();
        return result;
    }
    if (ssd_metric_) {
        int64_t total_bytes = 0;
        for (const auto& [key, span] : spans) {
            (void)key;
            total_bytes += static_cast<int64_t>(span.slice.size);
        }
        ssd_metric_->ssd_read_ops.inc(spans.size());
        ssd_metric_->ssd_read_bytes.inc(total_bytes);
        ssd_metric_->ssd_read_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_read_latency_summary.observe(elapsed_time);
        ssd_metric_->ssd_total_ops.inc(spans.size());
        ssd_metric_->ssd_total_bytes.inc(total_bytes);
        ssd_metric_->ssd_total_latency_us.observe(elapsed_time);
        ssd_metric_->ssd_total_latency_summary.observe(elapsed_time);
    }
    return result;
}

tl::expected<void, ErrorCode> FileStorage::BatchQuerySegmentSlices(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    std::unordered_map<std::string, std::vector<Slice>>& batched_slices) {
    // The offload task's refcount already pins the source replica; a read
    // lease would keep the object unevictable for a full TTL after offload.
    auto batched_query_results = client_->BatchQueryReadOnly(keys, tenant_id);
    if (batched_query_results.empty()) {
        return {};
    }
    for (size_t i = 0; i < batched_query_results.size(); ++i) {
        if (batched_query_results[i]) {
            for (const auto& descriptor :
                 batched_query_results[i].value().replicas) {
                if (client_->IsReplicaOnLocalMemory(descriptor)) {
                    const auto& memory_descriptor =
                        descriptor.get_memory_descriptor();
                    std::vector<Slice> slices;
                    void* slice_ptr = reinterpret_cast<void*>(
                        memory_descriptor.buffer_descriptor.buffer_address_);
                    slices.emplace_back(Slice{
                        slice_ptr, memory_descriptor.buffer_descriptor.size_});
                    batched_slices.insert({keys[i], std::move(slices)});
                    break;
                }
            }
        }
    }
    return {};
}

tl::expected<void, ErrorCode> FileStorage::RegisterLocalMemory() {
    // The buffer pool backs SSD-offload read results that are fetched by
    // remote peers via RDMA READ.  It must therefore be registered with
    // remote_accessible=true so its BufferDesc publishes an rkey; otherwise
    // every remote read of an offloaded object fails with "No rkey for MR
    // access" (the pool is only reachable through the address-range lookup,
    // and with remote_accessible=false the rkey array is left empty).
    auto error_code = client_->RegisterLocalMemory(
        client_buffer_allocator_->getBase(), config_.local_buffer_size,
        kWildcardLocation, true, true);
    if (!error_code) {
        LOG(ERROR) << "Failed to register local memory: " << error_code.error();
        return error_code;
    }
    staging_registered_ = true;
    return {};
}

tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
FileStorage::AllocateBatch(const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes,
                           ClientBufferAllocator& allocator) {
    if (keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched keys and sizes count: keys=" << keys.size()
                   << ", sizes=" << sizes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto result = std::make_shared<AllocatedBatch>();
    result->batch_id = next_batch_id_.fetch_add(1, std::memory_order_relaxed);
    static constexpr size_t kDirectIOAlignment = 4096;

    u_int64_t total_size = 0;
    bool gc_triggered = false;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (sizes[i] < 0 || sizes[i] > config_.local_buffer_size) {
            LOG(ERROR) << "Invalid size for key " << keys[i] << ": " << sizes[i]
                       << " (limit: " << config_.local_buffer_size << ")";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        size_t data_size = static_cast<size_t>(sizes[i]);
        size_t alloc_size = std::max<size_t>(data_size, 1);
        if (config_.use_uring) {
            // O_DIRECT reads need room to align the pointer and to round an
            // unaligned file range out to full pages.
            alloc_size = align_up(data_size, kDirectIOAlignment) +
                         2 * kDirectIOAlignment;
        }

        auto alloc_result = allocator.allocate(alloc_size);
        if (!alloc_result && !gc_triggered &&
            &allocator == client_buffer_allocator_.get()) {
            gc_triggered = true;
            ReapExpiredClientBuffers();
            alloc_result = allocator.allocate(alloc_size);
        }
        if (!alloc_result) {
            return tl::make_unexpected(ErrorCode::BUFFER_OVERFLOW);
        }

        void* data_ptr = alloc_result->ptr();
        if (config_.use_uring) {
            data_ptr =
                reinterpret_cast<void*>((reinterpret_cast<uintptr_t>(data_ptr) +
                                         kDirectIOAlignment - 1) &
                                        ~(kDirectIOAlignment - 1));
        }

        total_size += data_size;
        result->slices.emplace(keys[i], Slice{data_ptr, data_size});
        // pointers will be adjusted after BatchLoad (offset_in_buffer
        // correction)
        result->pointers.emplace_back(reinterpret_cast<uintptr_t>(data_ptr));
        result->handles.emplace_back(std::move(alloc_result.value()));
    }
    result->total_size = total_size;
    return result;
}

void FileStorage::RunClientBufferGC() {
    auto now = std::chrono::steady_clock::now();
    for (auto& shard : client_buffer_shards_) {
        MutexLocker locker(&shard.mutex);
        for (auto it = shard.batches.begin(); it != shard.batches.end();) {
            if (now >= it->second.lease_timeout) {
                VLOG(1) << "GC releasing batch_id: " << it->first
                        << " (lease expired)";
                it = shard.batches.erase(it);
            } else {
                ++it;
            }
        }
    }
}

tl::expected<bool, ErrorCode> FileStorage::Exists(const std::string& key) {
    if (!storage_backend_) {
        LOG(ERROR) << "Storage backend is not initialized. Call Init() first.";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return storage_backend_->IsExist(key);
}

bool FileStorage::ReleaseBuffer(uint64_t batch_id) {
    auto& shard = ShardFor(batch_id);
    MutexLocker locker(&shard.mutex);
    auto it = shard.batches.find(batch_id);
    if (it != shard.batches.end()) {
        // A singleflight waiter's id aliases its leader's batch, so several
        // ids can map to one staging buffer; erasing this id drops one
        // reference and the last one returns the memory to the pool.
        VLOG(1) << "Releasing buffer for batch_id: " << batch_id
                << " (transfer completed)";
        shard.batches.erase(it);
        return true;
    }
    VLOG(1) << "batch_id " << batch_id
            << " not found (may have been GC'd already)";
    return false;
}

tl::expected<void, ErrorCode> FileStorage::ReRegisterOffloadedObjects() {
    LOG(INFO) << "ReRegisterOffloadedObjects: starting ScanMeta to re-register "
              << "offloaded objects with master";
    int total_keys = 0;
    int total_batches = 0;
    int total_failures = 0;
    // Reset the scan iterator so ScanMeta starts from the beginning.
    // BucketStorageBackend uses cursor-based iteration (next_bucket_);
    // after Init() completes the cursor is 0 and HasNext() returns false,
    // which would make ScanMeta skip all buckets.
    storage_backend_->ResetScanIterator();
    LOG(INFO) << "ReRegisterOffloadedObjects: about to call "
                 "storage_backend_->ScanMeta()";
    auto scan_meta_result =
        storage_backend_->ScanMeta(
            [this, &total_keys, &total_batches, &total_failures](
                const std::vector<std::string>& keys,
                std::vector<StorageObjectMetadata>& metadatas) {
                // A rescan can be mid-flight when a drain deregisters the
                // disk tier; every batch it would register from here on
                // re-advertises the departing store. The master refuses such
                // registrations anyway (the segment entry is gone), so this
                // stops the scan on the first batch instead of on a refused
                // RPC.
                if (draining_.load()) {
                    LOG(INFO) << "ReRegisterOffloadedObjects: aborting scan, "
                              << "the disk tier is draining";
                    return ErrorCode::SEGMENT_NOT_FOUND;
                }
                total_batches++;
                total_keys += keys.size();
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = local_rpc_addr_;
                }
                auto add_object_result =
                    RecoverOffloadedObjects(keys, metadatas);
                if (!add_object_result) {
                    total_failures++;
                    LOG(ERROR)
                        << "ReRegisterOffloadedObjects: NotifyOffloadSuccess "
                        << "failed for batch " << total_batches << " with "
                        << keys.size()
                        << " keys, error: " << add_object_result.error();
                    return add_object_result.error();
                }
                LOG(INFO) << "ReRegisterOffloadedObjects: NotifyOffloadSuccess "
                          << "succeeded for batch " << total_batches << " with "
                          << keys.size() << " keys";
                return ErrorCode::OK;
            });

    LOG(INFO) << "ReRegisterOffloadedObjects: ScanMeta returned. success="
              << scan_meta_result.has_value();
    if (!scan_meta_result) {
        if (config_.enable_dfs &&
            scan_meta_result.error() == ErrorCode::NOT_SUPPORTED) {
            LOG(INFO) << "ReRegisterOffloadedObjects: Currently, DFS ScanMeta "
                         "is not supported; skip";
            return {};
        }
        LOG(ERROR) << "ReRegisterOffloadedObjects: ScanMeta failed: "
                   << scan_meta_result.error();
        return scan_meta_result;
    }
    LOG(INFO) << "ReRegisterOffloadedObjects: completed. "
              << "total_keys=" << total_keys
              << " total_batches=" << total_batches
              << " total_failures=" << total_failures;
    return {};
}

}  // namespace mooncake
