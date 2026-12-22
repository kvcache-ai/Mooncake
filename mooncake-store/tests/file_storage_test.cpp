#include <glog/logging.h>
#include <gtest/gtest.h>
#include <sys/stat.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <stdexcept>
#include <unordered_set>
#include <variant>
#include <string>
#include <thread>
#include <vector>

#include "aligned_client_buffer.h"
#include "allocator.h"
#include "client_metric.h"
#include "common/network.h"
#include "config.h"
#include "file_storage.h"
#include "storage_backend.h"
#include "tenant_id.h"
#include "test_server_helpers.h"
#include "common/client_buffer_allocation.h"
#include "utils/common.h"

namespace mooncake {

int64_t SerializedCounterValue(const std::string& name) {
    std::istringstream metrics(
        MasterMetricManager::instance().serialize_metrics());
    std::string line;
    while (std::getline(metrics, line)) {
        if (line.starts_with(name + " ")) {
            return std::stoll(line.substr(name.size() + 1));
        }
    }
    return 0;
}

void SetEnv(const std::string& key, const std::string& value) {
    setenv(key.c_str(), value.c_str(), 1);
}

void UnsetEnv(const std::string& key) { unsetenv(key.c_str()); }

// Commit another offload after grouping but before this batch reaches the
// backend. This deterministically exercises the duplicate race from #4097
// without relying on a second thread winning a filesystem/RPC race.
class ConcurrentOffloadBackend : public BucketStorageBackend {
   public:
    size_t capacity_rejections = 0;
    std::atomic<size_t> attempts{0};
    std::mutex calls_mutex;
    std::unordered_map<std::string, size_t> calls;
    ConcurrentOffloadBackend(const FileStorageConfig& config,
                             const BucketBackendConfig& bucket_config,
                             std::unordered_set<std::string> duplicate_keys,
                             bool fail_write)
        : BucketStorageBackend(config, bucket_config),
          duplicate_keys_(std::move(duplicate_keys)),
          fail_write_(fail_write) {}

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        {
            std::lock_guard<std::mutex> lock(calls_mutex);
            ++calls[batch.begin()->first];
        }
        if (attempts.fetch_add(1) < capacity_rejections)
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_DISK);
        std::unordered_map<std::string, std::vector<Slice>> duplicates;
        for (const auto& key : duplicate_keys_) {
            if (auto it = batch.find(key); it != batch.end())
                duplicates.emplace(*it);
        }
        if (!duplicates.empty()) {
            // The local commit survives even if its Master notification was
            // lost. The retry must release its own task without claiming a
            // new disk replica for the skipped write.
            auto result =
                BucketStorageBackend::BatchOffload(duplicates, nullptr);
            if (!result) return result;
        }
        if (fail_write_) return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

   private:
    std::unordered_set<std::string> duplicate_keys_;
    bool fail_write_;
};

// Fails every read the way BucketStorageBackend does when preadv fails:
// the errno goes to the disk-error observer, FILE_READ_FAIL to the caller.
class FailingReadBackend : public BucketStorageBackend {
   public:
    FailingReadBackend(const FileStorageConfig& config,
                       const BucketBackendConfig& bucket_config, int read_errno)
        : BucketStorageBackend(config, bucket_config),
          read_errno_(read_errno) {}

    void SetDiskErrorObserver(DiskErrorObserver observer) override {
        observer_ = std::move(observer);
    }

    void RemoveAll() override {
        if (before_remove_all) before_remove_all();
        BucketStorageBackend::RemoveAll();
    }

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        ++loads;
        observer_(read_errno_, "preadv");
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<void, ErrorCode> BatchLoadSpans(
        std::unordered_map<std::string, StorageValueSpan>&) override {
        ++span_loads;
        observer_(read_errno_, "preadv");
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        ++offloads;
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

    int loads = 0;
    int span_loads = 0;
    int offloads = 0;
    std::function<void()> before_remove_all;

   private:
    int read_errno_;
    DiskErrorObserver observer_;
};

// Records the keys of every bucket written.
class RecordingBucketBackend : public BucketStorageBackend {
   public:
    using BucketStorageBackend::BucketStorageBackend;

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>& batch,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete,
        EvictionHandler eviction = nullptr) override {
        std::set<std::string> keys;
        for (const auto& [key, _] : batch) keys.insert(key);
        buckets.push_back(std::move(keys));
        return BucketStorageBackend::BatchOffload(batch, std::move(complete),
                                                  std::move(eviction));
    }

    std::vector<std::set<std::string>> buckets;
};

class DelayedReadBackend : public BucketStorageBackend {
   public:
    using BucketStorageBackend::BucketStorageBackend;

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& slices) override {
        ++loads;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return BucketStorageBackend::BatchLoad(slices);
    }

    std::atomic<size_t> loads{0};
};

class FailingScanBackend : public BucketStorageBackend {
   public:
    using BucketStorageBackend::BucketStorageBackend;

    tl::expected<void, ErrorCode> ScanMeta(
        const std::function<ErrorCode(
            const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas)>& handler) override {
        ++scan_calls;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::atomic<int> scan_calls{0};
};

enum class ReclaimCase {
    kRemoved,
    kRePut,
    kRetriedTask,
    kSegmentLost,
    kSegmentRemounted,
    kQueryFails,
    kExistingData,
    kOffloadFails
};

// Sets (or unsets, for nullptr) one environment variable for a scope.
class ScopedEnv {
   public:
    ScopedEnv(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name)) old_ = old;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }
    ~ScopedEnv() {
        if (old_) {
            setenv(name_.c_str(), old_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }
    ScopedEnv(const ScopedEnv&) = delete;
    ScopedEnv& operator=(const ScopedEnv&) = delete;

   private:
    std::string name_;
    std::optional<std::string> old_;
};

// Captures stderr until Take(). gtest allows one capture at a time, so the
// destructor ends the capture if the test leaves the scope before Take(),
// e.g. because a constructor threw.
class ScopedStderrCapture {
   public:
    ScopedStderrCapture() { ::testing::internal::CaptureStderr(); }
    ~ScopedStderrCapture() {
        if (!taken_) (void)::testing::internal::GetCapturedStderr();
    }
    std::string Take() {
        taken_ = true;
        return ::testing::internal::GetCapturedStderr();
    }
    ScopedStderrCapture(const ScopedStderrCapture&) = delete;
    ScopedStderrCapture& operator=(const ScopedStderrCapture&) = delete;

   private:
    bool taken_ = false;
};

// The VMA containing an address, from /proc/self/smaps.
struct VmaInfo {
    bool mapped = false;
    bool hugetlb = false;  // VmFlags "ht"
    unsigned long kernel_page_kib = 0;
};

static VmaInfo FindVma(const void* addr) {
    std::ifstream smaps("/proc/self/smaps");
    const auto target = reinterpret_cast<uintptr_t>(addr);
    VmaInfo vma;
    for (std::string line; std::getline(smaps, line);) {
        unsigned long start = 0, end = 0;
        if (std::sscanf(line.c_str(), "%lx-%lx ", &start, &end) == 2) {
            if (vma.mapped) break;
            vma.mapped = start <= target && target < end;
        } else if (vma.mapped && line.rfind("KernelPageSize:", 0) == 0) {
            vma.kernel_page_kib = std::stoul(line.substr(15));
        } else if (vma.mapped && line.rfind("VmFlags:", 0) == 0) {
            vma.hugetlb = (line + " ").find(" ht ") != std::string::npos;
        }
    }
    return vma;
}

// A HugeTLB pool counter for one page size; -1 if the kernel has no pool of
// that size.
static long HugepagePoolCount(size_t page_size, const char* counter) {
    std::ifstream file("/sys/kernel/mm/hugepages/hugepages-" +
                       std::to_string(page_size / 1024) + "kB/" + counter);
    long count = -1;
    if (file) file >> count;
    return count;
}

// Pages of a HugeTLB pool that a new mapping can take: free pages not
// already reserved by other mappings. -1 if there is no pool of that size.
static long AvailableHugepages(size_t page_size) {
    const long free_pages = HugepagePoolCount(page_size, "free_hugepages");
    if (free_pages < 0) return -1;
    return free_pages -
           std::max(0L, HugepagePoolCount(page_size, "resv_hugepages"));
}

static bool GlibcMayUseHugetlb() {
    const char* tunables = std::getenv("GLIBC_TUNABLES");
    return tunables && std::strstr(tunables, "hugetlb");
}

class FileStorageTest : public ::testing::Test {
   protected:
    void OffloadStreamingObject(FileStorage& storage, const std::string& key,
                                std::string& value) {
        ASSERT_TRUE(storage.storage_backend_->BatchOffload(
            {{key, {{value.data(), value.size()}}}},
            [](const auto&, auto&) { return ErrorCode::OK; }));
    }

    void PrepareStreamingObject(FileStorage& storage, const std::string& key,
                                std::string& value) {
        ASSERT_TRUE(storage.storage_backend_->Init());
        OffloadStreamingObject(storage, key, value);
    }

    void PrepareStreamingObjects(
        FileStorage& storage,
        const std::vector<std::pair<std::string, std::string*>>& objects) {
        ASSERT_TRUE(storage.storage_backend_->Init());
        std::unordered_map<std::string, std::vector<Slice>> batch;
        for (const auto& [key, value] : objects) {
            batch.emplace(key,
                          std::vector<Slice>{{value->data(), value->size()}});
        }
        ASSERT_TRUE(storage.storage_backend_->BatchOffload(
            batch, [](const auto&, auto&) { return ErrorCode::OK; }));
    }

    std::string data_path;

    FileStorage MakeOffloadStorage(uint32_t workers) {
        FileStorageConfig config;
        config.storage_filepath = data_path;
        config.local_buffer_size = 4 * 1024 * 1024;
        config.offload_write_workers = workers;
        return FileStorage(config, nullptr, "localhost:9003");
    }

    static uintmax_t StoredFileBytes(const std::string& path) {
        uintmax_t bytes = 0;
        for (const auto& entry : fs::recursive_directory_iterator(path)) {
            if (!entry.is_regular_file()) continue;
            struct stat info{};
            EXPECT_EQ(0, ::stat(entry.path().c_str(), &info));
            bytes += static_cast<uintmax_t>(info.st_blocks) * 512;
        }
        return bytes;
    }

    // Fails every write while `fail` is set, like a full disk.
    class FailingWriteBackend : public BucketStorageBackend {
       public:
        using BucketStorageBackend::BucketStorageBackend;
        tl::expected<int64_t, ErrorCode> BatchOffload(
            const std::unordered_map<std::string, std::vector<Slice>>& batch,
            std::function<ErrorCode(const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&)>
                complete,
            EvictionHandler eviction = nullptr) override {
            if (fail.load()) {
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            }
            return BucketStorageBackend::BatchOffload(
                batch, std::move(complete), std::move(eviction));
        }
        std::atomic<bool> fail{false};
    };

    // Holds every write until Release(), like a store worker still reading
    // the sources of the bucket it writes.
    class BlockingOffloadBackend : public BucketStorageBackend {
       public:
        using BucketStorageBackend::BucketStorageBackend;
        tl::expected<int64_t, ErrorCode> BatchOffload(
            const std::unordered_map<std::string, std::vector<Slice>>& batch,
            std::function<ErrorCode(const std::vector<std::string>&,
                                    std::vector<StorageObjectMetadata>&)>
                complete,
            EvictionHandler eviction = nullptr) override {
            {
                std::unique_lock lock(mutex_);
                ++entered_;
                cv_.notify_all();
                cv_.wait(lock, [this] { return released_; });
            }
            return BucketStorageBackend::BatchOffload(
                batch, std::move(complete), std::move(eviction));
        }
        tl::expected<int64_t, ErrorCode> OffloadStream(
            const std::string& key, uint64_t size, const StreamWriter& writer,
            CompleteHandler complete,
            EvictionHandler eviction = nullptr) override {
            return BucketStorageBackend::OffloadStream(
                key, size,
                [&](int fd, uint64_t offset, uint64_t length) {
                    {
                        std::unique_lock lock(mutex_);
                        ++entered_;
                        cv_.notify_all();
                        cv_.wait(lock, [this] { return released_; });
                    }
                    return writer(fd, offset, length);
                },
                std::move(complete), std::move(eviction));
        }
        bool WaitUntilEntered(std::chrono::milliseconds timeout) {
            std::unique_lock lock(mutex_);
            return cv_.wait_for(lock, timeout, [this] { return entered_ > 0; });
        }
        void Release() {
            std::lock_guard lock(mutex_);
            released_ = true;
            cv_.notify_all();
        }
        int entered() {
            std::lock_guard lock(mutex_);
            return entered_;
        }

       private:
        std::mutex mutex_;
        std::condition_variable cv_;
        int entered_ = 0;
        bool released_ = false;
    };

    // A drain while an offload pass is writing its first of three buckets:
    // the drain must not deregister the disk tier (which lets the master
    // free the copies' sources) until the pass is over, and the pass must
    // stop at that bucket and hand the other two back.
    void RunDrainDuringOffloadPass(bool managed_weight = false) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(created.has_value());
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true).has_value());

        // Each put queues an offload task for this store, holding its
        // memory replica: Upsert is refused until the master releases it.
        constexpr int kKeys = 3;
        const std::string value(64, 'v');
        void* buffer = allocator.allocate(value.size());
        ASSERT_NE(buffer, nullptr);
        std::memcpy(buffer, value.data(), value.size());
        std::vector<Slice> slices{{buffer, value.size()}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        std::vector<std::string> keys;
        std::vector<WeightAffinityMappingEntry> layout;
        for (int i = 0; i < kKeys; ++i) {
            keys.push_back("drain_pass_key_" + std::to_string(i));
            layout.push_back({keys.back(), value.size(), keys.back()});
        }
        if (managed_weight) {
            const WeightRevisionIdentity identity{.tenant_id = "default",
                                                  .name_space = "production",
                                                  .resource_id = "drain-pass",
                                                  .revision = "v1",
                                                  .weight_generation = 1};
            auto begin = client->BeginWeightImport({
                .identity = identity,
                .payload_group_id = {},
                .expected_payload_count = kKeys,
                .expected_logical_bytes = kKeys * value.size(),
                .policy =
                    WeightStoragePolicy{
                        .preferred_residency = WeightResidencyState::HOT,
                        .migration_mode = WeightMigrationMode::MANUAL},
                .affinity_summary = {.affinity_count = kKeys,
                                     .affinity_digest =
                                         ComputeWeightAffinityMappingSha256(
                                             layout)},
            });
            ASSERT_TRUE(begin && *begin);
            replicate.group_ids = {(*begin)->manifest.payload_group_id};
            replicate.data_type = ObjectDataType::WEIGHT;
        }
        for (const auto& key : keys) {
            if (managed_weight) {
                replicate.residency_affinity_ids =
                    std::vector<std::string>{key};
            }
            ASSERT_TRUE(client->Put(key, slices, replicate));
        }

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/drain_pass";
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client, local_rpc_addr);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 1;
        auto backend =
            std::make_shared<BlockingOffloadBackend>(config, bucket_config);
        file_storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }

        std::future<tl::expected<void, ErrorCode>> heartbeat;
        std::future<tl::expected<void, ErrorCode>> drain;
        // Let the pass go before the futures wait for it, even when an
        // assertion below returns early.
        struct ReleaseOnExit {
            BlockingOffloadBackend& backend;
            ~ReleaseOnExit() { backend.Release(); }
        } release_on_exit{*backend};

        bool productive = false;
        heartbeat = std::async(std::launch::async, [&] {
            return file_storage.Heartbeat(true, &productive);
        });
        ASSERT_TRUE(backend->WaitUntilEntered(std::chrono::seconds(30)));
        drain = std::async(std::launch::async, [&] {
            return file_storage.DrainLocalDiskSegment(0);
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(30);
        while (!IsDraining(file_storage) &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        ASSERT_TRUE(IsDraining(file_storage));
        // Latched but waiting for the pass: the disk tier is still there.
        // (A drain that did not wait would be done well within this.)
        EXPECT_EQ(std::future_status::timeout,
                  drain.wait_for(std::chrono::milliseconds(200)));
        std::vector<OffloadTaskItem> none;
        EXPECT_TRUE(client->OffloadObjectHeartbeat(true, none).has_value());

        backend->Release();
        EXPECT_TRUE(heartbeat.get().has_value());
        EXPECT_TRUE(productive);
        EXPECT_TRUE(drain.get().has_value());

        // The pass wrote its bucket and NACKed the other two before the
        // drain deregistered the disk tier, so no task is left holding a
        // memory replica.
        EXPECT_EQ(1, backend->entered());
        if (!managed_weight) {
            for (const auto& key : keys) {
                EXPECT_TRUE(client->Upsert(key, slices, replicate).has_value())
                    << key;
            }
        }
        auto after = client->OffloadObjectHeartbeat(true, none);
        ASSERT_FALSE(after.has_value());
        EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, after.error());

        allocator.deallocate(buffer, value.size());
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunReclaimScenario(ReclaimCase reclaim_case) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        constexpr size_t kSize = 128;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const std::string key = "reclaim-key";
        const auto storage_key = TenantId::Default().MakeScopedKey(key);
        auto put = [&](char fill, const std::string& put_key = "reclaim-key") {
            auto* buffer = allocator.allocate(kSize);
            ASSERT_NE(buffer, nullptr);
            std::memset(buffer, fill, kSize);
            ReplicateConfig replicate;
            replicate.replica_num = 1;
            std::vector<Slice> slices{{buffer, kSize}};
            ASSERT_TRUE(client->Put(put_key, slices, replicate));
            allocator.deallocate(buffer, kSize);
        };
        auto drain_tasks = [&] {
            std::vector<OffloadTaskItem> tasks;
            EXPECT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
            return tasks;
        };

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/reclaim";
        config.local_buffer_size = 1024 * 1024;
        config.reclaim_interval_seconds = 1;
        config.reclaim_cycle_seconds = 1;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 1;
        auto backend =
            std::make_shared<FailingWriteBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        storage.cold_write_journal_ =
            std::make_unique<ColdWriteJournal>(config.storage_filepath);
        ASSERT_TRUE(storage.cold_write_journal_->Init());
        const auto baseline = StoredFileBytes(config.storage_filepath);

        auto bucket_of = [&]() -> std::optional<int64_t> {
            std::unordered_map<std::string, StorageObjectMetadata> metadata;
            if (!backend->GetObjectDataSize(storage_key) ||
                !backend->BatchQuery({storage_key}, metadata)) {
                return std::nullopt;
            }
            return metadata.at(storage_key).bucket_id;
        };
        auto local_value = [&]() -> std::string {
            std::string actual(kSize, '\0');
            std::unordered_map<std::string, Slice> read{
                {storage_key, {actual.data(), actual.size()}}};
            return backend->BatchLoad(read) ? actual : std::string();
        };
        auto master_has_our_replica = [&] {
            auto query = client->Query(key);
            if (!query) return false;
            return std::any_of(query->replicas.begin(), query->replicas.end(),
                               [&](const Replica::Descriptor& replica) {
                                   const auto* disk =
                                       std::get_if<LocalDiskDescriptor>(
                                           &replica.descriptor_variant);
                                   return disk != nullptr &&
                                          disk->transport_endpoint == endpoint;
                               });
        };
        auto reclaim_twice = [&] {
            for (int i = 0; i < 2; ++i) {
                storage.next_reclaim_at_ = {};
                storage.ReclaimRemovedObjects();
            }
        };

        put('o');
        auto tasks = drain_tasks();
        ASSERT_EQ(1, tasks.size());
        ASSERT_TRUE(storage.OffloadObjects(tasks));
        const auto first_bucket = bucket_of();
        ASSERT_TRUE(first_bucket);
        ASSERT_TRUE(master_has_our_replica());
        const auto populated = StoredFileBytes(config.storage_filepath);
        ASSERT_GT(populated, baseline);

        switch (reclaim_case) {
            case ReclaimCase::kRemoved:
                ASSERT_TRUE(client->Remove(key, true));
                // The first tick records the verdict, the next one acts.
                ASSERT_TRUE(storage.Heartbeat());
                EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));
                storage.next_reclaim_at_ = {};
                ASSERT_TRUE(storage.Heartbeat());
                EXPECT_FALSE(bucket_of());
                EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
                break;
            case ReclaimCase::kRePut: {
                ASSERT_TRUE(client->Remove(key, true));
                put('n');
                tasks = drain_tasks();
                ASSERT_EQ(1, tasks.size());
                ASSERT_TRUE(storage.OffloadObjects(tasks));
                const auto second_bucket = bucket_of();
                ASSERT_TRUE(second_bucket);
                EXPECT_NE(*first_bucket, *second_bucket);
                EXPECT_EQ(std::string(kSize, 'n'), local_value());
                EXPECT_TRUE(master_has_our_replica());
                // The stale bucket goes like any bucket with no live key.
                reclaim_twice();
                EXPECT_EQ(second_bucket, bucket_of());
                EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));
                break;
            }
            case ReclaimCase::kRetriedTask:
                std::ignore = storage.OffloadObjects(tasks);
                EXPECT_EQ(first_bucket, bucket_of());
                EXPECT_EQ(std::string(kSize, 'o'), local_value());
                EXPECT_TRUE(master_has_our_replica());
                EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));
                break;
            case ReclaimCase::kSegmentLost:
                ASSERT_TRUE(client->Remove(key, true));
                storage.segment_lost_epoch_.fetch_add(1);
                reclaim_twice();
                EXPECT_EQ(first_bucket, bucket_of());
                storage.rescanned_epoch_.store(
                    storage.segment_lost_epoch_.load());
                reclaim_twice();
                EXPECT_FALSE(bucket_of());
                EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
                break;
            case ReclaimCase::kSegmentRemounted:
                storage.enable_offloading_ = true;
                ASSERT_TRUE(client->UnmountLocalDiskSegment());
                ASSERT_FALSE(master_has_our_replica());
                ASSERT_TRUE(storage.Heartbeat());
                EXPECT_EQ(1, storage.segment_lost_epoch_.load());
                EXPECT_FALSE(storage.MasterKnowsOurObjects());
                ASSERT_TRUE(storage.rescan_future_.valid());
                storage.rescan_future_.wait();
                ASSERT_TRUE(storage.Heartbeat());
                EXPECT_TRUE(storage.MasterKnowsOurObjects());
                EXPECT_TRUE(master_has_our_replica());
                EXPECT_EQ(first_bucket, bucket_of());
                break;
            case ReclaimCase::kQueryFails:
                ASSERT_TRUE(client->Remove(key, true));
                storage.ReclaimRemovedObjects();
                ASSERT_EQ(1,
                          storage.reclaim_dead_keys_.at(*first_bucket).size());
                master.Stop();
                storage.next_reclaim_at_ = {};
                storage.ReclaimRemovedObjects();
                EXPECT_EQ(first_bucket, bucket_of());
                EXPECT_TRUE(storage.reclaim_dead_keys_.empty());
                return;
            case ReclaimCase::kExistingData: {
                storage.storage_backend_.reset();
                storage.cold_write_journal_.reset();
                backend.reset();
                FileStorage restarted(config, client, endpoint);
                ASSERT_TRUE(restarted.Init());
                ASSERT_TRUE(restarted.Shutdown());
                EXPECT_TRUE(restarted.reclaim_disabled_);
                ASSERT_TRUE(client->Remove(key, true));
                for (int i = 0; i < 2; ++i) {
                    restarted.next_reclaim_at_ = {};
                    restarted.ReclaimRemovedObjects();
                }
                EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));
                break;
            }
            case ReclaimCase::kOffloadFails:
                storage.enable_offloading_ = true;
                ASSERT_TRUE(client->Remove(key, true));
                ASSERT_TRUE(storage.Heartbeat());
                put('x', "other-key");
                backend->fail.store(true);
                storage.next_reclaim_at_ = {};
                EXPECT_FALSE(storage.Heartbeat());
                EXPECT_FALSE(bucket_of());
                EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
                break;
        }
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // Offloading an object must not lease it: a leased object cannot be
    // evicted, so with SSD offload on, DRAM fills with leased objects and
    // puts fail.
    void RunOffloadLeaseScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(60 * 1000)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        constexpr size_t kSize = 128;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const std::string key = "offload-lease-key";
        auto* buffer = allocator.allocate(kSize);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'o', kSize);
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        std::vector<Slice> slices{{buffer, kSize}};
        ASSERT_TRUE(client->Put(key, slices, replicate));
        allocator.deallocate(buffer, kSize);

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/offload_lease";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 1;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());

        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(1, tasks.size());
        ASSERT_TRUE(storage.OffloadObjects(tasks));
        ASSERT_TRUE(
            backend->GetObjectDataSize(TenantId::Default().MakeScopedKey(key)));

        // A non-forced remove is refused while the object holds a lease.
        EXPECT_TRUE(client->Remove(key));

        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunOrdinaryRemoveAllReclaimScenario(StorageBackendType backend_type) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));
        auto* buffer = allocator.allocate(128);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'o', 128);
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        std::vector<Slice> slices{{buffer, 128}};
        ASSERT_TRUE(client->Put("ordinary-reclaim", slices, replicate));
        allocator.deallocate(buffer, 128);
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(1, tasks.size());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/ordinary_reclaim";
        config.local_buffer_size = 1024 * 1024;
        config.storage_backend_type = backend_type;
        config.disk_eviction_high_watermark_ratio = 0.99;
        config.disk_eviction_low_watermark_ratio = 0.98;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        if (backend_type == StorageBackendType::kBucket) {
            BucketBackendConfig bucket_config;
            bucket_config.bucket_keys_limit = 1;
            bucket_config.max_total_size = 1024 * 1024;
            bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
            storage.storage_backend_ =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        }
        ASSERT_TRUE(storage.storage_backend_->Init());
        const auto baseline = StoredFileBytes(config.storage_filepath);
        ASSERT_TRUE(storage.OffloadObjects(tasks));
        const auto populated = StoredFileBytes(config.storage_filepath);
        ASSERT_GT(populated, baseline);
        auto removed = client->RemoveAll(true);
        ASSERT_TRUE(removed);
        ASSERT_EQ(1, *removed);
        EXPECT_FALSE(client->Query("ordinary-reclaim"));
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(populated, StoredFileBytes(config.storage_filepath));

        // Physical reclamation follows configured pressure, even without
        // another write; metadata removal alone does not wipe the backend.
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // An async offload-on-evict master queues the object's copy with a
    // token, which the store reports the copy with; the store reads the
    // source without a lease, as it reads every source, so the landing finds
    // the lease run out and frees the memory.
    void RunAsyncSourceScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_offload_on_evict(true)
                                     .set_offload_on_evict_async(true)
                                     .set_eviction_high_watermark_ratio(0.0)
                                     .set_default_kv_lease_ttl(60'000)
                                     .set_root_fs_dir("")
                                     .build()));
        SourceLeaseFixture fixture(master);
        ASSERT_TRUE(fixture.Put("async-source"));
        // The master's eviction thread queues it (watermark 0).
        std::vector<OffloadTaskItem> tasks;
        for (int i = 0; i < 300 && tasks.empty(); ++i) {
            ASSERT_TRUE(fixture.client->OffloadObjectHeartbeat(true, tasks));
            if (tasks.empty()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
        }
        ASSERT_EQ(1, tasks.size());
        EXPECT_TRUE(tasks[0].token.has_value());

        FileStorage storage(fixture.StorageConfig(data_path, "async"),
                            fixture.client, fixture.endpoint);
        ASSERT_TRUE(storage.storage_backend_->Init());
        ASSERT_TRUE(storage.OffloadObjects(tasks));
        // Freed as the copy landed.
        EXPECT_EQ(fixture.Media("async-source"),
                  (std::pair<size_t, size_t>{0, 1}));
    }

    // A client with a 16 MiB segment and a local disk on `master`.
    struct SourceLeaseFixture {
        static constexpr size_t kSegmentSize = 16 * 1024 * 1024;

        explicit SourceLeaseFixture(testing::InProcMaster& master)
            : segment(allocate_buffer_allocator_memory(kSegmentSize),
                      &std::free),
              allocator(kSegmentSize),
              endpoint("127.0.0.1:" + std::to_string(getFreeTcpPort())) {
            auto created =
                Client::Create(endpoint, master.metadata_url(), "tcp",
                               std::nullopt, master.master_address());
            EXPECT_TRUE(created);
            client = *created;
            EXPECT_TRUE(
                client->MountSegment(segment.get(), kSegmentSize, "tcp"));
            EXPECT_TRUE(client->RegisterLocalMemory(
                allocator.getBase(), kSegmentSize, "cpu:0", false, false));
            EXPECT_TRUE(client->MountLocalDiskSegment(true));
        }

        ~SourceLeaseFixture() {
            EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
            EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
        }

        bool Put(const std::string& key) {
            auto* buffer = allocator.allocate(128);
            if (buffer == nullptr) {
                return false;
            }
            std::memset(buffer, 's', 128);
            ReplicateConfig replicate;
            replicate.replica_num = 1;
            std::vector<Slice> slices{{buffer, 128}};
            const bool put = client->Put(key, slices, replicate).has_value();
            allocator.deallocate(buffer, 128);
            return put;
        }

        FileStorageConfig StorageConfig(const std::string& root,
                                        const std::string& name) const {
            FileStorageConfig config = FileStorageConfig::FromEnvironment();
            config.storage_filepath = root + "/source_lease_" + name;
            config.local_buffer_size = 1024 * 1024;
            config.storage_backend_type = StorageBackendType::kFilePerKey;
            fs::create_directories(config.storage_filepath);
            return config;
        }

        // (memory, local disk) replicas of `key`, read without a lease.
        std::pair<size_t, size_t> Media(const std::string& key) {
            auto queried = client->BatchQueryReadOnly({key});
            EXPECT_EQ(1, queried.size());
            if (queried.empty() || !queried[0]) {
                return {0, 0};
            }
            std::pair<size_t, size_t> media{0, 0};
            for (const auto& replica : queried[0]->replicas) {
                media.first += replica.is_memory_replica();
                media.second += replica.is_local_disk_replica();
            }
            return media;
        }

        std::unique_ptr<void, decltype(&std::free)> segment;
        SimpleAllocator allocator;
        std::string endpoint;
        std::shared_ptr<Client> client;
    };

    void RunManagedRemoveAllScenario(bool file_per_key = false,
                                     bool protected_prefix = false) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        const WeightRevisionIdentity identity{.tenant_id = "default",
                                              .name_space = "production",
                                              .resource_id = "ssd-weight",
                                              .revision = "v1",
                                              .weight_generation = 1};
        auto begin = client->BeginWeightImport({
            .identity = identity,
            .payload_group_id = {},
            .expected_payload_count = 1,
            .expected_logical_bytes = 128,
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::HOT,
                    .migration_mode = WeightMigrationMode::MANUAL},
            .affinity_summary =
                {.affinity_count = 1,
                 .affinity_digest = ComputeWeightAffinityMappingSha256(
                     {{"managed-payload", 128, "payload"}})},
        });
        ASSERT_TRUE(begin && *begin);
        const auto manifest_key = MakeWeightManifestKey(identity);
        const std::vector<std::string> keys{"ordinary-ssd", "managed-payload",
                                            manifest_key};
        const std::vector<std::string> values{std::string(128, 'o'),
                                              std::string(128, 'w'),
                                              std::string(128, 'm')};
        for (size_t i = 0; i < keys.size(); ++i) {
            auto* buffer = allocator.allocate(values[i].size());
            ASSERT_NE(buffer, nullptr);
            std::memcpy(buffer, values[i].data(), values[i].size());
            ReplicateConfig config;
            config.replica_num = 1;
            if (i != 0) {
                config.group_ids = {(*begin)->manifest.payload_group_id};
                config.data_type =
                    i == 1 ? ObjectDataType::WEIGHT : ObjectDataType::METADATA;
                if (i == 1) {
                    config.residency_affinity_ids =
                        std::vector<std::string>{"payload"};
                }
            }
            std::vector<Slice> slices{{buffer, values[i].size()}};
            ASSERT_TRUE(client->Put(keys[i], slices, config));
            allocator.deallocate(buffer, values[i].size());
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(keys.size(), tasks.size());
        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/managed_ssd";
        config.local_buffer_size = 1024 * 1024;
        config.storage_backend_type = file_per_key
                                          ? StorageBackendType::kFilePerKey
                                          : StorageBackendType::kBucket;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = keys.size();
        bucket_config.flush_partial_buckets = true;
        bucket_config.max_total_size = 1024 * 1024;
        bucket_config.eviction_policy = BucketEvictionPolicy::FIFO;
        if (!file_per_key) {
            storage.storage_backend_ =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        }
        ASSERT_TRUE(storage.storage_backend_->Init());
        const auto baseline = StoredFileBytes(config.storage_filepath);
        if (protected_prefix) {
            for (const auto index : {1, 2, 0}) {
                for (const auto& task : tasks) {
                    if (task.key != keys[index]) continue;
                    std::vector<OffloadTaskItem> single{task};
                    ASSERT_TRUE(storage.OffloadObjects(single));
                }
            }
        } else {
            ASSERT_TRUE(storage.OffloadObjects(tasks));
        }
        const auto populated = StoredFileBytes(config.storage_filepath);
        ASSERT_GT(populated, baseline);
        auto ready = client->CommitWeightImport(
            {.identity = identity,
             .expected_metadata_generation = (*begin)->metadata_generation,
             .manifest = {
                 .manifest_key = manifest_key,
                 .manifest_sha256 = std::string(64, 'a'),
                 .payload_group_id = (*begin)->manifest.payload_group_id,
                 .payload_keys_sha256 =
                     ComputeWeightPayloadKeysSha256({keys[1]}),
                 .payload_count = 1,
                 .logical_bytes = 128}});
        ASSERT_TRUE(ready) << "CommitWeightImport RPC error="
                           << static_cast<int>(ready.error());
        ASSERT_TRUE(*ready) << "CommitWeightImport management error="
                            << static_cast<int>(ready->error());

        auto check_payload = [&] {
            for (size_t index : {1, 2}) {
                const auto storage_key =
                    TenantId::Default().MakeScopedKey(keys[index]);
                auto exists = storage.storage_backend_->IsExist(storage_key);
                ASSERT_TRUE(exists);
                EXPECT_TRUE(*exists);
                std::string actual(values[index].size(), '\0');
                std::unordered_map<std::string, Slice> read{
                    {storage_key, {actual.data(), actual.size()}}};
                ASSERT_TRUE(storage.storage_backend_->BatchLoad(read));
                EXPECT_EQ(values[index], actual);
            }
        };
        ASSERT_NO_FATAL_FAILURE(check_payload());
        auto removed = client->RemoveAll(true);
        ASSERT_TRUE(removed);
        EXPECT_EQ(1, *removed);
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_TRUE(client->Query(keys[1]));
        EXPECT_TRUE(client->Query(manifest_key));
        ASSERT_NO_FATAL_FAILURE(check_payload());
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        if (protected_prefix) {
            uintmax_t logical_bytes = 0;
            for (const auto& entry :
                 fs::recursive_directory_iterator(config.storage_filepath)) {
                if (entry.is_regular_file()) logical_bytes += entry.file_size();
            }
            const auto capacity = static_cast<uint64_t>(
                fs::space(config.storage_filepath).capacity * 0.9);
            // One oldest protected file suffices for the projected target.
            // Repeated heartbeats must still reach the later ordinary orphan.
            storage.config_.disk_eviction_high_watermark_ratio =
                static_cast<double>(logical_bytes - 32) / capacity;
            storage.config_.disk_eviction_low_watermark_ratio =
                static_cast<double>(logical_bytes - 64) / capacity;
        }
        for (int tick = 0; tick < (protected_prefix ? 4 : 1); ++tick) {
            ASSERT_TRUE(storage.Heartbeat());
        }
        if (file_per_key) {
            EXPECT_LT(StoredFileBytes(config.storage_filepath), populated);
            auto ordinary_exists = storage.storage_backend_->IsExist(
                TenantId::Default().MakeScopedKey(keys[0]));
            ASSERT_TRUE(ordinary_exists);
            EXPECT_FALSE(*ordinary_exists);
        } else {
            // Checkpoint metadata may grow while the protected bucket stays.
            for (const auto& key : keys) {
                auto exists = storage.storage_backend_->IsExist(
                    TenantId::Default().MakeScopedKey(key));
                ASSERT_TRUE(exists);
                EXPECT_TRUE(*exists);
            }
        }
        ASSERT_NO_FATAL_FAILURE(check_payload());

        // A mixed bucket must remain intact while managed objects are live.
        // Once the revision is deleted, all its bytes become reclaimable.
        auto deleted = client->DeleteWeightRevision(
            {.identity = identity,
             .expected_metadata_generation = (*ready)->metadata_generation});
        ASSERT_TRUE(deleted && *deleted);
        EXPECT_FALSE(client->Query(keys[1]));
        EXPECT_FALSE(client->Query(manifest_key));
        storage.config_.disk_eviction_high_watermark_ratio = 1e-12;
        storage.config_.disk_eviction_low_watermark_ratio = 0.5e-12;
        ASSERT_TRUE(storage.Heartbeat());
        EXPECT_EQ(baseline, StoredFileBytes(config.storage_filepath));
        for (const auto& key : keys) {
            auto exists = storage.storage_backend_->IsExist(
                TenantId::Default().MakeScopedKey(key));
            ASSERT_TRUE(exists);
            EXPECT_FALSE(*exists);
        }
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunDeferredHeartbeatTailScenario(uint32_t workers = 1) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));
        void* buffer = allocator.allocate(128);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 't', 128);
        std::vector<Slice> slices{{buffer, 128}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        ASSERT_TRUE(client->Put("heartbeat-tail", slices, replicate));

        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath =
            data_path + "/heartbeat_tail_" + std::to_string(workers);
        config.offload_write_workers = workers;
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 10;
        bucket_config.flush_partial_buckets = false;
        auto backend =
            std::make_shared<BucketStorageBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(storage.RegisterLocalMemory());
        storage.enable_offloading_ = true;
        bool productive = false;
        ASSERT_TRUE(storage.Heartbeat(true, &productive));
        EXPECT_FALSE(productive);
        ASSERT_EQ(1u, storage.deferred_task_by_storage_key_.size());
        EXPECT_EQ(1u, backend->UngroupedOffloadingObjectsSize());
        std::vector<OffloadTaskItem> fresh;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, fresh));
        ASSERT_TRUE(fresh.empty());

        ASSERT_TRUE(storage.Heartbeat(true, &productive));
        EXPECT_TRUE(productive);
        EXPECT_TRUE(storage.deferred_task_by_storage_key_.empty());
        EXPECT_EQ(0u, backend->UngroupedOffloadingObjectsSize());
        ASSERT_TRUE(storage.Heartbeat(true, &productive));
        EXPECT_FALSE(productive);
        auto query = client->Query("heartbeat-tail");
        ASSERT_TRUE(query);
        EXPECT_EQ(1u,
                  std::count_if(query->replicas.begin(), query->replicas.end(),
                                [](const auto& replica) {
                                    return replica.is_local_disk_replica();
                                }));
        std::vector<OffloadTaskItem> remaining;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, remaining));
        EXPECT_TRUE(remaining.empty());
        EXPECT_TRUE(client->Upsert("heartbeat-tail", slices, replicate));
    }

    void RunDeferredOffloadFailureScenario(bool capacity_limit,
                                           uint32_t workers = 1) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        ReplicateConfig replicate;
        replicate.replica_num = 1;
        constexpr size_t kValueSize = 128;
        void* buffer = allocator.allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'a', kValueSize);
        std::vector<Slice> slices{{buffer, kValueSize}};
        for (size_t i = 0; i < 5; ++i) {
            ASSERT_TRUE(client->Put("deferred_" + std::to_string(i), slices,
                                    replicate));
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(tasks.size(), 5u);

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/deferred_failure";
        config.local_buffer_size = 1024 * 1024;
        // Two-key buckets: the first fits, the second exceeds capacity, and
        // the final key is deferred before either write starts.
        config.total_keys_limit = 2;
        fs::create_directories(config.storage_filepath);
        config.offload_write_workers = workers;
        FileStorage file_storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 2;
        bucket_config.flush_partial_buckets = false;
        bucket_config.eviction_policy = BucketEvictionPolicy::NONE;
        std::shared_ptr<BucketStorageBackend> backend;
        if (capacity_limit) {
            backend =
                std::make_shared<BucketStorageBackend>(config, bucket_config);
        } else {
            backend = std::make_shared<ConcurrentOffloadBackend>(
                config, bucket_config, std::unordered_set<std::string>{}, true);
        }
        file_storage.storage_backend_ = backend;
        file_storage.enable_offloading_ = true;
        ASSERT_TRUE(backend->Init());

        // Carry one real master task across a heartbeat boundary first.
        ASSERT_TRUE(file_storage.OffloadObjects({tasks.front()}));
        ASSERT_EQ(file_storage.deferred_task_by_storage_key_.size(), 1u);
        ASSERT_EQ(backend->UngroupedOffloadingObjectsSize(), 1u);
        auto blocked = client->Upsert(tasks.front().key, slices, replicate);
        ASSERT_FALSE(blocked.has_value());
        EXPECT_EQ(blocked.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);

        auto result = file_storage.OffloadObjects(
            std::vector<OffloadTaskItem>(tasks.begin() + 1, tasks.end()));
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), capacity_limit ? ErrorCode::KEYS_ULTRA_LIMIT
                                                 : ErrorCode::FILE_WRITE_FAIL);
        EXPECT_EQ(file_storage.enable_offloading_, !capacity_limit);
        EXPECT_EQ(file_storage.deferred_task_by_storage_key_.size(),
                  capacity_limit ? 0u : 1u);
        EXPECT_EQ(backend->UngroupedOffloadingObjectsSize(),
                  capacity_limit ? 0u : 1u);
        if (capacity_limit) {
            ASSERT_TRUE(file_storage.Heartbeat());
            EXPECT_FALSE(file_storage.enable_offloading_);
        }

        size_t persisted_count = 0;
        for (const auto& task : tasks) {
            const auto storage_key =
                TenantId(task.tenant_id).MakeScopedKey(task.key);
            auto exists = backend->IsExist(storage_key);
            ASSERT_TRUE(exists.has_value());
            persisted_count += exists.value();
            // A transient write error must keep the tail pinned for retry;
            // a capacity shutdown must release every task immediately.
            auto overwritten = client->Upsert(task.key, slices, replicate);
            if (file_storage.deferred_task_by_storage_key_.count(storage_key)) {
                ASSERT_FALSE(overwritten.has_value());
                EXPECT_EQ(overwritten.error(),
                          ErrorCode::OBJECT_HAS_REPLICATION_TASK);
            } else {
                EXPECT_TRUE(overwritten.has_value()) << task.key;
            }
        }
        EXPECT_EQ(persisted_count, capacity_limit ? 2u : 0u);
        if (capacity_limit) {
            std::vector<OffloadTaskItem> fresh_tasks;
            ASSERT_TRUE(client->OffloadObjectHeartbeat(true, fresh_tasks));
            file_storage.NotifyFailedOffloads(fresh_tasks);
            backend->RemoveAll();
            ASSERT_TRUE(file_storage.Heartbeat());
            EXPECT_TRUE(file_storage.enable_offloading_);
        }
        allocator.deallocate(buffer, kValueSize);
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // Two heartbeats of six puts each, packed into four-key buckets. The
    // store packs buckets in the order the master delivers the tasks: put
    // order with --offload_ordered_buckets, the master queue's hash order
    // without it.
    void RunOrderedBucketsScenario(bool ordered) {
        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_offload_ordered_buckets(ordered)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));

        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = created.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        config.storage_backend_type = StorageBackendType::kBucket;
        config.storage_filepath = data_path + "/ordered_buckets";
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 4;
        bucket_config.flush_partial_buckets = false;
        auto backend =
            std::make_shared<RecordingBucketBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        storage.enable_offloading_ = true;
        ASSERT_TRUE(backend->Init());

        constexpr size_t kValueSize = 128;
        void* buffer = allocator.allocate(kValueSize);
        ASSERT_NE(buffer, nullptr);
        std::memset(buffer, 'o', kValueSize);
        std::vector<Slice> slices{{buffer, kValueSize}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        // Put order block_0, block_5, block_10, block_3, ...: neither name
        // nor hash order.
        auto key = [](size_t i) {
            return "block_" + std::to_string(i * 5 % 12);
        };
        // Storage keys in the order the two heartbeats delivered them.
        std::vector<std::string> delivered;
        auto put_and_offload = [&](size_t begin, size_t end) {
            for (size_t i = begin; i < end; ++i) {
                ASSERT_TRUE(client->Put(key(i), slices, replicate));
            }
            std::vector<OffloadTaskItem> tasks;
            ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
            ASSERT_EQ(tasks.size(), end - begin);
            for (size_t i = begin; i < end; ++i) {
                const auto& task = tasks[i - begin];
                if (ordered) {
                    EXPECT_EQ(task.key, key(i));
                }
                delivered.push_back(
                    TenantId(task.tenant_id).MakeScopedKey(task.key));
            }
            ASSERT_TRUE(storage.OffloadObjects(tasks));
        };
        // One bucket; the tail of two waits for the next heartbeat.
        put_and_offload(0, 6);
        EXPECT_EQ(backend->buckets.size(), 1u);
        EXPECT_EQ(storage.deferred_task_by_storage_key_.size(), 2u);
        // The tail and the first two new keys, then the next four.
        put_and_offload(6, 12);
        EXPECT_TRUE(storage.deferred_task_by_storage_key_.empty());

        // Either way, the buckets are consecutive runs of the delivery order.
        ASSERT_EQ(delivered.size(), 12u);
        const std::set<std::string> distinct(delivered.begin(),
                                             delivered.end());
        EXPECT_EQ(distinct.size(), 12u);
        ASSERT_EQ(backend->buckets.size(), 3u);
        for (size_t b = 0; b < backend->buckets.size(); ++b) {
            EXPECT_EQ(backend->buckets[b],
                      std::set<std::string>(delivered.begin() + 4 * b,
                                            delivered.begin() + 4 * (b + 1)))
                << "bucket " << b;
        }
        for (size_t i = 0; i < 12; ++i) {
            auto query = client->Query(key(i));
            ASSERT_TRUE(query) << key(i);
            EXPECT_TRUE(std::any_of(query->replicas.begin(),
                                    query->replicas.end(),
                                    [](const auto& replica) {
                                        return replica.is_local_disk_replica();
                                    }))
                << key(i);
        }
        allocator.deallocate(buffer, kValueSize);
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunSkippedOffloadScenario(
        size_t duplicate_count, bool fail_write,
        StorageBackendType backend_type = StorageBackendType::kBucket,
        uint32_t workers = 1, bool fence_before_offload = false,
        bool use_uring = false, const char* direct_write = "0",
        size_t capacity_rejections = 0, int64_t disk_quota = 0) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(endpoint, master.metadata_url(), "tcp", std::nullopt,
                           master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        std::vector<std::string> keys, values;
        for (uint32_t i = 0; i < (workers > 1 ? workers + 1 : 2); ++i) {
            keys.push_back("offload_key_" + std::to_string(i));
            values.emplace_back(128, static_cast<char>('a' + i));
        }
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        for (size_t i = 0; i < keys.size(); ++i) {
            void* buffer = allocator.allocate(values[i].size());
            ASSERT_NE(buffer, nullptr);
            std::memcpy(buffer, values[i].data(), values[i].size());
            std::vector<Slice> slices{{buffer, values[i].size()}};
            ASSERT_TRUE(client->Put(keys[i], slices, replicate));
            allocator.deallocate(buffer, values[i].size());
        }
        std::vector<OffloadTaskItem> tasks;
        ASSERT_TRUE(client->OffloadObjectHeartbeat(true, tasks));
        ASSERT_EQ(tasks.size(), keys.size());
        void* overwrite_buffer = allocator.allocate(values.front().size());
        ASSERT_NE(overwrite_buffer, nullptr);
        std::memset(overwrite_buffer, 'c', values.front().size());
        std::vector<Slice> overwrite{{overwrite_buffer, values.front().size()}};
        for (const auto& key : keys) {
            auto blocked = client->Upsert(key, overwrite, replicate);
            ASSERT_FALSE(blocked.has_value());
            ASSERT_EQ(blocked.error(), ErrorCode::OBJECT_HAS_REPLICATION_TASK);
        }

        SetEnv("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", direct_write);
        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = backend_type;
        config.storage_filepath = data_path + "/offload_" +
                                  std::to_string(workers) + "_" + direct_write;
        config.local_buffer_size = 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        config.offload_write_workers = workers;
        config.use_uring = use_uring;
        FileStorage file_storage(config, client, endpoint);
        std::shared_ptr<ConcurrentOffloadBackend> bucket_backend;
        std::unordered_set<std::string> duplicates;
        for (size_t i = 0; i < duplicate_count; ++i) {
            duplicates.insert(TenantId::Default().MakeScopedKey(keys[i]));
        }
        if (backend_type == StorageBackendType::kBucket) {
            auto bucket_config = BucketBackendConfig::FromEnvironment();
            ASSERT_TRUE(bucket_config);
            bucket_config->bucket_keys_limit = workers > 1 ? 1 : keys.size();
            if (disk_quota > 0) {
                bucket_config->eviction_policy = BucketEvictionPolicy::NONE;
                bucket_config->max_total_size_per_disk = {disk_quota};
            }
            bucket_backend = std::make_shared<ConcurrentOffloadBackend>(
                config, *bucket_config, std::move(duplicates), fail_write);
            bucket_backend->capacity_rejections = capacity_rejections;
            file_storage.storage_backend_ = bucket_backend;
        } else {
            // File-per-key also returns success for a partially written batch
            // and omits failed keys from its completion callback.
            file_storage.storage_backend_->SetTestFailurePredicate(
                [duplicates](const std::string& key) {
                    return duplicates.count(key) != 0;
                });
        }
        auto backend = file_storage.storage_backend_;
        ASSERT_TRUE(backend->Init());
        if (fence_before_offload) {
            file_storage.OnDiskError(ENODEV, "pwritev");
        }
        if (workers > 1 && !fail_write && !fence_before_offload) {
            tasks.push_back(
                OffloadTaskItem{.tenant_id = tasks.front().tenant_id,
                                .key = "source_gone",
                                .size = 128});
        }
        const bool capacity_full =
            capacity_rejections > keys.size() || disk_quota > 0;
        const bool can_write = !fence_before_offload && !capacity_full;
        bool productive = false;
        auto result = file_storage.OffloadObjects(tasks, &productive);
        if (fail_write || fence_before_offload) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::FILE_WRITE_FAIL);
        } else {
            ASSERT_TRUE(result.has_value());
            EXPECT_EQ(productive, can_write && duplicate_count < keys.size());
        }
        EXPECT_TRUE(file_storage.deferred_task_by_storage_key_.empty());
        if (std::string(direct_write) == "aligned") {
            ASSERT_TRUE(bucket_backend);
            EXPECT_GT(bucket_backend->GetLastAlignedCopyBytesForTest(), 0u);
        }
        if (disk_quota > 0) {
            EXPECT_EQ(bucket_backend->attempts.load(),
                      workers > 1 ? keys.size() : 1u);
        }
        if (capacity_rejections && !fail_write)
            EXPECT_EQ(bucket_backend->attempts.load(),
                      capacity_full ? keys.size() * 2 : keys.size() + 1);
        if (capacity_rejections && fail_write)
            for (const auto& [key, count] : bucket_backend->calls)
                EXPECT_EQ(count, 1u) << key;

        for (size_t i = 0; i < keys.size(); ++i) {
            const auto storage_key = TenantId::Default().MakeScopedKey(keys[i]);
            const bool duplicate = i < duplicate_count;
            const bool persisted =
                can_write &&
                (bucket_backend ? duplicate || !fail_write : !duplicate);
            auto exists = backend->IsExist(storage_key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_EQ(exists.value(), persisted);
            if (persisted) {
                auto loaded = file_storage.BatchGet(
                    {storage_key}, {static_cast<int64_t>(values[i].size())});
                ASSERT_TRUE(loaded);
                ASSERT_EQ(loaded->pointers.size(), 1u);
                EXPECT_EQ(std::string(reinterpret_cast<const char*>(
                                          loaded->pointers.front()),
                                      values[i].size()),
                          values[i]);
            }
            auto query = client->Query(keys[i]);
            ASSERT_TRUE(query.has_value());
            size_t disk_replicas = 0;
            for (const auto& replica : query->replicas) {
                disk_replicas += replica.is_local_disk_replica();
            }
            // Only newly committed keys may register a disk replica. A skip
            // is a NACK, never a success with a fabricated bucket descriptor.
            EXPECT_EQ(disk_replicas,
                      can_write && !fail_write && !duplicate ? 1u : 0u);
            // Upsert is blocked both by an in-flight offload marker and by a
            // retained source reference. It must become available immediately,
            // without waiting for the offload task timeout.
            auto overwritten = client->Upsert(keys[i], overwrite, replicate);
            EXPECT_TRUE(overwritten.has_value())
                << keys[i] << ": " << toString(overwritten.error());
        }
        allocator.deallocate(overwrite_buffer, values.front().size());
        backend->RemoveAll();
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    void RunColdJournalRestartScenario() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_root_fs_dir("")
                                     .build()));
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/cold-journal-restart";
        config.local_buffer_size = 1024 * 1024;
        config.reclaim_interval_seconds = 0;
        fs::create_directories(config.storage_filepath);
        ColdWriteRequest pending;
        pending.writer = client->getClientId();
        pending.owner = client->getClientId();
        pending.key = "unpublished";
        pending.size = 128;
        auto committed = pending;
        committed.key = "published";
        const auto committed_key =
            TenantId(committed.tenant).MakeScopedKey(committed.key);
        {
            FileStorage storage(config, client, endpoint);
            ASSERT_TRUE(storage.Init());
            ASSERT_TRUE(storage.PrepareColdWrite(pending));
            ASSERT_TRUE(storage.PrepareColdWrite(committed));
            ASSERT_TRUE(storage.OffloadStream(
                committed_key, committed.size,
                [](int fd, uint64_t offset,
                   uint64_t size) -> tl::expected<void, ErrorCode> {
                    std::string data(size, 'c');
                    if (::pwrite(fd, data.data(), data.size(), offset) !=
                        static_cast<ssize_t>(size))
                        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
                    return {};
                },
                nullptr));
            ASSERT_TRUE(storage.Shutdown());
        }
        for (int restart = 0; restart < 2; ++restart) {
            FileStorage restarted(config, client, endpoint);
            ASSERT_TRUE(restarted.Init());
            auto entries = restarted.cold_write_journal_->List();
            ASSERT_TRUE(entries);
            EXPECT_EQ(entries->size(), 1);
            EXPECT_TRUE(entries->contains(committed_key));
            // A later metadata rescan must not remove an active, unpublished
            // session.
            ASSERT_TRUE(restarted.PrepareColdWrite(pending));
            ASSERT_TRUE(restarted.ReRegisterOffloadedObjects());
            entries = restarted.cold_write_journal_->List();
            ASSERT_TRUE(entries);
            EXPECT_EQ(entries->size(), 2);
            ASSERT_TRUE(restarted.Shutdown());
        }
    }

    void SetUp() override {
        google::InitGoogleLogging("FileStorageTest");
        FLAGS_logtostderr = true;
        UnsetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR");
        UnsetEnv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");
        UnsetEnv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE");
        UnsetEnv("MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_SCANMETA_ITERATOR_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS");
        UnsetEnv("MOONCAKE_OFFLOAD_TOTAL_KEYS_LIMIT");
        UnsetEnv("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES");
        UnsetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS");
        UnsetEnv("MOONCAKE_OFFLOAD_BUSY_POLL_INTERVAL_MS");
        UnsetEnv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_INTERVAL_SECONDS");
        UnsetEnv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS");
        UnsetEnv("MOONCAKE_OFFLOAD_ENABLE_DISK_WATERMARK_EVICTION");
        UnsetEnv("MOONCAKE_OFFLOAD_DISK_EVICTION_HIGH_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_OFFLOAD_DISK_EVICTION_LOW_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_DISK_EVICTION_HIGH_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_DISK_EVICTION_LOW_WATERMARK_RATIO");
        UnsetEnv("MOONCAKE_OFFLOAD_USE_URING");
        UnsetEnv("MOONCAKE_USE_URING");
        UnsetEnv("MOONCAKE_OFFLOAD_WRITE_WORKERS");
        UnsetEnv("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE");
        UnsetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE");
        UnsetEnv("MOONCAKE_DFS_FS_ADAPTER");
        UnsetEnv("MOONCAKE_DISTRIBUTED_ROOT_DIR");
        UnsetEnv("MOONCAKE_DFS_ROOT_DIR");
        data_path = (std::filesystem::current_path() / "file_storage_test_data")
                        .string();
        fs::create_directories(data_path);
        for (const auto& entry : fs::directory_iterator(data_path)) {
            std::error_code ec;
            if (entry.is_regular_file()) {
                fs::remove(entry.path(), ec);
            } else if (entry.is_directory()) {
                fs::remove_all(entry.path(), ec);
            }
        }
    }

    tl::expected<void, ErrorCode> FileStorageBatchOffload(
        FileStorage& fileStorage, std::vector<std::string>& keys,
        std::vector<int64_t>& sizes,
        std::unordered_map<std::string, std::string>& batch_data) {
        std::vector<int64_t> buckets;
        return BatchOffloadUtil(*fileStorage.storage_backend_, keys, sizes,
                                batch_data, buckets);
    }

    tl::expected<std::shared_ptr<FileStorage::AllocatedBatch>, ErrorCode>
    FileStorageAllocateBatch(FileStorage& fileStorage,
                             const std::vector<std::string>& keys,
                             const std::vector<int64_t>& sizes) {
        return fileStorage.AllocateBatch(keys, sizes,
                                         *fileStorage.client_buffer_allocator_);
    }

    size_t ClientBufferBatchCount(FileStorage& fileStorage) {
        size_t total = 0;
        for (auto& shard : fileStorage.client_buffer_shards_) {
            MutexLocker locker(&shard.mutex);
            total += shard.batches.size();
        }
        return total;
    }

    std::shared_ptr<FileStorage::AllocatedBatch> ClientBufferBatch(
        FileStorage& fileStorage, uint64_t batch_id) {
        auto& shard = fileStorage.ShardFor(batch_id);
        MutexLocker locker(&shard.mutex);
        auto it = shard.batches.find(batch_id);
        return it == shard.batches.end() ? nullptr : it->second.batch;
    }

    bool ExpireClientBufferBatch(FileStorage& fileStorage, uint64_t batch_id) {
        auto& shard = fileStorage.ShardFor(batch_id);
        MutexLocker locker(&shard.mutex);
        auto it = shard.batches.find(batch_id);
        if (it == shard.batches.end()) return false;
        it->second.lease_timeout = std::chrono::steady_clock::now();
        return true;
    }

    size_t ClientBufferShardIndex(uint64_t batch_id) {
        return batch_id % FileStorage::kClientBufferShards;
    }

    FileStorage::BatchGetResult FileStorageShareStagingBuffer(
        FileStorage& fileStorage,
        const std::shared_ptr<FileStorage::AllocatedBatch>& staging) {
        return fileStorage.ShareStagingBuffer(staging, staging->pointers);
    }

    void SetPinnedRestoreArena(FileStorage& fileStorage, void* address,
                               size_t size) {
        fileStorage.pinned_restore_arena_allocator_ =
            ClientBufferAllocator::create(address, size);
    }

    std::shared_ptr<DelayedReadBackend> InstallDelayedReadBackend(
        FileStorage& storage, const FileStorageConfig& config) {
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = 10;
        auto backend =
            std::make_shared<DelayedReadBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        return backend;
    }

    // Keeps the first reader inside the flight until the other readers of the
    // same batch have joined. A start barrier is not enough: a small object
    // can finish before those threads are scheduled into BatchGet.
    static void RequireColdReadWaiters(FileStorage& storage, int waiters) {
        storage.cold_read_waiters_required_for_test_.store(
            waiters, std::memory_order_release);
    }

    static void ClearColdReadWaiters(FileStorage& storage) {
        storage.cold_read_waiters_required_for_test_.store(
            0, std::memory_order_release);
    }

    tl::expected<void, ErrorCode> FileStorageBatchLoad(
        FileStorage& fileStorage,
        std::unordered_map<std::string, Slice>& batch_object) {
        return fileStorage.BatchLoad(batch_object);
    }

    tl::expected<bool, ErrorCode> FileStorageIsEnableOffloading(
        FileStorage& fileStorage) {
        return fileStorage.IsEnableOffloading();
    }

#ifdef USE_URING
    void RunUringFallbackScenario(StorageBackendType backend_type) {
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = backend_type;
        config.storage_filepath = data_path;
        config.local_buffer_size = 1024 * 1024;
        config.total_size_limit = 64 * 1024 * 1024;
        config.use_uring = true;

        ::testing::internal::CaptureStderr();
        FileStorage storage(config, nullptr, "localhost:9003", nullptr,
                            [] { return false; });
        const auto log = ::testing::internal::GetCapturedStderr();
        EXPECT_NE(log.find("unavailable; using POSIX file I/O"),
                  std::string::npos);
        EXPECT_TRUE(config.use_uring);
        EXPECT_FALSE(storage.config_.use_uring);
        ASSERT_NE(storage.storage_backend_, nullptr);
        EXPECT_FALSE(storage.storage_backend_->file_storage_config_.use_uring);
        ASSERT_TRUE(storage.storage_backend_->Init());

        std::string value(8193, 'x');
        std::unordered_map<std::string, std::vector<Slice>> writes{
            {"fallback-key", {{value.data(), value.size()}}}};
        ASSERT_TRUE(storage.storage_backend_->BatchOffload(writes, nullptr));
        std::string actual(value.size(), '\0');
        std::unordered_map<std::string, Slice> reads{
            {"fallback-key", {actual.data(), actual.size()}}};
        ASSERT_TRUE(storage.storage_backend_->BatchLoad(reads));
        EXPECT_EQ(actual, value);
    }
#endif

    bool FileStorageUsesDfsControlPlane(const FileStorage& file_storage) {
        return file_storage.config_.enable_dfs;
    }

    tl::expected<void, ErrorCode> FileStorageNotifyEvictedDiskReplicas(
        FileStorage& fileStorage,
        const std::vector<std::string>& evicted_keys) {
        return fileStorage.NotifyEvictedDiskReplicas(evicted_keys);
    }

    tl::expected<void, ErrorCode> FileStorageGroupOffloadingKeysByBucket(
        FileStorage& fileStorage,
        const std::unordered_map<std::string, int64_t>& offloading_objects,
        std::vector<std::vector<std::string>>& buckets_keys,
        std::vector<std::string>* deferred_keys = nullptr) {
        auto bucket_backend = std::dynamic_pointer_cast<BucketStorageBackend>(
            fileStorage.storage_backend_);
        if (!bucket_backend) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return bucket_backend->AllocateOffloadingBuckets(
            offloading_objects, buckets_keys, deferred_keys);
    }

    tl::expected<void, ErrorCode> FileStorageOffloadObjects(
        FileStorage& fileStorage,
        const std::vector<OffloadTaskItem>& offloading_objects) {
        return fileStorage.OffloadObjects(offloading_objects);
    }

    std::unordered_map<std::string, OffloadTaskItem>
    GetDeferredTaskByStorageKey(FileStorage& fileStorage) {
        return fileStorage.deferred_task_by_storage_key_;
    }

    static void FileStoragePartitionUnbucketedTasks(
        const std::unordered_map<std::string, OffloadTaskItem>&
            task_by_storage_key,
        const std::unordered_set<std::string>& all_bucket_keys,
        const std::vector<std::string>& deferred_keys,
        const std::unordered_map<std::string, OffloadTaskItem>&
            previously_carried,
        const std::unordered_set<std::string>& redrained_carried_keys,
        std::vector<OffloadTaskItem>& failed_tasks,
        std::unordered_map<std::string, OffloadTaskItem>& carried_tasks) {
        FileStorage::PartitionUnbucketedTasks(
            task_by_storage_key, all_bucket_keys, deferred_keys,
            previously_carried, redrained_carried_keys, failed_tasks,
            carried_tasks);
    }

    size_t GetUngroupedOffloadingObjectsSize(FileStorage& fileStorage) {
        auto bucket_backend = std::dynamic_pointer_cast<BucketStorageBackend>(
            fileStorage.storage_backend_);
        if (!bucket_backend) {
            return 0;
        }
        return bucket_backend->UngroupedOffloadingObjectsSize();
    }

    // FileStorageTest is friended; TEST_F-generated subclasses are not.
    static void ExecuteBuckets(FileStorage& storage, size_t count,
                               const std::function<bool(size_t)>& process) {
        std::lock_guard<std::mutex> lock(storage.offload_cycle_mutex_);
        storage.storage_backend_->ExecuteOffloadBatches(count, process);
    }

    static auto GetBackend(FileStorage& storage) {
        return storage.storage_backend_;
    }

    static bool CallIsPerBucketSoftOffloadError(ErrorCode error) {
        return FileStorage::IsPerBucketSoftOffloadError(error);
    }

    // Funnel to the private FileStorage::Heartbeat, for the drain tests.
    static tl::expected<void, ErrorCode> FileStorageHeartbeat(
        FileStorage& fileStorage) {
        return fileStorage.Heartbeat();
    }

    // Drives the drain-vs-heartbeat interleaving deterministically: a
    // heartbeat tick that has already passed its entry draining_ check parks
    // on offloading_mutex_, a drain runs, and the parked tick resumes only
    // around the drain's own critical section. The fixture holds the mutex
    // as the scheduler while both threads are launched, so the tick is
    // provably not inside its RPC section when the drain latches. After the
    // release the two race for the lock; the postcondition (segment
    // deregistered, never re-mounted) must hold in both wake orders, so the
    // assertions do not depend on the schedule. Without the drain taking
    // offloading_mutex_, the parked tick would resume after the drain
    // finished, get SEGMENT_NOT_FOUND, and re-mount the segment.
    tl::expected<void, ErrorCode> DrainWhileHeartbeatTickParked(
        FileStorage& fileStorage) {
        // The parked tick may win the lock and run a full pass, which is
        // only supported on an initialized backend (Init() is also what
        // starts the heartbeat thread in production).
        EXPECT_TRUE(fileStorage.storage_backend_->Init());
        tl::expected<void, ErrorCode> drain_result =
            tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::thread heartbeat_thread;
        std::thread drain_thread;
        {
            MutexLocker scheduler(&fileStorage.offloading_mutex_);
            heartbeat_thread =
                std::thread([&fileStorage] { fileStorage.Heartbeat(); });
            // Let the tick pass the entry check and park on the mutex we
            // hold. The assertions do not depend on it parking -- a tick
            // that has not reached the lock is caught by the entry check
            // instead -- the pause just pins the adversarial schedule.
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            drain_thread = std::thread([&fileStorage, &drain_result] {
                drain_result = fileStorage.DrainLocalDiskSegment(0);
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
        heartbeat_thread.join();
        drain_thread.join();
        return drain_result;
    }

    static bool IsDraining(FileStorage& fileStorage) {
        return fileStorage.draining_.load();
    }

    static void* StagingBufferBase(FileStorage& fileStorage) {
        return fileStorage.client_buffer_allocator_->getBase();
    }

    static void InjectDiskError(FileStorage& fileStorage, int err,
                                const char* op) {
        fileStorage.OnDiskError(err, op);
    }

    static bool IsDiskFenced(FileStorage& fileStorage) {
        return fileStorage.disk_fenced_.load();
    }

    static int CheckFilesystemOf(FileStorage& fileStorage, bool sync_first) {
        return fileStorage.CheckFilesystem(sync_first);
    }

    static std::vector<int> DiskRootFds(FileStorage& fileStorage) {
        std::vector<int> fds;
        for (const auto& root : fileStorage.disk_roots_) {
            fds.push_back(root.fd);
        }
        return fds;
    }

    static tl::expected<void, ErrorCode> InitStorageBackend(
        FileStorage& fileStorage) {
        return fileStorage.storage_backend_->Init();
    }

    // Reads values of several sizes back from the offset allocator backend
    // through FileStorage, whole and in windows, into the staging buffers
    // FileStorage allocates for them. With a client, FileStorage::Init()
    // first registers the staging buffer with it and mounts the local disk
    // segment, as client setup does. staging_vma, if given, receives the
    // staging buffer's VMA.
    void RunOffsetBackendLocalReadScenario(
        bool use_uring, const std::shared_ptr<Client>& client = nullptr,
        const std::string& local_rpc_addr = "localhost:9003",
        int64_t local_buffer_size = 128 * 1024 * 1024,
        VmaInfo* staging_vma = nullptr) {
        auto config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kOffsetAllocator;
        config.storage_filepath = data_path;
        config.total_size_limit = 64 * 1024 * 1024;
        config.local_buffer_size = local_buffer_size;
        config.use_uring = use_uring;
        FileStorage fileStorage(config, client, local_rpc_addr);
        if (client) {
            auto init = fileStorage.Init();
            ASSERT_TRUE(init) << init.error();
        } else {
            ASSERT_TRUE(InitStorageBackend(fileStorage));
        }
        const auto staging_begin =
            reinterpret_cast<uintptr_t>(StagingBufferBase(fileStorage));
        const auto staging_end = staging_begin + local_buffer_size;
        auto in_staging = [&](uintptr_t pointer, size_t size) {
            return staging_begin <= pointer && pointer + size <= staging_end;
        };
        if (staging_vma) {
            *staging_vma = FindVma(StagingBufferBase(fileStorage));
        }

        // 200 bytes is about what BatchOffloadUtil writes per key, 56960 is
        // the KV page size reported in issue #5272 and 131072 the default of
        // storage_backend_bench. The extents of the small values are not
        // multiples of 4 KiB, so the records after them do not start on a
        // page boundary.
        constexpr size_t kSizes[] = {200,  131072, 1000, 56960,
                                     1500, 11000,  777};
        constexpr size_t kKeyCount = 28;
        std::vector<std::string> keys;
        std::vector<std::string> values;
        std::vector<int64_t> sizes;
        for (size_t i = 0; i < kKeyCount; ++i) {
            std::string value(kSizes[i % std::size(kSizes)], '\0');
            for (size_t j = 0; j < value.size(); ++j) {
                value[j] =
                    static_cast<char>((j * 31 + (j >> 12) + i * 131) & 0xff);
            }
            keys.push_back("fs_offset_key_" + std::to_string(i));
            sizes.push_back(static_cast<int64_t>(value.size()));
            values.push_back(std::move(value));

            std::unordered_map<std::string, std::vector<Slice>> batch;
            batch.emplace(keys.back(),
                          std::vector<Slice>{Slice{values.back().data(),
                                                   values.back().size()}});
            auto stored = fileStorage.storage_backend_->BatchOffload(
                batch, [](const std::vector<std::string>&,
                          std::vector<StorageObjectMetadata>&) {
                    return ErrorCode::OK;
                });
            ASSERT_TRUE(stored.has_value()) << stored.error();
            ASSERT_EQ(stored.value(), 1);
        }

        // Both results stay alive, so the second batch gets other staging
        // buffers than the first.
        std::vector<FileStorage::LocalBatchResult> alive;
        for (int pass = 0; pass < 2; ++pass) {
            auto result = fileStorage.BatchGetLocal(
                keys, sizes, /*prefer_pinned=*/pass == 0);
            ASSERT_TRUE(result) << result.error();
            EXPECT_FALSE(result->from_pinned_arena);
            ASSERT_EQ(result->pointers.size(), keys.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                EXPECT_TRUE(in_staging(result->pointers[i], values[i].size()))
                    << "pass " << pass << " key " << keys[i];
                EXPECT_EQ(std::memcmp(reinterpret_cast<const char*>(
                                          result->pointers[i]),
                                      values[i].data(), values[i].size()),
                          0)
                    << "pass " << pass << " key " << keys[i];
            }
            alive.push_back(std::move(result.value()));
        }

        std::vector<int64_t> offsets;
        std::vector<int64_t> lengths;
        for (const auto size : sizes) {
            offsets.push_back(size / 3);
            lengths.push_back(std::min<int64_t>(size - size / 3, 5000));
        }
        auto ranges = fileStorage.BatchGetLocalRanges(
            keys, offsets, lengths, sizes, /*prefer_pinned=*/false);
        ASSERT_TRUE(ranges) << ranges.error();
        EXPECT_FALSE(ranges->from_pinned_arena);
        ASSERT_EQ(ranges->pointers.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_TRUE(in_staging(ranges->pointers[i],
                                   static_cast<size_t>(lengths[i])))
                << "range of key " << keys[i];
            EXPECT_EQ(
                std::memcmp(reinterpret_cast<const char*>(ranges->pointers[i]),
                            values[i].data() + offsets[i],
                            static_cast<size_t>(lengths[i])),
                0)
                << "range of key " << keys[i];
        }
    }

    struct DiskFenceOutcome {
        bool fenced = false;
        int filesystem_checks = 0;
        int synced_checks = 0;          // checks that ran syncfs first
        int backend_loads = 0;          // after two reads
        bool gauge_exported = false;    // before any disk error
        bool segment_mounted = true;    // after two heartbeats
        bool offload_released = false;  // queued offload task, after them
        int64_t fenced_gauge = -1;
        bool fenced_offload_reached_backend = false;
        bool fenced_span_load_reached_backend = false;
        size_t carried_before_fence = 0;  // carry_before_fence only
        size_t carried_after_fence = 0;   // carried tasks + pooled keys
    };

    static constexpr int kRealFilesystemCheck = -1;

    // True if a serialized metric text has a sample (not only # HELP/# TYPE)
    // for the metric.
    static bool HasSample(const std::string& text, const std::string& name) {
        return text.rfind(name, 0) == 0 ||
               text.find("\n" + name) != std::string::npos;
    }

    // A store with a memory segment and a mounted LOCAL_DISK segment whose
    // disk reads fail with read_errno while the filesystem check answers
    // check_errno (kRealFilesystemCheck: the real check on the live test
    // directory). One put leaves an offload task queued at the master for
    // this store. Runs two reads, then two heartbeats, and records what
    // happened. With carry_before_fence, one heartbeat first takes the task
    // and defers its key to the backend's ungrouped pool (#3006 carry).
    void RunDiskErrorScenario(const std::string& name, int read_errno,
                              int check_errno, DiskFenceOutcome& out,
                              bool carry_before_fence = false,
                              bool remove_all_during_fence = false) {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_default_kv_lease_ttl(0)
                                     .set_root_fs_dir("")
                                     .build()));
        constexpr size_t kSegmentSize = 16 * 1024 * 1024;
        std::unique_ptr<void, decltype(&std::free)> segment(
            allocate_buffer_allocator_memory(kSegmentSize), &std::free);
        ASSERT_NE(segment, nullptr);
        SimpleAllocator allocator(kSegmentSize);
        const std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client_result =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client_result.has_value());
        auto client = client_result.value();
        ASSERT_TRUE(client->MountSegment(segment.get(), kSegmentSize, "tcp"));
        ASSERT_TRUE(client->RegisterLocalMemory(
            allocator.getBase(), kSegmentSize, "cpu:0", false, false));
        ASSERT_TRUE(client->MountLocalDiskSegment(true).has_value());

        // The put queues an offload task for this store that holds a
        // reference on the memory replica. Once the store is no longer
        // registered, Upsert is refused until the master releases the task
        // (while the task is still queued, Upsert would cancel it itself).
        const std::string offload_key = "offload_key";
        const std::string value(64, 'v');
        void* buffer = allocator.allocate(value.size());
        ASSERT_NE(buffer, nullptr);
        std::memcpy(buffer, value.data(), value.size());
        std::vector<Slice> slices{{buffer, value.size()}};
        ReplicateConfig replicate;
        replicate.replica_num = 1;
        ASSERT_TRUE(client->Put(offload_key, slices, replicate));

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/" + name;
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        SsdMetric metric;
        FileStorage file_storage(config, client, local_rpc_addr, &metric);
        std::string metrics_text;
        metric.serialize(metrics_text);
        out.gauge_exported =
            HasSample(metrics_text, "mooncake_ssd_disk_fenced");
        BucketBackendConfig bucket_config;
        bucket_config.bucket_keys_limit = carry_before_fence ? 2 : 1;
        auto backend = std::make_shared<FailingReadBackend>(
            config, bucket_config, read_errno);
        file_storage.storage_backend_ = backend;
        backend->SetDiskErrorObserver([&file_storage](int err, const char* op) {
            file_storage.OnDiskError(err, op);
        });
        ASSERT_TRUE(backend->Init());
        if (check_errno != kRealFilesystemCheck) {
            file_storage.test_filesystem_check_ = [&out,
                                                   check_errno](bool sync) {
                ++out.filesystem_checks;
                out.synced_checks += sync ? 1 : 0;
                return check_errno;
            };
        }
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }
        if (carry_before_fence) {
            (void)file_storage.Heartbeat();
            out.carried_before_fence =
                file_storage.deferred_task_by_storage_key_.size();
        }

        for (int i = 0; i < 2; ++i) {
            std::string read_buffer(64, '\0');
            std::unordered_map<std::string, Slice> batch{
                {"key", Slice{read_buffer.data(), read_buffer.size()}}};
            EXPECT_FALSE(file_storage.BatchLoad(batch).has_value());
        }
        if (remove_all_during_fence) {
            std::promise<void> reset_entered, release_reset, heartbeat_started;
            auto entered = reset_entered.get_future();
            auto release = release_reset.get_future();
            auto started = heartbeat_started.get_future();
            backend->before_remove_all = [&] {
                reset_entered.set_value();
                release.wait();
            };
            auto reset = std::async(std::launch::async,
                                    [&] { file_storage.RemoveAll(); });
            EXPECT_EQ(entered.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            auto fence = std::async(std::launch::async, [&] {
                heartbeat_started.set_value();
                return file_storage.Heartbeat();
            });
            EXPECT_EQ(started.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            // RemoveAll still owns the cycle lock inside the backend reset.
            EXPECT_EQ(fence.wait_for(std::chrono::milliseconds(100)),
                      std::future_status::timeout);
            EXPECT_FALSE(file_storage.draining_.load());
            release_reset.set_value();
            reset.get();
            EXPECT_TRUE(fence.get());
            backend->before_remove_all = nullptr;
        }
        for (int i = 0; i < 2; ++i) {
            (void)file_storage.Heartbeat();
        }

        out.fenced = file_storage.disk_fenced_.load();
        out.backend_loads = backend->loads;
        out.carried_after_fence =
            file_storage.deferred_task_by_storage_key_.size() +
            backend->UngroupedOffloadingObjectsSize();
        std::vector<OffloadTaskItem> items;
        out.segment_mounted =
            client->OffloadObjectHeartbeat(true, items).has_value();
        out.offload_released =
            client->Upsert(offload_key, slices, replicate).has_value();
        out.fenced_gauge = metric.ssd_disk_fenced.value();
        if (out.fenced && !carry_before_fence) {
            // Offload work already in hand must not reach a fenced disk. The
            // key has a memory replica on this store, so without the fence
            // this offload would reach the backend.
            auto offload = file_storage.OffloadObjects(
                {OffloadTaskItem{.tenant_id = TenantId::Default().value(),
                                 .key = offload_key,
                                 .size = static_cast<int64_t>(value.size())}});
            EXPECT_FALSE(offload.has_value());
            out.fenced_offload_reached_backend = backend->offloads > 0;
            // Neither may a byte-window read.
            std::string span_buffer(64, '\0');
            std::unordered_map<std::string, StorageValueSpan> spans{
                {"key", StorageValueSpan{
                            0, span_buffer.size(),
                            Slice{span_buffer.data(), span_buffer.size()}}}};
            EXPECT_FALSE(file_storage.BatchLoadSpans(spans).has_value());
            out.fenced_span_load_reached_backend = backend->span_loads > 0;
        }
        allocator.deallocate(buffer, value.size());
        EXPECT_TRUE(client->UnmountSegment(segment.get(), kSegmentSize));
        EXPECT_TRUE(client->unregisterLocalMemory(allocator.getBase()));
    }

    // An EIO from second_op arrives while the check for an EIO from first_op
    // is running (simulated by re-entering from inside the check). Check i
    // answers check_errnos[i], or 0 past the end; synced records whether
    // each check ran syncfs. Returns whether the disk tier is fenced.
    static bool FailDuringFilesystemCheck(FileStorage& fileStorage,
                                          const char* first_op,
                                          const char* second_op,
                                          std::vector<int> check_errnos,
                                          std::vector<bool>& synced) {
        fileStorage.test_filesystem_check_ =
            [&fileStorage, second_op, check_errnos, &synced](bool sync) {
                synced.push_back(sync);
                if (synced.size() == 1) fileStorage.OnDiskError(EIO, second_op);
                return synced.size() <= check_errnos.size()
                           ? check_errnos[synced.size() - 1]
                           : 0;
            };
        fileStorage.OnDiskError(EIO, first_op);
        return fileStorage.disk_fenced_.load();
    }

    static void SetDiskFenced(FileStorage& storage, bool fenced) {
        storage.disk_fenced_.store(fenced);
    }

    static bool HasStreamingReadPool(const FileStorage& storage) {
        std::shared_lock lock(storage.streaming_mutex_);
        std::lock_guard init_lock(storage.streaming_init_mutex_);
        return storage.streaming_reads_ != nullptr;
    }

    static std::unique_lock<std::mutex> LockStreamingInitForTest(
        FileStorage& storage) {
        return std::unique_lock<std::mutex>(storage.streaming_init_mutex_);
    }

    static bool CanAllocateStagingBytesForTest(FileStorage& storage,
                                               size_t size) {
        return storage.client_buffer_allocator_->allocate(size).has_value();
    }

    static std::optional<BufferHandle> AllocateStagingBufferForTest(
        FileStorage& storage, size_t size) {
        return storage.client_buffer_allocator_->allocate(size);
    }

    static void SetStorageBackendForTest(
        FileStorage& storage,
        std::shared_ptr<StorageBackendInterface> backend) {
        storage.storage_backend_ = std::move(backend);
    }

    static char* StagingArenaBaseForTest(FileStorage& storage) {
        return static_cast<char*>(storage.client_buffer_allocator_->getBase());
    }

    static size_t ActiveStreamingSourcesForTest(const FileStorage& storage) {
        return storage.active_streaming_sources_.load(
            std::memory_order_relaxed);
    }

    void AssertHeartbeatEvictsAllKeys(
        FileStorage& fileStorage, const std::vector<std::string>& expected_keys,
        const std::unordered_map<std::string, std::vector<Slice>>&
            batch_object) {
        ASSERT_TRUE(fileStorage.storage_backend_->Init());
        {
            MutexLocker locker(&fileStorage.offloading_mutex_);
            fileStorage.enable_offloading_ = true;
        }

        auto offload_result = fileStorage.storage_backend_->BatchOffload(
            batch_object,
            [&fileStorage](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = fileStorage.local_rpc_addr_;
                }
                auto result =
                    fileStorage.client_->NotifyOffloadSuccess(keys, metadatas);
                if (!result) {
                    return result.error();
                }
                return ErrorCode::OK;
            });
        ASSERT_TRUE(offload_result.has_value());
        ASSERT_EQ(offload_result.value(),
                  static_cast<int64_t>(expected_keys.size()));

        for (const auto& key : expected_keys) {
            auto query_result = fileStorage.client_->Query(key);
            ASSERT_TRUE(query_result.has_value());
            bool has_local_disk_replica = false;
            for (const auto& replica : query_result->replicas) {
                has_local_disk_replica |= replica.is_local_disk_replica();
            }
            EXPECT_TRUE(has_local_disk_replica);
        }

        bool productive = true;
        auto fast_result = fileStorage.Heartbeat(false, &productive);
        ASSERT_TRUE(fast_result.has_value());
        EXPECT_FALSE(productive);
        for (const auto& key : expected_keys) {
            auto exists = fileStorage.storage_backend_->IsExist(key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_TRUE(exists.value())
                << "fast ticks must leave regular watermark maintenance undone";
        }

        auto heartbeat_result = fileStorage.Heartbeat(true, &productive);
        ASSERT_TRUE(heartbeat_result.has_value());
        EXPECT_FALSE(productive);

        for (const auto& key : expected_keys) {
            auto exists = fileStorage.storage_backend_->IsExist(key);
            ASSERT_TRUE(exists.has_value());
            EXPECT_FALSE(exists.value());

            auto query_result = fileStorage.client_->Query(key);
            ASSERT_FALSE(query_result.has_value());
            EXPECT_EQ(query_result.error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }

    void TearDown() override {
        google::ShutdownGoogleLogging();
        LOG(INFO) << "Clear test data...";
        for (const auto& entry : fs::directory_iterator(data_path)) {
            if (entry.is_regular_file()) {
                fs::remove(entry.path());
            }
        }
    }
    void RunPutHealWipeScenario(const std::string& data_path,
                                StorageBackendType backend_type,
                                const std::string& suffix) {
        std::filesystem::path master_root =
            std::filesystem::path(data_path) / ("heal_master" + suffix);
        std::filesystem::create_directories(master_root);

        testing::InProcMaster master;
        auto master_config = InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_root_fs_dir(master_root.string())
                                 .build();
        ASSERT_TRUE(master.Start(master_config));

        std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client.has_value());
        ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

        // Memory segment and registered buffers, so the retried PutStart can
        // allocate a memory replica and Get can read it back.
        constexpr size_t kSegSize = 64 * 1024 * 1024;
        void* seg_ptr = allocate_buffer_allocator_memory(kSegSize);
        ASSERT_NE(seg_ptr, nullptr);
        ASSERT_TRUE(
            client.value()->MountSegment(seg_ptr, kSegSize, "tcp").has_value());
        SimpleAllocator allocator(16 * 1024 * 1024);
        ASSERT_TRUE(client.value()
                        ->RegisterLocalMemory(allocator.getBase(),
                                              16 * 1024 * 1024, "cpu:0", false,
                                              false)
                        .has_value());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = backend_type;
        config.storage_filepath = data_path + "/heal_ssd" + suffix;
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client.value(), local_rpc_addr);
        ASSERT_TRUE(file_storage.storage_backend_->Init());
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }

        // Offload one key so master tracks a LOCAL_DISK replica backed by a
        // real file on the client SSD.
        const std::string key = "heal_key" + suffix;
        std::string original(512, 'x');
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        batch_object.emplace(key,
                             std::vector<Slice>{Slice{original.data(), 512}});
        auto offload_result = file_storage.storage_backend_->BatchOffload(
            batch_object,
            [&file_storage](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = file_storage.local_rpc_addr_;
                }
                auto result =
                    file_storage.client_->NotifyOffloadSuccess(keys, metadatas);
                return result ? ErrorCode::OK : result.error();
            });
        ASSERT_TRUE(offload_result.has_value());

        // Wire the probe the way RealClient does in production: existence
        // against this process's offload files.
        client.value()->SetLocalDiskProbe(
            [&file_storage](const std::string& k) -> std::optional<bool> {
                auto exists = file_storage.Exists(k);
                if (!exists) {
                    return std::nullopt;
                }
                return !*exists;
            });

        auto query = client.value()->Query(key);
        ASSERT_TRUE(query.has_value());
        bool has_local_disk = false;
        for (const auto& replica : query->replicas) {
            has_local_disk |= replica.is_local_disk_replica();
        }
        ASSERT_TRUE(has_local_disk);

        // Simulate the #3709 divergence: the SSD file is wiped physically while
        // master keeps the metadata.
        file_storage.storage_backend_->RemoveAll();
        auto exists = file_storage.Exists(key);
        ASSERT_TRUE(exists.has_value());
        ASSERT_FALSE(exists.value());
        // QueryResult is not assignable, so re-query into a fresh variable.
        auto query_after_wipe = client.value()->Query(key);
        ASSERT_TRUE(query_after_wipe.has_value());

        // Put the same key again: the dangling replica must be evicted and the
        // Put must really store new data.
        const auto valid_get_before_put =
            SerializedCounterValue("valid_get_nums_");
        const auto total_get_before_put =
            SerializedCounterValue("total_get_nums_");
        const auto mem_hit_before_put =
            SerializedCounterValue("mem_cache_hit_nums_");
        const auto file_hit_before_put =
            SerializedCounterValue("file_cache_hit_nums_");
        void* buf = allocator.allocate(512);
        ASSERT_NE(buf, nullptr);
        std::string updated(512, 'y');
        std::memcpy(buf, updated.data(), 512);
        std::vector<Slice> slices{Slice{buf, 512}};
        ReplicateConfig cfg;
        cfg.replica_num = 1;
        auto put = client.value()->Put(key, slices, cfg);
        ASSERT_TRUE(put.has_value())
            << "Put over a dangling replica failed: " << toString(put.error());
        allocator.deallocate(buf, 512);
        EXPECT_EQ(SerializedCounterValue("valid_get_nums_"),
                  valid_get_before_put);
        EXPECT_EQ(SerializedCounterValue("total_get_nums_"),
                  total_get_before_put);
        EXPECT_EQ(SerializedCounterValue("mem_cache_hit_nums_"),
                  mem_hit_before_put);
        EXPECT_EQ(SerializedCounterValue("file_cache_hit_nums_"),
                  file_hit_before_put);

        // The new data is readable through the normal Get path.
        void* read_buf = allocator.allocate(512);
        ASSERT_NE(read_buf, nullptr);
        std::vector<Slice> read_slices{Slice{read_buf, 512}};
        auto get = client.value()->Get(key, read_slices);
        ASSERT_TRUE(get.has_value())
            << "Get after self-heal failed: " << toString(get.error());
        EXPECT_EQ(std::memcmp(read_slices[0].ptr, updated.data(), 512), 0);
        allocator.deallocate(read_buf, 512);

        auto unmount = client.value()->UnmountSegment(seg_ptr, kSegSize);
        EXPECT_TRUE(unmount.has_value());
        std::free(seg_ptr);
    }
    void RunBatchPutHealWipeScenario(const std::string& data_path,
                                     const ReplicateConfig& cfg = {}) {
        std::filesystem::path master_root =
            std::filesystem::path(data_path) / "heal_master_batch";
        std::filesystem::create_directories(master_root);

        testing::InProcMaster master;
        auto master_config = InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_root_fs_dir(master_root.string())
                                 .build();
        ASSERT_TRUE(master.Start(master_config));

        std::string local_rpc_addr =
            "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto client =
            Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                           std::nullopt, master.master_address());
        ASSERT_TRUE(client.has_value());
        ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

        constexpr size_t kSegSize = 64 * 1024 * 1024;
        void* seg_ptr = allocate_buffer_allocator_memory(kSegSize);
        ASSERT_NE(seg_ptr, nullptr);
        ASSERT_TRUE(
            client.value()->MountSegment(seg_ptr, kSegSize, "tcp").has_value());
        SimpleAllocator allocator(16 * 1024 * 1024);
        ASSERT_TRUE(client.value()
                        ->RegisterLocalMemory(allocator.getBase(),
                                              16 * 1024 * 1024, "cpu:0", false,
                                              false)
                        .has_value());

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_backend_type = StorageBackendType::kFilePerKey;
        config.storage_filepath = data_path + "/heal_ssd_batch";
        config.local_buffer_size = 4 * 1024 * 1024;
        fs::create_directories(config.storage_filepath);
        FileStorage file_storage(config, client.value(), local_rpc_addr);
        ASSERT_TRUE(file_storage.storage_backend_->Init());
        {
            MutexLocker locker(&file_storage.offloading_mutex_);
            file_storage.enable_offloading_ = true;
        }

        // Offload two keys, then wipe the backing files to recreate the #3709
        // divergence on both.
        const std::vector<std::string> wiped_keys = {"heal_batch_a",
                                                     "heal_batch_b"};
        std::string original(512, 'x');
        std::unordered_map<std::string, std::vector<Slice>> batch_object;
        for (const auto& key : wiped_keys) {
            batch_object.emplace(
                key, std::vector<Slice>{Slice{original.data(), 512}});
        }
        auto offload_result = file_storage.storage_backend_->BatchOffload(
            batch_object,
            [&file_storage](const std::vector<std::string>& keys,
                            std::vector<StorageObjectMetadata>& metadatas) {
                for (auto& metadata : metadatas) {
                    metadata.transport_endpoint = file_storage.local_rpc_addr_;
                }
                auto result =
                    file_storage.client_->NotifyOffloadSuccess(keys, metadatas);
                return result ? ErrorCode::OK : result.error();
            });
        ASSERT_TRUE(offload_result.has_value());

        client.value()->SetLocalDiskProbe(
            [&file_storage](const std::string& k) -> std::optional<bool> {
                auto exists = file_storage.Exists(k);
                if (!exists) {
                    return std::nullopt;
                }
                return !*exists;
            });

        file_storage.storage_backend_->RemoveAll();
        auto exists = file_storage.Exists(wiped_keys[0]);
        ASSERT_TRUE(exists.has_value());
        ASSERT_FALSE(exists.value());

        // One batch with both wiped keys and a fresh key.
        const std::string fresh_key = "heal_batch_fresh";
        const std::string updated(512, 'y');
        std::vector<ObjectKey> keys = {fresh_key, wiped_keys[0], wiped_keys[1]};
        std::vector<std::vector<Slice>> batched_slices;
        std::vector<void*> buffers;
        for (size_t i = 0; i < keys.size(); ++i) {
            void* buf = allocator.allocate(512);
            ASSERT_NE(buf, nullptr);
            std::memcpy(buf, updated.data(), 512);
            buffers.push_back(buf);
            batched_slices.push_back({Slice{buf, 512}});
        }
        const auto valid_get_before_put =
            SerializedCounterValue("valid_get_nums_");
        const auto total_get_before_put =
            SerializedCounterValue("total_get_nums_");
        const auto mem_hit_before_put =
            SerializedCounterValue("mem_cache_hit_nums_");
        const auto file_hit_before_put =
            SerializedCounterValue("file_cache_hit_nums_");
        auto results = client.value()->BatchPut(keys, batched_slices, cfg);
        ASSERT_EQ(results.size(), keys.size());
        for (size_t i = 0; i < results.size(); ++i) {
            ASSERT_TRUE(results[i].has_value())
                << "BatchPut over a dangling replica failed for " << keys[i]
                << ": " << toString(results[i].error());
        }
        EXPECT_EQ(SerializedCounterValue("valid_get_nums_"),
                  valid_get_before_put);
        EXPECT_EQ(SerializedCounterValue("total_get_nums_"),
                  total_get_before_put);
        EXPECT_EQ(SerializedCounterValue("mem_cache_hit_nums_"),
                  mem_hit_before_put);
        EXPECT_EQ(SerializedCounterValue("file_cache_hit_nums_"),
                  file_hit_before_put);

        // Every key, healed or fresh, reads the new data back.
        for (const auto& key : keys) {
            void* read_buf = allocator.allocate(512);
            ASSERT_NE(read_buf, nullptr);
            std::vector<Slice> read_slices{Slice{read_buf, 512}};
            auto get = client.value()->Get(key, read_slices);
            ASSERT_TRUE(get.has_value())
                << "Get after batch self-heal failed for " << key << ": "
                << toString(get.error());
            EXPECT_EQ(std::memcmp(read_slices[0].ptr, updated.data(), 512), 0);
            allocator.deallocate(read_buf, 512);
        }
        for (void* buf : buffers) {
            allocator.deallocate(buf, 512);
        }

        auto unmount = client.value()->UnmountSegment(seg_ptr, kSegSize);
        EXPECT_TRUE(unmount.has_value());
        std::free(seg_ptr);
    }

    void RunFailedMetadataRescanRetryGate() {
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_root_fs_dir("")
                                     .build()));
        const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
        auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                      std::nullopt, master.master_address());
        ASSERT_TRUE(created);
        auto client = *created;
        ASSERT_TRUE(client->MountLocalDiskSegment(true));

        FileStorageConfig config = FileStorageConfig::FromEnvironment();
        config.storage_filepath = data_path + "/failed_rescan_gate";
        config.local_buffer_size = 1024 * 1024;
        config.enable_disk_watermark_eviction = false;
        fs::create_directories(config.storage_filepath);
        FileStorage storage(config, client, endpoint);
        BucketBackendConfig bucket_config;
        auto backend =
            std::make_shared<FailingScanBackend>(config, bucket_config);
        storage.storage_backend_ = backend;
        ASSERT_TRUE(backend->Init());
        {
            MutexLocker locker(&storage.offloading_mutex_);
            storage.enable_offloading_ = true;
        }
        storage.metadata_resync_pending_.store(true);

        auto join_rescan = [&storage] {
            if (storage.rescan_future_.valid()) storage.rescan_future_.wait();
        };
        for (int i = 0; i < 3; ++i) {
            ASSERT_TRUE(storage.Heartbeat(false));
            join_rescan();
        }
        EXPECT_EQ(backend->scan_calls.load(), 0)
            << "offload-only ticks must not restart failed metadata scans";

        ASSERT_TRUE(storage.Heartbeat(true));
        join_rescan();
        EXPECT_EQ(backend->scan_calls.load(), 1)
            << "the regular maintenance tick owns the retry";
        EXPECT_TRUE(storage.metadata_resync_pending_.load())
            << "a failed scan remains eligible for the next maintenance tick";

        ASSERT_TRUE(storage.Heartbeat(false));
        join_rescan();
        EXPECT_EQ(backend->scan_calls.load(), 1);
    }
};

TEST_F(FileStorageTest, SkippedOffloadAllDuplicatesReleaseSourceTasks) {
    RunSkippedOffloadScenario(2, false);
}

TEST_F(FileStorageTest, SkippedOffloadMixedBatchReleasesSourceTasks) {
    RunSkippedOffloadScenario(1, false);
}

TEST_F(FileStorageTest, SkippedOffloadFreshBatchKeepsSuccessNotifications) {
    RunSkippedOffloadScenario(0, false);
}

TEST_F(FileStorageTest, SkippedOffloadPartialFileWriteReleasesSourceTasks) {
    RunSkippedOffloadScenario(1, false, StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, SkippedOffloadAllFileWritesFailReleasesSourceTasks) {
    RunSkippedOffloadScenario(2, false, StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, SkippedOffloadWriteFailureReleasesAllSourceTasks) {
    RunSkippedOffloadScenario(1, true);
}

TEST_F(FileStorageTest, OffloadDoesNotLeaseTheObject) {
    RunOffloadLeaseScenario();
}

// A copy an async offload-on-evict master queued carries a token, which
// comes back with its landing; the landing frees the memory at once.
TEST_F(FileStorageTest, AnAsyncCopyCarriesItsTokenAndLandsFreed) {
    RunAsyncSourceScenario();
}

TEST_F(FileStorageTest, RestartRemovesOnlyUnpublishedColdWriteTokens) {
    RunColdJournalRestartScenario();
}

TEST_F(FileStorageTest, IsEnableOffloading) {
    std::unordered_map<std::string, std::string> all_object;
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FileStorage fileStorage1(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage1, keys, sizes, batch_data));
    auto enable_offloading_result1 =
        FileStorageIsEnableOffloading(fileStorage1);
    ASSERT_TRUE(enable_offloading_result1 && enable_offloading_result1.value());

    // bucket_keys_limit/bucket_size_limit moved to BucketBackendConfig.
    // With current semantics, backend prevents offloading once it would exceed
    // limits, so we validate IsEnableOffloading directly under tight limits.

    // Case 2: total_keys_limit < bucket_keys_limit => cannot offload
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    file_storage_config.total_keys_limit = 9;
    FileStorage fileStorage2(file_storage_config, nullptr, "localhost:9003");
    auto enable_offloading_result2 =
        FileStorageIsEnableOffloading(fileStorage2);
    ASSERT_TRUE(enable_offloading_result2 &&
                !enable_offloading_result2.value());

    // Case 3: total_size_limit < bucket_size_limit => cannot offload
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "969");
    file_storage_config.total_keys_limit = 10'000'000;
    file_storage_config.total_size_limit = 100;
    FileStorage fileStorage3(file_storage_config, nullptr, "localhost:9003");
    auto enable_offloading_result3 =
        FileStorageIsEnableOffloading(fileStorage3);
    ASSERT_TRUE(enable_offloading_result3 &&
                !enable_offloading_result3.value());
}

// Without MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE (unset, off, or invalid), the
// staging buffer keeps its base-page allocation, even when
// MC_STORE_USE_HUGEPAGE puts the rest of the store on HugeTLB pages.
TEST_F(FileStorageTest, StagingBufferKeepsBasePagesByDefault) {
    if (GlibcMayUseHugetlb()) {
        GTEST_SKIP() << "glibc may back malloc'd memory with hugepages";
    }
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    for (const char* store : {static_cast<const char*>(nullptr), "1"}) {
        ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", store);
        for (const char* staging :
             {static_cast<const char*>(nullptr), "0", "off", "not-a-bool"}) {
            ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE",
                                       staging);
            auto config = FileStorageConfig::FromEnvironment();
            config.storage_filepath = data_path;
            config.local_buffer_size = 4 * 1024 * 1024;
            FileStorage storage(config, nullptr, "localhost:9003");
            const VmaInfo vma = FindVma(StagingBufferBase(storage));
            EXPECT_TRUE(vma.mapped);
            EXPECT_FALSE(vma.hugetlb)
                << "MC_STORE_USE_HUGEPAGE=" << (store ? store : "<unset>")
                << " MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE="
                << (staging ? staging : "<unset>");
        }
    }
}

// With the opt-in, the whole staging buffer, rounded up to whole hugepages,
// is one HugeTLB mapping of MC_STORE_HUGEPAGE_SIZE pages, and a size that is
// not a multiple of the page size is logged with the bytes it wastes. The
// pages go back to the pool when FileStorage is destroyed.
TEST_F(FileStorageTest, StagingBufferUsesHugetlbWhenRequested) {
    constexpr size_t kPageSize = SZ_2MB;
    constexpr long kPages = 4;
    const long available = AvailableHugepages(kPageSize);
    if (available < kPages) {
        GTEST_SKIP() << "Needs " << kPages << " free 2MB hugepages, have "
                     << available
                     << " (/sys/kernel/mm/hugepages/hugepages-2048kB)";
    }
    ScopedEnv arena("MC_MMAP_ARENA_POOL_SIZE", nullptr);
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "true");
    auto config = FileStorageConfig::FromEnvironment();
    ASSERT_TRUE(config.staging_use_hugepage);
    config.storage_filepath = data_path;
    config.local_buffer_size = (kPages - 1) * kPageSize + 4096;
    const size_t usable = config.local_buffer_size;
    const size_t mapped = kPages * kPageSize;
    const long free_before = HugepagePoolCount(kPageSize, "free_hugepages");

    unsigned char* base = nullptr;
    {
        ScopedStderrCapture capture;
        FileStorage storage(config, nullptr, "localhost:9003");
        const std::string logs = capture.Take();
        base = static_cast<unsigned char*>(StagingBufferBase(storage));
        ASSERT_NE(base, nullptr);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(base) % kPageSize, 0u);
        for (const unsigned char* addr : {base, base + mapped - 1}) {
            const VmaInfo vma = FindVma(addr);
            EXPECT_TRUE(vma.hugetlb) << static_cast<const void*>(addr);
            EXPECT_EQ(vma.kernel_page_kib, kPageSize / 1024);
        }
        EXPECT_EQ(HugepagePoolCount(kPageSize, "free_hugepages"),
                  free_before - kPages);
        std::memset(base, 0x5a, usable);
        EXPECT_NE(logs.find(std::to_string(mapped) +
                            " bytes mapped in 4 HugeTLB pages of 2048 kB"),
                  std::string::npos)
            << logs;
        EXPECT_NE(logs.find("maps " + std::to_string(mapped) + " bytes, " +
                            std::to_string(usable) + " of them usable and " +
                            std::to_string(mapped - usable) + " wasted"),
                  std::string::npos)
            << logs;
    }
    EXPECT_FALSE(FindVma(base).hugetlb);
    EXPECT_EQ(HugepagePoolCount(kPageSize, "free_hugepages"), free_before);
}

// With a client, FileStorage::Init() registers the HugeTLB staging buffer
// (remote-accessible, as in client setup), and values read back from disk
// land in it.
TEST_F(FileStorageTest, StagingHugepageRegistersAndServesDiskReads) {
    constexpr size_t kPageSize = SZ_2MB;
    constexpr long kPages = 4;
    const long available = AvailableHugepages(kPageSize);
    if (available < kPages) {
        GTEST_SKIP() << "Needs " << kPages << " free 2MB hugepages, have "
                     << available
                     << " (/sys/kernel/mm/hugepages/hugepages-2048kB)";
    }
    ScopedEnv arena("MC_MMAP_ARENA_POOL_SIZE", nullptr);
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "1");
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(0)
                                 .set_root_fs_dir("")
                                 .build()));
    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(endpoint, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client);

    VmaInfo staging;
    RunOffsetBackendLocalReadScenario(/*use_uring=*/false, *client, endpoint,
                                      kPages * kPageSize, &staging);
    EXPECT_TRUE(staging.hugetlb);
    EXPECT_EQ(staging.kernel_page_kib, kPageSize / 1024);
}

// With the mmap arena enabled, the HugeTLB staging buffer is taken from the
// arena pool, which MC_STORE_USE_HUGEPAGE maps from HugeTLB pages too. The
// arena is set up once per process, so this runs in a new process.
TEST_F(FileStorageTest, StagingHugepageComesFromMmapArena) {
    constexpr size_t kPageSize = SZ_2MB;
    constexpr long kPages = 4;
    const long available = AvailableHugepages(kPageSize);
    if (available < kPages) {
        GTEST_SKIP() << "Needs " << kPages << " free 2MB hugepages, have "
                     << available
                     << " (/sys/kernel/mm/hugepages/hugepages-2048kB)";
    }
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ScopedEnv disable_arena("MC_DISABLE_MMAP_ARENA", nullptr);
    ScopedEnv arena("MC_MMAP_ARENA_POOL_SIZE", "8MB");
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "1");
    EXPECT_EXIT(
        {
            auto config = FileStorageConfig::FromEnvironment();
            config.storage_filepath = data_path;
            config.local_buffer_size = 2 * kPageSize;
            FileStorage storage(config, nullptr, "localhost:9003");
            const void* base = StagingBufferBase(storage);
            const VmaInfo vma = FindVma(base);
            std::fprintf(stderr, "staging arena=%d hugetlb=%d page_kib=%lu\n",
                         is_mmap_arena_allocation(base) ? 1 : 0,
                         vma.hugetlb ? 1 : 0, vma.kernel_page_kib);
            std::fflush(stderr);
            std::_Exit(0);
        },
        ::testing::ExitedWithCode(0),
        "staging arena=1 hugetlb=1 page_kib=2048");
}

// A HugeTLB request the pool cannot satisfy fails construction with an error
// naming the page size and count; it does not fall back to base pages.
TEST_F(FileStorageTest, StagingHugepageShortageFailsConstruction) {
    constexpr size_t kPageSize = SZ_2MB;
    const long available = AvailableHugepages(kPageSize);
    if (available < 0 ||
        HugepagePoolCount(kPageSize, "nr_overcommit_hugepages") != 0) {
        GTEST_SKIP() << "No fixed-size 2MB HugeTLB pool on this host";
    }
    ScopedEnv arena("MC_MMAP_ARENA_POOL_SIZE", nullptr);
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "1");
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = (available + 1) * kPageSize;

    try {
        FileStorage storage(config, nullptr, "localhost:9003");
        FAIL() << "FileStorage started without its HugeTLB staging buffer";
    } catch (const std::runtime_error& e) {
        const std::string message = e.what();
        EXPECT_NE(message.find("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE"),
                  std::string::npos)
            << message;
        EXPECT_NE(message.find("needs " + std::to_string(available + 1) +
                               " free pages in "
                               "/sys/kernel/mm/hugepages/hugepages-2048kB"),
                  std::string::npos)
            << message;
    }
}

// A non-positive staging size is reported as such, not as a hugepage
// shortage.
TEST_F(FileStorageTest, StagingHugepageRejectsNonPositiveSize) {
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "1");
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    for (const int64_t size : {int64_t{0}, int64_t{-1}}) {
        config.local_buffer_size = size;
        try {
            FileStorage storage(config, nullptr, "localhost:9003");
            ADD_FAILURE() << "FileStorage started with local_buffer_size="
                          << size;
        } catch (const std::invalid_argument& e) {
            const std::string message = e.what();
            EXPECT_NE(message.find("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES=" +
                                   std::to_string(size)),
                      std::string::npos)
                << message;
            EXPECT_EQ(message.find("free pages"), std::string::npos) << message;
        }
    }
}

// The opt-in reuses the MC_STORE_USE_HUGEPAGE configuration; without it the
// staging buffer keeps base pages and a warning says why.
TEST_F(FileStorageTest, StagingHugepageNeedsStoreHugepage) {
    if (GlibcMayUseHugetlb()) {
        GTEST_SKIP() << "glibc may back malloc'd memory with hugepages";
    }
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", nullptr);
    ScopedEnv staging_hugepage("MOONCAKE_OFFLOAD_STAGING_USE_HUGEPAGE", "1");
    auto config = FileStorageConfig::FromEnvironment();
    ASSERT_TRUE(config.staging_use_hugepage);
    config.storage_filepath = data_path;
    config.local_buffer_size = 4 * 1024 * 1024;

    VmaInfo vma;
    std::string logs;
    {
        ScopedStderrCapture capture;
        FileStorage storage(config, nullptr, "localhost:9003");
        logs = capture.Take();
        vma = FindVma(StagingBufferBase(storage));
    }
    EXPECT_TRUE(vma.mapped);
    EXPECT_FALSE(vma.hugetlb);
    EXPECT_NE(logs.find("MC_STORE_USE_HUGEPAGE is not set"), std::string::npos)
        << logs;
}

#if defined(USE_ASCEND_DIRECT) || defined(USE_UBSHMEM) || \
    !defined(USE_MEMFABRIC)
TEST_F(FileStorageTest, AscendStagingHugepagePolicyRespectsFabricMem) {
    const bool prev_fabric = globalConfig().ascend_use_fabric_mem;
    struct FabricGuard {
        bool prev;
        ~FabricGuard() { globalConfig().ascend_use_fabric_mem = prev; }
    } guard{prev_fabric};
    globalConfig().ascend_use_fabric_mem = false;

    EXPECT_FALSE(AlignedClientBufferAllocator::uses_protocol_allocator("tcp"));
    EXPECT_FALSE(AlignedClientBufferAllocator::uses_protocol_allocator("rdma"));
    EXPECT_FALSE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ascend"));
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ubshmem"));
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("sunrise_link"));

    globalConfig().ascend_use_fabric_mem = true;
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ascend"));
}

TEST_F(FileStorageTest, AscendStagingUsesHugetlbWhenNonFabric) {
    constexpr size_t kPageSize = SZ_2MB;
    constexpr long kPages = 2;
    const long available = AvailableHugepages(kPageSize);
    if (available < kPages) {
        GTEST_SKIP() << "Needs " << kPages << " free 2MB hugepages, have "
                     << available
                     << " (/sys/kernel/mm/hugepages/hugepages-2048kB)";
    }
    const bool prev_fabric = globalConfig().ascend_use_fabric_mem;
    struct FabricGuard {
        bool prev;
        ~FabricGuard() { globalConfig().ascend_use_fabric_mem = prev; }
    } guard{prev_fabric};
    globalConfig().ascend_use_fabric_mem = false;

    ScopedEnv arena("MC_MMAP_ARENA_POOL_SIZE", nullptr);
    ScopedEnv store_hugepage("MC_STORE_USE_HUGEPAGE", "1");
    ScopedEnv page_size("MC_STORE_HUGEPAGE_SIZE", "2MB");

    auto allocator = AlignedClientBufferAllocator::create(
        kPages * kPageSize, "ascend", /*use_hugepage=*/true);
    ASSERT_NE(allocator, nullptr);
    const VmaInfo vma = FindVma(allocator->getBase());
    EXPECT_TRUE(vma.hugetlb);
    EXPECT_EQ(vma.kernel_page_kib, kPageSize / 1024);
}
#else
TEST_F(FileStorageTest, AscendStagingHugepagePolicyRespectsMemFabricMode) {
    ScopedEnv mf_store_proto("MF_STORE_PROTOCOL", nullptr);
    ScopedEnv mf_proto("MF_PROTOCOL", nullptr);

    EXPECT_FALSE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ascend"));
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ubshmem"));
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("sunrise_link"));

    ScopedEnv sdma_proto("MF_STORE_PROTOCOL", "device_sdma");
    EXPECT_TRUE(
        AlignedClientBufferAllocator::uses_protocol_allocator("ascend"));
}
#endif

TEST_F(FileStorageTest, DirectIOMemoryPolicyFollowsEnvAndUringSupport) {
    auto uring_supported = [] { return true; };
    auto uring_unsupported = [] { return false; };

    // Baseline: neither aligned direct write nor io_uring is enabled.
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          nullptr);
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", nullptr);
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", nullptr);
        const auto config = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(FileStorage::NeedsDirectIOMemory(config, uring_supported));
        EXPECT_FALSE(
            FileStorage::NeedsDirectIOMemory(config, uring_unsupported));
    }

    // Bucket aligned direct write requests direct-IO-pinnable memory even
    // without io_uring support, while non-aligned values or non-bucket
    // backends do not.
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          "bucket_storage_backend");
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE",
                               "aligned");
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", "false");
        const auto config = FileStorageConfig::FromEnvironment();
        EXPECT_TRUE(
            FileStorage::NeedsDirectIOMemory(config, uring_unsupported));
    }
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          "bucket_storage_backend");
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "0");
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", "false");
        const auto config = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(FileStorage::NeedsDirectIOMemory(config, uring_supported));
    }
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          "file_per_key_storage_backend");
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE",
                               "aligned");
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", "false");
        const auto config = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(FileStorage::NeedsDirectIOMemory(config, uring_supported));
    }

    // MOONCAKE_OFFLOAD_USE_URING=true only triggers direct-IO memory when
    // USE_URING is compiled in AND the kernel supports io_uring.
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          "bucket_storage_backend");
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", nullptr);
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", "true");
        const auto config = FileStorageConfig::FromEnvironment();
        ASSERT_TRUE(config.use_uring);
        EXPECT_FALSE(
            FileStorage::NeedsDirectIOMemory(config, uring_unsupported));
#ifdef USE_URING
        EXPECT_TRUE(FileStorage::NeedsDirectIOMemory(config, uring_supported));
#else
        EXPECT_FALSE(FileStorage::NeedsDirectIOMemory(config, uring_supported));
#endif
    }

    // When io_uring falls back to POSIX on an unsupported kernel, bucket
    // aligned direct writes still require direct-IO-pinnable memory.
    {
        ScopedEnv backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                          "bucket_storage_backend");
        ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE",
                               "aligned");
        ScopedEnv use_uring("MOONCAKE_OFFLOAD_USE_URING", "true");
        const auto config = FileStorageConfig::FromEnvironment();
        ASSERT_TRUE(config.use_uring);
        EXPECT_TRUE(
            FileStorage::NeedsDirectIOMemory(config, uring_unsupported));
    }
}

#ifdef USE_URING
TEST_F(FileStorageTest, UringUnavailableFallsBackToPosixBucket) {
    RunUringFallbackScenario(StorageBackendType::kBucket);
}

TEST_F(FileStorageTest, UringUnavailableFallsBackToPosixFilePerKey) {
    RunUringFallbackScenario(StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, UringUnavailableFallsBackToPosixOffsetAllocator) {
    RunUringFallbackScenario(StorageBackendType::kOffsetAllocator);
}

// Pages this process has pinned, in KiB (VmPin).
static long PinnedKib() {
    std::ifstream status("/proc/self/status");
    std::string line;
    while (std::getline(status, line)) {
        if (line.rfind("VmPin:", 0) == 0) return std::stol(line.substr(6));
    }
    return -1;
}

// With io_uring, FileStorage pins its staging buffer as the fixed buffer. The
// destructor must unpin it before the buffer is freed.
TEST_F(FileStorageTest, UringStagingBufferUnpinnedOnDestruction) {
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.use_uring = true;
    const long pinned_before = PinnedKib();
    long pinned_alive = -1;
    {
        FileStorage file_storage(file_storage_config, nullptr,
                                 "localhost:9003");
        pinned_alive = PinnedKib();
    }
    if (pinned_alive <= pinned_before) {
        GTEST_SKIP() << "io_uring did not pin the staging buffer here "
                        "(no buffer clone support or RLIMIT_MEMLOCK too small)";
    }
    EXPECT_LE(PinnedKib(), pinned_before);
}

TEST_F(FileStorageTest, OffsetBackendLocalReadsWithUring) {
    RunOffsetBackendLocalReadScenario(/*use_uring=*/true);
}
#endif

TEST_F(FileStorageTest, OffsetBackendLocalReads) {
    RunOffsetBackendLocalReadScenario(/*use_uring=*/false);
}

TEST_F(FileStorageTest, DistributedBackendSelectsControlPlaneFromStorageMode) {
    SetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "distributed_storage_backend");
    SetEnv("MOONCAKE_DISTRIBUTED_ROOT_DIR", data_path + "/distributed");

    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = 4 * 1024 * 1024;
    EXPECT_FALSE(config.enable_dfs);

    SetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE", "posix");
    {
        FileStorage file_storage(config, nullptr, "localhost:9003");
        EXPECT_TRUE(FileStorageUsesDfsControlPlane(file_storage));
    }

#ifdef HAVE_OSS_ADAPTER
    SetEnv("MOONCAKE_DISTRIBUTED_FS_TYPE", "oss");
    FileStorage file_storage(config, nullptr, "localhost:9003");
    EXPECT_FALSE(FileStorageUsesDfsControlPlane(file_storage));

    auto enable_offloading = FileStorageIsEnableOffloading(file_storage);
    ASSERT_TRUE(enable_offloading);
    EXPECT_TRUE(*enable_offloading);
#endif

    SetEnv("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
    {
        FileStorage file_storage(config, nullptr, "localhost:9003");
        EXPECT_TRUE(FileStorageUsesDfsControlPlane(file_storage));
    }
}

TEST_F(FileStorageTest, BatchGetUsesPinnedArenaAndFallsBackWhenFull) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));

    size_t payload_size = 0;
    for (const auto size : sizes) {
        payload_size += static_cast<size_t>(size);
    }
    const size_t arena_size = payload_size * 3 / 2;
    std::vector<char> restore_arena(arena_size + 4096);
    const auto arena_begin =
        (reinterpret_cast<uintptr_t>(restore_arena.data()) + 4095) & ~4095ULL;
    SetPinnedRestoreArena(fileStorage, reinterpret_cast<void*>(arena_begin),
                          arena_size);

    auto pinned_result = fileStorage.BatchGetLocal(keys, sizes);
    ASSERT_TRUE(pinned_result);
    EXPECT_TRUE(pinned_result->from_pinned_arena);
    ASSERT_EQ(pinned_result->pointers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_GE(pinned_result->pointers[i], arena_begin);
        EXPECT_LT(pinned_result->pointers[i], arena_begin + arena_size);
        EXPECT_EQ(
            std::string(reinterpret_cast<char*>(pinned_result->pointers[i]),
                        sizes[i]),
            batch_data.at(keys[i]));
    }

    auto fallback_result = fileStorage.BatchGetLocal(keys, sizes);
    ASSERT_TRUE(fallback_result);
    EXPECT_FALSE(fallback_result->from_pinned_arena);
    ASSERT_EQ(fallback_result->pointers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_TRUE(fallback_result->pointers[i] < arena_begin ||
                    fallback_result->pointers[i] >= arena_begin + arena_size);
        EXPECT_EQ(
            std::string(reinterpret_cast<char*>(fallback_result->pointers[i]),
                        sizes[i]),
            batch_data.at(keys[i]));
    }

    // Releasing pinned_result frees the pinned arena, but prefer_pinned=false
    // must still allocate from client_buffer_allocator_.
    *pinned_result = {};
    auto unpinned_result =
        fileStorage.BatchGetLocal(keys, sizes, /*prefer_pinned=*/false);
    ASSERT_TRUE(unpinned_result);
    EXPECT_FALSE(unpinned_result->from_pinned_arena);
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_TRUE(unpinned_result->pointers[i] < arena_begin ||
                    unpinned_result->pointers[i] >= arena_begin + arena_size);
    }
}

TEST_F(FileStorageTest, AllocateBatchAvoidsDirectIoPaddingForPosixReads) {
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 64 * 1024;
    file_storage_config.use_uring = false;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    for (size_t i = 0; i < 16; ++i) {
        keys.emplace_back("key" + std::to_string(i));
        sizes.emplace_back(4 * 1024);
    }

    auto allocate_result = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_result)
        << "POSIX reads should not reserve O_DIRECT padding";
    EXPECT_EQ(allocate_result.value()->total_size,
              file_storage_config.local_buffer_size);
    ASSERT_EQ(allocate_result.value()->handles.size(), keys.size());
    for (const auto& handle : allocate_result.value()->handles) {
        EXPECT_EQ(handle.size(), 4 * 1024);
    }
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_bucket_keys_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.scanmeta_iterator_keys_limit = 969;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    for (size_t i = 35; i < 40; ++i) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 4);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_deduplicates_carryover) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    offloading_objects.emplace("duplicate", 1);

    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_TRUE(buckets_keys.empty());
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 1);

    for (size_t i = 0; i < 9; ++i) {
        offloading_objects.emplace("new" + std::to_string(i), 1);
    }
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));

    ASSERT_EQ(buckets_keys.size(), 1);
    ASSERT_EQ(buckets_keys.front().size(), 10);
    std::unordered_set<std::string> unique_keys(buckets_keys.front().begin(),
                                                buckets_keys.front().end());
    EXPECT_EQ(unique_keys.size(), 10);
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_flushes_replayed_tail) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    offloading_objects.emplace("tail-0", 1);
    offloading_objects.emplace("tail-1", 1);

    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_TRUE(buckets_keys.empty());
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 2);

    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 1);
    EXPECT_EQ(buckets_keys.front().size(), 2);
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_bucket_size_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    for (size_t i = 35; i < 40; ++i) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    ASSERT_EQ(buckets_keys.size(), 4);
    for (const auto& bucket_keys : buckets_keys) {
        ASSERT_EQ(bucket_keys.size(), 10);
    }
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

TEST_F(FileStorageTest,
       GroupOffloadingKeysByBucket_bucket_size_limit_and_bucket_keys_limit) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 500; i++) {
        offloading_objects.emplace("test" + std::to_string(i), i);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "9");
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "496");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    for (size_t i = 0; i < buckets_keys.size(); i++) {
        auto bucket_keys = buckets_keys.at(i);
        ASSERT_TRUE(bucket_keys.size() <= 9);
        size_t total_size = 0;
        std::string keys;
        for (const auto& bucket_key : bucket_keys) {
            total_size += offloading_objects.at(bucket_key);
            keys += bucket_key + ",";
        }
        ASSERT_TRUE(total_size <= 496);
    }
}

TEST_F(FileStorageTest,
       GroupOffloadingKeysByBucket_ungrouped_offloading_objects) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 1; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    offloading_objects.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
    for (size_t i = 0; i < 7; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys));
}

TEST_F(FileStorageTest, EmptyHeartbeatFlushesDeferredTail) {
    RunDeferredHeartbeatTailScenario();
}

TEST_F(FileStorageTest, ParallelEmptyHeartbeatFlushesDeferredTail) {
    RunDeferredHeartbeatTailScenario(4);
}

TEST_F(FileStorageTest, OrderedBucketsPackPutsInOrderAcrossHeartbeats) {
    RunOrderedBucketsScenario(/*ordered=*/true);
}

TEST_F(FileStorageTest, UnorderedBucketsFollowDeliveryOrder) {
    RunOrderedBucketsScenario(/*ordered=*/false);
}

TEST_F(FileStorageTest, OffloadObjects_capacity_limit_releases_deferred_tasks) {
    RunDeferredOffloadFailureScenario(true);
}

TEST_F(FileStorageTest, OffloadObjects_write_failure_preserves_deferred_tasks) {
    RunDeferredOffloadFailureScenario(false);
}

// Regression (upstream #3006): keys deferred to the ungrouped pool must be
// reported to the caller so their offload tasks can be carried across the
// deferral. Before this, deferred keys were NACKed on deferral and then
// silently dropped on re-emission (no task) — never written to SSD.
TEST_F(FileStorageTest, GroupOffloadingKeysByBucket_reports_deferred_keys) {
    std::unordered_map<std::string, int64_t> offloading_objects;
    for (size_t i = 0; i < 35; i++) {
        offloading_objects.emplace("test" + std::to_string(i), 1);
    }
    std::vector<std::vector<std::string>> buckets_keys;
    std::vector<std::string> deferred_keys;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    // 35 keys / limit 10: 3 full buckets, the 5-key tail is deferred.
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 3);
    ASSERT_EQ(deferred_keys.size(), 5);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);
    // Deferred keys are exactly the keys in no bucket.
    std::unordered_set<std::string> bucketed;
    for (const auto& bucket : buckets_keys) {
        bucketed.insert(bucket.begin(), bucket.end());
    }
    for (const auto& key : deferred_keys) {
        EXPECT_EQ(bucketed.count(key), 0u) << key;
        EXPECT_EQ(offloading_objects.count(key), 1u) << key;
    }

    // Empty input: the grouping loop never runs, so the pool is untouched —
    // nothing is emitted, nothing re-reported. The caller must therefore
    // RETAIN its carried tasks rather than rebuild from deferred_keys alone.
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, {}, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 0);
    ASSERT_EQ(deferred_keys.size(), 0);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 5);

    // Input too small to fill the bucket: pool + new input are all
    // RE-deferred, and all must be RE-reported.
    offloading_objects.clear();
    for (size_t i = 100; i < 102; i++) {
        offloading_objects.emplace("late" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 0);
    ASSERT_EQ(deferred_keys.size(), 7);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 7);

    // Enough new input to fill one exact bucket: pool + new input are
    // emitted; the pool empties and nothing is deferred.
    offloading_objects.clear();
    for (size_t i = 200; i < 203; i++) {
        offloading_objects.emplace("fill" + std::to_string(i), 1);
    }
    buckets_keys.clear();
    deferred_keys.clear();
    ASSERT_TRUE(FileStorageGroupOffloadingKeysByBucket(
        fileStorage, offloading_objects, buckets_keys, &deferred_keys));
    ASSERT_EQ(buckets_keys.size(), 1);
    ASSERT_EQ(buckets_keys[0].size(), 10);
    ASSERT_EQ(deferred_keys.size(), 0);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 0);
}

// Regression (upstream #3006): the NACK sweep must exempt deferred keys —
// carrying their tasks to the next cycle — while still NACKing keys the
// backend deliberately skipped.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_carries_deferred_not_nacked) {
    auto make_task = [](const std::string& key) {
        return OffloadTaskItem{.tenant_id = "default", .key = key, .size = 1};
    };
    std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"bucketed", make_task("bucketed")},
        {"deferred", make_task("deferred")},
        {"skipped_a", make_task("skipped_a")},
        {"skipped_b", make_task("skipped_b")},
    };
    // "pooled_waiting" was carried from an earlier cycle; this cycle the
    // backend neither emitted nor re-reported it (empty effective input
    // leaves the pool untouched), so it must be RETAINED, not NACKed.
    task_by_storage_key.emplace("pooled_waiting", make_task("pooled_waiting"));
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"pooled_waiting", make_task("pooled_waiting")}};
    const std::unordered_set<std::string> all_bucket_keys{"bucketed"};
    const std::vector<std::string> deferred_keys{"deferred"};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(task_by_storage_key, all_bucket_keys,
                                        deferred_keys, previously_carried, {},
                                        failed_tasks, carried_tasks);

    // The deferred key is carried with its original task; the un-emitted
    // previously carried key is retained. Neither is NACKed.
    ASSERT_EQ(carried_tasks.size(), 2u);
    ASSERT_EQ(carried_tasks.count("deferred"), 1u);
    ASSERT_EQ(carried_tasks.count("pooled_waiting"), 1u);
    EXPECT_EQ(carried_tasks.at("deferred").key, "deferred");
    for (const auto& task : failed_tasks) {
        EXPECT_NE(task.key, "deferred");
        EXPECT_NE(task.key, "pooled_waiting");
        EXPECT_NE(task.key, "bucketed");
    }
    // Deliberately skipped keys are still NACKed.
    ASSERT_EQ(failed_tasks.size(), 2u);
}

// Regression (review follow-up on the re-drain collision path): a carried key
// re-drained this cycle and then skipped outright by the backend — re-PUT at a
// size over bucket_size_limit, which GroupOffloadingKeysByBucket drops without
// bucketing OR deferring — must NACK the FRESH task and must not retain the
// stale one. Retention here would be doubly wrong: the stale task is stranded
// forever (its pooled copy was dropped on collision, so the pool can never
// re-emit it) and its presence in carried_tasks suppresses the fresh task's
// NACK, losing the task and leaking its source-replica refcount.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_redrained_then_skipped) {
    OffloadTaskItem stale{.tenant_id = "default", .key = "x", .size = 1};
    OffloadTaskItem fresh{.tenant_id = "default", .key = "x", .size = 5};
    // The carry merge already resolved the collision: the fresh task won the
    // task map, the pooled copy was removed, and "x" was recorded as
    // re-drained.
    const std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"x", fresh}};
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"x", stale}};
    const std::unordered_set<std::string> redrained_carried_keys{"x"};
    // Over the size limit: neither bucketed nor deferred.
    const std::unordered_set<std::string> all_bucket_keys{};
    const std::vector<std::string> deferred_keys{};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(
        task_by_storage_key, all_bucket_keys, deferred_keys, previously_carried,
        redrained_carried_keys, failed_tasks, carried_tasks);

    EXPECT_TRUE(carried_tasks.empty())
        << "a re-drained key has no pooled copy left to wait for; retaining "
           "the stale task strands it and suppresses the fresh NACK";
    ASSERT_EQ(failed_tasks.size(), 1u);
    EXPECT_EQ(failed_tasks[0].key, "x");
    EXPECT_EQ(failed_tasks[0].size, 5)
        << "the fresh task must be the one NACKed";
}

// The exclusion must be keyed on "re-drained this cycle", NOT on "present in
// task_by_storage_key": the carry merge inserts every non-collision carried
// task into that map, so testing membership there would void retention for
// every carried key and re-introduce the task-less drop this PR fixes. This
// pins the distinction — same shape as above but WITHOUT the collision.
TEST_F(FileStorageTest, PartitionUnbucketedTasks_merged_carry_still_retained) {
    OffloadTaskItem carried{.tenant_id = "default", .key = "y", .size = 1};
    // Post-merge state for a non-collision carried key: it IS in
    // task_by_storage_key, but it was not re-drained.
    const std::unordered_map<std::string, OffloadTaskItem> task_by_storage_key{
        {"y", carried}};
    const std::unordered_map<std::string, OffloadTaskItem> previously_carried{
        {"y", carried}};
    const std::unordered_set<std::string> all_bucket_keys{};
    const std::vector<std::string> deferred_keys{};

    std::vector<OffloadTaskItem> failed_tasks;
    std::unordered_map<std::string, OffloadTaskItem> carried_tasks;
    FileStoragePartitionUnbucketedTasks(task_by_storage_key, all_bucket_keys,
                                        deferred_keys, previously_carried, {},
                                        failed_tasks, carried_tasks);

    ASSERT_EQ(carried_tasks.size(), 1u);
    EXPECT_EQ(carried_tasks.count("y"), 1u);
    EXPECT_TRUE(failed_tasks.empty())
        << "the pool still holds this key; NACKing it re-introduces #3006";
}

// Regression (upstream #3006, integration): drive the deferral carry through
// OffloadObjects itself. A cycle in which every key defers emits no bucket,
// so nothing touches the master client — which makes the integrated path
// (carry merge, deferral report plumbing, partition, carry assignment)
// testable without a client. Phases 3 and 4 exercise re-drained keys: their
// pooled copies are removed and the fresh tasks and sizes are re-deferred.
TEST_F(FileStorageTest, OffloadObjects_deferred_tail_tasks_carried) {
    auto make_task = [](const std::string& key) {
        return OffloadTaskItem{.tenant_id = "default", .key = key, .size = 1};
    };
    auto carried_user_keys =
        [](const std::unordered_map<std::string, OffloadTaskItem>& carry) {
            std::unordered_set<std::string> keys;
            for (const auto& [_, task] : carry) keys.insert(task.key);
            return keys;
        };

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "10");
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    // Phase 1: two tasks, far below bucket capacity -> the whole drain is
    // the tail: no bucket emitted, both tasks carried, none NACKed (no
    // client call happens -- client_ is null, so reaching it would crash).
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage,
                                          {make_task("d1"), make_task("d2")}));
    auto carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 2u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 2);

    // Phase 2: one more task; pool + new input still cannot fill a bucket,
    // so all three are re-deferred and re-carried.
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {make_task("d3")}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2", "d3"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);

    // Phase 3: re-drain a carried key. The fresh entry replaces its pooled
    // copy and is grouped with the other carried keys. All are re-deferred,
    // so every task survives without a NACK.
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {make_task("d1")}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    EXPECT_EQ(carried_user_keys(carry),
              (std::unordered_set<std::string>{"d1", "d2", "d3"}));
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);

    // Phase 4 (re-drain collision semantics): a carried key re-PUT with a
    // DIFFERENT size while deferred. The fresh drain must win entirely —
    // pooled copy (stale size) removed, fresh task carried — rather than
    // the fresh task winning the task map while the stale size wins the
    // packing accounting.
    OffloadTaskItem d2_fresh{.tenant_id = "default", .key = "d2", .size = 2};
    ASSERT_TRUE(FileStorageOffloadObjects(fileStorage, {d2_fresh}));
    carry = GetDeferredTaskByStorageKey(fileStorage);
    ASSERT_EQ(carry.size(), 3u);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(fileStorage), 3);
    for (const auto& [_, task] : carry) {
        if (task.key == "d2") {
            EXPECT_EQ(task.size, 2) << "fresh drained task must supersede "
                                       "the stale carried/pooled copy";
        }
    }

    // The remaining collision corner — a re-drained key the backend then skips
    // outright (re-PUT over bucket_size_limit) — cannot be driven here: by
    // construction it produces a NACK, and the NACK path dereferences the null
    // client_ this fixture relies on. It is covered at unit level by
    // PartitionUnbucketedTasks_redrained_then_skipped.
}

TEST_F(FileStorageTest, BucketEvictionRpcProtectsOnlyTheLeasedBucket) {
    ScopedEnv quota("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE", "1000000000");
    ScopedEnv policy("MOONCAKE_OFFLOAD_BUCKET_EVICTION_POLICY", "fifo");
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_default_kv_lease_ttl(60 * 1000)
                                 .set_root_fs_dir("")
                                 .build()));
    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto created = Client::Create(endpoint, master.metadata_url(), "tcp",
                                  std::nullopt, master.master_address());
    ASSERT_TRUE(created);
    auto client = *created;
    ASSERT_TRUE(client->MountLocalDiskSegment(true));

    auto config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path;
    config.local_buffer_size = 4 * 1024 * 1024;
    // Both buckets must be candidates to reach the 100-byte low watermark.
    config.enable_disk_watermark_eviction = true;
    config.disk_eviction_high_watermark_ratio = 1e-6;
    config.disk_eviction_low_watermark_ratio = 1e-7;
    FileStorage storage(config, client, endpoint);
    auto backend = GetBackend(storage);
    ASSERT_TRUE(backend->Init());
    auto notify = [&](const auto& keys, auto& metadata) {
        for (auto& item : metadata) item.transport_endpoint = endpoint;
        auto result = client->NotifyOffloadSuccess(keys, metadata);
        return result ? ErrorCode::OK : result.error();
    };
    char data[512]{};
    const std::vector<Slice> value{{data, sizeof(data)}};
    ASSERT_TRUE(
        backend->BatchOffload({{"hot", value}, {"sibling", value}}, notify));
    ASSERT_TRUE(backend->BatchOffload({{"cold", value}}, notify));

    // Lease only one key. ProbeKey checks registration without leasing cold.
    ASSERT_TRUE(client->ProbeKey("cold").value_or(false));
    auto hits = client->BatchIsExist({"hot"});
    ASSERT_EQ(hits.size(), 1u);
    ASSERT_TRUE(hits[0].value_or(false));
    ASSERT_TRUE(FileStorageHeartbeat(storage));

    for (const auto* key : {"hot", "sibling"}) {
        EXPECT_TRUE(backend->IsExist(key).value_or(false)) << key;
        EXPECT_TRUE(client->ProbeKey(key).value_or(false)) << key;
    }
    EXPECT_FALSE(backend->IsExist("cold").value_or(true));
    EXPECT_FALSE(client->ProbeKey("cold").value_or(true));
}

TEST_F(FileStorageTest, HeartbeatRunsDiskWatermarkEvictionWithoutOffloadWork) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "heartbeat_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    auto mount_result = client.value()->MountLocalDiskSegment(true);
    ASSERT_TRUE(mount_result.has_value())
        << "MountLocalDiskSegment failed: " << toString(mount_result.error());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/heartbeat_watermark";
    config.local_buffer_size = 4 * 1024 * 1024;
    config.disk_eviction_high_watermark_ratio = 1e-12;
    config.disk_eviction_low_watermark_ratio = 0.5e-12;
    fs::create_directories(config.storage_filepath);

    FileStorage file_storage(config, client.value(), local_rpc_addr);

    std::unordered_map<std::string, std::vector<Slice>> batch_object;
    std::vector<std::unique_ptr<char[]>> buffers;
    std::vector<std::string> expected_keys = {
        "heartbeat_key_1", "heartbeat_key_2", "heartbeat_key_3"};
    for (size_t i = 0; i < expected_keys.size(); ++i) {
        auto buffer = std::make_unique<char[]>(512);
        std::memset(buffer.get(), static_cast<int>('a' + i), 512);
        batch_object.emplace(expected_keys[i],
                             std::vector<Slice>{Slice{buffer.get(), 512}});
        buffers.push_back(std::move(buffer));
    }

    AssertHeartbeatEvictsAllKeys(file_storage, expected_keys, batch_object);
}

// A drain deregisters the disk tier; the heartbeat re-mounts the segment
// whenever the master answers SEGMENT_NOT_FOUND. These pin the interleavings
// where the two overlap: the drain must win in every schedule.

TEST_F(FileStorageTest, HeartbeatAfterDrainDoesNotRemount) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "drain_hb_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/drain_hb";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    ASSERT_TRUE(file_storage.DrainLocalDiskSegment(0).has_value());

    // A tick after the drain is a no-op: it must not take the
    // SEGMENT_NOT_FOUND recovery branch and re-mount the segment.
    ASSERT_TRUE(FileStorageHeartbeat(file_storage).has_value());

    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

TEST_F(FileStorageTest, DrainSurvivesParkedHeartbeatTick) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "drain_race_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/drain_race";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    // A tick that passed its entry draining_ check is parked on
    // offloading_mutex_ while the drain runs (see the fixture helper). It
    // must not resume into the SEGMENT_NOT_FOUND recovery branch and
    // re-mount the segment the drain deregistered.
    auto drain_result = DrainWhileHeartbeatTickParked(file_storage);
    ASSERT_TRUE(drain_result.has_value());

    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

TEST_F(FileStorageTest, DrainWaitsForOffloadPassInProgress) {
    RunDrainDuringOffloadPass();
}

TEST_F(FileStorageTest, DrainStopsManagedOffloadPassAfterCurrentObject) {
    RunDrainDuringOffloadPass(true);
}

TEST_F(FileStorageTest, NotifyEvictedDiskReplicasUsesTenantScopedKeys) {
    std::filesystem::path master_root =
        std::filesystem::path(data_path) / "tenant_notify_master";
    std::filesystem::create_directories(master_root);

    testing::InProcMaster master;
    auto master_config = InProcMasterConfigBuilder()
                             .set_enable_offload(true)
                             .set_root_fs_dir(master_root.string())
                             .build();
    ASSERT_TRUE(master.Start(master_config));

    std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    auto mount_result = client.value()->MountLocalDiskSegment(true);
    ASSERT_TRUE(mount_result.has_value())
        << "MountLocalDiskSegment failed: " << toString(mount_result.error());

    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kFilePerKey;
    config.storage_filepath = data_path + "/tenant_notify";
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);

    const std::string key = "shared_key";
    std::vector<OffloadTaskItem> tasks = {
        {.tenant_id = "tenant_a", .key = key, .size = 128},
        {.tenant_id = "tenant_b", .key = key, .size = 128},
    };
    std::vector<StorageObjectMetadata> metadatas;
    metadatas.reserve(tasks.size());
    for (const auto& task : tasks) {
        metadatas.push_back(StorageObjectMetadata{
            .bucket_id = 0,
            .offset = 0,
            .key_size = static_cast<int64_t>(task.key.size()),
            .data_size = task.size,
            .transport_endpoint = local_rpc_addr,
        });
    }
    ASSERT_TRUE(client.value()->NotifyOffloadSuccess(tasks, metadatas));

    for (const auto& task : tasks) {
        auto before = client.value()->BatchQuery({key}, task.tenant_id);
        ASSERT_EQ(before.size(), 1);
        ASSERT_TRUE(before[0].has_value());
        bool has_local_disk_replica = false;
        for (const auto& replica : before[0]->replicas) {
            has_local_disk_replica |= replica.is_local_disk_replica();
        }
        ASSERT_TRUE(has_local_disk_replica);
    }

    auto notify_result = FileStorageNotifyEvictedDiskReplicas(
        file_storage, {TenantId("tenant_a").MakeScopedKey(key),
                       TenantId("tenant_b").MakeScopedKey(key)});
    ASSERT_TRUE(notify_result.has_value());

    for (const auto& task : tasks) {
        auto after = client.value()->BatchQuery({key}, task.tenant_id);
        ASSERT_EQ(after.size(), 1);
        ASSERT_FALSE(after[0].has_value());
        EXPECT_EQ(after[0].error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

// Regression test for issue #2827: under concurrent/repeat offload of the same
// keys, the bucket backend rejects a whole bucket atomically with
// OBJECT_ALREADY_EXISTS (see BucketStorageBackend duplicate-key tests). That
// error must be treated as a per-bucket soft failure so OffloadObjects reports
// the keys back to the master and continues, rather than aborting the whole
// offload cycle and leaving master/SSD metadata inconsistent (which surfaced as
// spurious INVALID_KEY on the read path). It stays alongside INVALID_READ,
// while genuinely fatal errors (e.g. KEYS_ULTRA_LIMIT, INTERNAL_ERROR) do not.
TEST_F(FileStorageTest, DuplicateOffloadErrorIsPerBucketSoftError) {
    EXPECT_TRUE(
        CallIsPerBucketSoftOffloadError(ErrorCode::OBJECT_ALREADY_EXISTS));
    EXPECT_TRUE(CallIsPerBucketSoftOffloadError(ErrorCode::INVALID_READ));

    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::KEYS_ULTRA_LIMIT));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::INTERNAL_ERROR));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::INVALID_KEY));
    EXPECT_FALSE(CallIsPerBucketSoftOffloadError(ErrorCode::OK));
}

TEST_F(FileStorageTest, BatchLoad_WithStorageBackendAdaptor) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_backend_type = StorageBackendType::kFilePerKey;
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    FilePerKeyConfig file_per_key_config;
    file_per_key_config.fsdir = "FileStorageTestDir";

    auto total_path = fs::path(data_path) / file_per_key_config.fsdir;
    fs::create_directories(total_path);

    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    auto offload_res =
        FileStorageBatchOffload(fileStorage, keys, sizes, batch_data);
    ASSERT_TRUE(offload_res) << "FileStorageBatchOffload failed";

    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res) << "FileStorageAllocateBatch failed";

    auto batch = std::move(allocate_res.value());

    auto load_res = FileStorageBatchLoad(fileStorage, batch->slices);
    ASSERT_TRUE(load_res) << "FileStorageBatchLoad failed";

    for (const auto& it : batch->slices) {
        const std::string& key = it.first;
        const Slice& slice = it.second;
        std::string data(static_cast<char*>(slice.ptr), slice.size);

        auto found = batch_data.find(key);
        ASSERT_TRUE(found != batch_data.end())
            << "key not found in batch_data: " << key;
        EXPECT_EQ(data, found->second);
    }
}

TEST_F(FileStorageTest, BatchLoadRecordsSsdMetrics) {
    // Setup: write data to storage backend via BatchOffloadUtil
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    // Create FileStorage WITH SsdMetric
    SsdMetric ssd_metric;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003",
                            &ssd_metric);

    // Write test data to disk
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    // Allocate buffers and call BatchLoad (read path)
    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res);

    auto load_result =
        FileStorageBatchLoad(fileStorage, allocate_res.value()->slices);
    ASSERT_TRUE(load_result);

    // Verify SSD read metrics were recorded
    EXPECT_EQ(ssd_metric.ssd_read_ops.value(),
              static_cast<int64_t>(allocate_res.value()->slices.size()));

    // Verify bytes: sum of all slice sizes
    int64_t expected_bytes = 0;
    for (const auto& [key, slice] : allocate_res.value()->slices) {
        expected_bytes += slice.size;
    }
    EXPECT_EQ(ssd_metric.ssd_read_bytes.value(), expected_bytes);
    EXPECT_GT(expected_bytes, 0);

    // Verify latency histogram has exactly 1 observation (one BatchLoad call)
    auto buckets = ssd_metric.ssd_read_latency_us.get_bucket_counts();
    int64_t total_observations = 0;
    for (auto& b : buckets) {
        total_observations += b->value();
    }
    EXPECT_EQ(total_observations, 1);

    // Write metrics should remain 0 (BatchOffloadUtil bypasses FileStorage)
    EXPECT_EQ(ssd_metric.ssd_write_ops.value(), 0);
    EXPECT_EQ(ssd_metric.ssd_write_bytes.value(), 0);

    LOG(INFO) << "SSD read metrics after BatchLoad: ops="
              << ssd_metric.ssd_read_ops.value()
              << ", bytes=" << ssd_metric.ssd_read_bytes.value();
}

TEST_F(FileStorageTest, BatchLoadFailureDoesNotRecordSsdMetrics) {
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    SsdMetric ssd_metric;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003",
                            &ssd_metric);

    // Init storage backend so we can call BatchLoad
    // But load with keys that don't exist on disk -> should fail
    std::unordered_map<std::string, Slice> batch_object;
    char dummy_buf[4096] = {};
    batch_object["nonexistent_key_1"] = Slice{dummy_buf, 4096};
    batch_object["nonexistent_key_2"] = Slice{dummy_buf, 8192};

    auto result = FileStorageBatchLoad(fileStorage, batch_object);
    // Expect failure (keys don't exist on disk)
    EXPECT_FALSE(result);

    // Metrics should remain 0 - failed operations are not counted
    EXPECT_EQ(ssd_metric.ssd_read_ops.value(), 0);
    EXPECT_EQ(ssd_metric.ssd_read_bytes.value(), 0);

    auto buckets = ssd_metric.ssd_read_latency_us.get_bucket_counts();
    int64_t total_observations = 0;
    for (auto& b : buckets) {
        total_observations += b->value();
    }
    EXPECT_EQ(total_observations, 0);

    LOG(INFO) << "SSD metrics after failed BatchLoad: ops="
              << ssd_metric.ssd_read_ops.value()
              << ", bytes=" << ssd_metric.ssd_read_bytes.value();
}

TEST_F(FileStorageTest, NullSsdMetricDoesNotCrash) {
    // FileStorage with nullptr SsdMetric should work fine (no metrics recorded)
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;

    // nullptr SsdMetric (default)
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");

    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    auto allocate_res = FileStorageAllocateBatch(fileStorage, keys, sizes);
    ASSERT_TRUE(allocate_res);

    auto load_result =
        FileStorageBatchLoad(fileStorage, allocate_res.value()->slices);
    ASSERT_TRUE(load_result);
    // No crash = success. No metrics pointer, so nothing to verify.
}

// Issue #3709: a RemoveAll-style physical wipe of the SSD files while master
// still tracks the key's LOCAL_DISK replica leaves a dangling entry. A Put
// for the same key must not report success while storing nothing: the client
// evicts the dangling replica and retries PutStart, so the new data is
// actually written.

TEST_F(FileStorageTest, RemoveAllPreservesManagedSsdPayload) {
    RunManagedRemoveAllScenario();
}

TEST_F(FileStorageTest, RemoveAllOrdinarySsdReclaimedAtWatermark) {
    RunOrdinaryRemoveAllReclaimScenario(StorageBackendType::kFilePerKey);
}

TEST_F(FileStorageTest, RemoveAllOrdinaryBucketReclaimedAtWatermark) {
    RunOrdinaryRemoveAllReclaimScenario(StorageBackendType::kBucket);
}

TEST_F(FileStorageTest, RemoveAllReclaimsOrdinaryFileBesideManagedFiles) {
    RunManagedRemoveAllScenario(true);
}

TEST_F(FileStorageTest, RemoveAllReclaimsOrdinaryFileAfterProtectedPrefix) {
    RunManagedRemoveAllScenario(true, true);
}

TEST_F(FileStorageTest, PutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    // The per-key file backend reports the wiped file as OBJECT_NOT_FOUND /
    // FILE_OPEN_FAIL, the original proof set.
    RunPutHealWipeScenario(data_path, StorageBackendType::kFilePerKey,
                           "_per_key");
}

TEST_F(FileStorageTest,
       PutAfterPhysicalWipeHealsDanglingLocalDiskReplicaOnBucket) {
    // The bucket backend's BatchLoad reports a missing key as INVALID_KEY
    // (fanganpai's production trace in #3709); the heal must still fire.
    RunPutHealWipeScenario(data_path, StorageBackendType::kBucket, "_bucket");
}

TEST_F(FileStorageTest,
       BatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    // The BatchPut twin of the scenario above: OBJECT_ALREADY_EXISTS results
    // on the batch path must not be converted to success for keys whose
    // backing file is gone. Two wiped keys and one fresh key go through one
    // batch; every key must really store.
    RunBatchPutHealWipeScenario(data_path);
}

TEST_F(FileStorageTest,
       SessionAndHcaBatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    ReplicateConfig config;
    config.session_ids =
        std::vector<std::string>{"fresh", "wiped-a", "wiped-b"};
    config.group_ids =
        std::vector<std::string>{"fresh-group", "a-group", "b-group"};
    config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}, {}, {"mlx5_1"}};
    RunBatchPutHealWipeScenario(data_path, config);
}

TEST_F(FileStorageTest,
       AffinityOnlyBatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    ReplicateConfig config;
    config.residency_affinity_ids =
        std::vector<std::string>{"fresh-unit", "unit-a", "unit-b"};
    RunBatchPutHealWipeScenario(data_path, config);
}

TEST_F(FileStorageTest,
       KindOnlyBatchPutAfterPhysicalWipeHealsDanglingLocalDiskReplica) {
    ReplicateConfig config;
    config.data_type = ObjectDataType::KVCACHE;
    config.kv_cache_kinds = std::vector<KVCacheKind>{
        KVCacheKind::FULL, KVCacheKind::SWA, KVCacheKind::MAMBA};
    RunBatchPutHealWipeScenario(data_path, config);
}

TEST_F(FileStorageTest, ClassifyDiskErrno) {
    using Action = FileStorage::DiskErrorAction;
    for (int err : {ENODEV, ENXIO, EROFS, ESHUTDOWN}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kFence) << err;
    }
    for (int err : {EIO, EUCLEAN, EBADMSG, ENODATA, EREMOTEIO, EILSEQ,
                    ETIMEDOUT, ENOLINK}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kCheckFilesystem)
            << err;
    }
    // 0 is a logical failure (short read/write) with no syscall error.
    for (int err : {0, ENOSPC, EDQUOT, EFBIG, ENOENT, EEXIST, EACCES, EMFILE,
                    ENFILE, ENOMEM, EBADF, EISDIR, EINTR}) {
        EXPECT_EQ(FileStorage::ClassifyDiskErrno(err), Action::kIgnore) << err;
    }
}

// EIO on a filesystem that is shut down: the first failure fences the disk
// tier. Reads stop reaching the disk at once, offload stops, the heartbeat
// hands the queued offload task back to the master (releasing the memory
// replica it pinned), unmounts the segment and never re-mounts it.
TEST_F(FileStorageTest, DiskFenceEioOnDeadFilesystemFencesDiskTier) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_eio_dead", EIO, EIO, out);
    EXPECT_TRUE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 1);
    EXPECT_EQ(out.synced_checks, 0);  // a read failure checks without syncfs
    EXPECT_EQ(out.backend_loads, 1);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_TRUE(out.offload_released);
    EXPECT_EQ(out.fenced_gauge, 1);
    EXPECT_FALSE(out.fenced_offload_reached_backend);
    EXPECT_FALSE(out.fenced_span_load_reached_backend);
}

// EIO while the filesystem is alive (real fstat on the live directory): one
// bad file, not a dead disk. Nothing is fenced.
TEST_F(FileStorageTest, DiskFenceEioOnLiveFilesystemDoesNotFence) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_eio_live", EIO, kRealFilesystemCheck, out);
    EXPECT_FALSE(out.fenced);
    EXPECT_EQ(out.backend_loads, 2);
    EXPECT_TRUE(out.segment_mounted);
    EXPECT_TRUE(out.gauge_exported);
    EXPECT_EQ(out.fenced_gauge, 0);
}

// ENOSPC never fences and never consults the filesystem check, even when
// that check would fail: eviction can free space.
TEST_F(FileStorageTest, DiskFenceEnospcIsIgnored) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_enospc", ENOSPC, EIO, out);
    EXPECT_FALSE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 0);
    EXPECT_EQ(out.backend_loads, 2);
    EXPECT_TRUE(out.segment_mounted);
}

// ENODEV fences without a filesystem check, even when that check passes.
TEST_F(FileStorageTest, DiskFenceEnodevFencesWithoutFilesystemCheck) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_enodev", ENODEV, 0, out);
    EXPECT_TRUE(out.fenced);
    EXPECT_EQ(out.filesystem_checks, 0);
    EXPECT_EQ(out.backend_loads, 1);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_TRUE(out.offload_released);
}

// With several disks in storage_filepath, the filesystem check opens and
// checks every root, instead of stat-ing the whole list as one path (ENOENT,
// which would let a dead disk go unfenced).
TEST_F(FileStorageTest, DiskFenceChecksEveryOffloadRoot) {
    const auto root_a = fs::path(data_path) / "fence_root_a";
    const auto root_b = fs::path(data_path) / "fence_root_b";
    fs::create_directories(root_a);
    fs::create_directories(root_b);
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = root_a.string() + "," + root_b.string();
    FileStorage file_storage(config, nullptr, "localhost:9004");
    const std::vector<int> fds = DiskRootFds(file_storage);
    ASSERT_EQ(fds.size(), 2u);
    EXPECT_GE(fds[0], 0);
    EXPECT_GE(fds[1], 0);
    EXPECT_EQ(CheckFilesystemOf(file_storage, /*sync_first=*/false), 0);
    EXPECT_EQ(CheckFilesystemOf(file_storage, /*sync_first=*/true), 0);
}

// A task carried across a bucket deferral (#3006) is NACKed by the fence:
// nothing re-emits the pool afterwards, and the task would pin its source
// replica until the master's TTL reaper.
TEST_F(FileStorageTest, DiskFenceNacksCarriedOffloadTasks) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_carry", EIO, EIO, out,
                         /*carry_before_fence=*/true);
    EXPECT_EQ(out.carried_before_fence, 1u);
    EXPECT_TRUE(out.fenced);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_EQ(out.carried_after_fence, 0u);
    EXPECT_TRUE(out.offload_released);
}

TEST_F(FileStorageTest, DiskFenceWaitsForRemoveAllWithCarriedTasks) {
    DiskFenceOutcome out;
    RunDiskErrorScenario("fence_during_remove_all", ENODEV, 0, out,
                         /*carry_before_fence=*/true,
                         /*remove_all_during_fence=*/true);
    EXPECT_EQ(out.carried_before_fence, 1u);
    EXPECT_TRUE(out.fenced);
    EXPECT_FALSE(out.segment_mounted);
    EXPECT_EQ(out.carried_after_fence, 0u);
    EXPECT_TRUE(out.offload_released);
}

// Concurrent failures do not run parallel filesystem checks: one that finds
// a check running is queued behind it. Once the running check fences, the
// queued failure needs no check. A write failure's check runs syncfs first.
TEST_F(FileStorageTest, DiskFenceRunsOneCheckAtATime) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_TRUE(FailDuringFilesystemCheck(file_storage, "pwritev", "preadv",
                                          {EIO}, synced));
    EXPECT_EQ(synced, std::vector<bool>{true});
}

// A write failure that arrives during a read failure's fstat-only check is
// checked after it, with syncfs: XFS is usually still up until syncfs forces
// the log write, so only the write's check can find the dead device.
TEST_F(FileStorageTest, DiskFenceChecksWriteFailureQueuedBehindReadCheck) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_TRUE(FailDuringFilesystemCheck(file_storage, "preadv", "pwritev",
                                          {0, EIO}, synced));
    EXPECT_EQ(synced, (std::vector<bool>{false, true}));
}

// When the queued check passes too, the checking slot is released: a later
// failure runs its own check.
TEST_F(FileStorageTest, DiskFenceQueuedCheckReleasesTheCheckingSlot) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    FileStorage file_storage(config, nullptr, "localhost:9003");
    std::vector<bool> synced;
    EXPECT_FALSE(FailDuringFilesystemCheck(file_storage, "preadv", "pwritev",
                                           {0, 0}, synced));
    EXPECT_EQ(synced, (std::vector<bool>{false, true}));
    InjectDiskError(file_storage, EIO, "read");
    EXPECT_EQ(synced, (std::vector<bool>{false, true, false}));
    EXPECT_FALSE(IsDiskFenced(file_storage));
}

// A drain whose unmount RPC fails keeps its latch: the heartbeat must
// not re-mount, and once the master answers again the heartbeat retries the
// unmount. The master is restarted and the segment re-mounted behind the
// store's back, standing in for a master that kept the registration after
// the store's RPC failed (e.g. timed out during the master's sweep).
TEST_F(FileStorageTest, DrainUnmountFailureKeepsLatchAndRetries) {
    auto master_root = fs::path(data_path) / "drain_retry_master";
    fs::create_directories(master_root);
    auto master_config = [&](int rpc, int metadata, int metrics) {
        auto builder = InProcMasterConfigBuilder()
                           .set_enable_offload(true)
                           .set_root_fs_dir(master_root.string());
        if (rpc > 0) {
            builder.set_rpc_port(rpc)
                .set_http_metadata_port(metadata)
                .set_http_metrics_port(metrics);
        }
        return builder.build();
    };
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(master_config(0, 0, 0)));
    const int rpc_port = master.rpc_port();
    const int metadata_port = master.http_metadata_port();
    const int metrics_port = master.http_metrics_port();

    const std::string local_rpc_addr =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    auto client = Client::Create(local_rpc_addr, master.metadata_url(), "tcp",
                                 std::nullopt, master.master_address());
    ASSERT_TRUE(client.has_value());
    ASSERT_TRUE(client.value()->MountLocalDiskSegment(true).has_value());

    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "2");
    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.storage_backend_type = StorageBackendType::kBucket;
    config.storage_filepath = data_path + "/drain_retry";
    config.local_buffer_size = 4 * 1024 * 1024;
    fs::create_directories(config.storage_filepath);
    FileStorage file_storage(config, client.value(), local_rpc_addr);
    // A heartbeat that is not skipped runs a full pass, which needs an
    // initialized backend (Init() does this in production).
    ASSERT_TRUE(InitStorageBackend(file_storage).has_value());
    const OffloadTaskItem tail{
        .tenant_id = TenantId::Default().value(), .key = "tail", .size = 4096};
    ASSERT_TRUE(FileStorageOffloadObjects(file_storage, {tail}));
    ASSERT_EQ(GetDeferredTaskByStorageKey(file_storage).size(), 1u);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(file_storage), 1u);

    master.Stop();
    ASSERT_FALSE(file_storage.DrainLocalDiskSegment(0).has_value());
    EXPECT_TRUE(IsDraining(file_storage));
    EXPECT_TRUE(GetDeferredTaskByStorageKey(file_storage).empty());
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(file_storage), 0u);
    (void)FileStorageHeartbeat(file_storage);  // master down: no-op
    EXPECT_TRUE(IsDraining(file_storage));

    ASSERT_TRUE(
        master.Start(master_config(rpc_port, metadata_port, metrics_port)));
    bool remounted = false;
    for (int i = 0; i < 100 && !remounted; ++i) {
        remounted = client.value()->MountLocalDiskSegment(true).has_value();
        if (!remounted) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
        }
    }
    ASSERT_TRUE(remounted) << "client did not reach the restarted master";

    for (int i = 0; i < 2; ++i) {
        (void)FileStorageHeartbeat(file_storage);
    }
    EXPECT_TRUE(IsDraining(file_storage));
    std::vector<OffloadTaskItem> offload_items;
    auto heartbeat_rpc =
        client.value()->OffloadObjectHeartbeat(true, offload_items);
    ASSERT_FALSE(heartbeat_rpc.has_value());
    EXPECT_EQ(ErrorCode::SEGMENT_NOT_FOUND, heartbeat_rpc.error());
}

TEST_F(FileStorageTest, BatchGetRanges_RegistersReleasableStaging) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = 128 * 1024 * 1024;
    config.total_keys_limit = 1000;
    FileStorage storage(config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(storage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());
    ASSERT_GT(sizes.front(), 2);

    const int64_t offset = 1;
    const int64_t length = sizes.front() - 2;
    auto result = storage.BatchGetRanges({keys.front()}, {offset}, {length},
                                         {sizes.front()});
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->pointers.size(), 1u);
    EXPECT_EQ(
        std::string(reinterpret_cast<const char*>(result->pointers[0]), length),
        batch_data.at(keys.front()).substr(offset, length));
    EXPECT_EQ(ClientBufferBatchCount(storage), 1u);
    EXPECT_NE(ClientBufferBatch(storage, result->batch_id), nullptr);
    EXPECT_TRUE(ExpireClientBufferBatch(storage, result->batch_id));
    EXPECT_TRUE(storage.ReleaseBuffer(result->batch_id));
    EXPECT_EQ(ClientBufferBatchCount(storage), 0u);
}

TEST_F(FileStorageTest, BatchGetSingleflight_SerializesSameKey) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    const std::string target_key = keys.front();
    const int64_t target_size = sizes.front();
    constexpr int kConcurrency = 8;

    std::atomic<int> success_count{0};
    std::atomic<int> started{0};
    std::vector<std::thread> threads;
    threads.reserve(kConcurrency);

    for (int i = 0; i < kConcurrency; ++i) {
        threads.emplace_back([&] {
            started.fetch_add(1);
            while (started.load() < kConcurrency) {
                std::this_thread::yield();
            }
            auto result = fileStorage.BatchGet({target_key}, {target_size});
            if (result) {
                fileStorage.ReleaseBuffer(result->batch_id);
                success_count.fetch_add(1);
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(), kConcurrency)
        << "All concurrent BatchGet calls should succeed";
}

TEST_F(FileStorageTest, BatchGetSingleflight_DifferentKeysRunConcurrently) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_GE(keys.size(), 2u) << "Need at least 2 keys for this test";

    std::atomic<int> success_count{0};
    std::vector<std::thread> threads;

    for (size_t i = 0; i < std::min(keys.size(), size_t(4)); ++i) {
        threads.emplace_back([&, i] {
            auto result = fileStorage.BatchGet({keys[i]}, {sizes[i]});
            if (result) {
                fileStorage.ReleaseBuffer(result->batch_id);
                success_count.fetch_add(1);
            }
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(),
              static_cast<int>(std::min(keys.size(), size_t(4))))
        << "All different-key BatchGet calls should succeed";
}

TEST_F(FileStorageTest, BatchGetSingleflight_MultiKeyBatchSucceeds) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_GE(keys.size(), 2u);

    auto result = fileStorage.BatchGet(keys, sizes);
    ASSERT_TRUE(result) << "Multi-key BatchGet should succeed";
    fileStorage.ReleaseBuffer(result->batch_id);
}

TEST_F(FileStorageTest, BatchGetLocalSharesOwnerAndPreservesPointerOrder) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.use_uring = false;
    FileStorage storage(config, nullptr, "localhost:9003");
    auto backend = InstallDelayedReadBackend(storage, config);
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> data;
    ASSERT_TRUE(FileStorageBatchOffload(storage, keys, sizes, data));
    ASSERT_GE(keys.size(), 3u);
    keys.resize(3);
    sizes.resize(3);

    constexpr size_t kReaders = 8;
    RequireColdReadWaiters(storage, static_cast<int>(kReaders - 1));
    std::barrier start(static_cast<std::ptrdiff_t>(kReaders));
    std::vector<std::optional<FileStorage::LocalBatchResult>> results(kReaders);
    std::vector<std::thread> readers;
    for (size_t i = 0; i < kReaders; ++i) {
        readers.emplace_back([&, i] {
            auto requested_keys = keys;
            auto requested_sizes = sizes;
            if (i % 2) {
                std::reverse(requested_keys.begin(), requested_keys.end());
                std::reverse(requested_sizes.begin(), requested_sizes.end());
            }
            start.arrive_and_wait();
            auto result =
                storage.BatchGetLocal(requested_keys, requested_sizes);
            if (result) results[i] = std::move(*result);
        });
    }
    for (auto& reader : readers) reader.join();

    // The follow-up read is a single reader. Clear the rendezvous first so
    // its leader does not wait for waiters that will never arrive.
    ClearColdReadWaiters(storage);
    EXPECT_EQ(backend->loads.load(), 1u);
    ASSERT_TRUE(results[0]);
    for (size_t reader = 0; reader < kReaders; ++reader) {
        ASSERT_TRUE(results[reader]);
        ASSERT_EQ(results[reader]->pointers.size(), keys.size());
        for (size_t index = 0; index < keys.size(); ++index) {
            const size_t key_index =
                reader % 2 ? keys.size() - index - 1 : index;
            const auto pointer = results[reader]->pointers[index];
            EXPECT_EQ(pointer, results[0]->pointers[key_index]);
            EXPECT_EQ(std::string(reinterpret_cast<const char*>(pointer),
                                  sizes[key_index]),
                      data.at(keys[key_index]));
        }
    }
    // Retaining consumers keeps their bytes alive, but does not cache reads.
    auto later = storage.BatchGetLocal(keys, sizes);
    ASSERT_TRUE(later);
    EXPECT_EQ(backend->loads.load(), 2u);
    EXPECT_NE(later->pointers.front(), results[0]->pointers.front());
}

TEST_F(FileStorageTest, LocalAndRpcReadsKeepSeparateStagingContracts) {
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.use_uring = false;
    std::vector<char> arena(64 * 1024 + 4096);
    const auto arena_begin =
        (reinterpret_cast<uintptr_t>(arena.data()) + 4095) & ~4095ULL;
    FileStorage storage(config, nullptr, "localhost:9003");
    auto backend = InstallDelayedReadBackend(storage, config);
    SetPinnedRestoreArena(storage, reinterpret_cast<void*>(arena_begin),
                          64 * 1024);
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> data;
    ASSERT_TRUE(FileStorageBatchOffload(storage, keys, sizes, data));
    ASSERT_GE(keys.size(), 3u);
    keys.resize(3);
    sizes.resize(3);
    std::optional<FileStorage::LocalBatchResult> local;
    std::optional<FileStorage::BatchGetResult> rpc;
    std::barrier start(2);
    std::thread local_reader([&] {
        start.arrive_and_wait();
        auto result = storage.BatchGetLocal(keys, sizes);
        if (result) local = std::move(*result);
    });
    std::thread rpc_reader([&] {
        start.arrive_and_wait();
        auto result = storage.BatchGet(keys, sizes);
        if (result) rpc = std::move(*result);
    });
    local_reader.join();
    rpc_reader.join();
    ASSERT_TRUE(local);
    ASSERT_TRUE(rpc);
    EXPECT_EQ(backend->loads.load(), 2u);
    ASSERT_EQ(local->pointers.size(), keys.size());
    ASSERT_EQ(rpc->pointers.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_GE(local->pointers[i], arena_begin);
        EXPECT_LT(local->pointers[i], arena_begin + 64 * 1024);
        EXPECT_TRUE(rpc->pointers[i] < arena_begin ||
                    rpc->pointers[i] >= arena_begin + 64 * 1024);
        for (const auto pointer : {local->pointers[i], rpc->pointers[i]}) {
            EXPECT_EQ(
                std::string(reinterpret_cast<const char*>(pointer), sizes[i]),
                data.at(keys[i]));
        }
    }
    EXPECT_TRUE(storage.ReleaseBuffer(rpc->batch_id));
}

TEST_F(FileStorageTest, BatchGetSingleflight_SameMultiKeyBatchShared) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_GE(keys.size(), 3u);

    keys.resize(3);
    sizes.resize(3);
    constexpr int kConcurrency = 16;
    RequireColdReadWaiters(fileStorage, kConcurrency - 1);
    std::atomic<int> started{0};
    std::atomic<int> success_count{0};
    std::vector<uint64_t> first_key_pointers(kConcurrency, 0);
    std::vector<std::thread> threads;
    threads.reserve(kConcurrency);

    for (int reader = 0; reader < kConcurrency; ++reader) {
        threads.emplace_back([&, reader] {
            std::vector<std::string> reader_keys;
            std::vector<int64_t> reader_sizes;
            for (size_t offset = 0; offset < keys.size(); ++offset) {
                const size_t index = (reader + offset) % keys.size();
                reader_keys.push_back(keys[index]);
                reader_sizes.push_back(sizes[index]);
            }

            started.fetch_add(1);
            while (started.load() < kConcurrency) {
                std::this_thread::yield();
            }
            auto result = fileStorage.BatchGet(reader_keys, reader_sizes);
            if (!result) return;
            ASSERT_EQ(result->pointers.size(), reader_keys.size());
            for (size_t i = 0; i < reader_keys.size(); ++i) {
                const auto* data =
                    reinterpret_cast<const char*>(result->pointers[i]);
                EXPECT_EQ(std::string(data, reader_sizes[i]),
                          batch_data.at(reader_keys[i]));
                if (reader_keys[i] == keys.front()) {
                    first_key_pointers[reader] = result->pointers[i];
                }
            }
            fileStorage.ReleaseBuffer(result->batch_id);
            success_count.fetch_add(1);
        });
    }

    for (auto& thread : threads) {
        thread.join();
    }

    ASSERT_EQ(success_count.load(), kConcurrency);
    size_t largest_shared_group = 0;
    for (int i = 0; i < kConcurrency; ++i) {
        size_t shared_group = 0;
        for (int j = 0; j < kConcurrency; ++j) {
            if (first_key_pointers[j] == first_key_pointers[i]) {
                ++shared_group;
            }
        }
        largest_shared_group = std::max(largest_shared_group, shared_group);
    }
    EXPECT_GT(largest_shared_group, 1u)
        << "At least 2 reordered readers should share one staging batch";
}

TEST_F(FileStorageTest, BatchGetSingleflight_StagingSharingVerification) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = 128 * 1024 * 1024;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    const std::string target_key = keys.front();
    const int64_t target_size = sizes.front();
    const std::string& expected_data = batch_data.at(target_key);
    constexpr int kConcurrency = 16;
    RequireColdReadWaiters(fileStorage, kConcurrency - 1);

    std::atomic<int> success_count{0};
    std::atomic<int> started{0};
    std::vector<uint64_t> batch_ids(kConcurrency, 0);
    std::vector<uint64_t> staging_ptrs(kConcurrency, 0);
    std::vector<std::thread> threads;
    threads.reserve(kConcurrency);

    for (int i = 0; i < kConcurrency; ++i) {
        threads.emplace_back([&, i] {
            started.fetch_add(1);
            while (started.load() < kConcurrency) {
                std::this_thread::yield();
            }
            auto result = fileStorage.BatchGet({target_key}, {target_size});
            if (!result) return;
            ASSERT_EQ(result->pointers.size(), 1u);
            batch_ids[i] = result->batch_id;
            staging_ptrs[i] = result->pointers[0];

            // Verify data correctness: read from staging pointer. The reader
            // still holds its own batch id here, so the staging buffer cannot
            // be recycled underneath it even if the other readers are done.
            auto* data_ptr = reinterpret_cast<const char*>(result->pointers[0]);
            std::string actual(data_ptr, target_size);
            EXPECT_EQ(actual, expected_data)
                << "Data mismatch for batch_id=" << result->batch_id;

            fileStorage.ReleaseBuffer(result->batch_id);
            success_count.fetch_add(1);
        });
    }

    for (auto& t : threads) {
        t.join();
    }

    EXPECT_EQ(success_count.load(), kConcurrency)
        << "All concurrent BatchGet calls should succeed";

    // Staging sharing now shows up as several batch ids backed by one staging
    // buffer: every reader releases its own id, and the memory returns to the
    // pool when the last id goes away.
    std::unordered_set<uint64_t> distinct_ids(batch_ids.begin(),
                                              batch_ids.end());
    EXPECT_EQ(distinct_ids.size(), static_cast<size_t>(kConcurrency))
        << "Every reader should get its own batch id";

    size_t largest_group = 0;
    for (int i = 0; i < kConcurrency; ++i) {
        size_t group = 0;
        for (int j = 0; j < kConcurrency; ++j) {
            if (staging_ptrs[j] == staging_ptrs[i]) group++;
        }
        largest_group = std::max(largest_group, group);
    }
    LOG(INFO) << "Staging sharing results: " << kConcurrency << " readers used "
              << distinct_ids.size() << " batch ids, " << largest_group
              << " of them shared one staging buffer";
    EXPECT_GT(largest_group, 1u)
        << "At least 2 readers should share the same staging buffer";
}

TEST_F(FileStorageTest, BatchGetSingleflight_LastReleaseFreesSharedStaging) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    constexpr int64_t kBufferSize = 1024 * 1024;
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = kBufferSize;
    config.total_keys_limit = 1000;
    config.use_uring = false;
    FileStorage storage(config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(storage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    const auto& key = keys.front();
    const auto size = sizes.front();
    auto first = storage.BatchGet({key}, {size});
    ASSERT_TRUE(first);
    ASSERT_EQ(first->pointers.size(), 1u);
    auto staging = ClientBufferBatch(storage, first->batch_id);
    ASSERT_NE(staging, nullptr);

    // Register a second lease on the same staging buffer, then let the
    // registered batch IDs own the buffer for the rest of the test.
    auto last = FileStorageShareStagingBuffer(storage, staging);
    staging.reset();
    ASSERT_NE(first->batch_id, last.batch_id);
    ASSERT_EQ(first->pointers, last.pointers);
    ASSERT_EQ(ClientBufferBatchCount(storage), 2u);

    ASSERT_TRUE(storage.ReleaseBuffer(first->batch_id));
    EXPECT_EQ(ClientBufferBatchCount(storage), 1u);

    const std::vector<std::string> probe_keys = {key};
    const std::vector<int64_t> probe_sizes = {kBufferSize};
    auto probe = FileStorageAllocateBatch(storage, probe_keys, probe_sizes);
    ASSERT_FALSE(probe);
    EXPECT_EQ(probe.error(), ErrorCode::BUFFER_OVERFLOW);
    const auto* data = reinterpret_cast<const char*>(last.pointers.front());
    EXPECT_EQ(std::string(data, size), batch_data.at(key));

    ASSERT_TRUE(storage.ReleaseBuffer(last.batch_id));
    EXPECT_FALSE(storage.ReleaseBuffer(last.batch_id));
    EXPECT_EQ(ClientBufferBatchCount(storage), 0u);
    EXPECT_TRUE(FileStorageAllocateBatch(storage, probe_keys, probe_sizes))
        << "The last release should return staging memory to the pool";
}

TEST_F(FileStorageTest, BatchGetSingleflight_AliasLeasesAreIndependent) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    constexpr int64_t kBufferSize = 1024 * 1024;
    auto file_storage_config = FileStorageConfig::FromEnvironment();
    file_storage_config.storage_filepath = data_path;
    file_storage_config.local_buffer_size = kBufferSize;
    file_storage_config.total_keys_limit = 1000;
    FileStorage fileStorage(file_storage_config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(fileStorage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    auto leader = fileStorage.BatchGet({keys.front()}, {sizes.front()});
    ASSERT_TRUE(leader);
    auto staging = ClientBufferBatch(fileStorage, leader->batch_id);
    ASSERT_NE(staging, nullptr);

    auto alias = FileStorageShareStagingBuffer(fileStorage, staging);
    ASSERT_NE(ClientBufferShardIndex(leader->batch_id),
              ClientBufferShardIndex(alias.batch_id));
    ASSERT_EQ(ClientBufferBatchCount(fileStorage), 2u);
    staging.reset();

    // Expiring the leader must not expire an alias in another shard. The
    // alias started its own lease window when it joined the shared staging
    // buffer, and its shard mutex cannot protect a deadline stored on the
    // shared AllocatedBatch.
    ASSERT_TRUE(ExpireClientBufferBatch(fileStorage, leader->batch_id));
    const std::vector<std::string> probe_key = {keys.front()};
    const std::vector<int64_t> probe_size = {kBufferSize};
    auto probe = FileStorageAllocateBatch(fileStorage, probe_key, probe_size);
    ASSERT_FALSE(probe);
    EXPECT_EQ(probe.error(), ErrorCode::BUFFER_OVERFLOW);

    EXPECT_FALSE(fileStorage.ReleaseBuffer(leader->batch_id))
        << "The expired leader entry should have been collected";
    EXPECT_TRUE(fileStorage.ReleaseBuffer(alias.batch_id))
        << "The alias has an independent, unexpired lease";
    EXPECT_EQ(ClientBufferBatchCount(fileStorage), 0u);
}

TEST_F(FileStorageTest,
       BatchGetSingleflight_AbandonedReaderDoesNotLeakStaging) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    std::unordered_map<std::string, std::string> batch_data;

    constexpr int64_t kBufferSize = 1024 * 1024;
    auto config = FileStorageConfig::FromEnvironment();
    config.storage_filepath = data_path;
    config.local_buffer_size = kBufferSize;
    config.total_keys_limit = 1000;
    config.use_uring = false;
    FileStorage storage(config, nullptr, "localhost:9003");
    ASSERT_TRUE(FileStorageBatchOffload(storage, keys, sizes, batch_data));
    ASSERT_FALSE(keys.empty());

    const auto& key = keys.front();
    auto first = storage.BatchGet({key}, {sizes.front()});
    ASSERT_TRUE(first);
    auto staging = ClientBufferBatch(storage, first->batch_id);
    ASSERT_NE(staging, nullptr);
    auto second = FileStorageShareStagingBuffer(storage, staging);
    staging.reset();
    ASSERT_NE(first->batch_id, second.batch_id);
    ASSERT_EQ(first->pointers, second.pointers);
    ASSERT_EQ(ClientBufferBatchCount(storage), 2u);

    // A whole-pool allocation drives eager GC while the abandoned leases
    // still own the shared staging buffer.
    const std::vector<std::string> probe_keys = {key};
    const std::vector<int64_t> probe_sizes = {kBufferSize};
    auto probe = FileStorageAllocateBatch(storage, probe_keys, probe_sizes);
    ASSERT_FALSE(probe);
    EXPECT_EQ(probe.error(), ErrorCode::BUFFER_OVERFLOW);
    EXPECT_EQ(ClientBufferBatchCount(storage), 2u);

    ASSERT_TRUE(ExpireClientBufferBatch(storage, first->batch_id));
    ASSERT_TRUE(ExpireClientBufferBatch(storage, second.batch_id));
    EXPECT_TRUE(FileStorageAllocateBatch(storage, probe_keys, probe_sizes))
        << "Expired leases should return staging memory to the pool";
    EXPECT_EQ(ClientBufferBatchCount(storage), 0u);
}

TEST_F(FileStorageTest, FailedMetadataRescanRetriesOnlyOnMaintenanceTicks) {
    RunFailedMetadataRescanRetryGate();
}

TEST(FileStorageHeartbeatScheduleTest, BusyPollingPreservesRegularMaintenance) {
    using Clock = std::chrono::steady_clock;
    const auto start = Clock::time_point{};
    const auto regular = std::chrono::seconds(10);
    const auto busy = std::chrono::milliseconds(100);
    FileStorageHeartbeatSchedule schedule;

    EXPECT_TRUE(schedule.ShouldRunMaintenance(start));
    schedule.RecordMaintenance(start, regular);
    EXPECT_EQ(schedule.NextPoll(start, false, regular, busy), start + regular);
    EXPECT_FALSE(
        schedule.ShouldRunMaintenance(start + std::chrono::milliseconds(1)));

    const auto productive = start + std::chrono::milliseconds(1);
    EXPECT_EQ(schedule.NextPoll(productive, true, regular, busy), productive);
    EXPECT_EQ(schedule.NextPoll(productive, false, regular, busy),
              start + std::chrono::milliseconds(101));
    EXPECT_EQ(schedule.NextPoll(start + std::chrono::milliseconds(101), false,
                                regular, busy),
              start + std::chrono::milliseconds(201));
    EXPECT_EQ(schedule.NextPoll(start + regular - std::chrono::milliseconds(50),
                                false, regular, busy),
              start + regular);

    EXPECT_TRUE(schedule.ShouldRunMaintenance(start + regular));
    schedule.RecordMaintenance(start + regular, regular);
    EXPECT_EQ(schedule.NextPoll(start + regular, false, regular, busy),
              start + regular + busy);
    EXPECT_EQ(schedule.NextPoll(start + regular + std::chrono::seconds(2),
                                false, regular, busy),
              start + 2 * regular);
}

TEST(FileStorageHeartbeatScheduleTest, FailedHeartbeatEndsBusyWindow) {
    using Clock = std::chrono::steady_clock;
    const auto start = Clock::time_point{};
    const auto regular = std::chrono::seconds(10);
    const auto busy = std::chrono::milliseconds(100);
    FileStorageHeartbeatSchedule schedule;

    schedule.RecordMaintenance(start, regular);
    EXPECT_EQ(schedule.NextPoll(start, true, regular, busy), start);
    EXPECT_EQ(schedule.NextPoll(start + std::chrono::milliseconds(1), false,
                                regular, busy),
              start + std::chrono::milliseconds(101));

    schedule.RecordFailure();
    EXPECT_EQ(schedule.NextPoll(start + std::chrono::milliseconds(2), false,
                                regular, busy),
              start + regular);
}

TEST(FileStorageHeartbeatScheduleTest, LongTickDoesNotSkipMaintenance) {
    using Clock = std::chrono::steady_clock;
    const auto start = Clock::time_point{};
    const auto regular = std::chrono::seconds(10);
    const auto busy = std::chrono::milliseconds(100);
    FileStorageHeartbeatSchedule schedule;

    EXPECT_TRUE(schedule.ShouldRunMaintenance(start));
    schedule.RecordMaintenance(start, regular);
    EXPECT_FALSE(schedule.ShouldRunMaintenance(start + regular -
                                               std::chrono::milliseconds(1)));

    const auto finished = start + regular + std::chrono::milliseconds(50);
    EXPECT_EQ(schedule.NextPoll(finished, false, regular, busy),
              start + regular);
    EXPECT_TRUE(schedule.ShouldRunMaintenance(finished));
    schedule.RecordMaintenance(finished, regular);
    EXPECT_EQ(schedule.NextPoll(finished, false, regular, busy),
              finished + regular);
}

TEST_F(FileStorageTest, OffloadWriteWorkersBoundedAndExactlyOnce) {
    auto storage = MakeOffloadStorage(4);
    std::mutex mutex;
    std::condition_variable cv;
    size_t entered = 0;
    bool release = false;
    std::vector<int> visits(41, 0);
    std::atomic<int> active{0};
    auto cycle = std::async(std::launch::async, [&] {
        ExecuteBuckets(storage, visits.size(), [&](size_t i) {
            EXPECT_LE(++active, 4);
            ++visits[i];
            if (i < 4) {
                std::unique_lock<std::mutex> lock(mutex);
                ++entered;
                cv.notify_all();
                cv.wait(lock, [&] { return release; });
            }
            --active;
            return true;
        });
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        EXPECT_TRUE(cv.wait_for(lock, std::chrono::seconds(5),
                                [&] { return entered == 4; }));
        release = true;
    }
    cv.notify_all();
    cycle.get();
    for (int n : visits) EXPECT_EQ(n, 1);
    EXPECT_THROW(
        ExecuteBuckets(storage, 1,
                       [](size_t) -> bool {
                           throw std::runtime_error("injected worker error");
                       }),
        std::runtime_error);
    EXPECT_NO_THROW(ExecuteBuckets(storage, 1, [](size_t) { return true; }));
}

TEST_F(FileStorageTest, ShutdownJoinsBackendWorkersWhileBackendIsRetained) {
    struct ExitSignal {
        std::shared_ptr<std::atomic<size_t>> exited;
        ~ExitSignal() { ++*exited; }
    };
    auto exited = std::make_shared<std::atomic<size_t>>(0);
    std::shared_ptr<StorageBackendInterface> backend;
    {
        auto storage = MakeOffloadStorage(4);
        backend = GetBackend(storage);
        std::barrier ready(4);
        ExecuteBuckets(storage, 4, [&](size_t) {
            thread_local std::unique_ptr<ExitSignal> signal;
            signal.reset(new ExitSignal{exited});
            ready.arrive_and_wait();
            return true;
        });
        EXPECT_EQ(exited->load(), 0u);
    }
    // FileStorage must stop the threads even when another owner retains the
    // backend, before its own registered staging buffer can be released.
    EXPECT_EQ(exited->load(), 4u);
    EXPECT_THROW(backend->ExecuteOffloadBatches(1, [](size_t) { return true; }),
                 std::runtime_error);
    EXPECT_NO_THROW(backend->StopOffloadWorkers());
}

TEST_F(FileStorageTest, OffloadWriteFailureJoinsWorkersBeforeClear) {
    auto storage = MakeOffloadStorage(2);
    std::promise<void> first_started, second_finished, release_first;
    auto started = first_started.get_future().share();
    auto failed = second_finished.get_future();
    auto release = release_first.get_future().share();
    std::atomic<size_t> visits{0};
    auto cycle = std::async(std::launch::async, [&] {
        ExecuteBuckets(storage, 50, [&](size_t i) {
            ++visits;
            if (i == 0) {
                first_started.set_value();
                release.wait();
                return true;
            }
            started.wait();
            if (i == 1) second_finished.set_value();
            return false;
        });
    });
    EXPECT_EQ(failed.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(cycle.wait_for(std::chrono::milliseconds(10)),
              std::future_status::timeout);
    auto clear = std::async(std::launch::async, [&] { storage.RemoveAll(); });
    EXPECT_EQ(clear.wait_for(std::chrono::milliseconds(10)),
              std::future_status::timeout);
    release_first.set_value();
    cycle.get();
    clear.get();
    EXPECT_GE(visits.load(), 2u);
    // A worker may already have claimed its next bucket when failure is
    // latched.
    EXPECT_LE(visits.load(), 3u);
}

TEST_F(FileStorageTest, OffloadWriteAbortedEmittedCarryIsNotRetained) {
    SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "2");
    auto storage = MakeOffloadStorage(2);
    const OffloadTaskItem old_tail{
        .tenant_id = "default", .key = "old_tail", .size = 4096};
    const OffloadTaskItem fresh{
        .tenant_id = "default", .key = "fresh", .size = 4096};
    ASSERT_TRUE(FileStorageOffloadObjects(storage, {old_tail}));
    ASSERT_EQ(GetDeferredTaskByStorageKey(storage).size(), 1u);
    ASSERT_EQ(GetUngroupedOffloadingObjectsSize(storage), 1u);
    // Enqueue failure must release a tail already consumed by grouping.
    GetBackend(storage)->StopOffloadWorkers();
    auto failed = FileStorageOffloadObjects(storage, {fresh});
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(GetUngroupedOffloadingObjectsSize(storage), 0u);
    EXPECT_TRUE(GetDeferredTaskByStorageKey(storage).empty());
}

TEST_F(FileStorageTest, OffloadCapacityRetriesAreBoundedAndReleaseTasks) {
    for (auto [rejections, fail] : {std::pair<size_t, bool>{1, false},
                                    {std::numeric_limits<size_t>::max(), false},
                                    {1, true}}) {
        SCOPED_TRACE(::testing::Message() << rejections << '/' << fail);
        RunSkippedOffloadScenario(0, fail, StorageBackendType::kBucket, 4,
                                  false, false, "0", rejections);
    }
}

#ifdef USE_URING
TEST_F(FileStorageTest, UringReadsWithParallelOffloadModes) {
    struct io_uring ring;
    if (io_uring_queue_init(2, &ring, 0) < 0)
        GTEST_SKIP() << "io_uring is unavailable";
    io_uring_queue_exit(&ring);
    for (uint32_t workers : {4u, 16u}) {
        for (const char* mode : {"0", "aligned", "packed"}) {
            SCOPED_TRACE(::testing::Message() << mode << "/" << workers);
            ASSERT_NO_FATAL_FAILURE(
                RunSkippedOffloadScenario(0, false, StorageBackendType::kBucket,
                                          workers, false, true, mode));
        }
    }
}

#endif

TEST_F(FileStorageTest, OffloadWriteParallelCapacityFailureReleasesTasks) {
    RunDeferredOffloadFailureScenario(true, 4);
}

TEST_F(FileStorageTest, OffloadCapacityRetrySkipsBucketBeyondDiskQuota) {
    for (uint32_t workers : {1u, 4u}) {
        ASSERT_NO_FATAL_FAILURE(
            RunSkippedOffloadScenario(0, false, StorageBackendType::kBucket,
                                      workers, false, false, "0", 0, 64));
    }
}

TEST_F(FileStorageTest, OffloadWriteParallelWriteFailurePreservesOnlyTail) {
    RunDeferredOffloadFailureScenario(false, 4);
}

TEST_F(FileStorageTest, OffloadWriteParallelSkippedKeysReleaseTasks) {
    RunSkippedOffloadScenario(1, false, StorageBackendType::kBucket, 4);
}

TEST_F(FileStorageTest, OffloadWriteFencedDiskReleasesTasks) {
    RunSkippedOffloadScenario(0, false, StorageBackendType::kBucket, 4, true);
}

class FileStorageReclaimTest
    : public FileStorageTest,
      public ::testing::WithParamInterface<ReclaimCase> {};

TEST_P(FileStorageReclaimTest, Scenario) { RunReclaimScenario(GetParam()); }

std::string ReclaimCaseName(const ::testing::TestParamInfo<ReclaimCase>& info) {
    constexpr const char* kNames[] = {
        "DeletesBucketOfRemovedObject", "OffloadsRePutKeyAfresh",
        "KeepsLiveCopyOnRetriedTask",   "WaitsForRescanAfterSegmentLoss",
        "ReopensAfterRemountRescan",    "PassFailsWhenQueryFails",
        "DisabledOnNonEmptyDirectory",  "RunsWhenOffloadFails"};
    return kNames[static_cast<int>(info.param)];
}

INSTANTIATE_TEST_SUITE_P(
    Reclaim, FileStorageReclaimTest,
    ::testing::Values(ReclaimCase::kRemoved, ReclaimCase::kRePut,
                      ReclaimCase::kRetriedTask, ReclaimCase::kSegmentLost,
                      ReclaimCase::kSegmentRemounted, ReclaimCase::kQueryFails,
                      ReclaimCase::kExistingData, ReclaimCase::kOffloadFails),
    ReclaimCaseName);

TEST_F(FileStorageTest, LocalStreamingRestoreExceedsStagingArenaCapacity) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    FileStorage storage(config, nullptr, "local");
    std::string value(20 * 1024 * 1024, 's');
    for (size_t i = 0; i < value.size(); ++i) value[i] = char(i % 251);
    PrepareStreamingObject(storage, "stream-key", value);
    ASSERT_TRUE(storage.SupportsLocalStreamingRead());
    std::vector<char> first(12 * 1024 * 1024), second(8 * 1024 * 1024);
    ASSERT_TRUE(storage.ReadLocalStreaming(
        {{"stream-key",
          value.size(),
          0,
          {{first.data(), first.size()}, {second.data(), second.size()}}}}));
    EXPECT_EQ(std::memcmp(first.data(), value.data(), first.size()), 0);
    EXPECT_EQ(
        std::memcmp(second.data(), value.data() + first.size(), second.size()),
        0);
}

TEST_F(FileStorageTest, LocalStreamingRangeAndInvalidRange) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    FileStorage storage(config, nullptr, "local");
    std::string value(12000, 'x');
    value.replace(300, 5, "hello");
    PrepareStreamingObject(storage, "range-key", value);
    std::array<char, 5> destination{};
    ASSERT_TRUE(storage.ReadLocalStreaming(
        {{"range-key",
          value.size(),
          300,
          {{destination.data(), destination.size()}}}}));
    EXPECT_EQ(std::string(destination.data(), destination.size()), "hello");
    destination.fill('z');
    auto invalid = storage.ReadLocalStreaming(
        {{"range-key",
          value.size(),
          value.size(),
          {{destination.data(), destination.size()}}}});
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(std::string(destination.data(), destination.size()), "zzzzz");
}

TEST_F(FileStorageTest, LocalStreamingRemainsOptIn) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    FileStorage storage(config, nullptr, "local");
    EXPECT_FALSE(storage.SupportsLocalStreamingRead());
    auto result = storage.ReadLocalStreaming({});
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
}

TEST_F(FileStorageTest, LocalStreamingPreflightsBatchAndRejectsOverlap) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    FileStorage storage(config, nullptr, "local");
    std::string value(12000, 's');
    PrepareStreamingObject(storage, "valid-key", value);
    std::array<char, 16> destination;
    destination.fill('z');
    auto bad_key = storage.ReadLocalStreaming(
        {{"valid-key", value.size(), 0, {{destination.data(), 8}}},
         {"missing-key", value.size(), 0, {{destination.data() + 8, 8}}}});
    ASSERT_FALSE(bad_key);
    EXPECT_EQ(bad_key.error(), ErrorCode::INVALID_KEY);
    EXPECT_EQ(std::string(destination.data(), 16), std::string(16, 'z'));
    auto overlap = storage.ReadLocalStreaming(
        {{"valid-key", value.size(), 0, {{destination.data(), 8}}},
         {"valid-key", value.size(), 8, {{destination.data() + 4, 8}}}});
    ASSERT_FALSE(overlap);
    EXPECT_EQ(overlap.error(), ErrorCode::NOT_SUPPORTED);
    auto null = storage.ReadLocalStreaming(
        {{"valid-key", value.size(), 0, {{nullptr, 1}}}});
    ASSERT_FALSE(null);
    EXPECT_EQ(null.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(storage.ReadLocalStreaming({}));
}

TEST_F(FileStorageTest, LocalStreamingDeduplicatesBucketFdsAndBoundsBuckets) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.max_outstanding = 8;
    FileStorage storage(config, nullptr, "local");

    // 80 keys sharing a single bucket must stream cleanly even when
    // max_outstanding == 8, because bucket sources are deduplicated. Give every
    // key a distinct deterministic payload so cross-key routing bugs fail.
    constexpr size_t kValueBytes = 137;
    std::vector<std::string> unique_values(80);
    std::vector<std::pair<std::string, std::string*>> same_bucket;
    same_bucket.reserve(80);
    for (size_t i = 0; i < 80; ++i) {
        unique_values[i].resize(kValueBytes);
        for (size_t b = 0; b < kValueBytes; ++b) {
            unique_values[i][b] =
                static_cast<char>((i * 53 + b * 17 + 11) % 251);
        }
        same_bucket.emplace_back("same-bucket-" + std::to_string(i),
                                 &unique_values[i]);
    }
    PrepareStreamingObjects(storage, same_bucket);
    std::vector<char> out(80 * kValueBytes, 'z');
    std::vector<FileStorage::LocalReadRequest> many_same_bucket;
    many_same_bucket.reserve(80);
    for (size_t i = 0; i < 80; ++i) {
        many_same_bucket.push_back(
            {same_bucket[i].first,
             kValueBytes,
             0,
             {{out.data() + i * kValueBytes, kValueBytes}}});
    }
    ASSERT_TRUE(storage.ReadLocalStreaming(many_same_bucket));
    for (size_t i = 0; i < 80; ++i) {
        EXPECT_EQ(std::string(out.data() + i * kValueBytes, kValueBytes),
                  unique_values[i])
            << "index=" << i;
    }

    // 9 distinct buckets exceed max_outstanding == 8 before copying; 8 distinct
    // buckets succeed with distinct per-bucket bytes verified.
    std::vector<std::string> bucket_values(9);
    std::vector<FileStorage::LocalReadRequest> distinct_buckets;
    std::array<char, 9 * 19> bucket_dest;
    bucket_dest.fill('z');
    for (size_t i = 0; i < 9; ++i) {
        bucket_values[i].resize(64);
        for (size_t b = 0; b < 64; ++b) {
            bucket_values[i][b] = static_cast<char>('A' + ((i * 7 + b) % 23));
        }
        const std::string key = "distinct-bucket-" + std::to_string(i);
        OffloadStreamingObject(storage, key, bucket_values[i]);
        distinct_buckets.push_back({key,
                                    bucket_values[i].size(),
                                    5,
                                    {{bucket_dest.data() + i * 19, 19}}});
    }
    auto rejected = storage.ReadLocalStreaming(distinct_buckets);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(std::string(bucket_dest.data(), bucket_dest.size()),
              std::string(bucket_dest.size(), 'z'));
    distinct_buckets.pop_back();
    ASSERT_TRUE(storage.ReadLocalStreaming(distinct_buckets));
    for (size_t i = 0; i < 8; ++i) {
        EXPECT_EQ(std::string(bucket_dest.data() + i * 19, 19),
                  bucket_values[i].substr(5, 19))
            << "bucket=" << i;
    }
    EXPECT_EQ(std::string(bucket_dest.data() + 8 * 19, 19),
              std::string(19, 'z'));
}

TEST_F(FileStorageTest, LocalStreamingRejectsWhenDiskFenced) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    FileStorage storage(config, nullptr, "local");
    std::string value(4096, 'f');
    PrepareStreamingObject(storage, "fenced-key", value);
    SetDiskFenced(storage, true);
    std::array<char, 16> destination;
    destination.fill('z');
    auto result = storage.ReadLocalStreaming(
        {{"fenced-key", value.size(), 0, {{destination.data(), 16}}}});
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(std::string(destination.data(), 16), std::string(16, 'z'));
}

TEST_F(FileStorageTest, LocalStreamingPlanLimitsReturnNoAvailableHandle) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 4096;
    config.streaming_read.max_chunks = 2;
    config.streaming_read.max_fragments = 1;
    FileStorage storage(config, nullptr, "local");
    std::string value(16384, 'p');
    PrepareStreamingObject(storage, "plan-limit-key", value);

    std::vector<char> big_dest(16384, 'z');
    auto too_many_chunks =
        storage.ReadLocalStreaming({{"plan-limit-key",
                                     value.size(),
                                     0,
                                     {{big_dest.data(), big_dest.size()}}}});
    ASSERT_FALSE(too_many_chunks);
    EXPECT_EQ(too_many_chunks.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(big_dest.front(), 'z');

    std::array<char, 8> frag_a, frag_b;
    frag_a.fill('z');
    frag_b.fill('z');
    auto too_many_fragments = storage.ReadLocalStreaming(
        {{"plan-limit-key",
          value.size(),
          0,
          {{frag_a.data(), frag_a.size()}, {frag_b.data(), frag_b.size()}}}});
    ASSERT_FALSE(too_many_fragments);
    EXPECT_EQ(too_many_fragments.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_EQ(std::string(frag_a.data(), 8), std::string(8, 'z'));

    // Invalid destination parameters (nullptr) must return INVALID_PARAMS even
    // when another slice overlaps the staging arena or the batch exceeds
    // max_fragments, while staging-arena overlap returns NOT_SUPPORTED for
    // fallback and zero-length slices do not consume fragment budget.
    auto invalid_beats_limit = storage.ReadLocalStreaming(
        {{"plan-limit-key",
          value.size(),
          0,
          {{StagingArenaBaseForTest(storage), 8}}},
         {"plan-limit-key", value.size(), 0, {{nullptr, 8}}}});
    ASSERT_FALSE(invalid_beats_limit);
    EXPECT_EQ(invalid_beats_limit.error(), ErrorCode::INVALID_PARAMS);

    auto alias_beats_limit = storage.ReadLocalStreaming(
        {{"plan-limit-key", value.size(), 0, {{frag_a.data(), frag_a.size()}}},
         {"plan-limit-key",
          value.size(),
          0,
          {{StagingArenaBaseForTest(storage), 8}}}});
    ASSERT_FALSE(alias_beats_limit);
    EXPECT_EQ(alias_beats_limit.error(), ErrorCode::NOT_SUPPORTED);

    ASSERT_TRUE(storage.ReadLocalStreaming(
        {{"plan-limit-key", value.size(), 0, {{frag_a.data(), 0}}},
         {"plan-limit-key", value.size(), 0, {{frag_b.data(), 0}}},
         {"plan-limit-key", value.size(), 0, {{nullptr, 0}}}}));
}

TEST_F(FileStorageTest, LocalStreamingReapsExpiredRemoteLease) {
    FileStorageConfig config;
    config.storage_filepath = data_path;
    config.local_buffer_size = 1024 * 1024;
    config.client_buffer_gc_ttl_ms = 5000;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 512 * 1024;
    config.streaming_read.slots = 1;
    FileStorage storage(config, nullptr, "local");
    std::string value(768 * 1024, 'r');
    for (size_t i = 0; i < value.size(); ++i) value[i] = char(i % 251);
    PrepareStreamingObject(storage, "lease-reap-key", value);

    // Exhaust the staging arena with a remote lease, then expire it without
    // running the background GC thread.
    auto lease = storage.BatchGet({"lease-reap-key"},
                                  {static_cast<int64_t>(value.size())});
    ASSERT_TRUE(lease);
    ASSERT_TRUE(ExpireClientBufferBatch(storage, lease->batch_id));

    std::vector<char> destination(value.size(), 'z');
    ASSERT_TRUE(storage.ReadLocalStreaming(
        {{"lease-reap-key",
          value.size(),
          0,
          {{destination.data(), destination.size()}}}}));
    EXPECT_EQ(std::memcmp(destination.data(), value.data(), value.size()), 0);
}

TEST_F(FileStorageTest, LocalStreamingOverlapBeatsPlanLimitAndSmallBatchSlots) {
    const std::string overlap_dir = data_path + "/overlap";
    const std::string multi_dir = data_path + "/multi";
    ASSERT_TRUE(fs::create_directories(overlap_dir));
    ASSERT_TRUE(fs::create_directories(multi_dir));
    std::string value(4096, 'm');

    {
        FileStorageConfig config;
        config.storage_filepath = overlap_dir;
        config.local_buffer_size = 512 * 1024;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 512 * 1024;
        config.streaming_read.slots = 1;
        config.streaming_read.max_chunks = 1;
        FileStorage storage(config, nullptr, "local");
        PrepareStreamingObjects(storage,
                                {{"small-a", &value}, {"small-b", &value}});

        // Overlapping destinations return NOT_SUPPORTED even when the batch
        // also exceeds max_chunks so RealClient falls back to the sequential
        // restore path.
        std::array<char, 8192> overlap_buf;
        overlap_buf.fill('z');
        auto overlap = storage.ReadLocalStreaming(
            {{"small-a", value.size(), 0, {{overlap_buf.data(), value.size()}}},
             {"small-b",
              value.size(),
              0,
              {{overlap_buf.data() + 1024, value.size()}}}});
        ASSERT_FALSE(overlap);
        EXPECT_EQ(overlap.error(), ErrorCode::NOT_SUPPORTED);
        EXPECT_EQ(overlap_buf[0], 'z');
    }

    {
        // A multi-object batch under partial staging pressure degrades
        // gracefully to the remaining free slot instead of failing when a
        // live 512 KiB remote lease occupies half of the 1 MiB arena.
        FileStorageConfig config;
        config.storage_filepath = multi_dir;
        config.local_buffer_size = 1024 * 1024;
        config.client_buffer_gc_ttl_ms = 60000;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 512 * 1024;
        config.streaming_read.slots = 2;
        config.streaming_read.max_chunks = 4;
        FileStorage multi(config, nullptr, "local");
        std::string occupy_value(512 * 1024, 'o');
        PrepareStreamingObjects(multi, {{"occupy-slot", &occupy_value},
                                        {"multi-a", &value},
                                        {"multi-b", &value}});
        auto lease = multi.BatchGet(
            {"occupy-slot"}, {static_cast<int64_t>(occupy_value.size())});
        ASSERT_TRUE(lease);
        std::vector<char> out_a(value.size(), 'z'), out_b(value.size(), 'z');
        ASSERT_TRUE(multi.ReadLocalStreaming(
            {{"multi-a", value.size(), 0, {{out_a.data(), out_a.size()}}},
             {"multi-b", value.size(), 0, {{out_b.data(), out_b.size()}}}}));
        EXPECT_EQ(std::string(out_a.data(), out_a.size()), value);
        EXPECT_EQ(std::string(out_b.data(), out_b.size()), value);
        EXPECT_TRUE(multi.ReleaseBuffer(lease->batch_id));
    }
}

TEST_F(FileStorageTest, LocalStreamingDefersReadPoolUntilNeeded) {
    const std::string posix_dir = data_path + "/lazy-posix";
    ASSERT_TRUE(fs::create_directories(posix_dir));
    std::string value(4096, 'l');

    FileStorageConfig config;
    config.storage_filepath = posix_dir;
    config.local_buffer_size = 8 * 1024 * 1024;
    config.streaming_read.enabled = true;
    FileStorage storage(config, nullptr, "local");
    EXPECT_TRUE(storage.SupportsLocalStreamingRead());
    EXPECT_FALSE(HasStreamingReadPool(storage));
    PrepareStreamingObject(storage, "lazy-posix-key", value);
    std::vector<char> out(value.size(), 'z');
    ASSERT_TRUE(storage.ReadLocalStreaming(
        {{"lazy-posix-key", value.size(), 0, {{out.data(), out.size()}}}}));
    EXPECT_EQ(std::string(out.data(), out.size()), value);
    EXPECT_TRUE(HasStreamingReadPool(storage));
    ASSERT_TRUE(storage.Shutdown());
    EXPECT_FALSE(HasStreamingReadPool(storage));
    EXPECT_FALSE(storage.SupportsLocalStreamingRead());
    auto after_shutdown = storage.ReadLocalStreaming(
        {{"lazy-posix-key", value.size(), 0, {{out.data(), out.size()}}}});
    ASSERT_FALSE(after_shutdown);
    EXPECT_EQ(after_shutdown.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST_F(FileStorageTest,
       LocalStreamingConcurrentReadersLiveOverflowTruncationAndShutdown) {
    // 1) Live unexpired remote leases occupying 100% of the arena return
    // NO_AVAILABLE_HANDLE so RealClient can fall back cleanly; zero-length
    // requests still succeed and update ops.
    {
        const std::string overflow_dir = data_path + "/live-overflow";
        ASSERT_TRUE(fs::create_directories(overflow_dir));
        SsdMetric metric;
        FileStorageConfig config;
        config.storage_filepath = overflow_dir;
        config.local_buffer_size = 1024 * 1024;
        config.client_buffer_gc_ttl_ms = 60000;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 512 * 1024;
        config.streaming_read.slots = 2;
        FileStorage storage(config, nullptr, "local", &metric);

        std::string half_a(512 * 1024, 'A'), half_b(512 * 1024, 'B');
        PrepareStreamingObjects(storage,
                                {{"live-a", &half_a}, {"live-b", &half_b}});
        auto lease_a =
            storage.BatchGet({"live-a"}, {static_cast<int64_t>(half_a.size())});
        auto lease_b =
            storage.BatchGet({"live-b"}, {static_cast<int64_t>(half_b.size())});
        ASSERT_TRUE(lease_a);
        ASSERT_TRUE(lease_b);

        std::vector<char> out(4096, 'z');
        auto overflow = storage.ReadLocalStreaming(
            {{"live-a", half_a.size(), 0, {{out.data(), out.size()}}}});
        ASSERT_FALSE(overflow);
        EXPECT_EQ(overflow.error(), ErrorCode::NO_AVAILABLE_HANDLE);

        // Zero-length slice / zero-payload read succeeds without needing a slot
        // and increments ssd_read_ops.
        const int64_t ops_before = metric.ssd_read_ops.value();
        ASSERT_TRUE(storage.ReadLocalStreaming(
            {{"live-a", half_a.size(), 128, {{nullptr, 0}, {out.data(), 0}}}}));
        EXPECT_EQ(metric.ssd_read_ops.value() - ops_before, 1);

        EXPECT_TRUE(storage.ReleaseBuffer(lease_a->batch_id));
        EXPECT_TRUE(storage.ReleaseBuffer(lease_b->batch_id));
    }

    // 2) Concurrent multi-threaded readers sharing a 2-slot arena + concurrent
    // Shutdown() drain without UAF or cross-talk.
    {
        const std::string conc_dir = data_path + "/concurrent-stream";
        ASSERT_TRUE(fs::create_directories(conc_dir));
        FileStorageConfig config;
        config.storage_filepath = conc_dir;
        config.local_buffer_size = 256 * 1024;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 64 * 1024;
        config.streaming_read.slots = 2;
        config.streaming_read.read_workers = 4;
        FileStorage storage(config, nullptr, "local");
        ASSERT_TRUE(InitStorageBackend(storage));

        constexpr size_t kKeys = 8;
        constexpr size_t kBytes = 300 * 1024 + 73;
        std::vector<std::string> payloads(kKeys);
        for (size_t k = 0; k < kKeys; ++k) {
            payloads[k].resize(kBytes);
            for (size_t i = 0; i < kBytes; ++i) {
                payloads[k][i] = static_cast<char>((k * 61 + i * 29 + 3) % 251);
            }
            OffloadStreamingObject(storage, "conc-" + std::to_string(k),
                                   payloads[k]);
        }

        std::vector<std::future<void>> workers;
        for (size_t t = 0; t < kKeys; ++t) {
            workers.push_back(std::async(std::launch::async, [&, t] {
                for (size_t iter = 0; iter < 6; ++iter) {
                    std::vector<char> buf(kBytes, '\0');
                    auto res = storage.ReadLocalStreaming(
                        {{"conc-" + std::to_string(t),
                          kBytes,
                          0,
                          {{buf.data(), 111111},
                           {buf.data() + 111111, kBytes - 111111}}}});
                    if (res) {
                        EXPECT_EQ(
                            std::memcmp(buf.data(), payloads[t].data(), kBytes),
                            0);
                    } else {
                        // Under extreme slot contention, NO_AVAILABLE_HANDLE is
                        // the only allowed transient rejection before Shutdown.
                        EXPECT_EQ(res.error(), ErrorCode::NO_AVAILABLE_HANDLE);
                    }
                }
            }));
        }
        for (auto& w : workers) w.get();

        // Race active streaming loop against Shutdown() with an RAII scope
        // guard clearing keep_running so an assertion failure can never hang.
        std::atomic<bool> keep_running{true};
        std::promise<void> first_read_done;
        std::once_flag first_read_flag;
        auto racer = std::async(std::launch::async, [&] {
            std::vector<char> buf(kBytes, '\0');
            while (keep_running.load(std::memory_order_relaxed)) {
                auto res = storage.ReadLocalStreaming(
                    {{"conc-0", kBytes, 0, {{buf.data(), kBytes}}}});
                std::call_once(first_read_flag,
                               [&] { first_read_done.set_value(); });
                if (res) {
                    EXPECT_EQ(
                        std::memcmp(buf.data(), payloads[0].data(), kBytes), 0);
                } else {
                    EXPECT_EQ(res.error(),
                              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
                    break;
                }
            }
        });
        struct ScopedRacerCleanup {
            std::atomic<bool>& flag;
            std::future<void>& task;
            ~ScopedRacerCleanup() {
                flag.store(false, std::memory_order_relaxed);
                if (task.valid()) task.wait();
            }
        } racer_cleanup{keep_running, racer};
        ASSERT_EQ(
            first_read_done.get_future().wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
        ASSERT_TRUE(storage.Shutdown());
        keep_running.store(false, std::memory_order_relaxed);
        racer.get();
    }

    // 3) Pre-open truncation on a bucket file is rejected by
    // OpenPosixReadSource fstat validation and surfaces FILE_READ_FAIL cleanly.
    {
        const std::string trunc_dir = data_path + "/truncated-bucket";
        ASSERT_TRUE(fs::create_directories(trunc_dir));
        FileStorageConfig config;
        config.storage_filepath = trunc_dir;
        config.local_buffer_size = 512 * 1024;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 4096;
        config.streaming_read.slots = 2;
        FileStorage storage(config, nullptr, "local");

        std::string payload(32768, 'T');
        PrepareStreamingObject(storage, "trunc-key", payload);

        bool truncated = false;
        for (const auto& entry : fs::directory_iterator(trunc_dir)) {
            if (entry.path().extension() == ".bucket") {
                fs::resize_file(entry.path(), 6000);
                truncated = true;
            }
        }
        ASSERT_TRUE(truncated);
        std::vector<char> out(payload.size(), 'z');
        auto failed = storage.ReadLocalStreaming(
            {{"trunc-key", payload.size(), 0, {{out.data(), out.size()}}}});
        ASSERT_FALSE(failed);
        EXPECT_EQ(failed.error(), ErrorCode::FILE_READ_FAIL);
        EXPECT_EQ(ActiveStreamingSourcesForTest(storage), 0u);
    }

    // 4) True post-open mid-read truncation on a multi-chunk bucket file:
    // gate GetOrCreateStreamingReadsLocked() until OpenPosixReadSource has
    // passed fstat and reserved all staging slots, then truncate the .bucket
    // file to value_file_offset + 6000 so chunk #0 (4096 B) completes while
    // chunk #1 hits a real pread short read in flight, draining all slots and
    // source credits cleanly.
    {
        const std::string post_trunc_dir = data_path + "/post-open-truncated";
        ASSERT_TRUE(fs::create_directories(post_trunc_dir));
        FileStorageConfig config;
        config.storage_filepath = post_trunc_dir;
        config.local_buffer_size = 8192;
        config.streaming_read.enabled = true;
        config.streaming_read.slot_bytes = 4096;
        config.streaming_read.slots = 2;
        FileStorage storage(config, nullptr, "local");

        std::string payload(32768, '\0');
        for (size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<char>((i * 41 + 13) % 251);
        }
        PrepareStreamingObject(storage, "post-trunc-key", payload);

        fs::path bucket_path;
        size_t value_offset = 0;
        for (const auto& entry : fs::directory_iterator(post_trunc_dir)) {
            if (entry.path().extension() == ".bucket") {
                bucket_path = entry.path();
                const auto file_size = fs::file_size(bucket_path);
                ASSERT_GE(file_size, payload.size());
                std::string raw(file_size, '\0');
                const int fd = ::open(bucket_path.c_str(), O_RDONLY);
                ASSERT_GE(fd, 0);
                ASSERT_EQ(::pread(fd, raw.data(), raw.size(), 0),
                          static_cast<ssize_t>(raw.size()));
                ::close(fd);
                const auto pos = raw.find(payload);
                ASSERT_NE(pos, std::string::npos);
                value_offset = pos;
            }
        }
        ASSERT_FALSE(bucket_path.empty());

        std::vector<char> out(payload.size(), 'z');
        std::future<tl::expected<void, ErrorCode>> reader;
        auto init_gate = LockStreamingInitForTest(storage);
        reader = std::async(std::launch::async, [&] {
            return storage.ReadLocalStreaming({{"post-trunc-key",
                                                payload.size(),
                                                0,
                                                {{out.data(), out.size()}}}});
        });

        // Once both 4 KiB slots are allocated from the 8 KiB staging arena,
        // ReadLocalStreaming has already passed OpenPosixReadSource and is
        // parked on streaming_init_mutex_ right before pipeline->Start().
        const auto wait_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (CanAllocateStagingBytesForTest(storage, 1) &&
               std::chrono::steady_clock::now() < wait_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        EXPECT_FALSE(CanAllocateStagingBytesForTest(storage, 1));
        EXPECT_EQ(ActiveStreamingSourcesForTest(storage), 1u);

        fs::resize_file(bucket_path, value_offset + 6000);
        init_gate.unlock();

        auto failed = reader.get();
        ASSERT_FALSE(failed);
        EXPECT_EQ(failed.error(), ErrorCode::FILE_READ_FAIL);
        EXPECT_EQ(ActiveStreamingSourcesForTest(storage), 0u);
        EXPECT_TRUE(CanAllocateStagingBytesForTest(storage, 8192));
    }
}

TEST_F(FileStorageTest,
       LocalStreamingSmallReadSucceedsAndLargeReadFallsBackUnderFragmentation) {
    const std::string frag_dir = data_path + "/fragmented-arena";
    ASSERT_TRUE(fs::create_directories(frag_dir));
    FileStorageConfig config;
    config.storage_filepath = frag_dir;
    config.local_buffer_size = 2 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 1024 * 1024;
    config.streaming_read.slots = 1;
    FileStorage storage(config, nullptr, "local");

    std::string small_val(4096, '\0');
    for (size_t i = 0; i < small_val.size(); ++i) {
        small_val[i] = static_cast<char>((i * 37 + 9) % 251);
    }
    std::string big_val(512 * 1024, 'L');
    PrepareStreamingObjects(
        storage, {{"frag-small", &small_val}, {"frag-big", &big_val}});

    // Fragment the 2 MiB staging arena into alternating 64 KiB live blocks and
    // 64 KiB free holes so no 1 MiB or 512 KiB contiguous block exists.
    std::vector<BufferHandle> all_blocks;
    while (auto h = AllocateStagingBufferForTest(storage, 64 * 1024)) {
        all_blocks.push_back(std::move(*h));
    }
    ASSERT_GE(all_blocks.size(), 16u);
    std::vector<BufferHandle> pinned_even;
    for (size_t i = 0; i < all_blocks.size(); i += 2) {
        pinned_even.push_back(std::move(all_blocks[i]));
    }
    all_blocks.clear();
    ASSERT_FALSE(CanAllocateStagingBytesForTest(storage, 1024 * 1024));
    ASSERT_FALSE(CanAllocateStagingBytesForTest(storage, 512 * 1024));

    // A 4 KiB read allocates min(slot_bytes, 4 KiB) = 4 KiB and succeeds!
    std::vector<char> small_out(small_val.size(), '\0');
    auto small_res =
        storage.ReadLocalStreaming({{"frag-small",
                                     small_val.size(),
                                     0,
                                     {{small_out.data(), small_out.size()}}}});
    ASSERT_TRUE(small_res.has_value()) << small_res.error();
    EXPECT_EQ(std::memcmp(small_out.data(), small_val.data(), small_val.size()),
              0);

    // A 512 KiB single-chunk read cannot allocate a 512 KiB contiguous slot
    // under 64 KiB holes and returns NO_AVAILABLE_HANDLE (fallback code) rather
    // than BUFFER_OVERFLOW.
    std::vector<char> big_out(big_val.size(), '\0');
    auto big_res = storage.ReadLocalStreaming(
        {{"frag-big", big_val.size(), 0, {{big_out.data(), big_out.size()}}}});
    ASSERT_FALSE(big_res.has_value());
    EXPECT_EQ(big_res.error(), ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST_F(FileStorageTest, LocalStreamingCoalescesThousandSmallObjectsInBucket) {
    const std::string batch_dir = data_path + "/coalesced-small-batch";
    ASSERT_TRUE(fs::create_directories(batch_dir));
    FileStorageConfig config;
    config.storage_filepath = batch_dir;
    config.local_buffer_size = 4 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 1024 * 1024;
    config.streaming_read.slots = 4;
    FileStorage storage(config, nullptr, "local");

    BucketBackendConfig bucket_cfg;
    // Linux pwritev caps iovecs at IOV_MAX (1024 = 512 key+value pairs per
    // bucket), matching BucketBackendConfig's default 500 keys per bucket so
    // 1000 x 16 KiB objects pack into 2 buckets (~8 MiB each) and coalesce
    // from 1000 reads down to 16 ~1 MiB reads.
    bucket_cfg.bucket_keys_limit = 500;
    bucket_cfg.bucket_size_limit = 32 * 1024 * 1024;
    auto backend = std::make_shared<BucketStorageBackend>(config, bucket_cfg);
    ASSERT_TRUE(backend->Init());
    SetStorageBackendForTest(storage, backend);

    constexpr size_t kNumKeys = 1000;
    constexpr size_t kValBytes = 16 * 1024;
    std::vector<std::string> payloads(kNumKeys);
    std::unordered_map<std::string, std::vector<Slice>> offload_batch_first;
    std::unordered_map<std::string, std::vector<Slice>> offload_batch_second;
    offload_batch_first.reserve(500);
    offload_batch_second.reserve(500);
    for (size_t i = 0; i < kNumKeys; ++i) {
        payloads[i].resize(kValBytes);
        for (size_t b = 0; b < kValBytes; b += 64) {
            payloads[i][b] = static_cast<char>((i * 47 + b + 3) % 251);
        }
        payloads[i].back() = static_cast<char>((i * 19 + 7) % 251);
        auto& target_batch =
            i < 500 ? offload_batch_first : offload_batch_second;
        target_batch.emplace(
            "small-key-" + std::to_string(i),
            std::vector<Slice>{{payloads[i].data(), kValBytes}});
    }
    ASSERT_TRUE(backend->BatchOffload(offload_batch_first, nullptr));
    ASSERT_TRUE(backend->BatchOffload(offload_batch_second, nullptr));

    size_t bucket_count = 0;
    for (const auto& entry : fs::directory_iterator(batch_dir)) {
        if (entry.path().extension() == ".bucket") ++bucket_count;
    }
    EXPECT_EQ(bucket_count, 2u);

    // Issue in scrambled order (simulating unordered_map iteration in
    // batch_get_into) and verify all 1000 x 16 KiB payloads match exactly.
    std::vector<char> out(kNumKeys * kValBytes, '\0');
    std::vector<FileStorage::LocalReadRequest> requests;
    requests.reserve(kNumKeys);
    for (size_t step = 0; step < kNumKeys; ++step) {
        const size_t idx = (step * 397 + 23) % kNumKeys;
        requests.push_back({"small-key-" + std::to_string(idx),
                            kValBytes,
                            0,
                            {{out.data() + idx * kValBytes, kValBytes}}});
    }
    ASSERT_TRUE(storage.ReadLocalStreaming(requests));
    for (size_t i = 0; i < kNumKeys; ++i) {
        ASSERT_EQ(std::memcmp(out.data() + i * kValBytes, payloads[i].data(),
                              kValBytes),
                  0)
            << "key=" << i;
    }
}

TEST_F(FileStorageTest,
       LocalStreamingRacesConcurrentDeleteBucketAndEvictionWithoutOrphans) {
    const std::string race_dir = data_path + "/stream-delete-race";
    ASSERT_TRUE(fs::create_directories(race_dir));
    FileStorageConfig config;
    config.storage_filepath = race_dir;
    config.local_buffer_size = 8192;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 4096;
    config.streaming_read.slots = 2;
    FileStorage storage(config, nullptr, "local");

    class AcquireNotifyingBucketBackend final : public BucketStorageBackend {
       public:
        using BucketStorageBackend::BucketStorageBackend;
        tl::expected<AcquiredReadSources, ErrorCode> AcquireReadSources(
            const std::vector<ReadSourceRequest>& requests,
            const std::function<bool(size_t)>& reserve_sources) override {
            auto res = BucketStorageBackend::AcquireReadSources(
                requests, reserve_sources);
            if (res.has_value()) {
                acquired_count.fetch_add(1, std::memory_order_release);
            }
            return res;
        }
        std::atomic<size_t> acquired_count{0};
    };

    BucketBackendConfig bucket_cfg;
    bucket_cfg.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_cfg.bucket_size_limit = 32 * 1024;
    // Allow two ~32 KiB buckets, so a third ~32 KiB bucket evicts the first.
    bucket_cfg.max_total_size = 75 * 1024;
    auto backend =
        std::make_shared<AcquireNotifyingBucketBackend>(config, bucket_cfg);
    ASSERT_TRUE(backend->Init());
    SetStorageBackendForTest(storage, backend);

    std::string val_evict(32 * 1024, '\0');
    std::string val_idle(32 * 1024, 'I');
    std::string val_delete(32 * 1024, '\0');
    std::string val_filler(32 * 1024, 'F');
    for (size_t i = 0; i < val_evict.size(); ++i) {
        val_evict[i] = static_cast<char>((i * 29 + 5) % 251);
        val_delete[i] = static_cast<char>((i * 61 + 17) % 251);
    }
    ASSERT_TRUE(backend->BatchOffload(
        {{"race-evict", {{val_evict.data(), val_evict.size()}}}}, nullptr));
    ASSERT_TRUE(backend->BatchOffload(
        {{"race-idle", {{val_idle.data(), val_idle.size()}}}}, nullptr));

    // 1) Pause ReadLocalStreaming on "race-evict" after AcquireReadSources has
    // opened the .bucket fd and released BucketReadGuard, declaring `reader`
    // before `init_gate` so early assertion returns always unlock `init_gate`
    // first.
    std::vector<char> out_evict(val_evict.size(), '\0');
    {
        std::future<tl::expected<void, ErrorCode>> reader;
        auto init_gate = LockStreamingInitForTest(storage);
        reader = std::async(std::launch::async, [&] {
            return storage.ReadLocalStreaming(
                {{"race-evict",
                  val_evict.size(),
                  0,
                  {{out_evict.data(), out_evict.size()}}}});
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (backend->acquired_count.load(std::memory_order_acquire) < 1u &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        ASSERT_EQ(backend->acquired_count.load(std::memory_order_acquire), 1u);

        // Because "race-evict" is still pinned open by `reader`, unlinking it
        // does not free its 32 KiB data blocks yet; to stay within the 75 KiB
        // quota when writing "race-filler", PrepareEviction unlinks
        // "race-evict" immediately AND evicts "race-idle" to reclaim real disk
        // space.
        std::vector<std::string> evicted;
        const auto evict_start = std::chrono::steady_clock::now();
        ASSERT_TRUE(backend->BatchOffload(
            {{"race-filler", {{val_filler.data(), val_filler.size()}}}},
            nullptr,
            [&](const std::vector<std::string>& keys)
                -> tl::expected<void, ErrorCode> {
                evicted.insert(evicted.end(), keys.begin(), keys.end());
                return {};
            }));
        EXPECT_LT(std::chrono::steady_clock::now() - evict_start,
                  std::chrono::seconds(2));
        EXPECT_EQ(evicted,
                  (std::vector<std::string>{"race-evict", "race-idle"}));
        EXPECT_FALSE(*backend->IsExist("race-evict"));
        EXPECT_FALSE(*backend->IsExist("race-idle"));
        auto meta_during = backend->GetStoreMetadata();
        ASSERT_TRUE(meta_during.has_value());
        EXPECT_GT(meta_during->total_size, 64 * 1024);

        init_gate.unlock();
        auto res = reader.get();
        ASSERT_TRUE(res.has_value()) << res.error();
        EXPECT_EQ(
            std::memcmp(out_evict.data(), val_evict.data(), val_evict.size()),
            0);
    }

    // Once `reader` closed the unlinked fd, its 32 KiB quota is released so
    // "race-delete" fits alongside "race-filler" with zero eviction.
    auto meta_after_close = backend->GetStoreMetadata();
    ASSERT_TRUE(meta_after_close.has_value());
    EXPECT_LT(meta_after_close->total_size, 40 * 1024);
    std::vector<std::string> unexpected_evicted;
    ASSERT_TRUE(backend->BatchOffload(
        {{"race-delete", {{val_delete.data(), val_delete.size()}}}}, nullptr,
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            unexpected_evicted.insert(unexpected_evicted.end(), keys.begin(),
                                      keys.end());
            return {};
        }));
    EXPECT_TRUE(unexpected_evicted.empty());
    EXPECT_TRUE(*backend->IsExist("race-filler"));

    // 2) Pause a second stream (creating a fresh FileStorage over the existing
    // backend so streaming_reads_ is uninitialized again) and race concurrent
    // DeleteBucket("race-delete").
    FileStorage storage2(config, nullptr, "local");
    SetStorageBackendForTest(storage2, backend);
    std::unordered_map<std::string, StorageObjectMetadata> meta_del;
    ASSERT_TRUE(backend->BatchQuery({"race-delete"}, meta_del));
    const int64_t del_bucket_id = meta_del.at("race-delete").bucket_id;

    std::vector<char> out_delete(val_delete.size(), '\0');
    {
        std::future<tl::expected<void, ErrorCode>> reader;
        auto init_gate = LockStreamingInitForTest(storage2);
        reader = std::async(std::launch::async, [&] {
            return storage2.ReadLocalStreaming(
                {{"race-delete",
                  val_delete.size(),
                  0,
                  {{out_delete.data(), out_delete.size()}}}});
        });
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (backend->acquired_count.load(std::memory_order_acquire) < 2u &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        ASSERT_EQ(backend->acquired_count.load(std::memory_order_acquire), 2u);

        const auto del_start = std::chrono::steady_clock::now();
        ASSERT_TRUE(backend->DeleteBucket(del_bucket_id));
        EXPECT_LT(std::chrono::steady_clock::now() - del_start,
                  std::chrono::seconds(2));
        EXPECT_FALSE(*backend->IsExist("race-delete"));

        init_gate.unlock();
        auto res = reader.get();
        ASSERT_TRUE(res.has_value()) << res.error();
        EXPECT_EQ(std::memcmp(out_delete.data(), val_delete.data(),
                              val_delete.size()),
                  0);
    }

    // Only "race-filler"'s .bucket and .meta remain — zero orphan files.
    size_t bucket_files = 0;
    size_t meta_files = 0;
    for (const auto& entry : fs::directory_iterator(race_dir)) {
        if (entry.path().extension() == ".bucket") ++bucket_files;
        if (entry.path().extension() == ".meta") ++meta_files;
    }
    EXPECT_EQ(bucket_files, 1u);
    EXPECT_EQ(meta_files, 1u);
}

TEST_F(FileStorageTest, LocalStreamingSupportsAlignedDirectBuckets) {
    const std::string aligned_dir = data_path + "/aligned-direct-stream";
    ASSERT_TRUE(fs::create_directories(aligned_dir));
    FileStorageConfig config;
    config.storage_filepath = aligned_dir;
    config.local_buffer_size = 4 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 64 * 1024;
    config.streaming_read.slots = 2;
    FileStorage storage(config, nullptr, "local");

    BucketBackendConfig bucket_cfg;
    bucket_cfg.aligned_direct_write = true;
    bucket_cfg.bucket_keys_limit = 64;
    bucket_cfg.bucket_size_limit = 4 * 1024 * 1024;
    auto backend = std::make_shared<BucketStorageBackend>(config, bucket_cfg);
    ASSERT_TRUE(backend->Init());
    SetStorageBackendForTest(storage, backend);

    std::unordered_map<std::string, std::string> payloads;
    std::unordered_map<std::string, std::vector<Slice>> batch;
    for (int i = 0; i < 6; ++i) {
        std::string key = "aligned-key-" + std::to_string(i);
        // Unaligned payload sizes exercise 4 KiB key/value block padding in
        // BuildAlignedDirectBucket alongside CoalesceReadPlan.
        std::string val(5000 + i * 777, '\0');
        for (size_t j = 0; j < val.size(); ++j) {
            val[j] = static_cast<char>((i * 41 + j * 13 + 3) % 251);
        }
        auto& stored = payloads[key] = std::move(val);
        batch.emplace(key, std::vector<Slice>{{stored.data(), stored.size()}});
    }
    ASSERT_TRUE(backend->BatchOffload(batch, nullptr));

    // Coalesced multi-object read in scrambled key order + ranged read.
    std::vector<std::string> out_bufs(6);
    std::vector<FileStorage::LocalReadRequest> reqs;
    const std::array<int, 6> order{4, 1, 5, 0, 3, 2};
    for (size_t idx = 0; idx < order.size(); ++idx) {
        const std::string key = "aligned-key-" + std::to_string(order[idx]);
        const auto& expected = payloads.at(key);
        out_bufs[idx].assign(expected.size(), '\0');
        reqs.push_back({key,
                        expected.size(),
                        0,
                        {{out_bufs[idx].data(), expected.size()}}});
    }
    auto res = storage.ReadLocalStreaming(reqs);
    ASSERT_TRUE(res.has_value()) << res.error();
    for (size_t idx = 0; idx < order.size(); ++idx) {
        const std::string key = "aligned-key-" + std::to_string(order[idx]);
        EXPECT_EQ(out_bufs[idx], payloads.at(key)) << key;
    }

    std::string range_out(1500, '\0');
    auto range_res =
        storage.ReadLocalStreaming({{"aligned-key-3",
                                     payloads.at("aligned-key-3").size(),
                                     1234,
                                     {{range_out.data(), range_out.size()}}}});
    ASSERT_TRUE(range_res.has_value()) << range_res.error();
    EXPECT_EQ(range_out, payloads.at("aligned-key-3").substr(1234, 1500));
}

TEST_F(FileStorageTest,
       LocalStreamingUnlinkedOpenBucketEnforcesPhysicalCapUntilFdCloses) {
    const std::string phys_dir = data_path + "/stream-phys-cap";
    ASSERT_TRUE(fs::create_directories(phys_dir));
    FileStorageConfig config;
    config.storage_filepath = phys_dir;
    config.local_buffer_size = 2 * 1024 * 1024;
    config.streaming_read.enabled = true;
    config.streaming_read.slot_bytes = 64 * 1024;
    config.streaming_read.slots = 2;

    BucketBackendConfig bucket_cfg;
    bucket_cfg.eviction_policy = BucketEvictionPolicy::FIFO;
    bucket_cfg.bucket_size_limit = 64 * 1024;
    // Generous logical quota so ONLY max_physical_bytes (ActualDiskBytesUsed +
    // phys_over_cap) gates incoming writes.
    bucket_cfg.max_total_size = 10 * 1024 * 1024;
    bucket_cfg.max_physical_bytes = 96 * 1024;
    bucket_cfg.disk_scan_cache_ms = 0;
    auto backend = std::make_shared<BucketStorageBackend>(config, bucket_cfg);
    ASSERT_TRUE(backend->Init());

    std::string p1(40 * 1024, 'A');
    std::string p2(40 * 1024, 'B');
    std::string p3(40 * 1024, 'C');
    ASSERT_TRUE(backend->BatchOffload({{"phys-k1", {{p1.data(), p1.size()}}}},
                                      nullptr));
    ASSERT_TRUE(backend->BatchOffload({{"phys-k2", {{p2.data(), p2.size()}}}},
                                      nullptr));

    std::unordered_map<std::string, StorageObjectMetadata> q1;
    ASSERT_TRUE(backend->BatchQuery({"phys-k1"}, q1));
    const int64_t b1_id = q1.at("phys-k1").bucket_id;

    // Acquire streaming read sources on BOTH buckets (pinning their open FDs),
    // then unlink bucket 1 via DeleteBucket so bucket 1 disappears from
    // directory traversal while its blocks remain allocated in the kernel.
    auto acquired1 = backend->AcquireReadSources({{"phys-k1", p1.size()}});
    ASSERT_TRUE(acquired1.has_value()) << acquired1.error();
    auto acquired2 = backend->AcquireReadSources({{"phys-k2", p2.size()}});
    ASSERT_TRUE(acquired2.has_value()) << acquired2.error();
    ASSERT_TRUE(backend->DeleteBucket(b1_id));

    // Both bucket 1 (unlinked-but-open, ~40 KiB) and bucket 2 (live-and-open,
    // ~40 KiB) still hold blocks on disk (~80 KiB). Writing bucket 3 (~40 KiB)
    // would push real physical usage to ~120 KiB > 96 KiB max_physical_bytes
    // even if bucket 2 were unlinked, so BatchOffload must fail closed with
    // NO_AVAILABLE_DISK AND preserve bucket 2 intact!
    std::vector<std::string> notified_evictions;
    auto blocked_write = backend->BatchOffload(
        {{"phys-k3", {{p3.data(), p3.size()}}}}, nullptr,
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            notified_evictions.insert(notified_evictions.end(), keys.begin(),
                                      keys.end());
            return {};
        });
    ASSERT_FALSE(blocked_write.has_value());
    EXPECT_EQ(blocked_write.error(), ErrorCode::NO_AVAILABLE_DISK);
    EXPECT_TRUE(notified_evictions.empty());
    EXPECT_TRUE(*backend->IsExist("phys-k2"));

    // Closing bucket 1's unlinked streaming FD reclaims its ~40 KiB physical
    // blocks, allowing bucket 3 to fit (~40 + ~40 = ~80 KiB <= 96 KiB) with
    // zero eviction of bucket 2.
    acquired1->sources.clear();
    auto ok_write = backend->BatchOffload(
        {{"phys-k3", {{p3.data(), p3.size()}}}}, nullptr,
        [&](const std::vector<std::string>& keys)
            -> tl::expected<void, ErrorCode> {
            notified_evictions.insert(notified_evictions.end(), keys.begin(),
                                      keys.end());
            return {};
        });
    ASSERT_TRUE(ok_write.has_value()) << ok_write.error();
    EXPECT_TRUE(notified_evictions.empty());
    EXPECT_TRUE(*backend->IsExist("phys-k2"));
    EXPECT_TRUE(*backend->IsExist("phys-k3"));
}

}  // namespace mooncake
