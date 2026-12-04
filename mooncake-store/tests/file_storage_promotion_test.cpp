// Unit tests for FileStorage::ProcessPromotionTasks. Uses a stub Client
// that overrides the 4 promotion-RPC entry points so we can drive the
// orchestration loop deterministically without standing up a master.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <filesystem>
#include <set>
#include <thread>

#include "client_service.h"
#include "file_storage.h"
#include "storage_backend.h"

namespace mooncake {

namespace fs_test {

// Programmable fake. Each Set* method records what the next call should
// return; the call itself records that it happened so tests can assert on
// invocation count and ordering.
class FakeClient : public Client {
   public:
    FakeClient()
        : Client(/*local_hostname=*/"localhost:9003",
                 /*metadata_connstring=*/"",
                 /*protocol=*/"tcp",
                 /*labels=*/{}) {}

    // Drives the queue returned to the heartbeat caller.
    std::vector<PromotionTaskItem> heartbeat_queue;
    tl::expected<void, ErrorCode> heartbeat_result =
        tl::expected<void, ErrorCode>{};

    tl::expected<void, ErrorCode> PromotionObjectHeartbeat(
        std::vector<PromotionTaskItem>& promotion_objects) override {
        heartbeat_calls.fetch_add(1);
        if (!heartbeat_result.has_value()) {
            return tl::make_unexpected(heartbeat_result.error());
        }
        // Mirror production master: PromotionObjectHeartbeat returns at
        // most kMaxPerHeartbeat keys per call (see
        // MasterService::PromotionObjectHeartbeat) and leaves the rest
        // queued for subsequent calls. Tests iterate by calling
        // ProcessPromotionTasks multiple times until heartbeat_queue is
        // empty.
        constexpr size_t kMaxPerHeartbeat = 1;
        promotion_objects.clear();
        while (promotion_objects.size() < kMaxPerHeartbeat &&
               !heartbeat_queue.empty()) {
            promotion_objects.push_back(std::move(heartbeat_queue.back()));
            heartbeat_queue.pop_back();
        }
        return {};
    }

    // PromotionAllocStart: per-key dispatch table. Keys absent from
    // alloc_overrides return the default response.
    std::unordered_map<std::string, ErrorCode> alloc_overrides;
    PromotionAllocStartResponse default_alloc_response;
    bool default_alloc_succeeds = true;

    tl::expected<PromotionAllocStartResponse, ErrorCode> PromotionAllocStart(
        const std::string& key, uint64_t size,
        const std::vector<std::string>& preferred_segments) override {
        return PromotionAllocStart(key, "default", size, preferred_segments);
    }

    tl::expected<PromotionAllocStartResponse, ErrorCode> PromotionAllocStart(
        const std::string& key, const std::string& tenant_id, uint64_t size,
        const std::vector<std::string>& preferred_segments) override {
        last_alloc_tenant = tenant_id;
        (void)size;
        (void)preferred_segments;
        alloc_calls.fetch_add(1);
        last_alloc_key = key;
        auto it = alloc_overrides.find(key);
        if (it != alloc_overrides.end()) {
            return tl::make_unexpected(it->second);
        }
        if (!default_alloc_succeeds) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        return default_alloc_response;
    }

    // PromotionWrite: per-key dispatch.
    std::unordered_map<std::string, ErrorCode> write_overrides;
    ErrorCode default_write_result = ErrorCode::OK;

    std::function<void(const std::string&)> on_promotion_write;
    std::unordered_map<std::string, std::string> written_payloads;

    ErrorCode PromotionWrite(const Replica::Descriptor&,
                             std::vector<Slice>& slices) override {
        write_calls.fetch_add(1);
        if (on_promotion_write) {
            on_promotion_write(last_alloc_key);
        }
        std::string payload;
        for (const auto& s : slices) {
            if (s.ptr != nullptr && s.size > 0) {
                payload.append(static_cast<const char*>(s.ptr), s.size);
            }
        }
        written_payloads[last_alloc_key] = std::move(payload);
        auto it = write_overrides.find(last_alloc_key);
        if (it != write_overrides.end()) {
            return it->second;
        }
        return default_write_result;
    }

    std::unordered_map<std::string, ErrorCode> notify_overrides;
    tl::expected<void, ErrorCode> default_notify_result =
        tl::expected<void, ErrorCode>{};

    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const std::string& key) override {
        return NotifyPromotionSuccess(key, "default");
    }

    tl::expected<void, ErrorCode> NotifyPromotionSuccess(
        const std::string& key, const std::string& tenant_id) override {
        (void)tenant_id;
        notify_calls.fetch_add(1);
        notify_keys.push_back(key);
        auto it = notify_overrides.find(key);
        if (it != notify_overrides.end()) {
            return tl::make_unexpected(it->second);
        }
        if (!default_notify_result.has_value()) {
            return tl::make_unexpected(default_notify_result.error());
        }
        return {};
    }

    // NotifyPromotionFailure: records calls so tests can assert that
    // post-AllocStart failure paths in ProcessPromotionTasks actually
    // notify the master.
    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const std::string& key) override {
        return NotifyPromotionFailure(key, "default");
    }

    tl::expected<void, ErrorCode> NotifyPromotionFailure(
        const std::string& key, const std::string& tenant_id) override {
        (void)tenant_id;
        notify_failure_calls.fetch_add(1);
        notify_failure_keys.push_back(key);
        return {};
    }

    std::string last_alloc_tenant;
    std::atomic<int> heartbeat_calls{0};
    std::atomic<int> alloc_calls{0};
    std::atomic<int> write_calls{0};
    std::atomic<int> notify_calls{0};
    std::atomic<int> notify_failure_calls{0};
    std::vector<std::string> notify_keys;
    std::vector<std::string> notify_failure_keys;
    std::string last_alloc_key;
};

}  // namespace fs_test

class FileStoragePromotionTest : public ::testing::Test {
   protected:
    std::string data_path;
    std::shared_ptr<fs_test::FakeClient> fake;
    std::unique_ptr<FileStorage> file_storage;

    void SetUp() override {
        google::InitGoogleLogging("FileStoragePromotionTest");
        FLAGS_logtostderr = true;
        unsetenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH");

        data_path = std::filesystem::current_path().string() + "/data_prom";
        std::filesystem::create_directories(data_path);
        for (const auto& entry :
             std::filesystem::directory_iterator(data_path)) {
            if (entry.is_regular_file()) std::filesystem::remove(entry.path());
        }

        FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
        cfg.storage_filepath = data_path;
        cfg.local_buffer_size = 4 * 1024 * 1024;
        fake = std::make_shared<fs_test::FakeClient>();
        file_storage =
            std::make_unique<FileStorage>(cfg, fake, "localhost:9003");
    }

    void TearDown() override {
        file_storage.reset();
        fake.reset();
        google::ShutdownGoogleLogging();
        for (const auto& entry :
             std::filesystem::directory_iterator(data_path)) {
            if (entry.is_regular_file()) std::filesystem::remove(entry.path());
        }
    }

    tl::expected<void, ErrorCode> CallProcessPromotionTasks() {
        return file_storage->ProcessPromotionTasks();
    }
    static tl::expected<void, ErrorCode> CallRunDiskWatermarkEviction(
        FileStorage& fs) {
        return fs.RunDiskWatermarkEviction();
    }

    struct ReuseStatsForTest {
        size_t map_size;
        size_t fifo_size;
        size_t batch_count;
        uint64_t retained_bytes;
    };
    ReuseStatsForTest GetReuseStatsForTesting(FileStorage& fs) {
        MutexLocker locker(&fs.promotion_reuse_mutex_);
        return ReuseStatsForTest{
            .map_size = fs.promotion_reuse_map_.size(),
            .fifo_size = fs.promotion_reuse_fifo_.size(),
            .batch_count = fs.promotion_reuse_batches_.size(),
            .retained_bytes = fs.promotion_reuse_retained_bytes_,
        };
    }

    void CallInvalidatePromotionReuseKeys(
        FileStorage& fs, const std::vector<std::string>& storage_keys) {
        fs.InvalidatePromotionReuseKeys(storage_keys);
    }

    uint64_t ReadPromotionReuseEpoch(FileStorage& fs) {
        return fs.promotion_reuse_epoch_.load(std::memory_order_acquire);
    }

    std::vector<uint64_t> SnapshotKeyGensForTesting(
        FileStorage& fs, const std::vector<std::string>& keys) {
        return fs.SnapshotPromotionReuseKeyGens(keys);
    }

    void PublishForTesting(FileStorage& fs,
                           const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes,
                           uint64_t read_epoch,
                           const std::vector<uint64_t>& key_gens) {
        auto loaded = fs.LoadBatch(keys, sizes, false);
        ASSERT_TRUE(loaded.has_value());
        fs.PublishForegroundReadForPromotion(*loaded, keys, sizes, read_epoch,
                                             key_gens);
    }

    static tl::expected<int64_t, ErrorCode> SeedBackendForTesting(
        FileStorage& fs,
        const std::unordered_map<std::string, std::vector<Slice>>& batch_in) {
        // BucketStorageBackend::Init() fails if called twice; ignore re-init.
        (void)fs.storage_backend_->Init();
        return fs.storage_backend_->BatchOffload(
            batch_in,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    }

    // Drain a multi-key queue across multiple ticks. ProcessPromotionTasks
    // caps work at 1 task/tick (heartbeat-safety) and the FakeClient's
    // PromotionObjectHeartbeat mirrors production by clearing the queue on
    // drain. So the test fixture has to push the remaining keys back
    // between ticks, the same way the master would re-push if the gate
    // re-fires. We track which key was processed via fake->last_alloc_key
    // and remove it from the working set.
    tl::expected<void, ErrorCode> DrainAllPromotionTasks(
        std::unordered_map<std::string, int64_t> remaining) {
        tl::expected<void, ErrorCode> last_res{};
        while (!remaining.empty()) {
            std::string before = fake->last_alloc_key;
            fake->heartbeat_queue.clear();
            fake->heartbeat_queue.reserve(remaining.size());
            for (const auto& [key, size] : remaining) {
                fake->heartbeat_queue.push_back(PromotionTaskItem{
                    .tenant_id = "default", .key = key, .size = size});
            }
            last_res = CallProcessPromotionTasks();
            if (!last_res.has_value()) return last_res;
            if (fake->last_alloc_key == before ||
                !remaining.contains(fake->last_alloc_key)) {
                // No forward progress (e.g., empty effective queue / size<=0
                // skip on every key); avoid infinite loop.
                break;
            }
            remaining.erase(fake->last_alloc_key);
        }
        return last_res;
    }
};

// Empty heartbeat queue: do nothing past the heartbeat call.
TEST_F(FileStoragePromotionTest, EmptyQueueIsNoOp) {
    fake->heartbeat_queue = {};
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->heartbeat_calls.load(), 1);
    EXPECT_EQ(fake->alloc_calls.load(), 0);
    EXPECT_EQ(fake->write_calls.load(), 0);
    EXPECT_EQ(fake->notify_calls.load(), 0);
}

// Heartbeat returns SEGMENT_NOT_FOUND (transient post-restart):
// swallow silently, no error to caller.
TEST_F(FileStoragePromotionTest, HeartbeatSegmentNotFoundIsBenign) {
    fake->heartbeat_result = tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 0);
}

// Heartbeat returns a non-benign error: propagate it.
TEST_F(FileStoragePromotionTest, HeartbeatHardErrorPropagates) {
    fake->heartbeat_result = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    auto res = CallProcessPromotionTasks();
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(fake->alloc_calls.load(), 0);
}

// Non-positive size in queue: skip that key, continue.
TEST_F(FileStoragePromotionTest, NonPositiveSizeSkipped) {
    fake->heartbeat_queue = {
        {.tenant_id = "default", .key = "k_bad", .size = 0},
        {.tenant_id = "default", .key = "k_good", .size = 1024}};
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());
    // Only k_good should reach AllocStart.
    EXPECT_EQ(fake->alloc_calls.load(), 1);
    EXPECT_EQ(fake->last_alloc_key, "k_good");
}

// PromotionAllocStart fails (e.g. master out of DRAM): skip key, no
// write, no notify, advance to next.
TEST_F(FileStoragePromotionTest, AllocStartFailureSkipsKey) {
    fake->alloc_overrides["k1"] = ErrorCode::NO_AVAILABLE_HANDLE;
    auto res = DrainAllPromotionTasks({{"k1", 1024}, {"k2", 1024}});
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 2);
    // k1's failure prevents its write+notify; k2 succeeds (then fails at
    // BatchLoad because the SSD file doesn't exist).
    EXPECT_LE(fake->write_calls.load(), 1);
    EXPECT_LE(fake->notify_calls.load(), 1);
}

// BatchLoad failure (SSD file missing): no PromotionWrite, no Notify.
// Master-side reaper handles the orphaned PROCESSING replica.
TEST_F(FileStoragePromotionTest, BatchLoadFailureLeavesNoNotify) {
    fake->heartbeat_queue = {
        {.tenant_id = "default", .key = "k_missing", .size = 1024}};
    // Default alloc succeeds; BatchLoad will fail because there's no file
    // at data_path/k_missing for the storage backend to read.
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());  // ProcessPromotionTasks itself is best-
                                   // effort; per-key failures are warnings.
    EXPECT_EQ(fake->alloc_calls.load(), 1);
    EXPECT_EQ(fake->write_calls.load(), 0)
        << "TransferWrite must not run if BatchLoad failed";
    EXPECT_EQ(fake->notify_calls.load(), 0)
        << "NotifyPromotionSuccess must not run if BatchLoad failed";
}

// PromotionWrite failure: no Notify.
TEST_F(FileStoragePromotionTest, TransferWriteFailureLeavesNoNotify) {
    fake->heartbeat_queue = {
        {.tenant_id = "default", .key = "k_te_fail", .size = 1024}};
    fake->default_write_result = ErrorCode::TRANSFER_FAIL;
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 1);
    // Whether write_calls is 0 or 1 depends on whether BatchLoad succeeded
    // first; either way Notify must not fire.
    EXPECT_EQ(fake->notify_calls.load(), 0)
        << "NotifyPromotionSuccess must not run on TransferWrite failure";
}

// NotifyPromotionSuccess failure: logged, but processing of remaining
// keys continues.
TEST_F(FileStoragePromotionTest, NotifyFailureDoesNotAbortBatch) {
    fake->notify_overrides["k1"] = ErrorCode::OBJECT_NOT_FOUND;
    auto res = DrainAllPromotionTasks({{"k1", 1024}, {"k2", 1024}});
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 2)
        << "Both keys must be alloc-attempted regardless of k1's notify "
        << "failure";
}

// Per-key independence: failures on one key don't prevent attempts on
// others.
TEST_F(FileStoragePromotionTest, PerKeyFailuresAreIndependent) {
    fake->alloc_overrides["k_alloc_fail"] = ErrorCode::NO_AVAILABLE_HANDLE;
    fake->write_overrides["k_write_fail"] = ErrorCode::TRANSFER_FAIL;
    auto res = DrainAllPromotionTasks({
        {"k_alloc_fail", 1024},
        {"k_write_fail", 1024},
        {"k_normal", 1024},
    });
    EXPECT_TRUE(res.has_value());
    // All three reach AllocStart.
    EXPECT_EQ(fake->alloc_calls.load(), 3);
}

// Every post-admission failure path (including PromotionAllocStart's
// own failure) must call NotifyPromotionFailure so the master releases
// the task slot immediately. Without this, the slot stays pinned until
// put_start_release_timeout_sec_ (~10 min default), turning a transient
// DRAM-pressure spike into a sustained outage of promotion_queue_limit_.
TEST_F(FileStoragePromotionTest, AllocStartFailureNotifiesMaster) {
    fake->heartbeat_queue = {
        {.tenant_id = "default", .key = "k_alloc_fail", .size = 1024}};
    fake->alloc_overrides["k_alloc_fail"] = ErrorCode::NO_AVAILABLE_HANDLE;
    auto res = CallProcessPromotionTasks();
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 1);
    EXPECT_EQ(fake->notify_calls.load(), 0)
        << "Success-notify must not fire on AllocStart failure.";
    EXPECT_EQ(fake->notify_failure_calls.load(), 1)
        << "AllocStart failure must invoke NotifyPromotionFailure so the "
        << "master can release the task slot immediately. Without this "
        << "the slot is pinned for ~10 min and transient DRAM pressure "
        << "saturates promotion_queue_limit_ for the same window.";
    ASSERT_EQ(fake->notify_failure_keys.size(), 1u);
    EXPECT_EQ(fake->notify_failure_keys[0], "k_alloc_fail");
}

// Same invariant on the post-AllocStart paths (BatchLoad /
// TransferWrite / Notify-Success). Each failure mode must release the
// master slot. Exercises three modes (AllocStart itself, missing-file
// BatchLoad, override on Notify) by draining across successive
// heartbeats (the FakeClient mirrors the master's kMaxPerHeartbeat = 1
// cap) and verifies each one releases.
TEST_F(FileStoragePromotionTest, PostAllocFailuresAllNotifyMaster) {
    fake->alloc_overrides["k_alloc_fail"] = ErrorCode::NO_AVAILABLE_HANDLE;
    // k_load_fail: no override -> AllocStart succeeds, but BatchLoad
    // will fail because no SSD file exists for this key in data_path.
    // k_notify_fail: AllocStart and BatchLoad and TransferWrite all
    // succeed; Notify is overridden to fail.
    fake->notify_overrides["k_notify_fail"] = ErrorCode::OBJECT_NOT_FOUND;

    auto res = DrainAllPromotionTasks({
        {"k_alloc_fail", 1024},
        {"k_load_fail", 1024},
        {"k_notify_fail", 1024},
    });
    EXPECT_TRUE(res.has_value());
    EXPECT_EQ(fake->alloc_calls.load(), 3);

    // Every failed key must have its slot released via Notify-Failure.
    // k_notify_fail also counts: Notify-Success failed, so we still
    // need to free the slot.
    EXPECT_EQ(fake->notify_failure_calls.load(), 3)
        << "All three failed promotions must each invoke "
        << "NotifyPromotionFailure. If this fires with <3, one of the "
        << "failure paths is still leaking the master slot.";
    std::set<std::string> got(fake->notify_failure_keys.begin(),
                              fake->notify_failure_keys.end());
    EXPECT_EQ(got.count("k_alloc_fail"), 1u);
    EXPECT_EQ(got.count("k_load_fail"), 1u);
    EXPECT_EQ(got.count("k_notify_fail"), 1u);
}

TEST_F(FileStoragePromotionTest, PrefetchKeysForwardsTenantToPromotion) {
    // A delegated prefetch carries the requester's tenant; the promotion
    // chain must allocate under that tenant, not the holder's own
    // ("default" here). The alloc fails without a backing file, but the
    // tenant must reach the master-facing call intact.
    bool dram_pressure = false;
    auto res = file_storage->PrefetchKeys({"tk1"}, {1024}, &dram_pressure,
                                          nullptr, "tenantA");
    EXPECT_EQ(fake->last_alloc_tenant, "tenantA");

    // Default (unset) tenant keeps the holder's own tenant.
    dram_pressure = false;
    res = file_storage->PrefetchKeys({"tk2"}, {1024}, &dram_pressure);
    EXPECT_EQ(fake->last_alloc_tenant, "default");
}

TEST_F(FileStoragePromotionTest, PrefetchKeysStopsBatchOnDramPressure) {
    // First key's AllocStart hits NO_AVAILABLE_HANDLE (DRAM saturated).
    fake->alloc_overrides["pk1"] = ErrorCode::NO_AVAILABLE_HANDLE;

    bool dram_pressure = false;
    std::vector<std::string> attempted;
    auto res = file_storage->PrefetchKeys(
        {"pk1", "pk2", "pk3", "pk4"}, {1024, 1024, 1024, 1024}, &dram_pressure,
        [&attempted](const std::string& key, bool) {
            attempted.push_back(key);
        });
    ASSERT_TRUE(res.has_value());
    EXPECT_TRUE(dram_pressure);

    // The first pressure failure must stop the batch: one alloc
    // round-trip (plus its slot-release notify), not one per key.
    EXPECT_EQ(fake->alloc_calls.load(), 1);
    EXPECT_EQ(attempted, std::vector<std::string>({"pk1"}));
    EXPECT_EQ(fake->notify_failure_calls.load(), 1);
    EXPECT_EQ(fake->notify_failure_keys, std::vector<std::string>({"pk1"}));
}

TEST_F(FileStoragePromotionTest,
       ForegroundReadPayloadReuseEliminatesSecondSsdRead) {
    // Enable opt-in foreground read -> promotion reuse with SsdMetric attached.
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    cfg.promotion_reuse_max_bytes = 2 * 1024 * 1024;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    // Seed two real bucket objects on SSD via BatchOffload on backend.
    const std::string k1 = TenantId::Default().MakeScopedKey("reuse_k1");
    const std::string k2 = TenantId::Default().MakeScopedKey("reuse_k2");
    const std::string v1(4096, 'A');
    const std::string v2(8192, 'B');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    batch_in[k2] = {Slice{const_cast<char*>(v2.data()), v2.size()}};
    auto offload_res = SeedBackendForTesting(*fs_reuse, batch_in);
    ASSERT_TRUE(offload_res.has_value());

    // Foreground whole-object BatchGet reads both keys from SSD (2 ops).
    auto fg_res = fs_reuse->BatchGet(
        {k1, k2},
        {static_cast<int64_t>(v1.size()), static_cast<int64_t>(v2.size())});
    ASSERT_TRUE(fg_res.has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 2);

    // Release foreground alias BEFORE promotion runs? No: test release-by-
    // completion by releasing foreground alias mid-PromotionWrite!
    bool released_mid_write = false;
    fake->on_promotion_write = [&](const std::string& key) {
        if (key == "reuse_k1" && !released_mid_write) {
            released_mid_write = true;
            ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_res->batch_id));
        }
    };

    // Promote both keys: BOTH must reuse the foreground payload (0 extra SSD
    // reads!), and bytes written must match exact originals even after the
    // foreground alias was released mid-write.
    bool pressure = false;
    ASSERT_TRUE(fs_reuse
                    ->PrefetchKeys({"reuse_k1", "reuse_k2"},
                                   {static_cast<int64_t>(v1.size()),
                                    static_cast<int64_t>(v2.size())},
                                   &pressure)
                    .has_value());
    EXPECT_FALSE(pressure);
    EXPECT_TRUE(released_mid_write);
    EXPECT_EQ(metrics.ssd_read_ops.value(), 2)
        << "Expected zero extra SSD reads when reusing foreground payload";
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 2);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused_bytes.value(),
              static_cast<int64_t>(v1.size() + v2.size()));
    EXPECT_EQ(fake->written_payloads["reuse_k1"], v1);
    EXPECT_EQ(fake->written_payloads["reuse_k2"], v2);
}

TEST_F(FileStoragePromotionTest,
       ForegroundReadPayloadReuseFeatureOffPerformsSeparateReads) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = false;

    SsdMetric metrics;
    auto fs_off =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("off_k1");
    const std::string v1(4096, 'C');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_off, batch_in).has_value());

    auto fg_res = fs_off->BatchGet({k1}, {static_cast<int64_t>(v1.size())});
    ASSERT_TRUE(fg_res.has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 1);

    ASSERT_TRUE(
        fs_off->PrefetchKeys({"off_k1"}, {static_cast<int64_t>(v1.size())})
            .has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 2);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 0);
    ASSERT_TRUE(fs_off->ReleaseBuffer(fg_res->batch_id));
}

TEST_F(FileStoragePromotionTest,
       PartialRangeReadNeverPopulatesPromotionReuseCache) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("range_k1");
    const std::string v1(8192, 'R');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    // Partial read via BatchGetRanges must NEVER publish into promotion reuse.
    auto range_res = fs_reuse->BatchGetRanges(
        {k1}, {0}, {4096}, {static_cast<int64_t>(v1.size())});
    ASSERT_TRUE(range_res.has_value());

    ASSERT_TRUE(
        fs_reuse->PrefetchKeys({"range_k1"}, {static_cast<int64_t>(v1.size())})
            .has_value());
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 0);
    EXPECT_EQ(fake->written_payloads["range_k1"], v1);
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(range_res->batch_id));
}

TEST_F(FileStoragePromotionTest,
       ForegroundReadReuseInvalidatedOnSourceReplacementAndIsolatesFailure) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("inv_k1");
    const std::string v1(4096, '1');
    const std::string v2(4096, '2');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    // 1. PromotionWrite failure must NOT corrupt or fail foreground BatchGet.
    auto fg_res = fs_reuse->BatchGet({k1}, {static_cast<int64_t>(v1.size())});
    ASSERT_TRUE(fg_res.has_value());
    fake->write_overrides["inv_k1"] = ErrorCode::RPC_FAIL;
    ASSERT_TRUE(
        fs_reuse->PrefetchKeys({"inv_k1"}, {static_cast<int64_t>(v1.size())})
            .has_value());
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 1);
    EXPECT_EQ(metrics.ssd_read_ops.value(), 1);
    EXPECT_EQ(fake->notify_failure_calls.load(), 1);
    // Foreground pointer still holds exact v1 bytes!
    EXPECT_EQ(std::string(reinterpret_cast<const char*>(fg_res->pointers[0]),
                          v1.size()),
              v1);
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_res->batch_id));

    // 2. Source replacement via RemoveAll + fresh BatchOffload invalidates any
    // cached v1 payload so promotion MUST read the new v2 bytes from SSD.
    fake->write_overrides.clear();
    auto fg_res2 = fs_reuse->BatchGet({k1}, {static_cast<int64_t>(v1.size())});
    ASSERT_TRUE(fg_res2.has_value());
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_res2->batch_id));

    fs_reuse->RemoveAll();
    std::unordered_map<std::string, std::vector<Slice>> batch_in2;
    batch_in2[k1] = {Slice{const_cast<char*>(v2.data()), v2.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in2).has_value());

    const int64_t reused_before = metrics.ssd_promotion_payload_reused.value();
    ASSERT_TRUE(
        fs_reuse->PrefetchKeys({"inv_k1"}, {static_cast<int64_t>(v2.size())})
            .has_value());
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), reused_before)
        << "Stale pre-replacement payload must never be reused";
    EXPECT_EQ(fake->written_payloads["inv_k1"], v2);
}

TEST_F(FileStoragePromotionTest,
       ForegroundLocalBatchGetReusesPayloadForPromotion) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    cfg.promotion_reuse_max_bytes = 2 * 1024 * 1024;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("local_reuse_k1");
    const std::string v1(8192, 'L');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    // Local whole-object read (same-owner foreground path) reads SSD once.
    // Drop local caller ownership via inner scope before promotion starts: the
    // handoff cache still keeps the shared staging batch alive within
    // promotion_reuse_max_bytes.
    {
        auto local_res =
            fs_reuse->BatchGetLocal({k1}, {static_cast<int64_t>(v1.size())});
        ASSERT_TRUE(local_res.has_value());
        EXPECT_EQ(metrics.ssd_read_ops.value(), 1);
    }

    ASSERT_TRUE(fs_reuse
                    ->PrefetchKeys({"local_reuse_k1"},
                                   {static_cast<int64_t>(v1.size())})
                    .has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 1);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 1);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused_bytes.value(),
              static_cast<int64_t>(v1.size()));
    EXPECT_EQ(fake->written_payloads["local_reuse_k1"], v1);
}

TEST_F(FileStoragePromotionTest,
       NoOpWatermarkEvictionPreservesForegroundReadPromotionReuse) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    cfg.promotion_reuse_max_bytes = 2 * 1024 * 1024;
    cfg.enable_disk_watermark_eviction = true;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("wm_keep_k1");
    const std::string v1(8192, 'W');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    auto fg_res = fs_reuse->BatchGet({k1}, {static_cast<int64_t>(v1.size())});
    ASSERT_TRUE(fg_res.has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 1);

    // A below-watermark periodic check evicts nothing and must not drop the
    // cached foreground payload before promotion consumes it.
    ASSERT_TRUE(CallRunDiskWatermarkEviction(*fs_reuse).has_value());

    ASSERT_TRUE(
        fs_reuse
            ->PrefetchKeys({"wm_keep_k1"}, {static_cast<int64_t>(v1.size())})
            .has_value());
    EXPECT_EQ(metrics.ssd_read_ops.value(), 1);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 1);
    EXPECT_EQ(fake->written_payloads["wm_keep_k1"], v1);
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_res->batch_id));
}

TEST_F(FileStoragePromotionTest,
       StaleForegroundReadAfterPerKeyOffloadOverwriteIsRejected) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    cfg.promotion_reuse_max_bytes = 2 * 1024 * 1024;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k_overwritten =
        TenantId::Default().MakeScopedKey("stale_race_k1");
    const std::string k_unrelated =
        TenantId::Default().MakeScopedKey("stale_race_k2");
    const std::string v_old(8192, 'O');
    const std::string v_unrelated(8192, 'U');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k_overwritten] = {
        Slice{const_cast<char*>(v_old.data()), v_old.size()}};
    batch_in[k_unrelated] = {
        Slice{const_cast<char*>(v_unrelated.data()), v_unrelated.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    // Cache an unrelated key first; per-key invalidation of k_overwritten must
    // leave k_unrelated reusable.
    auto fg_unrelated = fs_reuse->BatchGet(
        {k_unrelated}, {static_cast<int64_t>(v_unrelated.size())});
    ASSERT_TRUE(fg_unrelated.has_value());
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_unrelated->batch_id));

    // Simulate a foreground reader that captured its epoch + key generation
    // before a non-evicting per-key offload invalidated k_overwritten, then
    // paused before calling PublishForegroundReadForPromotion.
    const uint64_t pre_write_epoch = ReadPromotionReuseEpoch(*fs_reuse);
    const auto pre_write_gens =
        SnapshotKeyGensForTesting(*fs_reuse, {k_overwritten});

    CallInvalidatePromotionReuseKeys(*fs_reuse, {k_overwritten});

    // Delayed publish using pre-write key_gen must be rejected even though the
    // global epoch did not advance.
    PublishForTesting(*fs_reuse, {k_overwritten},
                      {static_cast<int64_t>(v_old.size())}, pre_write_epoch,
                      pre_write_gens);

    const auto stats = GetReuseStatsForTesting(*fs_reuse);
    EXPECT_EQ(stats.map_size, 1u);
    EXPECT_EQ(stats.fifo_size, 1u);

    // Promoting k_overwritten must fall back to SSD (0 reuse hits for it),
    // while k_unrelated still gets a cache reuse hit.
    ASSERT_TRUE(fs_reuse
                    ->PrefetchKeys({"stale_race_k1"},
                                   {static_cast<int64_t>(v_old.size())})
                    .has_value());
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 0);

    ASSERT_TRUE(fs_reuse
                    ->PrefetchKeys({"stale_race_k2"},
                                   {static_cast<int64_t>(v_unrelated.size())})
                    .has_value());
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 1);
    EXPECT_EQ(fake->written_payloads["stale_race_k2"], v_unrelated);
}

TEST_F(FileStoragePromotionTest, RepeatedKeyRefreshKeepsFifoMetadataBounded) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    cfg.promotion_reuse_max_bytes = 2 * 1024 * 1024;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k1 = TenantId::Default().MakeScopedKey("fifo_bound_k1");
    const std::string v1(4096, 'F');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k1] = {Slice{const_cast<char*>(v1.data()), v1.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    for (int i = 0; i < 40; ++i) {
        auto fg = fs_reuse->BatchGet({k1}, {static_cast<int64_t>(v1.size())});
        ASSERT_TRUE(fg.has_value());
        ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg->batch_id));
    }

    const auto stats = GetReuseStatsForTesting(*fs_reuse);
    EXPECT_EQ(stats.map_size, 1u);
    EXPECT_EQ(stats.fifo_size, 1u);
    EXPECT_EQ(stats.batch_count, 1u);
}

TEST_F(FileStoragePromotionTest,
       MultiKeyBatchAccountingCapsOversizedBatchAndTracksPartialConsumption) {
    FileStorageConfig cfg = FileStorageConfig::FromEnvironment();
    cfg.storage_filepath = data_path;
    cfg.local_buffer_size = 4 * 1024 * 1024;
    cfg.enable_foreground_read_promotion_reuse = true;
    // Cap strictly below the combined 80 KiB batch (48 KiB + 32 KiB) so even
    // though each individual key is smaller than 64 KiB, the combined
    // AllocatedBatch cannot be pinned under a 64 KiB cap.
    cfg.promotion_reuse_max_bytes = 64 * 1024;

    SsdMetric metrics;
    auto fs_reuse =
        std::make_unique<FileStorage>(cfg, fake, "localhost:9003", &metrics);

    const std::string k_big = TenantId::Default().MakeScopedKey("cap_big");
    const std::string k_small = TenantId::Default().MakeScopedKey("cap_small");
    const std::string k_a = TenantId::Default().MakeScopedKey("shared_a");
    const std::string k_b = TenantId::Default().MakeScopedKey("shared_b");
    const std::string v_big(48 * 1024, 'B');
    const std::string v_small(32 * 1024, 'S');
    const std::string v_a(16 * 1024, 'A');
    const std::string v_b(16 * 1024, 'C');
    std::unordered_map<std::string, std::vector<Slice>> batch_in;
    batch_in[k_big] = {Slice{const_cast<char*>(v_big.data()), v_big.size()}};
    batch_in[k_small] = {
        Slice{const_cast<char*>(v_small.data()), v_small.size()}};
    batch_in[k_a] = {Slice{const_cast<char*>(v_a.data()), v_a.size()}};
    batch_in[k_b] = {Slice{const_cast<char*>(v_b.data()), v_b.size()}};
    ASSERT_TRUE(SeedBackendForTesting(*fs_reuse, batch_in).has_value());

    // Case A: oversized multi-key batch (80 KiB > 64 KiB cap) must NOT pin any
    // entry in the reuse cache.
    auto fg_over = fs_reuse->BatchGet({k_big, k_small},
                                      {static_cast<int64_t>(v_big.size()),
                                       static_cast<int64_t>(v_small.size())});
    ASSERT_TRUE(fg_over.has_value());
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_over->batch_id));
    {
        const auto stats = GetReuseStatsForTesting(*fs_reuse);
        EXPECT_EQ(stats.map_size, 0u);
        EXPECT_EQ(stats.fifo_size, 0u);
        EXPECT_EQ(stats.batch_count, 0u);
        EXPECT_EQ(stats.retained_bytes, 0u);
    }

    // Case B: 2-key batch fitting within 64 KiB charges the full batch once
    // and keeps that charge alive until BOTH keys are consumed.
    auto fg_fit = fs_reuse->BatchGet(
        {k_a, k_b},
        {static_cast<int64_t>(v_a.size()), static_cast<int64_t>(v_b.size())});
    ASSERT_TRUE(fg_fit.has_value());
    ASSERT_TRUE(fs_reuse->ReleaseBuffer(fg_fit->batch_id));
    const auto stats_both = GetReuseStatsForTesting(*fs_reuse);
    EXPECT_EQ(stats_both.map_size, 2u);
    EXPECT_EQ(stats_both.fifo_size, 2u);
    EXPECT_EQ(stats_both.batch_count, 1u);
    EXPECT_GE(stats_both.retained_bytes, v_a.size() + v_b.size());

    // Consume key A only: batch is still pinned by key B, so retained_bytes
    // must remain unchanged until key B is also consumed.
    ASSERT_TRUE(
        fs_reuse->PrefetchKeys({"shared_a"}, {static_cast<int64_t>(v_a.size())})
            .has_value());
    const auto stats_one = GetReuseStatsForTesting(*fs_reuse);
    EXPECT_EQ(stats_one.map_size, 1u);
    EXPECT_EQ(stats_one.fifo_size, 1u);
    EXPECT_EQ(stats_one.batch_count, 1u);
    EXPECT_EQ(stats_one.retained_bytes, stats_both.retained_bytes);

    // Consume key B: batch refcount reaches 0 and retained_bytes drops to 0.
    ASSERT_TRUE(
        fs_reuse->PrefetchKeys({"shared_b"}, {static_cast<int64_t>(v_b.size())})
            .has_value());
    const auto stats_empty = GetReuseStatsForTesting(*fs_reuse);
    EXPECT_EQ(stats_empty.map_size, 0u);
    EXPECT_EQ(stats_empty.fifo_size, 0u);
    EXPECT_EQ(stats_empty.batch_count, 0u);
    EXPECT_EQ(stats_empty.retained_bytes, 0u);
    EXPECT_EQ(metrics.ssd_promotion_payload_reused.value(), 2);
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
