// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <climits>
#include <cstdint>
#include <future>

#include "device/accelerator_registry.h"
#include "file_storage.h"
#include "master_service.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {

class FileStorageTest {
   public:
    static auto& Backend(FileStorage& fs) { return fs.storage_backend_; }
    static BucketStorageBackend* BucketBackend(FileStorage& fs) {
        return dynamic_cast<BucketStorageBackend*>(Backend(fs).get());
    }
    static size_t DirectWaiters(FileStorage& fs, const std::string& key) {
        return fs.DirectKeyWaiterCount(key);
    }
    static void InjectDiskError(FileStorage& fs, int err) {
        fs.OnDiskError(err, "write");
    }
};

class RealClientShutdownTestPeer {
   public:
    static Client::LocalDiskWriteOutcome HandleWrites(
        RealClient& rc,
        const std::vector<Client::LocalDiskWriteRequest>& reqs) {
        return rc.HandleLocalDiskWrites(reqs);
    }
    static Client& GetClient(RealClient& rc) { return *rc.client_; }
    static FileStorage& GetFileStorage(RealClient& rc) {
        return *rc.file_storage_;
    }
};

namespace {

namespace fs = std::filesystem;
using Payload = std::vector<char>;
using Keys = std::vector<std::string>;
using Codes = std::vector<int>;
using WriteItem = FileStorage::DirectWriteItem;

struct TempDir {
    fs::path path;
    explicit TempDir(const char* prefix) {
        auto tmpl = (fs::temp_directory_path() / prefix).string() + "-XXXXXX";
        if (char* created = mkdtemp(tmpl.data())) path = created;
    }
    ~TempDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

struct ScopedEnv {
    const char* name;
    std::optional<std::string> previous;
    ScopedEnv(const char* key, const char* value) : name(key) {
        if (const char* cur = std::getenv(key)) previous = cur;
        setenv(key, value, 1);
    }
    ~ScopedEnv() {
        previous ? setenv(name, previous->c_str(), 1) : unsetenv(name);
    }
};

std::string FreeLocalAddr() {
    return "127.0.0.1:" + std::to_string(getFreeTcpPorts(1)[0]);
}

size_t CountBuckets(const fs::path& root) {
    size_t count = 0;
    for (const auto& entry : fs::recursive_directory_iterator(root)) {
        if (entry.path().extension() == ".bucket") ++count;
    }
    return count;
}

Payload MakePayload(size_t seed, size_t size) {
    Payload buf(size);
    for (size_t i = 0; i < size; ++i) {
        buf[i] = static_cast<char>(seed * 31 + i * 17);
    }
    return buf;
}

Slice AsSlice(Payload& buf) { return {buf.data(), buf.size()}; }

WriteItem MakeItem(std::string key, Payload& buf) {
    return {key, key, {AsSlice(buf)}};
}

FileStorage::DirectWriteResult WriteDirect(FileStorage& fs,
                                           std::vector<WriteItem> items) {
    return fs.WriteDirectBatch(items);
}

void SettleLease(LocalDiskWriteLease& lease, Keys committed, Keys rollback) {
    lease.Settle(committed, rollback);
}

ErrorCode ResultErrorAt(const FileStorage::DirectWriteResult& res,
                        size_t index = 0) {
    return res.item_results[index] ? ErrorCode::OK
                                   : res.item_results[index].error();
}

size_t EvictAll(BucketStorageBackend& backend) {
    auto res = backend.EvictAboveDiskWatermark(0, 0);
    return res ? res->size() : 0;
}

void ExpectLoadEqual(StorageBackendInterface& backend,
                     const std::vector<std::pair<std::string, Payload>>& want) {
    std::vector<Payload> actual(want.size());
    std::unordered_map<std::string, Slice> slices;
    for (size_t i = 0; i < want.size(); ++i) {
        actual[i].resize(want[i].second.size());
        slices[want[i].first] = AsSlice(actual[i]);
    }
    ASSERT_TRUE(backend.BatchLoad(slices));
    for (size_t i = 0; i < want.size(); ++i) {
        EXPECT_EQ(actual[i], want[i].second);
    }
}

void ExpectGetBufferEqual(RealClient& client, const std::string& key,
                          const Payload& expected) {
    auto buf = client.get_buffer(key);
    ASSERT_NE(buf, nullptr);
    ASSERT_EQ(buf->size(), expected.size());
    EXPECT_EQ(std::memcmp(buf->ptr(), expected.data(), expected.size()), 0);
}

bool WaitForDirectWaiters(FileStorage& fs, const std::string& key,
                          size_t expected,
                          const std::atomic<bool>* stop = nullptr) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (FileStorageTest::DirectWaiters(fs, key) < expected) {
        if ((stop && stop->load(std::memory_order_acquire)) ||
            std::chrono::steady_clock::now() >= deadline) {
            return false;
        }
        std::this_thread::yield();
    }
    return true;
}

ReplicateConfig DirectConfig(bool prefer_same_node = false) {
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    cfg.data_type = ObjectDataType::KVCACHE;
    cfg.prefer_alloc_in_same_node = prefer_same_node;
    return cfg;
}

FileStorageConfig MakeFsConfig(
    const fs::path& root, StorageBackendType type = StorageBackendType::kBucket,
    int64_t total_keys_limit = 10, int64_t total_size_limit = 65536) {
    FileStorageConfig cfg;
    cfg.storage_filepath = root.string();
    cfg.storage_backend_type = type;
    cfg.total_keys_limit = total_keys_limit;
    cfg.total_size_limit = total_size_limit;
    return cfg;
}

struct DirectEnv {
    TempDir dir{"direct-ssd"};
    testing::InProcMaster master;
    std::unique_ptr<RealClient> client;
    bool ok{false};

    DirectEnv(bool direct_ssd, size_t dram_bytes = 0,
              const std::string& storage_path = "") {
        auto cfg = InProcMasterConfigBuilder()
                       .set_enable_offload(true)
                       .set_direct_ssd_mode(direct_ssd)
                       .build();
        if (!master.Start(cfg)) return;
        client = std::make_unique<RealClient>();
        const std::string path =
            storage_path.empty() ? dir.path.string() : storage_path;
        ok = client->setup_real(FreeLocalAddr(), "P2PHANDSHAKE", dram_bytes,
                                8 << 20, "tcp", "", master.master_address(),
                                nullptr, "", true, path) == 0;
    }

    ~DirectEnv() {
        if (client) {
            EXPECT_EQ(client->tearDownAll(), 0);
            client.reset();
        }
        master.Stop();
    }

    int Put(const std::string& key, const Payload& data,
            ReplicateConfig cfg = DirectConfig()) {
        return client->put(key, {data.data(), data.size()}, cfg);
    }

    Codes BatchPut(const Keys& keys, std::vector<Payload> payloads,
                   ReplicateConfig cfg = DirectConfig()) {
        std::vector<std::vector<void*>> ptrs;
        std::vector<std::vector<size_t>> sizes;
        for (auto& p : payloads) {
            ptrs.push_back({p.data()});
            sizes.push_back({p.size()});
        }
        return client->batch_put_from_multi_buffers(keys, ptrs, sizes, cfg);
    }

    void ExpectReadEqual(const std::string& key, const Payload& expected) {
        Payload out(expected.size());
        std::vector<std::vector<void*>> ptrs{{out.data()}};
        std::vector<std::vector<size_t>> sizes{{out.size()}};
        const auto rc =
            client->batch_get_into_multi_buffers({key}, ptrs, sizes, true);
        ASSERT_EQ(rc, (Codes{static_cast<int>(expected.size())}));
        EXPECT_EQ(out, expected);
    }
};

struct StubBackend final : StorageBackendAdaptor {
    using BatchMap = std::unordered_map<std::string, std::vector<Slice>>;
    explicit StubBackend(const FileStorageConfig& cfg)
        : StorageBackendAdaptor(cfg, {}) {}

    ErrorCode offload_err{ErrorCode::OK};
    bool supports_rollback{true};
    std::string drop_confirm;
    std::unordered_set<std::string> stored;
    Keys removed;

    bool SupportsDirectWriteRollback() const override {
        return supports_rollback;
    }

    tl::expected<int64_t, ErrorCode> BatchOffload(const BatchMap& batch,
                                                  CompleteHandler on_complete,
                                                  EvictionHandler) override {
        if (offload_err != ErrorCode::OK) {
            return tl::make_unexpected(offload_err);
        }
        Keys confirmed;
        for (const auto& [key, _] : batch) {
            stored.insert(key);
            if (key != drop_confirm) confirmed.push_back(key);
        }
        std::vector<StorageObjectMetadata> metas;
        if (on_complete && !confirmed.empty()) on_complete(confirmed, metas);
        return static_cast<int64_t>(confirmed.size());
    }

    tl::expected<bool, ErrorCode> IsExist(const std::string& key) override {
        return stored.contains(key);
    }

    void RemoveKeys(const Keys& keys) override {
        for (const auto& key : keys) {
            stored.erase(key);
            removed.push_back(key);
        }
    }
};

class FakeDeviceRange final : public device::AcceleratorDevice {
   public:
    FakeDeviceRange(const char* base, size_t len,
                    device::AcceleratorVendor vendor)
        : base_(reinterpret_cast<uintptr_t>(base)),
          len_(len),
          vendor_(vendor) {}

    device::AcceleratorVendor Vendor() const override { return vendor_; }
    bool Available(bool) const override {
        return active.load(std::memory_order_acquire);
    }
    device::PointerInfo QueryPointer(const void* ptr) const override {
        const auto addr = reinterpret_cast<uintptr_t>(ptr);
        if (active.load(std::memory_order_acquire) && addr >= base_ &&
            addr - base_ < len_) {
            return {.kind = device::MemoryKind::kDevice, .device_id = 0};
        }
        return {.kind = device::MemoryKind::kHost, .device_id = -1};
    }
    int32_t CurrentDeviceId() const override { return 0; }
    void SetContext(int32_t) const override { ++set_ctx_calls; }
    bool Copy(void* dst, const void* src, size_t n,
              device::CopyDirection dir) const override {
        if (fail_after_copies >= 0 &&
            static_cast<int>(d2h_dsts.size()) >= fail_after_copies) {
            return false;
        }
        if (dir == device::CopyDirection::kDeviceToHost) {
            d2h_dsts.push_back(static_cast<const char*>(dst));
        }
        std::memcpy(dst, src, n);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t) const override { return {}; }

    mutable std::atomic<bool> active{false};
    mutable int fail_after_copies{-1};
    mutable size_t set_ctx_calls{0};
    mutable std::vector<const char*> d2h_dsts;

   private:
    uintptr_t base_;
    size_t len_;
    device::AcceleratorVendor vendor_;
};

class ScopedFakeDevice {
   public:
    static constexpr size_t kBufferSize = 8192;

    ScopedFakeDevice() : dev_(Instance()) {
        dev_.fail_after_copies = -1;
        dev_.set_ctx_calls = 0;
        dev_.d2h_dsts.clear();
        dev_.active.store(true, std::memory_order_release);
        (void)device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    }

    ~ScopedFakeDevice() {
        dev_.fail_after_copies = -1;
        dev_.active.store(false, std::memory_order_release);
        (void)device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    }

    char* data() { return Buffer(); }
    FakeDeviceRange& device() { return dev_; }

   private:
    static device::AcceleratorVendor PickUnusedVendor() {
        constexpr device::AcceleratorVendor kCandidates[] = {
            device::AcceleratorVendor::kSupa,
            device::AcceleratorVendor::kSunrise,
            device::AcceleratorVendor::kCorex,
            device::AcceleratorVendor::kMaca,
            device::AcceleratorVendor::kMusa,
            device::AcceleratorVendor::kHygon,
            device::AcceleratorVendor::kIntel,
            device::AcceleratorVendor::kMlu,
        };
        const auto& reg = device::GetAcceleratorRegistry();
        for (auto v : kCandidates) {
            if (!reg.GetDevice(v)) return v;
        }
        return device::AcceleratorVendor::kSupa;
    }
    static char* Buffer() {
        static char buf[kBufferSize];
        return buf;
    }
    static FakeDeviceRange& Instance() {
        static auto* dev =
            new FakeDeviceRange(Buffer(), kBufferSize, PickUnusedVendor());
        static device::AcceleratorDeviceRegistrar reg(*dev);
        return *dev;
    }

    FakeDeviceRange& dev_;
};

TEST(DirectSsdTest, DisabledFlagPoolAndNonBucketBackends) {
    auto p1 = MakePayload(11, 20480);
    auto p2 = MakePayload(12, 20480);
    auto p3 = MakePayload(13, 20480);
    auto p4 = MakePayload(3, 4096);

    {
        DirectEnv env(/*direct_ssd=*/false);
        ASSERT_TRUE(env.ok);
        EXPECT_EQ(env.Put("off_key", p4),
                  toInt(ErrorCode::NO_AVAILABLE_HANDLE));
        ASSERT_EQ(env.client->tearDownAll(), 0);
        auto post = RealClientShutdownTestPeer::HandleWrites(
            *env.client, {{"k", {}, {}, {}, false}});
        EXPECT_EQ(post.results[0].error(),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        env.client.reset();
    }

    PinnedBufferPool pool(4);
    auto pageable = PinnedBufferPool::Buffer::Pageable(1024);
    ASSERT_NE(pageable.data, nullptr);
    pool.Release(std::move(pageable));
    EXPECT_EQ(pool.Acquire(64).capacity, 64u);
#if !defined(__SANITIZE_ADDRESS__)
    auto oom = PinnedBufferPool::Buffer::Pageable(SIZE_MAX / 2);
    EXPECT_EQ(oom.data, nullptr);
    EXPECT_EQ(oom.capacity, 0u);
#endif

    // FilePerKey RemoveKeys updates key/size quotas and re-enables offloading.
    TempDir fpk_dir("fpk");
    FilePerKeyConfig fpk_cfg;
    fpk_cfg.enable_eviction = false;
    StorageBackendAdaptor adaptor(
        MakeFsConfig(fpk_dir.path, StorageBackendType::kFilePerKey, 1, 1 << 20),
        fpk_cfg);
    ASSERT_TRUE(adaptor.Init());
    ASSERT_TRUE(adaptor.ScanMeta([](auto&, auto&) { return ErrorCode::OK; }));
    ASSERT_TRUE(adaptor.BatchOffload(
        {{"k1", {AsSlice(p4)}}, {"k2", {AsSlice(p4)}}}, {}));
    EXPECT_FALSE(adaptor.IsEnableOffloading().value_or(true));
    adaptor.RemoveKeys({"missing_1"});
    EXPECT_FALSE(adaptor.IsEnableOffloading().value_or(true));
    adaptor.RemoveKeys({"k1"});
    EXPECT_FALSE(adaptor.IsExist("k1").value_or(true));
    EXPECT_TRUE(adaptor.IsEnableOffloading().value_or(false));

    // FilePerKey FIFO eviction skips pinned direct-write keys until unpinned.
    {
        TempDir pin_dir("fpk-pin");
        FilePerKeyConfig ev_cfg;
        ev_cfg.enable_eviction = true;
        StorageBackendAdaptor ev_adaptor(
            MakeFsConfig(pin_dir.path, StorageBackendType::kFilePerKey, 10,
                         1 << 20),
            ev_cfg);
        ASSERT_TRUE(ev_adaptor.Init());
        ASSERT_TRUE(ev_adaptor.BatchOffload({{"k1", {AsSlice(p4)}}}, {}));
        ASSERT_TRUE(ev_adaptor.BatchOffload({{"k2", {AsSlice(p4)}}}, {}));
        const Keys pinned{"k1"};
        ev_adaptor.PinDirectWriteKeys(pinned);
        auto ev1 = ev_adaptor.EvictAboveDiskWatermark(0, 0);
        ASSERT_TRUE(ev1);
        EXPECT_EQ(*ev1, (Keys{"k2"}));
        EXPECT_TRUE(ev_adaptor.IsExist("k1").value_or(false));
        EXPECT_FALSE(ev_adaptor.IsExist("k2").value_or(true));
        ev_adaptor.UnpinDirectWriteKeys(pinned);
        auto ev2 = ev_adaptor.EvictAboveDiskWatermark(0, 0);
        ASSERT_TRUE(ev2);
        EXPECT_EQ(*ev2, (Keys{"k1"}));
        EXPECT_FALSE(ev_adaptor.IsExist("k1").value_or(true));
    }

    {
        ScopedEnv ev("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                     "file_per_key_storage_backend");
        DirectEnv env(/*direct_ssd=*/true);
        ASSERT_TRUE(env.ok);
        ASSERT_EQ(env.BatchPut({"fpk_a", "fpk_b"}, {p4, p1}), (Codes{0, 0}));
        EXPECT_EQ(CountBuckets(env.dir.path), 0u);
        env.ExpectReadEqual("fpk_a", p4);
        env.ExpectReadEqual("fpk_b", p1);
    }

    // OffsetAllocator RemoveKeys drains concurrent readers and persists
    // tombstones in kStrict mode.
    OffsetAllocatorBackendConfig oa_cfg;
    oa_cfg.eviction_policy = OffsetEvictionPolicy::NONE;
    for (auto mode :
         {OffsetPersistMode::kDisabled, OffsetPersistMode::kStrict}) {
        TempDir dir("oa");
        auto cfg = MakeFsConfig(dir.path, StorageBackendType::kOffsetAllocator);
        oa_cfg.persist_mode = mode;
        {
            OffsetAllocatorStorageBackend backend(cfg, oa_cfg);
            ASSERT_TRUE(backend.Init());
            ASSERT_TRUE(backend.BatchOffload(
                {{"k1", {AsSlice(p1)}}, {"k2", {AsSlice(p2)}}}, {}));
            std::atomic<bool> started{false};
            std::atomic<bool> stop{false};
            std::atomic<bool> read_ok{true};
            std::thread reader([&] {
                for (Payload rb(p1.size());
                     !stop.load(std::memory_order_relaxed);) {
                    std::unordered_map<std::string, Slice> req{
                        {"k1", AsSlice(rb)}};
                    auto res = backend.BatchLoad(req);
                    started.store(true, std::memory_order_release);
                    if (!res) break;
                    if (rb != p1)
                        read_ok.store(false, std::memory_order_relaxed);
                }
            });
            while (!started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            backend.RemoveKeys({"k1", "missing"});
            stop.store(true, std::memory_order_relaxed);
            reader.join();
            EXPECT_TRUE(read_ok.load());
            EXPECT_FALSE(backend.IsExist("k1").value_or(true));
            EXPECT_EQ(backend.GetAllEvictedThisBatchSizeForTest(), 0u);
            EXPECT_TRUE(backend.BatchOffload({{"k3", {AsSlice(p3)}}}, {}));
        }
        if (mode != OffsetPersistMode::kStrict) continue;
        OffsetAllocatorStorageBackend recovered(cfg, oa_cfg);
        ASSERT_TRUE(recovered.Init());
        EXPECT_FALSE(recovered.IsExist("k1").value_or(true));
        ExpectLoadEqual(recovered, {{"k2", p2}, {"k3", p3}});
    }
}

TEST(DirectSsdTest, ThreeDiskParallelWriteSingleRpcAndClientSettle) {
    TempDir d1("3d1"), d2("3d2"), d3("3d3");
    ScopedEnv workers("MOONCAKE_OFFLOAD_WRITE_WORKERS", "3");
    ScopedEnv limit("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "262144");
    DirectEnv env(
        /*direct_ssd=*/true, 0,
        d1.path.string() + "," + d2.path.string() + "," + d3.path.string());
    ASSERT_TRUE(env.ok);

    Keys keys(10);
    std::vector<Payload> payloads(10);
    for (size_t i = 0; i < 10; ++i) {
        keys[i] = "k_" + std::to_string(i);
        payloads[i] = MakePayload(i + 11, 16384);
    }

    auto& metrics = MasterMetricManager::instance();
    const auto rpc_before = metrics.get_batch_put_end_requests();
    const auto items_before = metrics.get_batch_put_end_items();
    ASSERT_EQ(env.BatchPut(keys, payloads, DirectConfig(true)), Codes(10, 0));
    EXPECT_EQ(metrics.get_batch_put_end_requests() - rpc_before, 1);
    EXPECT_EQ(metrics.get_batch_put_end_items() - items_before, 10);
    for (const auto* dir : {&d1, &d2, &d3}) {
        EXPECT_EQ(CountBuckets(dir->path), 1u);
    }
    for (size_t i = 0; i < 10; ++i) env.ExpectReadEqual(keys[i], payloads[i]);

    auto single = MakePayload(99, 8192);
    auto replace = MakePayload(62, 8192);
    EXPECT_EQ(env.Put("single_k", single), 0);
    EXPECT_EQ(env.Put("single_k", single), 0);
    env.ExpectReadEqual("single_k", single);

    auto& client = RealClientShutdownTestPeer::GetClient(*env.client);
    auto& fs = RealClientShutdownTestPeer::GetFileStorage(*env.client);
    auto* buckets = FileStorageTest::BucketBackend(fs);
    ASSERT_NE(buckets, nullptr);
    buckets->SetBucketEvictionHandler({});
    (void)EvictAll(*buckets);

    auto scoped = [&](const std::string& key) {
        return TenantId(client.tenant_id()).MakeScopedKey(key);
    };
    auto cfg = DirectConfig();
    std::vector<Slice> single_slices{AsSlice(single)};
    std::vector<Slice> replace_slices{AsSlice(replace)};

    client.SetLocalDiskWriteHandler({});
    EXPECT_EQ(client.Put("no_hdl_k", single_slices, cfg).error(),
              ErrorCode::UNABLE_OFFLOAD);

    bool stop_master = false;
    client.SetLocalDiskWriteHandler([&](const auto& reqs) {
        std::vector<WriteItem> items;
        for (const auto& req : reqs) {
            items.push_back({req.key, scoped(req.key), req.slices});
        }
        auto wr = fs.WriteDirectBatch(items);
        if (stop_master) env.master.Stop();
        return Client::LocalDiskWriteOutcome{std::move(wr.item_results),
                                             std::move(wr.lease)};
    });
    ASSERT_TRUE(client.Put("no_hdl_k", single_slices, cfg));
    EXPECT_EQ(client.Upsert("no_hdl_k", replace_slices, cfg).error(),
              ErrorCode::NO_AVAILABLE_HANDLE);
    ExpectLoadEqual(*buckets, {{scoped("no_hdl_k"), single}});

    stop_master = true;
    std::vector<std::vector<Slice>> batch_slices{{AsSlice(single)}};
    EXPECT_EQ(client.BatchPut({"unk_rpc_k"}, batch_slices, cfg)[0].error(),
              ErrorCode::RPC_FAIL);
    EXPECT_TRUE(buckets->IsExist(scoped("unk_rpc_k")).value_or(false));
    EXPECT_EQ(EvictAll(*buckets), 2u);
    EXPECT_FALSE(buckets->IsExist(scoped("unk_rpc_k")).value_or(true));

    client.SetLocalDiskWriteHandler({});
    (void)env.client->tearDownAll();
    env.client.reset();
}

TEST(DirectSsdTest, LeaseValidationSerializationFenceAndPendingVisibility) {
    ScopedEnv quota("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE", "1048576");
    auto p1 = MakePayload(31, 4096);
    auto p2 = MakePayload(32, 4096);
    auto p3 = MakePayload(33, 4096);
    auto p4 = MakePayload(34, 4096);
    TempDir dir("lease");
    auto cfg = MakeFsConfig(dir.path);

    {
        FileStorage fs(cfg, nullptr, "");
        auto* buckets = FileStorageTest::BucketBackend(fs);
        ASSERT_NE(buckets, nullptr);
        ASSERT_TRUE(buckets->Init());

        // Input validation: empty slices and duplicate user_key.
        auto val = WriteDirect(fs, {{"empty", "empty", {}},
                                    MakeItem("dup_k", p1),
                                    {"dup_k", "dup_k_t2", {AsSlice(p1)}}});
        EXPECT_EQ(ResultErrorAt(val, 0), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(ResultErrorAt(val, 1), ErrorCode::OK);
        EXPECT_EQ(ResultErrorAt(val, 2), ErrorCode::INVALID_PARAMS);
        SettleLease(val.lease, {}, {"dup_k"});

        // Per-key serialization blocks a second write until lease settles.
        auto first = WriteDirect(fs, {MakeItem("serial_k", p1)});
        ASSERT_TRUE(first.item_results[0]);
        std::atomic<bool> second_done{false};
        std::promise<void> done_promise;
        auto done_future = done_promise.get_future();
        std::thread waiter([&] {
            auto second = WriteDirect(fs, {MakeItem("serial_k", p2)});
            EXPECT_TRUE(second.item_results[0]);
            SettleLease(second.lease, {"serial_k"}, {});
            second_done.store(true, std::memory_order_release);
            done_promise.set_value();
        });
        EXPECT_TRUE(WaitForDirectWaiters(fs, "serial_k", 2u, &second_done));
        EXPECT_EQ(done_future.wait_for(std::chrono::milliseconds(25)),
                  std::future_status::timeout);
        SettleLease(first.lease, {}, {"serial_k"});
        waiter.join();
        ExpectLoadEqual(*buckets, {{"serial_k", p2}});
        EXPECT_EQ(EvictAll(*buckets), 1u);

        // Pending bucket stays invisible to scan/reclaim/remove until settled.
        auto pending = WriteDirect(fs, {MakeItem("pend_k", p1)});
        ASSERT_TRUE(pending.item_results[0]);
        int64_t pending_id = -1;
        for (const auto& entry : fs::directory_iterator(dir.path)) {
            if (entry.path().extension() == ".bucket") {
                pending_id = std::stoll(entry.path().stem().string());
            }
        }
        ASSERT_GE(pending_id, 0);
        Keys scan_keys;
        std::vector<StorageObjectMetadata> scan_metas;
        std::vector<int64_t> scan_buckets;
        auto scan_res =
            buckets->BucketScan(0, scan_keys, scan_metas, scan_buckets, 10);
        ASSERT_TRUE(scan_res);
        EXPECT_EQ(*scan_res, 0);
        EXPECT_TRUE(scan_keys.empty());
        EXPECT_TRUE(scan_buckets.empty());
        EXPECT_TRUE(buckets->GetReclaimCandidates(0, 10).empty());
        EXPECT_TRUE(buckets->GetMappedBuckets({{"pend_k", 4096}}).empty());
        EXPECT_EQ(buckets->RemoveDeadBuckets({{pending_id, {"pend_k"}}}), 0u);
        buckets->RemoveAll();
        EXPECT_EQ(CountBuckets(dir.path), 0u);
        EXPECT_FALSE(buckets->IsExist("pend_k").value_or(true));
        SettleLease(pending.lease, {}, {"pend_k"});

        // Mixed commit / unknown / rollback and all-rollback bucket delete.
        auto mixed =
            WriteDirect(fs, {MakeItem("mix_ok", p1), MakeItem("mix_unk", p2),
                             MakeItem("mix_fail", p3)});
        ASSERT_TRUE(mixed.item_results[0]);
        ASSERT_TRUE(mixed.item_results[1]);
        ASSERT_TRUE(mixed.item_results[2]);
        EXPECT_EQ(EvictAll(*buckets), 0u);
        SettleLease(mixed.lease, {"mix_ok"}, {"mix_fail"});
        auto all_rb =
            WriteDirect(fs, {MakeItem("all_1", p4), MakeItem("all_2", p4)});
        SettleLease(all_rb.lease, {}, {"all_1", "all_2"});
        EXPECT_FALSE(buckets->IsExist("all_1").value_or(true));
        EXPECT_EQ(CountBuckets(dir.path), 1u);

        // Disk fence wakes blocked key waiter; post-shutdown rejects writes.
        auto fenced = WriteDirect(fs, {MakeItem("fence_k", p2)});
        ErrorCode waiter_err = ErrorCode::OK;
        std::thread fence_waiter([&] {
            waiter_err =
                ResultErrorAt(WriteDirect(fs, {MakeItem("fence_k", p1)}));
        });
        EXPECT_TRUE(WaitForDirectWaiters(fs, "fence_k", 2u));
        FileStorageTest::InjectDiskError(fs, ENODEV);
        fence_waiter.join();
        EXPECT_EQ(waiter_err, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        SettleLease(fenced.lease, {}, {"fence_k"});

        ASSERT_TRUE(fs.Shutdown());
        EXPECT_EQ(ResultErrorAt(WriteDirect(fs, {MakeItem("post_k", p2)})),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    BucketStorageBackend reopened(
        cfg, BucketBackendConfig::FromEnvironment().value());
    ASSERT_TRUE(reopened.Init());
    EXPECT_FALSE(reopened.IsExist("mix_fail").value_or(true));
    auto meta = reopened.GetStoreMetadata();
    ASSERT_TRUE(meta);
    EXPECT_EQ(meta->total_keys, 2);
    EXPECT_GE(meta->total_size, 12288);
    EXPECT_LT(meta->total_size, 65536);
    ExpectLoadEqual(reopened, {{"mix_ok", p1}, {"mix_unk", p2}});
    EXPECT_EQ(EvictAll(reopened), 2u);
    EXPECT_EQ(reopened.GetStoreMetadata()->total_size, 0);
}

TEST(DirectSsdTest, NonBucketRollbackAndPartialOffloadCleanup) {
    auto p1 = MakePayload(41, 4096);
    auto p2 = MakePayload(42, 4096);
    TempDir dir("stub-nb");
    auto cfg = MakeFsConfig(dir.path);
    FileStorage fs(cfg, nullptr, "");
    auto stub = std::make_shared<StubBackend>(cfg);
    FileStorageTest::Backend(fs) = stub;

    stub->supports_rollback = false;
    EXPECT_EQ(ResultErrorAt(WriteDirect(fs, {MakeItem("k1", p1)})),
              ErrorCode::NOT_SUPPORTED);

    stub->supports_rollback = true;
    stub->offload_err = ErrorCode::OBJECT_ALREADY_EXISTS;
    std::vector<WriteItem> two_keys{MakeItem("k1", p1), MakeItem("k2", p1)};
    auto exists_res = fs.WriteDirectBatch(two_keys);
    EXPECT_EQ(ResultErrorAt(exists_res), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_FALSE(exists_res.lease);

    stub->removed.clear();
    stub->offload_err = ErrorCode::FILE_WRITE_FAIL;
    EXPECT_EQ(ResultErrorAt(fs.WriteDirectBatch(two_keys)),
              ErrorCode::FILE_WRITE_FAIL);
    EXPECT_EQ(stub->removed.size(), 2u);

    stub->offload_err = ErrorCode::OK;
    auto normal = WriteDirect(fs, {MakeItem("nb_k", p1)});
    ASSERT_TRUE(normal.item_results[0]);
    ASSERT_TRUE(normal.lease);
    SettleLease(normal.lease, {}, {"nb_k"});
    EXPECT_FALSE(stub->stored.contains("nb_k"));

    // Partial non-bucket BatchOffload (both stored, only oss_a confirmed)
    // removes unconfirmed oss_b immediately so retry succeeds.
    stub->drop_confirm = "oss_b";
    auto partial =
        WriteDirect(fs, {MakeItem("oss_a", p1), MakeItem("oss_b", p2)});
    ASSERT_TRUE(partial.item_results[0]);
    EXPECT_EQ(ResultErrorAt(partial, 1), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_TRUE(stub->stored.contains("oss_a"));
    EXPECT_FALSE(stub->stored.contains("oss_b"));
    SettleLease(partial.lease, {"oss_a"}, {});

    stub->drop_confirm.clear();
    auto retry = WriteDirect(fs, {MakeItem("oss_b", p2)});
    ASSERT_TRUE(retry.item_results[0]);
    SettleLease(retry.lease, {"oss_b"}, {});
    EXPECT_TRUE(stub->stored.contains("oss_a"));
    EXPECT_TRUE(stub->stored.contains("oss_b"));
}

TEST(DirectSsdTest, SettlementMetaFailureDuplicateKeyAndOversizeItem) {
    ScopedEnv quota("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE", "1048576");
    auto p1 = MakePayload(61, 4096);
    auto p2 = MakePayload(62, 4096);
    auto p3 = MakePayload(63, 4096);
    auto p4 = MakePayload(64, 4096);

    // 1. Failed .meta atomic rewrite unlinks stale .meta so rolled-back keys
    //    never resurrect after restart.
    {
        TempDir dir("meta-restart");
        auto cfg = MakeFsConfig(dir.path);
        fs::path blocking_tmp;
        {
            FileStorage fs(cfg, nullptr, "");
            auto* buckets = FileStorageTest::BucketBackend(fs);
            ASSERT_NE(buckets, nullptr);
            ASSERT_TRUE(buckets->Init());
            auto res = WriteDirect(
                fs, {MakeItem("keep_k", p1), MakeItem("drop_k", p2)});
            ASSERT_TRUE(res.item_results[0]);
            ASSERT_TRUE(res.item_results[1]);
            for (const auto& entry : fs::directory_iterator(dir.path)) {
                if (entry.path().extension() == ".meta") {
                    blocking_tmp = entry.path().string() + ".tmp";
                }
            }
            ASSERT_FALSE(blocking_tmp.empty());
            ASSERT_TRUE(fs::create_directory(blocking_tmp));
            SettleLease(res.lease, {"keep_k"}, {"drop_k"});
            EXPECT_TRUE(buckets->IsExist("keep_k").value_or(false));
            EXPECT_FALSE(buckets->IsExist("drop_k").value_or(true));
            ExpectLoadEqual(*buckets, {{"keep_k", p1}});
        }
        fs::remove(blocking_tmp);
        BucketStorageBackend reopened(
            cfg, BucketBackendConfig::FromEnvironment().value());
        ASSERT_TRUE(reopened.Init());
        EXPECT_FALSE(reopened.IsExist("drop_k").value_or(true));
        Keys scan_keys;
        std::vector<StorageObjectMetadata> scan_metas;
        std::vector<int64_t> scan_buckets;
        ASSERT_TRUE(
            reopened.BucketScan(0, scan_keys, scan_metas, scan_buckets, 10));
        EXPECT_EQ(std::find(scan_keys.begin(), scan_keys.end(), "drop_k"),
                  scan_keys.end());
        Payload drop_buf(p2.size());
        std::unordered_map<std::string, Slice> load_req{
            {"drop_k", AsSlice(drop_buf)}};
        EXPECT_FALSE(reopened.BatchLoad(load_req));
    }

    // 2. Duplicate k_dup skipped in a newer bucket: rolling back the sibling
    //    removes that bucket, while committing a sibling rewrites .meta
    //    without k_dup so restart preserves the original p1 payload.
    {
        TempDir dir("dup-settle");
        auto cfg = MakeFsConfig(dir.path);
        {
            FileStorage fs(cfg, nullptr, "");
            auto* buckets = FileStorageTest::BucketBackend(fs);
            ASSERT_NE(buckets, nullptr);
            ASSERT_TRUE(buckets->Init());

            auto b1 = WriteDirect(fs, {MakeItem("k_dup", p1)});
            ASSERT_TRUE(b1.item_results[0]);
            SettleLease(b1.lease, {"k_dup"}, {});

            auto b2 = WriteDirect(
                fs, {MakeItem("k_dup", p2), MakeItem("k_drop", p3)});
            EXPECT_EQ(ResultErrorAt(b2, 0), ErrorCode::FILE_WRITE_FAIL);
            ASSERT_TRUE(b2.item_results[1]);
            SettleLease(b2.lease, {}, {"k_drop"});
            EXPECT_EQ(CountBuckets(dir.path), 1u);

            auto b3 = WriteDirect(
                fs, {MakeItem("k_dup", p2), MakeItem("k_fresh", p4)});
            EXPECT_EQ(ResultErrorAt(b3, 0), ErrorCode::FILE_WRITE_FAIL);
            ASSERT_TRUE(b3.item_results[1]);
            SettleLease(b3.lease, {"k_fresh"}, {});
            ExpectLoadEqual(*buckets, {{"k_dup", p1}, {"k_fresh", p4}});
        }
        BucketStorageBackend reopened(
            cfg, BucketBackendConfig::FromEnvironment().value());
        ASSERT_TRUE(reopened.Init());
        EXPECT_FALSE(reopened.IsExist("k_drop").value_or(true));
        ExpectLoadEqual(reopened, {{"k_dup", p1}, {"k_fresh", p4}});
        EXPECT_EQ(EvictAll(reopened), 2u);
        EXPECT_EQ(reopened.GetStoreMetadata()->total_size, 0);
    }

    // 3. Single payload exceeding bucket_size_limit is rejected before
    //    grouping or GPU host staging, while valid siblings still commit.
    {
        ScopedEnv limit("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "4096");
        TempDir dir("oversize-item");
        auto cfg = MakeFsConfig(dir.path);
        FileStorage fs(cfg, nullptr, "");
        auto* buckets = FileStorageTest::BucketBackend(fs);
        ASSERT_NE(buckets, nullptr);
        ASSERT_TRUE(buckets->Init());
        ScopedFakeDevice fake_dev;
        auto small = MakePayload(65, 2048);
        auto res = WriteDirect(
            fs, {{"big_gpu",
                  "big_gpu",
                  {{fake_dev.data(), ScopedFakeDevice::kBufferSize}}},
                 MakeItem("small_ok", small)});
        EXPECT_EQ(ResultErrorAt(res, 0), ErrorCode::UNABLE_OFFLOAD);
        ASSERT_TRUE(res.item_results[1]);
        EXPECT_TRUE(fake_dev.device().d2h_dsts.empty());
        SettleLease(res.lease, {"small_ok"}, {});
        ExpectLoadEqual(*buckets, {{"small_ok", small}});
    }
}

TEST(DirectSsdTest, MixedBatchAndSessionRevocation) {
    ScopedEnv cap("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES", "65536");
    DirectEnv env(/*direct_ssd=*/true, 16 << 20);
    ASSERT_TRUE(env.ok);
    auto& client = *env.client;
    auto small = MakePayload(51, 4096);
    auto large = MakePayload(52, 131072);

    ASSERT_EQ(env.BatchPut({"mix_ssd_k", "mix_dram_k"}, {small, large}),
              (Codes{0, 0}));
    EXPECT_TRUE(
        client.get_replica_desc("mix_ssd_k")[0].is_local_disk_replica());
    EXPECT_TRUE(client.get_replica_desc("mix_dram_k")[0].is_memory_replica());
    env.ExpectReadEqual("mix_ssd_k", small);
    env.ExpectReadEqual("mix_dram_k", large);

    auto start_session = [&](const std::string& key, size_t size,
                             const ReplicateConfig& cfg) {
        return client.batch_put_session_start({key}, {size}, cfg);
    };
    auto empty_group_cfg = DirectConfig();
    empty_group_cfg.group_ids = Keys{""};
    EXPECT_EQ(env.Put("empty_grp_k", small, empty_group_cfg), 0);
    EXPECT_EQ(start_session("empty_sess", 4096, empty_group_cfg),
              (Codes{toInt(ErrorCode::NOT_SUPPORTED)}));
    EXPECT_EQ(env.Put("empty_sess", small, empty_group_cfg), 0);
    env.ExpectReadEqual("empty_sess", small);

    const UUID holder = generate_uuid();
    MasterClient mc(holder);
    ASSERT_EQ(mc.Connect(env.master.master_address()), ErrorCode::OK);
    ASSERT_TRUE(mc.MountLocalDiskSegment(holder, true, FreeLocalAddr()));
    ASSERT_TRUE(mc.ReportSsdCapacity(holder, 1 << 20));
    std::vector<WeightAffinityMappingEntry> layout{
        {"cold_fail_k", 131072, "t"}};
    BeginWeightImportRequest req;
    req.identity = {"default", "ns", "m", "1", 1};
    req.payload_layout = layout;
    req.expected_payload_count = 1;
    req.expected_logical_bytes = 131072;
    req.affinity_summary = {1, ComputeWeightAffinityMappingSha256(layout)};
    req.policy.emplace().preferred_residency = WeightResidencyState::COLD;
    auto imported = mc.BeginWeightImport(req);
    ASSERT_TRUE(imported && *imported);

    ReplicateConfig weight_cfg;
    weight_cfg.data_type = ObjectDataType::WEIGHT;
    weight_cfg.group_ids = Keys{(*imported)->manifest.payload_group_id};
    weight_cfg.residency_affinity_ids = Keys{"t"};
    auto first = start_session("cold_fail_k", 131072, weight_cfg);
    auto second = start_session("cold_fail_k", 131072, weight_cfg);
    EXPECT_NE(first[0], 0);
    EXPECT_EQ(second[0], first[0]);
    EXPECT_NE(second[0], toInt(ErrorCode::REPLICA_IS_NOT_READY));
}

TEST(DirectSsdTest, MultiSliceExceedingIovMaxAndDeviceCoalescing) {
    ScopedEnv no_uring("MOONCAKE_OFFLOAD_USE_URING", "false");
    ScopedEnv no_odirect("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "0");
    DirectEnv env(/*direct_ssd=*/true, 0);
    ASSERT_TRUE(env.ok);

    // 1. Default POSIX mode handles > IOV_MAX total slices in one batch.
#ifdef IOV_MAX
    constexpr size_t kIovLimit = static_cast<size_t>(IOV_MAX);
#else
    constexpr size_t kIovLimit = 1024;
#endif
    constexpr size_t kSlices = 64;
    constexpr size_t kSliceBytes = 64;
    constexpr size_t kKeys = kIovLimit / kSlices + 2;
    static_assert(kKeys * kSlices > kIovLimit);
    Keys keys;
    std::vector<Payload> payloads(kKeys);
    std::vector<std::vector<void*>> ptrs(kKeys);
    std::vector<std::vector<size_t>> sizes(kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("iov_k_" + std::to_string(i));
        payloads[i] =
            MakePayload(static_cast<uint8_t>(i + 1), kSlices * kSliceBytes);
        for (size_t j = 0; j < kSlices; ++j) {
            ptrs[i].push_back(payloads[i].data() + j * kSliceBytes);
            sizes[i].push_back(kSliceBytes);
        }
    }
    ASSERT_EQ(env.client->batch_put_from_multi_buffers(keys, ptrs, sizes,
                                                       DirectConfig()),
              Codes(kKeys, 0));
    for (size_t i = 0; i < kKeys; ++i)
        env.ExpectReadEqual(keys[i], payloads[i]);

    // 2. Contiguous device slices (including 0-byte gaps) coalesce into one
    //    staged buffer, mixed host+device preserves order, and D2H failure
    //    leaves sibling keys intact.
    ScopedFakeDevice fake_dev;
    auto& dev = fake_dev.device();
    char* dev_buf = fake_dev.data();
    constexpr size_t kDevSlices = 16;
    constexpr size_t kDevBytes = 256;
    constexpr size_t kDevTotal = kDevSlices * kDevBytes;
    static_assert(kDevTotal <= ScopedFakeDevice::kBufferSize);

    Payload want = MakePayload(99, kDevTotal);
    std::memcpy(dev_buf, want.data(), want.size());
    std::vector<void*> dev_ptrs;
    std::vector<size_t> dev_sizes;
    for (size_t j = 0; j < kDevSlices; ++j) {
        if (j == 4) {
            dev_ptrs.push_back(dev_buf);
            dev_sizes.push_back(0);
        }
        dev_ptrs.push_back(dev_buf + j * kDevBytes);
        dev_sizes.push_back(kDevBytes);
    }
    ASSERT_EQ(env.client->batch_put_from_multi_buffers(
                  {"dev_coal_k"}, {dev_ptrs}, {dev_sizes}, DirectConfig()),
              Codes{0});
    EXPECT_EQ(dev.set_ctx_calls, 1u);
    ASSERT_EQ(dev.d2h_dsts.size(), kDevSlices);
    for (size_t j = 1; j < kDevSlices; ++j) {
        EXPECT_EQ(dev.d2h_dsts[j], dev.d2h_dsts[0] + j * kDevBytes);
    }
    env.ExpectReadEqual("dev_coal_k", want);

    Payload h0 = MakePayload(11, 128);
    Payload h1 = MakePayload(22, 128);
    Payload mixed_want;
    mixed_want.insert(mixed_want.end(), h0.begin(), h0.end());
    mixed_want.insert(mixed_want.end(), want.begin(), want.begin() + 512);
    mixed_want.insert(mixed_want.end(), h1.begin(), h1.end());
    dev.set_ctx_calls = 0;
    dev.d2h_dsts.clear();
    ASSERT_EQ(
        env.client->batch_put_from_multi_buffers(
            {"dev_mix_k"}, {{h0.data(), dev_buf, dev_buf + 256, h1.data()}},
            {{128, 256, 256, 128}}, DirectConfig()),
        Codes{0});
    EXPECT_EQ(dev.set_ctx_calls, 1u);
    ASSERT_EQ(dev.d2h_dsts.size(), 2u);
    EXPECT_EQ(dev.d2h_dsts[1], dev.d2h_dsts[0] + 256);
    env.ExpectReadEqual("dev_mix_k", mixed_want);

    dev.d2h_dsts.clear();
    dev.fail_after_copies = 1;
    auto rc = env.client->batch_put_from_multi_buffers(
        {"dev_fail_k", "host_ok_k"}, {{dev_buf, dev_buf + 256}, {h0.data()}},
        {{256, 256}, {128}}, DirectConfig());
    dev.fail_after_copies = -1;
    ASSERT_EQ(rc.size(), 2u);
    EXPECT_NE(rc[0], 0);
    EXPECT_EQ(rc[1], 0);
    env.ExpectReadEqual("host_ok_k", h0);
}

TEST(DirectSsdTest, EvictionPinTenantScopeRemoveReputAndStrictDirect) {
    // 1. OffsetAllocator FIFO eviction skips pending direct-write keys until
    //    their leases settle, so oa_a stays readable after oa_b crosses
    //    watermark.
    {
        ScopedEnv desc("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                       "offset_allocator_storage_backend");
        ScopedEnv pol("MOONCAKE_OFFSET_EVICTION_POLICY", "fifo");
        ScopedEnv cap("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES", "65536");
        DirectEnv env(/*direct_ssd=*/true, 0);
        ASSERT_TRUE(env.ok);
        auto& client = RealClientShutdownTestPeer::GetClient(*env.client);
        std::promise<void> a_written;
        std::promise<void> release_a;
        auto a_written_fut = a_written.get_future();
        auto release_a_fut = release_a.get_future().share();
        client.SetLocalDiskWriteHandler([&](const auto& reqs) {
            auto out =
                RealClientShutdownTestPeer::HandleWrites(*env.client, reqs);
            if (!reqs.empty() && reqs[0].key == "oa_a") {
                a_written.set_value();
                release_a_fut.wait();
            }
            return out;
        });
        auto pay_a = MakePayload(71, 28 * 1024);
        auto pay_b = MakePayload(72, 28 * 1024);
        int rc_a = -1;
        std::thread writer_a([&] { rc_a = env.Put("oa_a", pay_a); });
        EXPECT_EQ(a_written_fut.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        const int rc_b = env.Put("oa_b", pay_b);
        release_a.set_value();
        writer_a.join();
        client.SetLocalDiskWriteHandler({});
        ASSERT_EQ(rc_a, 0);
        EXPECT_EQ(rc_b, 0);
        env.ExpectReadEqual("oa_a", pay_a);
        env.ExpectReadEqual("oa_b", pay_b);
    }

    // 2. With --enable_multi_tenants=false, a "blue" writer scopes disk keys
    //    to the master-resolved "default" tenant so a "default" reader and
    //    owner dangling-replica probes stay consistent.
    {
        TempDir dir("tenant-scope");
        testing::InProcMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                     .set_enable_offload(true)
                                     .set_direct_ssd_mode(true)
                                     .set_enable_multi_tenants(false)
                                     .build()));
        RealClient blue_writer;
        RealClient default_reader;
        ASSERT_EQ(
            blue_writer.setup_real(FreeLocalAddr(), "P2PHANDSHAKE", 0, 8 << 20,
                                   "tcp", "", master.master_address(), nullptr,
                                   "", true, dir.path.string(), "blue"),
            0);
        ASSERT_EQ(default_reader.setup_real(FreeLocalAddr(), "P2PHANDSHAKE", 0,
                                            8 << 20, "tcp", "",
                                            master.master_address(), nullptr,
                                            "", false, "", "default"),
                  0);
        auto pay = MakePayload(73, 4096);
        ASSERT_EQ(blue_writer.put("tenant_k", {pay.data(), pay.size()},
                                  DirectConfig()),
                  0);
        EXPECT_TRUE(RealClientShutdownTestPeer::GetFileStorage(blue_writer)
                        .Exists(TenantId::Default().MakeScopedKey("tenant_k"))
                        .value_or(false));
        ExpectGetBufferEqual(default_reader, "tenant_k", pay);
        ExpectGetBufferEqual(blue_writer, "tenant_k", pay);
        EXPECT_EQ(blue_writer.put("tenant_k", {pay.data(), pay.size()},
                                  DirectConfig()),
                  0);
        ExpectGetBufferEqual(default_reader, "tenant_k", pay);
        MasterClient regex_mc(generate_uuid());
        ASSERT_EQ(regex_mc.Connect(master.master_address()), ErrorCode::OK);
        auto regex_res = regex_mc.GetReplicaListByRegex("^tenant_k$");
        ASSERT_TRUE(regex_res);
        ASSERT_EQ(regex_res->count("tenant_k"), 1u);
        ASSERT_FALSE(regex_res->at("tenant_k").empty());
        const auto& regex_disk =
            regex_res->at("tenant_k")[0].get_local_disk_descriptor();
        ASSERT_TRUE(regex_disk.resolved_tenant_id.has_value());
        EXPECT_EQ(*regex_disk.resolved_tenant_id, "default");
        EXPECT_EQ(default_reader.tearDownAll(), 0);
        EXPECT_EQ(blue_writer.tearDownAll(), 0);
        master.Stop();
    }

    // 3. Remove(rm_a, true) when rm_b keeps their shared bucket alive allows
    //    re-inserting a new rm_a while keeping rm_b readable.
    // 4. Strict direct RDMA put returns NOT_SUPPORTED without invoking the
    //    local-disk handler, and an ordinary retry on the same key succeeds.
    {
        DirectEnv env(/*direct_ssd=*/true, 0);
        ASSERT_TRUE(env.ok);
        auto pay_a1 = MakePayload(74, 4096);
        auto pay_b = MakePayload(75, 4096);
        auto pay_a2 = MakePayload(76, 4096);
        ASSERT_EQ(env.BatchPut({"rm_a", "rm_b"}, {pay_a1, pay_b}),
                  (Codes{0, 0}));
        EXPECT_EQ(CountBuckets(env.dir.path), 1u);
        ASSERT_EQ(env.client->remove("rm_a", true), 0);
        EXPECT_EQ(CountBuckets(env.dir.path), 1u);
        ASSERT_EQ(env.Put("rm_a", pay_a2), 0);
        env.ExpectReadEqual("rm_a", pay_a2);
        env.ExpectReadEqual("rm_b", pay_b);

        auto& client = RealClientShutdownTestPeer::GetClient(*env.client);
        std::atomic<size_t> disk_calls{0};
        client.SetLocalDiskWriteHandler([&](const auto& reqs) {
            disk_calls.fetch_add(1, std::memory_order_relaxed);
            return RealClientShutdownTestPeer::HandleWrites(*env.client, reqs);
        });
        Payload reg(4096, 0x5a);
        ASSERT_EQ(env.client->register_buffer(reg.data(), reg.size()), 0);
        EXPECT_EQ(env.client->put_from_direct("strict_k", reg.data(),
                                              reg.size(), DirectConfig()),
                  toInt(ErrorCode::NOT_SUPPORTED));
        EXPECT_EQ(disk_calls.load(std::memory_order_relaxed), 0u);
        ASSERT_EQ(env.Put("strict_k", pay_a2), 0);
        EXPECT_EQ(disk_calls.load(std::memory_order_relaxed), 1u);
        env.ExpectReadEqual("strict_k", pay_a2);
        EXPECT_EQ(env.client->unregister_buffer(reg.data()), 0);
        client.SetLocalDiskWriteHandler({});

        // DrainLocalDiskSegment wakes blocked direct-write waiters and waits
        // for in-flight direct writes to finish before returning.
        auto& fs = RealClientShutdownTestPeer::GetFileStorage(*env.client);
        auto held = WriteDirect(fs, {MakeItem("drain_k", pay_b)});
        ASSERT_TRUE(held.item_results[0]);
        ErrorCode drain_err = ErrorCode::OK;
        std::thread drain_waiter([&] {
            drain_err =
                ResultErrorAt(WriteDirect(fs, {MakeItem("drain_k", pay_a2)}));
        });
        EXPECT_TRUE(WaitForDirectWaiters(fs, "drain_k", 2u));
        EXPECT_TRUE(fs.DrainLocalDiskSegment(0));
        drain_waiter.join();
        EXPECT_EQ(drain_err, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        SettleLease(held.lease, {}, {"drain_k"});
    }
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
