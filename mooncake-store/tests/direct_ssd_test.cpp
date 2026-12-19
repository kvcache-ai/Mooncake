// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <limits>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "file_storage.h"
#include "master_service.h"
#include "pinned_buffer_pool.h"
#include "real_client.h"
#include "storage_backend.h"
#include "test_server_helpers.h"

namespace mooncake {

class FileStorageTest {
   public:
    static void SetBackendForTest(
        FileStorage& fs, std::shared_ptr<StorageBackendInterface> backend) {
        fs.storage_backend_ = std::move(backend);
        fs.bucket_backend_ = nullptr;
    }
    static BucketStorageBackend* GetBucketBackend(FileStorage& fs) {
        return fs.bucket_backend_;
    }
};

namespace {

class ScopedTempDir {
   public:
    explicit ScopedTempDir(const std::string& prefix) {
        auto pat =
            (std::filesystem::temp_directory_path() / (prefix + "-XXXXXX"))
                .string();
        if (char* res = mkdtemp(pat.data())) path_ = res;
        EXPECT_FALSE(path_.empty());
    }
    ~ScopedTempDir() {
        std::error_code ec;
        if (!path_.empty()) std::filesystem::remove_all(path_, ec);
    }
    const std::filesystem::path& path() const { return path_; }
    ScopedTempDir(const ScopedTempDir&) = delete;
    ScopedTempDir& operator=(const ScopedTempDir&) = delete;

   private:
    std::filesystem::path path_;
};

class ScopedEnvVar {
   public:
    ScopedEnvVar(std::string name, const std::string& value)
        : name_(std::move(name)) {
        if (const char* prev = std::getenv(name_.c_str())) prev_ = prev;
        setenv(name_.c_str(), value.c_str(), 1);
    }
    ~ScopedEnvVar() {
        if (prev_) {
            setenv(name_.c_str(), prev_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }
    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    std::string name_;
    std::optional<std::string> prev_;
};

size_t CountBucketFiles(const std::filesystem::path& dir) {
    size_t count = 0;
    for (const auto& e : std::filesystem::recursive_directory_iterator(dir)) {
        if (e.is_regular_file() && e.path().extension() == ".bucket") ++count;
    }
    return count;
}

std::vector<char> MakePayload(size_t seed, size_t bytes) {
    std::vector<char> buf(bytes);
    for (size_t b = 0; b < bytes; ++b) {
        buf[b] = static_cast<char>((seed * 31 + b * 17) & 0xff);
    }
    return buf;
}

Slice HostSlice(std::vector<char>& buf,
                Slice::BufferKind kind = Slice::BufferKind::kHost) {
    return Slice{buf.data(), buf.size(), kind};
}

FileStorage::DirectWriteItem MakeDirectItem(
    std::string key, std::vector<char>& buf, ReplicaID res = 0,
    Slice::BufferKind kind = Slice::BufferKind::kHost) {
    return {key, key, {HostSlice(buf, kind)}, res};
}

ReplicateConfig DirectCfg(bool prefer_local = false) {
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    cfg.data_type = ObjectDataType::KVCACHE;
    cfg.prefer_alloc_in_same_node = prefer_local;
    return cfg;
}

class ZeroDramDirectClient {
   public:
    ZeroDramDirectClient(const std::string& storage_path,
                         bool direct_ssd_mode) {
        EXPECT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_enable_offload(true)
                                      .set_direct_ssd_mode(direct_ssd_mode)
                                      .build()));
        auto ports = getFreeTcpPorts(1);
        EXPECT_EQ(ports.size(), 1u);
        client_ = std::make_unique<RealClient>();
        EXPECT_EQ(client_->setup_real("127.0.0.1:" + std::to_string(ports[0]),
                                      "P2PHANDSHAKE", 0, 8 * 1024 * 1024, "tcp",
                                      "", master_.master_address(), nullptr, "",
                                      true, storage_path),
                  0);
    }
    ~ZeroDramDirectClient() {
        if (client_) {
            EXPECT_EQ(client_->tearDownAll(), 0);
            client_.reset();
        }
        master_.Stop();
    }

    RealClient& client() { return *client_; }

    int Put(const std::string& key, const std::vector<char>& data,
            const ReplicateConfig& cfg = DirectCfg()) {
        return client_->put(key, {data.data(), data.size()}, cfg);
    }

    void ExpectReadExact(const std::string& key,
                         const std::vector<char>& expected) {
        std::vector<char> out(expected.size(), 0);
        std::vector<std::vector<void*>> ptrs{{out.data()}};
        std::vector<std::vector<size_t>> sizes{{out.size()}};
        auto rc =
            client_->batch_get_into_multi_buffers({key}, ptrs, sizes, true);
        ASSERT_EQ(rc.size(), 1u);
        EXPECT_EQ(rc[0], static_cast<int>(expected.size()));
        EXPECT_EQ(out, expected);
    }

   private:
    testing::InProcMaster master_;
    std::unique_ptr<RealClient> client_;
};

class StandaloneFileStorageFixture {
   public:
    explicit StandaloneFileStorageFixture(const std::string& prefix)
        : dir_(prefix) {
        EXPECT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_enable_offload(true)
                                      .set_direct_ssd_mode(true)
                                      .build()));
        auto ports = getFreeTcpPorts(1);
        EXPECT_EQ(ports.size(), 1u);
        auto addr = "127.0.0.1:" + std::to_string(ports[0]);
        auto cli = Client::Create(addr, "P2PHANDSHAKE", "tcp", std::nullopt,
                                  master_.master_address());
        EXPECT_TRUE(cli.has_value());
        client_ = *cli;
        fs_cfg_.storage_filepath = dir_.path().string();
        fs_ = std::make_unique<FileStorage>(fs_cfg_, client_, addr);
        EXPECT_TRUE(fs_->Init().has_value());
    }
    ~StandaloneFileStorageFixture() {
        if (fs_) {
            (void)fs_->Shutdown();
            fs_.reset();
        }
        client_.reset();
        master_.Stop();
    }

    FileStorage& fs() { return *fs_; }
    Client& client() { return *client_; }
    const FileStorageConfig& fs_cfg() const { return fs_cfg_; }
    BucketStorageBackend* bucket() {
        return FileStorageTest::GetBucketBackend(*fs_);
    }
    void StopMaster() { master_.Stop(); }

   private:
    ScopedTempDir dir_;
    testing::InProcMaster master_;
    std::shared_ptr<Client> client_;
    FileStorageConfig fs_cfg_;
    std::unique_ptr<FileStorage> fs_;
};

class StubDirectBackend final : public StorageBackendInterface {
   public:
    explicit StubDirectBackend(const FileStorageConfig& cfg)
        : StorageBackendInterface(cfg) {}
    ErrorCode batch_error = ErrorCode::OBJECT_ALREADY_EXISTS;
    std::vector<std::string> removed_keys;

    tl::expected<void, ErrorCode> Init() override { return {}; }
    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>&,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>,
        EvictionHandler) override {
        return tl::make_unexpected(batch_error);
    }
    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        return {};
    }
    tl::expected<bool, ErrorCode> IsExist(const std::string&) override {
        return false;
    }
    tl::expected<bool, ErrorCode> IsEnableOffloading() override { return true; }
    tl::expected<void, ErrorCode> ScanMeta(
        const std::function<ErrorCode(const std::vector<std::string>&,
                                      std::vector<StorageObjectMetadata>&)>&)
        override {
        return {};
    }
    void RemoveKeys(const std::vector<std::string>& keys) override {
        removed_keys.insert(removed_keys.end(), keys.begin(), keys.end());
    }
};

TEST(DirectSsdTest, DisabledFlagRejectsZeroDramPut) {
    ScopedTempDir dir("direct-ssd-off");
    ZeroDramDirectClient env(dir.path().string(), false);
    EXPECT_NE(env.Put("off_key", MakePayload(2, 4096)), 0);
}

TEST(DirectSsdTest, PinnedBufferPoolPageableReturnsEmptyOnHugeOom) {
    auto buf = PinnedBufferPool::Buffer::Pageable(
        std::numeric_limits<size_t>::max() / 2);
    EXPECT_EQ(buf.data, nullptr);
    EXPECT_EQ(buf.capacity, 0u);
}

TEST(DirectSsdTest, StorageBackendAdaptorRemoveKeysDoesNotUnderflowOnMissing) {
    ScopedTempDir dir("direct-ssd-fpk");
    FileStorageConfig cfg;
    cfg.storage_filepath = dir.path().string();
    cfg.storage_backend_type = StorageBackendType::kFilePerKey;
    cfg.total_keys_limit = 1;
    cfg.total_size_limit = 1024 * 1024;
    FilePerKeyConfig fpk_cfg;
    fpk_cfg.enable_eviction = false;
    StorageBackendAdaptor adaptor(cfg, fpk_cfg);
    ASSERT_TRUE(adaptor.Init().has_value());
    ASSERT_TRUE(
        adaptor.ScanMeta([](const auto&, auto&) { return ErrorCode::OK; })
            .has_value());

    auto p = MakePayload(3, 4096);
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"k_exist_1", {HostSlice(p)}}, {"k_exist_2", {HostSlice(p)}}};
    ASSERT_TRUE(adaptor.BatchOffload(batch, nullptr).has_value());
    EXPECT_TRUE(adaptor.IsExist("k_exist_1").value_or(false));
    EXPECT_FALSE(adaptor.IsEnableOffloading().value_or(true));

    adaptor.RemoveKeys({"missing_1", "missing_2", "missing_3"});
    EXPECT_FALSE(adaptor.IsEnableOffloading().value_or(true));
    adaptor.RemoveKeys({"k_exist_1"});
    EXPECT_FALSE(adaptor.IsExist("k_exist_1").value_or(true));
    EXPECT_TRUE(adaptor.IsEnableOffloading().value_or(false));
}

TEST(DirectSsdTest, OffsetAllocatorRemoveKeysInvalidatesAndFreesSpace) {
    ScopedTempDir dir("direct-ssd-offalloc");
    FileStorageConfig cfg;
    cfg.storage_filepath = dir.path().string();
    cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
    cfg.total_keys_limit = 100;
    cfg.total_size_limit = 2 * 1024 * 1024;
    OffsetAllocatorBackendConfig oa_cfg;
    oa_cfg.persist_mode = OffsetPersistMode::kDisabled;
    OffsetAllocatorStorageBackend backend(cfg, oa_cfg);
    ASSERT_TRUE(backend.Init().has_value());

    auto p1 = MakePayload(11, 8192), p2 = MakePayload(12, 8192);
    std::unordered_map<std::string, std::vector<Slice>> batch{
        {"oa_k1", {HostSlice(p1)}}, {"oa_k2", {HostSlice(p2)}}};
    ASSERT_TRUE(backend.BatchOffload(batch, nullptr).has_value());
    backend.RemoveKeys({"oa_k1", "oa_missing"});
    EXPECT_FALSE(backend.IsExist("oa_k1").value_or(true));
    EXPECT_TRUE(backend.IsExist("oa_k2").value_or(false));

    std::unordered_map<std::string, std::vector<Slice>> rebatch{
        {"oa_k1", {HostSlice(p1)}}};
    ASSERT_TRUE(backend.BatchOffload(rebatch, nullptr).has_value());
    EXPECT_TRUE(backend.IsExist("oa_k1").value_or(false));
}

TEST(DirectSsdTest, FilePerKeyDirectBatchRoundTrip) {
    ScopedTempDir dir("direct-ssd-rollback");
    ScopedEnvVar backend_env("MOONCAKE_OFFLOAD_STORAGE_BACKEND_TYPE",
                             "file_per_key");
    ZeroDramDirectClient env(dir.path().string(), true);
    auto p1 = MakePayload(21, 4096), p2 = MakePayload(22, 4096);
    ASSERT_EQ(
        env.client().put_batch({"fpk_a", "fpk_b"},
                               {{p1.data(), p1.size()}, {p2.data(), p2.size()}},
                               DirectCfg()),
        0);
    env.ExpectReadExact("fpk_a", p1);
    env.ExpectReadExact("fpk_b", p2);
}

TEST(DirectSsdTest, DirectWriteRejectsInvalidDeviceKindOnHostPointer) {
    StandaloneFileStorageFixture fix("direct-ssd-kind");
    std::vector<char> host_buf(4096, 0x5a);
    std::vector<FileStorage::DirectWriteItem> items{
        MakeDirectItem("bad_kind_k", host_buf, 0, Slice::BufferKind::kDevice)};
    auto res = fix.fs().WriteDirectBatch(items);
    ASSERT_EQ(res.item_results.size(), 1u);
    EXPECT_EQ(res.item_results[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(static_cast<bool>(res.lease));

    ASSERT_TRUE(fix.fs().Shutdown().has_value());
    items[0].slices[0].kind = Slice::BufferKind::kHost;
    auto post = fix.fs().WriteDirectBatch(items);
    ASSERT_EQ(post.item_results.size(), 1u);
    EXPECT_EQ(post.item_results[0].error(),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(DirectSsdTest, ZeroDramSinglePutAndRebalancedThreeDiskNoTailBucket) {
    ScopedTempDir d1("direct-ssd-3d-1"), d2("direct-ssd-3d-2"),
        d3("direct-ssd-3d-3");
    ScopedEnvVar workers("MOONCAKE_OFFLOAD_WRITE_WORKERS", "3");
    ScopedEnvVar limit("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "262144");
    ZeroDramDirectClient env(d1.path().string() + "," + d2.path().string() +
                                 "," + d3.path().string(),
                             true);

    std::vector<std::string> keys;
    std::vector<std::vector<char>> bufs;
    std::vector<std::vector<void*>> ptrs;
    std::vector<std::vector<size_t>> sizes;
    for (size_t i = 0; i < 10; ++i) {
        keys.push_back("rebal_k_" + std::to_string(i));
        bufs.push_back(MakePayload(i + 11, 16384));
        ptrs.push_back({bufs.back().data()});
        sizes.push_back({16384});
    }
    auto put_rc = env.client().batch_put_from_multi_buffers(
        keys, ptrs, sizes, DirectCfg(/*prefer_local=*/true));
    ASSERT_EQ(put_rc.size(), 10u);
    for (int rc : put_rc) EXPECT_EQ(rc, 0);
    EXPECT_EQ(CountBucketFiles(d1.path()) + CountBucketFiles(d2.path()) +
                  CountBucketFiles(d3.path()),
              3u);
    for (size_t i = 0; i < 10; ++i) env.ExpectReadExact(keys[i], bufs[i]);

    // Single put (idempotent on duplicate) + span put_batch round-trip.
    auto single = MakePayload(99, 8192);
    ASSERT_EQ(env.Put("single_direct_k", single), 0);
    EXPECT_EQ(env.client().isExist("single_direct_k"), 1);
    EXPECT_EQ(env.Put("single_direct_k", single), 0);
    env.ExpectReadExact("single_direct_k", single);

    auto b1 = MakePayload(61, 16384), b2 = MakePayload(62, 16384);
    ASSERT_EQ(
        env.client().put_batch({"span_b1", "span_b2"},
                               {{b1.data(), b1.size()}, {b2.data(), b2.size()}},
                               DirectCfg()),
        0);
    env.ExpectReadExact("span_b1", b1);
    env.ExpectReadExact("span_b2", b2);
}

TEST(DirectSsdTest, DirectWriteRemapsObjectAlreadyExistsAndRollsBackMidBatch) {
    StandaloneFileStorageFixture fix("direct-ssd-stub");
    auto stub = std::make_shared<StubDirectBackend>(fix.fs_cfg());
    FileStorageTest::SetBackendForTest(fix.fs(), stub);

    std::vector<char> payload(4096, 0x3c);
    std::vector<FileStorage::DirectWriteItem> items{
        MakeDirectItem("evict_race_k1", payload, 101),
        MakeDirectItem("evict_race_k2", payload, 102)};

    stub->batch_error = ErrorCode::OBJECT_ALREADY_EXISTS;
    auto r1 = fix.fs().WriteDirectBatch(items);
    ASSERT_EQ(r1.item_results.size(), 2u);
    EXPECT_EQ(r1.item_results[0].error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_EQ(r1.item_results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_FALSE(static_cast<bool>(r1.lease));

    stub->removed_keys.clear();
    stub->batch_error = ErrorCode::FILE_WRITE_FAIL;
    auto r2 = fix.fs().WriteDirectBatch(items);
    ASSERT_EQ(r2.item_results.size(), 2u);
    EXPECT_EQ(r2.item_results[0].error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_EQ(r2.item_results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_EQ(stub->removed_keys.size(), 2u);
}

TEST(DirectSsdTest, LocalDiskWriteLeaseHoldsPinUntilCommitAndReleasesOnDrop) {
    StandaloneFileStorageFixture fix("direct-ssd-lease-pin");
    auto* bucket = fix.bucket();
    ASSERT_NE(bucket, nullptr);

    std::vector<char> b1(4096, 0x21), b2(4096, 0x22);
    auto r1 = fix.fs().WriteDirectBatch(
        std::array{MakeDirectItem("lease_ok_k", b1, 201)});
    ASSERT_TRUE(r1.item_results[0].has_value() && static_cast<bool>(r1.lease));
    EXPECT_TRUE(bucket->HasPendingNotificationBuckets());
    r1.lease.CommitKeys(std::array<std::string, 1>{"lease_ok_k"});
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
    EXPECT_TRUE(bucket->IsExist("lease_ok_k").value_or(false));

    auto r2 = fix.fs().WriteDirectBatch(
        std::array{MakeDirectItem("lease_drop_k", b2, 202)});
    ASSERT_TRUE(r2.item_results[0].has_value());
    EXPECT_TRUE(bucket->HasPendingNotificationBuckets());
    r2.lease.Reset();
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
    EXPECT_TRUE(bucket->IsExist("lease_drop_k").value_or(false));
}

TEST(DirectSsdTest, LocalDiskWriteLeasePartialMixedRollbackAndPreserveUnknown) {
    StandaloneFileStorageFixture fix("direct-ssd-lease-mixed");
    auto* bucket = fix.bucket();
    ASSERT_NE(bucket, nullptr);

    std::vector<char> p1(4096, 0x31), p2(4096, 0x32), p3(4096, 0x33),
        p4(4096, 0x34);
    auto res = fix.fs().WriteDirectBatch(std::array{
        MakeDirectItem("mix_ok", p1, 301), MakeDirectItem("mix_unk", p2, 302),
        MakeDirectItem("mix_fail", p3, 303)});
    for (const auto& r : res.item_results) ASSERT_TRUE(r.has_value());
    EXPECT_TRUE(bucket->HasPendingNotificationBuckets());

    res.lease.CommitKeys(std::array<std::string, 1>{"mix_ok"});
    EXPECT_TRUE(bucket->HasPendingNotificationBuckets());
    res.lease.PreserveUnknownKeys(std::array<std::string, 1>{"mix_unk"});
    EXPECT_TRUE(bucket->HasPendingNotificationBuckets());
    res.lease.RollbackKeys(std::array<std::string, 1>{"mix_fail"});
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
    EXPECT_TRUE(bucket->IsExist("mix_ok").value_or(false));
    EXPECT_TRUE(bucket->IsExist("mix_unk").value_or(false));
    EXPECT_FALSE(bucket->IsExist("mix_fail").value_or(true));

    auto res_all = fix.fs().WriteDirectBatch(
        std::array{MakeDirectItem("all_fail_1", p4, 304),
                   MakeDirectItem("all_fail_2", p4, 305)});
    for (const auto& r : res_all.item_results) ASSERT_TRUE(r.has_value());
    res_all.lease.RollbackKeys(
        std::array<std::string, 2>{"all_fail_1", "all_fail_2"});
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
    EXPECT_FALSE(bucket->IsExist("all_fail_1").value_or(true));
    EXPECT_FALSE(bucket->IsExist("all_fail_2").value_or(true));
}

TEST(DirectSsdTest, LocalDiskWriteLeaseSerializesSameKeyAndSurvivesShutdown) {
    StandaloneFileStorageFixture fix("direct-ssd-lease-serial");
    auto* bucket = fix.bucket();
    ASSERT_NE(bucket, nullptr);

    std::vector<char> p_old(4096, 0x41), p_new(4096, 0x42);
    auto r1 = fix.fs().WriteDirectBatch(
        std::array{MakeDirectItem("serial_k", p_old, 401)});
    ASSERT_TRUE(r1.item_results[0].has_value());

    std::promise<void> started;
    std::atomic<bool> second_done{false};
    std::thread waiter([&] {
        started.set_value();
        auto r2 = fix.fs().WriteDirectBatch(
            std::array{MakeDirectItem("serial_k", p_new, 402)});
        EXPECT_TRUE(r2.item_results[0].has_value());
        r2.lease.CommitKeys(std::array<std::string, 1>{"serial_k"});
        second_done.store(true, std::memory_order_release);
    });
    started.get_future().wait();
    r1.lease.RollbackKeys(std::array<std::string, 1>{"serial_k"});
    waiter.join();
    EXPECT_TRUE(second_done.load(std::memory_order_acquire));

    std::vector<char> read_back(4096, 0);
    std::unordered_map<std::string, Slice> load_map{
        {"serial_k", HostSlice(read_back)}};
    ASSERT_TRUE(bucket->BatchLoad(load_map).has_value());
    EXPECT_EQ(read_back, p_new);

    auto r3 = fix.fs().WriteDirectBatch(
        std::array{MakeDirectItem("post_shutdown_lease_k", p_new, 403)});
    ASSERT_TRUE(r3.item_results[0].has_value());
    ASSERT_TRUE(fix.fs().Shutdown().has_value());
    r3.lease.CommitKeys(std::array<std::string, 1>{"post_shutdown_lease_k"});
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
}

TEST(DirectSsdTest, UngroupedEmptyGroupIdsRouteDirectAndSessionRejectsEmpty) {
    ScopedTempDir dir("direct-ssd-empty-group");
    ZeroDramDirectClient env(dir.path().string(), true);

    auto single_cfg = DirectCfg();
    single_cfg.group_ids = std::vector<std::string>{""};
    auto p0 = MakePayload(51, 4096);
    ASSERT_EQ(env.Put("empty_grp_put", p0, single_cfg), 0);
    env.ExpectReadExact("empty_grp_put", p0);

    auto batch_cfg = DirectCfg();
    batch_cfg.group_ids = std::vector<std::string>{"", ""};
    auto p1 = MakePayload(52, 4096), p2 = MakePayload(53, 4096);
    ASSERT_EQ(env.client().put_batch(
                  {"empty_grp_b1", "empty_grp_b2"},
                  {{p1.data(), p1.size()}, {p2.data(), p2.size()}}, batch_cfg),
              0);
    env.ExpectReadExact("empty_grp_b1", p1);
    env.ExpectReadExact("empty_grp_b2", p2);

    auto sess_none = env.client().batch_put_session_start({"none_grp_sess"},
                                                          {4096}, DirectCfg());
    ASSERT_EQ(sess_none.size(), 1u);
    EXPECT_EQ(sess_none[0], toInt(ErrorCode::NOT_SUPPORTED));
    ASSERT_EQ(env.Put("none_grp_sess", p0), 0);

    auto sess = env.client().batch_put_session_start({"empty_grp_sess"}, {4096},
                                                     single_cfg);
    ASSERT_EQ(sess.size(), 1u);
    EXPECT_EQ(sess[0], toInt(ErrorCode::NOT_SUPPORTED));
    ASSERT_EQ(env.Put("empty_grp_sess", p0, single_cfg), 0);
}

TEST(DirectSsdTest, UnknownCompletionPreservesLocalBucketThroughClientSettle) {
    StandaloneFileStorageFixture fix("direct-ssd-unknown-rpc");
    auto* bucket = fix.bucket();
    ASSERT_NE(bucket, nullptr);

    fix.client().SetLocalDiskWriteHandler(
        [&](const std::vector<Client::LocalDiskWriteRequest>& reqs) {
            std::vector<FileStorage::DirectWriteItem> items;
            const TenantId tenant(fix.client().tenant_id());
            for (const auto& r : reqs) {
                items.push_back({r.key, tenant.MakeScopedKey(r.key), r.slices,
                                 r.replica.id});
            }
            auto wr = fix.fs().WriteDirectBatch(items);
            fix.StopMaster();
            Client::LocalDiskWriteOutcome out;
            out.results = std::move(wr.item_results);
            out.needs_master_finalize.assign(reqs.size(), true);
            out.lease = std::move(wr.lease);
            return out;
        });

    std::vector<char> payload(4096, 0x5A);
    std::vector<std::vector<Slice>> slices{{HostSlice(payload)}};
    auto res = fix.client().BatchPut({"unk_rpc_k"}, slices, DirectCfg());
    ASSERT_EQ(res.size(), 1u);
    EXPECT_EQ(res[0].error(), ErrorCode::RPC_FAIL);
    EXPECT_FALSE(bucket->HasPendingNotificationBuckets());
    EXPECT_TRUE(
        bucket
            ->IsExist(
                TenantId(fix.client().tenant_id()).MakeScopedKey("unk_rpc_k"))
            .value_or(false));
}

}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
