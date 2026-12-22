// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <climits>
#include <cstdint>
#include <gtest/gtest.h>

#include "file_storage.h"
#include "master_service.h"
#include "device/accelerator_registry.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {
class FileStorageTest {
   public:
    using BSB = BucketStorageBackend;
    static auto& Be(FileStorage& f) { return f.storage_backend_; }
    static BSB* Bk(FileStorage& f) { return dynamic_cast<BSB*>(Be(f).get()); }
    static size_t W(FileStorage& f, auto k) {
        return f.DirectKeyWaiterCount(k);
    }
    static void DiskErr(FileStorage& f, int e) { f.OnDiskError(e, "write"); }
};
class RealClientShutdownTestPeer {
   public:
    static auto Run(RealClient& r) {
        return r.HandleLocalDiskWrites({{"k", {}, {}, {}, false}});
    }
    static Client& Cli(RealClient& r) { return *r.client_; }
    static FileStorage& Fs(RealClient& r) { return *r.file_storage_; }
};
namespace {
namespace fs = std::filesystem;
using EC = ErrorCode;
using FST = FileStorageTest;
using Peer = RealClientShutdownTestPeer;
using Item = FileStorage::DirectWriteItem;
using Str = std::string;
using Buf = std::vector<char>;
using Strs = std::vector<Str>;
using VInt = std::vector<int>;
using BSB = BucketStorageBackend;
using OA = OffsetAllocatorStorageBackend;
using BType = StorageBackendType;
constexpr auto kUnavail = EC::UNAVAILABLE_IN_CURRENT_STATUS;

struct TempDir {
    fs::path p;
    std::error_code ec;
    explicit TempDir(const char* n) {
        auto s = (fs::temp_directory_path() / n).string() + "-XXXXXX";
        if (char* r = mkdtemp(s.data())) p = r;
    }
    ~TempDir() { fs::remove_all(p, ec); }
};
struct EnvVar {
    const char* k;
    std::optional<Str> prev;
    EnvVar(const char* n, const char* v) : k(n) {
        if (auto* p = std::getenv(n)) prev = p;
        setenv(n, v, 1);
    }
    ~EnvVar() { prev ? setenv(k, prev->c_str(), 1) : unsetenv(k); }
};
Str Addr() { return "127.0.0.1:" + std::to_string(getFreeTcpPorts(1)[0]); }
size_t Bkts(const fs::path& d) {
    size_t n = 0;
    for (auto& e : fs::recursive_directory_iterator(d))
        n += e.path().extension() == ".bucket";
    return n;
}
Buf Pay(size_t s, size_t n) {
    Buf b(n);
    for (size_t i = 0; i < n; ++i) b[i] = char(s * 31 + i * 17);
    return b;
}
Slice S(Buf& b) { return {b.data(), b.size()}; }
Item Mk(Str k, Buf& b) { return {k, k, {S(b)}}; }
auto Wr(FileStorage& f, std::vector<Item> xs) { return f.WriteDirectBatch(xs); }
EC ErrAt(const auto& r, size_t i = 0) {
    return r.item_results[i] ? EC::OK : r.item_results[i].error();
}
size_t Ev0(BSB& b) { return b.EvictAboveDiskWatermark(0, 0)->size(); }
void LoadEq(StorageBackendInterface& b, std::vector<std::pair<Str, Buf>> exp) {
    std::vector<Buf> bufs(exp.size());
    std::unordered_map<Str, Slice> lm;
    for (size_t i = 0; i < exp.size(); ++i)
        bufs[i].resize(exp[i].second.size()), lm[exp[i].first] = S(bufs[i]);
    ASSERT_TRUE(b.BatchLoad(lm));
    for (size_t i = 0; i < exp.size(); ++i) EXPECT_EQ(bufs[i], exp[i].second);
}
bool WaitW(FileStorage& f, const char* k, size_t n,
           const std::atomic<bool>* done = nullptr) {
    for (auto end = std::chrono::steady_clock::now() + std::chrono::seconds(5);
         FST::W(f, k) < n; std::this_thread::yield())
        if ((done && done->load()) || std::chrono::steady_clock::now() >= end)
            return false;
    return true;
}
ReplicateConfig DCfg(bool loc = false) {
    ReplicateConfig c;
    c.replica_num = 1, c.data_type = ObjectDataType::KVCACHE;
    return c.prefer_alloc_in_same_node = loc, c;
}
FileStorageConfig FsCfg(const fs::path& p, BType t = BType::kBucket,
                        int64_t k = 10, int64_t sz = 65536) {
    FileStorageConfig c;
    c.storage_filepath = p.string(), c.storage_backend_type = t;
    return c.total_keys_limit = k, c.total_size_limit = sz, c;
}
struct DirectEnv {
    TempDir dir{"direct-ssd"};
    testing::InProcMaster m;
    std::unique_ptr<RealClient> c;
    bool ok{false};
    DirectEnv(bool direct, size_t dram = 0, Str path = "") {
        auto b = InProcMasterConfigBuilder().set_enable_offload(true);
        if (!m.Start(b.set_direct_ssd_mode(direct).build())) return;
        c = std::make_unique<RealClient>();
        ok = c->setup_real(Addr(), "P2PHANDSHAKE", dram, 8 << 20, "tcp", "",
                           m.master_address(), nullptr, "", true,
                           path.empty() ? dir.p.string() : path) == 0;
    }
    ~DirectEnv() {
        EXPECT_EQ(c ? c->tearDownAll() : 0, 0), c.reset(), m.Stop();
    }
    int Put(const Str& k, const Buf& d, ReplicateConfig r = DCfg()) {
        return c->put(k, {d.data(), d.size()}, r);
    }
    VInt BatchPut(const Strs& ks, std::vector<Buf> bs,
                  ReplicateConfig r = DCfg()) {
        std::vector<std::vector<void*>> p;
        std::vector<std::vector<size_t>> s;
        for (auto& b : bs) p.push_back({b.data()}), s.push_back({b.size()});
        return c->batch_put_from_multi_buffers(ks, p, s, r);
    }
    void ReadEq(const Str& k, const Buf& exp) {
        Buf o(exp.size());
        std::vector<std::vector<void*>> p{{o.data()}};
        std::vector<std::vector<size_t>> s{{o.size()}};
        EXPECT_TRUE(c->batch_get_into_multi_buffers({k}, p, s, true) ==
                        VInt{int(exp.size())} &&
                    o == exp);
    }
};
struct StubBackend final : StorageBackendAdaptor {
    using M = std::unordered_map<Str, std::vector<Slice>>;
    StubBackend(const FileStorageConfig& c) : StorageBackendAdaptor(c, {}) {}
    EC err = EC::OBJECT_ALREADY_EXISTS;
    bool rb = true;
    Strs rm;
    bool SupportsDirectWriteRollback() const override { return rb; }
    tl::expected<int64_t, EC> BatchOffload(const M& m, CompleteHandler ch,
                                           EvictionHandler) override {
        if (err != EC::OK) return tl::make_unexpected(err);
        Strs ks;
        for (const auto& [k, _] : m) ks.push_back(k);
        std::vector<StorageObjectMetadata> md;
        if (ch) ch(ks, md);
        return 0;
    }
    tl::expected<bool, EC> IsExist(const Str&) override { return false; }
    void RemoveKeys(const Strs& ks) override {
        rm.insert(rm.end(), ks.begin(), ks.end());
    }
};

TEST(DirectSsdTest, DisabledFlagPoolAndBackends) {
    auto p1 = Pay(11, 20480), p2 = Pay(12, 20480), p3 = Pay(13, 20480),
         p4 = Pay(3, 4096);
    {
        DirectEnv e(false);
        ASSERT_TRUE(e.ok);
        EXPECT_EQ(e.Put("off_key", p4), toInt(EC::NO_AVAILABLE_HANDLE));
        ASSERT_EQ(e.c->tearDownAll(), 0);
        EXPECT_EQ(Peer::Run(*e.c).results[0].error(), kUnavail), e.c.reset();
    }
    using P = PinnedBufferPool;
    P pool(4);
    auto pg = P::Buffer::Pageable(1024);
    ASSERT_NE(pg.data, nullptr);
    pool.Release(std::move(pg));
    EXPECT_EQ(pool.Acquire(64).capacity, 64u);
#if !defined(__SANITIZE_ADDRESS__)
    auto oom = P::Buffer::Pageable(SIZE_MAX / 2);
    EXPECT_TRUE(!oom.data && oom.capacity == 0u);
#endif
    TempDir fd("fpk");
    FilePerKeyConfig fpk;
    fpk.enable_eviction = false;
    StorageBackendAdaptor a(FsCfg(fd.p, BType::kFilePerKey, 1, 1 << 20), fpk);
    ASSERT_TRUE(a.Init() && a.ScanMeta([](auto&, auto&) { return EC::OK; }) &&
                a.BatchOffload({{"k1", {S(p4)}}, {"k2", {S(p4)}}}, {}));
    EXPECT_FALSE(a.IsEnableOffloading().value_or(true));
    a.RemoveKeys({"missing_1"});
    EXPECT_FALSE(a.IsEnableOffloading().value_or(true));
    a.RemoveKeys({"k1"});
    EXPECT_TRUE(!a.IsExist("k1").value_or(true) &&
                a.IsEnableOffloading().value_or(false));
    {
        EnvVar ev("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                  "file_per_key_storage_backend");
        DirectEnv e(true);
        ASSERT_TRUE(e.ok);
        ASSERT_EQ(e.BatchPut({"fpk_a", "fpk_b"}, {p4, p1}), (VInt{0, 0}));
        EXPECT_EQ(Bkts(e.dir.p), 0u);
        e.ReadEq("fpk_a", p4), e.ReadEq("fpk_b", p1);
    }
    OffsetAllocatorBackendConfig oa;
    oa.eviction_policy = OffsetEvictionPolicy::NONE;
    for (auto m : {OffsetPersistMode::kDisabled, OffsetPersistMode::kStrict}) {
        TempDir d("oa");
        auto cfg = FsCfg(d.p, BType::kOffsetAllocator);
        oa.persist_mode = m;
        {
            OA b(cfg, oa);
            ASSERT_TRUE(b.Init() &&
                        b.BatchOffload({{"k1", {S(p1)}}, {"k2", {S(p2)}}}, {}));
            std::atomic<bool> rgo{false}, rstop{false}, rok{true};
            std::thread rt([&] {
                for (Buf rb(p1.size());
                     !rstop.load(std::memory_order_relaxed);) {
                    std::unordered_map<Str, Slice> lm{{"k1", S(rb)}};
                    auto lr = b.BatchLoad(lm);
                    rgo.store(true, std::memory_order_release);
                    if (!lr) break;
                    if (rb != p1) rok.store(false, std::memory_order_relaxed);
                }
            });
            while (!rgo.load(std::memory_order_acquire))
                std::this_thread::yield();
            b.RemoveKeys({"k1", "missing"});
            rstop.store(true, std::memory_order_relaxed), rt.join();
            EXPECT_TRUE(rok.load() && !b.IsExist("k1").value_or(true) &&
                        b.GetAllEvictedThisBatchSizeForTest() == 0u &&
                        b.BatchOffload({{"k3", {S(p3)}}}, {}));
        }
        if (m != OffsetPersistMode::kStrict) continue;
        OA rec(cfg, oa);
        ASSERT_TRUE(rec.Init() && !rec.IsExist("k1").value_or(true));
        LoadEq(rec, {{"k2", p2}, {"k3", p3}});
    }
}

TEST(DirectSsdTest, ThreeDiskSingleRpcIdempotentAndClientSettle) {
    TempDir d1("3d1"), d2("3d2"), d3("3d3");
    EnvVar w("MOONCAKE_OFFLOAD_WRITE_WORKERS", "3"),
        l("MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES", "262144");
    DirectEnv env(true, 0,
                  d1.p.string() + "," + d2.p.string() + "," + d3.p.string());
    ASSERT_TRUE(env.ok);
    Strs ks(10);
    std::vector<Buf> bs(10);
    for (size_t i = 0; i < 10; ++i)
        ks[i] = "k_" + std::to_string(i), bs[i] = Pay(i + 11, 16384);
    auto& mm = MasterMetricManager::instance();
    auto r0 = mm.get_batch_put_end_requests(),
         i0 = mm.get_batch_put_end_items();
    ASSERT_EQ(env.BatchPut(ks, bs, DCfg(true)), VInt(10, 0));
    EXPECT_TRUE(mm.get_batch_put_end_requests() - r0 == 1 &&
                mm.get_batch_put_end_items() - i0 == 10);
    for (auto* d : {&d1, &d2, &d3}) EXPECT_EQ(Bkts(d->p), 1u);
    for (size_t i = 0; i < 10; ++i) env.ReadEq(ks[i], bs[i]);
    auto s = Pay(99, 8192), repl = Pay(62, 8192);
    EXPECT_TRUE(env.Put("single_k", s) == 0 && env.Put("single_k", s) == 0);
    env.ReadEq("single_k", s);
    auto& cl = Peer::Cli(*env.c);
    auto& fs = Peer::Fs(*env.c);
    auto* b = FST::Bk(fs);
    ASSERT_NE(b, nullptr);
    b->SetBucketEvictionHandler({}), (void)Ev0(*b);
    auto sc = [&](Str k) { return TenantId(cl.tenant_id()).MakeScopedKey(k); };
    auto dcfg = DCfg();
    std::vector<Slice> sl{S(s)}, rsl{S(repl)};
    cl.SetLocalDiskWriteHandler({});
    EXPECT_EQ(cl.Put("no_hdl_k", sl, dcfg).error(), EC::UNABLE_OFFLOAD);
    bool stop_m = false;
    cl.SetLocalDiskWriteHandler([&](const auto& reqs) {
        std::vector<Item> xs;
        for (auto& r : reqs) xs.push_back({r.key, sc(r.key), r.slices});
        auto wr = fs.WriteDirectBatch(xs);
        if (stop_m) env.m.Stop();
        return Client::LocalDiskWriteOutcome{std::move(wr.item_results),
                                             std::move(wr.lease)};
    });
    ASSERT_TRUE(cl.Put("no_hdl_k", sl, dcfg));
    EXPECT_EQ(cl.Upsert("no_hdl_k", rsl, dcfg).error(),
              EC::NO_AVAILABLE_HANDLE);
    LoadEq(*b, {{sc("no_hdl_k"), s}});
    stop_m = true;
    std::vector<std::vector<Slice>> bsl{{S(s)}};
    EXPECT_EQ(cl.BatchPut({"unk_rpc_k"}, bsl, dcfg)[0].error(), EC::RPC_FAIL);
    EXPECT_TRUE(b->IsExist(sc("unk_rpc_k")).value_or(false) && Ev0(*b) == 2u &&
                !b->IsExist(sc("unk_rpc_k")).value_or(true));
    cl.SetLocalDiskWriteHandler({});
    (void)env.c->tearDownAll(), env.c.reset();
}

TEST(DirectSsdTest, LeaseRollbackMetaFailSerialFenceAndUnsupported) {
    EnvVar q("MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE", "1048576");
    auto p1 = Pay(31, 4096), p2 = Pay(32, 4096), p3 = Pay(33, 4096),
         p4 = Pay(34, 4096);
    TempDir d("lease");
    auto cfg = FsCfg(d.p);
    {
        FileStorage fs(cfg, nullptr, "");
        auto* b = FST::Bk(fs);
        ASSERT_TRUE(b && b->Init());
        auto vr = Wr(fs, {{"empty", "empty", {}},
                          Mk("dup_k", p1),
                          {"dup_k", "dup_k_t2", {S(p1)}}});
        EXPECT_EQ((std::array{ErrAt(vr, 0), ErrAt(vr, 1), ErrAt(vr, 2)}),
                  (std::array{EC::INVALID_PARAMS, EC::OK, EC::INVALID_PARAMS}));
        vr.lease.Settle({}, Strs{"dup_k"});
        auto mf = Wr(fs, {Mk("keep_k", p1), Mk("drop_k", p2)});
        ASSERT_TRUE(mf.item_results[0] && mf.item_results[1]);
        fs::path blk;
        for (auto& e : fs::directory_iterator(d.p))
            if (e.path().extension() == ".meta")
                blk = e.path().string() + ".tmp";
        ASSERT_TRUE(!blk.empty() && fs::create_directory(blk));
        mf.lease.Settle(Strs{"keep_k"}, Strs{"drop_k"});
        EXPECT_TRUE(b->IsExist("keep_k").value_or(false) &&
                    !b->IsExist("drop_k").value_or(true));
        LoadEq(*b, {{"keep_k", p1}});
        EXPECT_TRUE(Ev0(*b) == 1u && b->GetStoreMetadata()->total_size == 0);
        fs::remove(blk);
        auto r1 = Wr(fs, {Mk("serial_k", p1)});
        ASSERT_TRUE(r1.item_results[0]);
        std::atomic<bool> done{false};
        std::thread wt([&] {
            auto r2 = Wr(fs, {Mk("serial_k", p2)});
            EXPECT_TRUE(r2.item_results[0]);
            r2.lease.Settle(Strs{"serial_k"}, {}), done = true;
        });
        EXPECT_TRUE(WaitW(fs, "serial_k", 2u, &done));
        std::this_thread::sleep_for(std::chrono::milliseconds(25));
        EXPECT_FALSE(done.load());
        r1.lease.Settle({}, Strs{"serial_k"}), wt.join();
        LoadEq(*b, {{"serial_k", p2}});
        EXPECT_EQ(Ev0(*b), 1u);
        auto stub = std::make_shared<StubBackend>(cfg);
        auto orig = std::exchange(FST::Be(fs), stub);
        std::vector<Item> ks2{Mk("k1", p1), Mk("k2", p1)};
        stub->rb = false;
        EXPECT_EQ(ErrAt(Wr(fs, {Mk("k1", p1)})), EC::NOT_SUPPORTED);
        stub->rb = true;
        auto sr = Wr(fs, ks2);
        EXPECT_TRUE(ErrAt(sr) == EC::FILE_WRITE_FAIL && !sr.lease);
        stub->rm.clear(), stub->err = EC::FILE_WRITE_FAIL;
        EXPECT_TRUE(ErrAt(Wr(fs, ks2)) == EC::FILE_WRITE_FAIL &&
                    stub->rm.size() == 2u);
        stub->err = EC::OK;
        auto nr = Wr(fs, {Mk("nb_k", p1)});
        EXPECT_TRUE(nr.item_results[0] && nr.lease);
        nr.lease.Settle({}, Strs{"nb_k"});
        EXPECT_EQ(stub->rm.size(), 3u);
        FST::Be(fs) = std::move(orig);
        auto pr = Wr(fs, {Mk("pend_k", p1)});
        ASSERT_TRUE(pr.item_results[0]);
        int64_t pid = -1;
        for (auto& e : fs::directory_iterator(d.p))
            if (e.path().extension() == ".bucket")
                pid = std::stoll(e.path().stem().string());
        Strs sk;
        std::vector<StorageObjectMetadata> sm;
        std::vector<int64_t> sb;
        auto sc = b->BucketScan(0, sk, sm, sb, 10);
        EXPECT_TRUE(pid >= 0 && sc && *sc == 0 && sk.empty() && sb.empty() &&
                    b->GetReclaimCandidates(0, 10).empty() &&
                    b->GetMappedBuckets({{"pend_k", 4096}}).empty() &&
                    b->RemoveDeadBuckets({{pid, {"pend_k"}}}) == 0u);
        b->RemoveAll();
        EXPECT_TRUE(Bkts(d.p) == 0u && !b->IsExist("pend_k").value_or(true));
        pr.lease.Settle({}, Strs{"pend_k"});
        auto res =
            Wr(fs, {Mk("mix_ok", p1), Mk("mix_unk", p2), Mk("mix_fail", p3)});
        ASSERT_TRUE(res.item_results[0] && res.item_results[1] &&
                    res.item_results[2]);
        EXPECT_EQ(Ev0(*b), 0u);
        res.lease.Settle(Strs{"mix_ok"}, Strs{"mix_fail"});
        Wr(fs, {Mk("all_1", p4), Mk("all_2", p4)})
            .lease.Settle({}, Strs{"all_1", "all_2"});
        EXPECT_TRUE(!b->IsExist("all_1").value_or(true) && Bkts(d.p) == 1u);
        auto rf = Wr(fs, {Mk("fence_k", p2)});
        EC ferr = EC::OK;
        std::thread ft([&] { ferr = ErrAt(Wr(fs, {Mk("fence_k", p1)})); });
        EXPECT_TRUE(WaitW(fs, "fence_k", 2u));
        FST::DiskErr(fs, ENODEV), ft.join();
        EXPECT_EQ(ferr, kUnavail);
        rf.lease.Settle({}, Strs{"fence_k"});
        ASSERT_TRUE(fs.Shutdown());
        EXPECT_EQ(ErrAt(Wr(fs, {Mk("post_k", p2)})), kUnavail);
    }
    BSB re(cfg, BucketBackendConfig::FromEnvironment().value());
    ASSERT_TRUE(re.Init() && !re.IsExist("mix_fail").value_or(true));
    auto meta = re.GetStoreMetadata();
    EXPECT_TRUE(meta && meta->total_keys == 2 && meta->total_size >= 12288 &&
                meta->total_size < 65536);
    LoadEq(re, {{"mix_ok", p1}, {"mix_unk", p2}});
    EXPECT_TRUE(Ev0(re) == 2u && re.GetStoreMetadata()->total_size == 0);
    TempDir dd("dup");
    auto dcfg = FsCfg(dd.p);
    {
        FileStorage fs(dcfg, nullptr, "");
        auto* b = FST::Bk(fs);
        ASSERT_TRUE(b && b->Init());
        auto b1 = Wr(fs, {Mk("k_dup", p1)});
        ASSERT_TRUE(b1.item_results[0]);
        b1.lease.Settle(Strs{"k_dup"}, {});
        auto b2 = Wr(fs, {Mk("k_dup", p2), Mk("k_fresh", p3)});
        EXPECT_TRUE(ErrAt(b2, 0) == EC::FILE_WRITE_FAIL && b2.item_results[1]);
        b2.lease.Settle({}, Strs{"k_fresh"});
        EXPECT_EQ(Bkts(dd.p), 1u);
        LoadEq(*b, {{"k_dup", p1}});
    }
    BSB dr(dcfg, BucketBackendConfig::FromEnvironment().value());
    ASSERT_TRUE(dr.Init() && !dr.IsExist("k_fresh").value_or(true));
    LoadEq(dr, {{"k_dup", p1}});
}

TEST(DirectSsdTest, MixedBatchAndSessionRevocation) {
    EnvVar cap("MOONCAKE_OFFLOAD_TOTAL_SIZE_LIMIT_BYTES", "65536");
    DirectEnv env(true, 16 << 20);
    ASSERT_TRUE(env.ok);
    auto& c = *env.c;
    auto sm = Pay(51, 4096), lg = Pay(52, 131072);
    ASSERT_EQ(env.BatchPut({"mix_ssd_k", "mix_dram_k"}, {sm, lg}),
              (VInt{0, 0}));
    EXPECT_TRUE(c.get_replica_desc("mix_ssd_k")[0].is_local_disk_replica() &&
                c.get_replica_desc("mix_dram_k")[0].is_memory_replica());
    env.ReadEq("mix_ssd_k", sm), env.ReadEq("mix_dram_k", lg);
    auto ss = [&](Str k, size_t n, auto& cfg) {
        return c.batch_put_session_start({k}, {n}, cfg);
    };
    auto ecfg = DCfg();
    ecfg.group_ids = Strs{""};
    EXPECT_TRUE(env.Put("empty_grp_k", sm, ecfg) == 0 &&
                ss("empty_sess", 4096, ecfg) ==
                    VInt{toInt(EC::NOT_SUPPORTED)} &&
                env.Put("empty_sess", sm, ecfg) == 0);
    env.ReadEq("empty_sess", sm);
    const UUID h = generate_uuid();
    MasterClient mc(h);
    ASSERT_TRUE(mc.Connect(env.m.master_address()) == EC::OK &&
                mc.MountLocalDiskSegment(h, true, Addr()) &&
                mc.ReportSsdCapacity(h, 1 << 20));
    std::vector<WeightAffinityMappingEntry> lay{{"cold_fail_k", 131072, "t"}};
    BeginWeightImportRequest wreq;
    wreq.identity = {"default", "ns", "m", "1", 1}, wreq.payload_layout = lay;
    wreq.expected_payload_count = 1, wreq.expected_logical_bytes = 131072;
    wreq.affinity_summary = {1, ComputeWeightAffinityMappingSha256(lay)};
    wreq.policy.emplace().preferred_residency = WeightResidencyState::COLD;
    auto wi = mc.BeginWeightImport(wreq);
    ASSERT_TRUE(wi && *wi);
    ReplicateConfig wcfg;
    wcfg.data_type = ObjectDataType::WEIGHT;
    wcfg.group_ids = Strs{(*wi)->manifest.payload_group_id};
    wcfg.residency_affinity_ids = Strs{"t"};
    auto s1 = ss("cold_fail_k", 131072, wcfg),
         s2 = ss("cold_fail_k", 131072, wcfg);
    EXPECT_TRUE(s1[0] != 0 && s2[0] == s1[0] &&
                s2[0] != toInt(EC::REPLICA_IS_NOT_READY));
}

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
    device::PointerInfo QueryPointer(const void* p) const override {
        if (!active.load(std::memory_order_acquire))
            return {.kind = device::MemoryKind::kHost, .device_id = -1};
        const auto addr = reinterpret_cast<uintptr_t>(p);
        if (addr >= base_ && addr - base_ < len_)
            return {.kind = device::MemoryKind::kDevice, .device_id = 0};
        return {.kind = device::MemoryKind::kHost, .device_id = -1};
    }
    int32_t CurrentDeviceId() const override { return 0; }
    void SetContext(int32_t) const override { ++set_ctx_calls; }
    bool Copy(void* dst, const void* src, size_t n,
              device::CopyDirection dir) const override {
        if (fail_after_copies >= 0 &&
            static_cast<int>(d2h_dsts.size()) >= fail_after_copies)
            return false;
        if (dir == device::CopyDirection::kDeviceToHost)
            d2h_dsts.push_back(static_cast<const char*>(dst));
        std::memcpy(dst, src, n);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t) const override { return {}; }
    mutable std::atomic<bool> active{false};
    mutable int fail_after_copies = -1;
    mutable size_t set_ctx_calls = 0;
    mutable std::vector<const char*> d2h_dsts;

   private:
    uintptr_t base_;
    size_t len_;
    device::AcceleratorVendor vendor_;
};

device::AcceleratorVendor PickUnusedVendor() {
    constexpr device::AcceleratorVendor kCandidates[] = {
        device::AcceleratorVendor::kSupa,  device::AcceleratorVendor::kSunrise,
        device::AcceleratorVendor::kCorex, device::AcceleratorVendor::kMaca,
        device::AcceleratorVendor::kMusa,  device::AcceleratorVendor::kHygon,
        device::AcceleratorVendor::kIntel, device::AcceleratorVendor::kMlu,
    };
    const auto& reg = device::GetAcceleratorRegistry();
    for (auto v : kCandidates)
        if (!reg.GetDevice(v)) return v;
    return device::AcceleratorVendor::kSupa;
}

TEST(DirectSsdTest, MultiSliceExceedingIovMaxAndDeviceCoalescing) {
    EnvVar u("MOONCAKE_OFFLOAD_USE_URING", "false"),
        dw("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "0");
    DirectEnv env(true, 0);
    ASSERT_TRUE(env.ok);
    // 1. Default POSIX mode must handle > IOV_MAX total slices in one batch.
#ifdef IOV_MAX
    constexpr size_t kIovLimit = static_cast<size_t>(IOV_MAX);
#else
    constexpr size_t kIovLimit = 1024;
#endif
    constexpr size_t kSlices = 64, kSliceBytes = 64;
    constexpr size_t kKeys = kIovLimit / kSlices + 2;
    static_assert(kKeys * kSlices > kIovLimit);
    Strs keys;
    std::vector<Buf> pay(kKeys);
    std::vector<std::vector<void*>> ptrs(kKeys);
    std::vector<std::vector<size_t>> sizes(kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("iov_k_" + std::to_string(i));
        pay[i] = Pay(static_cast<uint8_t>(i + 1), kSlices * kSliceBytes);
        for (size_t j = 0; j < kSlices; ++j) {
            ptrs[i].push_back(pay[i].data() + j * kSliceBytes);
            sizes[i].push_back(kSliceBytes);
        }
    }
    ASSERT_EQ(env.c->batch_put_from_multi_buffers(keys, ptrs, sizes, DCfg()),
              VInt(kKeys, 0));
    for (size_t i = 0; i < kKeys; ++i) env.ReadEq(keys[i], pay[i]);

    // 2. Contiguous device slices (including 0-byte gaps) coalesce into one
    // staged buffer, mixed host+device preserves order, and D2H failure rolls
    // back cleanly without affecting global AcceleratorRegistry state.
    constexpr size_t kDevSlices = 16, kDevBytes = 256;
    static char fake_dev[kDevSlices * kDevBytes];
    static auto* dev_ptr =
        new FakeDeviceRange(fake_dev, sizeof(fake_dev), PickUnusedVendor());
    auto& dev = *dev_ptr;
    static device::AcceleratorDeviceRegistrar reg(dev);
    dev.active.store(true, std::memory_order_release);
    (void)device::GetAcceleratorRegistry().RuntimeAccelerators(/*ensure=*/true);
    struct ScopedDeactivate {
        FakeDeviceRange& d;
        ~ScopedDeactivate() {
            d.fail_after_copies = -1;
            d.active.store(false, std::memory_order_release);
            (void)device::GetAcceleratorRegistry().RuntimeAccelerators(
                /*ensure=*/true);
        }
    } deactivate{dev};

    Buf want = Pay(99, sizeof(fake_dev));
    std::memcpy(fake_dev, want.data(), want.size());
    dev.set_ctx_calls = 0;
    dev.d2h_dsts.clear();
    std::vector<void*> dptrs;
    std::vector<size_t> dsizes;
    for (size_t j = 0; j < kDevSlices; ++j) {
        if (j == 4) {
            dptrs.push_back(fake_dev);
            dsizes.push_back(0);
        }
        dptrs.push_back(fake_dev + j * kDevBytes);
        dsizes.push_back(kDevBytes);
    }
    ASSERT_EQ(env.c->batch_put_from_multi_buffers({"dev_coal_k"}, {dptrs},
                                                  {dsizes}, DCfg()),
              VInt{0});
    EXPECT_EQ(dev.set_ctx_calls, 1u);
    ASSERT_EQ(dev.d2h_dsts.size(), kDevSlices);
    for (size_t j = 1; j < kDevSlices; ++j)
        EXPECT_EQ(dev.d2h_dsts[j], dev.d2h_dsts[0] + j * kDevBytes);
    env.ReadEq("dev_coal_k", want);

    // Mixed host + device + host preserves exact byte layout.
    Buf h0 = Pay(11, 128), h1 = Pay(22, 128);
    Buf mixed_want;
    mixed_want.insert(mixed_want.end(), h0.begin(), h0.end());
    mixed_want.insert(mixed_want.end(), want.begin(), want.begin() + 512);
    mixed_want.insert(mixed_want.end(), h1.begin(), h1.end());
    dev.set_ctx_calls = 0;
    dev.d2h_dsts.clear();
    ASSERT_EQ(
        env.c->batch_put_from_multi_buffers(
            {"dev_mix_k"}, {{h0.data(), fake_dev, fake_dev + 256, h1.data()}},
            {{128, 256, 256, 128}}, DCfg()),
        VInt{0});
    EXPECT_EQ(dev.set_ctx_calls, 1u);
    ASSERT_EQ(dev.d2h_dsts.size(), 2u);
    EXPECT_EQ(dev.d2h_dsts[1], dev.d2h_dsts[0] + 256);
    env.ReadEq("dev_mix_k", mixed_want);

    // Mid-run D2H failure returns error and leaves sibling keys intact.
    dev.d2h_dsts.clear();
    dev.fail_after_copies = 1;
    auto rc = env.c->batch_put_from_multi_buffers(
        {"dev_fail_k", "host_ok_k"}, {{fake_dev, fake_dev + 256}, {h0.data()}},
        {{256, 256}, {128}}, DCfg());
    dev.fail_after_copies = -1;
    ASSERT_EQ(rc.size(), 2u);
    EXPECT_NE(rc[0], 0);
    EXPECT_EQ(rc[1], 0);
    env.ReadEq("host_ok_k", h0);
}
}  // namespace
}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
