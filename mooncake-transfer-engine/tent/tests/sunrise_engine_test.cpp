#include <fcntl.h>
#include <gtest/gtest.h>
#include <tang_runtime_api.h>
#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <memory>

#include "tent/platform/sunrise.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transport/rdma/rdma_transport.h"

// Inspect the device at free time: Tang can report stale pointer attributes.
static thread_local int free_device = -1;
extern "C" tangError_t __real_tangFree(void*);
extern "C" tangError_t __wrap_tangFree(void* ptr) {
    tangGetDevice(&free_device);
    return __real_tangFree(ptr);
}

static thread_local unsigned device_selections = 0;
extern "C" tangError_t __real_tangSetDevice(int);
extern "C" tangError_t __wrap_tangSetDevice(int device) {
    ++device_selections;
    return __real_tangSetDevice(device);
}

namespace mooncake {
namespace tent {
class RdmaContextTestPeer {
   public:
    inline static std::atomic<int> failures{0};
    static void rejectImport(RdmaContext& ctx) {
        failures = 0;
        ctx.verbs_.ibv_reg_dmabuf_mr = [](ibv_pd*, uint64_t, size_t, uint64_t,
                                          int, int) -> ibv_mr* {
            ++failures;
            errno = EIO;
            return nullptr;
        };
    }
};
class RdmaTransportTestPeer {
   public:
    static void rejectOneImport(Transport& transport) {
        for (auto& ctx : static_cast<RdmaTransport&>(transport).context_set_) {
            if (!ctx || ctx->status() != RdmaContext::DEVICE_ENABLED) continue;
            return RdmaContextTestPeer::rejectImport(*ctx);
        }
        FAIL() << "No enabled RDMA context";
    }
};
}  // namespace tent
class TransferEngineImplTestPeer {
   public:
    static void rejectOneImport(tent::TransferEngineImpl& engine) {
        tent::RdmaTransportTestPeer::rejectOneImport(
            *engine.transport_list_[tent::RDMA]);
    }
    static void markRemote(tent::TransferEngineImpl& engine) {
        ASSERT_TRUE(engine.metadata_->segmentManager()
                        .updateLocal([](tent::SegmentDesc& desc) {
                            desc.machine_id = "different-machine";
                            return tent::Status::OK();
                        })
                        .ok());
    }
    static bool hasRdma(tent::TransferEngineImpl& engine, void* ptr) {
        auto desc = engine.metadata_->segmentManager().getLocal();
        auto* buf = desc->findBuffer(reinterpret_cast<uint64_t>(ptr), 1);
        return buf && std::find(buf->transports.begin(), buf->transports.end(),
                                tent::RDMA) != buf->transports.end();
    }
    static auto route(tent::TransferEngineImpl& engine,
                      const tent::Request& request) {
        return engine.resolveTransport(request, 0);
    }
    static void checkMissingHostStage(tent::TransferEngineImpl& engine,
                                      const tent::Request& request) {
        auto empty = std::make_shared<tent::Topology>();
        engine.topology_.swap(empty);
        std::vector<std::string> policy;
        engine.findStagingPolicy(request, policy);
        engine.topology_.swap(empty);
        EXPECT_TRUE(policy.empty());
    }
    static bool gpuDirect(tent::TransferEngineImpl& engine) {
        auto& rdma = engine.transport_list_[tent::RDMA];
        return rdma && rdma->capabilities().gpu_to_gpu;
    }
    static bool canStage(tent::TransferEngineImpl& engine) {
        return engine.transport_list_[tent::RDMA] &&
               engine.transport_list_[tent::SUNRISE_LINK];
    }
};
}  // namespace mooncake

namespace mooncake::tent {
namespace {
constexpr size_t kAllocationSize = 1 << 20;
constexpr size_t kTransferSize = 1 << 16;

int deviceCount() {
    int count = 0;
    return tangGetDeviceCount(&count) == tangSuccess ? count : 0;
}

auto allocateOnDevice(int device, int restore) {
    void* ptr = nullptr;
    EXPECT_EQ(tangSetDevice(device), tangSuccess);
    EXPECT_EQ(tangMalloc(&ptr, kAllocationSize), tangSuccess);
    auto cleanup = [device, restore](void* p) {
        EXPECT_EQ(tangSetDevice(device), tangSuccess);
        EXPECT_EQ(tangFree(p), tangSuccess);
        EXPECT_EQ(tangSetDevice(restore), tangSuccess);
    };
    return std::unique_ptr<void, decltype(cleanup)>(ptr, cleanup);
}

TEST(SunriseDmabuf, RejectsInvalidRangesWithoutFd) {
    SunrisePlatform platform(std::make_shared<Config>());
    DmabufExport out;
    int host = 0;
    EXPECT_FALSE(platform.exportDmabuf(&host, sizeof(host), out).ok());
    EXPECT_FALSE(platform.exportDmabuf(nullptr, 4096, out).ok());
    EXPECT_FALSE(platform.exportDmabuf(&host, 0, out).ok());
    EXPECT_EQ(out.fd, -1);
}

TEST(SunriseDmabuf, ExportsSubviewAndRestoresDevice) {
    const int count = deviceCount();
    if (!count) GTEST_SKIP();
    int original = 0;
    ASSERT_EQ(tangGetDevice(&original), tangSuccess);
    auto allocation = allocateOnDevice(original, original);
    auto* ptr = static_cast<char*>(allocation.get());
    ASSERT_NE(ptr, nullptr);
    const int caller = (original + 1) % count;
    ASSERT_EQ(tangSetDevice(caller), tangSuccess);
    SunrisePlatform platform(std::make_shared<Config>());
    DmabufExport out;
    DmabufExportGuard guard{out};
    auto status = platform.exportDmabuf(ptr + 128, 4096, out);
    int current = -1;
    ASSERT_EQ(tangGetDevice(&current), tangSuccess);
    EXPECT_EQ(current, caller);
    if (!SunrisePlatform::supportsDmabuf()) {
        EXPECT_TRUE(status.IsNotImplemented());
        EXPECT_EQ(out.fd, -1);
        return;
    }
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(out.offset, 128u);
    EXPECT_TRUE(out.close_fd);
    int fd = out.fd;
    ASSERT_GE(fcntl(fd, F_GETFD), 0);
    out.close();
    EXPECT_EQ(fcntl(fd, F_GETFD), -1);
    EXPECT_FALSE(platform.exportDmabuf(ptr, 2 * kAllocationSize, out).ok());
    EXPECT_EQ(out.fd, -1);
    ASSERT_EQ(tangGetDevice(&current), tangSuccess);
    EXPECT_EQ(current, caller);
}

std::shared_ptr<Config> rdmaConfig(bool staged) {
    auto conf = std::make_shared<Config>();
    conf->set("metadata_type", "p2p");
    conf->set("metadata_servers", "");
    conf->set("rpc_server_hostname", "127.0.0.1");
    conf->set("rpc_server_port", "0");
    conf->set("transports/rdma/enable", true);
    conf->set("transports/rdma/disable_gpu_direct_rdma", staged);
    conf->set("transports/sunrise_link/enable", staged);
    conf->set("transports/shm/enable", false);
    conf->set("max_failover_attempts", 0);
    return conf;
}

TEST(SunriseDmabuf, LocalImportFailureWithoutSunriseLink) {
    if (!deviceCount()) GTEST_SKIP();
    auto conf = rdmaConfig(false);
    conf->set("transports/tcp/enable", true);
    TransferEngineImpl engine(conf);
    if (!TransferEngineImplTestPeer::gpuDirect(engine)) GTEST_SKIP();
    ASSERT_FALSE(TransferEngineImplTestPeer::canStage(engine));
    void *gpu = nullptr, *host = nullptr;
    ASSERT_TRUE(engine.allocateLocalMemory(&host, kTransferSize, "cpu:0").ok());
    ASSERT_TRUE(engine.allocateLocalMemory(&gpu, kTransferSize, "cuda:0").ok());
    MemoryOptions opts;
    opts.location = "cpu:0";
    ASSERT_TRUE(engine.registerLocalMemory({host}, {kTransferSize}, opts).ok());
    ASSERT_TRUE(TransferEngineImplTestPeer::hasRdma(engine, host));
    TransferEngineImplTestPeer::rejectOneImport(engine);
    opts.location = "cuda:0";
    ASSERT_TRUE(engine.registerLocalMemory({gpu}, {kTransferSize}, opts).ok());
    ASSERT_GT(RdmaContextTestPeer::failures.load(), 0);
    ASSERT_FALSE(TransferEngineImplTestPeer::hasRdma(engine, gpu));

    Request req{};
    req.source = gpu;
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(host);
    req.length = kTransferSize;
    for (auto op : {Request::WRITE, Request::READ}) {
        req.opcode = op;
        req.transport_hint = UNSPEC;
        const auto fallback = TransferEngineImplTestPeer::route(engine, req);
        EXPECT_NE(fallback.transport, RDMA);
        EXPECT_NE(fallback.transport, UNSPEC);
        EXPECT_TRUE(fallback.staging_params.empty());
        req.transport_hint = RDMA;
        const auto forced = TransferEngineImplTestPeer::route(engine, req);
        EXPECT_EQ(forced.transport, UNSPEC);
        EXPECT_TRUE(forced.staging_params.empty());
    }
    for (auto ptr : {gpu, host}) {
        ASSERT_TRUE(engine.unregisterLocalMemory(ptr).ok());
        ASSERT_TRUE(engine.freeLocalMemory(ptr).ok());
    }
}

TEST(SunriseDmabuf, RejectsAmbiguousDeviceRanges) {
    if (deviceCount() < 2 || !SunrisePlatform::supportsDmabuf()) GTEST_SKIP();
    int saved = -1;
    ASSERT_EQ(tangGetDevice(&saved), tangSuccess);
    auto first = allocateOnDevice(0, saved),
         second = allocateOnDevice(1, saved);
    if (first.get() != second.get()) GTEST_SKIP() << "No VA collision";
    TransferEngineImpl engine(rdmaConfig(false));
    if (!TransferEngineImplTestPeer::gpuDirect(engine)) GTEST_SKIP();
    MemoryOptions opts;
    opts.type = RDMA;
    auto reg = [&] {
        return engine.registerLocalMemory({first.get()}, {kAllocationSize},
                                          opts);
    };
    EXPECT_FALSE(reg().ok());
    opts.location = "cuda:0";
    ASSERT_TRUE(reg().ok());
    opts.location = "cuda:1";
    EXPECT_FALSE(reg().ok());
    opts.location = "npu:1";
    EXPECT_FALSE(reg().ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(first.get()).ok());
    ASSERT_TRUE(reg().ok());
    ASSERT_TRUE(engine.unregisterLocalMemory(second.get()).ok());
}

TEST(SunriseDmabuf, FreeUsesAllocationDevice) {
    const int count = deviceCount();
    if (count < 2) GTEST_SKIP();
    int caller = -1;
    TransferEngineImpl engine(rdmaConfig(true));
    if (!TransferEngineImplTestPeer::canStage(engine)) GTEST_SKIP();
    ASSERT_EQ(tangGetDevice(&caller), tangSuccess);
    int owner = (caller + 1) % count;
    void *first = nullptr, *second = nullptr;
    auto allocate = [&](void** ptr, int device) {
        return engine.allocateLocalMemory(ptr, kAllocationSize,
                                          "cuda:" + std::to_string(device));
    };
    ASSERT_TRUE(allocate(&first, owner).ok());
    auto status = allocate(&second, caller);
    if (status.ok()) {
        ASSERT_NE(first, second);
        ASSERT_TRUE(engine.freeLocalMemory(second).ok());
    } else {
        EXPECT_TRUE(status.IsInvalidArgument());
        EXPECT_EQ(second, nullptr);
    }
    free_device = -1;
    ASSERT_TRUE(engine.freeLocalMemory(first).ok());
    EXPECT_EQ(free_device, owner);
    int current = -1;
    ASSERT_EQ(tangGetDevice(&current), tangSuccess);
    EXPECT_EQ(current, caller);
}

enum class Path {
    Direct,
    Staged,
    ImportFailure,
    PeerImportFailure,
    RdmaOnly,
    SameHostMixed
};

enum Pair { GpuGpu, HostGpu, GpuHost };
void runReadWrite(Path path, std::initializer_list<Pair> pairs) {
    const bool staged = path != Path::Direct;
    const bool fail_peer = path == Path::PeerImportFailure;
    const bool fail_import = path == Path::ImportFailure || fail_peer;
    const bool strict = std::getenv("MC_TENT_SUNRISE_REQUIRE_DMABUF_RDMA");
    if (!deviceCount()) {
        if (strict) FAIL() << "No Sunrise GPU";
        GTEST_SKIP();
    }
    auto conf = rdmaConfig(staged);
    auto peer = rdmaConfig(staged);
    if (fail_import)
        (fail_peer ? peer : conf)
            ->set("transports/rdma/disable_gpu_direct_rdma", false);
    if (path == Path::RdmaOnly || fail_peer) {
        auto transports = json::array({"rdma"});
        // The peer must skip RDMA for its local copy despite policy order.
        if (fail_peer) transports.push_back("sunrise_link");
        auto policy = json::array(
            {{{"segment_type", "memory"}, {"transports", transports}}});
        conf->set("policy", policy);
        peer->set("policy", policy);
    }
    TransferEngineImpl a(conf), b(peer);
    ASSERT_TRUE(a.available() && b.available());
    if (staged && (!TransferEngineImplTestPeer::canStage(a) ||
                   !TransferEngineImplTestPeer::canStage(b))) {
        if (strict) FAIL() << "Requires Sunrise Link and RDMA";
        GTEST_SKIP() << "Requires Sunrise Link and RDMA";
    }
    auto& direct_engine = fail_peer ? b : a;
    if ((!staged || fail_import) &&
        !TransferEngineImplTestPeer::gpuDirect(direct_engine)) {
        if (strict) FAIL() << "Sunrise direct RDMA unavailable";
        GTEST_SKIP() << "Requires DMA-BUF capable driver and RNIC";
    }
    if (staged && path != Path::SameHostMixed)
        TransferEngineImplTestPeer::markRemote(b);
    if (fail_import) TransferEngineImplTestPeer::rejectOneImport(direct_engine);
    if (staged) {
        EXPECT_FALSE(TransferEngineImplTestPeer::gpuDirect(fail_peer ? a : b));
    }
    constexpr size_t size = kTransferSize;
    auto& platform = Platform::getLoader();
    for (auto mode : pairs) {
        const bool host[] = {mode == HostGpu, mode == GpuHost};
        void* base[2]{};
        void* ptr[2]{};
        TransferEngineImpl* engines[] = {&a, &b};
        for (int i = 0; i < 2; ++i) {
            MemoryOptions options;
            options.location = host[i] ? "cpu:0" : "cuda:0";
            ASSERT_TRUE(
                engines[i]
                    ->allocateLocalMemory(&base[i], size + 4096, options)
                    .ok());
            ptr[i] = static_cast<char*>(base[i]) + (staged ? 0 : 128);
            options.type = staged ? UNSPEC : RDMA;
            auto s = engines[i]->registerLocalMemory({ptr[i]}, {size}, options);
            ASSERT_TRUE(s.ok()) << s;
            const bool has_rdma =
                TransferEngineImplTestPeer::hasRdma(*engines[i], ptr[i]);
            if (!staged || host[i]) {
                EXPECT_TRUE(has_rdma);
            } else if (fail_import && engines[i] == &direct_engine) {
                EXPECT_FALSE(has_rdma);
            }
        }
        Request req{};
        req.source = ptr[0];
        req.target_offset = reinterpret_cast<uint64_t>(ptr[1]);
        req.length = size;
        req.transport_hint = staged ? UNSPEC : RDMA;
        ASSERT_TRUE(a.openSegment(req.target_id, b.getSegmentName()).ok());
        if (path == Path::RdmaOnly)
            TransferEngineImplTestPeer::checkMissingHostStage(a, req);
        for (auto op : {Request::WRITE, Request::READ}) {
            req.opcode = op;
            const auto before = device_selections;
            const auto route = TransferEngineImplTestPeer::route(a, req);
            ASSERT_EQ(route.transport, RDMA);
            ASSERT_EQ(!route.staging_params.empty(), staged);
            // Registered host sources must not trigger a scan of Tang devices.
            if (host[0]) {
                EXPECT_EQ(device_selections, before);
            }
            const int src = op == Request::WRITE ? 0 : 1;
            std::vector<uint8_t> seed(size), actual(size);
            for (size_t i = 0; i < size; ++i) seed[i] = (i + src) % 251;
            ASSERT_TRUE(platform.copy(ptr[src], seed.data(), size).ok());
            ASSERT_TRUE(platform.copy(ptr[1 - src], actual.data(), size).ok());
            auto batch = a.allocateBatch(1);
            ASSERT_NE(batch, 0u);
            ASSERT_TRUE(a.submitTransfer(batch, {req}).ok());
            std::vector<TransferStatus> results;
            ASSERT_TRUE(a.waitTransfer(batch, &results, 15000).ok());
            ASSERT_EQ(results.size(), 1u);
            ASSERT_EQ(results.front().s, COMPLETED);
            EXPECT_EQ(results.front().transferred_bytes, size);
            ASSERT_TRUE(a.freeBatch(batch).ok());
            ASSERT_TRUE(platform.copy(actual.data(), ptr[1 - src], size).ok());
            EXPECT_EQ(actual, seed);
        }
        for (int i = 0; i < 2; ++i) {
            ASSERT_TRUE(engines[i]->unregisterLocalMemory(ptr[i]).ok());
            ASSERT_TRUE(engines[i]->freeLocalMemory(base[i]).ok());
        }
    }
    if (fail_import) {
        EXPECT_GT(RdmaContextTestPeer::failures.load(), 0);
    }
}
TEST(SunriseDmabuf, DirectReadWrite) {
    runReadWrite(Path::Direct, {GpuGpu, HostGpu, GpuHost});
}
TEST(SunriseDmabuf, StagedReadWrite) {
    runReadWrite(Path::Staged, {GpuGpu, HostGpu, GpuHost});
}
TEST(SunriseDmabuf, RdmaOnlyStagesReadWrite) {
    runReadWrite(Path::RdmaOnly, {GpuGpu});
}
TEST(SunriseDmabuf, SameHostMixedReadWrite) {
    runReadWrite(Path::SameHostMixed, {HostGpu, GpuHost});
}
TEST(SunriseDmabuf, ImportFailureStagesReadWrite) {
    runReadWrite(Path::ImportFailure, {GpuHost});
}
TEST(SunriseDmabuf, PeerImportFailureStagesReadWrite) {
    runReadWrite(Path::PeerImportFailure, {HostGpu});
}
}  // namespace
}  // namespace mooncake::tent
