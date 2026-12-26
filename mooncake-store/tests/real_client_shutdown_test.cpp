#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <filesystem>
#include <future>
#include <memory>

#include "file_storage.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {
#ifdef MOONCAKE_TEST_WRAP_UNREGISTER
namespace {
std::atomic<void*> failed_unregister_address{nullptr};
}
extern "C" tl::expected<void, ErrorCode>
__real__ZN8mooncake6Client21unregisterLocalMemoryEPvb(Client*, void*, bool);
extern "C" tl::expected<void, ErrorCode>
__wrap__ZN8mooncake6Client21unregisterLocalMemoryEPvb(Client* client,
                                                      void* addr, bool update) {
    if (addr == failed_unregister_address.load())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    return __real__ZN8mooncake6Client21unregisterLocalMemoryEPvb(client, addr,
                                                                 update);
}
#endif
class FileStorageShutdownTestPeer {
   public:
    static auto Allocator(FileStorage& s) {
        return std::weak_ptr<ClientBufferAllocator>(s.client_buffer_allocator_);
    }
    static auto Register(FileStorage& s) { return s.RegisterLocalMemory(); }
    static void* Staging(FileStorage& s) {
        return s.client_buffer_allocator_->getBase();
    }
    static void SetBackend(FileStorage& s,
                           std::shared_ptr<StorageBackendInterface> backend) {
        s.storage_backend_ = std::move(backend);
    }
    static void SetRescan(FileStorage& storage, std::future<void> future) {
        storage.rescan_future_ = std::move(future);
    }
    static tl::expected<void, ErrorCode> OffloadObjects(
        FileStorage& storage, const std::vector<OffloadTaskItem>& tasks) {
        return storage.OffloadObjects(tasks);
    }
    static void StopBackgroundScheduler(FileStorage& storage) {
        if (storage.background_scheduler_) {
            storage.background_scheduler_->Stop();
        }
    }
};
class RealClientShutdownTestPeer {
   public:
    static std::unique_ptr<RpcDrainGuard::ScopedCall> Enter(RealClient& c) {
        return std::make_unique<RpcDrainGuard::ScopedCall>(
            c.offload_rpc_drain_);
    }
    static void StopOffloadRpcServer(RealClient& c) {
        if (c.offload_rpc_server_) {
            c.offload_rpc_server_->stop();
            c.offload_rpc_server_.reset();
        }
    }
    static void DrainOffloadRpc(RealClient& c) {
        (void)c.offload_rpc_drain_.drain_for(std::chrono::seconds(1));
    }
    static void StopBackgroundScheduler(RealClient& c) {
        if (c.file_storage_) {
            FileStorageShutdownTestPeer::StopBackgroundScheduler(
                *c.file_storage_);
        }
    }
    static tl::expected<size_t, ErrorCode> FlushPendingOffload(RealClient& c) {
        std::vector<OffloadTaskItem> tasks;
        auto hb = c.client_->OffloadObjectHeartbeat(true, tasks);
        if (!hb) return tl::unexpected(hb.error());
        if (!tasks.empty()) {
            auto res = FileStorageShutdownTestPeer::OffloadObjects(
                *c.file_storage_, tasks);
            if (!res) return tl::unexpected(res.error());
        }
        return tasks.size();
    }
};
namespace {
using namespace std::chrono_literals;

class RealClientShutdownTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
        client = RealClient::create();
        config = {
            {CONFIG_KEY_LOCAL_HOSTNAME, "127.0.0.1"},
            {CONFIG_KEY_METADATA_SERVER, "P2PHANDSHAKE"},
            {CONFIG_KEY_GLOBAL_SEGMENT_SIZE, "16777216"},
            {CONFIG_KEY_LOCAL_BUFFER_SIZE, "16777216"},
            {CONFIG_KEY_PROTOCOL, "tcp"},
            {CONFIG_KEY_MASTER_SERVER_ADDR, master.master_address()},
        };
        ASSERT_TRUE(client->setup_internal(config));
        path = std::filesystem::temp_directory_path() /
               ("mooncake_shutdown_" + std::to_string(getFreeTcpPort()));
        std::filesystem::create_directories(path);
        FileStorageConfig storage_config = FileStorageConfig::FromEnvironment();
        storage_config.storage_filepath = path.string();
        storage_config.local_buffer_size = 1024 * 1024;
        client->file_storage_ = std::make_shared<FileStorage>(
            storage_config, client->client_, "127.0.0.1:0");
        client->offload_rpc_server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
        client->offload_rpc_server_
            ->register_handler<&RealClient::release_offload_buffer>(
                client.get());
        client->offload_rpc_server_->async_start();
    }
    void TearDown() override {
        client.reset();
        master.Stop();
        std::filesystem::remove_all(path);
    }
    testing::InProcMaster master;
    std::shared_ptr<RealClient> client;
    std::filesystem::path path;
    ConfigDict config;
};

TEST_F(RealClientShutdownTest, ExplicitCloseReleasesStorageAndClientOwners) {
    std::weak_ptr<Client> backend = client->client_;
    std::weak_ptr<FileStorage> storage = client->file_storage_;
    ASSERT_NE(client->offload_rpc_server_, nullptr);
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_EQ(client->offload_rpc_server_, nullptr);
    EXPECT_TRUE(storage.expired());
    EXPECT_TRUE(backend.expired());
    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(RealClientShutdownTest, ConcurrentCloseWaitsForStorageRescan) {
    std::promise<void> release;
    FileStorageShutdownTestPeer::SetRescan(*client->file_storage_,
                                           release.get_future());
    std::promise<void> started;
    auto first = std::async(std::launch::async, [&] {
        started.set_value();
        return client->tearDownAll();
    });
    started.get_future().wait();
    auto second =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    auto first_status = first.wait_for(100ms);
    auto second_status = second.wait_for(100ms);
    release.set_value();  // Always release before any assertion or future
                          // destruction.
    EXPECT_EQ(first.get(), 0);
    EXPECT_EQ(second.get(), 0);
    EXPECT_EQ(first_status, std::future_status::timeout);
    EXPECT_EQ(second_status, std::future_status::timeout);
}

#ifdef MOONCAKE_TEST_WRAP_UNREGISTER
TEST_F(RealClientShutdownTest,
       FailedStagingUnregisterRetainsOnlyItsArenaAndReportsFailure) {
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*client->file_storage_));
    auto allocator =
        FileStorageShutdownTestPeer::Allocator(*client->file_storage_);
    std::weak_ptr<Client> backend = client->client_;
    failed_unregister_address =
        FileStorageShutdownTestPeer::Staging(*client->file_storage_);
    const auto result = client->tearDownAll();
    failed_unregister_address = nullptr;
    EXPECT_EQ(result, static_cast<int>(ErrorCode::INVALID_PARAMS));
    EXPECT_TRUE(backend.expired());
    EXPECT_EQ(client->file_storage_, nullptr);
    EXPECT_FALSE(allocator.expired());
    EXPECT_EQ(client->tearDownAll(), result);
}
#endif

class BlockedReadBackend : public BucketStorageBackend {
   public:
    BlockedReadBackend(const FileStorageConfig& config,
                       std::shared_future<void> release)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          release_(std::move(release)) {}
    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        entered.set_value();
        release_.wait();
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }
    std::promise<void> entered;

   private:
    std::shared_future<void> release_;
};

TEST_F(RealClientShutdownTest, CloseDrainsOffloadCallsBeforeStoppingExecutor) {
    std::promise<void> release;
    auto backend = std::make_shared<BlockedReadBackend>(
        client->file_storage_->config_, release.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);
    const std::vector<std::string> keys{"blocked"};
    const std::vector<int64_t> sizes{64};
    auto read = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(
            client->batch_get_offload_object(keys, sizes));
    });
    auto entered = backend->entered.get_future().wait_for(5s);
    if (entered != std::future_status::ready) {
        release.set_value();
        read.wait();
        FAIL() << "Read did not reach the backend gate";
    }
    const auto port = client->offload_rpc_server_->port();
    auto closed =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto status = closed.wait_for(100ms);
    // The server must still run continuations while posted SSD work drains.
    coro_rpc::coro_rpc_client probe;
    auto connected = async_simple::coro::syncAwait(
        probe.connect("127.0.0.1", std::to_string(port)));
    auto response = async_simple::coro::syncAwait(
        probe.call<&RealClient::release_offload_buffer>(uint64_t{0}));
    release.set_value();
    EXPECT_FALSE(read.get().has_value());
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_FALSE(connected);
    EXPECT_TRUE(response.has_value());
}

TEST_F(RealClientShutdownTest, ReinitializationAcceptsOffloadCalls) {
    ASSERT_EQ(client->tearDownAll(), 0);
    ASSERT_TRUE(client->setup_internal(config));
    auto inflight = RealClientShutdownTestPeer::Enter(*client);
    EXPECT_TRUE(inflight->ok());
}

TEST(FileStorageShutdownTest, UnregistersStagingWithAnExternalTransferEngine) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    auto engine = std::make_shared<TransferEngine>(false);
    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(engine->init("P2PHANDSHAKE", endpoint), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    auto created = Client::Create(endpoint, "P2PHANDSHAKE", "tcp", std::nullopt,
                                  master.master_address(), engine);
    ASSERT_TRUE(created);
    auto client = *created;
    FileStorageConfig config = FileStorageConfig::FromEnvironment();
    config.local_buffer_size = 1024 * 1024;
    const auto path = std::filesystem::temp_directory_path() /
                      ("mooncake_staging_" + std::to_string(getFreeTcpPort()));
    config.storage_filepath = path.string();
    std::filesystem::create_directories(path);
    FileStorage storage(config, client, endpoint);
    const auto addr = reinterpret_cast<uint64_t>(
        FileStorageShutdownTestPeer::Staging(storage));
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(storage));
    auto contains = [&] {
        auto desc = engine->getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        return desc && std::any_of(desc->buffers.begin(), desc->buffers.end(),
                                   [&](const auto& buffer) {
                                       return buffer.addr == addr;
                                   });
    };
    ASSERT_TRUE(contains());
    EXPECT_TRUE(storage.Shutdown());
    EXPECT_FALSE(contains());
    EXPECT_TRUE(storage.Shutdown());
    client.reset();
    created.reset();
    engine.reset();
    master.Stop();
    std::filesystem::remove_all(path);
}

TEST(RealClientLocalFastpathTest,
     SameProcessReadUsesBatchGetLocalWithoutLoopbackRpc) {
    struct ScopedEnv {
        std::string key;
        std::optional<std::string> prev;
        ScopedEnv(std::string k, const char* val) : key(std::move(k)) {
            if (const char* cur = std::getenv(key.c_str())) prev = cur;
            setenv(key.c_str(), val, 1);
        }
        ~ScopedEnv() {
            if (prev) {
                setenv(key.c_str(), prev->c_str(), 1);
            } else {
                unsetenv(key.c_str());
            }
        }
    };
    ScopedEnv bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "2");
    ScopedEnv local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES", "8388608");

    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_offload_on_evict(false)
                                 .build()));
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_local_fast_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(dir);

    auto local_client = std::make_unique<RealClient>();
    const auto addr = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(local_client->setup_real(addr, "P2PHANDSHAKE", 0, 8 * 1024 * 1024,
                                       "tcp", "", master.master_address(),
                                       nullptr, "", true, dir.string()),
              0);
    // Stop the background heartbeat scheduler before writing keys so it cannot
    // consume offload tasks ahead of FlushPendingOffload.
    RealClientShutdownTestPeer::StopBackgroundScheduler(*local_client);

    // Mount a temporary DRAM segment, write keys, offload them to LOCAL_DISK,
    // then unmount the DRAM segment so reads must hit LOCAL_DISK.
    constexpr size_t kSegBytes = 16 * 1024 * 1024;
    void* seg_raw = nullptr;
    ASSERT_EQ(posix_memalign(&seg_raw, 4096, kSegBytes), 0);
    std::unique_ptr<void, decltype(&std::free)> seg_buf(seg_raw, &std::free);
    std::vector<std::string> seg_ids;
    ASSERT_EQ(local_client->mountSegment(seg_buf.get(), kSegBytes, "tcp",
                                         "cpu:0", seg_ids),
              0);
    ASSERT_FALSE(seg_ids.empty());

    std::string payload_a(16384, 'L');
    std::string payload_b(16384, 'R');
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    std::vector<std::vector<void*>> put_ptrs{{payload_a.data()},
                                             {payload_b.data()}};
    std::vector<std::vector<size_t>> put_sizes{{payload_a.size()},
                                               {payload_b.size()}};
    auto put_rc = local_client->batch_put_from_multi_buffers(
        {"local_fast_a", "local_fast_b"}, put_ptrs, put_sizes, cfg);
    ASSERT_EQ(put_rc.size(), 2u);
    ASSERT_EQ(put_rc[0], 0);
    ASSERT_EQ(put_rc[1], 0);

    auto flushed =
        RealClientShutdownTestPeer::FlushPendingOffload(*local_client);
    ASSERT_TRUE(flushed.has_value());
    ASSERT_EQ(*flushed, 2u);
    ASSERT_EQ(local_client->unmountSegment(seg_ids, 0), 0);

    // Stop the offload RPC listener so any loopback RPC would fail immediately.
    RealClientShutdownTestPeer::StopOffloadRpcServer(*local_client);

    std::string read_a(payload_a.size(), '\0');
    std::string read_b(payload_b.size(), '\0');
    std::vector<std::vector<void*>> get_ptrs{{read_a.data()}, {read_b.data()}};
    std::vector<std::vector<size_t>> get_sizes{{read_a.size()},
                                               {read_b.size()}};
    auto get_rc = local_client->batch_get_into_multi_buffers(
        {"local_fast_a", "local_fast_b"}, get_ptrs, get_sizes, true);
    ASSERT_EQ(get_rc.size(), 2u);
    EXPECT_EQ(get_rc[0], static_cast<int>(payload_a.size()));
    EXPECT_EQ(get_rc[1], static_cast<int>(payload_b.size()));
    EXPECT_EQ(read_a, payload_a);
    EXPECT_EQ(read_b, payload_b);

    // Once offload_rpc_drain_ is drained, local reads must reject cleanly.
    RealClientShutdownTestPeer::DrainOffloadRpc(*local_client);
    auto drained_rc = local_client->batch_get_into_multi_buffers(
        {"local_fast_a"}, {{read_a.data()}}, {{read_a.size()}}, true);
    ASSERT_EQ(drained_rc.size(), 1u);
    EXPECT_LT(drained_rc[0], 0);

    EXPECT_EQ(local_client->tearDownAll(), 0);
    local_client.reset();
    master.Stop();
    std::filesystem::remove_all(dir);
}

TEST(RealClientLocalFastpathTest,
     SameProcessDirectReadWithAlignedUringAndFallback) {
    struct ScopedEnv {
        std::string key;
        std::optional<std::string> prev;
        ScopedEnv(std::string k, const char* val) : key(std::move(k)) {
            if (const char* cur = std::getenv(key.c_str())) prev = cur;
            setenv(key.c_str(), val, 1);
        }
        ~ScopedEnv() {
            if (prev) {
                setenv(key.c_str(), prev->c_str(), 1);
            } else {
                unsetenv(key.c_str());
            }
        }
    };
    ScopedEnv bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "2");
    ScopedEnv local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES", "8388608");
    ScopedEnv use_uring("MOONCAKE_USE_URING", "true");
    ScopedEnv direct_write("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "aligned");

    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder()
                                 .set_enable_offload(true)
                                 .set_offload_on_evict(false)
                                 .build()));
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_local_direct_" + std::to_string(getFreeTcpPort()));
    struct Cleanup {
        testing::InProcMaster& master;
        std::filesystem::path dir;
        ~Cleanup() {
            master.Stop();
            std::filesystem::remove_all(dir);
        }
    } cleanup{master, dir};
    std::filesystem::create_directories(dir);

    auto local_client = std::make_unique<RealClient>();
    const auto addr = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(local_client->setup_real(addr, "P2PHANDSHAKE", 0, 8 * 1024 * 1024,
                                       "tcp", "", master.master_address(),
                                       nullptr, "", true, dir.string()),
              0);
    RealClientShutdownTestPeer::StopBackgroundScheduler(*local_client);

    constexpr size_t kSegBytes = 16 * 1024 * 1024;
    void* seg_raw = nullptr;
    ASSERT_EQ(posix_memalign(&seg_raw, 4096, kSegBytes), 0);
    std::unique_ptr<void, decltype(&std::free)> seg_buf(seg_raw, &std::free);
    std::vector<std::string> seg_ids;
    ASSERT_EQ(local_client->mountSegment(seg_buf.get(), kSegBytes, "tcp",
                                         "cpu:0", seg_ids),
              0);

    constexpr size_t kValSize = 16384;
    std::string payload_a(kValSize, 'D');
    std::string payload_b(kValSize, 'Z');
    ReplicateConfig cfg;
    cfg.replica_num = 1;
    auto put_rc = local_client->batch_put_from_multi_buffers(
        {"local_dir_a", "local_dir_b"},
        {{payload_a.data()}, {payload_b.data()}}, {{kValSize}, {kValSize}},
        cfg);
    ASSERT_EQ(put_rc.size(), 2u);
    ASSERT_EQ(put_rc[0], 0);
    ASSERT_EQ(put_rc[1], 0);

    auto flushed =
        RealClientShutdownTestPeer::FlushPendingOffload(*local_client);
    ASSERT_TRUE(flushed.has_value());
    ASSERT_EQ(*flushed, 2u);
    ASSERT_EQ(local_client->unmountSegment(seg_ids, 0), 0);
    RealClientShutdownTestPeer::StopOffloadRpcServer(*local_client);

    // 1. 4 KiB-aligned host buffers -> direct zero-copy read fast-path.
    void* raw_a = nullptr;
    void* raw_b = nullptr;
    ASSERT_EQ(posix_memalign(&raw_a, 4096, kValSize + 64), 0);
    ASSERT_EQ(posix_memalign(&raw_b, 4096, kValSize + 64), 0);
    std::unique_ptr<char, decltype(&std::free)> buf_a(static_cast<char*>(raw_a),
                                                      &std::free);
    std::unique_ptr<char, decltype(&std::free)> buf_b(static_cast<char*>(raw_b),
                                                      &std::free);

    const auto before_reads = local_client->get_offload_rpc_read_count();
    const auto before_direct = local_client->get_local_direct_read_count();
    auto direct_rc = local_client->batch_get_into_multi_buffers(
        {"local_dir_a", "local_dir_b"}, {{buf_a.get()}, {buf_b.get()}},
        {{kValSize}, {kValSize}}, true);
    ASSERT_EQ(direct_rc.size(), 2u);
    EXPECT_EQ(direct_rc[0], static_cast<int>(kValSize));
    EXPECT_EQ(direct_rc[1], static_cast<int>(kValSize));
    EXPECT_EQ(std::string_view(buf_a.get(), kValSize), payload_a);
    EXPECT_EQ(std::string_view(buf_b.get(), kValSize), payload_b);
    EXPECT_EQ(local_client->get_offload_rpc_read_count(), before_reads + 1);
#ifdef USE_URING
    EXPECT_EQ(local_client->get_local_direct_read_count(), before_direct + 1);
#else
    EXPECT_EQ(local_client->get_local_direct_read_count(), before_direct);
#endif

    // 2. Unaligned host buffer -> transparently falls back to staging path.
    std::memset(buf_a.get(), 0, kValSize + 64);
    auto fallback_rc = local_client->batch_get_into_multi_buffers(
        {"local_dir_a"}, {{buf_a.get() + 17}}, {{kValSize}}, true);
    ASSERT_EQ(fallback_rc.size(), 1u);
    EXPECT_EQ(fallback_rc[0], static_cast<int>(kValSize));
    EXPECT_EQ(std::string_view(buf_a.get() + 17, kValSize), payload_a);
#ifdef USE_URING
    EXPECT_EQ(local_client->get_local_direct_read_count(), before_direct + 1);
#endif

    EXPECT_EQ(local_client->tearDownAll(), 0);
    local_client.reset();
}
}  // namespace
}  // namespace mooncake
