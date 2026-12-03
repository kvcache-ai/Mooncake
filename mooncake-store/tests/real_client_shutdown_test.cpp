#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include "../src/config/client_object_checksum_config.h"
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
    static auto Backend(FileStorage& s) { return s.storage_backend_; }
    static void SetBackend(FileStorage& s,
                           std::shared_ptr<StorageBackendInterface> backend) {
        s.storage_backend_ = std::move(backend);
    }
    static void SetRescan(FileStorage& storage, std::future<void> future) {
        storage.rescan_future_ = std::move(future);
    }
};
class RealClientShutdownTestPeer {
   public:
    static std::unique_ptr<RpcDrainGuard::ScopedCall> Enter(RealClient& c) {
        return std::make_unique<RpcDrainGuard::ScopedCall>(
            c.offload_rpc_drain_);
    }
    static bool HasOffloadReadPool(RealClient& c) {
        std::lock_guard lock(c.offload_read_pool_mutex_);
        return c.offload_read_pool_ != nullptr;
    }
    static std::shared_ptr<Client> ClientPtr(RealClient& c) {
        return c.client_;
    }
    static coro_rpc::coro_rpc_server* OffloadServerPtr(RealClient& c) {
        return c.offload_rpc_server_.get();
    }
    static std::shared_ptr<FileStorage> FileStoragePtr(RealClient& c) {
        return c.file_storage_;
    }
    static std::string LocalRpcAddr(const RealClient& c) {
        return c.local_rpc_addr;
    }
    static tl::expected<int64_t, ErrorCode> ExecuteLocalDiskRangedRead(
        RealClient& c, const std::string& key, void* buffer, size_t dst_offset,
        size_t src_offset, size_t size, uint64_t total_size,
        const std::string& endpoint) {
        Replica::Descriptor replica;
        replica.id = 1;
        replica.status = ReplicaStatus::COMPLETE;
        replica.descriptor_variant =
            LocalDiskDescriptor{UUID{1, 1}, total_size, endpoint};
        RealClient::RangedReadMetadata meta{
            QueryResult(
                std::vector<Replica::Descriptor>{replica},
                std::chrono::steady_clock::now() + std::chrono::seconds(60)),
            replica, total_size};
        return c.execute_ranged_read(key, buffer, dst_offset, src_offset, size,
                                     meta, /*size_is_buffer_capacity=*/false,
                                     /*verify_checksum=*/false);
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

class ScopedTestEnvVar {
   public:
    ScopedTestEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* cur = std::getenv(name)) {
            original_ = cur;
        }
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }
    ~ScopedTestEnvVar() {
        if (original_.has_value()) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> original_;
};

class BlockedReadBackend : public BucketStorageBackend {
   public:
    BlockedReadBackend(const FileStorageConfig& config,
                       std::shared_future<void> release)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          release_(std::move(release)) {}

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>&) override {
        EnterAndWait();
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<void, ErrorCode> BatchLoadSpans(
        std::unordered_map<std::string, StorageValueSpan>&) override {
        EnterAndWait();
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }

    tl::expected<bool, ErrorCode> IsExist(const std::string&) override {
        EnterAndWait();
        return tl::unexpected(ErrorCode::FILE_READ_FAIL);
    }

    bool WaitForEnteredCount(int target, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, timeout,
                            [&] { return entered_count_ >= target; });
    }

    std::promise<void> entered;

   private:
    void EnterAndWait() {
        std::call_once(first_entered_, [&] { entered.set_value(); });
        {
            std::lock_guard<std::mutex> lock(mu_);
            ++entered_count_;
        }
        cv_.notify_all();
        release_.wait();
    }

    std::once_flag first_entered_;
    std::mutex mu_;
    std::condition_variable cv_;
    int entered_count_{0};
    std::shared_future<void> release_;
};

TEST_F(RealClientShutdownTest, CloseDrainsOffloadCallsBeforeStoppingExecutor) {
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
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
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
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
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_FALSE(connected);
    EXPECT_TRUE(response.has_value());
}

TEST_F(RealClientShutdownTest,
       OffloadReadRpcRunsOffCoroRpcIoThreadAndJoinsOnTeardown) {
    // Re-create the single-threaded offload RPC server with
    // batch_get_offload_object registered so we exercise the real coro_rpc
    // executor + coro_io::post + Yield resumption path end-to-end.
    client->offload_rpc_server_->stop();
    client->offload_rpc_server_ =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    client->offload_rpc_server_
        ->register_handler<&RealClient::batch_get_offload_object>(client.get());
    client->offload_rpc_server_
        ->register_handler<&RealClient::release_offload_buffer>(client.get());
    client->offload_rpc_server_->async_start();
    ASSERT_FALSE(client->offload_rpc_server_->get_errc());

    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    std::promise<void> release;
    auto backend = std::make_shared<BlockedReadBackend>(
        client->file_storage_->config_, release.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);
    const auto port = client->offload_rpc_server_->port();

    auto rpc_read = std::async(std::launch::async, [&] {
        coro_rpc::coro_rpc_client rpc_client;
        auto conn = async_simple::coro::syncAwait(
            rpc_client.connect("127.0.0.1", std::to_string(port)));
        if (conn) {
            return tl::expected<BatchGetOffloadObjectResponse, ErrorCode>(
                tl::unexpected(ErrorCode::RPC_FAIL));
        }
        auto res = async_simple::coro::syncAwait(
            rpc_client.call<&RealClient::batch_get_offload_object>(
                std::vector<std::string>{"blocked"}, std::vector<int64_t>{64}));
        if (!res.has_value()) {
            return tl::expected<BatchGetOffloadObjectResponse, ErrorCode>(
                tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return res.value();
    });

    auto entered = backend->entered.get_future().wait_for(5s);
    if (entered != std::future_status::ready) {
        release.set_value();
        rpc_read.wait();
        FAIL() << "RPC read did not reach the backend gate";
    }
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // A second RPC on the same 1-thread server must succeed while BatchLoad
    // is blocked on the offload read thread pool.
    coro_rpc::coro_rpc_client probe;
    auto connected = async_simple::coro::syncAwait(
        probe.connect("127.0.0.1", std::to_string(port)));
    auto probe_response = async_simple::coro::syncAwait(
        probe.call<&RealClient::release_offload_buffer>(uint64_t{0}));
    release.set_value();

    auto rpc_result = rpc_read.get();
    EXPECT_FALSE(connected);
    EXPECT_TRUE(probe_response.has_value());
    EXPECT_FALSE(rpc_result.has_value());
    if (!rpc_result.has_value()) {
        EXPECT_EQ(rpc_result.error(), ErrorCode::FILE_READ_FAIL);
    }
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
}

TEST_F(RealClientShutdownTest,
       VerifyDiskReplicaAndRangesDrainAndRejectDuringTeardown) {
    ScopedTestEnvVar offload_threads("MOONCAKE_OFFLOAD_READ_IO_THREADS", "2");
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    auto init_backend =
        FileStorageShutdownTestPeer::Backend(*client->file_storage_);
    ASSERT_TRUE(init_backend->Init());
    const TenantId tenant(client->client_->tenant_id());
    const std::string present_payload = "present-verify-payload";
    ASSERT_TRUE(init_backend->BatchOffload(
        {{tenant.MakeScopedKey("present-verify-key"),
          {{const_cast<char*>(present_payload.data()),
            present_payload.size()}}}},
        nullptr));

    VerifyDiskReplicaRequest req{"default",
                                 {"present-verify-key", "missing-with-id-key"}};
    req.replica_ids = std::vector<uint64_t>{101, 202};
    auto resp = async_simple::coro::syncAwait(client->verify_disk_replica(req));
    ASSERT_TRUE(resp.has_value());
    ASSERT_EQ(resp->states, (std::vector<uint8_t>{1u, 0u}));

    VerifyDiskReplicaRequest idless_req{"default", {"missing-idless-key"}};
    auto idless_resp =
        async_simple::coro::syncAwait(client->verify_disk_replica(idless_req));
    ASSERT_TRUE(idless_resp.has_value());
    ASSERT_EQ(idless_resp->states, (std::vector<uint8_t>{2u}));
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // Block both batch_get_offload_object_ranges and verify_disk_replica
    // simultaneously on the 2-thread offload read pool, then begin tearDownAll.
    std::promise<void> release;
    auto blocked_backend = std::make_shared<BlockedReadBackend>(
        client->file_storage_->config_, release.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_,
                                            blocked_backend);

    auto inflight_ranges = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(
            client->batch_get_offload_object_ranges({"blocked-range"}, {0},
                                                    {32}, {64}));
    });
    auto inflight_verify = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(client->verify_disk_replica(
            VerifyDiskReplicaRequest{"default", {"blocked-verify"}}));
    });
    if (!blocked_backend->WaitForEnteredCount(2, 5s)) {
        release.set_value();
        inflight_ranges.wait();
        inflight_verify.wait();
        FAIL() << "Both offload pool calls did not enter BlockedReadBackend";
    }

    auto closing =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto closing_status = closing.wait_for(100ms);
    EXPECT_EQ(closing_status, std::future_status::timeout);

    // While draining, new offload RPC calls must be rejected immediately with
    // INTERNAL_ERROR.
    auto rejected_get = async_simple::coro::syncAwait(
        client->batch_get_offload_object({"late"}, {16}));
    auto rejected_ranges = async_simple::coro::syncAwait(
        client->batch_get_offload_object_ranges({"late"}, {0}, {16}, {16}));
    auto rejected_verify =
        async_simple::coro::syncAwait(client->verify_disk_replica(
            VerifyDiskReplicaRequest{"default", {"x"}}));
    ASSERT_FALSE(rejected_get.has_value());
    EXPECT_EQ(rejected_get.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(rejected_ranges.has_value());
    EXPECT_EQ(rejected_ranges.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(rejected_verify.has_value());
    EXPECT_EQ(rejected_verify.error(), ErrorCode::INTERNAL_ERROR);

    release.set_value();
    auto ranges_res = inflight_ranges.get();
    auto verify_res = inflight_verify.get();
    ASSERT_FALSE(ranges_res.has_value());
    EXPECT_EQ(ranges_res.error(), ErrorCode::FILE_READ_FAIL);
    ASSERT_TRUE(verify_res.has_value());
    EXPECT_EQ(verify_res->states, (std::vector<uint8_t>{2u}));
    EXPECT_EQ(closing.get(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
}

TEST_F(RealClientShutdownTest, ReinitializationAcceptsRealOffloadCalls) {
    ScopedTestEnvVar offload_threads("MOONCAKE_OFFLOAD_READ_IO_THREADS", "2");
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "2097152");
    ASSERT_EQ(client->tearDownAll(), 0);

    // 1) First verify Init() failure rollback: `master` in SetUp() does not
    // enable offload, so setup_real(..., enable_ssd_offload=true) fails at
    // file_storage_->Init() with UNABLE_OFFLOAD and must roll back
    // file_storage_, offload_rpc_server_, and local_rpc_addr cleanly.
    const auto reinit_ssd =
        path / ("reinit_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(reinit_ssd);
    const std::string failed_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    EXPECT_EQ(
        client->setup_real(failed_host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master.master_address(),
                           nullptr, "",
                           /*enable_ssd_offload=*/true, reinit_ssd.string()),
        static_cast<int>(ErrorCode::UNABLE_OFFLOAD));
    EXPECT_EQ(client->file_storage_, nullptr);
    EXPECT_EQ(client->offload_rpc_server_, nullptr);
    EXPECT_TRUE(client->local_rpc_addr.empty());
    ASSERT_EQ(client->tearDownAll(), 0);

    // 2) Now start an offload-enabled master and verify reinitialization on
    // the same RealClient instance accepts real offload RPC calls.
    testing::InProcMaster offload_master;
    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));
    const std::string host = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(client->setup_real(
                  host, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, reinit_ssd.string()),
              0);
    auto inflight = RealClientShutdownTestPeer::Enter(*client);
    EXPECT_TRUE(inflight->ok());
    inflight.reset();

    auto backend = FileStorageShutdownTestPeer::Backend(*client->file_storage_);
    const TenantId tenant(client->client_->tenant_id());
    std::string payload = "reinit-offload-payload-bytes";
    ASSERT_TRUE(backend->BatchOffload({{tenant.MakeScopedKey("reinit-key"),
                                        {{payload.data(), payload.size()}}}},
                                      nullptr));

    auto verify_resp =
        async_simple::coro::syncAwait(client->verify_disk_replica(
            VerifyDiskReplicaRequest{"default", {"reinit-key"}}));
    ASSERT_TRUE(verify_resp.has_value());
    EXPECT_EQ(verify_resp->states, (std::vector<uint8_t>{1u}));

    auto get_resp =
        async_simple::coro::syncAwait(client->batch_get_offload_object(
            {tenant.MakeScopedKey("reinit-key")},
            {static_cast<int64_t>(payload.size())}));
    ASSERT_TRUE(get_resp.has_value()) << get_resp.error();
    ASSERT_EQ(get_resp->pointers.size(), 1u);
    EXPECT_TRUE(client->release_offload_buffer(get_resp->batch_id));
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    offload_master.Stop();
}

TEST_F(RealClientShutdownTest, LocalStreamingEndToEndAndFallbackSemantics) {
    if (client->file_storage_) {
        EXPECT_TRUE(client->file_storage_->Shutdown());
    }
    // Register full offload RPC handlers so the fallback path exercises the
    // real legacy offload RPC + TransferEngine path end-to-end.
    client->offload_rpc_server_->stop();
    client->offload_rpc_server_ =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    client->offload_rpc_server_
        ->register_handler<&RealClient::batch_get_offload_object>(client.get());
    client->offload_rpc_server_
        ->register_handler<&RealClient::batch_get_offload_object_ranges>(
            client.get());
    client->offload_rpc_server_
        ->register_handler<&RealClient::release_offload_buffer>(client.get());
    client->offload_rpc_server_->async_start();
    ASSERT_FALSE(client->offload_rpc_server_->get_errc());

    FileStorageConfig stream_config = FileStorageConfig::FromEnvironment();
    stream_config.storage_filepath = path.string();
    stream_config.local_buffer_size = 2 * 1024 * 1024;
    stream_config.streaming_read.enabled = true;
    stream_config.streaming_read.slot_bytes = 256 * 1024;
    stream_config.streaming_read.slots = 2;
    stream_config.streaming_read.max_chunks = 16;
    stream_config.streaming_read.max_fragments = 24;

    const std::string local_addr =
        "127.0.0.1:" + std::to_string(client->offload_rpc_server_->port());
    client->local_rpc_addr = local_addr;
    client->file_storage_ = std::make_shared<FileStorage>(
        stream_config, client->client_, local_addr);
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*client->file_storage_));
    auto storage_backend =
        FileStorageShutdownTestPeer::Backend(*client->file_storage_);
    ASSERT_TRUE(storage_backend->Init());

    // Store an object larger than the entire 2 MiB staging arena, a second
    // distinct multi-slice object, a 1920 KiB lease-holder object, and a
    // smaller object for legacy fallback checks in the local bucket backend.
    const std::string key = "e2e-local-streaming-key";
    std::string payload(3 * 1024 * 1024 + 137, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31) % 251);
    }
    const std::string second_key = "e2e-local-streaming-second";
    std::string second_payload(300 * 1024 + 29, '\0');
    for (size_t i = 0; i < second_payload.size(); ++i) {
        second_payload[i] = static_cast<char>((i * 43 + 11) % 251);
    }
    const std::string holder_key = "e2e-arena-holder-key";
    std::string holder_payload(1920 * 1024, 'H');
    const std::string fallback_key = "e2e-local-fallback-key";
    std::string fallback_payload(8192, '\0');
    for (size_t i = 0; i < fallback_payload.size(); ++i) {
        fallback_payload[i] = static_cast<char>((i * 17 + 5) % 251);
    }
    const TenantId tenant(client->client_->tenant_id());
    ASSERT_TRUE(storage_backend->BatchOffload(
        {{tenant.MakeScopedKey(key), {{payload.data(), payload.size()}}},
         {tenant.MakeScopedKey(second_key),
          {{second_payload.data(), second_payload.size()}}},
         {tenant.MakeScopedKey(holder_key),
          {{holder_payload.data(), holder_payload.size()}}},
         {tenant.MakeScopedKey(fallback_key),
          {{fallback_payload.data(), fallback_payload.size()}}}},
        nullptr));

    // 1) Happy path: multi-key + multi-slice local streaming copies >2 MiB +
    // 300 KiB distinct payloads without spawning the legacy RPC read pool.
    std::vector<char> out(payload.size(), '\0');
    std::vector<char> second_out(second_payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> req{
        {key, {{out.data(), out.size()}}},
        {second_key,
         {{second_out.data(), 100000},
          {second_out.data() + 100000, 100000},
          {second_out.data() + 200000, second_payload.size() - 200000}}}};
    auto ok = client->batch_get_into_offload_object_internal(local_addr, req);
    ASSERT_TRUE(ok.has_value()) << ok.error();
    EXPECT_EQ(std::memcmp(out.data(), payload.data(), payload.size()), 0);
    EXPECT_EQ(std::memcmp(second_out.data(), second_payload.data(),
                          second_payload.size()),
              0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 2) Range read through both batch_get_into_offload_object_internal and
    // execute_ranged_read stays on local streaming and preserves sentinels.
    std::vector<char> range_out(4096, '\0');
    std::unordered_map<std::string, std::vector<Slice>> range_req{
        {key, {{range_out.data(), range_out.size()}}}};
    RealClient::OffloadReadRange read_range{
        1024 * 1024 + 77, static_cast<int64_t>(payload.size())};
    auto range_ok = client->batch_get_into_offload_object_internal(
        local_addr, range_req, &read_range);
    ASSERT_TRUE(range_ok.has_value()) << range_ok.error();
    EXPECT_EQ(std::memcmp(range_out.data(), payload.data() + 1024 * 1024 + 77,
                          range_out.size()),
              0);
    std::vector<char> ranged_direct_out(4096 + 64, 'Z');
    auto ranged_direct = RealClientShutdownTestPeer::ExecuteLocalDiskRangedRead(
        *client, key, ranged_direct_out.data(), /*dst_offset=*/32,
        /*src_offset=*/2 * 1024 * 1024 + 19, /*size=*/4096, payload.size(),
        local_addr);
    ASSERT_TRUE(ranged_direct.has_value()) << ranged_direct.error();
    EXPECT_EQ(*ranged_direct, 4096);
    for (size_t i = 0; i < 32; ++i) {
        EXPECT_EQ(ranged_direct_out[i], 'Z');
        EXPECT_EQ(ranged_direct_out[32 + 4096 + i], 'Z');
    }
    EXPECT_EQ(std::memcmp(ranged_direct_out.data() + 32,
                          payload.data() + 2 * 1024 * 1024 + 19, 4096),
              0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 3) Direct hard-error propagation (no fallback to legacy RPC pool):
    //    a) INVALID_KEY on missing object
    //    b) INVALID_PARAMS on out-of-bounds range
    //    c) BUFFER_OVERFLOW when live remote BatchGet lease leaves < 1 slot
    std::vector<char> missing_out(64, '\0');
    std::unordered_map<std::string, std::vector<Slice>> missing_req{
        {"missing-key", {{missing_out.data(), missing_out.size()}}}};
    auto missing =
        client->batch_get_into_offload_object_internal(local_addr, missing_req);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::INVALID_KEY);

    RealClient::OffloadReadRange oob_range{
        static_cast<uint64_t>(payload.size() - 16),
        static_cast<int64_t>(payload.size())};
    auto oob = client->batch_get_into_offload_object_internal(
        local_addr, range_req, &oob_range);
    ASSERT_FALSE(oob.has_value());
    EXPECT_EQ(oob.error(), ErrorCode::INVALID_PARAMS);

    auto holder_lease = client->file_storage_->BatchGet(
        {tenant.MakeScopedKey(holder_key)},
        {static_cast<int64_t>(holder_payload.size())});
    ASSERT_TRUE(holder_lease.has_value()) << holder_lease.error();
    std::vector<char> overflow_out(fallback_payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> overflow_req{
        {fallback_key, {{overflow_out.data(), overflow_out.size()}}}};
    auto overflow_res = client->batch_get_into_offload_object_internal(
        local_addr, overflow_req);
    ASSERT_FALSE(overflow_res.has_value());
    EXPECT_EQ(overflow_res.error(), ErrorCode::BUFFER_OVERFLOW);
    EXPECT_TRUE(client->release_offload_buffer(holder_lease->batch_id));
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 4) Real legacy fallback on batch_get_into_offload_object_internal
    // (max_fragments exceeded -> NO_AVAILABLE_HANDLE) AND on
    // execute_ranged_read (when max_chunks is tightened to 2 on a 1.5 MiB
    // range -> NO_AVAILABLE_HANDLE).
    std::vector<char> fallback_out(fallback_payload.size(), '\0');
    std::vector<Slice> fallback_slices;
    fallback_slices.reserve(32);
    for (size_t i = 0; i < 32; ++i) {
        fallback_slices.push_back({fallback_out.data() + i * 256, 256});
    }
    std::unordered_map<std::string, std::vector<Slice>> fallback_req{
        {fallback_key, std::move(fallback_slices)}};
    auto fallback_ok = client->batch_get_into_offload_object_internal(
        local_addr, fallback_req);
    ASSERT_TRUE(fallback_ok.has_value()) << fallback_ok.error();
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_EQ(std::memcmp(fallback_out.data(), fallback_payload.data(),
                          fallback_payload.size()),
              0);

    // Also exercise execute_ranged_read fallback when max_chunks (16) is
    // exceeded by switching to a 64 KiB slot config with max_chunks=2 for a
    // 512 KiB ranged read.
    EXPECT_TRUE(client->file_storage_->Shutdown());
    storage_backend.reset();
    client->file_storage_.reset();
    stream_config.streaming_read.slot_bytes = 64 * 1024;
    stream_config.streaming_read.max_chunks = 2;
    client->file_storage_ = std::make_shared<FileStorage>(
        stream_config, client->client_, local_addr);
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*client->file_storage_));
    ASSERT_TRUE(
        FileStorageShutdownTestPeer::Backend(*client->file_storage_)->Init());
    std::vector<char> ranged_fallback_out(512 * 1024, '\0');
    auto ranged_fb = RealClientShutdownTestPeer::ExecuteLocalDiskRangedRead(
        *client, key, ranged_fallback_out.data(), /*dst_offset=*/0,
        /*src_offset=*/12345, /*size=*/ranged_fallback_out.size(),
        payload.size(), local_addr);
    ASSERT_TRUE(ranged_fb.has_value()) << ranged_fb.error();
    EXPECT_EQ(*ranged_fb, static_cast<int64_t>(ranged_fallback_out.size()));
    EXPECT_EQ(std::memcmp(ranged_fallback_out.data(), payload.data() + 12345,
                          ranged_fallback_out.size()),
              0);

    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
}

TEST(RealClientPublicOffloadStreamingTest,
     PublicApiEndToEndOffloadStreamingWithChecksum) {
    ScopedTestEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedTestEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS",
                               "1");
    ScopedTestEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "4194304");
    ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                  "true");
    ScopedTestEnvVar slot_bytes("MOONCAKE_OFFLOAD_STREAM_SLOT_BYTES", "262144");
    ScopedTestEnvVar slots("MOONCAKE_OFFLOAD_STREAM_SLOTS", "2");

    if (ClientObjectChecksumConfig::FromEnvironment().enabled) {
        ASSERT_TRUE(ClientObjectChecksumConfig::IsEnabledAtFirstUse());
    }

    const auto ssd_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_public_stream_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(ssd_dir);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> e2e_client;
    std::vector<char> reg_buf(8 * 1024 * 1024, '\0');
    bool reg_buf_registered = false;
    struct ScopedCleanup {
        std::shared_ptr<RealClient>& client;
        std::vector<char>& reg_buf;
        bool& reg_buf_registered;
        testing::InProcMaster& master;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (client) {
                if (reg_buf_registered) {
                    (void)client->unregister_buffer(reg_buf.data());
                }
                (void)client->tearDownAll();
            }
            master.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{e2e_client, reg_buf, reg_buf_registered, offload_master, ssd_dir};

    ASSERT_TRUE(offload_master.Start(InProcMasterConfigBuilder()
                                         .set_enable_offload(true)
                                         .set_default_kv_lease_ttl(500)
                                         .build()));

    const std::string local_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    e2e_client = RealClient::create();
    ASSERT_EQ(e2e_client->setup_real(
                  local_host, "P2PHANDSHAKE", 32 * 1024 * 1024,
                  32 * 1024 * 1024, "tcp", "", offload_master.master_address(),
                  nullptr, "", /*enable_ssd_offload=*/true, ssd_dir.string()),
              0);

    // Put two distinct objects totaling > 3.5 MiB into a client whose offload
    // staging arena is 4 MiB, wait for bucket offload, and clear memory
    // replicas so every subsequent public read comes from LOCAL_DISK.
    std::vector<char> val_a(1800 * 1024 + 137);
    std::vector<char> val_b(1800 * 1024 + 59);
    for (size_t i = 0; i < val_a.size(); ++i) {
        val_a[i] = static_cast<char>((i * 37 + 7) % 251);
    }
    for (size_t i = 0; i < val_b.size(); ++i) {
        val_b[i] = static_cast<char>((i * 53 + 19) % 251);
    }
    const std::string key_a = "public_stream_key_a";
    const std::string key_b = "public_stream_key_b";
    ASSERT_EQ(e2e_client->put(key_a, val_a), 0);
    ASSERT_EQ(e2e_client->put(key_b, val_b), 0);

    for (const auto& k : {key_a, key_b}) {
        bool disk_ready = false;
        const auto deadline = std::chrono::steady_clock::now() + 10s;
        while (std::chrono::steady_clock::now() < deadline && !disk_ready) {
            for (const auto& r : e2e_client->get_replica_desc(k)) {
                if (r.is_local_disk_replica()) {
                    disk_ready = true;
                }
            }
            if (!disk_ready) std::this_thread::sleep_for(50ms);
        }
        ASSERT_TRUE(disk_ready) << "Offload timed out for " << k;

        bool mem_cleared = false;
        const auto clear_deadline = std::chrono::steady_clock::now() + 5s;
        while (std::chrono::steady_clock::now() < clear_deadline) {
            if (e2e_client->batch_replica_clear({k}, local_host).size() == 1) {
                mem_cleared = true;
                break;
            }
            std::this_thread::sleep_for(20ms);
        }
        ASSERT_TRUE(mem_cleared) << "Memory replica clear failed for " << k;
        const auto descs = e2e_client->get_replica_desc(k);
        ASSERT_EQ(descs.size(), 1u);
        ASSERT_TRUE(descs.front().is_local_disk_replica());
    }

    ASSERT_EQ(e2e_client->register_buffer(reg_buf.data(), reg_buf.size()), 0);
    reg_buf_registered = true;
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 0);

    // 1) get_into from LOCAL_DISK via local streaming restore.
    ASSERT_EQ(e2e_client->get_into(key_a, reg_buf.data(), val_a.size()),
              static_cast<int64_t>(val_a.size()));
    EXPECT_EQ(std::memcmp(reg_buf.data(), val_a.data(), val_a.size()), 0);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 1);

    // 2) batch_get_into reading both keys (> 3.5 MiB total) in one batch.
    std::fill(reg_buf.begin(), reg_buf.end(), '\0');
    char* dst_a = reg_buf.data();
    char* dst_b = reg_buf.data() + 2 * 1024 * 1024;
    auto batch_res = e2e_client->batch_get_into({key_a, key_b}, {dst_a, dst_b},
                                                {val_a.size(), val_b.size()});
    ASSERT_EQ(batch_res,
              (std::vector<int64_t>{static_cast<int64_t>(val_a.size()),
                                    static_cast<int64_t>(val_b.size())}));
    EXPECT_EQ(std::memcmp(dst_a, val_a.data(), val_a.size()), 0);
    EXPECT_EQ(std::memcmp(dst_b, val_b.data(), val_b.size()), 0);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 2);

    // 3) batch_get_into_multi_buffers splitting key_b across two registered
    // destination slices.
    std::fill(reg_buf.begin(), reg_buf.end(), '\0');
    const size_t split = 700 * 1024 + 13;
    auto multi_res = e2e_client->batch_get_into_multi_buffers(
        {key_b}, {{reg_buf.data(), reg_buf.data() + split}},
        {{split, val_b.size() - split}}, /*prefer_alloc_in_same_node=*/false);
    ASSERT_EQ(multi_res, (std::vector<int>{static_cast<int>(val_b.size())}));
    EXPECT_EQ(std::memcmp(reg_buf.data(), val_b.data(), val_b.size()), 0);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 3);

    // 4) get_into_ranges sub-range read from LOCAL_DISK without spawning legacy
    // offload read pool.
    std::fill(reg_buf.begin(), reg_buf.end(), 'Q');
    auto range_res = e2e_client->get_into_ranges(
        {reg_buf.data()}, {{key_a, key_b}}, {{{64}, {8192}}},
        {{{512 * 1024 + 11}, {1024 * 1024 + 23}}}, {{{4096}, {4096}}});
    ASSERT_EQ(range_res.size(), 1u);
    ASSERT_EQ(range_res[0].size(), 2u);
    EXPECT_EQ(range_res[0][0], (std::vector<int64_t>{4096}));
    EXPECT_EQ(range_res[0][1], (std::vector<int64_t>{4096}));
    EXPECT_EQ(
        std::memcmp(reg_buf.data() + 64, val_a.data() + 512 * 1024 + 11, 4096),
        0);
    EXPECT_EQ(std::memcmp(reg_buf.data() + 8192,
                          val_b.data() + 1024 * 1024 + 23, 4096),
              0);
    EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 5);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*e2e_client));

    // 5) When process-wide object checksums are active (MOONCAKE_STORE_CHECKSUM
    // CTest target), verify metadata carries object_checksum and corrupting one
    // payload byte in key_a's .bucket file surfaces CHECKSUM_MISMATCH.
    if (ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        auto core_client = RealClientShutdownTestPeer::ClientPtr(*e2e_client);
        ASSERT_NE(core_client, nullptr);
        auto queried = core_client->Query(key_a);
        ASSERT_TRUE(queried.has_value()) << toString(queried.error());
        ASSERT_TRUE(queried->object_checksum.has_value());

        bool corrupted_bucket = false;
        for (const auto& entry : std::filesystem::directory_iterator(ssd_dir)) {
            if (entry.path().extension() != ".bucket") continue;
            const auto sz = std::filesystem::file_size(entry.path());
            if (sz < val_a.size()) continue;
            std::vector<char> raw(sz);
            const int fd = ::open(entry.path().c_str(), O_RDWR);
            ASSERT_GE(fd, 0);
            ASSERT_EQ(::pread(fd, raw.data(), raw.size(), 0),
                      static_cast<ssize_t>(raw.size()));
            auto it =
                std::search(raw.begin(), raw.end(), val_a.begin(), val_a.end());
            if (it != raw.end()) {
                const off_t flip_off =
                    static_cast<off_t>(std::distance(raw.begin(), it)) +
                    static_cast<off_t>(val_a.size() / 2);
                const char flipped = static_cast<char>(raw[flip_off] ^ 0x5A);
                ASSERT_EQ(::pwrite(fd, &flipped, 1, flip_off), 1);
                corrupted_bucket = true;
            }
            ::close(fd);
            if (corrupted_bucket) break;
        }
        ASSERT_TRUE(corrupted_bucket);
        EXPECT_EQ(e2e_client->get_into(key_a, reg_buf.data(), val_a.size()),
                  static_cast<int64_t>(toInt(ErrorCode::CHECKSUM_MISMATCH)));
        EXPECT_EQ(e2e_client->get_offload_rpc_read_count(), 6);
    }

    EXPECT_EQ(e2e_client->unregister_buffer(reg_buf.data()), 0);
    reg_buf_registered = false;
    EXPECT_EQ(e2e_client->tearDownAll(), 0);
}

TEST(RealClientPublicOffloadStreamingTest,
     SetupRollsBackCleanlyOnInvalidStreamingConfigOrFailedStorageInit) {
    const auto base_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_setup_rollback_" + std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(base_dir);
    const auto valid_ssd_dir = base_dir / "valid_ssd";
    std::filesystem::create_directories(valid_ssd_dir);
    const auto regular_file_path = base_dir / "not_a_directory";
    {
        const int fd =
            ::open(regular_file_path.c_str(), O_CREAT | O_WRONLY, 0600);
        ASSERT_GE(fd, 0);
        ::close(fd);
    }

    testing::InProcMaster offload_master;
    testing::InProcMaster no_offload_master;
    std::shared_ptr<RealClient> client_a;
    std::shared_ptr<RealClient> client_b;
    struct ScopedCleanup {
        std::shared_ptr<RealClient>& a;
        std::shared_ptr<RealClient>& b;
        testing::InProcMaster& master;
        testing::InProcMaster& master_no_offload;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (a) (void)a->tearDownAll();
            if (b) (void)b->tearDownAll();
            master.Stop();
            master_no_offload.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{client_a, client_b, offload_master, no_offload_master, base_dir};

    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));

    // 1) Out-of-range MOONCAKE_OFFLOAD_STREAM_SLOTS returns INVALID_PARAMS
    // without throwing or leaking offload_rpc_server_, and allows subsequent
    // valid setup after tearDownAll().
    client_a = RealClient::create();
    const std::string host_a = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    {
        ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                      "true");
        ScopedTestEnvVar bad_slots("MOONCAKE_OFFLOAD_STREAM_SLOTS", "99999");
        EXPECT_EQ(
            client_a->setup_real(
                host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
            toInt(ErrorCode::INVALID_PARAMS));
        EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_a),
                  nullptr);
        EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_a),
                  nullptr);
        EXPECT_TRUE(
            RealClientShutdownTestPeer::LocalRpcAddr(*client_a).empty());
        EXPECT_EQ(client_a->tearDownAll(), 0);
    }
    {
        ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                      "true");
        ScopedTestEnvVar good_slots("MOONCAKE_OFFLOAD_STREAM_SLOTS", "2");
        EXPECT_EQ(
            client_a->setup_real(
                host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
            0);
        EXPECT_NE(RealClientShutdownTestPeer::OffloadServerPtr(*client_a),
                  nullptr);
        EXPECT_NE(RealClientShutdownTestPeer::FileStoragePtr(*client_a),
                  nullptr);
        EXPECT_EQ(client_a->tearDownAll(), 0);
    }

    // 2) Non-directory ssd_offload_path is caught by pre-server Validate(), and
    // failed FileStorage::Init() (UNABLE_OFFLOAD against a master with offload
    // disabled) drains/stops offload_rpc_server_, shuts down FileStorage, and
    // clears local_rpc_addr cleanly.
    client_b = RealClient::create();
    const std::string host_b = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    EXPECT_EQ(client_b->setup_real(
                  host_b, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, regular_file_path.string()),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_b), nullptr);
    EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_b), nullptr);
    EXPECT_TRUE(RealClientShutdownTestPeer::LocalRpcAddr(*client_b).empty());
    EXPECT_EQ(client_b->tearDownAll(), 0);

    ASSERT_TRUE(no_offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(false).build()));
    {
        ScopedTestEnvVar streaming_on("MOONCAKE_OFFLOAD_LOCAL_STREAMING_READ",
                                      "true");
        EXPECT_EQ(
            client_b->setup_real(
                host_b, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", no_offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
            toInt(ErrorCode::UNABLE_OFFLOAD));
        EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_b),
                  nullptr);
        EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_b),
                  nullptr);
        EXPECT_TRUE(
            RealClientShutdownTestPeer::LocalRpcAddr(*client_b).empty());
        EXPECT_EQ(client_b->tearDownAll(), 0);
    }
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
}  // namespace
}  // namespace mooncake
