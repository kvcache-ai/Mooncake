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
       VerifyDiskReplicaUsesOffloadReadPoolAndJoinsOnTeardown) {
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    VerifyDiskReplicaRequest req{"default", {"missing-verify-key"}};
    auto resp = async_simple::coro::syncAwait(client->verify_disk_replica(req));
    ASSERT_TRUE(resp.has_value());
    ASSERT_EQ(resp->states.size(), 1u);
    EXPECT_EQ(resp->states[0], 2u);
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
}

TEST_F(RealClientShutdownTest, ReinitializationAcceptsOffloadCalls) {
    ASSERT_EQ(client->tearDownAll(), 0);
    ASSERT_TRUE(client->setup_internal(config));
    auto inflight = RealClientShutdownTestPeer::Enter(*client);
    EXPECT_TRUE(inflight->ok());
}

TEST_F(RealClientShutdownTest, LocalStreamingEndToEndAndFallbackSemantics) {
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
    stream_config.streaming_read.max_fragments = 16;

    const std::string local_addr =
        "127.0.0.1:" + std::to_string(client->offload_rpc_server_->port());
    client->local_rpc_addr = local_addr;
    client->file_storage_ = std::make_shared<FileStorage>(
        stream_config, client->client_, local_addr);
    ASSERT_TRUE(FileStorageShutdownTestPeer::Register(*client->file_storage_));
    auto storage_backend =
        FileStorageShutdownTestPeer::Backend(*client->file_storage_);
    ASSERT_TRUE(storage_backend->Init());

    // Store an object larger than the entire 2 MiB staging arena plus a smaller
    // object for the legacy fallback check directly in the local bucket
    // backend.
    const std::string key = "e2e-local-streaming-key";
    std::string payload(3 * 1024 * 1024 + 137, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 31) % 251);
    }
    const std::string fallback_key = "e2e-local-fallback-key";
    std::string fallback_payload(8192, '\0');
    for (size_t i = 0; i < fallback_payload.size(); ++i) {
        fallback_payload[i] = static_cast<char>((i * 17 + 5) % 251);
    }
    const TenantId tenant(client->client_->tenant_id());
    ASSERT_TRUE(storage_backend->BatchOffload(
        {{tenant.MakeScopedKey(key), {{payload.data(), payload.size()}}},
         {tenant.MakeScopedKey(fallback_key),
          {{fallback_payload.data(), fallback_payload.size()}}}},
        nullptr));

    // 1) Happy path: local streaming copies the >2 MiB object without spawning
    // the legacy offload RPC read thread pool.
    std::vector<char> out(payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> req{
        {key, {{out.data(), out.size()}}}};
    auto ok = client->batch_get_into_offload_object_internal(local_addr, req);
    ASSERT_TRUE(ok.has_value()) << ok.error();
    EXPECT_EQ(std::memcmp(out.data(), payload.data(), payload.size()), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 2) Range read through both batch_get_into_offload_object_internal and
    // execute_ranged_read stays on local streaming without spawning the legacy
    // read pool.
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
    std::vector<char> ranged_direct_out(4096 + 64, '\0');
    auto ranged_direct = RealClientShutdownTestPeer::ExecuteLocalDiskRangedRead(
        *client, key, ranged_direct_out.data(), /*dst_offset=*/32,
        /*src_offset=*/2 * 1024 * 1024 + 19, /*size=*/4096, payload.size(),
        local_addr);
    ASSERT_TRUE(ranged_direct.has_value()) << ranged_direct.error();
    EXPECT_EQ(*ranged_direct, 4096);
    EXPECT_EQ(std::memcmp(ranged_direct_out.data() + 32,
                          payload.data() + 2 * 1024 * 1024 + 19, 4096),
              0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 3) Direct error propagation: missing key fails directly with INVALID_KEY
    // rather than falling back to the legacy RPC pool.
    std::vector<char> missing_out(64, '\0');
    std::unordered_map<std::string, std::vector<Slice>> missing_req{
        {"missing-key", {{missing_out.data(), missing_out.size()}}}};
    auto missing =
        client->batch_get_into_offload_object_internal(local_addr, missing_req);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::INVALID_KEY);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));

    // 4) Real legacy fallback: 32 disjoint 256-byte slices exceed
    // max_fragments (16) so ReadLocalStreaming returns NO_AVAILABLE_HANDLE and
    // RealClient falls back to the legacy offload RPC + TransferEngine path
    // with disjoint destination writes (race-free under multi-lane TCP).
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

    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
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
