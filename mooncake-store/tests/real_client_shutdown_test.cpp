#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <filesystem>
#include <future>
#include <memory>
#include <thread>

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
    static auto Offload(FileStorage& s, const OffloadTaskItem& task) {
        return s.OffloadObjects({task});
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
};
class RealClientShutdownTestPeer {
   public:
    static void ForgetInitialLease(Client& client) {
        client.initial_read_lease_ms_.reset();
    }
    static bool CleanupOnExit(RealClient& client) {
        return ResourceTracker::cleanupInstance(client);
    }
    static bool HasMounts(Client& client) {
        std::lock_guard lock(client.mounted_segments_mutex_);
        return !client.mounted_segments_.empty();
    }
    static bool HasTransfer(Client& client) {
        std::lock_guard lock(client.mounted_segments_mutex_);
        return !client.active_replica_transfers_.empty();
    }
    static void CloseDuringMount(RealClient& real) {
        auto& client = *real.client_;
        std::future<int> closing;
        {
            RpcDrainGuard::ScopedCall mounting(real.mount_drain_);
            ASSERT_TRUE(mounting.ok());
            // Publish the setup mount only after preflight saw an empty map.
            decltype(client.mounted_segments_) pending;
            {
                std::lock_guard lock(client.mounted_segments_mutex_);
                pending.swap(client.mounted_segments_);
            }
            closing = std::async(std::launch::async,
                                 [&] { return real.tearDownAll(); });
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (AcceptsMounts(real) &&
                   std::chrono::steady_clock::now() < deadline) {
                std::this_thread::yield();
            }
            EXPECT_FALSE(AcceptsMounts(real));
            std::lock_guard lock(client.mounted_segments_mutex_);
            pending.swap(client.mounted_segments_);
        }
        EXPECT_NE(closing.get(), 0);
    }
    static auto HoldTransfer(Client& client) {
        return std::make_unique<Client::ReplicaTransferGuard>(client);
    }
    static uint16_t MainPort(RealClient& c) {
        std::shared_lock lock(c.teardown_mutex_);
        return c.main_rpc_server_ ? c.main_rpc_server_->port() : 0;
    }
    static bool AcceptsMounts(RealClient& c) {
        return RpcDrainGuard::ScopedCall(c.mount_drain_).ok();
    }
    static std::unique_ptr<RpcDrainGuard::ScopedCall> Enter(RealClient& c) {
        return std::make_unique<RpcDrainGuard::ScopedCall>(
            c.offload_rpc_drain_);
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

struct BlockingMainHandler {
    std::promise<void> entered;
    std::promise<void> release;

    int Read() {
        entered.set_value();
        release.get_future().wait();
        return 0;
    }
};

TEST_F(RealClientShutdownTest, MainListenerDrainsBeforeClientReset) {
    BlockingMainHandler handler;
    std::weak_ptr<Client> backend = client->client_;
    auto server =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    server->register_handler<&BlockingMainHandler::Read>(&handler);
    auto serving = std::async(std::launch::async, [&] {
        return client->RunStandaloneRpcServer(std::move(server));
    });
    uint16_t port = 0;
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!(port = RealClientShutdownTestPeer::MainPort(*client)) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    auto call = std::async(std::launch::async, [port] {
        coro_rpc::coro_rpc_client rpc;
        if (!async_simple::coro::syncAwait(
                rpc.connect("127.0.0.1", std::to_string(port)))) {
            (void)async_simple::coro::syncAwait(
                rpc.call<&BlockingMainHandler::Read>());
        }
    });
    auto entered = handler.entered.get_future().wait_for(5s);
    auto closed =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto status = closed.wait_for(100ms);
    const bool still_alive = !backend.expired();
    handler.release.set_value();
    call.wait();
    EXPECT_EQ(entered, std::future_status::ready);
    EXPECT_EQ(status, std::future_status::timeout);
    EXPECT_TRUE(still_alive);
    EXPECT_EQ(closed.get(), 0);
    EXPECT_EQ(serving.get(), 0);
    EXPECT_TRUE(backend.expired());
}

TEST_F(RealClientShutdownTest, GracePeriodKeepsAcceptingOffloadCalls) {
    constexpr size_t size = 2 * facebook::cachelib::Slab::kSize;
    std::unique_ptr<void, decltype(&std::free)> buffer(
        std::aligned_alloc(facebook::cachelib::Slab::kSize, size), &std::free);
    ASSERT_NE(buffer, nullptr);
    client->set_shutdown_grace_period(1);
    auto closed =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (RealClientShutdownTestPeer::AcceptsMounts(*client) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    ASSERT_FALSE(RealClientShutdownTestPeer::AcceptsMounts(*client));
    EXPECT_TRUE(RealClientShutdownTestPeer::Enter(*client)->ok());
    // Caller-owned buffers must also be excluded from the closing snapshot.
    std::vector<std::string> ids;
    EXPECT_NE(client->mountSegment(buffer.get(), size, "tcp", "", ids), 0);
    EXPECT_TRUE(ids.empty());
    EXPECT_EQ(closed.get(), 0);
}

TEST_F(RealClientShutdownTest, MissingLeaseDoesNotLatchRejectedGrace) {
    RealClientShutdownTestPeer::ForgetInitialLease(*client->client_);
    client->set_shutdown_grace_period(30);
    EXPECT_NE(client->tearDownAll(), 0);
    EXPECT_TRUE(client->HasPendingGracefulClose());
    EXPECT_TRUE(RealClientShutdownTestPeer::AcceptsMounts(*client));
    EXPECT_TRUE(client->client_);
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(client->HasPendingGracefulClose());
    EXPECT_FALSE(client->client_);
}

TEST_F(RealClientShutdownTest, RejectedRetryAfterRacingMountAllowsCloseZero) {
    RealClientShutdownTestPeer::ForgetInitialLease(*client->client_);
    client->set_shutdown_grace_period(30);
    RealClientShutdownTestPeer::CloseDuringMount(*client);
    ASSERT_TRUE(client->HasPendingGracefulClose());
    client->set_shutdown_grace_period(30);
    EXPECT_NE(client->tearDownAll(), 0);
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(client->client_);
}

TEST_F(RealClientShutdownTest, ProcessExitFinishesAfterRejectedPreflight) {
    auto backend = client->client_;
    RealClientShutdownTestPeer::ForgetInitialLease(*backend);
    ASSERT_TRUE(RealClientShutdownTestPeer::HasMounts(*backend));
    auto server =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    BlockingMainHandler handler;
    server->register_handler<&BlockingMainHandler::Read>(&handler);
    auto serving = std::async(std::launch::async, [&] {
        return client->RunStandaloneRpcServer(std::move(server));
    });
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    while (!RealClientShutdownTestPeer::MainPort(*client) &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_NE(RealClientShutdownTestPeer::MainPort(*client), 0);
    client->set_shutdown_grace_period(30);
    EXPECT_FALSE(RealClientShutdownTestPeer::CleanupOnExit(*client));
    EXPECT_FALSE(client->file_storage_);
    EXPECT_FALSE(client->offload_rpc_server_);
    EXPECT_FALSE(client->client_);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasMounts(*backend));
    EXPECT_EQ(RealClientShutdownTestPeer::MainPort(*client), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::CleanupOnExit(*client));
    // Unblock the server future even on a regression.
    if (client->client_) client->tearDownAll();
    EXPECT_EQ(serving.get(), 0);
}

class InspectOffloadBackend : public StorageBackendAdaptor {
   public:
    using StorageBackendAdaptor::StorageBackendAdaptor;
    std::function<void()> inspect;

    tl::expected<int64_t, ErrorCode> BatchOffload(
        const std::unordered_map<std::string, std::vector<Slice>>&,
        CompleteHandler, EvictionHandler) override {
        inspect();
        return 1;
    }
    tl::expected<int64_t, ErrorCode> OffloadStream(const std::string&, uint64_t,
                                                   const StreamWriter&,
                                                   CompleteHandler,
                                                   EvictionHandler) override {
        inspect();
        return 1;
    }
};

TEST_F(RealClientShutdownTest, LocalOffloadHoldsTransferUntilWriteReturns) {
    auto& storage = *client->file_storage_;
    auto backend = std::make_shared<InspectOffloadBackend>(storage.config_,
                                                           FilePerKeyConfig{});
    FileStorageShutdownTestPeer::SetBackend(storage, backend);
    int writes = 0;
    backend->inspect = [&] {
        ++writes;
        EXPECT_TRUE(RealClientShutdownTestPeer::HasTransfer(*client->client_));
    };
    const std::string data(1024, 'x');
    ASSERT_EQ(client->put("local", data), 0);
    OffloadTaskItem task{"default", "local", 1024};
    for (bool managed : {false, true}) {
        task.managed_weight = managed;
        EXPECT_TRUE(FileStorageShutdownTestPeer::Offload(storage, task));
        EXPECT_FALSE(RealClientShutdownTestPeer::HasTransfer(*client->client_));
    }
    EXPECT_EQ(writes, 2);
}

TEST(GracefulReleaseTest, WaitsOnlyForTransfersStartedBeforeRemoval) {
    testing::InProcMaster master;
    auto config = InProcMasterConfigBuilder().build();
    config.default_kv_lease_ttl = 0;
    ASSERT_TRUE(master.Start(config));
    const auto endpoint = "127.0.0.1:" + std::to_string(getFreeTcpPort());
    constexpr size_t size = 2 * facebook::cachelib::Slab::kSize;
    std::unique_ptr<void, decltype(&std::free)> buffer(
        std::aligned_alloc(facebook::cachelib::Slab::kSize, size), &std::free);
    ASSERT_NE(buffer, nullptr);
    auto created = Client::Create(endpoint, "P2PHANDSHAKE", "tcp", std::nullopt,
                                  master.master_address());
    ASSERT_TRUE(created);
    auto client = *created;
    ASSERT_TRUE(client->MountSegment(buffer.get(), size));
    auto before = RealClientShutdownTestPeer::HoldTransfer(*client);
    auto released = std::make_shared<std::atomic<bool>>(false);
    EXPECT_FALSE(client->GracefulUnmountAllAndWait(
        1, [released](const UUID&) { released->store(true); }));
    EXPECT_FALSE(released->load());
    auto after = RealClientShutdownTestPeer::HoldTransfer(*client);
    before.reset();
    EXPECT_TRUE(client->GracefulUnmountAllAndWait(1));
    EXPECT_TRUE(released->load());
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
}  // namespace
}  // namespace mooncake
