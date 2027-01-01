#include <fcntl.h>
#include <gtest/gtest.h>
#include <pthread.h>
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
#include <string>
#include <vector>

#include "device/accelerator_registry.h"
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
    static void SetPinnedRestoreArena(FileStorage& s, void* address,
                                      size_t size) {
        s.pinned_restore_arena_allocator_ =
            ClientBufferAllocator::create(address, size);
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
    static void StopHeartbeat(FileStorage& storage) {
        StopBackgroundScheduler(storage);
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
    static bool HasOffloadVerifyPool(RealClient& c) {
        std::lock_guard lock(c.offload_read_pool_mutex_);
        return c.offload_verify_pool_ != nullptr;
    }
    static void StopOffloadReadPool(RealClient& c) { c.StopOffloadReadPool(); }
    static void SetAdmitting(RealClient& c, bool admitting) {
        c.offload_rpc_drain_.set_admitting(admitting);
        c.offload_release_drain_.set_admitting(admitting);
    }
    static tl::expected<void, ErrorCode> InitFileStorageForTest(
        RealClient& c, std::chrono::milliseconds drain_log_interval) {
        return c.InitFileStorageAndOpenOffloadAdmission(drain_log_interval);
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
    static void SetLocalRpcAddr(RealClient& c, std::string addr) {
        c.local_rpc_addr = std::move(addr);
    }
    static tl::expected<void, ErrorCode> BatchGetIntoOffloadObject(
        RealClient& c, const std::string& target_rpc_addr,
        std::unordered_map<std::string, std::vector<Slice>>& objects) {
        return c.batch_get_into_offload_object_internal(target_rpc_addr,
                                                        objects);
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

struct FakeDeviceTestState {
    const void* device_ptr{nullptr};
    std::promise<void> entered_copy;
    std::shared_future<void> release_copy;
    std::once_flag entered_once;
};

std::mutex g_fake_device_mu;
FakeDeviceTestState* g_fake_device_state{nullptr};

class FakeTestAcceleratorDevice final : public device::AcceleratorDevice {
   public:
    device::AcceleratorVendor Vendor() const override {
        return device::AcceleratorVendor::kIntel;
    }
    bool Available(bool) const override {
        std::lock_guard lock(g_fake_device_mu);
        return g_fake_device_state != nullptr;
    }
    device::PointerInfo QueryPointer(const void* ptr) const override {
        std::lock_guard lock(g_fake_device_mu);
        if (g_fake_device_state != nullptr &&
            ptr == g_fake_device_state->device_ptr) {
            return {device::MemoryKind::kDevice, 0};
        }
        return {};
    }
    int32_t CurrentDeviceId() const override { return 0; }
    void SetContext(int32_t) const override {}
    bool Copy(void* dst, const void* src, size_t size,
              device::CopyDirection) const override {
        FakeDeviceTestState* state = nullptr;
        std::shared_future<void> release;
        {
            std::lock_guard lock(g_fake_device_mu);
            state = g_fake_device_state;
            if (state != nullptr) {
                release = state->release_copy;
            }
        }
        if (state != nullptr) {
            std::call_once(state->entered_once,
                           [&] { state->entered_copy.set_value(); });
            if (release.valid()) {
                release.wait();
            }
        }
        std::memcpy(dst, src, size);
        return true;
    }
    PinnedHostBuffer AllocatePinnedHost(size_t) const override { return {}; }
};

const FakeTestAcceleratorDevice kFakeTestAcceleratorDevice;
const device::AcceleratorDeviceRegistrar kFakeTestAcceleratorRegistrar(
    kFakeTestAcceleratorDevice);

struct ScopedFakeDeviceState {
    explicit ScopedFakeDeviceState(FakeDeviceTestState* state) {
        std::lock_guard lock(g_fake_device_mu);
        g_fake_device_state = state;
    }
    ~ScopedFakeDeviceState() {
        std::lock_guard lock(g_fake_device_mu);
        g_fake_device_state = nullptr;
    }
};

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
    ASSERT_TRUE(response.has_value());
    EXPECT_FALSE(response.value());
}

TEST_F(RealClientShutdownTest,
       OffloadReadRpcRunsOffCoroRpcIoThreadAndJoinsOnTeardown) {
    // Re-create the single-threaded offload RPC server with
    // batch_get_offload_object registered so we exercise the real coro_rpc
    // executor + coro_io::post + RescheduleOnExecutor resumption path
    // end-to-end.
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
    ASSERT_TRUE(probe_response.has_value());
    EXPECT_FALSE(probe_response.value());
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
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadVerifyPool(*client));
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
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadVerifyPool(*client));

    // Block batch_get_offload_object_ranges on offload_read_pool_ and
    // verify_disk_replica on offload_verify_pool_ simultaneously, then begin
    // tearDownAll.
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
    const auto drain_deadline = std::chrono::steady_clock::now() + 5s;
    while (RealClientShutdownTestPeer::Enter(*client)->ok() &&
           std::chrono::steady_clock::now() < drain_deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*client)->ok());
    const auto closing_status = closing.wait_for(50ms);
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

    release.set_value();
    auto ranges_res = inflight_ranges.get();
    auto verify_res = inflight_verify.get();
    EXPECT_EQ(closing.get(), 0);

    ASSERT_FALSE(rejected_get.has_value());
    EXPECT_EQ(rejected_get.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(rejected_ranges.has_value());
    EXPECT_EQ(rejected_ranges.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(rejected_verify.has_value());
    EXPECT_EQ(rejected_verify.error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(ranges_res.has_value());
    EXPECT_EQ(ranges_res.error(), ErrorCode::FILE_READ_FAIL);
    ASSERT_TRUE(verify_res.has_value());
    EXPECT_EQ(verify_res->states, (std::vector<uint8_t>{2u}));
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadVerifyPool(*client));
}

class BlockedVerifyOnlyBackend : public BucketStorageBackend {
   public:
    BlockedVerifyOnlyBackend(const FileStorageConfig& config,
                             std::shared_future<void> release_verify)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          release_verify_(std::move(release_verify)) {}

    tl::expected<bool, ErrorCode> IsExist(const std::string&) override {
        {
            std::lock_guard<std::mutex> lock(mu_);
            ++entered_verify_;
#if defined(__linux__)
            char name[16]{};
            if (pthread_getname_np(pthread_self(), name, sizeof(name)) == 0) {
                verify_thread_name_ = name;
            }
#endif
        }
        cv_.notify_all();
        release_verify_.wait();
        return false;
    }

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batched_slices) override {
#if defined(__linux__)
        char name[16]{};
        if (pthread_getname_np(pthread_self(), name, sizeof(name)) == 0) {
            std::lock_guard<std::mutex> lock(mu_);
            read_thread_name_ = name;
        }
#endif
        return BucketStorageBackend::BatchLoad(batched_slices);
    }

    bool WaitForVerifyCount(int target, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, timeout,
                            [&] { return entered_verify_ >= target; });
    }

    std::string VerifyThreadName() {
        std::lock_guard<std::mutex> lock(mu_);
        return verify_thread_name_;
    }

    std::string ReadThreadName() {
        std::lock_guard<std::mutex> lock(mu_);
        return read_thread_name_;
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    int entered_verify_{0};
    std::string verify_thread_name_;
    std::string read_thread_name_;
    std::shared_future<void> release_verify_;
};

TEST_F(RealClientShutdownTest,
       SlowVerifyPoolDoesNotStarveOffloadReadPoolAndNamesWorkers) {
    ScopedTestEnvVar offload_threads("MOONCAKE_OFFLOAD_READ_IO_THREADS", "1");
    std::promise<void> release_verify;
    auto backend = std::make_shared<BlockedVerifyOnlyBackend>(
        client->file_storage_->config_, release_verify.get_future().share());
    ASSERT_TRUE(backend->Init());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);

    const TenantId tenant(client->client_->tenant_id());
    const std::string payload = "unstarved-offload-read-payload";
    ASSERT_TRUE(backend->BatchOffload(
        {{tenant.MakeScopedKey("read-key"),
          {{const_cast<char*>(payload.data()), payload.size()}}}},
        nullptr));

    // Saturate all kOffloadVerifyIoThreads (2) verify workers plus one queued
    // verify call to simulate slow/stalled Master eviction RPCs.
    std::vector<std::future<tl::expected<VerifyDiskReplicaResponse, ErrorCode>>>
        verifies;
    for (int i = 0; i < 3; ++i) {
        verifies.push_back(std::async(std::launch::async, [&, i] {
            return async_simple::coro::syncAwait(
                client->verify_disk_replica(VerifyDiskReplicaRequest{
                    "default", {"slow-verify-" + std::to_string(i)}}));
        }));
    }
    if (!backend->WaitForVerifyCount(2, 5s)) {
        release_verify.set_value();
        for (auto& f : verifies) f.wait();
        FAIL() << "Verify pool workers did not enter BlockedVerifyOnlyBackend";
    }

    // Offload data reads must still complete promptly on offload_read_pool_.
    auto read_future = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(client->batch_get_offload_object(
            {tenant.MakeScopedKey("read-key")},
            {static_cast<int64_t>(payload.size())}));
    });
    const auto read_status = read_future.wait_for(5s);
    release_verify.set_value();
    for (auto& f : verifies) {
        auto v = f.get();
        EXPECT_TRUE(v.has_value());
    }
    ASSERT_EQ(read_status, std::future_status::ready);
    auto read_res = read_future.get();
    ASSERT_TRUE(read_res.has_value()) << read_res.error();
    ASSERT_EQ(read_res->pointers.size(), 1u);
    EXPECT_EQ(std::memcmp(reinterpret_cast<const void*>(read_res->pointers[0]),
                          payload.data(), payload.size()),
              0);
    EXPECT_TRUE(client->release_offload_buffer(read_res->batch_id));
#if defined(__linux__)
    EXPECT_EQ(backend->VerifyThreadName(), "mc_offload_vf");
    EXPECT_EQ(backend->ReadThreadName(), "mc_offload_rd");
#endif
}

class GateFirstReadBackend : public BucketStorageBackend {
   public:
    GateFirstReadBackend(const FileStorageConfig& config,
                         std::shared_future<void> release_first)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          release_first_(std::move(release_first)) {}

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batched_slices) override {
        const int idx = calls_.fetch_add(1, std::memory_order_relaxed);
        if (idx == 0) {
            first_entered.set_value();
            release_first_.wait();
        }
        return BucketStorageBackend::BatchLoad(batched_slices);
    }

    int CallCount() const { return calls_.load(std::memory_order_relaxed); }
    std::promise<void> first_entered;

   private:
    std::atomic<int> calls_{0};
    std::shared_future<void> release_first_;
};

TEST_F(RealClientShutdownTest, StopOffloadReadPoolDrainsQueuedTasks) {
    ScopedTestEnvVar offload_threads("MOONCAKE_OFFLOAD_READ_IO_THREADS", "1");
    std::promise<void> release_first;
    auto backend = std::make_shared<GateFirstReadBackend>(
        client->file_storage_->config_, release_first.get_future().share());
    ASSERT_TRUE(backend->Init());
    FileStorageShutdownTestPeer::SetBackend(*client->file_storage_, backend);

    const TenantId tenant(client->client_->tenant_id());
    std::vector<std::string> payloads(4);
    std::vector<std::vector<std::string>> call_keys(4);
    std::vector<std::vector<int64_t>> call_sizes(4);
    for (int i = 0; i < 4; ++i) {
        payloads[i] = "queued-read-payload-" + std::to_string(i);
        const std::string scoped =
            tenant.MakeScopedKey("q-key-" + std::to_string(i));
        call_keys[i] = {scoped};
        call_sizes[i] = {static_cast<int64_t>(payloads[i].size())};
        ASSERT_TRUE(backend->BatchOffload(
            {{scoped, {{payloads[i].data(), payloads[i].size()}}}}, nullptr));
    }

    bool released_first = false;
    struct ReleaseFirstGuard {
        std::promise<void>& p;
        bool& released;
        ~ReleaseFirstGuard() {
            if (!released) {
                released = true;
                p.set_value();
            }
        }
    } release_guard{release_first, released_first};

    // Start all 4 batch_get_offload_object Lazy coroutines synchronously on
    // this thread: each Lazy::start() runs synchronously through
    // GetOrCreateOffloadReadPool() and coro_io::post(...,
    // read_pool->executor()) before suspending, so call 0 blocks the single
    // worker and calls 1..3 are deterministically already queued in io_ctx_
    // before StopOffloadReadPool() runs (with zero concurrent access to
    // read_pool).
    using BatchGetRes = tl::expected<BatchGetOffloadObjectResponse, ErrorCode>;
    auto promises =
        std::make_shared<std::array<std::promise<BatchGetRes>, 4>>();
    std::array<std::future<BatchGetRes>, 4> futures{
        (*promises)[0].get_future(), (*promises)[1].get_future(),
        (*promises)[2].get_future(), (*promises)[3].get_future()};
    std::array<async_simple::coro::Lazy<BatchGetRes>, 4> lazies{
        client->batch_get_offload_object(call_keys[0], call_sizes[0]),
        client->batch_get_offload_object(call_keys[1], call_sizes[1]),
        client->batch_get_offload_object(call_keys[2], call_sizes[2]),
        client->batch_get_offload_object(call_keys[3], call_sizes[3])};

    lazies[0].start([promises](async_simple::Try<BatchGetRes> t) {
        (*promises)[0].set_value(std::move(t.value()));
    });
    ASSERT_EQ(backend->first_entered.get_future().wait_for(5s),
              std::future_status::ready);

    for (size_t i = 1; i < 4; ++i) {
        lazies[i].start([promises, i](async_simple::Try<BatchGetRes> t) {
            (*promises)[i].set_value(std::move(t.value()));
        });
    }

    auto stopper = std::async(std::launch::async, [&] {
        RealClientShutdownTestPeer::StopOffloadReadPool(*client);
    });
    released_first = true;
    release_first.set_value();

    ASSERT_EQ(stopper.wait_for(5s), std::future_status::ready);
    stopper.get();
    for (auto& f : futures) {
        ASSERT_EQ(f.wait_for(5s), std::future_status::ready);
        auto ri = f.get();
        ASSERT_TRUE(ri.has_value()) << ri.error();
        EXPECT_TRUE(client->release_offload_buffer(ri->batch_id));
    }
    EXPECT_EQ(backend->CallCount(), 4);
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
    EXPECT_EQ(
        client->setup_real("127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master.master_address(),
                           nullptr, "",
                           /*enable_ssd_offload=*/true, reinit_ssd.string()),
        static_cast<int>(ErrorCode::UNABLE_OFFLOAD));
    EXPECT_EQ(client->file_storage_, nullptr);
    EXPECT_EQ(client->offload_rpc_server_, nullptr);
    EXPECT_TRUE(client->local_rpc_addr.empty());
    // Failed setup must keep offload_rpc_drain_ closed rather than reopening
    // it.
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*client)->ok());
    ASSERT_EQ(client->tearDownAll(), 0);

    // 2) Now start an offload-enabled master and verify reinitialization on
    // the same RealClient instance accepts real offload RPC calls.
    testing::InProcMaster offload_master;
    struct ScopedMasterCleanup {
        std::shared_ptr<RealClient>& client;
        testing::InProcMaster& master;
        ~ScopedMasterCleanup() {
            if (client) (void)client->tearDownAll();
            master.Stop();
        }
    } master_cleanup{client, offload_master};
    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));
    ASSERT_EQ(
        client->setup_real("127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "",
                           offload_master.master_address(), nullptr, "",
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
    EXPECT_TRUE(RealClientShutdownTestPeer::HasOffloadVerifyPool(*client));
    backend.reset();
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*client));
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadVerifyPool(*client));

    // 3) Re-setup without SSD offload or KVCS preserves legacy host:50052
    // local_rpc_addr compatibility, and warm-restart ScanMeta on reinit_ssd
    // serves remote readers immediately once keys are published to Master.
    ASSERT_EQ(client->setup_real("127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024,
                                 16 * 1024 * 1024, "tcp", "",
                                 offload_master.master_address(), nullptr, "",
                                 /*enable_ssd_offload=*/false),
              0);
    EXPECT_EQ(client->local_rpc_addr, "127.0.0.1:50052");
    EXPECT_EQ(client->tearDownAll(), 0);
    EXPECT_TRUE(client->local_rpc_addr.empty());

    // 4) Warm restart on the populated reinit_ssd directory runs ScanMeta()
    // during FileStorage::Init() and opens admission so recovered keys are
    // immediately readable.
    ASSERT_EQ(
        client->setup_real("127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "",
                           offload_master.master_address(), nullptr, "",
                           /*enable_ssd_offload=*/true, reinit_ssd.string()),
        0);
    auto warm_resp =
        async_simple::coro::syncAwait(client->batch_get_offload_object(
            {tenant.MakeScopedKey("reinit-key")},
            {static_cast<int64_t>(payload.size())}));
    ASSERT_TRUE(warm_resp.has_value()) << warm_resp.error();
    EXPECT_TRUE(client->release_offload_buffer(warm_resp->batch_id));
    EXPECT_EQ(client->tearDownAll(), 0);
}

TEST_F(RealClientShutdownTest,
       LocalPinnedRestoreLeaseHoldsDrainAndStorageAcrossTeardown) {
    constexpr size_t kArenaBytes = 256 * 1024;
    std::vector<char> pinned_arena_storage(kArenaBytes + 4096, '\0');
    void* aligned_ptr = pinned_arena_storage.data();
    size_t space = pinned_arena_storage.size();
    ASSERT_NE(std::align(4096, kArenaBytes, aligned_ptr, space), nullptr);
    FileStorageShutdownTestPeer::SetPinnedRestoreArena(
        *client->file_storage_, aligned_ptr, kArenaBytes);
    const std::string local_addr =
        "127.0.0.1:" + std::to_string(client->offload_rpc_server_->port());
    RealClientShutdownTestPeer::SetLocalRpcAddr(*client, local_addr);

    auto backend = FileStorageShutdownTestPeer::Backend(*client->file_storage_);
    ASSERT_TRUE(backend->Init());
    const TenantId tenant(client->client_->tenant_id());
    const std::string payload = "local-pinned-restore-lease-payload";
    ASSERT_TRUE(backend->BatchOffload(
        {{tenant.MakeScopedKey("pinned-lease-key"),
          {{const_cast<char*>(payload.data()), payload.size()}}}},
        nullptr));

    std::vector<char> fake_device_dst(payload.size(), '\0');
    std::promise<void> release_copy;
    FakeDeviceTestState fake_state;
    fake_state.device_ptr = fake_device_dst.data();
    fake_state.release_copy = release_copy.get_future().share();
    ScopedFakeDeviceState fake_dev(&fake_state);

    std::weak_ptr<FileStorage> weak_storage = client->file_storage_;
    std::weak_ptr<Client> weak_client = client->client_;
    auto inflight_restore = std::async(std::launch::async, [&] {
        std::unordered_map<std::string, std::vector<Slice>> objects{
            {"pinned-lease-key",
             {{fake_device_dst.data(), fake_device_dst.size()}}}};
        return RealClientShutdownTestPeer::BatchGetIntoOffloadObject(
            *client, local_addr, objects);
    });

    if (fake_state.entered_copy.get_future().wait_for(5s) !=
        std::future_status::ready) {
        release_copy.set_value();
        inflight_restore.wait();
        FAIL() << "Pinned H2D copy did not enter FakeTestAcceleratorDevice";
    }

    auto closing =
        std::async(std::launch::async, [&] { return client->tearDownAll(); });

    // restore_offload_objects() has already returned its OffloadRestoreLease to
    // batch_get_into_offload_object_internal(), which is now paused inside
    // BatchGetOffloadObject -> Copy(). tearDownAll() must stay blocked in
    // offload_rpc_drain_.drain_for(), keeping FileStorage (and its pinned
    // restore arena) and Client alive until the H2D copy finishes.
    const auto drain_deadline = std::chrono::steady_clock::now() + 5s;
    while (RealClientShutdownTestPeer::Enter(*client)->ok() &&
           std::chrono::steady_clock::now() < drain_deadline) {
        std::this_thread::yield();
    }
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*client)->ok());
    const auto closing_status = closing.wait_for(50ms);
    const bool storage_expired_during_copy = weak_storage.expired();
    const bool client_expired_during_copy = weak_client.expired();

    // Late callers while draining must be rejected immediately.
    std::vector<char> late_dst(payload.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> late_objects{
        {"pinned-lease-key", {{late_dst.data(), late_dst.size()}}}};
    auto rejected = RealClientShutdownTestPeer::BatchGetIntoOffloadObject(
        *client, local_addr, late_objects);

    release_copy.set_value();
    auto restore_res = inflight_restore.get();
    EXPECT_EQ(closing.get(), 0);

    EXPECT_EQ(closing_status, std::future_status::timeout);
    EXPECT_FALSE(storage_expired_during_copy);
    EXPECT_FALSE(client_expired_during_copy);
    ASSERT_TRUE(restore_res.has_value()) << restore_res.error();
    EXPECT_EQ(
        std::memcmp(fake_device_dst.data(), payload.data(), payload.size()), 0);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(weak_storage.expired());
    EXPECT_TRUE(weak_client.expired());
}

TEST(RealClientOffloadSetupRollbackTest,
     SetupRollsBackCleanlyOnInvalidStorageConfigOrConstructorOrInitFailure) {
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "2097152");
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

    // 1) Pre-server Validate() failure (non-directory ssd_offload_path) AND
    // post-server FileStorage ctor failures (BucketBackendConfig::Validate()
    // std::invalid_argument + CreateStorageBackend std::runtime_error) all
    // clean up offload_rpc_server_, keep admission closed, clear
    // local_rpc_addr, and allow subsequent valid setup on the same RealClient.
    client_a = RealClient::create();
    const std::string host_a = "127.0.0.1";
    EXPECT_EQ(client_a->setup_real(
                  host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, regular_file_path.string()),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_a), nullptr);
    EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_a), nullptr);
    EXPECT_TRUE(RealClientShutdownTestPeer::LocalRpcAddr(*client_a).empty());
    EXPECT_EQ(client_a->tearDownAll(), 0);

    {
        ScopedTestEnvVar bad_keys_limit("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT",
                                        "0");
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
        ScopedTestEnvVar bad_quota_list(
            "MOONCAKE_OFFLOAD_BUCKET_MAX_TOTAL_SIZE_LIST", "not_a_number");
        EXPECT_EQ(
            client_a->setup_real(
                host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
            toInt(ErrorCode::INTERNAL_ERROR));
        EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_a),
                  nullptr);
        EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_a),
                  nullptr);
        EXPECT_TRUE(
            RealClientShutdownTestPeer::LocalRpcAddr(*client_a).empty());
        EXPECT_EQ(client_a->tearDownAll(), 0);
    }

    {
        ScopedTestEnvVar bad_direct_write(
            "MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", "unknown_mode");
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

    EXPECT_EQ(client_a->setup_real(
                  host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
              0);
    EXPECT_NE(RealClientShutdownTestPeer::OffloadServerPtr(*client_a), nullptr);
    EXPECT_NE(RealClientShutdownTestPeer::FileStoragePtr(*client_a), nullptr);
    EXPECT_FALSE(RealClientShutdownTestPeer::LocalRpcAddr(*client_a).empty());
    auto inflight = RealClientShutdownTestPeer::Enter(*client_a);
    EXPECT_TRUE(inflight->ok());
    inflight.reset();
    {
        // Populate two buckets: Bucket 1 has 1 key (so ScanMeta() batch 1
        // succeeds and publishes its replica to Master under
        // MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT=1), and Bucket 2 has 2
        // keys (so ScanMeta() batch 2 fails with KEYS_EXCEED_BUCKET_LIMIT
        // *after* on_ready_for_rpc() opened admission and batch 1 published).
        auto seeded_backend = FileStorageShutdownTestPeer::Backend(
            *RealClientShutdownTestPeer::FileStoragePtr(*client_a));
        const TenantId tenant("default");
        std::string p_b1 = "batch1-published-payload";
        std::string p0 = "seed-0";
        std::string p1 = "seed-1";
        ASSERT_TRUE(seeded_backend->BatchOffload(
            {{tenant.MakeScopedKey("scan-batch1-published"),
              {{p_b1.data(), p_b1.size()}}}},
            nullptr));
        ASSERT_TRUE(seeded_backend->BatchOffload(
            {{tenant.MakeScopedKey("scan-fail-k0"), {{p0.data(), p0.size()}}},
             {tenant.MakeScopedKey("scan-fail-k1"), {{p1.data(), p1.size()}}}},
            nullptr));
    }
    EXPECT_EQ(client_a->tearDownAll(), 0);

    {
        ScopedTestEnvVar small_scan_limit(
            "MOONCAKE_OFFLOAD_SCANMETA_ITERATOR_KEYS_LIMIT", "1");
        EXPECT_EQ(
            client_a->setup_real(
                host_a, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
            toInt(ErrorCode::KEYS_EXCEED_BUCKET_LIMIT));
        EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_a),
                  nullptr);
        EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_a),
                  nullptr);
        EXPECT_TRUE(
            RealClientShutdownTestPeer::LocalRpcAddr(*client_a).empty());
        EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*client_a)->ok());

        // Even BEFORE client_a->tearDownAll() (while client_a->client_ is still
        // alive and heartbeating), rollback must have unmounted LOCAL_DISK on
        // Master so batch 1's published replica no longer routes readers to
        // client_a's closed offload_rpc_server_ port.
        auto probe_reader = RealClient::create();
        std::vector<char> probe_buf(4096, '\0');
        bool probe_reg = false;
        struct ProbeCleanup {
            std::shared_ptr<RealClient>& r;
            bool& reg;
            std::vector<char>& buf;
            ~ProbeCleanup() {
                if (r) {
                    if (reg) (void)r->unregister_buffer(buf.data());
                    (void)r->tearDownAll();
                }
            }
        } probe_cleanup{probe_reader, probe_reg, probe_buf};
        ASSERT_EQ(
            probe_reader->setup_real(
                "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/false),
            0);
        ASSERT_EQ(
            probe_reader->register_buffer(probe_buf.data(), probe_buf.size()),
            0);
        probe_reg = true;
        EXPECT_EQ(probe_reader->isExist("scan-batch1-published"), 0);
        EXPECT_EQ(probe_reader->get_into("scan-batch1-published",
                                         probe_buf.data(), 24),
                  toInt(ErrorCode::OBJECT_NOT_FOUND));

        EXPECT_EQ(client_a->tearDownAll(), 0);
    }

    // 2) Failed FileStorage::Init() (UNABLE_OFFLOAD against a master with
    // offload disabled) drains/stops offload_rpc_server_, shuts down
    // FileStorage, keeps admission closed, and clears local_rpc_addr cleanly.
    ASSERT_TRUE(no_offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(false).build()));
    client_b = RealClient::create();
    const std::string host_b = "127.0.0.1";
    EXPECT_EQ(client_b->setup_real(
                  host_b, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", no_offload_master.master_address(), nullptr, "",
                  /*enable_ssd_offload=*/true, valid_ssd_dir.string()),
              toInt(ErrorCode::UNABLE_OFFLOAD));
    EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*client_b), nullptr);
    EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*client_b), nullptr);
    EXPECT_TRUE(RealClientShutdownTestPeer::LocalRpcAddr(*client_b).empty());
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*client_b)->ok());
    EXPECT_EQ(client_b->tearDownAll(), 0);
}

class BlockingScanMetaBackend final : public BucketStorageBackend {
   public:
    BlockingScanMetaBackend(const FileStorageConfig& config,
                            std::string live_key, std::string live_payload,
                            std::string slow_key, std::string slow_payload,
                            std::shared_future<void> release_scan,
                            std::shared_future<void> release_slow_read)
        : BucketStorageBackend(config, BucketBackendConfig{}),
          live_key_(std::move(live_key)),
          live_payload_(std::move(live_payload)),
          slow_key_(std::move(slow_key)),
          slow_payload_(std::move(slow_payload)),
          release_scan_(std::move(release_scan)),
          release_slow_read_(std::move(release_slow_read)) {}

    tl::expected<void, ErrorCode> Init() override {
        auto res = BucketStorageBackend::Init();
        if (!res) return res;
        if (!live_key_.empty()) {
            auto offload_res = BucketStorageBackend::BatchOffload(
                {{live_key_, {{live_payload_.data(), live_payload_.size()}}},
                 {slow_key_, {{slow_payload_.data(), slow_payload_.size()}}}},
                nullptr);
            if (!offload_res) return tl::unexpected(offload_res.error());
        }
        return {};
    }

    tl::expected<void, ErrorCode> ScanMeta(
        const std::function<ErrorCode(
            const std::vector<std::string>& keys,
            std::vector<StorageObjectMetadata>& metadatas)>&) override {
        if (on_scan_hook) on_scan_hook();
        std::call_once(scan_once_, [&] { scan_entered.set_value(); });
        release_scan_.wait();
        if (throw_on_scan.load(std::memory_order_acquire)) {
            throw std::runtime_error("simulated ScanMeta exception");
        }
        return scan_result;
    }

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batched_slices) override {
        if (batched_slices.find(slow_key_) != batched_slices.end()) {
            std::call_once(slow_once_, [&] { slow_read_entered.set_value(); });
            release_slow_read_.wait();
        }
        return BucketStorageBackend::BatchLoad(batched_slices);
    }

    std::promise<void> scan_entered;
    std::promise<void> slow_read_entered;
    std::function<void()> on_scan_hook;
    std::atomic<bool> throw_on_scan{false};
    tl::expected<void, ErrorCode> scan_result{
        tl::unexpected(ErrorCode::FILE_READ_FAIL)};

   private:
    std::string live_key_;
    std::string live_payload_;
    std::string slow_key_;
    std::string slow_payload_;
    std::shared_future<void> release_scan_;
    std::shared_future<void> release_slow_read_;
    std::once_flag scan_once_;
    std::once_flag slow_once_;
};

TEST(
    RealClientOffloadSetupRollbackTest,
    LiveScanMetaAdmitsRpcAndPostAdmissionFailureDrainsPastTickAndCatchesThrow) {
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "2097152");
    ScopedTestEnvVar read_threads("MOONCAKE_OFFLOAD_READ_IO_THREADS", "2");

    const auto base_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_live_scanmeta_" + std::to_string(::getpid()) + "_" +
         std::to_string(getFreeTcpPort()));
    const auto dir_case1 = base_dir / "case1";
    const auto dir_case2 = base_dir / "case2";
    std::filesystem::create_directories(dir_case1);
    std::filesystem::create_directories(dir_case2);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> c;
    std::promise<void> release_scan_p1;
    std::promise<void> release_slow_p1;
    bool scan_p1_released = false;
    bool slow_p1_released = false;
    std::future<tl::expected<void, ErrorCode>> init_future;
    std::future<tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
        slow_rpc_future;

    struct ScopedCleanup {
        std::promise<void>& scan_p;
        bool& scan_released;
        std::promise<void>& slow_p;
        bool& slow_released;
        std::future<tl::expected<void, ErrorCode>>& init_f;
        std::future<tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>&
            slow_f;
        std::shared_ptr<RealClient>& client;
        testing::InProcMaster& master;
        const std::filesystem::path& dir;
        ~ScopedCleanup() {
            if (!scan_released) {
                scan_released = true;
                scan_p.set_value();
            }
            if (!slow_released) {
                slow_released = true;
                slow_p.set_value();
            }
            if (slow_f.valid()) slow_f.wait();
            if (init_f.valid()) init_f.wait();
            if (client) (void)client->tearDownAll();
            master.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{release_scan_p1,
              scan_p1_released,
              release_slow_p1,
              slow_p1_released,
              init_future,
              slow_rpc_future,
              c,
              offload_master,
              base_dir};

    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));
    c = RealClient::create();
    ASSERT_EQ(c->setup_real("127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024,
                            16 * 1024 * 1024, "tcp", "",
                            offload_master.master_address(), nullptr, "",
                            /*enable_ssd_offload=*/false),
              0);

    // Case 1: Live ScanMeta window admits TCP offload RPCs, and post-admission
    // ScanMeta failure drains in-flight RPCs across multiple drain_for ticks
    // before stopping offload_rpc_server_ (preventing rpc_exec UAF).
    RealClientShutdownTestPeer::SetAdmitting(*c, false);
    c->offload_rpc_server_ =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    c->offload_rpc_server_
        ->register_handler<&RealClient::batch_get_offload_object>(c.get());
    c->offload_rpc_server_
        ->register_handler<&RealClient::release_offload_buffer>(c.get());
    c->offload_rpc_server_->async_start();
    ASSERT_FALSE(c->offload_rpc_server_->get_errc());
    const auto port1 = c->offload_rpc_server_->port();
    RealClientShutdownTestPeer::SetLocalRpcAddr(
        *c, "127.0.0.1:" + std::to_string(port1));

    FileStorageConfig cfg1 = FileStorageConfig::FromEnvironment();
    cfg1.storage_filepath = dir_case1.string();
    cfg1.local_buffer_size = 2 * 1024 * 1024;
    cfg1.client_buffer_gc_ttl_ms = 2000;
    c->file_storage_ =
        std::make_shared<FileStorage>(cfg1, c->client_, c->local_rpc_addr);

    const TenantId tenant(c->client_->tenant_id());
    const std::string live_key = tenant.MakeScopedKey("live-scan-key");
    const std::string live_payload = "readable-during-active-scanmeta";
    const std::string slow_key = tenant.MakeScopedKey("slow-scan-key");
    const std::string slow_payload = "drains-across-multiple-ticks";
    auto backend1 = std::make_shared<BlockingScanMetaBackend>(
        cfg1, live_key, live_payload, slow_key, slow_payload,
        release_scan_p1.get_future().share(),
        release_slow_p1.get_future().share());
    FileStorageShutdownTestPeer::SetBackend(*c->file_storage_, backend1);

    // Before FileStorage::Init() opens admission, TCP RPCs must be rejected.
    {
        coro_rpc::coro_rpc_client pre_client;
        ASSERT_FALSE(async_simple::coro::syncAwait(
            pre_client.connect("127.0.0.1", std::to_string(port1))));
        auto pre_rpc = async_simple::coro::syncAwait(
            pre_client.call<&RealClient::batch_get_offload_object>(
                std::vector<std::string>{live_key},
                std::vector<int64_t>{
                    static_cast<int64_t>(live_payload.size())}));
        ASSERT_TRUE(pre_rpc.has_value());
        EXPECT_FALSE(pre_rpc->has_value());
    }

    init_future = std::async(std::launch::async, [&] {
        return RealClientShutdownTestPeer::InitFileStorageForTest(*c, 40ms);
    });
    ASSERT_EQ(backend1->scan_entered.get_future().wait_for(5s),
              std::future_status::ready);

    // While ScanMeta() is actively blocked, a real TCP offload read must be
    // admitted and return the expected payload bytes.
    {
        coro_rpc::coro_rpc_client live_client;
        ASSERT_FALSE(async_simple::coro::syncAwait(
            live_client.connect("127.0.0.1", std::to_string(port1))));
        auto live_rpc = async_simple::coro::syncAwait(
            live_client.call<&RealClient::batch_get_offload_object>(
                std::vector<std::string>{live_key},
                std::vector<int64_t>{
                    static_cast<int64_t>(live_payload.size())}));
        ASSERT_TRUE(live_rpc.has_value());
        ASSERT_TRUE(live_rpc->has_value()) << live_rpc->error();
        ASSERT_EQ((*live_rpc)->pointers.size(), 1u);
        EXPECT_EQ(
            std::memcmp(reinterpret_cast<const void*>((*live_rpc)->pointers[0]),
                        live_payload.data(), live_payload.size()),
            0);
        auto rel = async_simple::coro::syncAwait(
            live_client.call<&RealClient::release_offload_buffer>(
                (*live_rpc)->batch_id));
        ASSERT_TRUE(rel.has_value());
        EXPECT_TRUE(rel.value());
    }
    EXPECT_EQ(init_future.wait_for(0ms), std::future_status::timeout);

    // Start an in-flight TCP read that blocks inside offload_read_pool_, then
    // fail ScanMeta() and verify rollback waits across multiple 40ms drain_for
    // ticks without destroying offload_rpc_server_ / rpc_exec prematurely.
    slow_rpc_future = std::async(
        std::launch::async,
        [&]() -> tl::expected<BatchGetOffloadObjectResponse, ErrorCode> {
            coro_rpc::coro_rpc_client slow_client;
            auto conn = async_simple::coro::syncAwait(
                slow_client.connect("127.0.0.1", std::to_string(port1)));
            if (conn) return tl::unexpected(ErrorCode::RPC_FAIL);
            auto rpc = async_simple::coro::syncAwait(
                slow_client.call<&RealClient::batch_get_offload_object>(
                    std::vector<std::string>{slow_key},
                    std::vector<int64_t>{
                        static_cast<int64_t>(slow_payload.size())}));
            if (!rpc.has_value()) return tl::unexpected(ErrorCode::RPC_FAIL);
            return *rpc;
        });
    ASSERT_EQ(backend1->slow_read_entered.get_future().wait_for(5s),
              std::future_status::ready);

    scan_p1_released = true;
    release_scan_p1.set_value();

    // Rollback must still be waiting after >3 drain_log_interval (40ms) ticks.
    EXPECT_EQ(init_future.wait_for(150ms), std::future_status::timeout);

    slow_p1_released = true;
    release_slow_p1.set_value();

    ASSERT_EQ(slow_rpc_future.wait_for(5s), std::future_status::ready);
    auto slow_res = slow_rpc_future.get();
    ASSERT_TRUE(slow_res.has_value()) << slow_res.error();
    ASSERT_EQ(slow_res->pointers.size(), 1u);

    // Even after the batch_get_offload_object handler has exited, rollback
    // must keep staging registered with TransferEngine until the remote reader
    // actually transfers the payload and releases slow_res->batch_id (while
    // rejecting any new read RPCs).
    EXPECT_EQ(init_future.wait_for(80ms), std::future_status::timeout);
    {
        auto remote_reader = RealClient::create();
        std::vector<char> te_dst(4096, '\0');
        bool te_reg = false;
        struct TeReaderCleanup {
            std::shared_ptr<RealClient>& r;
            bool& reg;
            std::vector<char>& buf;
            ~TeReaderCleanup() {
                if (r) {
                    if (reg) (void)r->unregister_buffer(buf.data());
                    (void)r->tearDownAll();
                }
            }
        } te_cleanup{remote_reader, te_reg, te_dst};

        ASSERT_EQ(
            remote_reader->setup_real(
                "127.0.0.1", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                "tcp", "", offload_master.master_address(), nullptr, "",
                /*enable_ssd_offload=*/false),
            0);
        ASSERT_EQ(remote_reader->register_buffer(te_dst.data(), te_dst.size()),
                  0);
        te_reg = true;

        std::unordered_map<std::string, std::vector<Slice>> dst_objects{
            {"slow-scan-key", {{te_dst.data(), slow_payload.size()}}}};
        auto te_read = remote_reader->client_->BatchGetOffloadObject(
            slow_res->transfer_engine_addr, {"slow-scan-key"},
            slow_res->pointers, dst_objects,
            OffloadBufferAccess::kTransferEngine);
        ASSERT_TRUE(te_read.has_value()) << te_read.error();
        EXPECT_EQ(std::memcmp(te_dst.data(), slow_payload.data(),
                              slow_payload.size()),
                  0);

        coro_rpc::coro_rpc_client release_client;
        ASSERT_FALSE(async_simple::coro::syncAwait(
            release_client.connect("127.0.0.1", std::to_string(port1))));
        auto rejected_new_read = async_simple::coro::syncAwait(
            release_client.call<&RealClient::batch_get_offload_object>(
                std::vector<std::string>{live_key},
                std::vector<int64_t>{
                    static_cast<int64_t>(live_payload.size())}));
        ASSERT_TRUE(rejected_new_read.has_value());
        EXPECT_FALSE(rejected_new_read->has_value());

        auto rel_slow = async_simple::coro::syncAwait(
            release_client.call<&RealClient::release_offload_buffer>(
                slow_res->batch_id));
        ASSERT_TRUE(rel_slow.has_value());
        EXPECT_TRUE(rel_slow.value());
    }

    ASSERT_EQ(init_future.wait_for(5s), std::future_status::ready);
    auto init_res1 = init_future.get();
    ASSERT_FALSE(init_res1.has_value());
    EXPECT_EQ(init_res1.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*c), nullptr);
    EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*c), nullptr);
    EXPECT_TRUE(RealClientShutdownTestPeer::LocalRpcAddr(*c).empty());
    EXPECT_FALSE(RealClientShutdownTestPeer::HasOffloadReadPool(*c));
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*c)->ok());
    backend1.reset();

    // Case 2: An exception thrown inside FileStorage::Init() after
    // on_ready_for_rpc() opened admission is caught, converted to
    // INTERNAL_ERROR, closes admission, and tears down offload_rpc_server_ and
    // FileStorage cleanly.
    std::promise<void> release_scan_p2;
    release_scan_p2.set_value();
    std::promise<void> release_slow_p2;
    release_slow_p2.set_value();

    c->offload_rpc_server_ =
        std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "127.0.0.1");
    c->offload_rpc_server_
        ->register_handler<&RealClient::batch_get_offload_object>(c.get());
    c->offload_rpc_server_->async_start();
    ASSERT_FALSE(c->offload_rpc_server_->get_errc());
    RealClientShutdownTestPeer::SetLocalRpcAddr(
        *c, "127.0.0.1:" + std::to_string(c->offload_rpc_server_->port()));

    FileStorageConfig cfg2 = FileStorageConfig::FromEnvironment();
    cfg2.storage_filepath = dir_case2.string();
    cfg2.local_buffer_size = 2 * 1024 * 1024;
    c->file_storage_ =
        std::make_shared<FileStorage>(cfg2, c->client_, c->local_rpc_addr);
    auto backend2 = std::make_shared<BlockingScanMetaBackend>(
        cfg2, "", "", "", "", release_scan_p2.get_future().share(),
        release_slow_p2.get_future().share());
    bool admission_open_in_scan = false;
    backend2->on_scan_hook = [&] {
        admission_open_in_scan = RealClientShutdownTestPeer::Enter(*c)->ok();
    };
    backend2->throw_on_scan.store(true, std::memory_order_release);
    FileStorageShutdownTestPeer::SetBackend(*c->file_storage_, backend2);

    auto init_res2 =
        RealClientShutdownTestPeer::InitFileStorageForTest(*c, 40ms);
    EXPECT_TRUE(admission_open_in_scan);
    ASSERT_FALSE(init_res2.has_value());
    EXPECT_EQ(init_res2.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(RealClientShutdownTestPeer::OffloadServerPtr(*c), nullptr);
    EXPECT_EQ(RealClientShutdownTestPeer::FileStoragePtr(*c), nullptr);
    EXPECT_TRUE(RealClientShutdownTestPeer::LocalRpcAddr(*c).empty());
    EXPECT_FALSE(RealClientShutdownTestPeer::Enter(*c)->ok());
}

TEST(RealClientOffloadSetupRollbackTest,
     RemoteOffloadRestoreHoldsDrainAcrossRpcTransferAndClientLifetime) {
    ScopedTestEnvVar local_buf("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                               "2097152");
    const auto ssd_dir =
        std::filesystem::temp_directory_path() /
        ("mooncake_remote_drain_" + std::to_string(::getpid()) + "_" +
         std::to_string(getFreeTcpPort()));
    std::filesystem::create_directories(ssd_dir);

    testing::InProcMaster offload_master;
    std::shared_ptr<RealClient> owner;
    std::shared_ptr<RealClient> reader;
    std::vector<char> dst_buf(8192, '\0');
    bool reader_reg = false;
    std::promise<void> release_owner_read;
    bool released = false;
    std::future<int64_t> remote_get;
    std::future<int> reader_teardown;

    struct Cleanup {
        std::promise<void>& rel_p;
        bool& rel_done;
        std::future<int64_t>& get_f;
        std::future<int>& td_f;
        std::shared_ptr<RealClient>& r;
        bool& reg;
        std::vector<char>& buf;
        std::shared_ptr<RealClient>& o;
        testing::InProcMaster& m;
        const std::filesystem::path& dir;
        ~Cleanup() {
            if (!rel_done) {
                rel_done = true;
                rel_p.set_value();
            }
            if (get_f.valid()) get_f.wait();
            if (td_f.valid()) td_f.wait();
            if (r) {
                if (reg) (void)r->unregister_buffer(buf.data());
                (void)r->tearDownAll();
            }
            if (o) (void)o->tearDownAll();
            m.Stop();
            std::error_code ec;
            std::filesystem::remove_all(dir, ec);
        }
    } cleanup{
        release_owner_read, released, remote_get, reader_teardown, reader,
        reader_reg,         dst_buf,  owner,      offload_master,  ssd_dir};

    const std::string key = "remote-drain-key";
    std::string payload(4096, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 37 + 11) % 251);
    }
    {
        FileStorageConfig seed_cfg = FileStorageConfig::FromEnvironment();
        seed_cfg.storage_filepath = ssd_dir.string();
        auto seed_backend = std::make_shared<BucketStorageBackend>(
            seed_cfg, BucketBackendConfig{});
        ASSERT_TRUE(seed_backend->Init());
        ASSERT_TRUE(
            seed_backend->BatchOffload({{TenantId::Default().MakeScopedKey(key),
                                         {{payload.data(), payload.size()}}}},
                                       nullptr));
    }

    ASSERT_TRUE(offload_master.Start(
        InProcMasterConfigBuilder().set_enable_offload(true).build()));
    owner = RealClient::create();
    const std::string owner_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(owner->setup_real(owner_host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                                16 * 1024 * 1024, "tcp", "",
                                offload_master.master_address(), nullptr, "",
                                /*enable_ssd_offload=*/true, ssd_dir.string()),
              0);

    reader = RealClient::create();
    const std::string reader_host =
        "127.0.0.1:" + std::to_string(getFreeTcpPort());
    ASSERT_EQ(reader->setup_real(reader_host, "P2PHANDSHAKE", 16 * 1024 * 1024,
                                 16 * 1024 * 1024, "tcp", "",
                                 offload_master.master_address(), nullptr, "",
                                 /*enable_ssd_offload=*/false),
              0);
    ASSERT_EQ(reader->register_buffer(dst_buf.data(), dst_buf.size()), 0);
    reader_reg = true;
    ASSERT_EQ(reader->isExist(key), 1);

    auto owner_storage = RealClientShutdownTestPeer::FileStoragePtr(*owner);
    ASSERT_NE(owner_storage, nullptr);

    // Stop owner's background heartbeat before swapping storage_backend_ with
    // GateFirstReadBackend so no background thread races SetBackend.
    FileStorageShutdownTestPeer::StopHeartbeat(*owner_storage);
    {
        auto old_backend = FileStorageShutdownTestPeer::Backend(*owner_storage);
        FileStorageShutdownTestPeer::SetBackend(*owner_storage, nullptr);
        old_backend.reset();
    }
    auto gated_backend = std::make_shared<GateFirstReadBackend>(
        owner_storage->config_, release_owner_read.get_future().share());
    ASSERT_TRUE(gated_backend->Init());
    FileStorageShutdownTestPeer::SetBackend(*owner_storage, gated_backend);

    std::memset(dst_buf.data(), 0, dst_buf.size());
    std::weak_ptr<Client> reader_core = reader->client_;
    ASSERT_FALSE(reader_core.expired());

    remote_get = std::async(std::launch::async, [&] {
        return reader->get_into(key, dst_buf.data(), payload.size());
    });
    ASSERT_EQ(gated_backend->first_entered.get_future().wait_for(5s),
              std::future_status::ready);

    // While reader is blocked inside restore_offload_objects (!local_batch),
    // tearDownAll() MUST remain blocked on offload_rpc_drain_ so segment memory
    // cannot be unmounted/freed while OffloadRestoreLease still holds Client.
    reader_teardown =
        std::async(std::launch::async, [&] { return reader->tearDownAll(); });
    EXPECT_EQ(reader_teardown.wait_for(120ms), std::future_status::timeout);
    EXPECT_FALSE(reader_core.expired());

    released = true;
    release_owner_read.set_value();

    ASSERT_EQ(remote_get.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(remote_get.get(), static_cast<int64_t>(payload.size()));
    EXPECT_EQ(std::memcmp(dst_buf.data(), payload.data(), payload.size()), 0);
    reader_reg = false;

    ASSERT_EQ(reader_teardown.wait_for(5s), std::future_status::ready);
    EXPECT_EQ(reader_teardown.get(), 0);
    EXPECT_TRUE(reader_core.expired());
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
