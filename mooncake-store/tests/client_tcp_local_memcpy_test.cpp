#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "allocator.h"
#include "client_service.h"
#include "gather_read.h"
#include "test_server_helpers.h"
#include "types.h"
#include "common/client_buffer_allocation.h"
#include "common/network.h"

namespace mooncake {
namespace testing {

enum class HandshakeMode { P2P, Metadata };

namespace {

class EnvGuard {
   public:
    explicit EnvGuard(const char* key) : key_(key) {
        if (const char* value = std::getenv(key_)) {
            old_value_ = value;
        }
    }

    ~EnvGuard() {
        if (old_value_.has_value()) {
            setenv(key_, old_value_->c_str(), 1);
        } else {
            unsetenv(key_);
        }
    }

   private:
    const char* key_;
    std::optional<std::string> old_value_;
};

class VLogGuard {
   public:
    explicit VLogGuard(int new_v) : old_v_(FLAGS_v) { FLAGS_v = new_v; }
    ~VLogGuard() { FLAGS_v = old_v_; }

   private:
    int old_v_;
};

class StrategyCaptureSink : public google::LogSink {
   public:
    void send(google::LogSeverity severity, const char* full_filename,
              const char* base_filename, int line, const struct ::tm* tm_time,
              const char* message, size_t message_len) override {
        (void)severity;
        (void)full_filename;
        (void)base_filename;
        (void)line;
        (void)tm_time;

        std::string msg(message, message_len);
        constexpr char kPrefix[] = "Using transfer strategy: ";
        size_t pos = msg.find(kPrefix);
        if (pos == std::string::npos) {
            return;
        }

        captured_strategy_ = msg.substr(pos + std::strlen(kPrefix));
        TrimInPlace(captured_strategy_);
    }

    const std::string& strategy() const { return captured_strategy_; }

   private:
    static void TrimInPlace(std::string& value) {
        auto begin = value.find_first_not_of(" \t\n\r");
        if (begin == std::string::npos) {
            value.clear();
            return;
        }
        auto end = value.find_last_not_of(" \t\n\r");
        value = value.substr(begin, end - begin + 1);
    }

    std::string captured_strategy_;
};

struct ClientRuntime {
    std::shared_ptr<Client> client;
    std::unique_ptr<SimpleAllocator> io_allocator;
    void* segment_ptr = nullptr;
    size_t segment_size = 0;
    std::string host_name;
};

struct PreparedObject {
    std::string key;
    std::string payload;
    QueryResult query_result;
    Replica::Descriptor replica;
};

Replica::Descriptor FindFirstCompleteMemoryReplica(const QueryResult& result) {
    for (const auto& replica : result.replicas) {
        if (replica.status == ReplicaStatus::COMPLETE &&
            replica.is_memory_replica()) {
            return replica;
        }
    }
    throw std::runtime_error("No complete memory replica found");
}

bool PutHotKeyHelper(LocalHotCache& cache, const std::string& key,
                     const Slice& slice) {
    if (key.empty() || slice.ptr == nullptr || slice.size == 0) {
        return false;
    }
    if (cache.TouchHotKey(key)) {
        return true;
    }

    HotMemBlock* block = cache.GetFreeBlock();
    if (block == nullptr) {
        return false;
    }
    if (slice.size > block->size) {
        block->key_.clear();
        cache.PutHotKey(block);
        return false;
    }

    std::memcpy(block->addr, slice.ptr, slice.size);
    block->size = slice.size;
    block->key_ = key;
    return cache.PutHotKey(block);
}

const char* HandshakeModeName(HandshakeMode mode) {
    switch (mode) {
        case HandshakeMode::P2P:
            return "P2P";
        case HandshakeMode::Metadata:
            return "Metadata";
    }
    return "Unknown";
}

}  // namespace

class TcpLocalMemcpyAutoEnableTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("TcpLocalMemcpyAutoEnableTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void SetUp() override {
        memcpy_guard_ = std::make_unique<EnvGuard>("MC_STORE_MEMCPY");
        vlog_guard_ = std::make_unique<VLogGuard>(1);
        unsetenv("MC_STORE_MEMCPY");

        InProcMasterConfig config;
        config.http_metadata_port = getFreeTcpPort();
        ASSERT_TRUE(master_.Start(config));
        master_address_ = master_.master_address();
        metadata_url_ = master_.metadata_url();
    }

    void TearDown() override {
        CleanupRuntime(remote_runtime_);
        CleanupRuntime(runtime_);
        master_.Stop();
    }

    ClientRuntime CreateRuntime(const std::string& host_name,
                                const std::string& metadata_conn) {
        ClientRuntime runtime;
        runtime.host_name = host_name;

        auto client_opt = Client::Create(host_name, metadata_conn, "tcp",
                                         std::nullopt, master_address_);
        EXPECT_TRUE(client_opt.has_value())
            << "Failed to create client for host " << host_name
            << ", metadata=" << metadata_conn;
        if (!client_opt.has_value()) {
            return runtime;
        }

        runtime.client = client_opt.value();
        runtime.io_allocator =
            std::make_unique<SimpleAllocator>(16 * 1024 * 1024);
        auto reg = runtime.client->RegisterLocalMemory(
            runtime.io_allocator->getBase(), 16 * 1024 * 1024, "cpu:0", false,
            false);
        EXPECT_TRUE(reg.has_value())
            << "RegisterLocalMemory failed: " << toString(reg.error());

        runtime.segment_size = 64 * 1024 * 1024;
        runtime.segment_ptr =
            allocate_buffer_allocator_memory(runtime.segment_size);
        EXPECT_NE(runtime.segment_ptr, nullptr);
        if (runtime.segment_ptr == nullptr) {
            return runtime;
        }

        auto mount = runtime.client->MountSegment(runtime.segment_ptr,
                                                  runtime.segment_size, "tcp");
        EXPECT_TRUE(mount.has_value())
            << "MountSegment failed: " << toString(mount.error());
        if (!mount.has_value()) {
            free_memory("", runtime.segment_ptr);
            runtime.segment_ptr = nullptr;
        }

        return runtime;
    }

    void CleanupRuntime(ClientRuntime& runtime) {
        if (runtime.client && runtime.segment_ptr) {
            auto unmount = runtime.client->UnmountSegment(runtime.segment_ptr,
                                                          runtime.segment_size);
            EXPECT_TRUE(unmount.has_value())
                << "UnmountSegment failed: " << toString(unmount.error());
        }

        runtime.client.reset();
        runtime.io_allocator.reset();

        if (runtime.segment_ptr) {
            free_memory("", runtime.segment_ptr);
            runtime.segment_ptr = nullptr;
        }
        runtime.segment_size = 0;
        runtime.host_name.clear();
    }

    PreparedObject PrepareLocalObject(const std::string& key,
                                      const std::string& payload) {
        return PrepareObjectOnRuntime(runtime_, key, payload);
    }

    PreparedObject PrepareObjectOnRuntime(ClientRuntime& runtime,
                                          const std::string& key,
                                          const std::string& payload) {
        void* write_buf = runtime.io_allocator->allocate(payload.size());
        EXPECT_NE(write_buf, nullptr);
        std::memcpy(write_buf, payload.data(), payload.size());

        std::vector<Slice> write_slices;
        write_slices.emplace_back(Slice{write_buf, payload.size()});

        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segment = runtime.host_name;

        auto put = runtime.client->Put(key, write_slices, config);
        runtime.io_allocator->deallocate(write_buf, payload.size());
        EXPECT_TRUE(put.has_value()) << "Put failed: " << toString(put.error());

        auto query = runtime.client->Query(key);
        EXPECT_TRUE(query.has_value())
            << "Query failed: " << toString(query.error());

        auto replica = FindFirstCompleteMemoryReplica(query.value());

        return PreparedObject{key, payload, std::move(query.value()), replica};
    }

    void LogReplicaDiagnostics(const std::string& label,
                               const Replica::Descriptor& replica) {
        const auto& endpoint = replica.get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_;
        LOG(INFO) << label << " replica endpoint=" << endpoint;
        LOG(INFO) << label << " client transport endpoint="
                  << runtime_.client->GetTransportEndpoint();
        LOG(INFO) << label << " is local replica="
                  << runtime_.client->IsReplicaOnLocalMemory(replica);
    }

    InProcMaster master_;
    std::string master_address_;
    std::string metadata_url_;
    ClientRuntime runtime_;
    ClientRuntime remote_runtime_;
    std::unique_ptr<EnvGuard> memcpy_guard_;
    std::unique_ptr<VLogGuard> vlog_guard_;
};

#ifdef MOONCAKE_TEST_TRACK_BATCH_GET
// Observe real TCP submissions and their lifetime without relying on timing
// or on the loopback link being slow enough to congest.
struct BatchGetTrace {
    std::unordered_map<BatchID, std::pair<SegmentID, size_t>> live;
    std::unordered_map<SegmentID, size_t> peak;
    size_t total_peak = 0;
    size_t submissions = 0;
};
thread_local BatchGetTrace* trace = nullptr;

extern "C" Status
__real__ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_9Transport15TransferRequestESaIS3_EE(
    TransferEngine*, BatchID, const std::vector<TransferRequest>&);
extern "C" Status
__wrap__ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_9Transport15TransferRequestESaIS3_EE(
    TransferEngine* engine, BatchID id,
    const std::vector<TransferRequest>& requests) {
    auto status =
        __real__ZN8mooncake14TransferEngine14submitTransferEmRKSt6vectorINS_9Transport15TransferRequestESaIS3_EE(
            engine, id, requests);
    if (trace && status.ok() && !requests.empty()) {
        const auto target = requests.front().target_id;
        auto& batch = trace->live[id];
        batch.first = target;
        for (const auto& request : requests) {
            EXPECT_EQ(request.target_id, target);
            batch.second += request.length;
        }
        size_t bytes = 0, total = 0;
        for (const auto& [_, entry] : trace->live) {
            if (entry.first == target) bytes += entry.second;
            total += entry.second;
        }
        auto& peak = trace->peak[target];
        peak = std::max(peak, bytes);
        trace->total_peak = std::max(trace->total_peak, total);
        ++trace->submissions;
    }
    return status;
}

extern "C" Status __real__ZN8mooncake14TransferEngine11freeBatchIDEm(
    TransferEngine*, BatchID);
extern "C" Status __wrap__ZN8mooncake14TransferEngine11freeBatchIDEm(
    TransferEngine* engine, BatchID id) {
    if (trace) trace->live.erase(id);
    return __real__ZN8mooncake14TransferEngine11freeBatchIDEm(engine, id);
}

class BatchGetWindowTest : public TcpLocalMemcpyAutoEnableTest {
   protected:
    void StartClients(const char* limit) {
        const char* variable = "MC_STORE_BATCH_GET_INFLIGHT_BYTES";
        EnvGuard guard(variable);
        setenv(variable, limit, 1);
        setenv("MC_STORE_MEMCPY", "0", 1);
        for (auto* runtime : {&runtime_, &remote_runtime_}) {
            *runtime =
                CreateRuntime("127.0.0.1:" + std::to_string(getFreeTcpPort()),
                              "P2PHANDSHAKE");
            ASSERT_TRUE(runtime->client);
        }
    }

    void CheckReads(const char* limit, const std::vector<size_t>& sizes,
                    size_t targets, size_t peak, size_t batches) {
        ASSERT_NO_FATAL_FAILURE(StartClients(limit));
        std::vector<std::string> keys;
        std::vector<QueryResult> queries;
        std::vector<std::string> buffers(sizes.size());
        std::unordered_map<std::string, std::vector<Slice>> slices;
        for (size_t i = 0; i < sizes.size(); ++i) {
            keys.push_back("window-" + std::to_string(i));
            auto& owner = i % targets == 0 ? remote_runtime_ : runtime_;
            auto object = PrepareObjectOnRuntime(
                owner, keys.back(), std::string(sizes[i], 'A' + i % 26));
            queries.push_back(std::move(object.query_result));
            auto& dst = buffers[i];
            dst.resize(sizes[i]);
            slices[keys.back()] = {{dst.data(), 1},
                                   {dst.data() + 1, dst.size() - 1}};
        }
        for (bool grouped : {false, true}) {
            SCOPED_TRACE(grouped);
            for (auto& dst : buffers) std::fill(dst.begin(), dst.end(), 0);
            BatchGetTrace reads;
            trace = &reads;
            auto results =
                runtime_.client->BatchGet(keys, queries, slices, grouped);
            trace = nullptr;
            ASSERT_EQ(results.size(), keys.size());
            for (size_t i = 0; i < sizes.size(); ++i) {
                EXPECT_TRUE(results[i]);
                EXPECT_EQ(buffers[i], std::string(sizes[i], 'A' + i % 26));
            }
            EXPECT_TRUE(reads.live.empty());
            EXPECT_EQ(reads.peak.size(), targets);
            for (const auto& [_, bytes] : reads.peak) EXPECT_EQ(bytes, peak);
            EXPECT_EQ(reads.total_peak, peak * targets);
            EXPECT_EQ(reads.submissions, grouped ? batches : sizes.size());
        }
    }
};

TEST_F(BatchGetWindowTest, SingleTargetExactBoundary) {
    CheckReads("1024", std::vector<size_t>(32, 256), 1, 1024, 8);
}

TEST_F(BatchGetWindowTest, IndependentTargetsOverlap) {
    CheckReads("16", {8, 8, 8, 8, 8, 8}, 2, 16, 4);
}

TEST_F(BatchGetWindowTest, OversizedKeyRunsAlone) {
    CheckReads("16", {10, 7, 20, 9}, 1, 20, 4);
}

TEST_F(BatchGetWindowTest, ZeroDisablesLimit) {
    CheckReads("0", {10, 7, 20, 9}, 1, 46, 1);
}

TEST_F(BatchGetWindowTest, ReadViaWriteStrictUsesGroupedWindows) {
    EnvGuard protocol("MC_STORE_OWNER_PUSH_PROTOCOL");
    EnvGuard write("MC_STORE_READ_VIA_WRITE");
    EnvGuard strict("MC_STORE_READ_VIA_WRITE_STRICT");
    setenv("MC_STORE_OWNER_PUSH_PROTOCOL", "tcp", 1);
    setenv("MC_STORE_READ_VIA_WRITE", "1", 1);
    setenv("MC_STORE_READ_VIA_WRITE_STRICT", "1", 1);
    struct ScopedGatherConfigReset {
        ScopedGatherConfigReset() { store::ResetGatherReadConfigForTest(); }
        ~ScopedGatherConfigReset() { store::ResetGatherReadConfigForTest(); }
    } reset;

    for (const char* limit : {"512", "0"}) {
        SCOPED_TRACE(limit);
        ASSERT_NO_FATAL_FAILURE(StartClients(limit));
        std::vector<std::string> keys;
        std::vector<QueryResult> queries;
        std::unordered_map<std::string, std::vector<Slice>> slices;
        std::vector<std::string> head(4, std::string(128, 0)), tail = head;
        std::vector<std::string> expected;
        for (size_t i = 0; i < head.size(); ++i) {
            keys.push_back(std::string(limit) + "-" + std::to_string(i));
            expected.push_back(std::string(128, 'A' + i) +
                               std::string(128, 'a' + i));
            auto object = PrepareObjectOnRuntime(remote_runtime_, keys.back(),
                                                 expected.back());
            queries.push_back(std::move(object.query_result));
            // Strict per-key owner push cannot encode disjoint destinations.
            ASSERT_NE(head[i].data() + head[i].size(), tail[i].data());
            slices[keys.back()] = {{head[i].data(), head[i].size()},
                                   {tail[i].data(), tail[i].size()}};
        }
        BatchGetTrace reads;
        trace = &reads;
        auto results = runtime_.client->BatchGet(keys, queries, slices,
                                                 /*group_by_target=*/false);
        trace = nullptr;
        ASSERT_EQ(results.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_TRUE(results[i].has_value());
            EXPECT_EQ(head[i] + tail[i], expected[i]);
        }
        EXPECT_EQ(reads.submissions, 0u);
        EXPECT_TRUE(reads.live.empty());
        CleanupRuntime(remote_runtime_);
        CleanupRuntime(runtime_);
    }
}

TEST_F(BatchGetWindowTest, FailedWaitStopsOnlyThatEndpoint) {
    ASSERT_NO_FATAL_FAILURE(StartClients("8"));
    auto remote = PrepareObjectOnRuntime(remote_runtime_, "remote", "abcdefgh");
    auto local = PrepareLocalObject("local", "ijklmnop");
    auto stale = remote.replica;
    // Real TCP rejects an address outside the peer's registered memory.
    char unregistered[8] = {};
    stale.get_memory_descriptor().buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(unregistered);
    const std::vector<std::string> keys{"first",  "missing", "stale",
                                        "queued", "other",   "later"};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::minutes(1);
    std::vector<QueryResult> queries;
    for (const auto& replica : {remote.replica, remote.replica, stale,
                                remote.replica, local.replica, local.replica}) {
        queries.emplace_back(std::vector{replica}, deadline);
    }
    for (bool grouped : {false, true}) {
        SCOPED_TRACE(grouped);
        std::vector<std::string> outputs(keys.size(), std::string(8, 0));
        std::unordered_map<std::string, std::vector<Slice>> slices;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (i != 1) slices[keys[i]] = {{outputs[i].data(), 8}};
        }
        auto results =
            runtime_.client->BatchGet(keys, queries, slices, grouped);
        ASSERT_EQ(results.size(), keys.size());
        EXPECT_TRUE(results[0]);
        EXPECT_EQ(outputs[0], remote.payload);
        ASSERT_FALSE(results[1]);
        EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
        for (size_t i : {2, 3}) {
            ASSERT_FALSE(results[i]);
            EXPECT_EQ(results[i].error(), ErrorCode::TRANSFER_FAIL);
            EXPECT_EQ(outputs[i], std::string(8, 0));
        }
        for (size_t i : {4, 5}) {
            EXPECT_TRUE(results[i]);
            EXPECT_EQ(outputs[i], local.payload);
        }
    }
}
#endif

TEST_F(TcpLocalMemcpyAutoEnableTest, P2PLocalReplicaUsesLocalMemcpy) {
    runtime_ = CreateRuntime("localhost", "P2PHANDSHAKE");
    ASSERT_TRUE(runtime_.client != nullptr);

    auto prepared =
        PrepareLocalObject("p2p_local_memcpy_key", "hello-local-memcpy");
    LogReplicaDiagnostics("[P2P]", prepared.replica);

    StrategyCaptureSink sink;
    google::AddLogSink(&sink);

    std::vector<char> out(prepared.payload.size(), '\0');
    std::vector<Slice> read_slices;
    read_slices.emplace_back(Slice{out.data(), out.size()});

    auto get =
        runtime_.client->Get(prepared.key, prepared.query_result, read_slices);

    google::RemoveLogSink(&sink);

    ASSERT_TRUE(get.has_value()) << "Get failed: " << toString(get.error());
    ASSERT_EQ(std::memcmp(out.data(), prepared.payload.data(), out.size()), 0);
    ASSERT_TRUE(runtime_.client->IsReplicaOnLocalMemory(prepared.replica));

    const auto& replica_endpoint = prepared.replica.get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
    EXPECT_EQ(replica_endpoint, runtime_.client->GetTransportEndpoint());
    EXPECT_EQ(sink.strategy(), "LOCAL_MEMCPY");
}

TEST_F(TcpLocalMemcpyAutoEnableTest, MetadataLocalReplicaUsesLocalMemcpy) {
    runtime_ = CreateRuntime("localhost", metadata_url_);
    ASSERT_TRUE(runtime_.client != nullptr);

    auto prepared =
        PrepareLocalObject("metadata_local_memcpy_key", "hello-local-memcpy");
    LogReplicaDiagnostics("[METADATA]", prepared.replica);

    const auto& replica_endpoint = prepared.replica.get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
    const auto client_endpoint = runtime_.client->GetTransportEndpoint();
    const bool is_local =
        runtime_.client->IsReplicaOnLocalMemory(prepared.replica);

    StrategyCaptureSink sink;
    google::AddLogSink(&sink);

    std::vector<char> out(prepared.payload.size(), '\0');
    std::vector<Slice> read_slices;
    read_slices.emplace_back(Slice{out.data(), out.size()});

    auto get =
        runtime_.client->Get(prepared.key, prepared.query_result, read_slices);

    google::RemoveLogSink(&sink);

    ASSERT_TRUE(get.has_value()) << "Get failed: " << toString(get.error());
    ASSERT_EQ(std::memcmp(out.data(), prepared.payload.data(), out.size()), 0);
    ASSERT_TRUE(is_local);
    EXPECT_NE(replica_endpoint, client_endpoint);
    EXPECT_EQ(sink.strategy(), "LOCAL_MEMCPY");
}

TEST_F(TcpLocalMemcpyAutoEnableTest,
       P2PRemoteReplicaOnSameTcpHostUsesTransferEngine) {
    remote_runtime_ = CreateRuntime("127.0.0.1:18001", "P2PHANDSHAKE");
    runtime_ = CreateRuntime("127.0.0.1:18002", "P2PHANDSHAKE");
    ASSERT_TRUE(remote_runtime_.client != nullptr);
    ASSERT_TRUE(runtime_.client != nullptr);

    auto prepared = PrepareObjectOnRuntime(
        remote_runtime_, "p2p_remote_same_host_key", "hello-remote-transfer");
    LogReplicaDiagnostics("[P2P_REMOTE]", prepared.replica);

    const auto& replica_endpoint = prepared.replica.get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
    const auto client_endpoint = runtime_.client->GetTransportEndpoint();
    ASSERT_NE(replica_endpoint, client_endpoint);
    ASSERT_FALSE(runtime_.client->IsReplicaOnLocalMemory(prepared.replica));

    StrategyCaptureSink sink;
    google::AddLogSink(&sink);

    std::vector<char> out(prepared.payload.size(), '\0');
    std::vector<Slice> read_slices;
    read_slices.emplace_back(Slice{out.data(), out.size()});

    auto get =
        runtime_.client->Get(prepared.key, prepared.query_result, read_slices);

    google::RemoveLogSink(&sink);

    ASSERT_TRUE(get.has_value()) << "Get failed: " << toString(get.error());
    ASSERT_EQ(std::memcmp(out.data(), prepared.payload.data(), out.size()), 0);
    EXPECT_EQ(sink.strategy(), "TRANSFER_ENGINE");
}

TEST_F(TcpLocalMemcpyAutoEnableTest,
       MetadataRemoteReplicaOnSameTcpHostUsesTransferEngine) {
    remote_runtime_ = CreateRuntime("metadata-host-a", metadata_url_);
    runtime_ = CreateRuntime("metadata-host-b", metadata_url_);
    ASSERT_TRUE(remote_runtime_.client != nullptr);
    ASSERT_TRUE(runtime_.client != nullptr);

    auto prepared =
        PrepareObjectOnRuntime(remote_runtime_, "metadata_remote_same_host_key",
                               "hello-metadata-remote-transfer");
    LogReplicaDiagnostics("[METADATA_REMOTE]", prepared.replica);

    const auto& replica_endpoint = prepared.replica.get_memory_descriptor()
                                       .buffer_descriptor.transport_endpoint_;
    const auto client_endpoint = runtime_.client->GetTransportEndpoint();
    ASSERT_EQ(replica_endpoint, remote_runtime_.host_name);
    ASSERT_NE(replica_endpoint, runtime_.host_name);
    ASSERT_NE(replica_endpoint, client_endpoint);
    ASSERT_FALSE(runtime_.client->IsReplicaOnLocalMemory(prepared.replica));

    StrategyCaptureSink sink;
    google::AddLogSink(&sink);

    std::vector<char> out(prepared.payload.size(), '\0');
    std::vector<Slice> read_slices;
    read_slices.emplace_back(Slice{out.data(), out.size()});

    auto get =
        runtime_.client->Get(prepared.key, prepared.query_result, read_slices);

    google::RemoveLogSink(&sink);

    ASSERT_TRUE(get.has_value()) << "Get failed: " << toString(get.error());
    ASSERT_EQ(std::memcmp(out.data(), prepared.payload.data(), out.size()), 0);
    EXPECT_EQ(sink.strategy(), "TRANSFER_ENGINE");
}

class HotCacheRedirectStrategyTest
    : public TcpLocalMemcpyAutoEnableTest,
      public ::testing::WithParamInterface<HandshakeMode> {};

TEST_P(HotCacheRedirectStrategyTest, CacheHitUsesLocalMemcpy) {
    EnvGuard cache_size_guard("MC_STORE_LOCAL_HOT_CACHE_SIZE");
    setenv("MC_STORE_LOCAL_HOT_CACHE_SIZE", "33554432", 1);  // 32MB

    const HandshakeMode mode = GetParam();
    const bool is_p2p = mode == HandshakeMode::P2P;
    const std::string metadata_conn = is_p2p ? "P2PHANDSHAKE" : metadata_url_;
    const std::string host_name =
        is_p2p ? "localhost" : "metadata-hot-cache-host";

    runtime_ = CreateRuntime(host_name, metadata_conn);
    ASSERT_TRUE(runtime_.client != nullptr) << HandshakeModeName(mode);
    ASSERT_TRUE(runtime_.client->IsHotCacheEnabled())
        << HandshakeModeName(mode);

    const std::string key = is_p2p ? "p2p_hot_cache_redirect_key"
                                   : "metadata_hot_cache_redirect_key";
    const std::string payload =
        is_p2p ? "p2p-hot-cache-data" : "metadata-hot-cache-data";

    Slice cache_slice{const_cast<char*>(payload.data()), payload.size()};
    ASSERT_TRUE(
        PutHotKeyHelper(*runtime_.client->GetHotCache(), key, cache_slice));
    ASSERT_TRUE(runtime_.client->GetHotCache()->HasHotKey(key));

    Replica::Descriptor replica;
    replica.id = is_p2p ? 1 : 2;
    replica.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor mem_desc;
    mem_desc.buffer_descriptor.transport_endpoint_ = "remote:9999";
    mem_desc.buffer_descriptor.buffer_address_ = 0;
    mem_desc.buffer_descriptor.size_ = payload.size();
    replica.descriptor_variant = mem_desc;

    ASSERT_FALSE(runtime_.client->IsReplicaOnLocalMemory(replica))
        << HandshakeModeName(mode);

    std::vector<Replica::Descriptor> replicas;
    replicas.emplace_back(replica);
    QueryResult query_result(
        std::move(replicas),
        std::chrono::steady_clock::now() + std::chrono::seconds(60));

    StrategyCaptureSink sink;
    google::AddLogSink(&sink);

    std::vector<char> out(payload.size(), '\0');
    std::vector<Slice> read_slices;
    read_slices.emplace_back(Slice{out.data(), out.size()});

    auto get = runtime_.client->Get(key, query_result, read_slices);

    google::RemoveLogSink(&sink);

    ASSERT_TRUE(get.has_value()) << "Get failed: " << toString(get.error());
    ASSERT_EQ(std::memcmp(out.data(), payload.data(), out.size()), 0);
    EXPECT_EQ(sink.strategy(), "LOCAL_MEMCPY");
}

INSTANTIATE_TEST_SUITE_P(
    AllModes, HotCacheRedirectStrategyTest,
    ::testing::Values(HandshakeMode::P2P, HandshakeMode::Metadata),
    [](const ::testing::TestParamInfo<HandshakeMode>& info) {
        switch (info.param) {
            case HandshakeMode::P2P:
                return "P2P";
            case HandshakeMode::Metadata:
                return "Metadata";
        }
        return "Unknown";
    });

}  // namespace testing
}  // namespace mooncake
