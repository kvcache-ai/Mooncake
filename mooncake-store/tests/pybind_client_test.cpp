#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <future>
#include <fcntl.h>
#include <future>
#include <algorithm>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unistd.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#ifdef MOONCAKE_TEST_CUDA_H2D
#include <cuda_runtime_api.h>
#endif

#ifdef MOONCAKE_TEST_XPU_H2D
#include <sycl/sycl.hpp>
#endif

#include "config.h"
#include "master_metric_manager.h"
#include "real_client.h"
#include "nof/dma_buffer_allocator.h"
#include "nof/nvmeof_initiator.h"
#include "tenant_id.h"
#include "test_server_helpers.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
DEFINE_string(device_name, "", "Device name to use, valid if protocol=rdma");

namespace mooncake {
namespace testing {

// Helper class to temporarily mute glog output by setting log level to FATAL
class GLogMuter {
   public:
    GLogMuter() : original_log_level_(FLAGS_minloglevel) {
        FLAGS_minloglevel = google::GLOG_FATAL;
    }

    ~GLogMuter() { FLAGS_minloglevel = original_log_level_; }

   private:
    int original_log_level_;
};

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value = nullptr) : name_(name) {
        if (const char* previous = getenv(name)) previous_ = previous;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (previous_) {
            setenv(name_.c_str(), previous_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_;
};

class ScopedMaxMrSize {
   public:
    explicit ScopedMaxMrSize(size_t max_mr_size)
        : old_max_mr_size_(globalConfig().max_mr_size) {
        globalConfig().max_mr_size = max_mr_size;
    }

    ~ScopedMaxMrSize() { globalConfig().max_mr_size = old_max_mr_size_; }

   private:
    size_t old_max_mr_size_;
};

TEST(TransportRegistrationLimitTest, ClassifiesProtocols) {
    constexpr size_t kMaxMrSize = 64 * 1024 * 1024;
    ScopedMaxMrSize limit(kMaxMrSize);

    EXPECT_EQ(GetTransportRegistrationLimit("rdma"), std::nullopt);
    EXPECT_EQ(GetTransportRegistrationLimit("tcp"), std::nullopt);
    EXPECT_EQ(GetTransportRegistrationLimit("ub"), std::nullopt);
    EXPECT_EQ(GetTransportRegistrationLimit("efa"), kMaxMrSize);
    EXPECT_EQ(GetTransportRegistrationLimit("cxi"), kMaxMrSize);
}

class RealClientTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("RealClientTest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    void SetUp() override {
        // Override flags from environment variables if present
        if (getenv("PROTOCOL")) FLAGS_protocol = getenv("PROTOCOL");
        if (getenv("DEVICE_NAME")) FLAGS_device_name = getenv("DEVICE_NAME");

        LOG(INFO) << "Protocol: " << FLAGS_protocol
                  << ", Device name: " << FLAGS_device_name
                  << ", Metadata: P2PHANDSHAKE";

        py_client_ = RealClient::create();
    }

    void TearDown() override {
        if (py_client_) {
            py_client_->tearDownAll();
            if (!ssd_path_.empty()) py_client_.reset();
        }

        master_.Stop();
        if (!ssd_path_.empty()) std::filesystem::remove_all(ssd_path_);
    }

    std::shared_ptr<RealClient> py_client_;

    // In-proc master for tests
    mooncake::testing::InProcMaster master_;
    std::string master_address_;
    std::string ssd_path_;

    void StartMasterAndSetupClient() {
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
            << "Failed to start in-proc master";
        master_address_ = master_.master_address();

        const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                             ? FLAGS_device_name
                                             : std::string("");
        ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                         16 * 1024 * 1024, 16 * 1024 * 1024,
                                         FLAGS_protocol, rdma_devices,
                                         master_address_),
                  0);
    }

    ConfigDict MakeConfigDict(const std::string& local_hostname,
                              const std::string& global_segment_size,
                              const std::string& local_buffer_size) const {
        const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                             ? FLAGS_device_name
                                             : std::string("");
        ConfigDict config;
        config[CONFIG_KEY_LOCAL_HOSTNAME] = local_hostname;
        config[CONFIG_KEY_METADATA_SERVER] = "P2PHANDSHAKE";
        config[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = global_segment_size;
        config[CONFIG_KEY_LOCAL_BUFFER_SIZE] = local_buffer_size;
        config[CONFIG_KEY_PROTOCOL] = FLAGS_protocol;
        config[CONFIG_KEY_RDMA_DEVICES] = rdma_devices;
        config[CONFIG_KEY_MASTER_SERVER_ADDR] = master_address_;
        return config;
    }

    std::string CreateTempSegmentFile(size_t size) {
        std::string path = "/tmp/mooncake_real_client_segment_XXXXXX";
        int fd = mkstemp(path.data());
        EXPECT_GE(fd, 0) << "Failed to create temp segment file";
        if (fd < 0) {
            return "";
        }
        EXPECT_EQ(ftruncate(fd, size), 0)
            << "Failed to resize temp segment file";
        close(fd);
        return path;
    }
};

TEST_F(RealClientTest, BatchGetIntoUsesSelectedLocalDiskEndpoint) {
    StartMasterAndSetupClient();

    constexpr size_t object_size = 16;
    auto make_local_disk = [object_size](const std::string& endpoint,
                                         ReplicaStatus status) {
        Replica::Descriptor replica;
        LocalDiskDescriptor descriptor;
        descriptor.client_id = generate_uuid();
        descriptor.object_size = object_size;
        descriptor.transport_endpoint = endpoint;
        replica.descriptor_variant = std::move(descriptor);
        replica.status = status;
        return replica;
    };

    struct TestCase {
        std::string name;
        std::vector<Replica::Descriptor> replicas;
        std::string expected_endpoint;
    };
    std::vector<TestCase> test_cases;
    // SelectBestReplica currently chooses the last COMPLETE LOCAL_DISK
    // descriptor. Both list orders make a first-vs-last mismatch observable.
    test_cases.push_back(
        {.name = "a_then_b",
         .replicas = {make_local_disk("endpoint-a", ReplicaStatus::COMPLETE),
                      make_local_disk("endpoint-b", ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-b"});
    test_cases.push_back(
        {.name = "b_then_a",
         .replicas = {make_local_disk("endpoint-b", ReplicaStatus::COMPLETE),
                      make_local_disk("endpoint-a", ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-a"});
    test_cases.push_back(
        {.name = "not_ready_then_complete",
         .replicas = {make_local_disk("endpoint-not-ready",
                                      ReplicaStatus::PROCESSING),
                      make_local_disk("endpoint-complete",
                                      ReplicaStatus::COMPLETE)},
         .expected_endpoint = "endpoint-complete"});

    for (auto& test_case : test_cases) {
        SCOPED_TRACE(test_case.name);
        std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
        query_results.emplace_back(QueryResult(
            std::move(test_case.replicas),
            std::chrono::steady_clock::now() + std::chrono::minutes(1)));

        std::vector<char> destination(object_size);
        std::string visited_endpoint;
        // Stop at the offload RPC boundary after recording its destination.
        // The injected error also prevents checksum verification of the
        // intentionally untouched destination buffer.
        auto local_disk_reader = [&visited_endpoint](
                                     const std::string& endpoint,
                                     RealClient::LocalDiskOffloadObjects&)
            -> tl::expected<void, ErrorCode> {
            visited_endpoint = endpoint;
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        };

        std::vector<tl::expected<int64_t, ErrorCode>> results;
        {
            GLogMuter muter;
            results = py_client_->batch_get_into_internal(
                {"endpoint-selection-key"}, {destination.data()},
                {destination.size()}, query_results, local_disk_reader);
        }

        EXPECT_EQ(visited_endpoint, test_case.expected_endpoint);
        ASSERT_EQ(results.size(), 1);
        ASSERT_FALSE(results[0].has_value());
        EXPECT_EQ(results[0].error(), ErrorCode::RPC_FAIL);
    }
}

TEST_F(RealClientTest, BatchGetIntoRechecksLocalDiskLeasePerKeyBeforeFanOut) {
    StartMasterAndSetupClient();

    constexpr size_t kObjectSize = 16;
    auto make_query = [](std::chrono::steady_clock::time_point lease_timeout) {
        LocalDiskDescriptor descriptor;
        descriptor.client_id = generate_uuid();
        descriptor.object_size = kObjectSize;
        descriptor.transport_endpoint = "local-disk-endpoint";
        Replica::Descriptor replica;
        replica.descriptor_variant = std::move(descriptor);
        replica.status = ReplicaStatus::COMPLETE;
        return QueryResult({std::move(replica)}, lease_timeout);
    };

    std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
    query_results.emplace_back(
        make_query(std::chrono::steady_clock::now() - std::chrono::seconds(1)));
    query_results.emplace_back(
        make_query(std::chrono::steady_clock::now() + std::chrono::minutes(1)));
    query_results.emplace_back(
        make_query(std::chrono::steady_clock::now() - std::chrono::seconds(1)));

    const std::vector<std::string> keys = {"expired", "live", "expired"};
    std::vector<std::vector<char>> destinations(
        keys.size(), std::vector<char>(kObjectSize, '\0'));
    size_t read_call_count = 0;
    auto local_disk_reader = [&read_call_count](
                                 const std::string&,
                                 RealClient::LocalDiskOffloadObjects& objects)
        -> tl::expected<void, ErrorCode> {
        ++read_call_count;
        for (auto& [key, slices] : objects) {
            for (auto& slice : slices) {
                std::memset(slice.ptr, key.front(), slice.size);
            }
        }
        return {};
    };

    auto results = py_client_->batch_get_into_internal(
        keys,
        {destinations[0].data(), destinations[1].data(),
         destinations[2].data()},
        {kObjectSize, kObjectSize, kObjectSize}, query_results,
        local_disk_reader);

    EXPECT_EQ(read_call_count, 1u);
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::LEASE_EXPIRED);
    ASSERT_TRUE(results[1].has_value());
    EXPECT_EQ(*results[1], static_cast<int64_t>(kObjectSize));
    ASSERT_FALSE(results[2].has_value());
    EXPECT_EQ(results[2].error(), ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(std::string(destinations[1].begin(), destinations[1].end()),
              std::string(kObjectSize, 'l'));
    // The duplicate must not inherit a successful result or bytes from its
    // expired primary.
    EXPECT_EQ(destinations[2], std::vector<char>(kObjectSize, '\0'));
}

TEST_F(RealClientTest, LocalDiskBufferReadsRejectExpiredMasterLeaseAfterIo) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_expired_lease_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;

    // A zero TTL makes every QueryResult expire at its query-start timestamp.
    // No sleep or transfer-size timing assumption is needed to exercise the
    // post-I/O check deterministically.
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(0)
                                  .set_eviction_high_watermark_ratio(1.0)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17813";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);

    constexpr size_t kSize = 256;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "local_disk_expired_master_lease";
    ASSERT_EQ(py_client_->put(key, source), 0);

    bool disk_ready = false;
    const auto offload_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < offload_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            disk_ready |= replica.is_local_disk_replica() &&
                          replica.status == ReplicaStatus::COMPLETE;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);

    bool disk_only = false;
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < clear_deadline && !disk_only) {
        const auto replicas = py_client_->get_replica_desc(key);
        disk_only =
            replicas.size() == 1 && replicas.front().is_local_disk_replica();
        if (!disk_only) {
            py_client_->batch_replica_clear({key}, owner);
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_TRUE(disk_only);

    // get_buffer: successful SSD I/O must still produce the existing nullptr
    // failure result when the master lease expired.
    EXPECT_EQ(py_client_->get_buffer(key), nullptr);

    // batch_get_buffer: the duplicate must not receive a handle fanned out
    // from the expired primary.
    auto buffers = py_client_->batch_get_buffer({key, key});
    ASSERT_EQ(buffers.size(), 2u);
    EXPECT_EQ(buffers[0], nullptr);
    EXPECT_EQ(buffers[1], nullptr);

    // multi-buffer batch: both entries fail per key, and duplicate bytes are
    // not published after the primary's failed lease check.
    std::vector<char> destinations(2 * kSize, '\0');
    ASSERT_EQ(
        py_client_->register_buffer(destinations.data(), destinations.size()),
        0);
    auto results = py_client_->batch_get_into_multi_buffers(
        {key, key}, {{destinations.data()}, {destinations.data() + kSize}},
        {{kSize}, {kSize}}, false);
    EXPECT_EQ(py_client_->unregister_buffer(destinations.data()), 0);
    const int lease_expired = static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
    EXPECT_EQ(results, (std::vector<int>{lease_expired, lease_expired}));
    EXPECT_TRUE(std::all_of(destinations.begin() + kSize, destinations.end(),
                            [](char value) { return value == '\0'; }));
}

namespace {

// A COMPLETE LOCAL_DISK replica on `endpoint` holding `object_size` bytes.
QueryResult MakeLocalDiskQueryResult(
    const std::string& endpoint, size_t object_size,
    std::chrono::steady_clock::time_point lease_timeout) {
    LocalDiskDescriptor descriptor;
    descriptor.client_id = generate_uuid();
    descriptor.object_size = object_size;
    descriptor.transport_endpoint = endpoint;
    Replica::Descriptor replica;
    replica.descriptor_variant = std::move(descriptor);
    replica.status = ReplicaStatus::COMPLETE;
    return QueryResult({std::move(replica)}, lease_timeout);
}

// Calls of a fake LOCAL_DISK reader: the keys of each chunk it was given.
struct LocalDiskReadCalls {
    std::mutex mu;
    std::vector<std::set<std::string>> chunks;

    size_t Record(const RealClient::LocalDiskOffloadObjects& objects) {
        std::set<std::string> keys;
        for (const auto& object : objects) keys.insert(object.first);
        std::lock_guard<std::mutex> lock(mu);
        chunks.push_back(std::move(keys));
        return chunks.size();
    }
};

// Fills every destination slice of `objects` with the key's last character.
void FillWithKeyTag(RealClient::LocalDiskOffloadObjects& objects) {
    for (auto& [key, slices] : objects) {
        for (auto& slice : slices) {
            std::memset(slice.ptr, key.back(), slice.size);
        }
    }
}

// Puts each key with its value into `owner`'s own segment, waits until it has
// a COMPLETE LOCAL_DISK replica, and clears its memory replica, so that every
// read of it goes to the owner's SSD. lease_ms is the master's KV lease:
// clearing a memory replica waits for the lease that querying it granted.
::testing::AssertionResult PutDiskOnly(RealClient& owner,
                                       const std::string& owner_addr,
                                       const std::vector<std::string>& keys,
                                       const std::vector<std::string>& values,
                                       int lease_ms) {
    ReplicateConfig config;
    config.preferred_segment = owner_addr;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (owner.put(keys[i], std::span<const char>(values[i]), config) != 0) {
            return ::testing::AssertionFailure() << "put failed: " << keys[i];
        }
    }
    for (const auto& key : keys) {
        bool ready = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(20);
        while (!ready && std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : owner.get_replica_desc(key)) {
                ready |= replica.is_local_disk_replica() &&
                         replica.status == ReplicaStatus::COMPLETE;
            }
            if (!ready) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        if (!ready) {
            return ::testing::AssertionFailure()
                   << "no LOCAL_DISK replica: " << key;
        }
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(lease_ms + 50));
        owner.batch_replica_clear(keys, owner_addr);
        bool disk_only = true;
        for (const auto& key : keys) {
            const auto replicas = owner.get_replica_desc(key);
            disk_only &= replicas.size() == 1 &&
                         replicas.front().is_local_disk_replica();
        }
        if (disk_only) return ::testing::AssertionSuccess();
    }
    return ::testing::AssertionFailure() << "memory replicas not cleared";
}

// `size` bytes that differ per key index.
std::string MakeValue(size_t index, size_t size) {
    std::string value(size, '\0');
    for (size_t i = 0; i < size; ++i) {
        value[i] = static_cast<char>((i * 7 + index * 13 + i / 4096) % 251);
    }
    return value;
}

// Destinations of a batch read, laid out back to back in one registered
// buffer, and each object also split into two slices for
// batch_get_into_multi_buffers.
struct BatchDestinations {
    std::string bytes;
    std::vector<void*> buffers;
    std::vector<size_t> sizes;
    std::vector<std::vector<void*>> split_buffers;
    std::vector<std::vector<size_t>> split_sizes;
    std::vector<size_t> offsets;

    explicit BatchDestinations(const std::vector<std::string>& values) {
        size_t total = 0;
        for (const auto& value : values) total += value.size();
        bytes.assign(total, 'Z');
        size_t offset = 0;
        for (const auto& value : values) {
            char* base = bytes.data() + offset;
            const size_t head = value.size() / 4;
            offsets.push_back(offset);
            buffers.push_back(base);
            sizes.push_back(value.size());
            split_buffers.push_back({base, base + head});
            split_sizes.push_back({head, value.size() - head});
            offset += value.size();
        }
    }

    void Reset() { std::fill(bytes.begin(), bytes.end(), 'Z'); }

    std::string Of(size_t index) const {
        return bytes.substr(offsets[index], sizes[index]);
    }
};

}  // namespace

TEST_F(RealClientTest, BatchGetIntoSplitsLocalDiskReadsIntoBoundedChunks) {
    StartMasterAndSetupClient();

    constexpr size_t kObjectSize = 16;
    constexpr size_t kKeys = 7;
    std::vector<std::string> keys;
    std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
    std::vector<std::vector<char>> destinations(kKeys);
    std::vector<void*> buffers;
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("chunked_" + std::to_string(i));
        query_results.emplace_back(MakeLocalDiskQueryResult(
            "local-disk-endpoint", kObjectSize,
            std::chrono::steady_clock::now() + std::chrono::minutes(1)));
        destinations[i].assign(kObjectSize, '\0');
        buffers.push_back(destinations[i].data());
    }
    const std::vector<size_t> sizes(kKeys, kObjectSize);
    LocalDiskReadCalls calls;
    auto reader = [&calls](const std::string& endpoint,
                           RealClient::LocalDiskOffloadObjects& objects)
        -> tl::expected<void, ErrorCode> {
        EXPECT_EQ(endpoint, "local-disk-endpoint");
        calls.Record(objects);
        FillWithKeyTag(objects);
        return {};
    };

    // Two objects per owner RPC, two RPCs in flight: 7 keys take 4 reads,
    // formed in key order.
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 2 * kObjectSize, .chunk_concurrency = 2};
    auto results = py_client_->batch_get_into_internal(keys, buffers, sizes,
                                                       query_results, reader);
    const std::set<std::set<std::string>> expected_chunks = {
        {"chunked_0", "chunked_1"},
        {"chunked_2", "chunked_3"},
        {"chunked_4", "chunked_5"},
        {"chunked_6"}};
    ASSERT_EQ(calls.chunks.size(), 4u);
    EXPECT_EQ(std::set<std::set<std::string>>(calls.chunks.begin(),
                                              calls.chunks.end()),
              expected_chunks);
    ASSERT_EQ(results.size(), kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(results[i].has_value()) << keys[i];
        EXPECT_EQ(*results[i], static_cast<int64_t>(kObjectSize));
        EXPECT_EQ(destinations[i],
                  std::vector<char>(kObjectSize, static_cast<char>('0' + i)));
    }

    // Chunk bytes 0, the default: one read with every key of the owner, as
    // before chunking.
    EXPECT_EQ(OffloadReadChunkConfig{}.chunk_bytes, 0u);
    calls.chunks.clear();
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{};
    results = py_client_->batch_get_into_internal(keys, buffers, sizes,
                                                  query_results, reader);
    ASSERT_EQ(calls.chunks.size(), 1u);
    EXPECT_EQ(calls.chunks[0], std::set<std::string>(keys.begin(), keys.end()));
    for (const auto& result : results) {
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(*result, static_cast<int64_t>(kObjectSize));
    }
}

TEST_F(RealClientTest, BatchGetIntoFailedLocalDiskChunkFailsOnlyItsKeys) {
    StartMasterAndSetupClient();

    constexpr size_t kObjectSize = 16;
    constexpr size_t kKeys = 6;
    std::vector<std::string> keys;
    std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
    std::vector<std::vector<char>> destinations(kKeys);
    std::vector<void*> buffers;
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("chunk_failure_" + std::to_string(i));
        query_results.emplace_back(MakeLocalDiskQueryResult(
            "local-disk-endpoint", kObjectSize,
            std::chrono::steady_clock::now() + std::chrono::minutes(1)));
        buffers.push_back(nullptr);
    }
    // Chunks of two keys in key order, read one after another; the second
    // one (keys 2 and 3) fails.
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 2 * kObjectSize, .chunk_concurrency = 1};
    for (const ErrorCode error :
         {ErrorCode::BUFFER_OVERFLOW, ErrorCode::FILE_READ_FAIL}) {
        // An error about the owner stops the read; one about the chunk's
        // keys does not.
        const bool stops = error == ErrorCode::BUFFER_OVERFLOW;
        SCOPED_TRACE(toString(error));
        for (size_t i = 0; i < kKeys; ++i) {
            destinations[i].assign(kObjectSize, '\0');
            buffers[i] = destinations[i].data();
        }
        LocalDiskReadCalls calls;
        auto reader = [&calls, error](
                          const std::string&,
                          RealClient::LocalDiskOffloadObjects& objects)
            -> tl::expected<void, ErrorCode> {
            if (calls.Record(objects) == 2) return tl::make_unexpected(error);
            FillWithKeyTag(objects);
            return {};
        };

        std::vector<tl::expected<int64_t, ErrorCode>> results;
        {
            GLogMuter muter;
            results = py_client_->batch_get_into_internal(
                keys, buffers, std::vector<size_t>(kKeys, kObjectSize),
                query_results, reader);
        }

        ASSERT_EQ(calls.chunks.size(), stops ? 2u : 3u);
        EXPECT_EQ(calls.chunks[1], (std::set<std::string>{"chunk_failure_2",
                                                          "chunk_failure_3"}));
        ASSERT_EQ(results.size(), kKeys);
        for (size_t i = 0; i < kKeys; ++i) {
            SCOPED_TRACE(keys[i]);
            const bool read = i < 2 || (!stops && i >= 4);
            if (read) {
                ASSERT_TRUE(results[i].has_value());
                EXPECT_EQ(*results[i], static_cast<int64_t>(kObjectSize));
                EXPECT_EQ(
                    destinations[i],
                    std::vector<char>(kObjectSize, static_cast<char>('0' + i)));
            } else {
                ASSERT_FALSE(results[i].has_value());
                EXPECT_EQ(results[i].error(), error);
                EXPECT_EQ(destinations[i],
                          std::vector<char>(kObjectSize, '\0'));
            }
        }
    }
}

// With chunking, the master lease of each key is rechecked right after its
// own chunk was read (#5228). A key read within its lease keeps its data even
// if the lease runs out while a later chunk is read; once a chunk finds an
// expired lease, no further chunk is sent. Unsplit, the lease is checked per
// key after the whole read, as before chunking.
TEST_F(RealClientTest, BatchGetIntoRechecksLocalDiskLeaseAfterEachChunk) {
    StartMasterAndSetupClient();

    constexpr size_t kObjectSize = 16;
    const auto now = std::chrono::steady_clock::now();
    const auto lease_a = now + std::chrono::milliseconds(500);
    const auto live = now + std::chrono::minutes(1);
    const auto expired = now - std::chrono::seconds(1);
    const std::vector<std::string> keys = {"lease_a", "lease_b", "lease_c",
                                           "lease_d", "lease_e", "lease_a",
                                           "lease_c"};
    const std::vector<std::chrono::steady_clock::time_point> leases = {
        lease_a, live, expired, live, live, lease_a, expired};
    std::vector<tl::expected<QueryResult, ErrorCode>> query_results;
    for (const auto& lease : leases) {
        query_results.emplace_back(MakeLocalDiskQueryResult(
            "local-disk-endpoint", kObjectSize, lease));
    }
    std::vector<std::vector<char>> destinations(keys.size());
    std::vector<void*> buffers(keys.size());
    auto reset = [&]() {
        for (size_t i = 0; i < keys.size(); ++i) {
            destinations[i].assign(kObjectSize, '\0');
            buffers[i] = destinations[i].data();
        }
    };
    LocalDiskReadCalls calls;
    const auto reader = [&calls, lease_a](
                            const std::string&,
                            RealClient::LocalDiskOffloadObjects& objects)
        -> tl::expected<void, ErrorCode> {
        calls.Record(objects);
        if (objects.count("lease_b")) {
            // lease_a's chunk was read before; its lease runs out now.
            std::this_thread::sleep_until(lease_a +
                                          std::chrono::milliseconds(10));
        }
        FillWithKeyTag(objects);
        return {};
    };
    const auto read = [&]() {
        GLogMuter muter;
        return py_client_->batch_get_into_internal(
            keys, buffers, std::vector<size_t>(keys.size(), kObjectSize),
            query_results, reader);
    };
    std::vector<tl::expected<int64_t, ErrorCode>> results;
    const auto expect_lease_expired = [&results](size_t i) {
        ASSERT_FALSE(results[i].has_value()) << i;
        EXPECT_EQ(results[i].error(), ErrorCode::LEASE_EXPIRED) << i;
    };

    // One key per owner RPC, read in key order one after another.
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = kObjectSize, .chunk_concurrency = 1};
    reset();
    results = read();
    // lease_c's chunk finds its lease expired: lease_d and lease_e are not
    // sent.
    EXPECT_EQ(calls.chunks, (std::vector<std::set<std::string>>{
                                {"lease_a"}, {"lease_b"}, {"lease_c"}}));
    ASSERT_EQ(results.size(), keys.size());
    for (size_t i : {0, 1, 5}) {
        ASSERT_TRUE(results[i].has_value()) << i;
        EXPECT_EQ(*results[i], static_cast<int64_t>(kObjectSize));
        EXPECT_EQ(destinations[i],
                  std::vector<char>(kObjectSize, keys[i].back()));
    }
    for (size_t i : {2, 3, 4, 6}) expect_lease_expired(i);
    for (size_t i : {3, 4, 6}) {
        EXPECT_EQ(destinations[i], std::vector<char>(kObjectSize, '\0')) << i;
    }

    // Unsplit: every key is read, then each lease is checked; lease_a has
    // run out by now.
    calls.chunks.clear();
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{};
    reset();
    results = read();
    ASSERT_EQ(calls.chunks.size(), 1u);
    for (size_t i : {0, 2, 5, 6}) expect_lease_expired(i);
    for (size_t i : {1, 3, 4}) {
        ASSERT_TRUE(results[i].has_value()) << i;
        EXPECT_EQ(destinations[i],
                  std::vector<char>(kObjectSize, keys[i].back()));
    }
    // A duplicate gets neither a result nor bytes from an expired primary.
    EXPECT_EQ(destinations[5], std::vector<char>(kObjectSize, '\0'));
    EXPECT_EQ(destinations[6], std::vector<char>(kObjectSize, '\0'));
}

// The owner stages a LOCAL_DISK read in its offload buffer before the reader
// pulls it. A batch larger than that buffer fails as one owner RPC and is
// read in bounded chunks with chunking on, through every batch read path.
TEST_F(RealClientTest, LocalDiskBatchLargerThanOwnerStagingIsReadInChunks) {
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    constexpr size_t kStagingBytes = 1 << 20;
    ScopedEnvVar staging("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                         std::to_string(kStagingBytes).c_str());
    char path[] = "/tmp/mooncake_ssd_chunked_read_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;
    constexpr int kLeaseMs = 1000;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17834";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 64 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);
    auto reader = RealClient::create();
    ASSERT_EQ(reader->setup_real("localhost:17835", "P2PHANDSHAKE", 0,
                                 16 * 1024 * 1024, "tcp", "", master_address_),
              0);

    // 16 objects of 128 KiB: 2 MiB on one owner with a 1 MiB staging buffer.
    constexpr size_t kObjectSize = 128 * 1024;
    constexpr size_t kKeys = 16;
    static_assert(kKeys * kObjectSize > kStagingBytes);
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("chunked_ssd_" + std::to_string(i));
        values.push_back(MakeValue(i, kObjectSize));
    }
    ASSERT_TRUE(PutDiskOnly(*py_client_, owner, keys, values, kLeaseMs));

    BatchDestinations dst(values);
    ASSERT_EQ(reader->register_buffer(dst.bytes.data(), dst.bytes.size()), 0);
    const int64_t overflow = toInt(ErrorCode::BUFFER_OVERFLOW);

    // One owner RPC for all 2 MiB: the owner cannot stage it.
    reader->offload_read_chunk_config_ =
        OffloadReadChunkConfig{.chunk_bytes = 0, .chunk_concurrency = 2};
    auto before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into(keys, dst.buffers, dst.sizes),
              std::vector<int64_t>(kKeys, overflow));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 1);
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffers(keys, dst.split_buffers,
                                                   dst.split_sizes, false),
              std::vector<int>(kKeys, static_cast<int>(overflow)));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 1);
    EXPECT_EQ(dst.bytes, std::string(dst.bytes.size(), 'Z'));

    // Chunks of two objects, two in flight: at most 512 KiB staged at once.
    reader->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 2 * kObjectSize, .chunk_concurrency = 2};
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into(keys, dst.buffers, dst.sizes),
              std::vector<int64_t>(kKeys, kObjectSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + kKeys / 2);
    for (size_t i = 0; i < kKeys; ++i) EXPECT_EQ(dst.Of(i), values[i]) << i;

    dst.Reset();
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffers(keys, dst.split_buffers,
                                                   dst.split_sizes, false),
              std::vector<int>(kKeys, kObjectSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + kKeys / 2);
    for (size_t i = 0; i < kKeys; ++i) EXPECT_EQ(dst.Of(i), values[i]) << i;

    before = reader->get_offload_rpc_read_count();
    const auto handles = reader->batch_get_buffer(keys);
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + kKeys / 2);
    ASSERT_EQ(handles.size(), kKeys);
    for (size_t i = 0; i < kKeys; ++i) {
        ASSERT_NE(handles[i], nullptr) << keys[i];
        EXPECT_EQ(std::string(static_cast<const char*>(handles[i]->ptr()),
                              handles[i]->size()),
                  values[i])
            << keys[i];
    }

    ASSERT_EQ(reader->unregister_buffer(dst.bytes.data()), 0);
    EXPECT_EQ(reader->tearDownAll(), 0);
}

// A chunk the owner cannot stage, through every batch path with a real
// owner: the chunk before it keeps its data, the chunk after it is not sent,
// and batch_get_buffer heals the failed and unsent keys by rereading them one
// by one. The owner's staging is free again afterwards.
TEST_F(RealClientTest, LocalDiskChunkFailureThroughEveryBatchPath) {
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    constexpr size_t kStagingBytes = 1 << 20;
    ScopedEnvVar staging("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                         std::to_string(kStagingBytes).c_str());
    // Leaked staging would stay allocated for the rest of the test instead of
    // being collected after the default 5 s.
    ScopedEnvVar staging_ttl("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS",
                             "600000");
    char path[] = "/tmp/mooncake_ssd_chunk_failure_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;
    constexpr int kLeaseMs = 1000;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17834";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 64 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);
    auto reader = RealClient::create();
    ASSERT_EQ(reader->setup_real("localhost:17835", "P2PHANDSHAKE", 0,
                                 16 * 1024 * 1024, "tcp", "", master_address_),
              0);

    // With 1280 KiB chunks in key order: 00-05 (768 KiB, fits the 1 MiB
    // staging), 06-08 (640 + 512 + 128 KiB: BUFFER_OVERFLOW, which stops the
    // read) and 09-11 (not sent).
    constexpr size_t kKiB = 1024;
    std::vector<size_t> sizes(12, 128 * kKiB);
    sizes[6] = 640 * kKiB;
    sizes[7] = 512 * kKiB;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    for (size_t i = 0; i < sizes.size(); ++i) {
        keys.push_back("chunk_fail_" + std::string(i < 10 ? "0" : "") +
                       std::to_string(i));
        values.push_back(MakeValue(i, sizes[i]));
    }
    ASSERT_TRUE(PutDiskOnly(*py_client_, owner, keys, values, kLeaseMs));

    BatchDestinations dst(values);
    ASSERT_EQ(reader->register_buffer(dst.bytes.data(), dst.bytes.size()), 0);
    const int64_t overflow = toInt(ErrorCode::BUFFER_OVERFLOW);
    std::vector<int64_t> expected;
    for (size_t i = 0; i < keys.size(); ++i) {
        expected.push_back(i < 6 ? static_cast<int64_t>(sizes[i]) : overflow);
    }
    auto check_destinations = [&]() {
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_EQ(dst.Of(i), i < 6 ? values[i] : std::string(sizes[i], 'Z'))
                << keys[i];
        }
    };

    reader->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 1280 * kKiB, .chunk_concurrency = 1};
    auto before = reader->get_offload_rpc_read_count();
    {
        GLogMuter muter;
        EXPECT_EQ(reader->batch_get_into(keys, dst.buffers, dst.sizes),
                  expected);
    }
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 2);
    check_destinations();

    dst.Reset();
    before = reader->get_offload_rpc_read_count();
    {
        GLogMuter muter;
        EXPECT_EQ(reader->batch_get_into_multi_buffers(keys, dst.split_buffers,
                                                       dst.split_sizes, false),
                  std::vector<int>(expected.begin(), expected.end()));
    }
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 2);
    check_destinations();

    // batch_get_buffer asks the owner whether each failed key's file exists
    // and, as it does, rereads the key on its own: 2 chunk RPCs, then one RPC
    // for each of the 3 failed and 3 unsent keys.
    before = reader->get_offload_rpc_read_count();
    std::vector<std::shared_ptr<BufferHandle>> handles;
    {
        GLogMuter muter;
        handles = reader->batch_get_buffer(keys);
    }
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 2 + 6);
    ASSERT_EQ(handles.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_NE(handles[i], nullptr) << keys[i];
        EXPECT_EQ(std::string(static_cast<const char*>(handles[i]->ptr()),
                              handles[i]->size()),
                  values[i])
            << keys[i];
    }

    // Neither the failed chunk nor the chunks read before it left staging
    // allocated: one RPC that needs 896 of the owner's 1024 KiB succeeds.
    const std::vector<size_t> big = {7, 0, 1, 2};
    std::vector<std::string> big_keys;
    std::vector<void*> big_buffers;
    std::vector<size_t> big_sizes;
    for (const size_t i : big) {
        big_keys.push_back(keys[i]);
        big_buffers.push_back(dst.buffers[i]);
        big_sizes.push_back(sizes[i]);
    }
    reader->offload_read_chunk_config_ = OffloadReadChunkConfig{};
    dst.Reset();
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into(big_keys, big_buffers, big_sizes),
              std::vector<int64_t>(big_sizes.begin(), big_sizes.end()));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 1);
    for (const size_t i : big) EXPECT_EQ(dst.Of(i), values[i]) << keys[i];

    ASSERT_EQ(reader->unregister_buffer(dst.bytes.data()), 0);
    EXPECT_EQ(reader->tearDownAll(), 0);
}

// Each owner's keys are chunked on their own: a batch over two owners, each
// with a 1 MiB staging buffer, sends one owner's 2 MiB in 8 chunks and the
// other's 768 KiB in 3, and gets every byte through every batch path.
TEST_F(RealClientTest, LocalDiskBatchAcrossTwoOwnersIsChunkedPerOwner) {
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    ScopedEnvVar staging("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                         std::to_string(1 << 20).c_str());
    char path_a[] = "/tmp/mooncake_ssd_owner_a_XXXXXX";
    char path_b[] = "/tmp/mooncake_ssd_owner_b_XXXXXX";
    ASSERT_NE(mkdtemp(path_a), nullptr);
    ssd_path_ = path_a;
    ASSERT_NE(mkdtemp(path_b), nullptr);
    struct RemoveDir {
        std::string path;
        ~RemoveDir() { std::filesystem::remove_all(path); }
    } remove_b{path_b};
    constexpr int kLeaseMs = 1000;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner_a = "localhost:17834";
    const std::string owner_b = "localhost:17836";
    ASSERT_EQ(py_client_->setup_real(
                  owner_a, "P2PHANDSHAKE", 64 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);
    auto second_owner = RealClient::create();
    ASSERT_EQ(second_owner->setup_real(
                  owner_b, "P2PHANDSHAKE", 64 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, path_b),
              0);
    auto reader = RealClient::create();
    ASSERT_EQ(reader->setup_real("localhost:17835", "P2PHANDSHAKE", 0,
                                 16 * 1024 * 1024, "tcp", "", master_address_),
              0);

    constexpr size_t kObjectSize = 128 * 1024;
    std::vector<std::string> keys_a, values_a, keys_b, values_b;
    for (size_t i = 0; i < 16; ++i) {
        keys_a.push_back("owner_a_" + std::to_string(i));
        values_a.push_back(MakeValue(i, kObjectSize));
    }
    for (size_t i = 0; i < 6; ++i) {
        keys_b.push_back("owner_b_" + std::to_string(i));
        values_b.push_back(MakeValue(100 + i, kObjectSize));
    }
    ASSERT_TRUE(PutDiskOnly(*py_client_, owner_a, keys_a, values_a, kLeaseMs));
    ASSERT_TRUE(
        PutDiskOnly(*second_owner, owner_b, keys_b, values_b, kLeaseMs));
    auto disk_endpoint = [&](const std::string& key) {
        for (const auto& replica : reader->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) {
                return replica.get_local_disk_descriptor().transport_endpoint;
            }
        }
        return std::string();
    };
    const std::string endpoint_a = disk_endpoint(keys_a[0]);
    const std::string endpoint_b = disk_endpoint(keys_b[0]);
    ASSERT_FALSE(endpoint_a.empty());
    ASSERT_FALSE(endpoint_b.empty());
    ASSERT_NE(endpoint_a, endpoint_b);
    for (const auto& key : keys_a) EXPECT_EQ(disk_endpoint(key), endpoint_a);
    for (const auto& key : keys_b) EXPECT_EQ(disk_endpoint(key), endpoint_b);

    // The batch interleaves the owners' keys.
    std::vector<std::string> keys, values;
    std::vector<bool> on_a;
    for (size_t i = 0; i < keys_a.size(); ++i) {
        keys.push_back(keys_a[i]);
        values.push_back(values_a[i]);
        on_a.push_back(true);
        if (i < keys_b.size()) {
            keys.push_back(keys_b[i]);
            values.push_back(values_b[i]);
            on_a.push_back(false);
        }
    }
    BatchDestinations dst(values);
    ASSERT_EQ(reader->register_buffer(dst.bytes.data(), dst.bytes.size()), 0);

    // Unchunked, one RPC per owner: owner A cannot stage its 2 MiB, owner B
    // can stage its 768 KiB.
    reader->offload_read_chunk_config_ = OffloadReadChunkConfig{};
    auto before = reader->get_offload_rpc_read_count();
    std::vector<int64_t> results;
    {
        GLogMuter muter;
        results = reader->batch_get_into(keys, dst.buffers, dst.sizes);
    }
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 2);
    ASSERT_EQ(results.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_EQ(results[i], on_a[i] ? toInt(ErrorCode::BUFFER_OVERFLOW)
                                      : static_cast<int64_t>(kObjectSize))
            << keys[i];
    }

    // Chunks of two objects, two in flight, per owner: 8 RPCs to A, 3 to B.
    reader->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 2 * kObjectSize, .chunk_concurrency = 2};
    dst.Reset();
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into(keys, dst.buffers, dst.sizes),
              std::vector<int64_t>(keys.size(), kObjectSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 8 + 3);
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_EQ(dst.Of(i), values[i]) << keys[i];
    }

    dst.Reset();
    before = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffers(keys, dst.split_buffers,
                                                   dst.split_sizes, false),
              std::vector<int>(keys.size(), kObjectSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 8 + 3);
    for (size_t i = 0; i < keys.size(); ++i) {
        EXPECT_EQ(dst.Of(i), values[i]) << keys[i];
    }

    before = reader->get_offload_rpc_read_count();
    const auto handles = reader->batch_get_buffer(keys);
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 8 + 3);
    ASSERT_EQ(handles.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_NE(handles[i], nullptr) << keys[i];
        EXPECT_EQ(std::string(static_cast<const char*>(handles[i]->ptr()),
                              handles[i]->size()),
                  values[i])
            << keys[i];
    }

    ASSERT_EQ(reader->unregister_buffer(dst.bytes.data()), 0);
    EXPECT_EQ(reader->tearDownAll(), 0);
    EXPECT_EQ(second_owner->tearDownAll(), 0);
}

// A master lease that runs out during a chunked read stops it at the first
// chunk on every batch path: the unsent keys fail with LEASE_EXPIRED instead
// of being read for nothing, and batch_get_buffer does not reread them.
TEST_F(RealClientTest, ChunkedLocalDiskReadStopsAtAnExpiredMasterLease) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    char path[] = "/tmp/mooncake_ssd_chunk_lease_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;
    // A zero TTL makes every QueryResult expire at its query-start timestamp,
    // so the lease check after the first chunk fails without any timing.
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(0)
                                  .set_eviction_high_watermark_ratio(1.0)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17813";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);

    constexpr size_t kObjectSize = 4096;
    constexpr size_t kKeys = 8;
    std::vector<std::string> keys, values;
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("chunk_lease_" + std::to_string(i));
        values.push_back(MakeValue(i, kObjectSize));
    }
    ASSERT_TRUE(PutDiskOnly(*py_client_, owner, keys, values, 0));
    BatchDestinations dst(values);
    ASSERT_EQ(py_client_->register_buffer(dst.bytes.data(), dst.bytes.size()),
              0);
    const int64_t lease_expired = toInt(ErrorCode::LEASE_EXPIRED);

    // Two keys per chunk, one chunk at a time: only the first is read.
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{
        .chunk_bytes = 2 * kObjectSize, .chunk_concurrency = 1};
    auto before = py_client_->get_offload_rpc_read_count();
    {
        GLogMuter muter;
        EXPECT_EQ(py_client_->batch_get_into(keys, dst.buffers, dst.sizes),
                  std::vector<int64_t>(kKeys, lease_expired));
    }
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), before + 1);

    before = py_client_->get_offload_rpc_read_count();
    {
        GLogMuter muter;
        EXPECT_EQ(py_client_->batch_get_into_multi_buffers(
                      keys, dst.split_buffers, dst.split_sizes, false),
                  std::vector<int>(kKeys, static_cast<int>(lease_expired)));
    }
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), before + 1);

    before = py_client_->get_offload_rpc_read_count();
    std::vector<std::shared_ptr<BufferHandle>> handles;
    {
        GLogMuter muter;
        handles = py_client_->batch_get_buffer(keys);
    }
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), before + 1);
    EXPECT_EQ(handles,
              std::vector<std::shared_ptr<BufferHandle>>(kKeys, nullptr));

    // Unsplit, every key is read and then fails its lease check, as before
    // chunking.
    py_client_->offload_read_chunk_config_ = OffloadReadChunkConfig{};
    before = py_client_->get_offload_rpc_read_count();
    {
        GLogMuter muter;
        EXPECT_EQ(py_client_->batch_get_into(keys, dst.buffers, dst.sizes),
                  std::vector<int64_t>(kKeys, lease_expired));
    }
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), before + 1);
    EXPECT_EQ(py_client_->unregister_buffer(dst.bytes.data()), 0);
}

TEST_F(RealClientTest, SessionRangesReadDfsAndPropagateShortRead) {
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_session_dfs_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17824";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 4096;
    const std::string key = "session_dfs";
    std::string source(kObjectSize, '\0');
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 7) % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);

    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());
    const auto dfs_descriptor = replicas.front().get_dfs_descriptor();

    std::string first(512, '\0');
    std::string second(777, '\0');
    ASSERT_EQ(py_client_->register_buffer(first.data(), first.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(second.data(), second.size()), 0);
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});

    auto client_buffer_allocator =
        std::move(py_client_->client_buffer_allocator_);
    auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data()}}, {{first.size()}}, {{127}});
    ASSERT_EQ(results, std::vector<int>{static_cast<int>(
                           toInt(ErrorCode::NO_AVAILABLE_HANDLE))});
    py_client_->client_buffer_allocator_ = std::move(client_buffer_allocator);

    results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data(), second.data()}}, {{first.size(), second.size()}},
        {{127, 2048}});
    ASSERT_EQ(results,
              std::vector<int>{static_cast<int>(first.size() + second.size())});
    EXPECT_EQ(first, source.substr(127, first.size()));
    EXPECT_EQ(second, source.substr(2048, second.size()));

    std::filesystem::resize_file(dfs_descriptor.file_path,
                                 dfs_descriptor.offset + kObjectSize / 2);
    results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{first.data()}}, {{first.size()}}, {{0}});
    ASSERT_EQ(results.size(), 1);
    EXPECT_EQ(results[0], static_cast<int>(toInt(ErrorCode::FILE_READ_FAIL)));

    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
    EXPECT_EQ(py_client_->unregister_buffer(first.data()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(second.data()), 0);
}

TEST_F(RealClientTest, PosixDfsHostReadsSkipStagingBuffer) {
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_posix_dfs_direct_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17825";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 64 * 1024;
    const std::string key = "posix_dfs_direct";
    std::string source(kObjectSize, '\0');
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 13) % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);
    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());

    // A staging buffer cannot fit the object, so every read below succeeds
    // only if it lands in the unregistered host destination directly.
    auto client_buffer_allocator =
        std::move(py_client_->client_buffer_allocator_);
    py_client_->client_buffer_allocator_ = ClientBufferAllocator::create(4096);

    std::string full(kObjectSize, '\0');
    EXPECT_EQ(py_client_->get_into(key, full.data(), full.size()),
              static_cast<int64_t>(kObjectSize));
    EXPECT_EQ(full, source);

    // get_into_ranges sizes its destinations from the registration.
    std::string window(kObjectSize, '\0');
    ASSERT_EQ(py_client_->register_buffer(window.data(), window.size()), 0);
    constexpr size_t kSrcOffset = 1000;
    constexpr size_t kWindowSize = 20000;
    const auto ranged = py_client_->get_into_ranges(
        {window.data()}, {{key}}, {{{8}}}, {{{kSrcOffset}}}, {{{kWindowSize}}});
    ASSERT_EQ(ranged.size(), 1);
    ASSERT_EQ(ranged[0].size(), 1);
    ASSERT_EQ(ranged[0][0].size(), 1);
    EXPECT_EQ(ranged[0][0][0], static_cast<int64_t>(kWindowSize));
    EXPECT_EQ(window.substr(8, kWindowSize),
              source.substr(kSrcOffset, kWindowSize));
    EXPECT_EQ(py_client_->unregister_buffer(window.data()), 0);

    std::string first(kObjectSize, '\0');
    std::string duplicate(kObjectSize, '\0');
    const auto batch =
        py_client_->batch_get_into({key, key}, {first.data(), duplicate.data()},
                                   {first.size(), duplicate.size()});
    EXPECT_EQ(batch, (std::vector<int64_t>{static_cast<int64_t>(kObjectSize),
                                           static_cast<int64_t>(kObjectSize)}));
    EXPECT_EQ(first, source);
    EXPECT_EQ(duplicate, source);

    std::string head(12345, '\0');
    std::string tail(kObjectSize - head.size() + 100, '\0');
    const auto multi = py_client_->batch_get_into_multi_buffers(
        {key}, {{head.data(), tail.data()}}, {{head.size(), tail.size()}},
        true);
    EXPECT_EQ(multi, std::vector<int>{static_cast<int>(kObjectSize)});
    EXPECT_EQ(head, source.substr(0, head.size()));
    EXPECT_EQ(tail.substr(0, kObjectSize - head.size()),
              source.substr(head.size()));

    py_client_->client_buffer_allocator_ = std::move(client_buffer_allocator);

    // More destinations than one preadv() accepts stay on the staging path.
    constexpr size_t kPieceSize = 16;
    std::string scattered(kObjectSize, '\0');
    std::vector<void*> pieces;
    std::vector<size_t> piece_sizes;
    for (size_t off = 0; off < kObjectSize; off += kPieceSize) {
        pieces.push_back(scattered.data() + off);
        piece_sizes.push_back(kPieceSize);
    }
    ASSERT_GT(pieces.size(), static_cast<size_t>(IOV_MAX));
    const auto many = py_client_->batch_get_into_multi_buffers(
        {key}, {pieces}, {piece_sizes}, true);
    EXPECT_EQ(many, std::vector<int>{static_cast<int>(kObjectSize)});
    EXPECT_EQ(scattered, source);
}

#ifdef MOONCAKE_TEST_CUDA_H2D
TEST_F(RealClientTest, LastHitOnlyGpuCheckpointRoundTrip) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    StartMasterAndSetupClient();
    ASSERT_FALSE(HasFatalFailure());

    // Three synthetic TP8 checkpoints, each with two state components per
    // rank. The last checkpoint is missing one component.
    constexpr size_t kCandidateSize = 16;
    constexpr size_t kKeyCount = 3 * kCandidateSize;
    constexpr size_t kPartSize = 4096;
    constexpr size_t kPayloadSize = kKeyCount * kPartSize;
    std::vector<char> source(kPayloadSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    void* allocation = nullptr;
    ASSERT_EQ(cudaMalloc(&allocation, 2 * kPayloadSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(allocation, cleanup);
    ASSERT_EQ(cudaMemcpy(allocation, source.data(), kPayloadSize,
                         cudaMemcpyHostToDevice),
              cudaSuccess);
    ASSERT_EQ(py_client_->register_buffer(allocation, 2 * kPayloadSize), 0);
    registered = true;

    std::vector<std::string> keys;
    std::vector<void*> buffers;
    for (size_t i = 0; i < kKeyCount; ++i) {
        keys.push_back("gpu-probe-" + std::to_string(i));
        if (i + 1 < kKeyCount) {
            buffers.push_back(static_cast<char*>(allocation) + i * kPartSize);
        }
    }
    const std::vector<std::string> present(keys.begin(), keys.end() - 1);
    ASSERT_EQ(
        py_client_->batch_put_from(
            present, buffers, std::vector<size_t>(present.size(), kPartSize),
            {.replica_num = 1}),
        std::vector<int>(present.size(), 0));

    auto expected = std::vector<int>(kKeyCount, 1);
    expected.back() = 0;
    EXPECT_EQ(py_client_->batchProbeKey(keys), expected);
    ASSERT_EQ(py_client_->batchProbeKey(
                  keys, {ProbeLeaseMode::LastHitOnly, kCandidateSize}),
              expected);

    const std::vector<std::string> selected(keys.begin() + kCandidateSize,
                                            keys.begin() + 2 * kCandidateSize);
    for (const auto& key : selected) {
        EXPECT_EQ(py_client_->remove(key), toInt(ErrorCode::OBJECT_HAS_LEASE));
    }
    // Existence results remain true for unselected keys without leasing them.
    EXPECT_EQ(py_client_->remove(keys.front()), 0);
    EXPECT_EQ(py_client_->remove(keys[kKeyCount - 2]), 0);

    auto* destination = static_cast<char*>(allocation) + kPayloadSize;
    ASSERT_EQ(cudaMemset(destination, 0, kCandidateSize * kPartSize),
              cudaSuccess);
    buffers.clear();
    for (size_t i = 0; i < kCandidateSize; ++i) {
        buffers.push_back(destination + i * kPartSize);
    }
    ASSERT_EQ(
        py_client_->batch_get_into(
            selected, buffers, std::vector<size_t>(kCandidateSize, kPartSize)),
        std::vector<int64_t>(kCandidateSize, kPartSize));
    std::vector<char> actual(kCandidateSize * kPartSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), destination, actual.size(),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kCandidateSize * kPartSize));
}

TEST_F(RealClientTest, SessionRangesReadDfsIntoGpuUsesPinnedArena) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar pinned_restore_arena(
        "MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES", "1048576");
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_session_dfs_gpu_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(1000).build()));
    master_address_ = master_.master_address();
    constexpr char kClientAddress[] = "localhost:17825";
    ASSERT_EQ(
        py_client_->setup_real(kClientAddress, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, "tcp", "", master_address_,
                               nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 4096;
    constexpr size_t kSourceOffset = 257;
    constexpr size_t kRangeSize = 1024;
    const std::string key = "session_dfs_gpu";
    std::vector<char> source(kObjectSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    ASSERT_EQ(py_client_->put(key, source, config), 0);
    ASSERT_EQ(py_client_->batch_replica_clear({key}, kClientAddress).size(), 1);
    const auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_dfs_replica());
    ASSERT_EQ(py_client_->batch_get_session_start({key}), std::vector<int>{0});

    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kRangeSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(gpu_destination,
                                                       cleanup);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kRangeSize), 0);
    registered = true;

    // Remove the fallback allocator so success proves that device-targeted DFS
    // staging came from the pinned restore arena.
    auto fallback_allocator = std::move(py_client_->client_buffer_allocator_);
    auto results = py_client_->batch_get_into_multi_buffer_ranges(
        {key}, {{gpu_destination}}, {{kRangeSize}}, {{kSourceOffset}});
    py_client_->client_buffer_allocator_ = std::move(fallback_allocator);

    ASSERT_EQ(results, std::vector<int>{static_cast<int>(kRangeSize)});
    std::vector<char> actual(kRangeSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kRangeSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kSourceOffset));
    EXPECT_EQ(py_client_->batch_get_session_end({key}), 0);
}

TEST_F(RealClientTest, RangedSnapshotGpuReadBypassesNewerHotCacheValue) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar cache_size("MC_STORE_LOCAL_HOT_CACHE_SIZE", "1048576");
    ScopedEnvVar block_size("MC_STORE_LOCAL_HOT_BLOCK_SIZE", "4096");
    ScopedEnvVar shared_cache("MC_STORE_LOCAL_HOT_CACHE_USE_SHM", "1");
    ScopedEnvVar admission("MC_STORE_LOCAL_HOT_ADMISSION_THRESHOLD", "1");
    StartMasterAndSetupClient();
    const std::string key = "snapshot_gpu_hot_cache";
    const std::string original(32, 'A');
    const std::string replacement(32, 'B');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(original)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    snapshot.emplace(key, std::move(queries[0]));
    ASSERT_EQ(py_client_->upsert(key, std::span<const char>(replacement)), 0);

    // Populate the key-based cache with the new value after taking the old
    // snapshot. Keep the read buffer alive until the async cache fill
    // completes.
    auto current = py_client_->get_buffer(key);
    ASSERT_NE(current, nullptr);
    ASSERT_EQ(std::string(static_cast<char*>(current->ptr()), current->size()),
              replacement);
    bool cache_ready = false;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (std::chrono::steady_clock::now() < deadline) {
        if (py_client_->acquire_hot_cache(key).has_value()) {
            ASSERT_TRUE(py_client_->release_hot_cache(key).has_value());
            cache_ready = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_TRUE(cache_ready);

    void* destination = nullptr;
    ASSERT_EQ(cudaMalloc(&destination, original.size()), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> owner(destination, cleanup);
    ASSERT_EQ(py_client_->register_buffer(destination, original.size()), 0);
    registered = true;
    EXPECT_EQ(py_client_->get_into_ranges_from_snapshot(
                  {destination}, {{key}}, {{{0}}}, {{{0}}},
                  {{{original.size()}}}, snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{32}}}));
    std::string actual(original.size(), '\0');
    ASSERT_EQ(cudaMemcpy(actual.data(), destination, actual.size(),
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, original);
}

TEST_F(RealClientTest, PinnedSsdRestoreReadsNonTailRangeIntoGpu) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar pinned_restore_arena(
        "MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES", "1048576");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_pinned_restore_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kObjectSize = 64 * 1024;
    constexpr size_t kSourceOffset = 8 * 1024;
    constexpr size_t kRangeSize = 16 * 1024;
    static_assert(kSourceOffset + kRangeSize < kObjectSize);
    std::vector<char> source(kObjectSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>(i % 251);
    }
    const std::string key = "pinned_ssd_non_tail_range";
    ASSERT_EQ(py_client_->put(key, source), 0);

    bool disk_ready = false;
    const auto offload_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < offload_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) {
                disk_ready = true;
            }
        }
        if (!disk_ready)
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    ASSERT_TRUE(disk_ready);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto replicas = py_client_->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_local_disk_replica());

    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kRangeSize), cudaSuccess);
    bool registered = false;
    auto cleanup = [this, &registered](void* ptr) {
        if (registered) {
            EXPECT_EQ(py_client_->unregister_buffer(ptr), 0);
        }
        EXPECT_EQ(cudaFree(ptr), cudaSuccess);
    };
    std::unique_ptr<void, decltype(cleanup)> gpu_owner(gpu_destination,
                                                       cleanup);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kRangeSize), 0);
    registered = true;

    const auto reads_before = py_client_->get_offload_rpc_read_count();
    auto results =
        py_client_->get_into_ranges({gpu_destination}, {{key}}, {{{0}}},
                                    {{{kSourceOffset}}}, {{{kRangeSize}}});
    ASSERT_EQ(results.size(), 1);
    ASSERT_EQ(results[0].size(), 1);
    ASSERT_EQ(results[0][0].size(), 1);
    EXPECT_EQ(results[0][0][0], static_cast<int64_t>(kRangeSize));
    EXPECT_EQ(py_client_->get_offload_rpc_read_count(), reads_before + 1);

    std::vector<char> actual(kRangeSize);
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kRangeSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(std::equal(actual.begin(), actual.end(),
                           source.begin() + kSourceOffset));
}
#endif

#ifdef MOONCAKE_TEST_XPU_H2D
// Acceptance for XPU store staging: an object written straight from Intel GPU
// USM (allocated the way PyTorch does, outside the Store) round-trips
// byte-equal through the Store back into a second GPU buffer, with the VRAM
// <-> host staging handled by the XPU accelerator device and TENT.
TEST_F(RealClientTest, XpuDeviceBufferPutGetRoundTrips) {
    std::optional<sycl::device> gpu;
    for (const auto& d : sycl::device::get_devices()) {
        if (d.is_gpu() && d.has(sycl::aspect::usm_device_allocations)) {
            gpu = d;
            break;
        }
    }
    if (!gpu) GTEST_SKIP() << "XPU device is unavailable";
    sycl::context ctx = gpu->get_platform().ext_oneapi_get_default_context();
    sycl::queue queue(ctx, *gpu);

    StartMasterAndSetupClient();

    constexpr size_t kSize = 1 << 20;
    std::vector<char> source(kSize);
    std::mt19937 rng(7);
    for (auto& byte : source) byte = static_cast<char>(rng());

    auto* gpu_source =
        static_cast<char*>(sycl::malloc_device(kSize, *gpu, ctx));
    auto* gpu_destination =
        static_cast<char*>(sycl::malloc_device(kSize, *gpu, ctx));
    ASSERT_NE(gpu_source, nullptr);
    ASSERT_NE(gpu_destination, nullptr);
    queue.memcpy(gpu_source, source.data(), kSize).wait();
    queue.memset(gpu_destination, 0, kSize).wait();

    ASSERT_EQ(py_client_->register_buffer(gpu_source, kSize), 0);
    ASSERT_EQ(py_client_->register_buffer(gpu_destination, kSize), 0);

    const std::string key = "xpu_roundtrip";
    ReplicateConfig config;
    config.replica_num = 1;
    EXPECT_EQ(py_client_->put_from(key, gpu_source, kSize, config), 0);

    // Host-side view of the stored object must equal the GPU source.
    auto handle = py_client_->get_buffer(key);
    ASSERT_NE(handle, nullptr);
    ASSERT_EQ(handle->size(), kSize);
    EXPECT_EQ(std::memcmp(handle->ptr(), source.data(), kSize), 0);

    EXPECT_EQ(py_client_->get_into(key, gpu_destination, kSize),
              static_cast<int64_t>(kSize));
    std::vector<char> actual(kSize);
    queue.memcpy(actual.data(), gpu_destination, kSize).wait();
    EXPECT_EQ(actual, source);

    EXPECT_EQ(py_client_->unregister_buffer(gpu_source), 0);
    EXPECT_EQ(py_client_->unregister_buffer(gpu_destination), 0);
    sycl::free(gpu_source, ctx);
    sycl::free(gpu_destination, ctx);
}
#endif

TEST_F(RealClientTest, AllocateAndMountSegmentAlignsAndUnmounts) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;

    ASSERT_EQ(py_client_->allocateAndMountSegment(1, FLAGS_protocol, "",
                                                  segment_ids, &allocated_size),
              0);
    EXPECT_EQ(allocated_size, slab_size);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(segment_ids), 0);

    segment_ids.clear();
    allocated_size = 0;
    ASSERT_EQ(
        py_client_->allocateAndMountSegment(slab_size + 1, FLAGS_protocol, "",
                                            segment_ids, &allocated_size),
        0);
    EXPECT_EQ(allocated_size, slab_size * 2);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(segment_ids), 0);
}

TEST_F(RealClientTest, MountBufferSegmentLeavesTheBufferToItsOwner) {
    StartMasterAndSetupClient();

    const size_t size = 2 * facebook::cachelib::Slab::kSize;
    void* buffer = std::aligned_alloc(facebook::cachelib::Slab::kSize, size);
    ASSERT_NE(buffer, nullptr);
    std::memset(buffer, 0x5a, size);

    std::vector<std::string> segment_ids;
    ASSERT_EQ(
        py_client_->mountSegment(buffer, size, FLAGS_protocol, "", segment_ids),
        0);
    ASSERT_EQ(segment_ids.size(), 1u);

    {
        // The buffer belongs to the caller, so the freeing unmount rejects it,
        // and so does a graceful unmount the caller could not wait for.
        GLogMuter muter;
        EXPECT_NE(py_client_->unmountAndFreeSegment(segment_ids), 0);
        EXPECT_NE(py_client_->unmountSegment(segment_ids, 1), 0);
    }
    EXPECT_EQ(py_client_->unmountSegment(segment_ids), 0);
    {
        GLogMuter muter;
        EXPECT_NE(py_client_->unmountSegment(segment_ids), 0);
    }

    // Still mapped and owned by the caller after the unmount.
    EXPECT_EQ(static_cast<unsigned char*>(buffer)[size - 1], 0x5a);
    std::memset(buffer, 0, size);
    std::free(buffer);
}

TEST_F(RealClientTest, TcpSetupDoesNotSplitAtMaxMrSize) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(2 * slab_size);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE", 6 * slab_size,
                               0, "tcp", "", master_address_),
        0);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 1u);
    EXPECT_EQ(details->front().size_bytes, 6 * slab_size);
}

TEST_F(RealClientTest, DynamicMountApisBalanceLimitedSegments) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(4 * slab_size);
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real("localhost:17815", "P2PHANDSHAKE", 0, 0,
                                     "tcp", "", master_address_),
              0);

    std::vector<std::string> allocated_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(
                  6 * slab_size, "efa", "", allocated_ids, &allocated_size),
              0);
    ASSERT_EQ(allocated_ids.size(), 2u);

    const std::string path = CreateTempSegmentFile(6 * slab_size);
    ASSERT_FALSE(path.empty());
    std::vector<std::string> mounted_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, 6 * slab_size, "efa", "",
                                       mounted_ids),
              0);
    ASSERT_EQ(mounted_ids.size(), 2u);

    void* buffer = std::aligned_alloc(slab_size, 6 * slab_size);
    ASSERT_NE(buffer, nullptr);
    std::vector<std::string> buffer_ids;
    ASSERT_EQ(
        py_client_->mountSegment(buffer, 6 * slab_size, "efa", "", buffer_ids),
        0);
    ASSERT_EQ(buffer_ids.size(), 2u);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 6u);
    for (const auto& detail : *details) {
        EXPECT_EQ(detail.size_bytes, 3 * slab_size);
    }

    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(buffer_ids), 0);
    std::free(buffer);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, DynamicMountApisDoNotSplitRdma) {
    const size_t slab_size = facebook::cachelib::Slab::kSize;
    ScopedMaxMrSize limit(4 * slab_size);
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real("localhost:17816", "P2PHANDSHAKE", 0, 0,
                                     "tcp", "", master_address_),
              0);

    std::vector<std::string> allocated_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(
                  6 * slab_size, "rdma", "", allocated_ids, &allocated_size),
              0);
    ASSERT_EQ(allocated_ids.size(), 1u);

    const std::string path = CreateTempSegmentFile(6 * slab_size);
    ASSERT_FALSE(path.empty());
    std::vector<std::string> mounted_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, 6 * slab_size, "rdma", "",
                                       mounted_ids),
              0);
    ASSERT_EQ(mounted_ids.size(), 1u);

    void* buffer = std::aligned_alloc(slab_size, 6 * slab_size);
    ASSERT_NE(buffer, nullptr);
    std::vector<std::string> buffer_ids;
    ASSERT_EQ(
        py_client_->mountSegment(buffer, 6 * slab_size, "rdma", "", buffer_ids),
        0);
    ASSERT_EQ(buffer_ids.size(), 1u);

    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    ASSERT_EQ(details->size(), 3u);
    for (const auto& detail : *details) {
        EXPECT_EQ(detail.size_bytes, 6 * slab_size);
    }

    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(buffer_ids), 0);
    std::free(buffer);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, AllocateAndMountSegmentRejectsOverflowSize) {
    StartMasterAndSetupClient();

    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;

    EXPECT_NE(py_client_->allocateAndMountSegment(
                  std::numeric_limits<size_t>::max(), FLAGS_protocol, "",
                  segment_ids, &allocated_size),
              0);
    EXPECT_TRUE(segment_ids.empty());
    EXPECT_EQ(allocated_size, 0);
}

TEST_F(RealClientTest, AllocateAndMountSegmentFreesOnTearDown) {
    StartMasterAndSetupClient();

    std::vector<std::string> segment_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(py_client_->allocateAndMountSegment(1, FLAGS_protocol, "",
                                                  segment_ids, &allocated_size),
              0);
    ASSERT_FALSE(segment_ids.empty());
    EXPECT_GT(allocated_size, 0);

    EXPECT_EQ(py_client_->tearDownAll(), 0);

    GLogMuter muter;
    EXPECT_NE(py_client_->unmountAndFreeSegment(segment_ids), 0);
}

TEST_F(RealClientTest, MountAndAllocateUnmountApisRejectForeignSegments) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> allocated_segment_ids;
    size_t allocated_size = 0;

    ASSERT_EQ(
        py_client_->allocateAndMountSegment(
            1, FLAGS_protocol, "", allocated_segment_ids, &allocated_size),
        0);
    ASSERT_FALSE(allocated_segment_ids.empty());
    EXPECT_NE(py_client_->unmountSegment(allocated_segment_ids), 0);
    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_segment_ids), 0);

    std::string path = CreateTempSegmentFile(slab_size);
    ASSERT_FALSE(path.empty());

    std::vector<std::string> mounted_segment_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, slab_size, FLAGS_protocol, "",
                                       mounted_segment_ids),
              0);
    ASSERT_FALSE(mounted_segment_ids.empty());
    EXPECT_NE(py_client_->unmountAndFreeSegment(mounted_segment_ids), 0);
    EXPECT_EQ(py_client_->unmountSegment(mounted_segment_ids), 0);

    EXPECT_EQ(std::remove(path.c_str()), 0);
}

TEST_F(RealClientTest, MountAndAllocateUnmountApisAcceptGracePeriod) {
    StartMasterAndSetupClient();

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    std::vector<std::string> allocated_segment_ids;
    size_t allocated_size = 0;
    ASSERT_EQ(
        py_client_->allocateAndMountSegment(
            1, FLAGS_protocol, "", allocated_segment_ids, &allocated_size),
        0);
    ASSERT_FALSE(allocated_segment_ids.empty());
    EXPECT_EQ(py_client_->unmountAndFreeSegment(allocated_segment_ids, 1), 0);

    std::string path = CreateTempSegmentFile(slab_size);
    ASSERT_FALSE(path.empty());

    std::vector<std::string> mounted_segment_ids;
    ASSERT_EQ(py_client_->mountSegment(path, 0, slab_size, FLAGS_protocol, "",
                                       mounted_segment_ids),
              0);
    ASSERT_FALSE(mounted_segment_ids.empty());
    EXPECT_EQ(py_client_->unmountSegment(mounted_segment_ids, 1), 0);

    EXPECT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(std::remove(path.c_str()), 0);
}

// Test basic Put and Get operations
TEST_F(RealClientTest, BasicPutGetOperations) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string test_data = "Hello, RealClient!";
    const std::string key = "test_key_realclient";

    // Test Put operation using span
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";

    // Test Get operation using buffer handle
    auto buffer_handle = py_client_->get_buffer(key);
    ASSERT_TRUE(buffer_handle != nullptr) << "Get buffer should succeed";
    EXPECT_EQ(buffer_handle->size(), test_data.size())
        << "Buffer size should match";

    // Verify the data
    std::string retrieved_data(static_cast<const char*>(buffer_handle->ptr()),
                               buffer_handle->size());
    EXPECT_EQ(retrieved_data, test_data)
        << "Retrieved data should match original";

    // Test isExist
    int exist_result = py_client_->isExist(key);
    EXPECT_EQ(exist_result, 1) << "Key should exist";
}

TEST_F(RealClientTest, GetIntoAcceptsSubrangeOfLocalRegisteredBuffer) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "local_buffer_subrange_key";
    const std::string test_data = "shared-local-buffer-read";
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    auto local_alloc =
        py_client_->client_buffer_allocator_->allocate(test_data.size() + 32);
    ASSERT_TRUE(local_alloc.has_value());
    BufferHandle handle = std::move(*local_alloc);
    auto* dst = static_cast<char*>(handle.ptr()) + 16;
    std::memset(handle.ptr(), 0, handle.size());

    auto bytes_read = py_client_->get_into(key, dst, test_data.size());
    ASSERT_EQ(bytes_read, static_cast<int64_t>(test_data.size()));
    EXPECT_EQ(std::string(dst, test_data.size()), test_data);
}

TEST_F(RealClientTest, RangedSnapshotPreservesPayloadAcrossSameSizeUpsert) {
    StartMasterAndSetupClient();
    const std::string key = "ranged_snapshot_upsert";
    const std::string original(32, 'A');
    const std::string replacement(32, 'B');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(original)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    // Two candidates exercise fragment splitting when affinity is enabled.
    auto replicas = queries[0]->replicas;
    auto alias = replicas.front();
    ++alias.id;
    replicas.push_back(std::move(alias));
    snapshot.emplace(key,
                     QueryResult(std::move(replicas), queries[0]->lease_timeout,
                                 queries[0]->object_checksum));
    auto destination = py_client_->allocate_client_buffer(original.size());
    ASSERT_TRUE(destination.has_value());
    auto read = [&](size_t offset, size_t size) {
        return py_client_->get_into_ranges_from_snapshot(
            {destination->ptr()}, {{key}}, {{{offset}}}, {{{offset}}},
            {{{size}}}, snapshot);
    };

    // Pause between prefix and payload, then replace the same-size object.
    EXPECT_EQ(read(0, 4),
              (std::vector<std::vector<std::vector<int64_t>>>{{{4}}}));
    ASSERT_EQ(py_client_->upsert(key, std::span<const char>(replacement)), 0);
    EXPECT_EQ(py_client_->get_into_ranges_from_snapshot(
                  {destination->ptr()}, {{key}}, {{{4, 12}}}, {{{4, 12}}},
                  {{{8, 20}}}, snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{8, 20}}}));
    EXPECT_EQ(std::string(static_cast<char*>(destination->ptr()), 32),
              original);
    auto current = py_client_->get_buffer(key);
    ASSERT_NE(current, nullptr);
    EXPECT_EQ(std::string(static_cast<char*>(current->ptr()), current->size()),
              replacement);
}

TEST_F(RealClientTest, RangedSnapshotDoesNotRefreshExpiredOrMissingEntries) {
    StartMasterAndSetupClient();
    const std::string key = "ranged_snapshot_expired";
    const std::string data(32, 'A');
    ASSERT_EQ(py_client_->put(key, std::span<const char>(data)), 0);
    auto queries = py_client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1);
    ASSERT_TRUE(queries[0].has_value());
    PyClient::QueryResultCache snapshot;
    snapshot.emplace(
        key, QueryResult(
                 std::vector<Replica::Descriptor>(queries[0]->replicas),
                 std::chrono::steady_clock::now() - std::chrono::seconds(1)));
    auto destination = py_client_->allocate_client_buffer(data.size());
    ASSERT_TRUE(destination.has_value());
    auto read = [&]() {
        return py_client_->get_into_ranges_from_snapshot(
            {destination->ptr()}, {{key}}, {{{0}}}, {{{4}}}, {{{4}}}, snapshot);
    };
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::LEASE_EXPIRED)}}}));
    // The existing cache API still allows refresh for independent reads.
    EXPECT_EQ(py_client_->get_into_ranges({destination->ptr()}, {{key}},
                                          {{{0}}}, {{{4}}}, {{{4}}}, &snapshot),
              (std::vector<std::vector<std::vector<int64_t>>>{{{4}}}));
    snapshot.clear();
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::INVALID_PARAMS)}}}));
    snapshot.emplace(key, tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    EXPECT_EQ(read(), (std::vector<std::vector<std::vector<int64_t>>>{
                          {{toInt(ErrorCode::OBJECT_NOT_FOUND)}}}));
}

TEST_F(RealClientTest,
       GetIntoRangesBatchesUniqueColdKeysAndSkipsRedundantRefresh) {
    StartMasterAndSetupClient();
    constexpr size_t kNumKeys = 32;
    constexpr size_t kObjSize = 64;
    std::vector<std::string> keys;
    keys.reserve(kNumKeys);
    for (size_t i = 0; i < kNumKeys; ++i) {
        keys.push_back("ranged_batch_key_" + std::to_string(i));
        std::string payload(kObjSize, static_cast<char>('a' + (i % 26)));
        ASSERT_EQ(py_client_->put(keys.back(), std::span<const char>(payload)),
                  0);
    }

    std::string dst0(kNumKeys * 16, '.');
    std::string dst1(kNumKeys * 16, '.');
    ASSERT_EQ(py_client_->register_buffer(dst0.data(), dst0.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst1.data(), dst1.size()), 0);

    // Build two valid buffers reading overlapping unique keys, plus a
    // malformed group and a null buffer whose keys must not trigger RPCs.
    std::vector<void*> buffers = {dst0.data(), dst1.data(), nullptr};
    std::vector<std::vector<std::string>> all_keys(3);
    std::vector<std::vector<std::vector<size_t>>> all_dst(3), all_src(3),
        all_sz(3);
    for (size_t i = 0; i < kNumKeys; ++i) {
        all_keys[0].push_back(keys[i]);
        all_dst[0].push_back({i * 16});
        all_src[0].push_back({8});
        all_sz[0].push_back({16});

        all_keys[1].push_back(keys[i]);
        all_dst[1].push_back({i * 16});
        all_src[1].push_back({24});
        all_sz[1].push_back({16});
    }
    all_keys[0].push_back("malformed_unqueried_key");
    all_dst[0].push_back({0, 8});
    all_src[0].push_back({0});
    all_sz[0].push_back({4});
    all_keys[2].push_back("null_buf_unqueried_key");
    all_dst[2].push_back({0});
    all_src[2].push_back({0});
    all_sz[2].push_back({4});

    auto& metrics = MasterMetricManager::instance();
    const int64_t q_before = metrics.get_get_replica_list_requests();
    const int64_t bq_before = metrics.get_batch_get_replica_list_requests();
    const int64_t bq_items_before = metrics.get_batch_get_replica_list_items();

    auto res = py_client_->get_into_ranges(buffers, all_keys, all_dst, all_src,
                                           all_sz, nullptr);

    EXPECT_EQ(metrics.get_get_replica_list_requests() - q_before, 0);
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests() - bq_before, 1);
    EXPECT_EQ(metrics.get_batch_get_replica_list_items() - bq_items_before,
              static_cast<int64_t>(kNumKeys));

    ASSERT_EQ(res.size(), 3u);
    for (size_t i = 0; i < kNumKeys; ++i) {
        EXPECT_EQ(res[0][i], (std::vector<int64_t>{16}));
        EXPECT_EQ(res[1][i], (std::vector<int64_t>{16}));
        const std::string expected(16, static_cast<char>('a' + (i % 26)));
        EXPECT_EQ(dst0.substr(i * 16, 16), expected);
        EXPECT_EQ(dst1.substr(i * 16, 16), expected);
    }
    EXPECT_LT(res[0][kNumKeys][0], 0);
    EXPECT_LT(res[2][0][0], 0);

    // Snapshot mode with mixed cache states must issue strictly 0 master RPCs.
    auto fresh = py_client_->batch_query({keys[0]});
    ASSERT_EQ(fresh.size(), 1u);
    ASSERT_TRUE(fresh[0].has_value());
    PyClient::QueryResultCache snap;
    snap.emplace(keys[0], *fresh[0]);
    snap.emplace(keys[1], tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    snap.emplace(
        keys[2],
        QueryResult(
            std::vector<Replica::Descriptor>(fresh[0]->replicas),
            std::chrono::steady_clock::now() - std::chrono::seconds(1)));

    const int64_t snap_q_before = metrics.get_get_replica_list_requests();
    const int64_t snap_bq_before =
        metrics.get_batch_get_replica_list_requests();
    auto snap_res = py_client_->get_into_ranges_from_snapshot(
        {dst0.data()}, {{keys[0], keys[1], keys[2], keys[3]}},
        {{{0}, {16}, {32}, {48}}}, {{{0}, {0}, {0}, {0}}},
        {{{16}, {16}, {16}, {16}}}, snap);
    EXPECT_EQ(metrics.get_get_replica_list_requests() - snap_q_before, 0);
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests() - snap_bq_before,
              0);
    EXPECT_EQ(snap_res[0][0], (std::vector<int64_t>{16}));
    EXPECT_EQ(snap_res[0][1],
              (std::vector<int64_t>{toInt(ErrorCode::OBJECT_NOT_FOUND)}));
    EXPECT_EQ(snap_res[0][2],
              (std::vector<int64_t>{toInt(ErrorCode::LEASE_EXPIRED)}));
    EXPECT_EQ(snap_res[0][3],
              (std::vector<int64_t>{toInt(ErrorCode::INVALID_PARAMS)}));

    // Caller-cached entries with allow_query_refresh=true must still renew
    // before transfer submission because their original fetch time is unknown.
    PyClient::QueryResultCache caller_cache;
    caller_cache.emplace(keys[0], *fresh[0]);
    const int64_t cache_q_before = metrics.get_get_replica_list_requests();
    const int64_t cache_bq_before =
        metrics.get_batch_get_replica_list_requests();
    const int64_t cache_bq_items_before =
        metrics.get_batch_get_replica_list_items();
    auto cache_res = py_client_->get_into_ranges(
        {dst0.data()}, {{keys[0]}}, {{{0}}}, {{{0}}}, {{{16}}}, &caller_cache);
    EXPECT_EQ(cache_res[0][0], (std::vector<int64_t>{16}));
    EXPECT_EQ(metrics.get_get_replica_list_requests() - cache_q_before, 0);
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests() - cache_bq_before,
              1);
    EXPECT_EQ(
        metrics.get_batch_get_replica_list_items() - cache_bq_items_before, 1);

    ASSERT_EQ(py_client_->unregister_buffer(dst0.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst1.data()), 0);
}

TEST_F(RealClientTest,
       GetIntoRangesColdLocalDiskKeysBatchQueryWithoutPerKeyQueries) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ranged_cold_disk_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    constexpr int kLeaseMs = 1500;
    const std::string owner = "localhost:17961";
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);

    constexpr size_t kNumKeys = 4;
    constexpr size_t kObjSize = 64 * 1024;
    std::vector<std::string> keys;
    std::vector<std::string> values;
    keys.reserve(kNumKeys);
    values.reserve(kNumKeys);
    for (size_t i = 0; i < kNumKeys; ++i) {
        keys.push_back("ranged_cold_disk_key_" + std::to_string(i));
        values.emplace_back(kObjSize, static_cast<char>('A' + i));
    }
    ASSERT_TRUE(PutDiskOnly(*py_client_, owner, keys, values, kLeaseMs));

    std::string dst0(kNumKeys * 64, '.');
    std::string dst1(kNumKeys * 64, '.');
    ASSERT_EQ(py_client_->register_buffer(dst0.data(), dst0.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst1.data(), dst1.size()), 0);

    std::vector<void*> buffers = {dst0.data(), dst1.data()};
    std::vector<std::vector<std::string>> all_keys(2, keys);
    std::vector<std::vector<std::vector<size_t>>> all_dst(2), all_src(2),
        all_sz(2);
    for (size_t i = 0; i < kNumKeys; ++i) {
        all_dst[0].push_back({i * 64});
        all_src[0].push_back({128});
        all_sz[0].push_back({64});

        all_dst[1].push_back({i * 64});
        all_src[1].push_back({256});
        all_sz[1].push_back({64});
    }

    auto& metrics = MasterMetricManager::instance();
    const int64_t q_before = metrics.get_get_replica_list_requests();
    const int64_t bq_before = metrics.get_batch_get_replica_list_requests();
    const int64_t bq_items_before = metrics.get_batch_get_replica_list_items();

    auto res = py_client_->get_into_ranges(buffers, all_keys, all_dst, all_src,
                                           all_sz, nullptr);

    EXPECT_EQ(metrics.get_get_replica_list_requests() - q_before, 0);
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests() - bq_before, 1);
    EXPECT_EQ(metrics.get_batch_get_replica_list_items() - bq_items_before,
              static_cast<int64_t>(kNumKeys));
    ASSERT_EQ(res.size(), 2u);
    for (size_t i = 0; i < kNumKeys; ++i) {
        EXPECT_EQ(res[0][i], (std::vector<int64_t>{64}));
        EXPECT_EQ(res[1][i], (std::vector<int64_t>{64}));
        const std::string expected(64, static_cast<char>('A' + i));
        EXPECT_EQ(dst0.substr(i * 64, 64), expected);
        EXPECT_EQ(dst1.substr(i * 64, 64), expected);
    }

    ASSERT_EQ(py_client_->unregister_buffer(dst0.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst1.data()), 0);
}

TEST_F(RealClientTest,
       GetIntoRangesCallerCacheRebuildsOnForceReplaceAndFailsOnDelete) {
    StartMasterAndSetupClient();
    const std::string key_replaced = "ranged_caller_cache_replaced";
    const std::string key_deleted = "ranged_caller_cache_deleted";
    const std::string old_payload(64, 'A');
    const std::string new_payload(64, 'Z');
    const std::string deleted_payload(64, 'D');
    ASSERT_EQ(py_client_->put(key_replaced, std::span<const char>(old_payload)),
              0);
    ASSERT_EQ(
        py_client_->put(key_deleted, std::span<const char>(deleted_payload)),
        0);

    auto queried = py_client_->batch_query({key_replaced, key_deleted});
    ASSERT_EQ(queried.size(), 2u);
    ASSERT_TRUE(queried[0].has_value());
    ASSERT_TRUE(queried[1].has_value());
    PyClient::QueryResultCache caller_cache;
    caller_cache.emplace(key_replaced, *queried[0]);
    caller_cache.emplace(key_deleted, *queried[1]);

    // Force-remove ignores active leases: replace one key with a new replica
    // and delete the other before get_into_ranges runs with the stale cache.
    ASSERT_EQ(py_client_->remove(key_replaced, /*force=*/true), 0);
    ASSERT_EQ(py_client_->put(key_replaced, std::span<const char>(new_payload)),
              0);
    ASSERT_EQ(py_client_->remove(key_deleted, /*force=*/true), 0);

    std::string dst(64, '.');
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);
    auto res = py_client_->get_into_ranges(
        {dst.data()}, {{key_replaced, key_deleted}}, {{{0}, {32}}},
        {{{0}, {0}}}, {{{16}, {16}}}, &caller_cache);
    ASSERT_EQ(res.size(), 1u);
    ASSERT_EQ(res[0].size(), 2u);
    EXPECT_EQ(res[0][0], (std::vector<int64_t>{16}));
    EXPECT_EQ(dst.substr(0, 16), std::string(16, 'Z'));
    EXPECT_EQ(res[0][1],
              (std::vector<int64_t>{toInt(ErrorCode::OBJECT_NOT_FOUND)}));
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest,
       GetIntoRangesRenewsMemoryAfterSlowBlockingReadsAndTrimsFinishedKeys) {
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_ranged_slow_disk_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    constexpr int kLeaseMs = 100;
    const std::string owner = "localhost:17962";
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);

    constexpr size_t kDiskObjSize = 256 * 1024;
    constexpr size_t kSlowChunkSize = 128 * 1024;
    ReplicateConfig dfs_config;
    dfs_config.replica_num = 1;
    dfs_config.dfs_replica_num = 1;

    const std::string key_finished = "ranged_trim_finished_disk";
    const std::string key_slow = "ranged_trim_slow_disk";
    const std::string key_calib = "ranged_trim_calib_disk";
    const std::string key_mem_before = "ranged_before_slow_disk_mem";
    const std::string key_mem_after = "ranged_after_slow_disk_mem";

    std::string finished_payload(kDiskObjSize, 'F');
    std::string slow_payload(kDiskObjSize, 'S');
    std::string calib_payload(kDiskObjSize, 'C');
    std::string mem_before_payload(64, 'B');
    std::string mem_after_payload(64, 'M');
    ASSERT_EQ(py_client_->put(key_slow, slow_payload, dfs_config), 0);
    ASSERT_EQ(py_client_->put(key_calib, calib_payload, dfs_config), 0);
    ASSERT_EQ(
        py_client_->batch_replica_clear({key_slow, key_calib}, owner).size(),
        2u);
    ASSERT_EQ(py_client_->put(key_mem_before,
                              std::span<const char>(mem_before_payload)),
              0);
    ASSERT_EQ(py_client_->put(key_mem_after,
                              std::span<const char>(mem_after_payload)),
              0);

    std::string dst_small(192, '.');
    std::string dst_slow(kSlowChunkSize, '.');
    ASSERT_EQ(py_client_->register_buffer(dst_small.data(), dst_small.size()),
              0);
    ASSERT_EQ(py_client_->register_buffer(dst_slow.data(), dst_slow.size()), 0);

    // Warm the DFS read path, then measure the marginal cost per partial DFS
    // read by subtracting a 1-range baseline (which includes fixed RPC cost)
    // from a 33-range batch so slow_ranges reliably exceeds the short TTL.
    constexpr size_t kCalibExtraRanges = 32;
    std::vector<size_t> calib1_dst(1, 0), calib1_src(1, 0),
        calib1_sz(1, kSlowChunkSize);
    std::vector<size_t> calib33_dst(1 + kCalibExtraRanges, 0),
        calib33_src(1 + kCalibExtraRanges, 0),
        calib33_sz(1 + kCalibExtraRanges, kSlowChunkSize);
    (void)py_client_->get_into_ranges({dst_slow.data()}, {{key_calib}},
                                      {{calib33_dst}}, {{calib33_src}},
                                      {{calib33_sz}}, nullptr);
    const auto base_start = std::chrono::steady_clock::now();
    auto base_res = py_client_->get_into_ranges(
        {dst_slow.data()}, {{key_calib}}, {{calib1_dst}}, {{calib1_src}},
        {{calib1_sz}}, nullptr);
    const auto base_us = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - base_start)
                             .count();
    ASSERT_EQ(base_res.size(), 1u);
    ASSERT_EQ(base_res[0][0].size(), 1u);

    const auto calib_start = std::chrono::steady_clock::now();
    auto calib_res = py_client_->get_into_ranges(
        {dst_slow.data()}, {{key_calib}}, {{calib33_dst}}, {{calib33_src}},
        {{calib33_sz}}, nullptr);
    const auto calib_us = std::chrono::duration_cast<std::chrono::microseconds>(
                              std::chrono::steady_clock::now() - calib_start)
                              .count();
    ASSERT_EQ(calib_res.size(), 1u);
    ASSERT_EQ(calib_res[0][0].size(), 1 + kCalibExtraRanges);
    const int64_t marginal_us = std::max<int64_t>(1, calib_us - base_us);
    size_t slow_ranges = std::clamp<size_t>(
        static_cast<size_t>((kCalibExtraRanges * (kLeaseMs * 4000LL)) /
                            marginal_us),
        64, 65536);

    int64_t elapsed_ms = 0;
    std::string tested_finished_key;
    for (int attempt = 0; attempt < 3; ++attempt) {
        tested_finished_key = key_finished + "_" + std::to_string(attempt);
        ASSERT_EQ(
            py_client_->put(tested_finished_key, finished_payload, dfs_config),
            0);
        ASSERT_EQ(py_client_->batch_replica_clear({tested_finished_key}, owner)
                      .size(),
                  1u);
        std::vector<size_t> slow_dst(slow_ranges, 0);
        std::vector<size_t> slow_src(slow_ranges, 0);
        std::vector<size_t> slow_sz(slow_ranges, kSlowChunkSize);

        const auto start = std::chrono::steady_clock::now();
        auto res = py_client_->get_into_ranges(
            {dst_small.data(), dst_slow.data(), dst_small.data()},
            {{tested_finished_key, key_mem_before},
             {key_slow},
             {key_mem_after}},
            {{{0}, {128}}, {slow_dst}, {{64}}}, {{{0}, {0}}, {slow_src}, {{0}}},
            {{{64}, {64}}, {slow_sz}, {{64}}}, nullptr);
        elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                         std::chrono::steady_clock::now() - start)
                         .count();

        ASSERT_EQ(res.size(), 3u);
        EXPECT_EQ(res[0][0], (std::vector<int64_t>{64}));
        EXPECT_EQ(dst_small.substr(0, 64), std::string(64, 'F'));
        EXPECT_EQ(res[0][1], (std::vector<int64_t>{64}));
        EXPECT_EQ(dst_small.substr(128, 64), std::string(64, 'B'));
        ASSERT_EQ(res[1][0].size(), slow_ranges);
        for (int64_t bytes : res[1][0]) {
            EXPECT_EQ(bytes, static_cast<int64_t>(kSlowChunkSize));
        }
        EXPECT_EQ(res[2][0], (std::vector<int64_t>{64}));
        EXPECT_EQ(dst_small.substr(64, 64), std::string(64, 'M'));

        if (elapsed_ms >= kLeaseMs + 20) break;
        slow_ranges = std::min<size_t>(slow_ranges * 2, 131072);
    }

    // Hard-assert the blocking read lasted past the lease TTL so we genuinely
    // exercised both scatter renewals (before and after slow blocking I/O) and
    // trimming of the finished key.
    ASSERT_GE(elapsed_ms, kLeaseMs + 20);
    EXPECT_EQ(py_client_->remove(tested_finished_key), 0);

    ASSERT_EQ(py_client_->unregister_buffer(dst_small.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_slow.data()), 0);
}

TEST_F(RealClientTest, GetIntoRangesRetiredScatterSourceKeepsOriginalDeadline) {
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_ranged_retired_src_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    constexpr int kLeaseMs = 600;
    const std::string owner = "localhost:17963";
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);

    constexpr size_t kDiskObjSize = 512 * 1024;
    constexpr size_t kSlowChunkSize = 256 * 1024;
    ReplicateConfig dfs_config;
    dfs_config.replica_num = 1;
    dfs_config.dfs_replica_num = 1;

    const std::string key_slow = "ranged_retired_slow_disk";
    const std::string key_calib = "ranged_retired_calib_disk";
    std::string slow_payload(kDiskObjSize, 'S');
    std::string calib_payload(kDiskObjSize, 'C');
    ASSERT_EQ(py_client_->put(key_slow, slow_payload, dfs_config), 0);
    ASSERT_EQ(py_client_->put(key_calib, calib_payload, dfs_config), 0);
    ASSERT_EQ(
        py_client_->batch_replica_clear({key_slow, key_calib}, owner).size(),
        2u);

    std::string dst_mem(128, '.');
    std::string dst_slow(kSlowChunkSize, '.');
    ASSERT_EQ(py_client_->register_buffer(dst_mem.data(), dst_mem.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst_slow.data(), dst_slow.size()), 0);

    // Calibrate marginal DFS range cost to target ~70% of kLeaseMs (past
    // refresh_at at 50% yet safely before the original expires_at at 100%).
    constexpr size_t kCalibExtraRanges = 32;
    std::vector<size_t> calib1_dst(1, 0), calib1_src(1, 0),
        calib1_sz(1, kSlowChunkSize);
    std::vector<size_t> calib33_dst(1 + kCalibExtraRanges, 0),
        calib33_src(1 + kCalibExtraRanges, 0),
        calib33_sz(1 + kCalibExtraRanges, kSlowChunkSize);
    (void)py_client_->get_into_ranges({dst_slow.data()}, {{key_calib}},
                                      {{calib33_dst}}, {{calib33_src}},
                                      {{calib33_sz}}, nullptr);
    const auto base_start = std::chrono::steady_clock::now();
    auto base_res = py_client_->get_into_ranges(
        {dst_slow.data()}, {{key_calib}}, {{calib1_dst}}, {{calib1_src}},
        {{calib1_sz}}, nullptr);
    const auto base_us = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - base_start)
                             .count();
    ASSERT_EQ(base_res.size(), 1u);
    const auto calib_start = std::chrono::steady_clock::now();
    auto calib_res = py_client_->get_into_ranges(
        {dst_slow.data()}, {{key_calib}}, {{calib33_dst}}, {{calib33_src}},
        {{calib33_sz}}, nullptr);
    const auto calib_us = std::chrono::duration_cast<std::chrono::microseconds>(
                              std::chrono::steady_clock::now() - calib_start)
                              .count();
    ASSERT_EQ(calib_res.size(), 1u);
    const int64_t marginal_us = std::max<int64_t>(1, calib_us - base_us);
    constexpr int64_t kTargetWithinDeadlineMs = (kLeaseMs * 70) / 100;
    constexpr size_t kMaxSlowRanges = 524288;
    size_t slow_ranges = std::clamp<size_t>(
        static_cast<size_t>(
            (kCalibExtraRanges * kTargetWithinDeadlineMs * 1000LL) /
            marginal_us),
        64, kMaxSlowRanges);

    auto& metrics = MasterMetricManager::instance();
    const std::string original(64, 'A');
    const std::string replacement(64, 'B');

    struct RunResult {
        std::vector<std::vector<std::vector<int64_t>>> res;
        int64_t elapsed_ms = 0;
        int64_t bq_before = 0;
        int64_t bq_after_upsert = 0;
        int64_t bq_after_call = 0;
        int upsert_rc = -1;
        bool observed_upfront_bq = false;
    };
    auto run_with_mid_call_upsert = [&](const std::string& key_mem,
                                        size_t ranges) -> RunResult {
        RunResult out;
        EXPECT_EQ(py_client_->put(key_mem, std::span<const char>(original)), 0);
        std::fill(dst_mem.begin(), dst_mem.end(), '.');
        std::vector<size_t> slow_dst(ranges, 0);
        std::vector<size_t> slow_src(ranges, 0);
        std::vector<size_t> slow_sz(ranges, kSlowChunkSize);

        out.bq_before = metrics.get_batch_get_replica_list_requests();
        std::atomic<bool> call_done{false};
        std::thread upsert_thread([&]() {
            const auto wait_deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(5);
            while (!call_done.load(std::memory_order_acquire) &&
                   std::chrono::steady_clock::now() < wait_deadline) {
                if (metrics.get_batch_get_replica_list_requests() >
                    out.bq_before) {
                    out.observed_upfront_bq = true;
                    break;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
            if (!out.observed_upfront_bq) return;
            // Allow the in-proc upfront BatchQuery response to complete and
            // plan the first memory group before replacing the replica.
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            out.upsert_rc =
                py_client_->upsert(key_mem, std::span<const char>(replacement));
            out.bq_after_upsert = metrics.get_batch_get_replica_list_requests();
        });

        const auto start = std::chrono::steady_clock::now();
        // Buffer 0 plans key_mem with the original replica before slow DFS I/O;
        // Buffer 2 plans key_mem again after renewal sees the upserted replica.
        out.res = py_client_->get_into_ranges(
            {dst_mem.data(), dst_slow.data(), dst_mem.data()},
            {{key_mem}, {key_slow}, {key_mem}}, {{{0}}, {slow_dst}, {{64}}},
            {{{0}}, {slow_src}, {{0}}}, {{{64}}, {slow_sz}, {{64}}}, nullptr);
        out.elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
        call_done.store(true, std::memory_order_release);
        upsert_thread.join();
        out.bq_after_call = metrics.get_batch_get_replica_list_requests();
        return out;
    };

    // Phase 1: renewal sees the replaced replica past refresh_at, while the
    // original deadline is still live. The first scatter read must succeed on
    // the retired source ('A') and the post-renewal group must read the new
    // replica ('B'), proving renewal observed the upsert without failing the
    // retired source early.
    bool verified_before_deadline = false;
    for (int attempt = 0; attempt < 5; ++attempt) {
        const std::string key_mem =
            "ranged_retired_live_" + std::to_string(attempt);
        auto run = run_with_mid_call_upsert(key_mem, slow_ranges);
        ASSERT_TRUE(run.observed_upfront_bq);
        ASSERT_EQ(run.upsert_rc, 0);
        ASSERT_EQ(run.res.size(), 3u);

        const bool upsert_before_renewal =
            run.bq_after_upsert == run.bq_before + 1;
        const bool renewed_during_call = run.bq_after_call >= run.bq_before + 2;
        if (upsert_before_renewal && renewed_during_call &&
            run.elapsed_ms >= kLeaseMs / 2 + 50 &&
            run.elapsed_ms < kLeaseMs - 80) {
            EXPECT_EQ(run.res[0][0], (std::vector<int64_t>{64}));
            EXPECT_EQ(dst_mem.substr(0, 64), original);
            EXPECT_EQ(run.res[2][0], (std::vector<int64_t>{64}));
            EXPECT_EQ(dst_mem.substr(64, 64), replacement);
            verified_before_deadline = true;
            break;
        }
        // Proportional scaling toward the window midpoint avoids 2x/0.5x
        // oscillation around [0.5*TTL, TTL).
        const int64_t observed_ms = std::max<int64_t>(1, run.elapsed_ms);
        size_t next_ranges = static_cast<size_t>(
            (static_cast<int64_t>(slow_ranges) * kTargetWithinDeadlineMs) /
            observed_ms);
        if (next_ranges == slow_ranges) {
            next_ranges = run.elapsed_ms < kTargetWithinDeadlineMs
                              ? slow_ranges + 16
                              : std::max<size_t>(16, slow_ranges / 2);
        }
        slow_ranges = std::clamp<size_t>(next_ranges, 16, kMaxSlowRanges);
    }
    ASSERT_TRUE(verified_before_deadline);

    // Phase 2: once slow DFS I/O pushes completion past the original deadline,
    // the retired source must NOT have been renewed and must fail with
    // LEASE_EXPIRED, while the post-renewal group reading the new replica
    // continues to succeed.
    size_t expired_ranges =
        std::clamp<size_t>((slow_ranges * 22) / 10, 64, kMaxSlowRanges);
    bool verified_past_deadline = false;
    for (int attempt = 0; attempt < 4; ++attempt) {
        const std::string key_mem =
            "ranged_retired_expired_" + std::to_string(attempt);
        auto run = run_with_mid_call_upsert(key_mem, expired_ranges);
        ASSERT_TRUE(run.observed_upfront_bq);
        ASSERT_EQ(run.upsert_rc, 0);
        ASSERT_EQ(run.res.size(), 3u);

        if (run.bq_after_upsert == run.bq_before + 1 &&
            run.bq_after_call >= run.bq_before + 2 &&
            run.elapsed_ms >= kLeaseMs + 100) {
            EXPECT_EQ(run.res[0][0],
                      (std::vector<int64_t>{toInt(ErrorCode::LEASE_EXPIRED)}));
            EXPECT_EQ(run.res[2][0], (std::vector<int64_t>{64}));
            EXPECT_EQ(dst_mem.substr(64, 64), replacement);
            verified_past_deadline = true;
            break;
        }
        expired_ranges = std::min<size_t>(expired_ranges * 2, kMaxSlowRanges);
    }
    ASSERT_TRUE(verified_past_deadline);

    ASSERT_EQ(py_client_->unregister_buffer(dst_mem.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_slow.data()), 0);
}

// Test Get Operation will fail if the lease has expired.
// Set the lease time to 1ms and use large data size to ensure the lease will
// expire.
TEST_F(RealClientTest, GetWithLeaseTimeOut) {
    // Start in-proc master
    const uint64_t kv_lease_ttl_ = 1;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               512 * 1024 * 1024, 512 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const size_t data_size = 256 * 1024 * 1024;  // 256MB
    std::string test_data(data_size, 'A');       // Fill with 'A' characters
    // Register buffers for zero-copy operations
    int reg_result =
        py_client_->register_buffer(test_data.data(), test_data.size());
    EXPECT_EQ(reg_result, 0) << "Buffer registration should succeed";

    // Test Single Get Operation
    {
        const std::string key = "test_key_realclient";

        // Put the data
        std::span<const char> data_span(test_data.data(), test_data.size());
        ReplicateConfig config;
        config.replica_num = 1;

        int put_result = py_client_->put(key, data_span, config);
        EXPECT_EQ(put_result, 0) << "Put operation should succeed";

        // Test Get operation using buffer handle
        auto buffer_handle = py_client_->get_buffer(key);
        ASSERT_TRUE(buffer_handle == nullptr) << "Get buffer should fail";

        // Test Get operation using buffer handle
        auto bytes_read =
            py_client_->get_into(key, test_data.data(), test_data.size());
        ASSERT_TRUE(bytes_read < 0) << "Get into should fail";

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        ASSERT_EQ(py_client_->remove(key), 0)
            << "Remove operation should succeed";
    }

    // Test Batch Get Operation
    {
        const size_t num_slices = 128;
        const size_t slice_size = data_size / num_slices;
        const std::string key_prefix = "batch_test_key_";

        // Prepare batch data
        std::vector<std::string> keys;
        std::vector<std::span<const char>> data_spans;
        std::vector<void*> buffers;
        std::vector<size_t> sizes;

        for (size_t i = 0; i < num_slices; ++i) {
            const std::string key = key_prefix + std::to_string(i);
            keys.push_back(key);

            const char* slice_data = test_data.data() + (i * slice_size);
            data_spans.emplace_back(slice_data, slice_size);
            buffers.push_back(const_cast<char*>(slice_data));
            sizes.push_back(slice_size);
        }

        // Batch Put operation
        ReplicateConfig config;
        config.replica_num = 1;
        int batch_put_result = py_client_->put_batch(keys, data_spans, config);
        EXPECT_EQ(batch_put_result, 0) << "Batch put operation should succeed";

        // Test Batch Get operation using batch_get_buffer
        std::vector<std::shared_ptr<BufferHandle>> buffer_handles;
        {
            GLogMuter muter;
            buffer_handles = py_client_->batch_get_buffer(keys);
        }
        ASSERT_EQ(buffer_handles.size(), num_slices)
            << "Should return handles for all keys";
        int fail_count = 0;
        for (size_t i = 0; i < buffer_handles.size(); ++i) {
            if (buffer_handles[i] == nullptr) {
                fail_count++;
            }
        }

        LOG(INFO) << "Batch get buffer " << fail_count << " out of "
                  << num_slices << " keys failed";
        ASSERT_NE(fail_count, 0) << "Should fail for some keys";

        // Test Batch Get operation using batch_get_into
        std::vector<int64_t> bytes_read_results;
        {
            GLogMuter muter;
            bytes_read_results =
                py_client_->batch_get_into(keys, buffers, sizes);
        }
        ASSERT_EQ(bytes_read_results.size(), num_slices)
            << "Should return results for all keys";
        fail_count = 0;
        for (size_t i = 0; i < bytes_read_results.size(); ++i) {
            if (bytes_read_results[i] < 0) {
                fail_count++;
            }
        }
        LOG(INFO) << "Batch get into " << fail_count << " out of " << num_slices
                  << " keys failed";
        ASSERT_NE(fail_count, 0) << "Should fail for some keys";

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        ASSERT_EQ(py_client_->removeAll(), num_slices)
            << "Remove operation should succeed";
    }

    // Unregister buffers
    int unreg_result = py_client_->unregister_buffer(test_data.data());
    EXPECT_EQ(unreg_result, 0) << "Buffer unregistration should succeed";
}

// Concurrent Put and Get and check if will get wrong data.
TEST_F(RealClientTest, ConcurrentPutGetWithLeaseTimeOut) {
    // Start in-proc master
    const uint64_t kv_lease_ttl_ = 1;
    const size_t segment_size = 16 * 1024 * 1024;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     segment_size, segment_size, FLAGS_protocol,
                                     rdma_devices, master_address_),
              0);

    // Test Single Get Operation with Concurrent Put
    {
        const int num_threads = 4;
        std::vector<std::thread> threads;
        std::barrier sync_barrier(num_threads);

        GLogMuter muter;

        // Start num_threads threads, each repeatedly putting their slice
        for (int thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
            threads.emplace_back([this, thread_idx, kv_lease_ttl_,
                                  &sync_barrier]() {
                const int num_iterations = 100;
                const size_t slice_size =
                    segment_size / num_threads +
                    1024;  // Ensure total size larger than segment size
                const std::string key =
                    "concurrent_test_key_" + std::to_string(thread_idx);

                std::random_device rd;
                std::mt19937 gen(rd());
                std::uniform_int_distribution<> dis_2(0, 1);
                std::uniform_int_distribution<> dis_26(0, 26);

                std::vector<char> put_data(slice_size);
                for (size_t i = 0; i < slice_size; ++i) {
                    put_data[i] = 'a' + dis_26(gen);
                }
                std::span<const char> data_span(put_data.data(),
                                                put_data.size());
                ReplicateConfig config;
                config.replica_num = 1;

                std::vector<char> get_data(slice_size);
                auto reg_result = py_client_->register_buffer(get_data.data(),
                                                              get_data.size());
                ASSERT_EQ(reg_result, 0)
                    << "Buffer registration should succeed";

                // Wait for all threads to be ready before starting iterations
                sync_barrier.arrive_and_wait();

                for (int iter = 0; iter < num_iterations; ++iter) {
                    py_client_->put(key, data_span, config);

                    // Randomly choose between get_buffer and get_into
                    if (dis_2(gen) == 0) {
                        auto buffer_handle = py_client_->get_buffer(key);
                        if (buffer_handle != nullptr) {
                            // Verify the retrieved data matches the put data
                            ASSERT_EQ(buffer_handle->size(), slice_size)
                                << "Buffer size should match for thread "
                                << thread_idx;
                            for (size_t i = 0; i < slice_size; ++i) {
                                ASSERT_EQ(static_cast<const char*>(
                                              buffer_handle->ptr())[i],
                                          put_data[i])
                                    << "Retrieved data should match put data "
                                       "for thread "
                                    << thread_idx;
                            }
                        }
                    } else {
                        auto bytes_read = py_client_->get_into(
                            key, get_data.data(), slice_size);
                        if (bytes_read > 0) {
                            // Verify the retrieved data matches the put data
                            ASSERT_EQ(bytes_read,
                                      static_cast<int64_t>(slice_size))
                                << "Bytes read should match slice size for "
                                   "thread "
                                << thread_idx;
                            for (size_t i = 0; i < slice_size; ++i) {
                                ASSERT_EQ(static_cast<const char*>(
                                              get_data.data())[i],
                                          put_data[i])
                                    << "Retrieved data should match put data "
                                       "for thread "
                                    << thread_idx;
                            }
                        }
                    }

                    // Small delay to allow lease timeout to occur
                    std::this_thread::sleep_for(
                        std::chrono::microseconds(kv_lease_ttl_));
                }

                auto unreg_result =
                    py_client_->unregister_buffer(get_data.data());
                ASSERT_EQ(unreg_result, 0)
                    << "Buffer unregistration should succeed";
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        py_client_->removeAll();
    }

    // Test Batch Get Operation with Concurrent Put
    {
        const int num_threads = 4;
        std::vector<std::thread> threads;
        std::barrier sync_barrier(num_threads);

        GLogMuter muter;

        // Start num_threads threads, each putting multiple slices
        for (int thread_idx = 0; thread_idx < num_threads; ++thread_idx) {
            threads.emplace_back([this, thread_idx, kv_lease_ttl_,
                                  &sync_barrier]() {
                const int num_slices = 32;
                const size_t slice_size =
                    segment_size / (num_threads * num_slices) + 1024;
                const size_t data_size = num_slices * slice_size;
                const int num_iterations = 100;

                std::random_device rd;
                std::mt19937 gen(rd());
                std::uniform_int_distribution<> dis_2(0, 1);
                std::uniform_int_distribution<> dis_26(0, 26);

                // Prepare put data for this thread
                ReplicateConfig config;
                config.replica_num = 1;
                std::vector<char> put_data(data_size);
                for (size_t i = 0; i < data_size; ++i) {
                    put_data[i] = 'a' + dis_26(gen);
                }
                std::span<const char> data_span(put_data.data(), data_size);
                std::vector<std::string> keys;
                std::vector<std::span<const char>> data_spans;
                std::vector<size_t> sizes;

                for (int slice_idx = 0; slice_idx < num_slices; ++slice_idx) {
                    const std::string key = "batch_concurrent_key_" +
                                            std::to_string(thread_idx) + "_" +
                                            std::to_string(slice_idx);
                    keys.push_back(key);

                    data_spans.emplace_back(
                        put_data.data() + slice_idx * slice_size, slice_size);
                    sizes.push_back(slice_size);
                }

                // Prepare get data for this thread
                std::vector<char> get_data(data_size);
                auto reg_result = py_client_->register_buffer(get_data.data(),
                                                              get_data.size());
                ASSERT_EQ(reg_result, 0)
                    << "Buffer registration should succeed";
                std::vector<void*> get_buffers(num_slices);
                for (size_t i = 0; i < num_slices; ++i) {
                    get_buffers[i] = get_data.data() + i * slice_size;
                }

                // Wait for all threads to be ready
                sync_barrier.arrive_and_wait();

                for (int iter = 0; iter < num_iterations; ++iter) {
                    py_client_->put_batch(keys, data_spans, config);

                    if (dis_2(gen) == 0) {
                        // Test Batch Get operation using batch_get_buffer
                        auto buffer_handles =
                            py_client_->batch_get_buffer(keys);
                        for (size_t i = 0; i < buffer_handles.size(); ++i) {
                            if (buffer_handles[i] != nullptr) {
                                ASSERT_EQ(buffer_handles[i]->size(), slice_size)
                                    << "Buffer size should match put data size";
                                for (size_t j = 0; j < slice_size; ++j) {
                                    ASSERT_EQ(static_cast<const char*>(
                                                  buffer_handles[i]->ptr())[j],
                                              put_data[i * slice_size + j])
                                        << "Retrieved data should match put "
                                           "data";
                                }
                            }
                        }
                    } else {
                        // Test Batch Get operation using batch_get_into
                        auto get_results = py_client_->batch_get_into(
                            keys, get_buffers, sizes);
                        for (size_t i = 0; i < get_results.size(); ++i) {
                            if (get_results[i] > 0) {
                                ASSERT_EQ(get_results[i], slice_size)
                                    << "Buffer size should match put data size";
                                for (size_t j = 0; j < slice_size; ++j) {
                                    ASSERT_EQ(static_cast<const char*>(
                                                  get_buffers[i])[j],
                                              put_data[i * slice_size + j])
                                        << "Retrieved data should match put "
                                           "data";
                                }
                            }
                        }
                    }

                    std::this_thread::sleep_for(
                        std::chrono::microseconds(kv_lease_ttl_));
                }

                // Unregister buffers
                auto unreg_result =
                    py_client_->unregister_buffer(get_data.data());
                ASSERT_EQ(unreg_result, 0)
                    << "Buffer unregistration should succeed";
            });
        }

        // Wait for all threads to complete
        for (auto& thread : threads) {
            thread.join();
        }

        // Clear the data for the next test
        std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
        py_client_->removeAll();
    }
}

TEST_F(RealClientTest, TestSetupExistTransferEngine) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    auto transfer_engine = std::make_shared<TransferEngine>("P2PHANDSHAKE");

    // The auto discover has some problems in GitHub CI, so disable it here.
    transfer_engine->setAutoDiscover(false);
    auto init_ret = transfer_engine->init("P2PHANDSHAKE", "localhost:17813");
    ASSERT_EQ(init_ret, 0) << "Transfer engine initialization should succeed";
    if (FLAGS_protocol == "tcp") {
        auto transport = transfer_engine->installTransport("tcp", nullptr);
        ASSERT_NE(transport, nullptr) << "Install transport should succeed";
    } else {
        ASSERT_TRUE(false) << "Unsupported protocol: " << FLAGS_protocol;
    }
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, rdma_devices,
                                     master_address_, transfer_engine),
              0);

    const std::string test_data = "Hello, RealClient!";
    const std::string key = "test_key_realclient";

    // Test Put operation using span
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";
}

TEST_F(RealClientTest, TestBatchPutAndGetMultiBuffers) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    std::string test_data(1000, '1');
    std::string upsert_data(1000, '2');
    std::string dst_data(1000, '0');

    // Register buffers for zero-copy operations
    int reg_result_test =
        py_client_->register_buffer(test_data.data(), test_data.size());
    ASSERT_EQ(reg_result_test, 0)
        << "Test data buffer registration should succeed";
    int reg_result_dst =
        py_client_->register_buffer(dst_data.data(), dst_data.size());
    ASSERT_EQ(reg_result_dst, 0)
        << "Dst data buffer registration should succeed";
    int reg_result_upsert =
        py_client_->register_buffer(upsert_data.data(), upsert_data.size());
    ASSERT_EQ(reg_result_upsert, 0)
        << "Upsert data buffer registration should succeed";

    std::vector<std::string> keys;
    std::vector<std::vector<void*>> all_ptrs;
    std::vector<std::vector<void*>> all_upsert_ptrs;
    std::vector<std::vector<void*>> all_dst_ptrs;
    std::vector<std::vector<size_t>> all_sizes;
    auto ptr = test_data.data();
    auto upsert_ptr = upsert_data.data();
    auto dst_ptr = dst_data.data();
    for (size_t i = 0; i < 10; i++) {
        keys.emplace_back("test_key_" + std::to_string(i));
        std::vector<void*> ptrs;
        std::vector<void*> upsert_ptrs;
        std::vector<void*> dst_ptrs;
        std::vector<size_t> sizes;
        for (size_t j = 0; j < 10; j++) {
            ptrs.emplace_back(ptr);
            upsert_ptrs.emplace_back(upsert_ptr);
            dst_ptrs.emplace_back(dst_ptr);
            sizes.emplace_back(10);
            ptr += 10;
            upsert_ptr += 10;
            dst_ptr += 10;
        }
        all_ptrs.emplace_back(ptrs);
        all_upsert_ptrs.emplace_back(upsert_ptrs);
        all_dst_ptrs.emplace_back(dst_ptrs);
        all_sizes.emplace_back(sizes);
    }

    ReplicateConfig config;
    config.prefer_alloc_in_same_node = true;
    std::vector<int> results = py_client_->batch_put_from_multi_buffers(
        keys, all_ptrs, all_sizes, config);
    for (auto result : results) {
        EXPECT_EQ(result, 0) << "Put operation should succeed";
    }
    std::vector<int> get_results = py_client_->batch_get_into_multi_buffers(
        keys, all_dst_ptrs, all_sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, 100) << "Get operation should succeed";
    }
    EXPECT_EQ(dst_data, test_data) << "Retrieved data should match original";

    std::vector<int> upsert_results =
        py_client_->batch_upsert_from_multi_buffers(keys, all_upsert_ptrs,
                                                    all_sizes, config);
    for (auto result : upsert_results) {
        EXPECT_EQ(result, 0) << "Upsert operation should succeed";
    }
    std::fill(dst_data.begin(), dst_data.end(), '0');
    get_results = py_client_->batch_get_into_multi_buffers(keys, all_dst_ptrs,
                                                           all_sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, 100) << "Get after upsert should succeed";
    }
    EXPECT_EQ(dst_data, upsert_data)
        << "Retrieved data should match upserted data";

    // Unregister buffers
    int unreg_result_test = py_client_->unregister_buffer(test_data.data());
    ASSERT_EQ(unreg_result_test, 0)
        << "Test data buffer unregistration should succeed";
    int unreg_result_dst = py_client_->unregister_buffer(dst_data.data());
    ASSERT_EQ(unreg_result_dst, 0)
        << "Dst data buffer unregistration should succeed";
    int unreg_result_upsert = py_client_->unregister_buffer(upsert_data.data());
    ASSERT_EQ(unreg_result_upsert, 0)
        << "Upsert data buffer unregistration should succeed";
}

// group_by_target reads exact-size memory replicas on one segment in one
// transfer. A destination larger than its object stays on the per-key path
// and fails alone.
TEST_F(RealClientTest, TestBatchMultiBuffersGroupedByTarget) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kKeyCount = 10;
    constexpr size_t kSlicesPerKey = 10;
    constexpr size_t kSliceSize = 10;
    constexpr size_t kKeyBytes = kSlicesPerKey * kSliceSize;
    std::string src_data(kKeyCount * kKeyBytes, '\0');
    for (size_t i = 0; i < src_data.size(); ++i) {
        src_data[i] = static_cast<char>('a' + i % 26);
    }
    // One spare slice past the end for the oversized read below.
    std::string dst_data(kKeyCount * kKeyBytes + kSliceSize, '0');
    ASSERT_EQ(py_client_->register_buffer(src_data.data(), src_data.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst_data.data(), dst_data.size()), 0);

    std::vector<std::string> keys;
    std::vector<std::vector<void*>> src_ptrs;
    std::vector<std::vector<void*>> dst_ptrs;
    std::vector<std::vector<size_t>> sizes;
    for (size_t i = 0; i < kKeyCount; ++i) {
        keys.emplace_back("grouped_key_" + std::to_string(i));
        src_ptrs.emplace_back();
        dst_ptrs.emplace_back();
        sizes.emplace_back();
        for (size_t j = 0; j < kSlicesPerKey; ++j) {
            const size_t offset = i * kKeyBytes + j * kSliceSize;
            src_ptrs.back().push_back(src_data.data() + offset);
            dst_ptrs.back().push_back(dst_data.data() + offset);
            sizes.back().push_back(kSliceSize);
        }
    }

    ReplicateConfig config;
    auto put_results =
        py_client_->batch_put_from_multi_buffers(keys, src_ptrs, sizes, config);
    for (auto result : put_results) {
        EXPECT_EQ(result, 0) << "Grouped put should succeed";
    }

    auto get_results =
        py_client_->batch_get_into_multi_buffers(keys, dst_ptrs, sizes, true);
    for (auto result : get_results) {
        EXPECT_EQ(result, static_cast<int>(kKeyBytes))
            << "Grouped get should succeed";
    }
    EXPECT_EQ(dst_data.substr(0, src_data.size()), src_data);

    // A destination larger than its object cannot be read; it must fail on
    // its own and leave the other keys on the same target intact.
    std::fill(dst_data.begin(), dst_data.end(), '0');
    dst_ptrs.back().push_back(dst_data.data() + kKeyCount * kKeyBytes);
    sizes.back().push_back(kSliceSize);
    get_results =
        py_client_->batch_get_into_multi_buffers(keys, dst_ptrs, sizes, true);
    ASSERT_EQ(get_results.size(), kKeyCount);
    for (size_t i = 0; i + 1 < kKeyCount; ++i) {
        EXPECT_EQ(get_results[i], static_cast<int>(kKeyBytes))
            << "Key " << i << " should not fail with the oversized key";
    }
    EXPECT_LT(get_results.back(), 0) << "Oversized key should fail";
    const size_t intact_bytes = (kKeyCount - 1) * kKeyBytes;
    EXPECT_EQ(dst_data.substr(0, intact_bytes),
              src_data.substr(0, intact_bytes));

    ASSERT_EQ(py_client_->unregister_buffer(src_data.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_data.data()), 0);
}

TEST_F(RealClientTest, TestPutGetSessionRanges) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kNumLayers = 4;
    constexpr size_t kPageSize = 64;
    constexpr size_t kObjectSize = kPageSize * kNumLayers;
    constexpr size_t kNumKeys = 3;

    std::string src_data(kObjectSize * kNumKeys, 'A');
    std::string dst_data(kObjectSize * kNumKeys, 'B');
    for (size_t i = 0; i < src_data.size(); ++i) {
        src_data[i] = static_cast<char>('a' + (i % 26));
    }

    ASSERT_EQ(py_client_->register_buffer(src_data.data(), src_data.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst_data.data(), dst_data.size()), 0);

    std::vector<std::string> keys;
    std::vector<size_t> object_sizes;
    keys.reserve(kNumKeys);
    object_sizes.reserve(kNumKeys);
    for (size_t i = 0; i < kNumKeys; ++i) {
        keys.push_back("session_key_" + std::to_string(i));
        object_sizes.push_back(kObjectSize);
    }

    auto put_start_rcs =
        py_client_->batch_put_session_start(keys, object_sizes);
    ASSERT_EQ(put_start_rcs.size(), kNumKeys);
    for (auto rc : put_start_rcs) {
        EXPECT_EQ(rc, 0) << "batch_put_session_start should succeed";
    }

    for (size_t layer = 0; layer < kNumLayers; ++layer) {
        std::vector<std::vector<void*>> all_buffers(kNumKeys);
        std::vector<std::vector<size_t>> all_sizes(kNumKeys);
        std::vector<std::vector<size_t>> all_dst_offsets(kNumKeys);
        for (size_t i = 0; i < kNumKeys; ++i) {
            char* layer_ptr =
                src_data.data() + i * kObjectSize + layer * kPageSize;
            all_buffers[i] = {layer_ptr};
            all_sizes[i] = {kPageSize};
            all_dst_offsets[i] = {layer * kPageSize};
        }
        auto put_rcs = py_client_->batch_put_from_multi_buffer_ranges(
            keys, all_buffers, all_sizes, all_dst_offsets);
        ASSERT_EQ(put_rcs.size(), kNumKeys);
        for (auto rc : put_rcs) {
            EXPECT_EQ(rc, static_cast<int>(kPageSize));
        }
    }

    auto put_end_rcs = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(put_end_rcs.size(), kNumKeys);
    for (auto rc : put_end_rcs) {
        EXPECT_EQ(rc, 0) << "batch_put_session_end should succeed";
    }

    auto get_start_rcs = py_client_->batch_get_session_start(keys);
    ASSERT_EQ(get_start_rcs.size(), kNumKeys);
    for (auto rc : get_start_rcs) {
        EXPECT_EQ(rc, 0) << "batch_get_session_start should succeed";
    }

    for (size_t layer = 0; layer < kNumLayers; ++layer) {
        std::vector<std::vector<void*>> all_buffers(kNumKeys);
        std::vector<std::vector<size_t>> all_sizes(kNumKeys);
        std::vector<std::vector<size_t>> all_src_offsets(kNumKeys);
        for (size_t i = 0; i < kNumKeys; ++i) {
            char* layer_ptr =
                dst_data.data() + i * kObjectSize + layer * kPageSize;
            all_buffers[i] = {layer_ptr};
            all_sizes[i] = {kPageSize};
            all_src_offsets[i] = {layer * kPageSize};
        }
        auto get_rcs = py_client_->batch_get_into_multi_buffer_ranges(
            keys, all_buffers, all_sizes, all_src_offsets);
        ASSERT_EQ(get_rcs.size(), kNumKeys);
        for (auto rc : get_rcs) {
            EXPECT_EQ(rc, static_cast<int>(kPageSize));
        }
    }

    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_EQ(dst_data, src_data);

    // Revoke path: start then revoke without end.
    std::vector<std::string> revoke_keys = {"session_revoke_0"};
    std::vector<size_t> revoke_sizes = {kObjectSize};
    auto revoke_start =
        py_client_->batch_put_session_start(revoke_keys, revoke_sizes);
    ASSERT_EQ(revoke_start.size(), 1);
    EXPECT_EQ(revoke_start[0], 0);
    auto revoke_rcs = py_client_->batch_put_session_revoke(revoke_keys);
    ASSERT_EQ(revoke_rcs.size(), 1);
    EXPECT_EQ(revoke_rcs[0], 0);
    auto missing = py_client_->batch_get_session_start(revoke_keys);
    ASSERT_EQ(missing.size(), 1);
    EXPECT_LT(missing[0], 0);

    ASSERT_EQ(py_client_->unregister_buffer(src_data.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst_data.data()), 0);
}

// Issue #3658: read SSD-only keys through a separate TCP client.
TEST_F(RealClientTest, TestGetSessionRangesFromSsdOffload) {
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");
    char path[] = "/tmp/mooncake_ssd_session_XXXXXX";
    ASSERT_NE(mkdtemp(path), nullptr);
    ssd_path_ = path;
    constexpr int kLeaseMs = 1000;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(kLeaseMs)
                                  .build()));
    master_address_ = master_.master_address();
    const std::string owner = "localhost:17822";
    ASSERT_EQ(py_client_->setup_real(
                  owner, "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
                  "tcp", "", master_address_, nullptr, "", true, ssd_path_),
              0);
    auto reader = RealClient::create();
    ASSERT_EQ(reader->setup_real("localhost:17823", "P2PHANDSHAKE", 0, 0, "tcp",
                                 "", master_address_),
              0);

    constexpr size_t kPageSize = 64;
    constexpr size_t kObjectSize = 4 * kPageSize;
    const std::vector<std::string> keys = {"session_ssd_0", "session_ssd_1",
                                           "session_memory"};
    std::string src(kObjectSize * keys.size(), '\0');
    std::string dst(src.size(), 'Z');
    for (size_t i = 0; i < src.size(); ++i) {
        src[i] = static_cast<char>(i % 251);
    }
    ASSERT_EQ(reader->register_buffer(dst.data(), dst.size()), 0);
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_EQ(py_client_->put(
                      keys[i], std::span<const char>(
                                   src.data() + i * kObjectSize, kObjectSize)),
                  0);
    }

    const std::vector<std::string> ssd_keys(keys.begin(), keys.begin() + 2);
    for (const auto& key : ssd_keys) {
        bool ready = false;
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!ready && std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                ready |= replica.is_local_disk_replica() &&
                         replica.status == ReplicaStatus::COMPLETE;
            }
            if (!ready)
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        ASSERT_TRUE(ready) << key;
    }
    // Querying above granted a lease; wait for it before clearing MEMORY.
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseMs + 50));
    ASSERT_EQ(py_client_->batch_replica_clear(ssd_keys, owner).size(),
              ssd_keys.size());
    for (const auto& key : ssd_keys) {
        const auto replicas = py_client_->get_replica_desc(key);
        ASSERT_EQ(replicas.size(), 1u);
        ASSERT_TRUE(replicas.front().is_local_disk_replica());
    }
    ASSERT_EQ(reader->batch_get_session_start(keys), std::vector<int>(3, 0));

    auto read_ranges = [&](const std::vector<size_t>& offsets,
                           const std::vector<size_t>& sizes) {
        std::fill(dst.begin(), dst.end(), 'Z');
        std::string expected(dst);
        std::vector<std::vector<void*>> buffers(keys.size());
        size_t total = 0;
        for (size_t j = 0; j < sizes.size(); ++j) {
            for (size_t i = 0; i < keys.size(); ++i) {
                buffers[i].push_back(dst.data() + i * kObjectSize + total);
                expected.replace(i * kObjectSize + total, sizes[j], src,
                                 i * kObjectSize + offsets[j], sizes[j]);
            }
            total += sizes[j];
        }
        const auto before = reader->get_offload_rpc_read_count();
        EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                      keys, buffers,
                      std::vector<std::vector<size_t>>(keys.size(), sizes),
                      std::vector<std::vector<size_t>>(keys.size(), offsets)),
                  std::vector<int>(keys.size(), total));
        EXPECT_EQ(reader->get_offload_rpc_read_count(), before + 1);
        EXPECT_EQ(dst, expected);
    };
    read_ranges({0, kPageSize, 2 * kPageSize, 3 * kPageSize},
                {kPageSize, kPageSize, kPageSize, kPageSize});
    read_ranges({kPageSize}, {kPageSize});            // Non-tail partial read.
    read_ranges({2 * kPageSize, 7, 9}, {16, 16, 8});  // Unordered, overlapping.

    // Repeated SSD keys must fill each destination without duplicate reads.
    const auto before_duplicate = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[0], keys[0]}, {{dst.data()}, {dst.data() + kPageSize}},
                  {{kPageSize}, {kPageSize}}, {{0}, {2 * kPageSize}}),
              std::vector<int>(2, kPageSize));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before_duplicate + 1);
    EXPECT_EQ(dst.substr(0, kPageSize), src.substr(0, kPageSize));
    EXPECT_EQ(dst.substr(kPageSize, kPageSize),
              src.substr(2 * kPageSize, kPageSize));

    // Invalid entries must not prevent valid entries in the batch from reading.
    const int invalid = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        reader->batch_get_into_multi_buffer_ranges(
            keys, {{dst.data()}, {dst.data()}, {dst.data() + kObjectSize}},
            {{kPageSize}, {kPageSize}, {kPageSize}},
            {{std::numeric_limits<size_t>::max()}, {0}, {kObjectSize}}),
        (std::vector<int>{invalid, kPageSize, invalid}));
    const auto before_empty = reader->get_offload_rpc_read_count();
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[0], keys[1]}, {{}, {nullptr}}, {{}, {1}}, {{}, {0}}),
              (std::vector<int>{0, invalid}));
    EXPECT_EQ(reader->get_offload_rpc_read_count(), before_empty);

    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseMs + 50));
    EXPECT_EQ(
        reader->batch_get_into_multi_buffer_ranges({keys[0]}, {{dst.data()}},
                                                   {{1}}, {{0}}),
        (std::vector<int>{static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED))}));
    EXPECT_EQ(reader->batch_get_session_end(keys), 0);
    EXPECT_EQ(reader->batch_get_into_multi_buffer_ranges(
                  {keys[1]}, {{dst.data()}}, {{1}}, {{0}}),
              (std::vector<int>{invalid}));
    ASSERT_EQ(reader->unregister_buffer(dst.data()), 0);
    EXPECT_EQ(reader->tearDownAll(), 0);
}

// Abnormal put/get session cases. See check table in PR / review notes.
TEST_F(RealClientTest, TestPutGetSessionAbnormal) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17815", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kPage = 64;
    constexpr size_t kObjectSize = kPage * 2;
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::string buf(kObjectSize, 'x');
    ASSERT_EQ(py_client_->register_buffer(buf.data(), buf.size()), 0);

    EXPECT_TRUE(py_client_->batch_get_session_start({}).empty());
    EXPECT_TRUE(
        py_client_->batch_get_into_multi_buffer_ranges({}, {}, {}, {}).empty());
    EXPECT_EQ(py_client_->batch_get_session_end({}), 0);
    EXPECT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  {"outer_arity_get"}, {}, {}, {}),
              std::vector<int>{kInvalidParams});

    // --- Put: ranges/end/revoke without start ---
    {
        std::vector<std::string> keys = {"no_put_session"};
        auto ranges = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_EQ(ranges[0], kInvalidParams);

        auto end_rcs = py_client_->batch_put_session_end(keys);
        ASSERT_EQ(end_rcs.size(), 1);
        EXPECT_EQ(end_rcs[0], kInvalidParams);

        auto revoke_rcs = py_client_->batch_put_session_revoke(keys);
        ASSERT_EQ(revoke_rcs.size(), 1);
        EXPECT_EQ(revoke_rcs[0], kInvalidParams);
    }

    // --- Put: keys/sizes mismatch ---
    {
        auto rcs =
            py_client_->batch_put_session_start({"a", "b"}, {kObjectSize});
        ASSERT_EQ(rcs.size(), 2);
        EXPECT_EQ(rcs[0], kInvalidParams);
        EXPECT_EQ(rcs[1], kInvalidParams);
    }

    // --- Put: duplicate start ---
    {
        std::vector<std::string> keys = {"dup_put"};
        auto first = py_client_->batch_put_session_start(keys, {kObjectSize});
        ASSERT_EQ(first.size(), 1);
        EXPECT_EQ(first[0], 0);
        auto second = py_client_->batch_put_session_start(keys, {kObjectSize});
        ASSERT_EQ(second.size(), 1);
        EXPECT_EQ(second[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: range overflow past object_size ---
    {
        std::vector<std::string> keys = {"overflow_put"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        auto overflow = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}},
            {{kObjectSize}});  // offset == size
        ASSERT_EQ(overflow.size(), 1);
        EXPECT_EQ(overflow[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: buffer/size/offset arity mismatch ---
    {
        std::vector<std::string> keys = {"arity_put"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        auto bad = py_client_->batch_put_from_multi_buffer_ranges(
            keys, {{buf.data(), buf.data() + kPage}}, {{kPage}}, {{0}});
        ASSERT_EQ(bad.size(), 1);
        EXPECT_EQ(bad[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], 0);
    }

    // --- Put: end clears session; second end fails ---
    {
        std::vector<std::string> keys = {"put_end_once"};
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kObjectSize})[0],
                  0);
        ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{buf.data()}}, {{kObjectSize}}, {{0}})[0],
                  static_cast<int>(kObjectSize));
        EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], 0);
        EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], kInvalidParams);
        // ranges after end also fail
        EXPECT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{buf.data()}}, {{kPage}}, {{0}})[0],
                  kInvalidParams);
    }

    // --- Get: ranges without start ---
    {
        std::vector<std::string> keys = {"no_get_session"};
        auto ranges = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(ranges.size(), 1);
        EXPECT_EQ(ranges[0], kInvalidParams);
    }

    // --- Get: start on missing object ---
    {
        auto rcs = py_client_->batch_get_session_start({"missing_obj"});
        ASSERT_EQ(rcs.size(), 1);
        EXPECT_LT(rcs[0], 0);
    }

    // --- Get: end clears session; ranges after end fail ---
    {
        std::vector<std::string> keys = {"put_end_once"};  // exists from above
        auto start = py_client_->batch_get_session_start(keys);
        ASSERT_EQ(start.size(), 1);
        EXPECT_EQ(start[0], 0);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
        auto after_end = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage}}, {{0}});
        ASSERT_EQ(after_end.size(), 1);
        EXPECT_EQ(after_end[0], kInvalidParams);
    }

    // --- Get: arity mismatch while session exists ---
    {
        std::vector<std::string> keys = {"put_end_once"};
        ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
        auto bad = py_client_->batch_get_into_multi_buffer_ranges(
            keys, {{buf.data()}}, {{kPage, kPage}}, {{0}});
        ASSERT_EQ(bad.size(), 1);
        EXPECT_EQ(bad[0], kInvalidParams);
        EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    }

    ASSERT_EQ(py_client_->unregister_buffer(buf.data()), 0);
}

// Put session must survive BatchPutEnd failure so caller can retry end/revoke.
TEST_F(RealClientTest, TestPutSessionKeptAfterEndFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17817", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kObjectNotFound =
        static_cast<int>(toInt(ErrorCode::OBJECT_NOT_FOUND));
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::vector<std::string> keys = {"session_end_fail_keep"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);

    // Drop Master reservation while keeping the local put session.
    ASSERT_NE(py_client_->client_, nullptr);
    auto revoked = py_client_->client_->BatchPutRevoke(keys, ReplicaType::ALL);
    ASSERT_EQ(revoked.size(), 1u);
    ASSERT_TRUE(revoked[0].has_value());

    auto end1 = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(end1.size(), 1u);
    EXPECT_EQ(end1[0], kObjectNotFound)
        << "end should surface Master OBJECT_NOT_FOUND";

    // Session must still exist: second end is not INVALID_PARAMS.
    auto end2 = py_client_->batch_put_session_end(keys);
    ASSERT_EQ(end2.size(), 1u);
    EXPECT_EQ(end2[0], kObjectNotFound)
        << "put session should be kept after end failure";

    // Revoke clears the local session even when Master object is already gone.
    auto revoke_rcs = py_client_->batch_put_session_revoke(keys);
    ASSERT_EQ(revoke_rcs.size(), 1u);
    EXPECT_EQ(revoke_rcs[0], 0);
    EXPECT_EQ(py_client_->batch_put_session_end(keys)[0], kInvalidParams);
    EXPECT_EQ(py_client_->batch_put_session_revoke(keys)[0], kInvalidParams);
}

// Reliable NoF configs cannot be finalized by the session put path.
TEST_F(RealClientTest, TestPutSessionStartRejectsReliableNofConfig) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17819", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 2;  // RELIABLE_MULTI_REPLICA

    auto rcs =
        py_client_->batch_put_session_start({"reliable_nof"}, {128}, config);
    ASSERT_EQ(rcs.size(), 1u);
    EXPECT_EQ(rcs[0], kInvalidParams);
}

// Session put never writes DFS, so DFS configs must not reserve anything.
TEST_F(RealClientTest, TestPutSessionStartRejectsDfsConfig) {
    // Enable DFS so the master would accept the DFS reservation if the client
    // forwarded it.
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "distributed_storage_backend");
    ScopedEnvVar local_buffer("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
                              "16777216");
    ScopedEnvVar dfs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar dfs_shards("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar dfs_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
    ScopedEnvVar dfs_alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar dfs_eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar dfs_deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar dfs_single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    char path[] = "/tmp/mooncake_session_dfs_reject_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;
    ScopedEnvVar dfs_root("MOONCAKE_DFS_ROOT_DIR", ssd_path_.c_str());

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17825", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
    struct TestCase {
        std::string name;
        size_t replica_num;
    };
    const std::vector<TestCase> test_cases = {
        {.name = "memory_and_dfs", .replica_num = 1},
        {.name = "dfs_only", .replica_num = 0},
    };
    for (const auto& test_case : test_cases) {
        SCOPED_TRACE(test_case.name);
        const std::string key = "session_dfs_" + test_case.name;
        ReplicateConfig config;
        config.replica_num = test_case.replica_num;
        config.dfs_replica_num = 1;

        auto rcs = py_client_->batch_put_session_start({key}, {128}, config);
        ASSERT_EQ(rcs.size(), 1u);
        EXPECT_EQ(rcs[0], kInvalidParams);
        // Rejected before PutStart: no local session to revoke.
        EXPECT_EQ(py_client_->batch_put_session_revoke({key})[0],
                  kInvalidParams);
        EXPECT_EQ(py_client_->isExist(key), 0);
    }

    // A leftover PutStart reservation would make this start fail with
    // OBJECT_ALREADY_EXISTS until the discard timeout.
    const std::string key = "session_dfs_memory_and_dfs";
    std::string src(128, 'D');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->batch_put_session_start({key}, {src.size()})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  {key}, {{src.data()}}, {{src.size()}}, {{0}})[0],
              static_cast<int>(src.size()));
    ASSERT_EQ(py_client_->batch_put_session_end({key})[0], 0);
    EXPECT_EQ(py_client_->isExist(key), 1);
    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
}

// Skip existing sessions while keeping every per-key field aligned.
TEST_F(RealClientTest, TestPutSessionStartFiltersSessionGroupAndHcaHints) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17820", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    ReplicateConfig first_config;
    first_config.group_ids = std::vector<std::string>{"group_a"};
    first_config.session_ids = std::vector<std::string>{"session_a"};
    first_config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}};
    ASSERT_EQ(py_client_->batch_put_session_start({"group_key_a"}, {kSize},
                                                  first_config)[0],
              0);

    ReplicateConfig batch_config;
    batch_config.group_ids = std::vector<std::string>{"group_a", "group_b"};
    batch_config.session_ids =
        std::vector<std::string>{"session_a", "session_b"};
    batch_config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}, {"mlx5_1"}};
    auto rcs = py_client_->batch_put_session_start(
        {"group_key_a", "group_key_b"}, {kSize, kSize}, batch_config);
    ASSERT_EQ(rcs.size(), 2u);
    EXPECT_EQ(rcs[0], kInvalidParams) << "existing session should be skipped";
    EXPECT_EQ(rcs[1], 0) << "filtered metadata must match remaining keys";

    auto revoke_rcs =
        py_client_->batch_put_session_revoke({"group_key_a", "group_key_b"});
    ASSERT_EQ(revoke_rcs.size(), 2u);
    EXPECT_EQ(revoke_rcs[0], 0);
    EXPECT_EQ(revoke_rcs[1], 0);
}

// Session put finalizes MEMORY only; complete object must be readable.
TEST_F(RealClientTest, TestPutSessionEndCompletesMemoryReplica) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17818", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 256;
    std::string src(kSize, 'P');
    std::string dst(kSize, 'Q');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    std::vector<std::string> keys = {"session_memory_end"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);

    auto descs = py_client_->get_replica_desc(keys[0]);
    ASSERT_EQ(descs.size(), 1u);
    EXPECT_TRUE(descs[0].is_memory_replica());
    EXPECT_EQ(descs[0].status, ReplicaStatus::COMPLETE);

    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);
    ASSERT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                  keys, {{dst.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);
    EXPECT_EQ(dst, src);

    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

class DiskPutSessionTest : public RealClientTest {
   protected:
    void SetUp() override {
        RealClientTest::SetUp();
        ASSERT_NO_FATAL_FAILURE(StartDiskMaster());
        SetupDiskClient(master_.master_address());
    }

    void StartDiskMaster() {
        char path[] = "/tmp/mooncake_disk_put_session_XXXXXX";
        ASSERT_NE(mkdtemp(path), nullptr);
        ssd_path_ = path;
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_root_fs_dir(ssd_path_)
                                      .set_default_kv_lease_ttl(10000)
                                      .build()));
    }

    void SetupDiskClient(const std::string& address) {
        ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                         16 * 1024 * 1024, 16 * 1024 * 1024,
                                         "tcp", "", address),
                  0);
    }
};

TEST_F(DiskPutSessionTest, CompletedSessionsReleaseUnwrittenDiskReplicas) {
    const std::vector<std::string> keys = {"disk_session_a", "disk_session_b"};
    constexpr size_t kSize = 256;
    std::string src(kSize, 'P');
    std::string dst(kSize, 'Q');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    for (int round = 0; round < 3; ++round) {
        SCOPED_TRACE(round);
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize, kSize}),
                  (std::vector<int>{0, 0}));
        ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{src.data()}, {src.data()}}, {{kSize}, {kSize}},
                      {{0}, {0}}),
                  (std::vector<int>{kSize, kSize}));
        ASSERT_EQ(py_client_->batch_put_session_end(keys),
                  (std::vector<int>{0, 0}));

        for (const auto& key : keys) {
            auto replicas = py_client_->get_replica_desc(key);
            ASSERT_EQ(replicas.size(), 1u);
            EXPECT_TRUE(replicas[0].is_memory_replica());
            EXPECT_EQ(replicas[0].status, ReplicaStatus::COMPLETE);
        }
        ASSERT_EQ(py_client_->batch_get_session_start({keys[0]}),
                  (std::vector<int>{0}));
        ASSERT_EQ(py_client_->batch_get_into_multi_buffer_ranges(
                      {keys[0]}, {{dst.data()}}, {{kSize}}, {{0}}),
                  (std::vector<int>{kSize}));
        EXPECT_EQ(dst, src);
        ASSERT_EQ(py_client_->batch_get_session_end({keys[0]}), 0);
        for (const auto& key : keys) {
            // No processing replica may block removal or the next session.
            ASSERT_EQ(py_client_->remove(key, true), 0);
        }
    }
    EXPECT_EQ(py_client_->unregister_buffer(src.data()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(DiskPutSessionTest, RevokedSessionsReleaseUnwrittenDiskReplicas) {
    const std::vector<std::string> keys = {"disk_revoke_a", "disk_revoke_b"};
    constexpr size_t kSize = 256;
    std::string src(kSize, 'P');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);

    for (int round = 0; round < 3; ++round) {
        SCOPED_TRACE(round);
        // Immediate reuse catches metadata left by the previous revocation.
        ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize, kSize}),
                  (std::vector<int>{0, 0}));
        ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                      keys, {{src.data()}, {src.data()}}, {{kSize}, {kSize}},
                      {{0}, {1}}),
                  (std::vector<int>{kSize, toInt(ErrorCode::INVALID_PARAMS)}));
        ASSERT_EQ(py_client_->batch_put_session_revoke(keys),
                  (std::vector<int>{0, 0}));
        for (const auto& key : keys) {
            auto result = master_.service()->GetReplicaListForAdmin(key);
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
        }
    }
    EXPECT_EQ(py_client_->unregister_buffer(src.data()), 0);
}

TEST_F(DiskPutSessionTest, DiskCleanupFailureRetainsSessionForRetry) {
    const std::vector<std::string> keys = {"disk_cleanup_fail",
                                           "disk_cleanup_ok"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {256, 256}),
              (std::vector<int>{0, 0}));

    // Use the low-level API to make one reservation non-revocable. Cleanup
    // must surface the Master's error without finalizing that session's memory
    // or dropping its local state. The other key must still complete.
    auto disk_end = py_client_->client_->BatchPutEnd({{keys[0], std::nullopt}},
                                                     ReplicaType::DISK);
    ASSERT_EQ(disk_end.size(), 1u);
    ASSERT_TRUE(disk_end[0].has_value());
    const int invalid_write = toInt(ErrorCode::INVALID_WRITE);
    EXPECT_EQ(py_client_->batch_put_session_end(keys),
              (std::vector<int>{invalid_write, 0}));
    EXPECT_EQ(py_client_->batch_put_session_end({keys[0]}),
              (std::vector<int>{invalid_write}));
    EXPECT_EQ(py_client_->batch_put_session_revoke({keys[0]}),
              (std::vector<int>{invalid_write}));

    // Once the disk replica is evicted, retry the same sealed session.
    ASSERT_TRUE(
        py_client_->client_->EvictDiskReplica(keys[0], ReplicaType::DISK)
            .has_value());
    EXPECT_EQ(py_client_->batch_put_session_end({keys[0]}),
              (std::vector<int>{0}));
    for (const auto& key : keys) {
        EXPECT_EQ(py_client_->remove(key, true), 0);
    }
}

// Forward to the real master, with one-shot controls on the session RPCs.
class DiskPutSessionRpcTest : public DiskPutSessionTest {
   protected:
    void SetUp() override {
        RealClientTest::SetUp();
        ASSERT_NO_FATAL_FAILURE(StartDiskMaster());
        service_ = master_.service();
        server_.register_handler<
            &WrappedMasterService::Ping, &WrappedMasterService::ServiceReady,
            &WrappedMasterService::MountSegment,
            &WrappedMasterService::ReMountSegment,
            &WrappedMasterService::UnmountSegment,
            &WrappedMasterService::GracefulUnmountSegment,
            &WrappedMasterService::GetStorageConfig,
            &WrappedMasterService::FetchTasks,
            &WrappedMasterService::BatchGetReplicaList,
            &WrappedMasterService::BatchPutEnd, &WrappedMasterService::Remove>(
            service_.get());
        server_.register_handler<&DiskPutSessionRpcTest::Start>(
            this, coro_rpc::func_id<&WrappedMasterService::BatchPutStart>());
        server_.register_handler<&DiskPutSessionRpcTest::Revoke>(
            this, coro_rpc::func_id<&WrappedMasterService::BatchPutRevoke>());
        auto serving = server_.async_start();
        ASSERT_FALSE(serving.hasResult());
        SetupDiskClient("127.0.0.1:" + std::to_string(server_.port()));
    }

    void TearDown() override {
        DiskPutSessionTest::TearDown();
        server_.stop();
    }

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
    Start(const UUID& client_id, const std::vector<std::string>& keys,
          const std::vector<uint64_t>& sizes, const ReplicateConfig& config,
          const std::string& tenant) {
        const bool no_memory = no_memory_response_.exchange(false);
        auto master_config = config;
        if (no_memory) {
            master_config.nof_replica_num = 0;
        }
        auto results = service_->BatchPutStart(client_id, keys, sizes,
                                               master_config, tenant);
        if (no_memory) {
            for (auto& result : results) {
                if (result) {
                    // A flexible allocation can return only NoF plus the
                    // file reservation. Substitute the descriptor so this
                    // test can exercise that reply without NoF hardware.
                    std::erase_if(*result, [](const auto& replica) {
                        return replica.is_memory_replica();
                    });
                    result->push_back(Replica::Descriptor{
                        .descriptor_variant = NoFDescriptor{},
                        .status = ReplicaStatus::PROCESSING,
                    });
                }
            }
        }
        return results;
    }

    std::vector<tl::expected<void, ErrorCode>> Revoke(
        const UUID& client_id, const std::vector<std::string>& keys,
        ReplicaType type, const std::string& tenant) {
        if (type == ReplicaType::DISK && fail_revoke_.exchange(false)) {
            return {keys.size(), tl::unexpected(ErrorCode::INVALID_WRITE)};
        }
        auto results = service_->BatchPutRevoke(client_id, keys, type, tenant);
        if (type == ReplicaType::DISK && delay_revoke_.exchange(false)) {
            revoke_applied_.set_value();
            auto release = release_revoke_.get_future();
            EXPECT_EQ(release.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
        }
        return results;
    }

    std::shared_ptr<WrappedMasterService> service_;
    coro_rpc::coro_rpc_server server_{4, 0, "127.0.0.1"};
    std::atomic<bool> no_memory_response_{false};
    std::atomic<bool> fail_revoke_{false};
    std::atomic<bool> delay_revoke_{false};
    std::promise<void> revoke_applied_;
    std::promise<void> release_revoke_;
};

TEST_F(DiskPutSessionRpcTest, InFlightEndOwnsKeyUntilPublicationFinishes) {
    const std::vector<std::string> keys = {"pending_disk_end"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {256}),
              (std::vector<int>{0}));
    std::string src(256, 'a');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{src.size()}}, {{0}}),
              (std::vector<int>{256}));
    delay_revoke_ = true;
    auto applied = revoke_applied_.get_future();
    auto end = std::async(std::launch::async, [&] {
        return py_client_->batch_put_session_end(keys);
    });

    const bool blocked =
        applied.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
    if (blocked) {
        const int busy = toInt(ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(py_client_->batch_put_session_revoke(keys),
                  (std::vector<int>{busy}));
        EXPECT_EQ(py_client_->batch_put_session_start(keys, {256}),
                  (std::vector<int>{busy}));
        const std::vector<std::string> other = {"unrelated_disk_session"};
        EXPECT_EQ(py_client_->batch_put_session_start(other, {256}),
                  (std::vector<int>{0}));
        EXPECT_EQ(py_client_->batch_put_session_revoke(other),
                  (std::vector<int>{0}));
    }
    release_revoke_.set_value();
    ASSERT_TRUE(blocked);
    EXPECT_EQ(end.get(), (std::vector<int>{0}));
    EXPECT_EQ(py_client_->remove(keys[0], true), 0);
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {256}),
              (std::vector<int>{0}));
    EXPECT_EQ(py_client_->batch_put_session_revoke(keys),
              (std::vector<int>{0}));
    EXPECT_EQ(py_client_->unregister_buffer(src.data()), 0);
}

TEST_F(DiskPutSessionRpcTest, FailedStartLetsMasterDecideWhenKeyCanBeReused) {
    const std::vector<std::string> keys = {"rejected_no_memory_session"};
    ReplicateConfig flexible;
    flexible.nof_replica_num = 1;
    no_memory_response_ = true;
    fail_revoke_ = true;
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {256}, flexible),
              (std::vector<int>{toInt(ErrorCode::INVALID_REPLICA)}));
    EXPECT_EQ(py_client_->batch_put_session_start(keys, {256}),
              (std::vector<int>{toInt(ErrorCode::OBJECT_ALREADY_EXISTS)}));

    // Model the master's reservation being reclaimed after the client-side
    // cleanup failure. The low-level calls do not touch the session map.
    for (auto type : {ReplicaType::DISK, ReplicaType::ALL}) {
        auto revoked = py_client_->client_->BatchPutRevoke(keys, type);
        ASSERT_EQ(revoked.size(), 1u);
        ASSERT_TRUE(revoked.front().has_value());
    }
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {256}),
              (std::vector<int>{0}));
    EXPECT_EQ(py_client_->batch_put_session_revoke(keys),
              (std::vector<int>{0}));
}

// Lease expire on get ranges must drop the cached get session.
TEST_F(RealClientTest, TestGetSessionLeaseExpiredDropsSession) {
    constexpr uint64_t kLeaseTtlMs = 50;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kLeaseTtlMs)
                                  .build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17816", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    constexpr size_t kSize = 128;
    const int kLeaseExpired = static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
    const int kInvalidParams =
        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));

    std::string src(kSize, 'S');
    std::string dst(kSize, 'D');
    ASSERT_EQ(py_client_->register_buffer(src.data(), src.size()), 0);
    ASSERT_EQ(py_client_->register_buffer(dst.data(), dst.size()), 0);

    std::vector<std::string> keys = {"lease_session_key"};
    ASSERT_EQ(py_client_->batch_put_session_start(keys, {kSize})[0], 0);
    ASSERT_EQ(py_client_->batch_put_from_multi_buffer_ranges(
                  keys, {{src.data()}}, {{kSize}}, {{0}})[0],
              static_cast<int>(kSize));
    ASSERT_EQ(py_client_->batch_put_session_end(keys)[0], 0);

    ASSERT_EQ(py_client_->batch_get_session_start(keys)[0], 0);

    // Wait past cached lease_deadline (client-local check; no Master query).
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaseTtlMs + 50));

    auto expired = py_client_->batch_get_into_multi_buffer_ranges(
        keys, {{dst.data()}}, {{kSize}}, {{0}});
    ASSERT_EQ(expired.size(), 1);
    EXPECT_EQ(expired[0], kLeaseExpired)
        << "get ranges after lease ttl should return LEASE_EXPIRED";

    // Session must have been erased: next ranges sees no session.
    auto again = py_client_->batch_get_into_multi_buffer_ranges(
        keys, {{dst.data()}}, {{kSize}}, {{0}});
    ASSERT_EQ(again.size(), 1);
    EXPECT_EQ(again[0], kInvalidParams)
        << "get session should be dropped after LEASE_EXPIRED";

    // get_end is still safe (idempotent erase).
    EXPECT_EQ(py_client_->batch_get_session_end(keys), 0);

    ASSERT_EQ(py_client_->unregister_buffer(src.data()), 0);
    ASSERT_EQ(py_client_->unregister_buffer(dst.data()), 0);
}

TEST_F(RealClientTest, TestBatchAndNormalGetReplicaDesc) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    // Setup the client
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string test_data =
        "It's a test data for get_allocated_buffer_desc.";
    const std::string key = "mooncake_key";
    // put test_data with replica_config
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    py_client_->put(key, data_span, config);
    // test get_replica_desc
    std::vector<Replica::Descriptor> desc = py_client_->get_replica_desc(key);
    EXPECT_EQ(desc.size(), 1) << "get_replica_desc should return 1 desc";
    EXPECT_EQ(desc[0].is_memory_replica(), true)
        << "get_replica_desc should return memory replica";

    // test batch_get_replica_desc
    std::vector<std::string> keys = {key};
    std::map<std::string, std::vector<Replica::Descriptor>> desc_map =
        py_client_->batch_get_replica_desc(keys);
    EXPECT_EQ(desc_map[key].size(), 1)
        << "batch_get_replica_desc should return 1 desc";
    EXPECT_EQ(desc_map[key][0].is_memory_replica(), true)
        << "batch_get_replica_desc should return memory replica";

    // test batch_get_replica_desc with error keys
    std::vector<std::string> keys1 = {"test_key_1"};
    std::map<std::string, std::vector<Replica::Descriptor>> desc_map1 =
        py_client_->batch_get_replica_desc(keys1);
    EXPECT_EQ(desc_map1.size(), 0)
        << "batch_get_replica_desc should return empty map when all "
           "keys is invalid";
}

TEST_F(RealClientTest, TestCopyMoveQueryTask) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");

    // Setup client 1
    const std::string client1_addr = "localhost:17813";
    ASSERT_EQ(
        py_client_->setup_real(client1_addr, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, FLAGS_protocol, rdma_devices,
                               master_address_),
        0);

    // Setup client 2
    auto py_client2 = RealClient::create();
    const std::string client2_addr = "localhost:17814";
    ASSERT_EQ(
        py_client2->setup_real(client2_addr, "P2PHANDSHAKE", 16 * 1024 * 1024,
                               16 * 1024 * 1024, FLAGS_protocol, rdma_devices,
                               master_address_),
        0);

    const std::string test_data = "Hello, CopyMoveQueryTask!";
    const std::string key = "test_key_copymove";

    // Put data on client 1
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = client1_addr;
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    auto wait_for_task = [this](const UUID& task_id) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            auto query_res = py_client_->query_task(task_id);
            if (query_res.has_value() &&
                is_finished_status(query_res->status)) {
                return query_res;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return py_client_->query_task(task_id);
    };

    // Test create copy task from client 1 to client 2
    auto copy_res = py_client_->create_copy_task(key, {client2_addr});
    ASSERT_TRUE(copy_res.has_value()) << "Copy should return a task ID";
    UUID copy_task_id = copy_res.value();

    auto query_copy_res = wait_for_task(copy_task_id);
    ASSERT_TRUE(query_copy_res.has_value()) << "QueryTask should succeed";
    EXPECT_EQ(query_copy_res->id, copy_task_id);
    EXPECT_EQ(query_copy_res->type, TaskType::REPLICA_COPY);
    EXPECT_EQ(query_copy_res->status, TaskStatus::SUCCESS)
        << query_copy_res->message;

    // Test create move task from client 1 to client 2
    auto move_res =
        py_client_->create_move_task(key, client1_addr, client2_addr);
    ASSERT_TRUE(move_res.has_value()) << "Move should return a task ID";
    UUID move_task_id = move_res.value();

    auto query_move_res = wait_for_task(move_task_id);
    ASSERT_TRUE(query_move_res.has_value()) << "QueryTask should succeed";
    EXPECT_EQ(query_move_res->id, move_task_id);
    EXPECT_EQ(query_move_res->type, TaskType::REPLICA_MOVE);
    EXPECT_EQ(query_move_res->status, TaskStatus::SUCCESS)
        << query_move_res->message;

    py_client2->tearDownAll();
}

TEST_F(RealClientTest, SetupWithConfigDict) {
    // Start in-proc master
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();
    LOG(INFO) << "Started in-proc master at " << master_address_;

    ConfigDict config;
    auto result = py_client_->setup_internal(config);
    ASSERT_FALSE(result.has_value()) << "Setup with empty config should fail";

    config = MakeConfigDict("localhost:17813", std::to_string(16 * 1024 * 1024),
                            std::to_string(16 * 1024 * 1024));

    result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value()) << "Setup with ConfigDict should succeed";

    const std::string test_data = "Hello, ConfigDict!";
    const std::string key = "test_key_configdict";

    // Test Put operation
    std::span<const char> data_span(test_data.data(), test_data.size());
    ReplicateConfig rep_config;
    rep_config.replica_num = 1;

    int put_result = py_client_->put(key, data_span, rep_config);
    EXPECT_EQ(put_result, 0) << "Put operation should succeed";

    // Test Get operation
    auto buffer_handle = py_client_->get_buffer(key);
    ASSERT_TRUE(buffer_handle != nullptr) << "Get buffer should succeed";

    std::string retrieved_data(static_cast<const char*>(buffer_handle->ptr()),
                               buffer_handle->size());
    EXPECT_EQ(retrieved_data, test_data) << "Retrieved data should match";
}

TEST_F(RealClientTest, SetupWithConfigDictHumanReadableSizes) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict("localhost:17814", "16MB", "16 MB");
    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "Setup should accept human-readable size strings";
}

TEST_F(RealClientTest, SetupWithConfigDictAllowsZeroSizes) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict("localhost:17815", "0", "0");
    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "Setup should preserve zero-size pure client/server semantics";
}

TEST_F(RealClientTest, NvlinkConfigHonorsDiscoveryOverride) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    // TENT selection tests variable presence, not its value.
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    for (const auto& hostname :
         {"localhost:" + std::to_string(getFreeTcpPort()),
          std::string("localhost")}) {
        SCOPED_TRACE(hostname);
        for (const auto* local_buffer_size : {"0", "16MB"}) {
            SCOPED_TRACE(local_buffer_size);
            auto client = RealClient::create();
            ConfigDict config =
                MakeConfigDict(hostname, "0", local_buffer_size);
            config[CONFIG_KEY_PROTOCOL] = "nvlink";
            config[CONFIG_KEY_RDMA_DEVICES] = "";
            config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "false";
            config[CONFIG_KEY_EGM_NUMA_NODES] = "invalid";

            // Disabled EGM ignores its node selection, and the explicit
            // discovery override still permits TCP for the requested nvlink
            // protocol.
            ASSERT_TRUE(client->setup_internal(config).has_value());
            ASSERT_NE(client->client_, nullptr);
            ASSERT_NE(client->client_buffer_allocator_, nullptr);
            EXPECT_EQ(
                client->client_buffer_allocator_->size(),
                std::string(local_buffer_size) == "0" ? 0 : 16 * 1024 * 1024);
            EXPECT_TRUE(hasExplicitPort(client->get_hostname()));
            auto details = master_.service()->GetSegmentsDetailForAdmin();
            ASSERT_TRUE(details.has_value());
            EXPECT_TRUE(details->empty());
            EXPECT_EQ(client->tearDownAll(), 0);
        }
    }
}

TEST_F(RealClientTest, EgmConfigRejectsDiscoveredTcpBeforeAllocating) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const char* node_options[] = {nullptr, "auto", "0,1"};
    for (const auto* nodes : node_options) {
        SCOPED_TRACE(nodes ? nodes : "<unset>");
        for (const auto& hostname :
             {"localhost:" + std::to_string(getFreeTcpPort()),
              std::string("localhost")}) {
            SCOPED_TRACE(hostname);
            for (const auto* local_buffer_size : {"0", "16MB"}) {
                SCOPED_TRACE(local_buffer_size);
                auto client = RealClient::create();
                ConfigDict config =
                    MakeConfigDict(hostname, "16MB", local_buffer_size);
                config[CONFIG_KEY_PROTOCOL] = "nvlink";
                config[CONFIG_KEY_RDMA_DEVICES] = "";
                config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";
                if (nodes) config[CONFIG_KEY_EGM_NUMA_NODES] = nodes;

                ::testing::internal::CaptureStderr();
                auto result = client->setup_internal(config);
                const std::string logs =
                    ::testing::internal::GetCapturedStderr();

                ASSERT_FALSE(result.has_value());
                EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
                EXPECT_NE(
                    logs.find(
                        "EGM Store requires the classic NVLink transport"),
                    std::string::npos)
                    << logs;
                // Failed EGM setup must leave neither a live client nor
                // host-backed capacity behind.
                EXPECT_EQ(client->client_, nullptr);
                EXPECT_EQ(client->client_buffer_allocator_, nullptr);
                EXPECT_TRUE(client->segment_ptrs_.empty());
                EXPECT_TRUE(client->hugepage_segment_ptrs_.empty());
                auto details = master_.service()->GetSegmentsDetailForAdmin();
                ASSERT_TRUE(details.has_value());
                EXPECT_TRUE(details->empty());
                EXPECT_EQ(client->tearDownAll(), 0);
            }
        }
    }
}

TEST_F(RealClientTest, EgmConfigWithEmbeddedMasterRejectsDiscoveredTcp) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ScopedEnvVar embedded_master("MOONCAKE_ENABLE_EMBEDDED_MASTER");

    for (const auto& hostname :
         {"localhost:" + std::to_string(getFreeTcpPort()),
          std::string("localhost")}) {
        SCOPED_TRACE(hostname);
        auto client = RealClient::create();
        ConfigDict config = MakeConfigDict(hostname, "16MB", "0");
        config.erase(CONFIG_KEY_METADATA_SERVER);
        config.erase(CONFIG_KEY_MASTER_SERVER_ADDR);
        config[CONFIG_KEY_ENABLE_EMBEDDED_MASTER] = "true";
        config[CONFIG_KEY_PROTOCOL] = "nvlink";
        config[CONFIG_KEY_RDMA_DEVICES] = "";
        config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";

        // The embedded-master flag must reach the EGM setup overload. The
        // resulting real Client must then be rejected before EGM allocation.
        ::testing::internal::CaptureStderr();
        auto result = client->setup_internal(config);
        const std::string logs = ::testing::internal::GetCapturedStderr();

        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_NE(logs.find("EGM Store requires the classic NVLink transport"),
                  std::string::npos)
            << logs;
        EXPECT_EQ(client->client_, nullptr);
        EXPECT_EQ(client->client_buffer_allocator_, nullptr);
        EXPECT_EQ(client->tearDownAll(), 0);
    }
}

#ifndef USE_MNNVL
TEST_F(RealClientTest, EgmConfigCannotFallbackWithoutMnnvl) {
    ScopedEnvVar auto_discover("MC_MS_AUTO_DISC", "0");
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    ConfigDict config = MakeConfigDict(
        "localhost:" + std::to_string(getFreeTcpPort()), "16MB", "0");
    config[CONFIG_KEY_PROTOCOL] = "nvlink";
    config[CONFIG_KEY_RDMA_DEVICES] = "";
    config[CONFIG_KEY_ENABLE_EGM_STORE_POOL] = "true";
    config[CONFIG_KEY_EGM_NUMA_NODES] = "auto";

    auto result = py_client_->setup_internal(config);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(py_client_->client_buffer_allocator_, nullptr);
    EXPECT_TRUE(py_client_->segment_ptrs_.empty());
    EXPECT_TRUE(py_client_->hugepage_segment_ptrs_.empty());
    auto details = master_.service()->GetSegmentsDetailForAdmin();
    ASSERT_TRUE(details.has_value());
    EXPECT_TRUE(details->empty());
}
#endif

TEST_F(RealClientTest,
       ConfigDictGlobalSegmentSizeAboveMaxPassesSizeValidation) {
    ConfigDict config = MakeConfigDict(
        "localhost:17816", std::to_string(MAX_SEGMENT_SIZE + 1), "0");
    config[CONFIG_KEY_PROTOCOL] = "tcp";
    config[CONFIG_KEY_MASTER_SERVER_ADDR] = "127.0.0.1:1";

    ::testing::internal::CaptureStderr();
    auto result = py_client_->setup_internal(config);
    const std::string logs = ::testing::internal::GetCapturedStderr();

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(logs.find("Invalid global_segment_size"), std::string::npos)
        << "global_segment_size above MAX_SEGMENT_SIZE should be accepted as "
           "total capacity by ConfigDict validation";
}

TEST_F(RealClientTest, ErrSetupWithInvalidConfigDictSize) {
    GLogMuter muter;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    struct InvalidSizeCase {
        std::string local_hostname;
        std::string global_segment_size;
        std::string local_buffer_size;
    };

    const InvalidSizeCase invalid_size_cases[] = {
        {"localhost:17816", "50%", "16MB"},
        {"localhost:17817", "16MB", "16XB"},
        {"localhost:17818", "-5", "16MB"},
        {"localhost:17819", "0", std::to_string(MAX_SEGMENT_SIZE + 1)},
    };

    for (const auto& test_case : invalid_size_cases) {
        ConfigDict config = MakeConfigDict(test_case.local_hostname,
                                           test_case.global_segment_size,
                                           test_case.local_buffer_size);
        auto result = py_client_->setup_internal(config);
        EXPECT_FALSE(result.has_value())
            << "Invalid explicit size values should fail instead of being "
               "partially parsed or silently defaulted";
    }
}

TEST_F(RealClientTest, ErrSetupWithInvalidArgument) {
    GLogMuter muter;
    // Case 1: Setup with unreachable master address. Reserve a loopback port
    // without listening on it so connect() is refused immediately instead of
    // waiting out four 30-second connect timeouts against a black-hole IP.
    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    struct ScopedFd {
        int fd = -1;
        ~ScopedFd() {
            if (fd >= 0) ::close(fd);
        }
    } probe;
    probe.fd = ::socket(AF_INET, SOCK_STREAM, 0);
    ASSERT_GE(probe.fd, 0) << "failed to create probe socket";
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::inet_addr("127.0.0.1");
    addr.sin_port = 0;
    ASSERT_EQ(
        ::bind(probe.fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0)
        << "failed to reserve loopback port";
    socklen_t len = sizeof(addr);
    ASSERT_EQ(::getsockname(probe.fd, reinterpret_cast<sockaddr*>(&addr), &len),
              0)
        << "failed to query reserved loopback port";
    const auto port = ntohs(addr.sin_port);
    ASSERT_GT(port, 0);
    const std::string refused_master = "127.0.0.1:" + std::to_string(port);
    int result = py_client_->setup_real(
        "localhost:17813", "P2PHANDSHAKE", 16 * 1024 * 1024, 16 * 1024 * 1024,
        FLAGS_protocol, rdma_devices, refused_master);
    EXPECT_NE(result, 0) << "Setup with unreachable master should fail";

    // Case 2: Setup with invalid protocol
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    result = py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                    16 * 1024 * 1024, 16 * 1024 * 1024,
                                    "invalid_protocol", "", master_address_);
    EXPECT_NE(result, 0) << "Setup with invalid protocol should fail";

    // Case 3: Setup with empty hostname
    result = py_client_->setup_real("", "P2PHANDSHAKE", 16 * 1024 * 1024,
                                    16 * 1024 * 1024, FLAGS_protocol,
                                    rdma_devices, master_address_);
    EXPECT_NE(result, 0) << "Setup with empty hostname should fail";
}

// Operations on uninitialized client (before setup_real)
TEST_F(RealClientTest, ErrOperationsBeforeSetup) {
    const std::string key = "before_setup_key";
    const std::string data = "test_data";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    GLogMuter muter;
    EXPECT_NE(py_client_->put(key, data_span, config), 0)
        << "Put before setup should fail";

    EXPECT_EQ(py_client_->get_buffer(key), nullptr)
        << "get_buffer before setup should return nullptr";

    EXPECT_LT(py_client_->isExist(key), 0)
        << "isExist before setup should return negative";

    EXPECT_NE(py_client_->remove(key), 0) << "remove before setup should fail";

    EXPECT_LT(py_client_->getSize(key), 0)
        << "getSize before setup should return negative";

    EXPECT_NE(py_client_->removeAll(), 0)
        << "removeAll before setup should fail";
    // tearDownAll should be idempotent even before setup
    EXPECT_EQ(py_client_->tearDownAll(), 0)
        << "tearDownAll before setup should succeed (no-op)";
}

// Get / query non-existent keys after proper setup
TEST_F(RealClientTest, ErrGetNonExistentKey) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    GLogMuter muter;

    // isExist should return 0 (not found)
    EXPECT_EQ(py_client_->isExist("nonexistent_key"), 0)
        << "isExist for missing key should return 0";

    EXPECT_EQ(py_client_->get_buffer("nonexistent_key"), nullptr)
        << "get_buffer for missing key should return nullptr";

    EXPECT_LT(py_client_->getSize("nonexistent_key"), 0)
        << "getSize for missing key should return negative";

    // get_into should return error
    char buf[64];
    int reg = py_client_->register_buffer(buf, sizeof(buf));
    EXPECT_EQ(reg, 0) << "Buffer registration should succeed";
    EXPECT_LT(py_client_->get_into("nonexistent_key", buf, sizeof(buf)), 0)
        << "get_into for missing key should return negative";
    EXPECT_EQ(py_client_->unregister_buffer(buf), 0);

    // batch_get_buffer should return vector of nullptrs
    auto handles =
        py_client_->batch_get_buffer({"no_key_1", "no_key_2", "no_key_3"});
    ASSERT_EQ(handles.size(), 3u);
    for (size_t i = 0; i < handles.size(); ++i) {
        EXPECT_EQ(handles[i], nullptr)
            << "batch_get_buffer[" << i << "] should be nullptr";
    }
}

// Get after remove
TEST_F(RealClientTest, ErrGetAfterRemove) {
    const uint64_t kv_lease_ttl_ = 1;
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_default_kv_lease_ttl(kv_lease_ttl_)
                                  .build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "remove_then_get_key";
    const std::string data = "some_data_to_remove";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    // Put and verify existence
    ASSERT_EQ(py_client_->put(key, data_span, config), 0);
    EXPECT_EQ(py_client_->isExist(key), 1) << "Key should exist after put";

    // Remove
    std::this_thread::sleep_for(std::chrono::milliseconds(kv_lease_ttl_));
    EXPECT_EQ(py_client_->remove(key), 0) << "Remove should succeed";

    // Verify key is gone
    EXPECT_EQ(py_client_->isExist(key), 0)
        << "Key should not exist after remove";
    GLogMuter muter;
    EXPECT_EQ(py_client_->get_buffer(key), nullptr)
        << "get_buffer should return nullptr after remove";

    // Second remove should not crash (may return 0 or error)
    py_client_->remove(key);
}

// Duplicate put with same key
TEST_F(RealClientTest, ErrDuplicatePutSameKey) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    const std::string key = "duplicate_put_key";
    const std::string data1 = "first_value";
    const std::string data2 = "second_value_longer";
    ReplicateConfig config;
    config.replica_num = 1;

    // First put
    std::span<const char> span1(data1.data(), data1.size());
    ASSERT_EQ(py_client_->put(key, span1, config), 0)
        << "First put should succeed";
    EXPECT_EQ(py_client_->isExist(key), 1);

    // Second put with different data on the same key
    std::span<const char> span2(data2.data(), data2.size());
    EXPECT_EQ(0, py_client_->put(key, span2, config));

    // If the second put succeeds, verify we get the original data
    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr) << "get_buffer should succeed";
    EXPECT_EQ(buf->size(), data1.size())
        << "Buffer size should match original data from the first put";
    std::string retrieved(static_cast<const char*>(buf->ptr()), buf->size());
    EXPECT_EQ(retrieved, data1)
        << "Retrieved data should match original data from the first put";
}

// Buffer registration edge cases
TEST_F(RealClientTest, ErrBufferRegistrationErrors) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    // Unregister a buffer that was never registered
    {
        char unregistered_buf[64];
        GLogMuter muter;
        int result = py_client_->unregister_buffer(unregistered_buf);
        EXPECT_NE(result, 0) << "Unregistering unknown buffer should fail";
    }

    // Normal register then duplicate register
    {
        char buf[1024];
        EXPECT_EQ(py_client_->register_buffer(buf, sizeof(buf)), 0)
            << "First registration should succeed";

        // Second registration of the same memory
        {
            GLogMuter muter;
            EXPECT_NE(py_client_->register_buffer(buf, sizeof(buf)), 0)
                << "Duplicate registration of the same buffer should fail.";
        }

        // Cleanup
        EXPECT_EQ(py_client_->unregister_buffer(buf), 0)
            << "Unregistration should succeed";
    }
}

// ===================== Upsert Interface Tests =====================

// Test upsert(key, span) — copy semantics, single key
TEST_F(RealClientTest, UpsertBasic) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    // Case A: upsert a new key
    const std::string data_v1 = "upsert_basic_v1!";
    const std::string key = "upsert_basic_key";
    std::span<const char> span_v1(data_v1.data(), data_v1.size());
    EXPECT_EQ(py_client_->upsert(key, span_v1, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v1);

    // Case B: upsert same size — in-place update
    const std::string data_v2 = "upsert_basic_v2!";
    std::span<const char> span_v2(data_v2.data(), data_v2.size());
    EXPECT_EQ(py_client_->upsert(key, span_v2, config), 0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v2);
}

// Test upsert_from(key, buffer, size) — zero-copy, single key
TEST_F(RealClientTest, UpsertFrom) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "upsert_from_key";

    // Put initial data
    std::string data_v1(64, 'A');
    EXPECT_EQ(py_client_->register_buffer(data_v1.data(), data_v1.size()), 0);
    EXPECT_EQ(
        py_client_->upsert_from(key, data_v1.data(), data_v1.size(), config),
        0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v1);

    // Upsert same size with different content
    std::string data_v2(64, 'B');
    EXPECT_EQ(py_client_->register_buffer(data_v2.data(), data_v2.size()), 0);
    EXPECT_EQ(
        py_client_->upsert_from(key, data_v2.data(), data_v2.size(), config),
        0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              data_v2);

    py_client_->unregister_buffer(data_v1.data());
    py_client_->unregister_buffer(data_v2.data());
}

// Test upsert_parts(key, spans) — multi-part copy, single key
TEST_F(RealClientTest, UpsertParts) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "upsert_parts_key";

    // Upsert from multiple parts
    const std::string part1 = "Hello, ";
    const std::string part2 = "World!";
    const std::string expected = part1 + part2;
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part1.data(), part1.size());
    parts.emplace_back(part2.data(), part2.size());

    EXPECT_EQ(py_client_->upsert_parts(key, parts, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(buf->size(), expected.size());
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected);

    // Upsert again with different parts, same total size
    const std::string part3 = "Goodbye";
    const std::string part4 = "Moon!!";
    const std::string expected2 = part3 + part4;
    ASSERT_EQ(expected2.size(), expected.size());
    std::vector<std::span<const char>> parts2;
    parts2.emplace_back(part3.data(), part3.size());
    parts2.emplace_back(part4.data(), part4.size());

    EXPECT_EQ(py_client_->upsert_parts(key, parts2, config), 0);

    buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected2);
}

// Test batch_upsert_from(keys, buffers, sizes) — zero-copy, batch
TEST_F(RealClientTest, BatchUpsertFrom) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    // Prepare 3 keys with registered buffers
    std::string data0(32, 'X');
    std::string data1(32, 'Y');
    std::string data2(32, 'Z');
    EXPECT_EQ(py_client_->register_buffer(data0.data(), data0.size()), 0);
    EXPECT_EQ(py_client_->register_buffer(data1.data(), data1.size()), 0);
    EXPECT_EQ(py_client_->register_buffer(data2.data(), data2.size()), 0);

    std::vector<std::string> keys = {"batch_upsert_0", "batch_upsert_1",
                                     "batch_upsert_2"};
    std::vector<void*> buffers = {data0.data(), data1.data(), data2.data()};
    std::vector<size_t> sizes = {data0.size(), data1.size(), data2.size()};

    auto results = py_client_->batch_upsert_from(keys, buffers, sizes, config);
    ASSERT_EQ(results.size(), 3);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_EQ(results[i], 0)
            << "batch_upsert_from failed for key " << keys[i];
    }

    // Verify each key
    std::vector<std::string*> expected = {&data0, &data1, &data2};
    for (size_t i = 0; i < keys.size(); ++i) {
        auto buf = py_client_->get_buffer(keys[i]);
        ASSERT_NE(buf, nullptr) << "get_buffer failed for " << keys[i];
        EXPECT_EQ(
            std::string(static_cast<const char*>(buf->ptr()), buf->size()),
            *expected[i]);
    }

    py_client_->unregister_buffer(data0.data());
    py_client_->unregister_buffer(data1.data());
    py_client_->unregister_buffer(data2.data());
}

// Test upsert_batch(keys, spans) — copy semantics, batch
TEST_F(RealClientTest, UpsertBatch) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    const std::string rdma_devices = (FLAGS_protocol == std::string("rdma"))
                                         ? FLAGS_device_name
                                         : std::string("");
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024,
                               FLAGS_protocol, rdma_devices, master_address_),
        0);

    ReplicateConfig config;
    config.replica_num = 1;

    std::vector<std::string> keys = {"upsert_batch_0", "upsert_batch_1",
                                     "upsert_batch_2"};
    std::string val0 = "value_for_key_0!";
    std::string val1 = "value_for_key_1!";
    std::string val2 = "value_for_key_2!";
    std::vector<std::span<const char>> values;
    values.emplace_back(val0.data(), val0.size());
    values.emplace_back(val1.data(), val1.size());
    values.emplace_back(val2.data(), val2.size());

    EXPECT_EQ(py_client_->upsert_batch(keys, values, config), 0);

    // Verify each key
    std::vector<std::string*> expected = {&val0, &val1, &val2};
    for (size_t i = 0; i < keys.size(); ++i) {
        auto buf = py_client_->get_buffer(keys[i]);
        ASSERT_NE(buf, nullptr) << "get_buffer failed for " << keys[i];
        EXPECT_EQ(
            std::string(static_cast<const char*>(buf->ptr()), buf->size()),
            *expected[i]);
    }
}

// ===================== Batch Existence Tests =====================

TEST_F(RealClientTest, BatchIsExistMixed) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;

    const std::string data = "batch_exist_data";
    std::span<const char> data_span(data.data(), data.size());
    ASSERT_EQ(py_client_->put("exist_key_1", data_span, config), 0);
    ASSERT_EQ(py_client_->put("exist_key_2", data_span, config), 0);

    std::vector<std::string> keys = {"exist_key_1", "missing_key",
                                     "exist_key_2", "also_missing"};
    auto results = py_client_->batchIsExist(keys);
    ASSERT_EQ(results.size(), 4u);
    EXPECT_EQ(results[0], 1) << "exist_key_1 should exist";
    EXPECT_EQ(results[1], 0) << "missing_key should not exist";
    EXPECT_EQ(results[2], 1) << "exist_key_2 should exist";
    EXPECT_EQ(results[3], 0) << "also_missing should not exist";
}

TEST_F(RealClientTest, ErrBatchIsExistBeforeSetup) {
    GLogMuter muter;
    std::vector<std::string> keys = {"k1", "k2"};
    auto results = py_client_->batchIsExist(keys);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_LT(results[i], 0)
            << "batchIsExist[" << i << "] before setup should return negative";
    }
}

// ===================== GetSize Tests =====================

TEST_F(RealClientTest, GetSizeBasic) {
    StartMasterAndSetupClient();

    const std::string data = "getsize_payload_123";
    const std::string key = "getsize_key";
    std::span<const char> data_span(data.data(), data.size());
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_EQ(py_client_->put(key, data_span, config), 0);
    int64_t size = py_client_->getSize(key);
    EXPECT_EQ(size, static_cast<int64_t>(data.size()))
        << "getSize should return exact data length";
}

TEST_F(RealClientTest, ErrGetSizeBeforeSetup) {
    GLogMuter muter;
    EXPECT_LT(py_client_->getSize("any_key"), 0)
        << "getSize before setup should return negative";
}

// ===================== RemoveByRegex Tests =====================

TEST_F(RealClientTest, RemoveByRegexBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "regex_data";
    std::span<const char> data_span(data.data(), data.size());

    ASSERT_EQ(py_client_->put("prefix_alpha", data_span, config), 0);
    ASSERT_EQ(py_client_->put("prefix_beta", data_span, config), 0);
    ASSERT_EQ(py_client_->put("other_key", data_span, config), 0);

    long removed = py_client_->removeByRegex("^prefix_.*");
    EXPECT_EQ(removed, 2) << "Should remove exactly the two prefix_ keys";

    EXPECT_EQ(py_client_->isExist("prefix_alpha"), 0);
    EXPECT_EQ(py_client_->isExist("prefix_beta"), 0);
    EXPECT_EQ(py_client_->isExist("other_key"), 1)
        << "Non-matching key should survive";
}

TEST_F(RealClientTest, RemoveByRegexNoMatch) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "no_match_data";
    std::span<const char> data_span(data.data(), data.size());
    ASSERT_EQ(py_client_->put("some_key", data_span, config), 0);

    long removed = py_client_->removeByRegex("^nonexistent_pattern_.*");
    EXPECT_EQ(removed, 0) << "No keys should match";
    EXPECT_EQ(py_client_->isExist("some_key"), 1)
        << "Existing key should remain";
}

TEST_F(RealClientTest, ErrRemoveByRegexBeforeSetup) {
    GLogMuter muter;
    long result = py_client_->removeByRegex(".*");
    EXPECT_LT(result, 0) << "removeByRegex before setup should return negative";
}

// ===================== RemoveAll Edge Cases =====================

TEST_F(RealClientTest, RemoveAllOnEmptyStore) {
    StartMasterAndSetupClient();
    long removed = py_client_->removeAll();
    EXPECT_EQ(removed, 0) << "removeAll on empty store should return 0";
}

// ===================== BatchRemove Tests =====================

TEST_F(RealClientTest, BatchRemoveBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string data = "batch_rm_data";
    std::span<const char> data_span(data.data(), data.size());

    ASSERT_EQ(py_client_->put("brm_1", data_span, config), 0);
    ASSERT_EQ(py_client_->put("brm_2", data_span, config), 0);
    ASSERT_EQ(py_client_->put("brm_3", data_span, config), 0);

    std::vector<std::string> keys_to_remove = {"brm_1", "brm_3"};
    auto results = py_client_->batchRemove(keys_to_remove);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_EQ(results[i], 0) << "batchRemove[" << i << "] should succeed";
    }

    EXPECT_EQ(py_client_->isExist("brm_1"), 0);
    EXPECT_EQ(py_client_->isExist("brm_2"), 1) << "brm_2 should survive";
    EXPECT_EQ(py_client_->isExist("brm_3"), 0);
}

TEST_F(RealClientTest, BatchRemoveNonExistentKeys) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> keys = {"never_existed_1", "never_existed_2"};
    auto results = py_client_->batchRemove(keys);
    ASSERT_EQ(results.size(), 2u);
}

TEST_F(RealClientTest, ErrBatchRemoveBeforeSetup) {
    GLogMuter muter;
    std::vector<std::string> keys = {"k1", "k2"};
    auto results = py_client_->batchRemove(keys);
    ASSERT_EQ(results.size(), 2u);
    for (size_t i = 0; i < results.size(); ++i) {
        EXPECT_NE(results[i], 0)
            << "batchRemove[" << i << "] before setup should fail";
    }
}

// ===================== PutParts Tests =====================

TEST_F(RealClientTest, PutPartsBasic) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "put_parts_key";

    const std::string part1 = "Hello, ";
    const std::string part2 = "Parts!";
    const std::string expected = part1 + part2;
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part1.data(), part1.size());
    parts.emplace_back(part2.data(), part2.size());

    EXPECT_EQ(py_client_->put_parts(key, parts, config), 0);

    auto buf = py_client_->get_buffer(key);
    ASSERT_NE(buf, nullptr);
    EXPECT_EQ(buf->size(), expected.size());
    EXPECT_EQ(std::string(static_cast<const char*>(buf->ptr()), buf->size()),
              expected);
}

TEST_F(RealClientTest, ErrPutPartsBeforeSetup) {
    GLogMuter muter;
    const std::string part = "data";
    std::vector<std::span<const char>> parts;
    parts.emplace_back(part.data(), part.size());
    ReplicateConfig config;
    config.replica_num = 1;
    EXPECT_NE(py_client_->put_parts("key", parts, config), 0)
        << "put_parts before setup should fail";
}

// ===================== PutBatch and GetBatch Tests =====================

TEST_F(RealClientTest, PutBatchThenBatchGetBuffer) {
    StartMasterAndSetupClient();

    ReplicateConfig config;
    config.replica_num = 1;

    std::vector<std::string> keys = {"batch_kv_0", "batch_kv_1", "batch_kv_2"};
    std::string val0 = "value_zero";
    std::string val1 = "value_one!";
    std::string val2 = "value_two!";
    std::vector<std::span<const char>> values;
    values.emplace_back(val0.data(), val0.size());
    values.emplace_back(val1.data(), val1.size());
    values.emplace_back(val2.data(), val2.size());

    ASSERT_EQ(py_client_->put_batch(keys, values, config), 0);

    auto handles = py_client_->batch_get_buffer(keys);
    ASSERT_EQ(handles.size(), 3u);

    std::vector<std::string*> expected = {&val0, &val1, &val2};
    for (size_t i = 0; i < handles.size(); ++i) {
        ASSERT_NE(handles[i], nullptr)
            << "Handle " << i << " should not be null";
        EXPECT_EQ(std::string(static_cast<const char*>(handles[i]->ptr()),
                              handles[i]->size()),
                  *expected[i])
            << "Data mismatch for key " << keys[i];
    }
}

// ===================== HealthCheck Tests =====================

TEST_F(RealClientTest, HealthCheckAfterSetup) {
    StartMasterAndSetupClient();
    EXPECT_EQ(py_client_->health_check(), HC_HEALTHY)
        << "health_check should return HEALTHY after setup";
}

TEST_F(RealClientTest, HealthCheckBeforeSetup) {
    int result = py_client_->health_check();
    EXPECT_EQ(result, HC_NOT_INITIALIZED)
        << "health_check before setup should return NOT_INITIALIZED";
}

// ===================== GetHostname Tests =====================

TEST_F(RealClientTest, GetHostnameAfterSetup) {
    StartMasterAndSetupClient();
    std::string hostname = py_client_->get_hostname();
    EXPECT_FALSE(hostname.empty()) << "get_hostname should return non-empty";
    EXPECT_EQ(hostname, "localhost:17813")
        << "get_hostname should match the configured hostname";
}

// ===================== Double TearDown Tests =====================

TEST_F(RealClientTest, DoubleTearDownIsIdempotent) {
    StartMasterAndSetupClient();

    EXPECT_EQ(py_client_->tearDownAll(), 0) << "First teardown should succeed";
    EXPECT_EQ(py_client_->tearDownAll(), 0)
        << "Second teardown should also succeed (idempotent)";
}

// ===================== Empty Batch Operations =====================

TEST_F(RealClientTest, EmptyBatchOperations) {
    StartMasterAndSetupClient();

    std::vector<std::string> empty_keys;
    std::vector<std::span<const char>> empty_values;
    ReplicateConfig config;
    config.replica_num = 1;

    EXPECT_EQ(py_client_->put_batch(empty_keys, empty_values, config), 0)
        << "put_batch with empty input should succeed";

    auto handles = py_client_->batch_get_buffer(empty_keys);
    EXPECT_TRUE(handles.empty())
        << "batch_get_buffer with empty input should return empty";

    auto exist_results = py_client_->batchIsExist(empty_keys);
    EXPECT_TRUE(exist_results.empty())
        << "batchIsExist with empty input should return empty";

    auto remove_results = py_client_->batchRemove(empty_keys);
    EXPECT_TRUE(remove_results.empty())
        << "batchRemove with empty input should return empty";
}

// ===================== Mount Segment Edge Cases =====================

TEST_F(RealClientTest, ErrMountNonExistentFile) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> segment_ids;
    int ret =
        py_client_->mountSegment("/tmp/mooncake_nonexistent_file_12345", 0,
                                 4096, FLAGS_protocol, "", segment_ids);
    EXPECT_NE(ret, 0) << "Mounting non-existent file should fail";
    EXPECT_TRUE(segment_ids.empty());
}

TEST_F(RealClientTest, ErrUnmountInvalidSegmentIds) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> bogus_ids = {
        "00000000-0000-0000-0000-000000000000"};
    int ret = py_client_->unmountSegment(bogus_ids);
    EXPECT_NE(ret, 0) << "Unmounting non-existent segment ids should fail";
}

TEST_F(RealClientTest, ErrUnmountAndFreeInvalidSegmentIds) {
    StartMasterAndSetupClient();

    GLogMuter muter;
    std::vector<std::string> bogus_ids = {
        "00000000-0000-0000-0000-000000000000"};
    int ret = py_client_->unmountAndFreeSegment(bogus_ids);
    EXPECT_NE(ret, 0)
        << "Unmount-and-free of non-existent segment ids should fail";
}

#if defined(USE_SUNRISE)
TEST_F(RealClientTest, SetupWithConfigDictAcceptsSunriseLink) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()))
        << "Failed to start in-proc master";
    master_address_ = master_.master_address();

    ConfigDict config;
    config[CONFIG_KEY_LOCAL_HOSTNAME] = "localhost:17813";
    config[CONFIG_KEY_METADATA_SERVER] = "P2PHANDSHAKE";
    config[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = std::to_string(16 * 1024 * 1024);
    config[CONFIG_KEY_LOCAL_BUFFER_SIZE] = std::to_string(16 * 1024 * 1024);
    config[CONFIG_KEY_PROTOCOL] = "sunrise_link";
    config[CONFIG_KEY_MASTER_SERVER_ADDR] = master_address_;

    auto result = py_client_->setup_internal(config);
    ASSERT_TRUE(result.has_value())
        << "setup_internal(ConfigDict) should accept sunrise_link protocol";
}

TEST_F(RealClientTest, SetupAcceptsSunriseLink) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    int result = py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                        16 * 1024 * 1024, 16 * 1024 * 1024,
                                        "sunrise_link", "", master_address_);
    EXPECT_EQ(result, 0) << "sunrise_link should work with Classic TE";
}

TEST_F(RealClientTest, SunriseLinkHostPutGetRemove) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     "sunrise_link", "", master_address_),
              0);

    const std::string key = "sunrise_link_host_key";
    const std::string value = "sunrise_link_host_value";
    std::span<const char> data_span(value.data(), value.size());
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_EQ(py_client_->put(key, data_span, config), 0);

    {
        auto buffer_handle = py_client_->get_buffer(key);
        ASSERT_NE(buffer_handle, nullptr);
        std::string actual(static_cast<const char*>(buffer_handle->ptr()),
                           buffer_handle->size());
        EXPECT_EQ(actual, value);
    }

    EXPECT_EQ(py_client_->remove(key, true), 0);
    EXPECT_EQ(py_client_->isExist(key), 0);
}
#endif

namespace {

// Records RegisterMemory/UnregisterMemory calls so tests can assert on the
// client-side NoF registration lifecycle without SPDK.
class RecordingNofInitiator : public NVMeoFInitiator {
   public:
    NofSegmentHandle* OpenSegment(const std::string&) override {
        return nullptr;
    }
    bool ProbeSegment(const std::string&, uint32_t, std::string*) override {
        return false;
    }
    uint32_t GetBlockSize(const NofSegmentHandle*) override {
        return kInvalidBlockSize;
    }
    int SubmitIO(NofSegmentHandle*, void*, uint64_t, uint64_t, NofIOOp,
                 NofIOAdaptor*) override {
        return -EINVAL;
    }
    int64_t PollCompletion(NofSegmentHandle*, uint32_t) override { return 0; }

    ErrorCode RegisterMemory(void* ptr, size_t size) override {
        if (before_register_) before_register_();
        std::lock_guard<std::mutex> lock(mu_);
        ++register_calls_;
        if (register_result_ != ErrorCode::OK) {
            return register_result_;
        }
        registered_[ptr] = size;
        return ErrorCode::OK;
    }

    ErrorCode UnregisterMemory(void* ptr) override {
        if (before_unregister_) before_unregister_(ptr);
        std::lock_guard<std::mutex> lock(mu_);
        ++unregister_calls_;
        if (unregister_result_ != ErrorCode::OK) {
            return unregister_result_;
        }
        unregistered_.push_back(ptr);
        return ErrorCode::OK;
    }

    NofCapabilities GetCapabilities() const override { return {}; }

    bool WasUnregistered(void* ptr) const {
        std::lock_guard<std::mutex> lock(mu_);
        return std::find(unregistered_.begin(), unregistered_.end(), ptr) !=
               unregistered_.end();
    }

    mutable std::mutex mu_;
    std::function<void()> before_register_;
    std::function<void(void*)> before_unregister_;
    int register_calls_ = 0;
    int unregister_calls_ = 0;
    ErrorCode register_result_ = ErrorCode::OK;
    ErrorCode unregister_result_ = ErrorCode::OK;
    std::map<void*, size_t> registered_;
    std::vector<void*> unregistered_;
};

// Clears the NoF runtime factory seam even when the test body fails.
struct NofFactoryGuard {
    ~NofFactoryGuard() { RealClient::SetNofRuntimeFactoryForTesting(nullptr); }
};

// Clears the TE unregister hook even when the test body fails.
struct TeUnregisterHookGuard {
    ~TeUnregisterHookGuard() {
        RealClient::SetTeUnregisterHookForTesting(nullptr);
    }
};

}  // namespace

TEST_F(RealClientTest, ConcurrentDuplicateRegistrationTakesOneStoreLease) {
    ScopedEnvVar use_tent("MC_USE_TENT");
    ScopedEnvVar use_tev1("MC_USE_TEV1");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });
    auto engine = std::make_shared<TransferEngine>(false);
    ASSERT_EQ(engine->init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(engine->enableMemoryRegistrationReuse(), 0);
    ASSERT_EQ(
        py_client_->setup_real(engine->getLocalIpAndPort(), P2PHANDSHAKE, 0, 0,
                               "tcp", "", master_.master_address(), engine),
        0);

    std::vector<char> buffer(4096);
    auto* addr = buffer.data();
    ASSERT_EQ(engine->registerLocalMemory(addr, buffer.size()), 0);  // PD lease
    EXPECT_EQ(py_client_->register_buffer(addr, 0),
              toInt(ErrorCode::INVALID_PARAMS));

    // Pause the first call after TE registration and before Store publishes
    // its record, so the duplicate reliably reaches the original race window.
    std::atomic<bool> first{true};
    std::promise<void> entered, resume;
    initiator->before_register_ = [&] {
        if (first.exchange(false)) {
            entered.set_value();
            resume.get_future().wait_for(std::chrono::seconds(10));
        }
    };
    auto registering = std::async(std::launch::async, [&] {
        return py_client_->register_buffer(addr, buffer.size());
    });
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(py_client_->register_buffer(addr, buffer.size()),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(py_client_->unregister_buffer(addr),
              toInt(ErrorCode::NOT_REGISTERED));
    resume.set_value();
    ASSERT_EQ(registering.get(), 0);
    initiator->before_register_ = {};
    EXPECT_EQ(initiator->register_calls_, 1);
    EXPECT_EQ(py_client_->unregister_buffer(addr), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
    EXPECT_EQ(py_client_->unregister_buffer(addr),
              toInt(ErrorCode::NOT_REGISTERED));
    EXPECT_TRUE(engine->checkOverlap(addr, buffer.size()));
    ASSERT_EQ(engine->unregisterLocalMemory(addr), 0);
    EXPECT_FALSE(engine->checkOverlap(addr, buffer.size()));
}

TEST_F(RealClientTest, UnregisterAllowsOtherBuffersToMakeProgress) {
    NofFactoryGuard factory_guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    ASSERT_EQ(py_client_->setup_real("localhost", P2PHANDSHAKE, 0, 0, "tcp", "",
                                     master_.master_address()),
              0);

    std::vector<char> target(4096), other(4096);
    ASSERT_EQ(py_client_->register_buffer(target.data(), target.size()), 0);

    // The backend stays in unregister until another thread finishes its
    // lookup and registration, or the timeout catches a registry lock stall.
    std::future<void> probe;
    auto check_progress = [&] {
        probe = std::async(std::launch::async, [&] {
            EXPECT_EQ(py_client_->register_buffer(other.data(), other.size()),
                      0);
            EXPECT_TRUE(
                py_client_->resolve_writable_buffer_region(other.data() + 1));
            EXPECT_FALSE(
                py_client_->resolve_writable_buffer_region(target.data() + 1));
        });
        EXPECT_EQ(probe.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
    };
    {
        SCOPED_TRACE("TE deregistration");
        TeUnregisterHookGuard hook_guard;
        RealClient::SetTeUnregisterHookForTesting(
            [&](void*) -> tl::expected<void, ErrorCode> {
                check_progress();
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            });
        EXPECT_EQ(py_client_->unregister_buffer(target.data()),
                  toInt(ErrorCode::INTERNAL_ERROR));
        ASSERT_TRUE(probe.valid());
        probe.get();
    }
    EXPECT_FALSE(py_client_->resolve_writable_buffer_region(target.data()));
    ASSERT_EQ(py_client_->unregister_buffer(other.data()), 0);

    SCOPED_TRACE("NoF cleanup on retry");
    std::future<int> duplicate;
    std::atomic<bool> first{true};
    initiator->before_unregister_ = [&](void* addr) {
        if (addr != target.data() || !first.exchange(false)) return;
        duplicate = std::async(std::launch::async, [&] {
            return py_client_->unregister_buffer(target.data());
        });
        check_progress();
    };
    EXPECT_EQ(py_client_->unregister_buffer(target.data()), 0);
    if (duplicate.valid()) {
        EXPECT_EQ(duplicate.get(), toInt(ErrorCode::NOT_REGISTERED));
    }
    initiator->before_unregister_ = {};
    ASSERT_TRUE(probe.valid());
    probe.get();
    EXPECT_EQ(py_client_->unregister_buffer(other.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 3);  // target once, other twice
}

// Regression test: closing a client without manually unregistering every
// buffer must still release its SPDK registrations (they live in the
// process-global page registry, so orphaned entries would outlive the client
// and a reopened client could reuse stale translation state).
TEST_F(RealClientTest, TearDownWithoutUnregisterReleasesNofRegistrations) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17931", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->register_calls_, 1);

    // Close WITHOUT unregister_buffer: teardown must release the
    // registration anyway.
    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Reopen: a new client with a fresh initiator registers the same buffer
    // cleanly, with no stale state carried over.
    auto initiator2 = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator2]() {
        return NofRuntime{initiator2, std::make_shared<SystemDmaAllocator>()};
    });
    py_client_ = RealClient::create();
    ASSERT_EQ(py_client_->setup_real("localhost:17932", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator2->register_calls_, 1);
    EXPECT_EQ(initiator->register_calls_, 1);  // old initiator untouched

    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_TRUE(initiator2->WasUnregistered(buffer.data()));
}

// Regression test: a failed NoF registration must NOT fail register_buffer
// as a whole; the buffer remains usable for non-NoF transfers.
TEST_F(RealClientTest, RegisterBufferSucceedsWhenNofRegistrationFails) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    initiator->register_result_ = ErrorCode::INTERNAL_ERROR;
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17933", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    // The NoF registration is attempted and fails, but the TE registration —
    // and therefore register_buffer — succeeds.
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->register_calls_, 1);

    // unregister_buffer works; the NoF unregister is an idempotent no-op for
    // a buffer the initiator never registered.
    ASSERT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
}

// A failed NoF cleanup must not be reported as a successful
// unregister_buffer: the API propagates the error and keeps the buffer
// recorded so teardown retries the cleanup after TE is unregistered.
TEST_F(RealClientTest, UnregisterBufferPropagatesNofCleanupFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17934", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    // Backend cleanup fails: unregister_buffer must fail and must NOT drop
    // the buffer record.
    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // Backend recovers: teardown retries the pending cleanup even though TE
    // was already unregistered.
    initiator->unregister_result_ = ErrorCode::OK;
    ASSERT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));
}

// A second unregister_buffer must reach the NoF cleanup even after the first
// attempt already unregistered TE (TE then reports the buffer as
// unregistered and would otherwise return early).
TEST_F(RealClientTest, UnregisterBufferRetryReachesNofCleanup) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17935", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // Without closing the client: the retry reaches the NoF cleanup.
    initiator->unregister_result_ = ErrorCode::OK;
    EXPECT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Fully unregistered now: a third call has no record left and returns
    // the TE error without touching the NoF side.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);

    // TENT can report success for an already-unregistered address. Store's
    // missing record must still prevent another NoF cleanup in that case.
    {
        TeUnregisterHookGuard hook_guard;
        RealClient::SetTeUnregisterHookForTesting(
            [](void*) -> tl::expected<void, ErrorCode> { return {}; });
        EXPECT_EQ(py_client_->unregister_buffer(buffer.data()),
                  toInt(ErrorCode::NOT_REGISTERED));
        EXPECT_EQ(initiator->unregister_calls_, 2);
    }

    ASSERT_EQ(py_client_->tearDownAll(), 0);
}

// Regression test: teardown must NOT report success when a NoF cleanup
// fails — caller-owned buffers may still be DMA-translated, so the failure
// must surface (and the buffer stays recorded). A repeated teardown must
// keep reporting the failure instead of decaying into success, and must
// heal once the backend recovers.
TEST_F(RealClientTest, TearDownReportsNofCleanupFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17943", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);

    initiator->unregister_result_ = ErrorCode::INTERNAL_ERROR;
    EXPECT_NE(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    // The first teardown latched closed_, but the failure is terminal until
    // the cleanup actually succeeds: a second call retries the cleanup walk
    // and must still report the failure.
    EXPECT_NE(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 2);

    // The backend recovers: the retry heals and teardown reports success.
    initiator->unregister_result_ = ErrorCode::OK;
    EXPECT_EQ(py_client_->tearDownAll(), 0);
    EXPECT_EQ(initiator->unregister_calls_, 3);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));
}

// Regression test for a partially failed TE deregistration: the first
// unregister_buffer attempt fails inside TE (e.g. ibv_dereg_mr), and the
// retry sees NOT_REGISTERED because TE metadata was already removed. The
// store must still reach the NoF cleanup on the retry and must not report
// success before every layer is clean.
TEST_F(RealClientTest, UnregisterBufferRecoversAfterTePartialFailure) {
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();

    NofFactoryGuard guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });

    ASSERT_EQ(py_client_->setup_real("localhost:17944", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_),
              0);

    std::vector<char> buffer(1 << 20);
    ASSERT_EQ(py_client_->register_buffer(buffer.data(), buffer.size()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 0);

    // Replay the TE failure sequence: the first call fails as a partial
    // deregistration, the second reports NOT_REGISTERED (TE metadata was
    // removed before the MR deregistration failed).
    TeUnregisterHookGuard hook_guard;
    int hook_calls = 0;
    RealClient::SetTeUnregisterHookForTesting(
        [&hook_calls](void*) -> tl::expected<void, ErrorCode> {
            ++hook_calls;
            if (hook_calls == 1) {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            return tl::unexpected(ErrorCode::NOT_REGISTERED);
        });

    // First attempt: real TE failure propagates, record kept, NoF untouched.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 0);

    // Retry: NOT_REGISTERED is a truthful "TE clean" (the TE side retries a
    // stuck MR deregistration before reporting it), so the store proceeds to
    // the NoF cleanup and completes.
    EXPECT_EQ(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);
    EXPECT_TRUE(initiator->WasUnregistered(buffer.data()));

    // Fully cleaned: a third call has no record and fails without touching
    // the NoF side.
    EXPECT_NE(py_client_->unregister_buffer(buffer.data()), 0);
    EXPECT_EQ(initiator->unregister_calls_, 1);

    ASSERT_EQ(py_client_->tearDownAll(), 0);
}

// Regression for the read-side half of the dangling-replica problem: a
// COMPLETE LOCAL_DISK replica whose backing file physically disappeared
// used to make every read return empty bytes forever while the master kept
// advertising the key. The batch get path must now heal it like the Put
// path does: prove the file gone, evict the replica, and stop advertising
// the key instead of returning a silent empty value.
TEST_F(RealClientTest, BatchGetBufferHealsDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_dangling_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "dangling_local_disk_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    bool disk_ready = false;
    const auto offload_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (std::chrono::steady_clock::now() < offload_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) {
                disk_ready = true;
            }
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);

    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);
    ASSERT_EQ(py_client_->get_replica_desc(key).size(), 1u);
    ASSERT_TRUE(
        py_client_->get_replica_desc(key).front().is_local_disk_replica());

    // The disk-only read works before the wipe, so the later failure comes
    // from the missing file, not from a setup mistake.
    auto before = py_client_->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    // The #3709 shape: the backing files are wiped while the master keeps
    // the completed replica in metadata.
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    // The dead replica must be evicted: the master stops advertising the
    // key instead of letting every later read come back empty.
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());
}

// fcczzz's race on #3889: a reader fails on replica R1, and before its
// verify reaches the owner a remove + re-put replaces R1 with a fresh
// record on the same owner. The conditional eviction must compare the
// reader's replica id against the master's current record atomically under
// the shard write lock and refuse when they differ, leaving the replacement
// untouched.
TEST_F(RealClientTest, ConditionalEvictLeavesReplacedReplicaUntouched) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_conditional_evict_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17814", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "conditional_evict_replace_race";
    ASSERT_EQ(py_client_->put(key, source), 0);

    Replica::Descriptor r1;
    {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) {
                    r1 = replica;
                    break;
                }
            }
            if (r1.is_local_disk_replica()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        ASSERT_TRUE(r1.is_local_disk_replica())
            << "no local disk replica advertised";
    }
    const UUID owner_id = r1.get_local_disk_descriptor().client_id;

    // The id the reader carries no longer matches the current record: the
    // eviction is refused and R1 stays.
    auto stale = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id + 1000);
    ASSERT_TRUE(stale.has_value());
    EXPECT_FALSE(*stale) << "an id that is not current must not evict";
    bool r1_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.is_local_disk_replica() && replica.id == r1.id) {
            r1_survives = true;
        }
    }
    EXPECT_TRUE(r1_survives);

    // The same call with the current id is the positive control: it evicts.
    auto current = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        EXPECT_FALSE(replica.is_local_disk_replica());
    }

    // Now the remove + re-put half of the race. The fresh object comes back
    // memory-only here: the bucket backend dedupes the re-offload against
    // its persisted entry (a separate quirk, not what this test pins down).
    // The stale verify carrying R1's id must still be refused and must not
    // disturb the replacement.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    const auto remove_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (py_client_->remove(key) != 0) {
        ASSERT_LT(std::chrono::steady_clock::now(), remove_deadline)
            << "remove never succeeded";
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(py_client_->put(key, source), 0);

    Replica::Descriptor fresh;
    {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_memory_replica() && replica.id != r1.id) {
                    fresh = replica;
                    break;
                }
            }
            if (fresh.is_memory_replica()) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_TRUE(fresh.is_memory_replica())
            << "re-put did not advertise a fresh memory replica";
    }

    auto after_reput = master_.service()->EvictDiskReplicaIfCurrent(
        owner_id, key, std::string(TenantId::kDefaultValue),
        ReplicaType::LOCAL_DISK, r1.id);
    ASSERT_TRUE(after_reput.has_value());
    EXPECT_FALSE(*after_reput)
        << "the replaced record must not answer a stale eviction";
    bool fresh_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.id == fresh.id) {
            fresh_survives = true;
        }
    }
    EXPECT_TRUE(fresh_survives);
}

// fcczzz's counterexample on #3889: two disk-only keys in separate bucket
// files on one owner, only A's file wiped. A failed batch must heal A while
// leaving the healthy B alone — the probe used to answer "gone" for B too,
// because it asked the raw object key against tenant-scoped storage keys
// and never checked the physical file.
TEST_F(RealClientTest, BatchGetBufferWipedSiblingPreservesHealthyReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_mixed_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key_a = "mixed_heal_missing";
    const std::string key_b = "mixed_heal_healthy";
    ASSERT_EQ(py_client_->put(key_a, source), 0);

    auto wait_disk_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(k)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (py_client_->batch_replica_clear({k}, "localhost:17813")
                    .size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica(key_a));
    ASSERT_TRUE(clear_memory_replica(key_a));

    // Everything in the offload dir right now belongs to A's bucket. B gets
    // its own bucket file later, so this snapshot is how we wipe only A.
    std::vector<std::filesystem::path> files_a;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        files_a.push_back(entry.path());
    }
    ASSERT_FALSE(files_a.empty());

    ASSERT_EQ(py_client_->put(key_b, source), 0);
    ASSERT_TRUE(wait_disk_replica(key_b));
    ASSERT_TRUE(clear_memory_replica(key_b));

    // Both disk-only reads work before the wipe, so the later failure comes
    // from the missing file, not from a setup mistake.
    auto before = py_client_->batch_get_buffer({key_a, key_b});
    ASSERT_EQ(before.size(), 2u);
    ASSERT_NE(before[0], nullptr);
    ASSERT_NE(before[1], nullptr);

    std::error_code ec;
    for (const auto& file : files_a) {
        std::filesystem::remove_all(file, ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key_a, key_b});
    ASSERT_EQ(after.size(), 2u);
    // A's backing file is proven gone: its replica is evicted and the read
    // surfaces a real miss.
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key_a).empty());
    // B's file is byte-for-byte intact: no eviction, and the read must
    // still return its data.
    ASSERT_NE(after[1], nullptr);
    EXPECT_EQ(py_client_->get_replica_desc(key_b).size(), 1u);
}

// fcczzz's second counterexample on #3889: request {A, B, B} with A's
// bucket file wiped and B healthy on the same owner. The batch dies
// wholesale, B's standalone retry succeeds, but the healed status used to
// stay an error, so the duplicate fan-out skipped the copy and the second B
// came back null.
TEST_F(RealClientTest, BatchGetBufferHealedKeyFeedsDuplicateFanOut) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_dup_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key_a = "dup_heal_missing";
    const std::string key_b = "dup_heal_healthy";
    ASSERT_EQ(py_client_->put(key_a, source), 0);

    auto wait_disk_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(k)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory_replica = [&](const std::string& k) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (py_client_->batch_replica_clear({k}, "localhost:17813")
                    .size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica(key_a));
    ASSERT_TRUE(clear_memory_replica(key_a));

    // Everything in the offload dir right now belongs to A's bucket.
    std::vector<std::filesystem::path> files_a;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        files_a.push_back(entry.path());
    }
    ASSERT_FALSE(files_a.empty());

    ASSERT_EQ(py_client_->put(key_b, source), 0);
    ASSERT_TRUE(wait_disk_replica(key_b));
    ASSERT_TRUE(clear_memory_replica(key_b));

    std::error_code ec;
    for (const auto& file : files_a) {
        std::filesystem::remove_all(file, ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = py_client_->batch_get_buffer({key_a, key_b, key_b});
    ASSERT_EQ(after.size(), 3u);
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key_a).empty());
    // Both B entries must carry the healed data: the primary is repopulated
    // by the bounded retry, the duplicate is served by the fan-out copy.
    ASSERT_NE(after[1], nullptr);
    ASSERT_NE(after[2], nullptr);
    EXPECT_EQ(std::memcmp(after[1]->ptr(), source.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(after[2]->ptr(), source.data(), kSize), 0);
    EXPECT_EQ(py_client_->get_replica_desc(key_b).size(), 1u);
}

// fcczzz's first counterexample on #3889: a truncated bucket file keeps the
// existence probe at kPresent while every read fails. The retry used to
// recurse with healing enabled, burning one arena buffer per level until
// allocation or the stack gave out; now it runs exactly once with healing
// off and surfaces the error. The file exists, so the replica must stay.
TEST_F(RealClientTest, BatchGetBufferTruncatedBucketFileSurfacesMiss) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_trunc_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "trunc_heal_missing";
    ASSERT_EQ(py_client_->put(key, source), 0);

    auto wait_disk_replica = [&]() {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : py_client_->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    ASSERT_TRUE(wait_disk_replica());
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto before = py_client_->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    // Truncate every bucket file: the physical file still exists, so the
    // heal probe keeps answering kPresent, but no read can succeed.
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        if (std::filesystem::is_regular_file(entry.path(), ec)) {
            std::filesystem::resize_file(entry.path(), 1024, ec);
            ASSERT_FALSE(ec) << ec.message();
        }
    }

    auto after = py_client_->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    // kPresent means no eviction: the key stays advertised even though this
    // read could not be served.
    EXPECT_EQ(py_client_->get_replica_desc(key).size(), 1u);
}

// fcczzz's review on #3889: the heal used to live only in the batch path
// and refused to act unless every COMPLETE replica was the caller's own
// LOCAL_DISK, so a remote reader could never evict the owner's dangling
// replica. A second client with no SSD of its own reads the owner's wiped
// replica through the single-key get path: the read misses, and the probe
// to the owner must still evict the dead replica.
TEST_F(RealClientTest,
       GetBufferRemoteReaderHealsOwnersDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_remote_get_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    // The owner holds the SSD offload; the reader has no disk of its own
    // and can only reach the replica over the owner's offload RPC. The
    // reader joins after the offload completes, the way a second node
    // would.
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "remote_reader_get_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_),
        0);

    // Sanity: the remote single-key read works while the file is there.
    ASSERT_NE(reader->get_buffer(key), nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // Nothing about the wiped replica belongs to the reader, yet its miss
    // must still get the dead replica evicted.
    EXPECT_EQ(reader->get_buffer(key), nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());

    reader->tearDownAll();
}

// Same remote-reader shape through the batch path: the reader's failed
// batch read must find the failed replica by the endpoint it actually read
// from and have the owner evict it.
TEST_F(RealClientTest,
       BatchGetBufferRemoteReaderHealsOwnersDanglingLocalDiskReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_remote_batch_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "remote_reader_batch_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // The reader joins after the offload completed, like a second node
    // would.
    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_),
        0);

    auto before = reader->batch_get_buffer({key});
    ASSERT_EQ(before.size(), 1u);
    ASSERT_NE(before[0], nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    auto after = reader->batch_get_buffer({key});
    ASSERT_EQ(after.size(), 1u);
    EXPECT_EQ(after[0], nullptr);
    EXPECT_TRUE(py_client_->get_replica_desc(key).empty());

    reader->tearDownAll();
}

// fcczzz's review on #3889: an SSD owner can hold objects recorded under a
// different tenant than its own. The verify handler used to probe the
// scoped file and emit the eviction under the owner's own tenant, so the
// probe missed the tenant-scoped file and the eviction went to a master
// record that does not exist (OBJECT_NOT_FOUND, swallowed as success),
// leaving the dangling replica advertised. The verify request now carries
// the reader's tenant, which always matches the tenant the write path
// scoped the file with, and both the probe and the eviction go through it.
//
// The owner is the cross-tenant side here: it runs on tenant-a while the
// object and its callers stay on default, which also keeps the memory
// replica clearable through the default-scoped batch_replica_clear RPC.
TEST_F(RealClientTest, GetBufferHealUsesReaderTenantForCrossTenantReplica) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_cross_tenant_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    // Tenant isolation has to be on for the mismatch to exist: with it off
    // the master resolves every tenant to default and the owner's tenant
    // can never differ from the object's.
    char quota_path[] = "/tmp/mooncake_tenant_quota_heal_XXXXXX.yaml";
    const int quota_fd = mkstemps(quota_path, 5);
    ASSERT_NE(quota_fd, -1);
    const char quota_yaml[] =
        "version: 1\n\ntenants:\n"
        "  - name: \"default\"\n    quota: 1073741824\n"
        "  - name: \"tenant-a\"\n    quota: 1073741824\n";
    ASSERT_EQ(::write(quota_fd, quota_yaml, sizeof(quota_yaml) - 1),
              (ssize_t)(sizeof(quota_yaml) - 1));
    ::close(quota_fd);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .set_enable_multi_tenants(true)
                                  .set_tenant_quota_connector_uri(quota_path)
                                  .build()));
    master_address_ = master_.master_address();
    // The SSD owner runs on tenant-a. The object and its caller stay on the
    // default tenant, so the offload file is written under the default
    // scope while the owner's own tenant is wrong for both the probe and
    // the eviction.
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_, nullptr, "", true,
                                     ssd_path_, "tenant-a"),
              0);

    // The caller mounts no segment of its own, so the put allocates on the
    // owner's segment and the offload task lands on the owner.
    auto caller = RealClient::create();
    ASSERT_EQ(caller->setup_real("localhost:17815", "P2PHANDSHAKE", 0,
                                 16 * 1024 * 1024, "tcp", "", master_address_),
              0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "cross_tenant_heal";
    ASSERT_EQ(caller->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : caller->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (caller->batch_replica_clear({key}, "localhost:17813").size() == 1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // Sanity: the cross-tenant remote read works while the file is there.
    ASSERT_NE(caller->get_buffer(key), nullptr);

    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // The probe must look under the caller's (default) tenant and the
    // eviction must hit the default master record; going out with the
    // owner's tenant-a leaves the dangling replica advertised here.
    EXPECT_EQ(caller->get_buffer(key), nullptr);
    EXPECT_TRUE(caller->get_replica_desc(key).empty());

    caller->tearDownAll();
    std::remove(quota_path);
}

// fcczzz's review on #3889 (isolation-off follow-up): with tenant isolation
// disabled the master resolves every request to "default", so the offload
// file is written under the default scope no matter what tenant a reader is
// configured with. A tenant-a reader's verify then probed the tenant-a
// scope, reported the healthy default-scoped file missing, and the master
// normalized the follow-up eviction to "default" and deleted that healthy
// replica. On a scoped miss the handler now also probes the default scope
// and answers undetermined instead of evicting on the ambiguity.
TEST_F(RealClientTest,
       GetBufferHealDoesNotEvictHealthyReplicaWhenTenancyIsOff) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_tenancy_off_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    // No enable_multi_tenants: the master resolves everything to "default".
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .build()));
    master_address_ = master_.master_address();
    ASSERT_EQ(
        py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                               16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                               master_address_, nullptr, "", true, ssd_path_),
        0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "tenancy_off_heal";
    ASSERT_EQ(py_client_->put(key, source), 0);

    const auto disk_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    bool disk_ready = false;
    while (std::chrono::steady_clock::now() < disk_deadline && !disk_ready) {
        for (const auto& replica : py_client_->get_replica_desc(key)) {
            if (replica.is_local_disk_replica()) disk_ready = true;
        }
        if (!disk_ready) {
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }
    ASSERT_TRUE(disk_ready);
    const auto clear_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    bool memory_cleared = false;
    while (std::chrono::steady_clock::now() < clear_deadline) {
        if (py_client_->batch_replica_clear({key}, "localhost:17813").size() ==
            1) {
            memory_cleared = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_TRUE(memory_cleared);

    // A reader configured for tenant-a still sees the replica (the master
    // resolves its query to "default"), but its storage read is scoped with
    // its own tenant and misses. Its verify must NOT evict the healthy
    // default replica.
    auto reader = RealClient::create();
    ASSERT_EQ(
        reader->setup_real("localhost:17814", "P2PHANDSHAKE", 16 * 1024 * 1024,
                           16 * 1024 * 1024, "tcp", "", master_address_,
                           nullptr, "", false, "", "tenant-a"),
        0);

    EXPECT_EQ(reader->get_buffer(key), nullptr);
    bool disk_replica_survives = false;
    for (const auto& replica : py_client_->get_replica_desc(key)) {
        if (replica.is_local_disk_replica()) disk_replica_survives = true;
    }
    EXPECT_TRUE(disk_replica_survives);

    reader->tearDownAll();
}

// fcczzz's review on #3889 (second round): with tenant isolation on, a
// tenant-scoped object whose backing file is gone must still be evicted
// even when a healthy same-named object sits under the default scope on the
// same owner. Probing the default scope on a tenant-scoped miss made the
// healthy default object shield the dangling tenant one: the verify
// answered undetermined forever and the dangling replica kept being
// advertised. The master now stamps the query's resolved tenant on
// GetReplicaListResponse, the reader forwards it in the verify request, and
// the owner probes and evicts under that exact scope instead of guessing.
// The lease has to outlive the local-disk read RPC. CI measured that
// RPC at 25ms, so the previous 10ms TTL expired after a successful
// read and get_buffer returned null. 1000ms still expires inside the
// 2s replica-clear wait used by these tests.
TEST_F(RealClientTest,
       GetBufferHealEvictsTenantReplicaDespiteHealthyDefaultScope) {
    ScopedEnvVar local_memcpy("MC_STORE_MEMCPY", "1");
    ScopedEnvVar heartbeat("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
    ScopedEnvVar storage_backend("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
                                 "bucket_storage_backend");
    ScopedEnvVar bucket_keys("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", "1");

    char path[] = "/tmp/mooncake_ssd_tenant_scope_heal_XXXXXX";
    const char* created = mkdtemp(path);
    ASSERT_NE(created, nullptr);
    ssd_path_ = created;

    char quota_path[] = "/tmp/mooncake_tenant_quota_scope_heal_XXXXXX.yaml";
    const int quota_fd = mkstemps(quota_path, 5);
    ASSERT_NE(quota_fd, -1);
    const char quota_yaml[] =
        "version: 1\n\ntenants:\n"
        "  - name: \"default\"\n    quota: 1073741824\n"
        "  - name: \"tenant-a\"\n    quota: 1073741824\n";
    ASSERT_EQ(::write(quota_fd, quota_yaml, sizeof(quota_yaml) - 1),
              (ssize_t)(sizeof(quota_yaml) - 1));
    ::close(quota_fd);

    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(1000)
                                  .set_enable_multi_tenants(true)
                                  .set_tenant_quota_connector_uri(quota_path)
                                  .build()));
    master_address_ = master_.master_address();
    // One SSD owner holds both scopes: it runs on tenant-a, and both the
    // tenant-a object and the default object offload onto its disk.
    ASSERT_EQ(py_client_->setup_real("localhost:17813", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_, nullptr, "", true,
                                     ssd_path_, "tenant-a"),
              0);

    auto tenant_caller = RealClient::create();
    ASSERT_EQ(tenant_caller->setup_real(
                  "localhost:17814", "P2PHANDSHAKE", 0, 16 * 1024 * 1024, "tcp",
                  "", master_address_, nullptr, "", false, "", "tenant-a"),
              0);
    auto default_caller = RealClient::create();
    ASSERT_EQ(default_caller->setup_real("localhost:17815", "P2PHANDSHAKE", 0,
                                         16 * 1024 * 1024, "tcp", "",
                                         master_address_),
              0);

    constexpr size_t kSize = 64 * 1024;
    std::vector<char> source(kSize);
    for (size_t i = 0; i < source.size(); ++i) {
        source[i] = static_cast<char>((i * 31 + 7) & 0xFF);
    }
    const std::string key = "tenant_scope_heal";

    auto wait_disk_ready = [&](RealClient* c) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto& replica : c->get_replica_desc(key)) {
                if (replica.is_local_disk_replica()) return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return false;
    };
    auto clear_memory = [&](RealClient* c) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (std::chrono::steady_clock::now() < deadline) {
            if (c->batch_replica_clear({key}, "localhost:17813").size() == 1) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return false;
    };

    // tenant-a's object first, then wipe the disk so its backing file is
    // gone while the master still advertises the replica.
    ASSERT_EQ(tenant_caller->put(key, source), 0);
    ASSERT_TRUE(wait_disk_ready(tenant_caller.get()));
    ASSERT_TRUE(clear_memory(tenant_caller.get()));
    std::error_code ec;
    for (const auto& entry : std::filesystem::directory_iterator(ssd_path_)) {
        std::filesystem::remove_all(entry.path(), ec);
        ASSERT_FALSE(ec) << ec.message();
    }

    // A healthy same-named object under the default scope on the same
    // owner.
    ASSERT_EQ(default_caller->put(key, source), 0);
    ASSERT_TRUE(wait_disk_ready(default_caller.get()));
    ASSERT_TRUE(clear_memory(default_caller.get()));

    // The tenant-a read misses on disk, the verify must probe the tenant-a
    // scope alone (the master resolved the query to tenant-a), prove the
    // file gone, and evict the dangling replica. The healthy default-scoped
    // object must not shield it and must not be touched.
    EXPECT_EQ(tenant_caller->get_buffer(key), nullptr);
    EXPECT_TRUE(tenant_caller->get_replica_desc(key).empty());
    EXPECT_NE(default_caller->get_buffer(key), nullptr);

    tenant_caller->tearDownAll();
    default_caller->tearDownAll();
    std::remove(quota_path);
}

TEST_F(RealClientTest, ExternalPoolCapabilityRejectsSharedEngine) {
    ScopedEnvVar nof_backend("MC_NOF_BACKEND", "none");
    ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    master_address_ = master_.master_address();
    auto engine = std::make_shared<TransferEngine>(false);
    ASSERT_EQ(engine->init("P2PHANDSHAKE", "localhost:17957"), 0);
    ASSERT_NE(engine->installTransport("tcp", nullptr), nullptr);
    ASSERT_EQ(py_client_->setup_real("localhost:17957", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024, "tcp",
                                     "", master_address_, engine),
              0);
    EXPECT_FALSE(py_client_->supports_external_buffer_registration());
}

TEST_F(RealClientTest, ExternalPoolCapabilityRejectsNof) {
    NofFactoryGuard factory_guard;
    auto initiator = std::make_shared<RecordingNofInitiator>();
    RealClient::SetNofRuntimeFactoryForTesting([initiator]() {
        return NofRuntime{initiator, std::make_shared<SystemDmaAllocator>()};
    });
    StartMasterAndSetupClient();
    EXPECT_FALSE(py_client_->supports_external_buffer_registration());
    std::vector<char> backing(4096);
    EXPECT_EQ(py_client_->register_buffer(backing.data(), backing.size()), 0);
    EXPECT_EQ(py_client_->unregister_buffer(backing.data()), 0);
}

}  // namespace testing

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    gflags::ParseCommandLineFlags(&argc, &argv, false);
    return RUN_ALL_TESTS();
}
