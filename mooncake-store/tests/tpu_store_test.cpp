// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Store client tests for TPU buffers, run against Mooncake's built-in TPU
// adapter (libmooncake_tpu_pjrt.so) and TENT's mock buffer provider
// (tent/tests/tpu/mock_tpu_buffer_provider.cpp). No TPU hardware or PJRT
// runtime is needed.
//
// Each mock device buffer is exposed as a PROT_NONE synthetic fake address,
// while the bytes live in the mock provider where only the adapter reaches
// them. Any direct host read or write of a fake address faults, so a round
// trip passes only if the Store never dereferenced it.

#include <fcntl.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "client_buffer.h"
#include "device/accelerator_registry.h"
#ifdef USE_URING
#include "file_interface.h"
#endif
#include "mock_tpu_env.h"
#include "real_client.h"
#include "test_server_helpers.h"

#ifndef TPU_PJRT_ADAPTER_LIB
#error "TPU_PJRT_ADAPTER_LIB must be defined by the build"
#endif
#ifndef MOCK_TPU_BUFFER_PROVIDER_LIB
#error "MOCK_TPU_BUFFER_PROVIDER_LIB must be defined by the build"
#endif

namespace mooncake::testing {
namespace {

// Spans two Store slices and several TENT staging chunks, the last one short,
// so the adapter is handed interior addresses by both.
constexpr size_t kSize = 20 * 1024 * 1024 + 123;
constexpr size_t kSegmentSize = 64 * 1024 * 1024;
constexpr size_t kOffloadSegmentSize = 128 * 1024 * 1024;
constexpr size_t kLocalBufferSize = 32 * 1024 * 1024;
// tpu-sync rejects device offsets that are not multiples of 32 bytes.
constexpr size_t kTpuSyncAlignment = 32;
constexpr uint64_t kOffloadLeaseTtlMs = 2000;
constexpr const char* kLocalSegment = "127.0.0.1:0";

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* original = std::getenv(name)) original_ = original;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }
    ~ScopedEnvVar() {
        if (original_) {
            setenv(name_.c_str(), original_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }
    ScopedEnvVar(const ScopedEnvVar&) = delete;
    ScopedEnvVar& operator=(const ScopedEnvVar&) = delete;

   private:
    std::string name_;
    std::optional<std::string> original_;
};

bool SupportsDirectIo(const std::filesystem::path& dir) {
    const auto probe = dir / ".odirect_probe";
    const int fd = ::open(probe.c_str(), O_CREAT | O_RDWR | O_DIRECT, 0600);
    if (fd < 0) return false;
    ::close(fd);
    ::unlink(probe.c_str());
    return true;
}

class TpuStoreTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("tpu_store_test");
        FLAGS_logtostderr = 1;
        // TpuPjrtShim loads the adapter once, on first use: load the built-in
        // adapter and mock provider before any Store call classifies a pointer.
        auto& env = tent::MockTpuEnv::instance();
        std::string error;
        ASSERT_TRUE(env.load(TPU_PJRT_ADAPTER_LIB, MOCK_TPU_BUFFER_PROVIDER_LIB,
                             &error))
            << error;
        // Devices 0..3 must be known before the first TENT engine reads
        // topology.
        anchors_[0] = env.create(4096, /*device=*/0);
        anchors_[1] = env.create(4096, /*device=*/3);
        ASSERT_TRUE(anchors_[0] && anchors_[1]);
    }
    static void TearDownTestSuite() {
        auto& env = tent::MockTpuEnv::instance();
        for (auto& anchor : anchors_) {
            if (anchor) env.unregister(anchor);
        }
        google::ShutdownGoogleLogging();
    }

    void SetUp() override {
        // Only TENT moves TPU memory between clients. Set per test, because
        // the classic-engine case turns it off.
        setenv("MC_USE_TENT", "1", 1);
        auto& env = tent::MockTpuEnv::instance();
        env.setDeviceAlignment(0);
        env.setFailCopies(false);
        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
    }

    void TearDown() override {
        for (auto& client : clients_) client->tearDownAll();
        clients_.clear();
        master_.Stop();
        auto& env = tent::MockTpuEnv::instance();
        for (auto& buf : buffers_) {
            if (buf) env.unregister(buf);
        }
        buffers_.clear();
        env.setDeviceAlignment(0);
        env.setFailCopies(false);
        // Destroy in reverse order so later overrides restore before earlier
        // ones.
        while (!env_guards_.empty()) env_guards_.pop_back();
        if (!ssd_dir_.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(ssd_dir_, ec);
            ssd_dir_.clear();
        }
    }

    void SetEnv(const char* name, const char* value) {
        env_guards_.push_back(std::make_unique<ScopedEnvVar>(name, value));
    }

    void EnableOffload(const char* bucket_keys_limit = "1",
                       const char* direct_write = nullptr,
                       bool use_uring = false,
                       const char* pinned_arena_bytes = nullptr) {
        master_.Stop();
        ASSERT_TRUE(
            master_.Start(InProcMasterConfigBuilder()
                              .set_enable_offload(true)
                              .set_default_kv_lease_ttl(kOffloadLeaseTtlMs)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build()));
        std::string tmpl =
            (std::filesystem::temp_directory_path() / "mooncake_tpu_ssd_XXXXXX")
                .string();
        ASSERT_NE(::mkdtemp(tmpl.data()), nullptr);
        ssd_dir_ = tmpl;

        SetEnv("MOONCAKE_ENABLE_DFS", nullptr);
        SetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
               "bucket_storage_backend");
        SetEnv("MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS", "1");
        SetEnv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES", "134217728");
        SetEnv("MOONCAKE_OFFLOAD_CLIENT_BUFFER_GC_TTL_MS", "10000");
        SetEnv("MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT", bucket_keys_limit);
        SetEnv("MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS", "false");
        SetEnv("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE", direct_write);
        SetEnv("MOONCAKE_OFFLOAD_USE_URING", use_uring ? "true" : "false");
        SetEnv("MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES", pinned_arena_bytes);
    }

    // `local_memcpy` selects how a client reaches a replica it hosts itself:
    // the Store's memcpy workers, or the transfer engine like any other.
    std::shared_ptr<RealClient> NewClient(
        size_t segment_size, bool local_memcpy,
        size_t local_buffer_size = kLocalBufferSize,
        bool enable_ssd_offload = false) {
        setenv("MC_STORE_MEMCPY", local_memcpy ? "1" : "0", 1);
        auto client = RealClient::create();
        EXPECT_EQ(client->setup_real(
                      kLocalSegment, "P2PHANDSHAKE", segment_size,
                      local_buffer_size, "tcp", "", master_.master_address(),
                      nullptr, "", enable_ssd_offload,
                      enable_ssd_offload ? ssd_dir_.string() : ""),
                  0);
        clients_.push_back(client);
        return client;
    }

    char* NewDeviceBuffer(size_t size, int device = 0) {
        auto buf = tent::MockTpuEnv::instance().create(size, device);
        if (!buf) return nullptr;
        std::memset(buf.data, 0, size);
        char* addr = static_cast<char*>(buf.addr());
        buffers_.push_back(buf);
        return addr;
    }

    void* DeviceData(const void* token) const {
        const auto addr = reinterpret_cast<uintptr_t>(token);
        for (const auto& buf : buffers_) {
            if (addr >= buf.fake_addr && addr < buf.fake_addr + buf.size) {
                return buf.data + (addr - buf.fake_addr);
            }
        }
        return nullptr;
    }

    static std::vector<char> Payload(size_t size, size_t seed = 3) {
        std::vector<char> data(size);
        for (size_t i = 0; i < size; ++i) {
            data[i] = static_cast<char>(
                (i * 17 + (i >> 12) * 31 + (i >> 20) * 53 + seed) % 251);
        }
        return data;
    }

    std::vector<char> DeviceBytes(const char* token, size_t size) const {
        auto* data = static_cast<const char*>(DeviceData(token));
        return std::vector<char>(data, data + size);
    }

    std::vector<char> GatherDeviceBytes(
        const std::vector<void*>& ptrs,
        const std::vector<size_t>& sizes) const {
        const size_t total =
            std::accumulate(sizes.begin(), sizes.end(), size_t{0});
        std::vector<char> out(total);
        size_t off = 0;
        for (size_t i = 0; i < ptrs.size(); ++i) {
            std::memcpy(out.data() + off, DeviceData(ptrs[i]), sizes[i]);
            off += sizes[i];
        }
        return out;
    }

    // Polls until every key has a COMPLETE LOCAL_DISK replica, then evicts the
    // DRAM replica on kLocalSegment (without re-querying during the clear loop,
    // since get_replica_desc refreshes the read lease).
    void WaitForOffloadAndEvictDram(RealClient& writer,
                                    const std::vector<std::string>& keys) {
        for (const auto& key : keys) {
            bool ready = false;
            const auto deadline =
                std::chrono::steady_clock::now() + std::chrono::seconds(20);
            while (!ready && std::chrono::steady_clock::now() < deadline) {
                for (const auto& replica : writer.get_replica_desc(key)) {
                    if (replica.is_local_disk_replica() &&
                        replica.status == ReplicaStatus::COMPLETE) {
                        ready = true;
                        break;
                    }
                }
                if (!ready) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(50));
                }
            }
            ASSERT_TRUE(ready) << "timed out waiting for LOCAL_DISK: " << key;
        }

        std::vector<std::string> pending = keys;
        const auto clear_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(15);
        while (!pending.empty() &&
               std::chrono::steady_clock::now() < clear_deadline) {
            const auto cleared =
                writer.batch_replica_clear(pending, kLocalSegment);
            for (const auto& key : cleared) {
                pending.erase(std::remove(pending.begin(), pending.end(), key),
                              pending.end());
            }
            if (!pending.empty()) {
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
            }
        }
        ASSERT_TRUE(pending.empty())
            << "timed out clearing DRAM replica for " << pending.front();

        for (const auto& key : keys) {
            const auto replicas = writer.get_replica_desc(key);
            ASSERT_EQ(replicas.size(), 1u) << "key=" << key;
            ASSERT_TRUE(replicas.front().is_local_disk_replica())
                << "key=" << key;
            ASSERT_EQ(replicas.front().status, ReplicaStatus::COMPLETE)
                << "key=" << key;
        }
    }

    // Writes an object from one device buffer and reads it back into another.
    void RoundTrip(RealClient& client, const std::string& key) {
        const auto payload = Payload(kSize);
        char* source = NewDeviceBuffer(kSize);
        char* target = NewDeviceBuffer(kSize, /*device=*/1);
        ASSERT_TRUE(source && target);
        std::memcpy(DeviceData(source), payload.data(), kSize);
        ASSERT_EQ(client.register_buffer(source, kSize), 0);
        ASSERT_EQ(client.register_buffer(target, kSize), 0);

        ASSERT_EQ(client.put_from(key, source, kSize), 0);
        ASSERT_EQ(client.get_into(key, target, kSize),
                  static_cast<int64_t>(kSize));
        EXPECT_EQ(DeviceBytes(target, kSize), payload);

        // batch_get_into never stages in the client: the engine or the
        // memcpy workers get the device destination as it is.
        std::memset(DeviceData(target), 0, kSize);
        EXPECT_EQ(client.batch_get_into({key}, {target}, {kSize}),
                  std::vector<int64_t>{static_cast<int64_t>(kSize)});
        EXPECT_EQ(DeviceBytes(target, kSize), payload);

        EXPECT_EQ(client.unregister_buffer(source), 0);
        EXPECT_EQ(client.unregister_buffer(target), 0);
    }

    // Packs two keys (one of `first_size` and one unaligned >16 MiB object)
    // into one O_DIRECT bucket and restores them via both local memcpy and
    // remote TENT.
    void RunDirectIoRoundTrip(const char* direct_write, bool use_uring,
                              size_t first_size) {
        EnableOffload(/*bucket_keys_limit=*/"2", direct_write, use_uring);
        ASSERT_FALSE(HasFatalFailure());
        if (!SupportsDirectIo(ssd_dir_)) {
            GTEST_SKIP() << "O_DIRECT is not supported on " << ssd_dir_;
        }

        auto& env = tent::MockTpuEnv::instance();
        env.setDeviceAlignment(kTpuSyncAlignment);
        const int rejected_before = env.rejectedCount();

        auto owner = NewClient(kOffloadSegmentSize, /*local_memcpy=*/true,
                               kLocalBufferSize, /*enable_ssd_offload=*/true);
        auto remote = NewClient(0, /*local_memcpy=*/false);

        const std::string key1 = "tpu-dio-k1";
        const std::string key2 = "tpu-dio-k2-odd";
        const auto payload1 = Payload(first_size, /*seed=*/11);
        const auto payload2 = Payload(kSize, /*seed=*/29);

        char* src1 = NewDeviceBuffer(first_size, /*device=*/0);
        char* src2 = NewDeviceBuffer(kSize, /*device=*/1);
        ASSERT_TRUE(src1 && src2);
        std::memcpy(DeviceData(src1), payload1.data(), first_size);
        std::memcpy(DeviceData(src2), payload2.data(), kSize);
        ASSERT_EQ(owner->register_buffer(src1, first_size), 0);
        ASSERT_EQ(owner->register_buffer(src2, kSize), 0);

        ASSERT_EQ(owner->put_from(key1, src1, first_size), 0);
        ASSERT_EQ(owner->put_from(key2, src2, kSize), 0);
        WaitForOffloadAndEvictDram(*owner, {key1, key2});
        ASSERT_FALSE(HasFatalFailure());

        // Same-process restore through MemcpyWorkerPool (get_into +
        // scatter-gather batch_get_into_multi_buffers).
        char* owner_dst1 = NewDeviceBuffer(first_size, /*device=*/1);
        constexpr size_t kPart0 = 8 * 1024 * 1024;
        constexpr size_t kPart1 = kSize - kPart0;
        char* owner_dst2_a = NewDeviceBuffer(kPart0, /*device=*/0);
        char* owner_dst2_b = NewDeviceBuffer(kPart1, /*device=*/1);
        ASSERT_TRUE(owner_dst1 && owner_dst2_a && owner_dst2_b);
        ASSERT_EQ(owner->register_buffer(owner_dst1, first_size), 0);
        ASSERT_EQ(owner->register_buffer(owner_dst2_a, kPart0), 0);
        ASSERT_EQ(owner->register_buffer(owner_dst2_b, kPart1), 0);

        const auto owner_reads_before = owner->get_offload_rpc_read_count();
        ASSERT_EQ(owner->get_into(key1, owner_dst1, first_size),
                  static_cast<int64_t>(first_size));
        ASSERT_EQ(owner->batch_get_into_multi_buffers(
                      {key2}, {{owner_dst2_a, owner_dst2_b}},
                      {{kPart0, kPart1}}, false),
                  (std::vector<int>{static_cast<int>(kSize)}));
        EXPECT_EQ(owner->get_offload_rpc_read_count(), owner_reads_before + 2);
        EXPECT_EQ(DeviceBytes(owner_dst1, first_size), payload1);
        EXPECT_EQ(
            GatherDeviceBytes({owner_dst2_a, owner_dst2_b}, {kPart0, kPart1}),
            payload2);

        // Remote batched restore through TENT (both keys in one bucket read).
        char* remote_dst1 = NewDeviceBuffer(first_size, /*device=*/0);
        char* remote_dst2 = NewDeviceBuffer(kSize, /*device=*/1);
        ASSERT_TRUE(remote_dst1 && remote_dst2);
        ASSERT_EQ(remote->register_buffer(remote_dst1, first_size), 0);
        ASSERT_EQ(remote->register_buffer(remote_dst2, kSize), 0);

        const auto remote_reads_before = remote->get_offload_rpc_read_count();
        ASSERT_EQ(
            remote->batch_get_into({key1, key2}, {remote_dst1, remote_dst2},
                                   {first_size, kSize}),
            (std::vector<int64_t>{static_cast<int64_t>(first_size),
                                  static_cast<int64_t>(kSize)}));
        EXPECT_EQ(remote->get_offload_rpc_read_count(),
                  remote_reads_before + 1);
        EXPECT_EQ(DeviceBytes(remote_dst1, first_size), payload1);
        EXPECT_EQ(DeviceBytes(remote_dst2, kSize), payload2);
        EXPECT_EQ(env.rejectedCount(), rejected_before);

        EXPECT_EQ(owner->unregister_buffer(src1), 0);
        EXPECT_EQ(owner->unregister_buffer(src2), 0);
        EXPECT_EQ(owner->unregister_buffer(owner_dst1), 0);
        EXPECT_EQ(owner->unregister_buffer(owner_dst2_a), 0);
        EXPECT_EQ(owner->unregister_buffer(owner_dst2_b), 0);
        EXPECT_EQ(remote->unregister_buffer(remote_dst1), 0);
        EXPECT_EQ(remote->unregister_buffer(remote_dst2), 0);
    }

    static inline std::array<tent::MockTpuBuffer, 2> anchors_{};

    InProcMaster master_;
    std::vector<std::shared_ptr<RealClient>> clients_;
    std::vector<tent::MockTpuBuffer> buffers_;
    std::vector<std::unique_ptr<ScopedEnvVar>> env_guards_;
    std::filesystem::path ssd_dir_;
};

TEST_F(TpuStoreTest, RegistryClassifiesAndCopiesTpuMemory) {
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    const size_t size = 4096;
    char* token = NewDeviceBuffer(size, /*device=*/2);
    ASSERT_NE(token, nullptr);
    auto host = Payload(size);

    device::PointerInfo info;
    auto* accelerator = runtime.FindDeviceForPointer(token + 100, &info);
    ASSERT_NE(accelerator, nullptr);
    EXPECT_EQ(accelerator->Vendor(), device::AcceleratorVendor::kTpu);
    EXPECT_EQ(info.device_id, 2);
    EXPECT_EQ(runtime.FindDeviceForPointer(host.data()), nullptr);

    ASSERT_TRUE(runtime.CopyFromHost(token, host.data(), size));
    EXPECT_EQ(DeviceBytes(token, size), host);
    std::vector<char> read_back(size);
    ASSERT_TRUE(runtime.CopyToHost(read_back.data(), token, size));
    EXPECT_EQ(read_back, host);

    // CopyAuto leaves the direction to the device, including D2D via bounce
    // buffer.
    std::vector<char> interior(100);
    ASSERT_TRUE(runtime.CopyAuto(interior.data(), token + 100, 100));
    EXPECT_EQ(std::memcmp(interior.data(), host.data() + 100, 100), 0);

    char* peer_token = NewDeviceBuffer(size, /*device=*/1);
    ASSERT_NE(peer_token, nullptr);
    ASSERT_TRUE(accelerator->Copy(peer_token, token, size,
                                  device::CopyDirection::kDeviceToDevice));
    EXPECT_EQ(DeviceBytes(peer_token, size), host);

    // Multi-chunk D2D (> 4 MiB bounce buffer) across devices and with
    // intra-buffer overlap in both directions.
    constexpr size_t kMultiChunkSize = 9 * 1024 * 1024 + 123;
    constexpr size_t kShift = 1024;
    const auto big_payload = Payload(kMultiChunkSize);
    char* big_src = NewDeviceBuffer(kMultiChunkSize, /*device=*/0);
    char* big_dst = NewDeviceBuffer(kMultiChunkSize, /*device=*/1);
    char* overlap = NewDeviceBuffer(kMultiChunkSize + kShift, /*device=*/0);
    ASSERT_TRUE(big_src && big_dst && overlap);
    std::memcpy(DeviceData(big_src), big_payload.data(), kMultiChunkSize);
    ASSERT_TRUE(runtime.CopyAuto(big_dst, big_src, kMultiChunkSize));
    EXPECT_EQ(DeviceBytes(big_dst, kMultiChunkSize), big_payload);

    // dst > src overlap exercises the backwards 4 MiB-aligned chunk walk.
    std::memcpy(DeviceData(overlap), big_payload.data(), kMultiChunkSize);
    ASSERT_TRUE(runtime.CopyAuto(overlap + kShift, overlap, kMultiChunkSize));
    EXPECT_EQ(DeviceBytes(overlap + kShift, kMultiChunkSize), big_payload);

    // dst < src overlap exercises the forwards chunk walk.
    std::memset(DeviceData(overlap), 0, kShift);
    ASSERT_TRUE(runtime.CopyAuto(overlap, overlap + kShift, kMultiChunkSize));
    EXPECT_EQ(DeviceBytes(overlap, kMultiChunkSize), big_payload);

    // Mismatched directions and host-only pairs must be rejected, including at
    // size == 0.
    EXPECT_FALSE(accelerator->Copy(read_back.data(), token, size,
                                   device::CopyDirection::kHostToDevice));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), token, size,
                                   device::CopyDirection::kDeviceToDevice));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), token, size,
                                   device::CopyDirection::kHostToHost));
    EXPECT_FALSE(accelerator->Copy(token, host.data(), size,
                                   device::CopyDirection::kDeviceToHost));
    EXPECT_FALSE(accelerator->Copy(peer_token, token, size,
                                   device::CopyDirection::kHostToDevice));
    EXPECT_FALSE(accelerator->Copy(peer_token, token, size,
                                   device::CopyDirection::kDeviceToHost));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), host.data(), size,
                                   device::CopyDirection::kAuto));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), host.data(), size,
                                   device::CopyDirection::kHostToHost));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), token, 0,
                                   device::CopyDirection::kHostToDevice));
    EXPECT_FALSE(accelerator->Copy(read_back.data(), host.data(), 0,
                                   device::CopyDirection::kAuto));

    // Zero-length copies succeed after validating device side(s) and direction,
    // even with a null host pointer.
    EXPECT_TRUE(runtime.CopyToHost(nullptr, token, 0));
    EXPECT_TRUE(runtime.CopyFromHost(token, nullptr, 0));
    EXPECT_TRUE(runtime.CopyAuto(peer_token, token, 0));
    EXPECT_TRUE(accelerator->Copy(peer_token, token, 0,
                                  device::CopyDirection::kDeviceToDevice));
    EXPECT_TRUE(accelerator->Copy(nullptr, token, 0,
                                  device::CopyDirection::kDeviceToHost));
    EXPECT_TRUE(accelerator->Copy(token, nullptr, 0,
                                  device::CopyDirection::kHostToDevice));
}

TEST_F(TpuStoreTest, LocalReplicaRoundTripsThroughMemcpyWorkers) {
    auto client = NewClient(kSegmentSize, /*local_memcpy=*/true);
    RoundTrip(*client, "tpu-local");
}

TEST_F(TpuStoreTest, RemoteReplicaRoundTripsThroughTent) {
    NewClient(kSegmentSize, /*local_memcpy=*/false);  // hosts every replica
    auto client = NewClient(0, /*local_memcpy=*/false);
    RoundTrip(*client, "tpu-remote");
}

// TENT stages a TPU read in chunks, so the object does not have to fit in the
// client's local buffer.
TEST_F(TpuStoreTest, RemoteReadLargerThanLocalBuffer) {
    NewClient(kSegmentSize, /*local_memcpy=*/false);  // hosts every replica
    auto client = NewClient(0, /*local_memcpy=*/false, kSize / 2);
    RoundTrip(*client, "tpu-large");
}

// Duplicate keys in batch_get_into transfer once into the primary TPU buffer
// and fan out locally to duplicate TPU destinations via D2D CopyAuto.
TEST_F(TpuStoreTest, BatchGetIntoDuplicateKeyFansOutToTpuBuffers) {
    NewClient(kSegmentSize, /*local_memcpy=*/false);  // hosts every replica
    auto client = NewClient(0, /*local_memcpy=*/false);
    const std::string key = "tpu-dup";
    const auto payload = Payload(kSize);
    char* source = NewDeviceBuffer(kSize, /*device=*/0);
    char* target1 = NewDeviceBuffer(kSize, /*device=*/0);
    char* target2 = NewDeviceBuffer(kSize, /*device=*/1);
    ASSERT_TRUE(source && target1 && target2);
    std::memcpy(DeviceData(source), payload.data(), kSize);
    ASSERT_EQ(client->register_buffer(source, kSize), 0);
    ASSERT_EQ(client->register_buffer(target1, kSize), 0);
    ASSERT_EQ(client->register_buffer(target2, kSize), 0);

    ASSERT_EQ(client->put_from(key, source, kSize), 0);
    EXPECT_EQ(
        client->batch_get_into({key, key}, {target1, target2}, {kSize, kSize}),
        (std::vector<int64_t>{static_cast<int64_t>(kSize),
                              static_cast<int64_t>(kSize)}));
    EXPECT_EQ(DeviceBytes(target1, kSize), payload);
    EXPECT_EQ(DeviceBytes(target2, kSize), payload);

    EXPECT_EQ(client->unregister_buffer(source), 0);
    EXPECT_EQ(client->unregister_buffer(target1), 0);
    EXPECT_EQ(client->unregister_buffer(target2), 0);
}

// Under TENT, get_into reads directly into an unregistered TPU buffer even
// when the object exceeds the client's local buffer.
TEST_F(TpuStoreTest, UnregisteredTargetGetIntoThroughTent) {
    auto host = NewClient(kSegmentSize, /*local_memcpy=*/false);
    auto client = NewClient(0, /*local_memcpy=*/false, kSize / 2);
    const auto payload = Payload(kSize);
    char* target = NewDeviceBuffer(kSize, /*device=*/1);
    ASSERT_NE(target, nullptr);

    ASSERT_EQ(host->put("tpu-unregistered", payload), 0);
    ASSERT_EQ(client->get_into("tpu-unregistered", target, kSize),
              static_cast<int64_t>(kSize));
    EXPECT_EQ(DeviceBytes(target, kSize), payload);
}

// The classic engine cannot address TPU memory, so the client stages the read
// in its local buffer and copies it to the device itself.
TEST_F(TpuStoreTest, ClassicEngineStagesReadInClient) {
    setenv("MC_USE_TENT", "0", 1);
    NewClient(kSegmentSize, /*local_memcpy=*/false);  // hosts every replica
    auto client = NewClient(0, /*local_memcpy=*/false);
    const auto payload = Payload(kSize);
    char* target = NewDeviceBuffer(kSize);
    ASSERT_NE(target, nullptr);

    ASSERT_EQ(client->put("tpu-classic", payload), 0);
    ASSERT_EQ(client->get_into("tpu-classic", target, kSize),
              static_cast<int64_t>(kSize));
    EXPECT_EQ(DeviceBytes(target, kSize), payload);
}

// With a strict 32-byte device-offset provider (like tpu-sync), >16 MiB
// put_from must keep interior slice offsets aligned for both MC_STORE_MEMCPY=1
// and MOONCAKE_STORE_CHECKSUM=1 (even when MC_STORE_MEMCPY=0), while leaving
// <= kMaxSliceSize TPU buffers and host buffers unchanged. Because
// MOONCAKE_STORE_CHECKSUM is cached on first Client creation, CTest also runs
// this case in a separate process via tpu_store_checksum_test.
TEST_F(TpuStoreTest, StrictAlignmentLargePutFrom) {
    constexpr size_t kThreeSlices = 40 * 1024 * 1024;
    char* tpu_buf = NewDeviceBuffer(kThreeSlices, /*device=*/0);
    ASSERT_NE(tpu_buf, nullptr);
    const auto single = split_into_slices(tpu_buf, kMaxSliceSize);
    ASSERT_EQ(single.size(), 1u);
    EXPECT_EQ(single[0].size, kMaxSliceSize);

    for (size_t len : {size_t{16 * 1024 * 1024}, kSize, kThreeSlices}) {
        const auto slices = split_into_slices(tpu_buf, len);
        ASSERT_GT(slices.size(), 1u);
        size_t total = 0;
        for (const auto& slice : slices) {
            const size_t off = static_cast<const char*>(slice.ptr) - tpu_buf;
            EXPECT_EQ(off, total);
            EXPECT_EQ(off % 4096, 0u);
            EXPECT_LE(slice.size, kMaxSliceSize);
            total += slice.size;
        }
        EXPECT_EQ(total, len);
    }

    std::vector<char> host_buf(kSize);
    const auto host_slices = split_into_slices(host_buf.data(), kSize);
    ASSERT_EQ(host_slices.size(), 2u);
    EXPECT_EQ(host_slices[0].size, kMaxSliceSize);

    auto& env = tent::MockTpuEnv::instance();
    env.setDeviceAlignment(kTpuSyncAlignment);
    const int rejected_before = env.rejectedCount();

    auto local = NewClient(kSegmentSize, /*local_memcpy=*/true);
    auto remote = NewClient(0, /*local_memcpy=*/false);
    RoundTrip(*local, "tpu-strict-local");
    RoundTrip(*remote, "tpu-strict-remote");
    EXPECT_EQ(env.rejectedCount(), rejected_before);
}

// >16 MiB put_from -> DRAM offload to LOCAL_DISK -> DRAM eviction -> get_into
// restore into TPU fake addresses on both the owner (TENT LOCAL_SEGMENT_ID)
// and a remote client whose local buffer is smaller than the object (including
// an unregistered TPU destination).
TEST_F(TpuStoreTest, LocalDiskPutFromAndGetIntoLargeObject) {
    EnableOffload();
    ASSERT_FALSE(HasFatalFailure());

    auto& env = tent::MockTpuEnv::instance();
    env.setDeviceAlignment(kTpuSyncAlignment);
    const int rejected_before = env.rejectedCount();

    auto owner = NewClient(kOffloadSegmentSize, /*local_memcpy=*/false,
                           kLocalBufferSize, /*enable_ssd_offload=*/true);
    auto remote = NewClient(0, /*local_memcpy=*/false, kSize / 2);

    const std::string key = "tpu-ssd-large";
    const auto payload = Payload(kSize, /*seed=*/7);
    char* source = NewDeviceBuffer(kSize, /*device=*/0);
    char* owner_dst = NewDeviceBuffer(kSize, /*device=*/1);
    char* remote_dst = NewDeviceBuffer(kSize, /*device=*/2);
    char* remote_unreg = NewDeviceBuffer(kSize, /*device=*/1);
    ASSERT_TRUE(source && owner_dst && remote_dst && remote_unreg);
    std::memcpy(DeviceData(source), payload.data(), kSize);
    ASSERT_EQ(remote->register_buffer(source, kSize), 0);
    ASSERT_EQ(owner->register_buffer(owner_dst, kSize), 0);
    ASSERT_EQ(remote->register_buffer(remote_dst, kSize), 0);

    ASSERT_EQ(remote->put_from(key, source, kSize), 0);
    WaitForOffloadAndEvictDram(*remote, {key});
    ASSERT_FALSE(HasFatalFailure());
    EXPECT_EQ(remote->isExist(key), 1);

    const auto owner_reads_before = owner->get_offload_rpc_read_count();
    ASSERT_EQ(owner->get_into(key, owner_dst, kSize),
              static_cast<int64_t>(kSize));
    EXPECT_EQ(owner->get_offload_rpc_read_count(), owner_reads_before + 1);
    EXPECT_EQ(DeviceBytes(owner_dst, kSize), payload);

    const auto remote_reads_before = remote->get_offload_rpc_read_count();
    ASSERT_EQ(remote->get_into(key, remote_dst, kSize),
              static_cast<int64_t>(kSize));
    ASSERT_EQ(remote->get_into(key, remote_unreg, kSize),
              static_cast<int64_t>(kSize));
    EXPECT_EQ(remote->get_offload_rpc_read_count(), remote_reads_before + 2);
    EXPECT_EQ(DeviceBytes(remote_dst, kSize), payload);
    EXPECT_EQ(DeviceBytes(remote_unreg, kSize), payload);
    EXPECT_EQ(env.rejectedCount(), rejected_before);

    EXPECT_EQ(remote->unregister_buffer(source), 0);
    EXPECT_EQ(owner->unregister_buffer(owner_dst), 0);
    EXPECT_EQ(remote->unregister_buffer(remote_dst), 0);
}

// Same-process MC_STORE_MEMCPY=1 with MC_STORE_PINNED_RESTORE_ARENA_SIZE_BYTES
// configured: TPU has no pinned-host allocator yet, so FileStorage must fall
// back cleanly to its default staging arena and still restore a >16 MiB object
// byte-exact under strict 32-byte alignment. Also re-run with
// MOONCAKE_STORE_CHECKSUM=1 via tpu_store_checksum_test.
TEST_F(TpuStoreTest, LocalDiskMemcpyWithPinnedArenaFallback) {
    EnableOffload(/*bucket_keys_limit=*/"1", /*direct_write=*/nullptr,
                  /*use_uring=*/false, /*pinned_arena_bytes=*/"33554432");
    ASSERT_FALSE(HasFatalFailure());

    auto& env = tent::MockTpuEnv::instance();
    env.setDeviceAlignment(kTpuSyncAlignment);
    const int rejected_before = env.rejectedCount();

    auto owner = NewClient(kOffloadSegmentSize, /*local_memcpy=*/true,
                           kLocalBufferSize, /*enable_ssd_offload=*/true);
    const std::string key = "tpu-ssd-memcpy-checksum";
    const auto payload = Payload(kSize, /*seed=*/19);
    char* source = NewDeviceBuffer(kSize, /*device=*/0);
    char* target = NewDeviceBuffer(kSize, /*device=*/1);
    ASSERT_TRUE(source && target);
    std::memcpy(DeviceData(source), payload.data(), kSize);
    ASSERT_EQ(owner->register_buffer(source, kSize), 0);
    ASSERT_EQ(owner->register_buffer(target, kSize), 0);

    ASSERT_EQ(owner->put_from(key, source, kSize), 0);
    WaitForOffloadAndEvictDram(*owner, {key});
    ASSERT_FALSE(HasFatalFailure());

    const auto replicas = owner->get_replica_desc(key);
    ASSERT_EQ(replicas.size(), 1u);
    EXPECT_FALSE(owner->can_use_pinned_restore_arena(
        replicas.front().get_local_disk_descriptor().transport_endpoint,
        {{key, {{target, kSize}}}}));

    const auto reads_before = owner->get_offload_rpc_read_count();
    ASSERT_EQ(owner->get_into(key, target, kSize), static_cast<int64_t>(kSize));
    EXPECT_EQ(DeviceBytes(target, kSize), payload);

    std::memset(DeviceData(target), 0, kSize);
    ASSERT_EQ(owner->batch_get_into({key}, {target}, {kSize}),
              (std::vector<int64_t>{static_cast<int64_t>(kSize)}));
    EXPECT_EQ(DeviceBytes(target, kSize), payload);
    EXPECT_EQ(owner->get_offload_rpc_read_count(), reads_before + 2);
    EXPECT_EQ(env.rejectedCount(), rejected_before);

    EXPECT_EQ(owner->unregister_buffer(source), 0);
    EXPECT_EQ(owner->unregister_buffer(target), 0);
}

// batch_put_from_multi_buffers (including a single >16 MiB slice and a
// 32-byte-aligned interior offset) -> LOCAL_DISK offload -> DRAM eviction ->
// batch_get_into_multi_buffers restore and duplicate-key fan-out for both
// batch_get_into and batch_get_into_multi_buffers (with mismatched layouts).
TEST_F(TpuStoreTest, LocalDiskMultiBufferRoundTripAndDuplicateFanOut) {
    EnableOffload(/*bucket_keys_limit=*/"1");
    ASSERT_FALSE(HasFatalFailure());

    auto& env = tent::MockTpuEnv::instance();
    env.setDeviceAlignment(kTpuSyncAlignment);
    const int rejected_before = env.rejectedCount();

    auto owner = NewClient(kOffloadSegmentSize, /*local_memcpy=*/false,
                           kLocalBufferSize, /*enable_ssd_offload=*/true);
    auto remote = NewClient(0, /*local_memcpy=*/false);

    const std::string key_big = "tpu-ssd-mb-big";
    const std::string key_small = "tpu-ssd-mb-small";
    const std::vector<size_t> big_sizes = {17 * 1024 * 1024, 2 * 1024 * 1024,
                                           1 * 1024 * 1024 + 123};
    const std::vector<size_t> alt_big_sizes = {
        5 * 1024 * 1024, 10 * 1024 * 1024, 5 * 1024 * 1024 + 123};
    const std::vector<size_t> small_sizes = {128 * 1024, 64 * 1024 + 37};
    const size_t small_total = small_sizes[0] + small_sizes[1];
    ASSERT_EQ(std::accumulate(big_sizes.begin(), big_sizes.end(), size_t{0}),
              kSize);
    ASSERT_EQ(
        std::accumulate(alt_big_sizes.begin(), alt_big_sizes.end(), size_t{0}),
        kSize);

    const auto big_payload = Payload(kSize, /*seed=*/41);
    const auto small_payload = Payload(small_total, /*seed=*/73);

    std::vector<std::pair<RealClient*, void*>> registered;
    auto alloc_registered = [&](RealClient& client, size_t size, int device,
                                size_t interior_offset = 0) -> char* {
        char* base = NewDeviceBuffer(size + interior_offset, device);
        EXPECT_NE(base, nullptr);
        EXPECT_EQ(client.register_buffer(base, size + interior_offset), 0);
        registered.emplace_back(&client, base);
        return base + interior_offset;
    };
    auto alloc_list = [&](RealClient& client, const std::vector<size_t>& sizes,
                          int first_device,
                          size_t second_offset = 0) -> std::vector<void*> {
        std::vector<void*> ptrs;
        for (size_t i = 0; i < sizes.size(); ++i) {
            ptrs.push_back(alloc_registered(
                client, sizes[i], (first_device + static_cast<int>(i)) % 3,
                i == 1 ? second_offset : 0));
        }
        return ptrs;
    };
    auto fill_list = [&](const std::vector<void*>& ptrs,
                         const std::vector<size_t>& sizes,
                         const std::vector<char>& data) {
        size_t off = 0;
        for (size_t i = 0; i < ptrs.size(); ++i) {
            std::memcpy(DeviceData(ptrs[i]), data.data() + off, sizes[i]);
            off += sizes[i];
        }
    };

    const auto src_big = alloc_list(*owner, big_sizes, 0, /*second_offset=*/64);
    const auto src_small = alloc_list(*owner, small_sizes, 1);
    fill_list(src_big, big_sizes, big_payload);
    fill_list(src_small, small_sizes, small_payload);

    ASSERT_EQ(owner->batch_put_from_multi_buffers({key_big, key_small},
                                                  {src_big, src_small},
                                                  {big_sizes, small_sizes}),
              (std::vector<int>{0, 0}));
    WaitForOffloadAndEvictDram(*owner, {key_big, key_small});
    ASSERT_FALSE(HasFatalFailure());

    // Restore both keys on owner and remote client.
    for (RealClient* reader : {owner.get(), remote.get()}) {
        const auto dst_big =
            alloc_list(*reader, big_sizes, 1, /*second_offset=*/64);
        const auto dst_small = alloc_list(*reader, small_sizes, 0);
        const auto reads_before = reader->get_offload_rpc_read_count();
        ASSERT_EQ(reader->batch_get_into_multi_buffers(
                      {key_big, key_small}, {dst_big, dst_small},
                      {big_sizes, small_sizes}, false),
                  (std::vector<int>{static_cast<int>(kSize),
                                    static_cast<int>(small_total)}));
        EXPECT_EQ(reader->get_offload_rpc_read_count(), reads_before + 1);
        EXPECT_EQ(GatherDeviceBytes(dst_big, big_sizes), big_payload);
        EXPECT_EQ(GatherDeviceBytes(dst_small, small_sizes), small_payload);
    }

    // Duplicate-key fan-out from LOCAL_DISK in batch_get_into: one offload
    // read, then local D2D bounce copy to the duplicate TPU destination.
    char* dup_single_1 = alloc_registered(*remote, kSize, /*device=*/0);
    char* dup_single_2 = alloc_registered(*remote, kSize, /*device=*/1);
    auto reads_before = remote->get_offload_rpc_read_count();
    ASSERT_EQ(
        remote->batch_get_into({key_big, key_big}, {dup_single_1, dup_single_2},
                               {kSize, kSize}),
        (std::vector<int64_t>{static_cast<int64_t>(kSize),
                              static_cast<int64_t>(kSize)}));
    EXPECT_EQ(remote->get_offload_rpc_read_count(), reads_before + 1);
    EXPECT_EQ(DeviceBytes(dup_single_1, kSize), big_payload);
    EXPECT_EQ(DeviceBytes(dup_single_2, kSize), big_payload);

    // Duplicate-key fan-out from LOCAL_DISK in batch_get_into_multi_buffers
    // across distinct 32-byte-aligned scatter-gather layouts.
    const auto dup_mb_1 = alloc_list(*remote, big_sizes, 0);
    const auto dup_mb_2 = alloc_list(*remote, alt_big_sizes, 2);
    reads_before = remote->get_offload_rpc_read_count();
    ASSERT_EQ(
        remote->batch_get_into_multi_buffers({key_big, key_big},
                                             {dup_mb_1, dup_mb_2},
                                             {big_sizes, alt_big_sizes}, false),
        (std::vector<int>{static_cast<int>(kSize), static_cast<int>(kSize)}));
    EXPECT_EQ(remote->get_offload_rpc_read_count(), reads_before + 1);
    EXPECT_EQ(GatherDeviceBytes(dup_mb_1, big_sizes), big_payload);
    EXPECT_EQ(GatherDeviceBytes(dup_mb_2, alt_big_sizes), big_payload);
    EXPECT_EQ(env.rejectedCount(), rejected_before);

    for (auto [client, base] : registered) {
        EXPECT_EQ(client->unregister_buffer(base), 0);
    }
}

TEST_F(TpuStoreTest, LocalDiskAlignedDirectWriteRoundTrip) {
    RunDirectIoRoundTrip(/*direct_write=*/"aligned", /*use_uring=*/false,
                         /*first_size=*/16 * 1024 * 1024 + 4096);
}

#ifdef USE_URING
TEST_F(TpuStoreTest, LocalDiskUringDirectIoPackedRoundTrip) {
    if (!UringFile::is_supported()) {
        GTEST_SKIP() << "io_uring is not supported in this environment";
    }
    // 4097-byte first object plus odd-length keys force non-zero
    // offset_in_buffer adjustments on O_DIRECT io_uring reads.
    RunDirectIoRoundTrip(/*direct_write=*/"packed", /*use_uring=*/true,
                         /*first_size=*/4097);
}

TEST_F(TpuStoreTest, LocalDiskUringDirectIoAlignedRoundTrip) {
    if (!UringFile::is_supported()) {
        GTEST_SKIP() << "io_uring is not supported in this environment";
    }
    RunDirectIoRoundTrip(/*direct_write=*/"aligned", /*use_uring=*/true,
                         /*first_size=*/4097);
}
#endif

}  // namespace
}  // namespace mooncake::testing
