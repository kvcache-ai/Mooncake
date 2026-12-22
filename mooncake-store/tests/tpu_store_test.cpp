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

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "client_buffer.h"
#include "default_config.h"
#include "device/accelerator_registry.h"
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
constexpr size_t kLocalBufferSize = 32 * 1024 * 1024;
// tpu-sync rejects device offsets that are not multiples of 32 bytes.
constexpr size_t kTpuSyncAlignment = 32;

// Exercise the first Store pointer lookup before the fixture registers any
// buffers. A host copy must not disable TPU detection for the whole process.
TEST(TpuStoreStartupTest, HostCopyBeforeTpuRegistration) {
    auto& env = tent::MockTpuEnv::instance();
    std::string error;
    ASSERT_TRUE(
        env.load(TPU_PJRT_ADAPTER_LIB, MOCK_TPU_BUFFER_PROVIDER_LIB, &error))
        << error;
    const auto& registry = device::GetAcceleratorRegistry();
    std::array<char, 32> src{42}, dst{};
    ASSERT_TRUE(registry.RuntimeAccelerators().CopyToHost(
        dst.data(), src.data(), src.size()));
    ASSERT_EQ(dst, src);

    auto buffer = env.create(src.size(), /*device=*/0);
    ASSERT_TRUE(buffer);
    auto runtime = registry.RuntimeAccelerators();
    // Do not attempt a host memcpy on a PROT_NONE address if detection fails.
    const auto* device = runtime.FindDeviceForPointer(buffer.addr());
    EXPECT_NE(device, nullptr);
    if (device) {
        EXPECT_TRUE(
            runtime.CopyFromHost(buffer.addr(), src.data(), src.size()));
        EXPECT_EQ(std::memcmp(buffer.data, src.data(), src.size()), 0);
    }
    EXPECT_TRUE(env.unregister(buffer));
}

class TpuStoreTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("tpu_store_test");
        FLAGS_logtostderr = 1;
        // Initialize the logger before the embedded master's RPC threads log.
        init_ylt_log_level();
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
    }

    // `local_memcpy` selects how a client reaches a replica it hosts itself:
    // the Store's memcpy workers, or the transfer engine like any other.
    std::shared_ptr<RealClient> NewClient(
        size_t segment_size, bool local_memcpy,
        size_t local_buffer_size = kLocalBufferSize) {
        setenv("MC_STORE_MEMCPY", local_memcpy ? "1" : "0", 1);
        auto client = RealClient::create();
        EXPECT_EQ(client->setup_real("127.0.0.1:0", "P2PHANDSHAKE",
                                     segment_size, local_buffer_size, "tcp", "",
                                     master_.master_address()),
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

    static std::vector<char> Payload(size_t size) {
        std::vector<char> data(size);
        for (size_t i = 0; i < size; ++i) data[i] = (i * 17 + 3) % 251;
        return data;
    }

    std::vector<char> DeviceBytes(const char* token, size_t size) const {
        auto* data = static_cast<const char*>(DeviceData(token));
        return std::vector<char>(data, data + size);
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

    static inline std::array<tent::MockTpuBuffer, 2> anchors_{};

    InProcMaster master_;
    std::vector<std::shared_ptr<RealClient>> clients_;
    std::vector<tent::MockTpuBuffer> buffers_;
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

}  // namespace
}  // namespace mooncake::testing
