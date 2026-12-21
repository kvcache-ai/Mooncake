// Copyright 2026 Mooncake Authors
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

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <hip/hip_runtime.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstring>
#include <fstream>
#include <string>
#include <tuple>
#include <vector>

#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transport/hip_transport/hip_share_handle.h"
#include "transport/hip_transport/hip_transport.h"
#include "transport/hip_transport/ualink_topology.h"
#include "transport/transport.h"

using namespace mooncake;

class UalinkTopologyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        char tmpl[] = "/tmp/mc_ualink_XXXXXX";
        ASSERT_NE(mkdtemp(tmpl), nullptr);
        root_ = tmpl;
        unsetenv("MC_HIP_FABRIC_VPOD_ID");
        unsetenv("MC_HIP_FABRIC_DISABLE");
    }

    void TearDown() override {
        unsetenv("MC_HIP_FABRIC_VPOD_ID");
        unsetenv("MC_HIP_FABRIC_DISABLE");
        std::string cmd = "rm -rf '" + root_ + "'";
        ASSERT_EQ(system(cmd.c_str()), 0);
    }

    void writeDevice(const std::string& bdf, const std::string& state,
                     const std::string& vpod, const std::string& ppod) {
        std::string dir = root_ + "/" + bdf;
        ASSERT_EQ(mkdir(dir.c_str(), 0755), 0);
        dir += "/ualink";
        ASSERT_EQ(mkdir(dir.c_str(), 0755), 0);
        std::ofstream(dir + "/accel_state") << state << "\n";
        std::ofstream(dir + "/vpod_id") << vpod << "\n";
        std::ofstream(dir + "/ppod_id") << ppod << "\n";
        std::ofstream(dir + "/vpod_size") << "24\n";
        std::ofstream(dir + "/link_type") << "UALoE\n";
    }

    std::string root_;
};

TEST_F(UalinkTopologyTest, ReadsActiveDevice) {
    writeDevice("0001:01:00.0", "active", "16", "ppod-a");
    auto info = ualink::readVpodFromSysfs("0001:01:00.0", root_);
    ASSERT_TRUE(info.valid);
    EXPECT_EQ(info.vpod_id, 16u);
    EXPECT_EQ(info.ppod_id, "ppod-a");
    EXPECT_EQ(info.vpod_size, 24u);
    EXPECT_EQ(info.link_type, "UALoE");
    EXPECT_EQ(info.source, "sysfs");

    // hipDeviceGetPCIBusId may report uppercase hex.
    writeDevice("0002:0a:00.0", "active", "7", "ppod-a");
    EXPECT_TRUE(ualink::readVpodFromSysfs("0002:0A:00.0", root_).valid);
}

TEST_F(UalinkTopologyTest, RejectsInactiveOrMissing) {
    writeDevice("0001:01:00.0", "inactive", "16", "ppod-a");
    EXPECT_FALSE(ualink::readVpodFromSysfs("0001:01:00.0", root_).valid);
    EXPECT_FALSE(ualink::readVpodFromSysfs("0009:01:00.0", root_).valid);
    writeDevice("0003:01:00.0", "active", "garbage", "ppod-a");
    EXPECT_FALSE(ualink::readVpodFromSysfs("0003:01:00.0", root_).valid);
}

TEST_F(UalinkTopologyTest, EnvironmentOverrides) {
    writeDevice("0001:01:00.0", "active", "16", "ppod-a");
    setenv("MC_HIP_FABRIC_VPOD_ID", "5", 1);
    auto info = ualink::resolveVpod("0001:01:00.0", root_);
    ASSERT_TRUE(info.valid);
    EXPECT_EQ(info.vpod_id, 5u);
    EXPECT_TRUE(info.ppod_id.empty());
    EXPECT_EQ(info.source, "env");

    setenv("MC_HIP_FABRIC_DISABLE", "1", 1);
    EXPECT_TRUE(ualink::fabricDisabledByEnv());
    EXPECT_FALSE(ualink::resolveVpod("0001:01:00.0", root_).valid);
}

TEST(UalinkSameVpodTest, Rules) {
    ualink::VpodInfo local;
    local.valid = true;
    local.vpod_id = 16;
    local.ppod_id = "ppod-a";
    EXPECT_TRUE(ualink::sameVpod(local, "ppod-a", 16));
    EXPECT_FALSE(ualink::sameVpod(local, "ppod-b", 16));
    EXPECT_FALSE(ualink::sameVpod(local, "ppod-a", 17));
    EXPECT_TRUE(ualink::sameVpod(local, "", 16));
    EXPECT_FALSE(ualink::sameVpod(local, "ppod-a", ualink::kNoVpod));
    local.valid = false;
    EXPECT_FALSE(ualink::sameVpod(local, "ppod-a", 16));
}

#ifdef MC_HIP_HAS_FABRIC_HANDLE
namespace {

struct FabricBuffer {
    void* ptr = nullptr;
    size_t size = 0;
    size_t chunk = 0;
    std::vector<hipMemGenericAllocationHandle_t> handles;
};

// One VA range backed by `chunks` separate fabric allocations, the layout of
// an allocator that grows a segment in place.
bool allocFabric(int device, size_t chunk_size, int chunks, FabricBuffer& buf) {
    if (hipSetDevice(device) != hipSuccess) return false;
    hipMemAllocationProp prop = {};
    prop.type = hipMemAllocationTypePinned;
    prop.location.type = hipMemLocationTypeDevice;
    prop.location.id = device;
    prop.requestedHandleType = hipMemHandleTypeFabric;
    size_t gran = 0;
    if (hipMemGetAllocationGranularity(
            &gran, &prop, hipMemAllocationGranularityMinimum) != hipSuccess)
        return false;
    buf.chunk = (chunk_size + gran - 1) / gran * gran;
    buf.size = buf.chunk * chunks;
    if (hipMemAddressReserve(&buf.ptr, buf.size, gran, nullptr, 0) !=
        hipSuccess)
        return false;
    for (int i = 0; i < chunks; ++i) {
        hipMemGenericAllocationHandle_t handle;
        if (hipMemCreate(&handle, buf.chunk, &prop, 0) != hipSuccess)
            return false;
        buf.handles.push_back(handle);
        if (hipMemMap((char*)buf.ptr + i * buf.chunk, buf.chunk, 0, handle,
                      0) != hipSuccess)
            return false;
    }
    hipMemAccessDesc access = {};
    access.location = prop.location;
    access.flags = hipMemAccessFlagsProtReadWrite;
    return hipMemSetAccess(buf.ptr, buf.size, &access, 1) == hipSuccess;
}

void freeFabric(FabricBuffer& buf) {
    if (!buf.ptr) return;
    for (size_t i = 0; i < buf.handles.size(); ++i) {
        (void)hipMemUnmap((char*)buf.ptr + i * buf.chunk, buf.chunk);
        (void)hipMemRelease(buf.handles[i]);
    }
    (void)hipMemAddressFree(buf.ptr, buf.size);
    buf = FabricBuffer();
}

// The attribute alone does not mean the accelerator is provisioned.
bool fabricAvailable(int devices) {
    int count = 0;
    if (hipGetDeviceCount(&count) != hipSuccess || count < devices)
        return false;
    FabricBuffer probe;
    bool ok = allocFabric(0, 1, 1, probe);
    hipMemFabricHandle_t shared = {};
    ok = ok &&
         hipMemExportToShareableHandle(&shared, probe.handles[0],
                                       hipMemHandleTypeFabric, 0) == hipSuccess;
    freeFabric(probe);
    (void)hipGetLastError();
    return ok;
}

using Copy = std::tuple<void*, uint64_t, size_t>;

TransferStatusEnum transfer(TransferEngine& engine, SegmentHandle target,
                            TransferRequest::OpCode opcode,
                            const std::vector<Copy>& copies) {
    auto batch = engine.allocateBatchID(copies.size());
    std::vector<TransferRequest> requests;
    for (auto& [local, remote, length] : copies) {
        TransferRequest req;
        req.opcode = opcode;
        req.source = local;
        req.target_id = target;
        req.target_offset = remote;
        req.length = length;
        requests.push_back(req);
    }
    TransferStatusEnum result = TransferStatusEnum::COMPLETED;
    if (!engine.submitTransfer(batch, requests).ok()) {
        result = TransferStatusEnum::FAILED;
    }
    for (size_t i = 0; i < copies.size(); ++i) {
        TransferStatus status;
        do {
            if (!engine.getTransferStatus(batch, i, status).ok()) {
                status.s = TransferStatusEnum::FAILED;
            }
        } while (status.s == TransferStatusEnum::WAITING ||
                 status.s == TransferStatusEnum::PENDING);
        if (status.s != TransferStatusEnum::COMPLETED) result = status.s;
    }
    (void)engine.freeBatchID(batch);
    return result;
}

std::vector<uint8_t> pattern(size_t size, uint8_t seed) {
    std::vector<uint8_t> data(size);
    for (size_t i = 0; i < size; ++i)
        data[i] = static_cast<uint8_t>(seed * 131 + i * 7 + (i >> 11));
    return data;
}

void upload(int device, void* dst, const std::vector<uint8_t>& data) {
    ASSERT_EQ(hipSetDevice(device), hipSuccess);
    ASSERT_EQ(hipMemcpy(dst, data.data(), data.size(), hipMemcpyHostToDevice),
              hipSuccess);
}

std::vector<uint8_t> download(int device, const void* src, size_t size) {
    std::vector<uint8_t> data(size);
    EXPECT_EQ(hipSetDevice(device), hipSuccess);
    EXPECT_EQ(hipMemcpy(data.data(), src, size, hipMemcpyDeviceToHost),
              hipSuccess);
    return data;
}

hip_share::Kind publishedKind(TransferEngine& engine, SegmentHandle segment,
                              uint64_t addr) {
    auto desc = engine.getMetadata()->getSegmentDescByID(segment);
    if (!desc) return hip_share::Kind::kUnknown;
    for (const auto& buffer : desc->buffers) {
        if (buffer.addr != addr || buffer.shm_name.empty()) continue;
        hip_share::Descriptor share;
        if (hip_share::decodeFromShmName(buffer.shm_name, share))
            return share.kind;
    }
    return hip_share::Kind::kUnknown;
}

}  // namespace

// The owner looks like another host (127.0.0.1 vs 127.0.0.2) and publishes a
// tcp,hip segment, while the copying engine only has hip installed. The copies
// succeed only if routing accepts the hip buffers through their fabric export
// and vPOD rather than host locality.
TEST(HipFabricTest, CopiesThroughFabricExport) {
    if (!fabricAvailable(3)) GTEST_SKIP() << "Needs 3 GPUs with UALink.";

    FabricBuffer remote;
    ASSERT_TRUE(allocFabric(1, 64ull << 20, 3, remote));
    const size_t size = remote.size;
    const size_t chunk = remote.chunk;
    // Local buffers on two devices: each is granted the mapping on its own.
    ASSERT_EQ(hipSetDevice(0), hipSuccess);
    void* local0 = HipTransport::allocatePinnedLocalMemory(size);
    ASSERT_EQ(hipSetDevice(2), hipSuccess);
    void* local2 = HipTransport::allocatePinnedLocalMemory(size);
    ASSERT_TRUE(local0 && local2);
    auto remote_data = pattern(size, 3);
    upload(1, remote.ptr, remote_data);

    TransferEngine owner(false), engine(false);
    ASSERT_EQ(owner.init(P2PHANDSHAKE, "127.0.0.1:17841", "127.0.0.1", 17841),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.2:17842", "127.0.0.2", 17842),
              0);
    ASSERT_NE(owner.installTransport("tcp", nullptr), nullptr);
    ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
    ASSERT_EQ(owner.registerLocalMemory(remote.ptr, size, "hip:1"), 0);
    ASSERT_EQ(engine.registerLocalMemory(local0, size, "hip:0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(local2, size, "hip:2"), 0);
    auto segment = engine.openSegment(owner.getLocalIpAndPort());
    ASSERT_GE(segment, 0);
    const uint64_t base = (uint64_t)remote.ptr;
    EXPECT_EQ(publishedKind(engine, segment, base), hip_share::Kind::kFabric);

    // READ across both inner chunk boundaries, alternating the local device.
    std::vector<Copy> reads;
    for (size_t i = 1; i < 3; ++i) {
        size_t off = i * chunk - (1 << 20) - 5;
        reads.emplace_back((char*)local0 + off, base + off, (2 << 20) + 11);
    }
    for (int i = 0; i < 8; ++i) {
        size_t off = i * (5 << 20) + 13;
        void* local = (i % 2 ? local2 : local0);
        reads.emplace_back((char*)local + off, base + off, 4096 + i);
    }
    ASSERT_EQ(transfer(engine, segment, TransferRequest::READ, reads),
              TransferStatusEnum::COMPLETED);
    auto got0 = download(0, local0, size);
    auto got2 = download(2, local2, size);
    for (auto& [local, raddr, length] : reads) {
        size_t off = raddr - base;
        auto& got = local == (char*)local0 + off ? got0 : got2;
        ASSERT_EQ(memcmp(got.data() + off, remote_data.data() + off, length), 0)
            << "READ mismatch at offset " << off;
    }

    // WRITE the whole buffer back with a new pattern.
    auto local_data = pattern(size, 9);
    upload(0, local0, local_data);
    ASSERT_EQ(transfer(engine, segment, TransferRequest::WRITE,
                       {{local0, base, size}}),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(download(1, remote.ptr, size), local_data);

    // Out of range.
    EXPECT_NE(transfer(engine, segment, TransferRequest::READ,
                       {{local0, base + size - 16, 64}}),
              TransferStatusEnum::COMPLETED);

    // Without fabric routing the hip buffers are unreachable from "another
    // host", and this engine has no tcp to fall back to.
    setenv("MC_HIP_FABRIC_DISABLE", "1", 1);
    EXPECT_NE(transfer(engine, segment, TransferRequest::READ,
                       {{local0, base, 4096}}),
              TransferStatusEnum::COMPLETED);
    unsetenv("MC_HIP_FABRIC_DISABLE");

    for (void* ptr : {local0, local2}) {
        engine.unregisterLocalMemory(ptr);
        HipTransport::freePinnedLocalMemory(ptr);
    }
    owner.unregisterLocalMemory(remote.ptr);
    freeFabric(remote);
}

// Ranges registered separately share the export of the allocation they start
// in. A range running past that export cannot be published without changing
// the buffer peers have already mapped, so it is refused.
TEST(HipFabricTest, SubRangesShareExport) {
    if (!fabricAvailable(1)) GTEST_SKIP() << "Needs a GPU with UALink.";

    FabricBuffer remote;
    ASSERT_TRUE(allocFabric(0, 8ull << 20, 2, remote));
    const size_t chunk = remote.chunk;
    char* base = (char*)remote.ptr;
    auto remote_data = pattern(remote.size, 5);
    upload(0, remote.ptr, remote_data);
    ASSERT_EQ(hipSetDevice(0), hipSuccess);
    void* local = HipTransport::allocatePinnedLocalMemory(remote.size);
    ASSERT_NE(local, nullptr);

    TransferEngine owner(false), engine(false);
    ASSERT_EQ(owner.init(P2PHANDSHAKE, "127.0.0.1:17843", "127.0.0.1", 17843),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17844", "127.0.0.1", 17844),
              0);
    ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);

    ASSERT_EQ(owner.registerLocalMemory(base, chunk / 2, "hip:0"), 0);
    EXPECT_NE(owner.registerLocalMemory(base + chunk / 2, chunk, "hip:0"), 0);
    ASSERT_EQ(owner.registerLocalMemory(base + chunk / 2, chunk / 2, "hip:0"),
              0);
    ASSERT_EQ(owner.registerLocalMemory(base + chunk, chunk, "hip:0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(local, remote.size, "hip:0"), 0);
    auto segment = engine.openSegment(owner.getLocalIpAndPort());
    ASSERT_GE(segment, 0);
    EXPECT_EQ(publishedKind(engine, segment, (uint64_t)base),
              hip_share::Kind::kFabric);
    EXPECT_EQ(publishedKind(engine, segment, (uint64_t)base + chunk),
              hip_share::Kind::kFabric);

    // One copy per allocation; a copy cannot straddle two published buffers.
    std::vector<Copy> reads = {
        {local, (uint64_t)base, chunk},
        {(char*)local + chunk, (uint64_t)base + chunk, chunk}};
    ASSERT_EQ(transfer(engine, segment, TransferRequest::READ, reads),
              TransferStatusEnum::COMPLETED);
    EXPECT_EQ(download(0, local, remote.size), remote_data);

    // The export is withdrawn with its last alias.
    auto published = [&]() {
        auto desc = owner.getMetadata()->getSegmentDescByID(LOCAL_SEGMENT_ID);
        for (const auto& buffer : desc->buffers) {
            if (buffer.addr == (uint64_t)base) return true;
        }
        return false;
    };
    ASSERT_EQ(owner.unregisterLocalMemory(base), 0);
    EXPECT_TRUE(published());
    ASSERT_EQ(owner.unregisterLocalMemory(base + chunk / 2), 0);
    EXPECT_FALSE(published());

    engine.unregisterLocalMemory(local);
    owner.unregisterLocalMemory(base + chunk);
    HipTransport::freePinnedLocalMemory(local);
    freeFabric(remote);
}

namespace {

size_t freeDeviceMemory() {
    size_t free_bytes = 0, total_bytes = 0;
    EXPECT_EQ(hipSetDevice(0), hipSuccess);
    EXPECT_EQ(hipMemGetInfo(&free_bytes, &total_bytes), hipSuccess);
    return free_bytes;
}

// Exports a buffer, has another engine import and copy from it, then tears
// both down.
void importRound(size_t length) {
    ASSERT_EQ(hipSetDevice(0), hipSuccess);
    void* target = HipTransport::allocatePinnedLocalMemory(length);
    void* back = HipTransport::allocatePinnedLocalMemory(4096);
    ASSERT_TRUE(target && back);
    {
        TransferEngine owner(false), engine(false);
        ASSERT_EQ(
            owner.init(P2PHANDSHAKE, "127.0.0.1:17845", "127.0.0.1", 17845), 0);
        ASSERT_EQ(
            engine.init(P2PHANDSHAKE, "127.0.0.1:17846", "127.0.0.1", 17846),
            0);
        ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
        ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
        ASSERT_EQ(owner.registerLocalMemory(target, length, "hip:0"), 0);
        ASSERT_EQ(engine.registerLocalMemory(back, 4096, "hip:0"), 0);
        auto segment = engine.openSegment(owner.getLocalIpAndPort());
        ASSERT_GE(segment, 0);
        EXPECT_EQ(publishedKind(engine, segment, (uint64_t)target),
                  hip_share::Kind::kFabric);
        EXPECT_EQ(transfer(engine, segment, TransferRequest::READ,
                           {{back, (uint64_t)target + length - 4096, 4096}}),
                  TransferStatusEnum::COMPLETED);
        engine.unregisterLocalMemory(back);
        owner.unregisterLocalMemory(target);
    }
    HipTransport::freePinnedLocalMemory(target);
    HipTransport::freePinnedLocalMemory(back);
}

}  // namespace

// Once the importer closes its mapping and the owner frees the buffer, the
// device memory must come back. The runtime holds on to the most recently
// exported allocation until the next export, so growth is measured from
// after a first round. Importing in the exporting process does not take a
// reference of its own, so this covers the export side only.
TEST(HipFabricTest, ExportedBufferIsReleased) {
    if (!fabricAvailable(1)) GTEST_SKIP() << "Needs a GPU with UALink.";
    constexpr size_t kLen = 1ull << 30;
    ASSERT_NO_FATAL_FAILURE(importRound(kLen));
    const size_t before = freeDeviceMemory();
    for (int i = 0; i < 3; ++i) ASSERT_NO_FATAL_FAILURE(importRound(kLen));
    EXPECT_GE(freeDeviceMemory() + (256ull << 20), before);
}
#endif  // MC_HIP_HAS_FABRIC_HANDLE
