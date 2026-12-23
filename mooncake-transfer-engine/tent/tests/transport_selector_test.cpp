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

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <memory>
#include <string>

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/transfer_engine.h"
#include "tent/runtime/transport_selector.h"
#include "tent/runtime/transport.h"

namespace mooncake {
namespace tent {
namespace {

// ---------------------------------------------------------------------------
// Minimal FakeTransport for availability checking
// ---------------------------------------------------------------------------

class FakeTransport : public Transport {
   public:
    explicit FakeTransport(TransportType type) : type_(type) {
        // Access protected member directly (inherited from Transport)
    }

    Status install(std::string&, std::shared_ptr<ControlService>,
                   std::shared_ptr<Topology>,
                   std::shared_ptr<Config> = nullptr) override {
        return Status::OK();
    }

    Status allocateSubBatch(SubBatchRef&, size_t) override {
        return Status::OK();
    }

    Status freeSubBatch(SubBatchRef&) override { return Status::OK(); }

    Status submitTransferTasks(SubBatchRef,
                               const std::vector<Request>&) override {
        return Status::OK();
    }

    Status getTransferStatus(SubBatchRef, int, TransferStatus&) override {
        return Status::OK();
    }

    const char* getName() const override { return "fake"; }

    // Helper to set capabilities (accessing protected member)
    void setDramToFile(bool val) { caps.dram_to_file = val; }
    void setGpuToFile(bool val) { caps.gpu_to_file = val; }
    void setDramToDram(bool val) { caps.dram_to_dram = val; }
    void setGpuToGpu(bool val) { caps.gpu_to_gpu = val; }
    void setDramToGpu(bool val) { caps.dram_to_gpu = val; }
    void setGpuToDram(bool val) { caps.gpu_to_dram = val; }

   private:
    TransportType type_;
};

// ---------------------------------------------------------------------------
// Test default policies match original behavior
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, DefaultPoliciesFileSegment) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    // Create fake transports
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[GDS] = std::make_shared<FakeTransport>(GDS);
    transports[IOURING] = std::make_shared<FakeTransport>(IOURING);
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);

    // Set capabilities
    auto* gds = static_cast<FakeTransport*>(transports[GDS].get());
    auto* iouring = static_cast<FakeTransport*>(transports[IOURING].get());
    gds->setDramToFile(true);
    iouring->setDramToFile(true);

    // File segment with CPU memory should prefer GDS first
    SelectionContext ctx;
    ctx.segment_type = SegmentType::File;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = nullptr;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, GDS) << "File segment should prefer GDS first";
}

TEST(TransportSelectorTest, DefaultPoliciesFileSegmentGpuMemory) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    // Create fake transports
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[GDS] = std::make_shared<FakeTransport>(GDS);
    transports[IOURING] = std::make_shared<FakeTransport>(IOURING);

    // Set capabilities for GPU
    auto* gds = static_cast<FakeTransport*>(transports[GDS].get());
    auto* iouring = static_cast<FakeTransport*>(transports[IOURING].get());
    gds->setGpuToFile(true);
    iouring->setGpuToFile(true);

    // File segment with GPU memory
    SelectionContext ctx;
    ctx.segment_type = SegmentType::File;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = nullptr;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, GDS)
        << "File segment with GPU should prefer GDS first";
}

TEST(TransportSelectorTest, DefaultPoliciesMemorySegment) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    // Create fake transports
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);

    // Set capabilities
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setDramToDram(true);

    // Memory segment should use buffer_transports order
    std::vector<TransportType> buffer_transports = {RDMA, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "Should use first in buffer_transports";
}

TEST(TransportSelectorTest, ForceTcpOverridesBufferTransportOrder) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"prefer-rdma","segment_type":"memory","transports":["rdma"]}]})")
            .ok());
    conf->set("transports/force_tcp", true);
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);

    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setDramToDram(true);
    auto* tcp = static_cast<FakeTransport*>(transports[TCP].get());
    tcp->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA, TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
    EXPECT_EQ(selector.select(ctx, transports, 0, RDMA).transport, UNSPEC);
}

TEST(TransportSelectorTest, ForceFabricOverridesMemoryTransportPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"tcp-only","segment_type":"memory","transports":["tcp"]}]})")
            .ok());
    ConfigHelper::forceFabric(*conf, "efa");
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    transports[FABRIC] = std::make_shared<FakeTransport>(FABRIC);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[FABRIC].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {TCP, FABRIC};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, FABRIC);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, UNSPEC);
}

TEST(TransportSelectorTest, ForceTcpDoesNotOverrideFileTransportPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"file","segment_type":"file","transports":["gds"]}]})")
            .ok());
    conf->set("transports/force_tcp", true);
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[GDS] = std::make_shared<FakeTransport>(GDS);
    static_cast<FakeTransport*>(transports[GDS].get())->setDramToFile(true);

    SelectionContext ctx;
    ctx.segment_type = SegmentType::File;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = 0;
    ctx.buffer_transports = nullptr;

    EXPECT_EQ(selector.select(ctx, transports).transport, GDS);
}

// A local HBM<->host copy is not a network hop. TCP claims device
// capabilities on a TPU platform, so it would otherwise carry the copy.
TEST(TransportSelectorTest, ForceTcpKeepsLocalTpuCopiesOnTheTpuTransport) {
    auto conf = std::make_shared<Config>();
    conf->set("transports/force_tcp", true);
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {TPU, TCP}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        auto* fake = static_cast<FakeTransport*>(transports[type].get());
        fake->setGpuToDram(true);
        fake->setDramToGpu(true);
    }

    // The buffer's own order does not matter: force_tcp ignores it.
    std::vector<TransportType> buffer_transports = {TCP, TPU};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_TPU;  // HBM -> host stage
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;
    EXPECT_EQ(selector.select(ctx, transports).transport, TPU);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, TCP);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, TCP);

    ctx.local_memory_type = MTYPE_CPU;  // host stage -> HBM
    ctx.remote_memory_type = MTYPE_TPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, TPU);
}

TEST(TransportSelectorTest,
     PolicyAndForceFabricKeepLocalTpuCopiesOnTheTpuTransport) {
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {TPU, TCP, RDMA, FABRIC}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        auto* fake = static_cast<FakeTransport*>(transports[type].get());
        fake->setGpuToDram(true);
        fake->setDramToGpu(true);
    }

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_TPU;
    ctx.remote_memory_type = MTYPE_CPU;

    auto rdma_policy_conf = std::make_shared<Config>();
    ASSERT_TRUE(
        rdma_policy_conf
            ->load(
                R"({"policy":[{"name":"tpu_rdma","segment_type":"memory","transports":["rdma"]}]})")
            .ok());
    TransportSelector rdma_policy_selector(rdma_policy_conf);
    EXPECT_EQ(rdma_policy_selector.select(ctx, transports).transport, TPU);
    EXPECT_EQ(rdma_policy_selector.select(ctx, transports, 0, TCP).transport,
              UNSPEC);
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_TPU;
    EXPECT_EQ(rdma_policy_selector.select(ctx, transports).transport, TPU);

    auto tcp_policy_conf = std::make_shared<Config>();
    ASSERT_TRUE(
        tcp_policy_conf
            ->load(
                R"({"policy":[{"name":"tpu_tcp","segment_type":"memory","transports":["tcp"]}]})")
            .ok());
    TransportSelector tcp_policy_selector(tcp_policy_conf);
    ctx.local_memory_type = MTYPE_TPU;
    ctx.remote_memory_type = MTYPE_CPU;
    EXPECT_EQ(tcp_policy_selector.select(ctx, transports, 0).transport, TPU);
    EXPECT_EQ(tcp_policy_selector.select(ctx, transports, 1).transport, TCP);
    EXPECT_EQ(tcp_policy_selector.select(ctx, transports, 0, TCP).transport,
              TCP);

    auto fabric_conf = std::make_shared<Config>();
    fabric_conf->set("transports/force_fabric", true);
    TransportSelector fabric_selector(fabric_conf);
    EXPECT_EQ(fabric_selector.select(ctx, transports).transport, TPU);
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_TPU;
    EXPECT_EQ(fabric_selector.select(ctx, transports).transport, TPU);
}

TEST(TransportSelectorTest, ForceTcpKeepsLocalXpuCopiesOnTheXpuTransport) {
    auto conf = std::make_shared<Config>();
    conf->set("transports/force_tcp", true);
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {XPU, TCP}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        auto* fake = static_cast<FakeTransport*>(transports[type].get());
        fake->setGpuToDram(true);
        fake->setDramToGpu(true);
        fake->setGpuToGpu(true);
    }
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {TCP, XPU};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_XPU;  // VRAM -> host stage / local DRAM
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;
    EXPECT_EQ(selector.select(ctx, transports).transport, XPU);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, TCP);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, TCP);

    ctx.local_memory_type = MTYPE_CPU;  // host stage / local DRAM -> VRAM
    ctx.remote_memory_type = MTYPE_XPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, XPU);

    ctx.local_memory_type = MTYPE_XPU;  // intra-process VRAM -> VRAM
    ctx.remote_memory_type = MTYPE_XPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, XPU);

    // Peer segments are network hops: force_tcp still suppresses XPU IPC.
    ctx.local_segment = false;
    ctx.xpu_ipc = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
}

TEST(TransportSelectorTest,
     PolicyAndForceFabricKeepLocalXpuCopiesOnTheXpuTransport) {
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {XPU, TCP, HP_TCP, RDMA, FABRIC}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        auto* fake = static_cast<FakeTransport*>(transports[type].get());
        fake->setDramToDram(true);
        if (type != HP_TCP) {
            fake->setGpuToDram(true);
            fake->setDramToGpu(true);
            fake->setGpuToGpu(true);
        }
    }

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_CPU;

    for (const char* net_policy : {R"({"policy":[{"name":"xpu_rdma",
             "segment_type":"memory","transports":["rdma"]}]})",
                                   R"({"policy":[{"name":"xpu_hp_tcp",
             "segment_type":"memory","transports":["hp_tcp"]}]})"}) {
        auto policy_conf = std::make_shared<Config>();
        ASSERT_TRUE(policy_conf->load(net_policy).ok());
        TransportSelector policy_selector(policy_conf);
        ctx.local_memory_type = MTYPE_XPU;
        ctx.remote_memory_type = MTYPE_CPU;
        EXPECT_EQ(policy_selector.select(ctx, transports).transport, XPU);
        EXPECT_EQ(policy_selector.select(ctx, transports, 0, TCP).transport,
                  UNSPEC);
        ctx.local_memory_type = MTYPE_CPU;
        ctx.remote_memory_type = MTYPE_XPU;
        EXPECT_EQ(policy_selector.select(ctx, transports).transport, XPU);
        ctx.local_memory_type = MTYPE_XPU;
        ctx.remote_memory_type = MTYPE_XPU;
        EXPECT_EQ(policy_selector.select(ctx, transports).transport, XPU);
    }

    auto fabric_conf = std::make_shared<Config>();
    fabric_conf->set("transports/force_fabric", true);
    TransportSelector fabric_selector(fabric_conf);
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_CPU;
    EXPECT_EQ(fabric_selector.select(ctx, transports).transport, XPU);
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_XPU;
    EXPECT_EQ(fabric_selector.select(ctx, transports).transport, XPU);
}

TEST(TransportSelectorTest,
     HostStagingRespectsBufferTransportsUnderExplicitPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"tpu_net","segment_type":"memory","transports":["rdma","tcp"]}]})")
            .ok());
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {RDMA, TCP}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        static_cast<FakeTransport*>(transports[type].get())
            ->setDramToDram(true);
    }

    std::vector<TransportType> staged_transports = {TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.host_staging = true;
    ctx.local_memory_type = MTYPE_TPU;
    ctx.remote_memory_type = MTYPE_TPU;
    ctx.buffer_transports = &staged_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
    EXPECT_EQ(selector.select(ctx, transports, 0, RDMA).transport, UNSPEC);
}

// ---------------------------------------------------------------------------
// Test transport type name parsing
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, TransportTypeNameMapping) {
    EXPECT_STREQ(transportTypeName(UNSPEC), "unspec");
    EXPECT_STREQ(transportTypeName(RDMA), "rdma");
    EXPECT_STREQ(transportTypeName(MNNVL), "mnnvl");
    EXPECT_STREQ(transportTypeName(SHM), "shm");
    EXPECT_STREQ(transportTypeName(NVLINK), "nvlink");
    EXPECT_STREQ(transportTypeName(GDS), "gds");
    EXPECT_STREQ(transportTypeName(IOURING), "io_uring");
    EXPECT_STREQ(transportTypeName(TCP), "tcp");
    EXPECT_STREQ(transportTypeName(AscendDirect), "ascend");
    EXPECT_STREQ(transportTypeName(SUNRISE_LINK), "sunrise_link");
    EXPECT_STREQ(transportTypeName(UB), "ub");
    EXPECT_STREQ(transportTypeName(MPCOMM), "mpcomm");
    EXPECT_STREQ(transportTypeName(HP_TCP), "hp_tcp");
    EXPECT_STREQ(transportTypeName(MEMFABRIC), "memfabric");
}

TEST(TransportSelectorTest, ParseTransportType) {
    EXPECT_EQ(parseTransportType("unspec"), UNSPEC);
    EXPECT_EQ(parseTransportType("rdma"), RDMA);
    EXPECT_EQ(parseTransportType("mnnvl"), MNNVL);
    EXPECT_EQ(parseTransportType("shm"), SHM);
    EXPECT_EQ(parseTransportType("nvlink"), NVLINK);
    EXPECT_EQ(parseTransportType("gds"), GDS);
    EXPECT_EQ(parseTransportType("io_uring"), IOURING);
    EXPECT_EQ(parseTransportType("tcp"), TCP);
    EXPECT_EQ(parseTransportType("ascend"), AscendDirect);
    EXPECT_EQ(parseTransportType("sunrise_link"), SUNRISE_LINK);
    EXPECT_EQ(parseTransportType("ub"), UB);
    EXPECT_EQ(parseTransportType("mpcomm"), MPCOMM);
    EXPECT_EQ(parseTransportType("hp_tcp"), HP_TCP);
    EXPECT_EQ(parseTransportType("memfabric"), MEMFABRIC);
    EXPECT_EQ(parseTransportType("unknown"), UNSPEC);
}

TEST(TransportSelectorTest, UbTransportNameRoundTrips) {
    const auto name = transportTypeName(UB);
    EXPECT_EQ(name, "ub");
    EXPECT_EQ(parseTransportType(name), UB);
}

TEST(TransportTypeTest, WireValuesRemainStableWithXpuAppended) {
    EXPECT_EQ(static_cast<int>(UNSPEC), 0);
    EXPECT_EQ(static_cast<int>(RDMA), 1);
    EXPECT_EQ(static_cast<int>(MNNVL), 2);
    EXPECT_EQ(static_cast<int>(SHM), 3);
    EXPECT_EQ(static_cast<int>(NVLINK), 4);
    EXPECT_EQ(static_cast<int>(GDS), 5);
    EXPECT_EQ(static_cast<int>(IOURING), 6);
    EXPECT_EQ(static_cast<int>(TCP), 7);
    EXPECT_EQ(static_cast<int>(AscendDirect), 8);
    EXPECT_EQ(static_cast<int>(SUNRISE_LINK), 9);
    EXPECT_EQ(static_cast<int>(TPU), 10);
    EXPECT_EQ(static_cast<int>(UB), 11);
    EXPECT_EQ(static_cast<int>(MPCOMM), 12);
    EXPECT_EQ(static_cast<int>(HP_TCP), 13);
    EXPECT_EQ(static_cast<int>(XPU), 14);
    EXPECT_EQ(static_cast<int>(HYLINK), 15);
    EXPECT_EQ(static_cast<int>(FABRIC), 16);
    EXPECT_EQ(static_cast<int>(MLU), 17);
    EXPECT_EQ(static_cast<int>(MEMFABRIC), 18);
    EXPECT_EQ(static_cast<int>(BAREX), 19);
    EXPECT_EQ(TRANSPORT_BAREX, static_cast<int>(BAREX));
    EXPECT_EQ(BAREX, parseTransportType(transportTypeName(BAREX)));
    EXPECT_EQ(BAREX, c_to_transport_hint(19));
    EXPECT_EQ(static_cast<int>(kNumTransportTypes), 20);
}

class BarexSelection : public testing::Test {
   protected:
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    std::vector<TransportType> advertised{TCP};
    SelectionContext ctx{};
    BarexSelection() {
        for (auto type : {BAREX, TCP}) {
            auto transport = std::make_shared<FakeTransport>(type);
            transport->setDramToDram(true);
            transports[type] = transport;
        }
        ctx.segment_type = SegmentType::Memory;
        ctx.local_memory_type = ctx.remote_memory_type = MTYPE_CPU;
        ctx.buffer_transports = &advertised;
    }
};

TEST_F(BarexSelection, ExplicitPolicyNeedsBarexRegistration) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(conf->load(R"({"policy":[{"name":"network",
        "segment_type":"memory","transports":["barex","tcp"]}]})")
                    .ok());
    TransportSelector selector(conf);
    for (bool local : {false, true}) {
        ctx.local_segment = local;
        advertised = {TCP};
        EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
        EXPECT_EQ(selector.select(ctx, transports, 0, BAREX).transport, UNSPEC);
        advertised.push_back(BAREX);
        EXPECT_EQ(selector.select(ctx, transports).transport, BAREX);
    }
}

TEST(TransportSelectorTest, ForcedNetworkDisablesBarex) {
    Config config;
    config.set("transports/barex/enable", true);
    ConfigHelper::forceTcp(config);
    EXPECT_FALSE(config.get("transports/barex/enable", true));
    config.set("transports/barex/enable", true);
    ConfigHelper::forceFabric(config, "efa");
    EXPECT_FALSE(config.get("transports/barex/enable", true));
}

TEST_F(BarexSelection, BarexHostStagingRequiresPeerRegistration) {
    TransportSelector selector(std::make_shared<Config>());
    transports[TCP].reset();
    advertised = {BAREX};
    ctx.host_staging = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, BAREX);
    advertised = {TCP};
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
}

// MPComm is appended after UB, so it takes wire value 12. The same integer is
// exposed through the C API macros and the Python binding, which makes it a
// compatibility contract rather than an implementation detail. pybind.cpp
// carries a matching static_assert so a divergence fails the build.
TEST(TransportTypeTest, MpcommWireValueMatchesCApiAndRoundTrips) {
    EXPECT_EQ(static_cast<int>(MPCOMM), 12);
    EXPECT_EQ(TRANSPORT_MPCOMM, static_cast<int>(MPCOMM));
    EXPECT_EQ(TRANSPORT_UB, static_cast<int>(UB));
    // The conversion the C API actually performs on an incoming hint.
    EXPECT_EQ(c_to_transport_hint(TRANSPORT_MPCOMM), MPCOMM);
    // Name mapping is what policy parsing relies on; a gap here would make
    // "transports": ["mpcomm"] resolve to UNSPEC silently.
    EXPECT_STREQ(transportTypeName(MPCOMM), "mpcomm");
    EXPECT_EQ(parseTransportType("mpcomm"), MPCOMM);
}

TEST(TransportTypeTest, HpTcpWireValueMatchesCApiAndRoundTrips) {
    EXPECT_EQ(static_cast<int>(HP_TCP), 13);
    EXPECT_EQ(TRANSPORT_HP_TCP, static_cast<int>(HP_TCP));
    EXPECT_EQ(c_to_transport_hint(TRANSPORT_HP_TCP), HP_TCP);
    EXPECT_STREQ(transportTypeName(HP_TCP), "hp_tcp");
    EXPECT_EQ(parseTransportType("hp_tcp"), HP_TCP);
}

// XPU is appended after HP_TCP, so it takes wire value 14. Like the other
// appended transports its integer is a compatibility contract shared with the
// C API macro and the Python binding; pybind.cpp carries a matching
// static_assert.
TEST(TransportTypeTest, XpuWireValueMatchesCApiAndRoundTrips) {
    EXPECT_EQ(static_cast<int>(XPU), 14);
    EXPECT_EQ(TRANSPORT_XPU, static_cast<int>(XPU));
    EXPECT_EQ(c_to_transport_hint(TRANSPORT_XPU), XPU);
    EXPECT_STREQ(transportTypeName(XPU), "xpu");
    EXPECT_EQ(parseTransportType("xpu"), XPU);
}

// Topology::NicType is serialized as an integer. These values are therefore a
// wire-compatibility contract, not merely an implementation detail.
TEST(TopologyTest, NicTypeWireValuesRemainStableWithUbAppended) {
    EXPECT_EQ(static_cast<int>(Topology::NIC_RDMA), 0);
    EXPECT_EQ(static_cast<int>(Topology::NIC_TCP), 1);
    EXPECT_EQ(static_cast<int>(Topology::NIC_UNKNOWN), 2);
    EXPECT_EQ(static_cast<int>(Topology::NIC_UB), 3);
}

TEST(TopologyTest, LegacyJsonDefaultsDeviceAttributes) {
    constexpr const char* kLegacyTopology = R"json(
        {
          "nics": [
            {
              "name": "legacy-nic",
              "pci_bus_id": "0000:01:00.0",
              "type": 2,
              "numa_node": -1
            }
          ],
          "mems": []
        }
    )json";

    Topology topology;
    ASSERT_TRUE(topology.parse(kLegacyTopology).ok());
    ASSERT_EQ(topology.getNicCount(), 1u);
    const auto* nic = topology.getNicEntry(0);
    ASSERT_NE(nic, nullptr);
    EXPECT_EQ(nic->type, Topology::NIC_UNKNOWN);
    EXPECT_TRUE(nic->device_attrs.empty());
    EXPECT_EQ(topology.toString().find("device_attrs"), std::string::npos);
}

TEST(TopologyTest, UbDeviceAttributesRoundTripThroughJson) {
    Topology source;
    Topology::NicEntry ub;
    ub.name = "ub-device-0/eid-2";
    ub.pci_bus_id = "0000:02:00.0";
    ub.type = Topology::NIC_UB;
    ub.numa_node = 1;
    ub.device_attrs = {{"ub.native_name", "ub-device-0"},
                       {"ub.device_index", "7"},
                       {"ub.eid_index", "2"},
                       {"ub.eid", "e1:02:03:04:05:06:07:08"},
                       {"ub.discovery_active", "false"},
                       {"vendor.future_attribute", "preserved"}};
    source.nic_list_.push_back(ub);

    Topology parsed;
    ASSERT_TRUE(parsed.parse(source.toString()).ok());
    ASSERT_EQ(parsed.getNicCount(), 1u);
    ASSERT_EQ(parsed.getNicCount(Topology::NIC_UB), 1u);
    const auto* round_tripped = parsed.getNicEntry(0);
    ASSERT_NE(round_tripped, nullptr);
    EXPECT_EQ(round_tripped->name, ub.name);
    EXPECT_EQ(round_tripped->pci_bus_id, ub.pci_bus_id);
    EXPECT_EQ(round_tripped->type, Topology::NIC_UB);
    EXPECT_EQ(round_tripped->numa_node, ub.numa_node);
    EXPECT_EQ(round_tripped->device_attrs, ub.device_attrs);
}

TEST(ControlPlaneTest, UbBootstrapJsonRoundTripsNativeIdentity) {
    UbBootstrapDesc source;
    source.protocol_version = 1;
    source.segment_name = "peer-segment";
    source.local_nic_path = "local/ub-device-0/eid-2";
    source.peer_nic_path = "peer/ub-device-1/eid-3";
    source.local_device_name = "ub-device-0";
    source.local_device_id = 7;
    source.local_eid_index = 2;
    source.local_eid = "e1:02:03:04:05:06:07:08";
    source.jetty_ids = {11, 12};
    source.jetty_uasids = {21, 22};
    source.endpoint_generation = 41;
    source.segment_generation = 42;
    source.capabilities = {"read", "write"};
    source.reply_msg = "ok";

    const auto parsed = json(source).get<UbBootstrapDesc>();
    EXPECT_EQ(parsed.protocol_version, source.protocol_version);
    EXPECT_EQ(parsed.segment_name, source.segment_name);
    EXPECT_EQ(parsed.local_nic_path, source.local_nic_path);
    EXPECT_EQ(parsed.peer_nic_path, source.peer_nic_path);
    EXPECT_EQ(parsed.local_device_name, source.local_device_name);
    EXPECT_EQ(parsed.local_device_id, source.local_device_id);
    EXPECT_EQ(parsed.local_eid_index, source.local_eid_index);
    EXPECT_EQ(parsed.local_eid, source.local_eid);
    EXPECT_EQ(parsed.jetty_ids, source.jetty_ids);
    EXPECT_EQ(parsed.jetty_uasids, source.jetty_uasids);
    EXPECT_EQ(parsed.endpoint_generation, source.endpoint_generation);
    EXPECT_EQ(parsed.segment_generation, source.segment_generation);
    EXPECT_EQ(parsed.capabilities, source.capabilities);
    EXPECT_EQ(parsed.reply_msg, source.reply_msg);
}

TEST(ControlPlaneTest, UbBootstrapJsonDefaultsOptionalFields) {
    const auto parsed = json{{"protocol_version", 1}}.get<UbBootstrapDesc>();
    EXPECT_EQ(parsed.protocol_version, 1u);
    EXPECT_TRUE(parsed.segment_name.empty());
    EXPECT_TRUE(parsed.local_nic_path.empty());
    EXPECT_TRUE(parsed.peer_nic_path.empty());
    EXPECT_TRUE(parsed.local_device_name.empty());
    EXPECT_EQ(parsed.local_device_id, -1);
    EXPECT_EQ(parsed.local_eid_index, -1);
    EXPECT_TRUE(parsed.local_eid.empty());
    EXPECT_TRUE(parsed.jetty_ids.empty());
    EXPECT_TRUE(parsed.jetty_uasids.empty());
    EXPECT_EQ(parsed.endpoint_generation, 0u);
    EXPECT_EQ(parsed.segment_generation, 0u);
    EXPECT_TRUE(parsed.capabilities.empty());
    EXPECT_TRUE(parsed.reply_msg.empty());
}

TEST(ControlPlaneTest, UbBootstrapJsonRejectsMissingOrUnknownVersion) {
    EXPECT_THROW((void)json::object().get<UbBootstrapDesc>(),
                 std::invalid_argument);
    const json unknown_version{{"protocol_version", 2}};
    EXPECT_THROW((void)unknown_version.get<UbBootstrapDesc>(),
                 std::invalid_argument);
}

TEST(ControlPlaneTest, UbBootstrapRpcIdIsAppendedWithoutRenumbering) {
    EXPECT_EQ(static_cast<int>(GetSegmentDesc), 1);
    EXPECT_EQ(static_cast<int>(BootstrapRdma), 2);
    EXPECT_EQ(static_cast<int>(SendData), 3);
    EXPECT_EQ(static_cast<int>(RecvData), 4);
    EXPECT_EQ(static_cast<int>(Notify), 5);
    EXPECT_EQ(static_cast<int>(Probe), 6);
    EXPECT_EQ(static_cast<int>(Delegate), 7);
    EXPECT_EQ(static_cast<int>(Pin), 8);
    EXPECT_EQ(static_cast<int>(Unpin), 9);
    EXPECT_EQ(static_cast<int>(SubscribeSegmentUpdate), 10);
    EXPECT_EQ(static_cast<int>(NotifySegmentUpdated), 11);
    EXPECT_EQ(static_cast<int>(BootstrapUb), 12);
}

// ---------------------------------------------------------------------------
// Test legacy mode
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, LegacyModeDefaultOff) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    EXPECT_FALSE(selector.isLegacyMode())
        << "Legacy mode should be off by default";
}

TEST(TransportSelectorTest, LegacyModeCanBeEnabled) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    selector.setLegacyMode(true);
    EXPECT_TRUE(selector.isLegacyMode());

    selector.setLegacyMode(false);
    EXPECT_FALSE(selector.isLegacyMode());
}

// ---------------------------------------------------------------------------
// Test transport availability based on capabilities
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, TransportCapabilityDramToDram) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "RDMA should be available for CPU-to-CPU";
}

TEST(TransportSelectorTest, TransportCapabilityGpuToGpu) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "RDMA should be available for CUDA-to-CUDA";

    ctx.rdma_device_direct = false;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);

    rdma->setDramToDram(true);
    ctx.host_staging = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
}

TEST(TransportSelectorTest, TransportCapabilityDramToGpu) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setDramToGpu(true);

    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "RDMA should be available for CPU-to-CUDA";
}

TEST(TransportSelectorTest, TransportCapabilityGpuToDram) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setGpuToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "RDMA should be available for CUDA-to-CPU";
}

// XpuTransport advertises gpu_to_dram / dram_to_gpu for the staging hop and
// gpu_to_gpu for the intra-node device copy, and XPU VRAM (MTYPE_XPU) must be
// treated as a device type by the selector's is_gpu predicate. The local
// VRAM->host stage is therefore routed to XpuTransport via gpu_to_dram, and a
// process-local VRAM<->VRAM request via gpu_to_gpu (PCIe P2P). Every XPU route
// is gated on local_segment, so a remote VRAM<->VRAM hop stays unavailable and
// the engine stages it through host DRAM.
TEST(TransportSelectorTest, XpuStagingRoutesDeviceToHostViaGpuToDram) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[XPU] = std::make_shared<FakeTransport>(XPU);
    auto* xpu = static_cast<FakeTransport*>(transports[XPU].get());
    xpu->setGpuToDram(true);
    xpu->setDramToGpu(true);
    xpu->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {XPU};

    // Local stage: XPU VRAM -> host DRAM. XpuTransport is a same-machine-only
    // executor, so the staging hop is always same_machine.
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, XPU)
        << "XPU VRAM->host stage should route to XpuTransport (gpu_to_dram)";

    // The mirrored host->VRAM direction uses dram_to_gpu.
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_XPU;
    result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, XPU)
        << "host->XPU VRAM stage should route to XpuTransport (dram_to_gpu)";

    // Process-local VRAM<->VRAM (same XPU or PCIe P2P between two XPUs) uses
    // gpu_to_gpu.
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_XPU;
    result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, XPU)
        << "local XPU VRAM<->VRAM should route to XpuTransport (gpu_to_gpu)";

    // The same VRAM<->VRAM pair on another segment is not process-local, so
    // XPU must not be offered and the engine stages through host DRAM.
    ctx.local_segment = false;
    result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, UNSPEC)
        << "remote XPU VRAM<->VRAM must not be directly routable (forces "
           "staging)";
}

// Regression: XPU is a process-local executor, so it must never be selected
// for a remote (cross-machine) hop -- the same invariant TPU has. Without XPU
// in the selector's same-machine guard, an XPU-tagged buffer on a remote
// segment would be picked via gpu_to_dram and only fail later at execution
// time.
TEST(TransportSelectorTest, XpuIsNotRoutableAcrossMachines) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[XPU] = std::make_shared<FakeTransport>(XPU);
    auto* xpu = static_cast<FakeTransport*>(transports[XPU].get());
    xpu->setGpuToDram(true);
    xpu->setDramToGpu(true);

    std::vector<TransportType> buffer_transports = {XPU};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;  // remote hop
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "XPU must never carry a remote hop; it is process-local only";
    ctx.same_machine = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "a different segment on the same host is not process-local";
}

// A same-host peer's XPU buffer that the engine has mapped in over Level Zero
// IPC (xpu_ipc) is reachable by XpuTransport like a local address, so the
// gpu_to_gpu / gpu_to_dram routes open up for that segment. The mapping is
// only ever established for same-machine peers; a stray xpu_ipc flag on a
// cross-machine hop must still not select XPU.
TEST(TransportSelectorTest, XpuIpcMappedPeerIsRoutable) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[XPU] = std::make_shared<FakeTransport>(XPU);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    auto* xpu = static_cast<FakeTransport*>(transports[XPU].get());
    xpu->setGpuToDram(true);
    xpu->setDramToGpu(true);
    xpu->setGpuToGpu(true);
    auto* tcp = static_cast<FakeTransport*>(transports[TCP].get());
    tcp->setGpuToDram(true);
    tcp->setDramToGpu(true);
    tcp->setGpuToGpu(true);

    // Registration order puts XPU ahead of the network transports.
    std::vector<TransportType> buffer_transports = {XPU, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = false;
    ctx.xpu_ipc = true;
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_XPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, XPU)
        << "mapped peer VRAM<->VRAM should take the XPU IPC route";
    ctx.local_memory_type = MTYPE_CPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, XPU)
        << "host -> mapped peer VRAM should take the XPU IPC route";

    // Without the mapping the same request falls to the network transport.
    ctx.xpu_ipc = false;
    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);

    // The flag never overrides machine locality.
    ctx.xpu_ipc = true;
    ctx.same_machine = false;
    EXPECT_EQ(selector.select(ctx, transports).transport, TCP)
        << "xpu_ipc must not make XPU routable across machines";
}

// XPU IPC alongside host staging: XPU copies the original buffers, while the
// network transports behind it are judged on host stage buffers. With no
// staging route, XPU is the only transport that may see the device memory,
// even if a policy names others.
TEST(TransportSelectorTest, XpuIpcKeepsNetworkFallbackStaged) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[XPU] = std::make_shared<FakeTransport>(XPU);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    auto* xpu = static_cast<FakeTransport*>(transports[XPU].get());
    xpu->setGpuToDram(true);
    xpu->setDramToGpu(true);
    xpu->setGpuToGpu(true);
    auto* tcp = static_cast<FakeTransport*>(transports[TCP].get());
    tcp->setDramToDram(true);
    tcp->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {XPU, TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = false;
    ctx.xpu_ipc = true;
    ctx.host_staging = true;
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_XPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports, 0).transport, XPU)
        << "the IPC route is not subject to host staging";
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, TCP)
        << "the staged network transport stays available for failover";

    // A host-staged network leg needs dram_to_dram, not gpu_to_gpu.
    tcp->setDramToDram(false);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
    tcp->setDramToDram(true);

    // Without a staging route only XPU qualifies, even though TCP claims
    // gpu_to_gpu for the original memory.
    ctx.host_staging = false;
    ctx.xpu_ipc_only = true;
    EXPECT_EQ(selector.select(ctx, transports, 0).transport, XPU);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
}

TEST(TransportSelectorTest, MluIpcKeepsNetworkFallbackStaged) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[MLU] = std::make_shared<FakeTransport>(MLU);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[MLU].get())->setGpuToGpu(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> candidates{MLU, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = false;
    ctx.mlu_ipc = true;
    ctx.host_staging = true;
    ctx.local_memory_type = MTYPE_MLU;
    ctx.remote_memory_type = MTYPE_MLU;
    ctx.buffer_transports = &candidates;
    EXPECT_EQ(selector.select(ctx, transports, 0).transport, MLU);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, TCP);

    ctx.mlu_ipc = false;
    EXPECT_EQ(selector.select(ctx, transports, 0).transport, TCP);
    ctx.mlu_ipc = true;
    ctx.same_machine = false;
    EXPECT_EQ(selector.select(ctx, transports, 0).transport, TCP);

    ctx.same_machine = true;
    ctx.host_staging = false;
    ctx.mlu_ipc_only = true;
    EXPECT_EQ(selector.select(ctx, transports, 0).transport, MLU);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
}

// Regression: a SelectionPolicy memory pattern of "xpu" must match XPU VRAM
// (MTYPE_XPU). matchesMemoryPattern maps MTYPE_XPU -> "xpu"; without that arm
// XPU fell through to "unknown" and no xpu-scoped policy could ever match.
TEST(TransportSelectorTest, XpuMemoryPatternMatchesPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"xpu_stage","segment_type":"memory","local_memory":"xpu","transports":["xpu"]}]})")
            .ok());
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[XPU] = std::make_shared<FakeTransport>(XPU);
    static_cast<FakeTransport*>(transports[XPU].get())->setGpuToDram(true);

    std::vector<TransportType> buffer_transports = {XPU};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;  // XPU stage is same-machine only
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_XPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, XPU)
        << "an 'xpu' local_memory policy must match MTYPE_XPU buffers";
}

TEST(TransportSelectorTest, XpuStagingUsesHostCapsWithoutBypassingPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(conf->load(R"({"policy":[{"name":"xpu_network",
        "segment_type":"memory","local_memory":"xpu",
        "transports":["hp_tcp","rdma"]}]})")
                    .ok());
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {HP_TCP, RDMA, TCP}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        static_cast<FakeTransport*>(transports[type].get())
            ->setDramToDram(true);
    }
    SelectionContext ctx{};
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = ctx.remote_memory_type = MTYPE_XPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
    ctx.host_staging = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, HP_TCP);
    EXPECT_EQ(selector.select(ctx, transports, 0, RDMA).transport, RDMA);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, UNSPEC);
    EXPECT_EQ(selector.select(ctx, transports, 0, XPU).transport, UNSPEC);
    ctx.local_memory_type = MTYPE_CPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "staging must not bypass the original memory policy";
}

TEST(TransportTypeTest, MluWireValueMatchesCApiAndRoundTrips) {
    EXPECT_EQ(static_cast<int>(MLU), 17);
    EXPECT_EQ(TRANSPORT_MLU, static_cast<int>(MLU));
    EXPECT_EQ(c_to_transport_hint(TRANSPORT_MLU), MLU);
    EXPECT_STREQ(transportTypeName(MLU), "mlu");
    EXPECT_EQ(parseTransportType("mlu"), MLU);
}

TEST(TransportSelectorTest, MluStagingRoutesDeviceToHostViaGpuToDram) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[MLU] = std::make_shared<FakeTransport>(MLU);
    auto* mlu = static_cast<FakeTransport*>(transports[MLU].get());
    mlu->setGpuToDram(true);
    mlu->setDramToGpu(true);

    std::vector<TransportType> buffer_transports = {MLU};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;
    ctx.local_memory_type = MTYPE_MLU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, MLU)
        << "MLU VRAM->host stage should route to MluTransport (gpu_to_dram)";

    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_MLU;
    result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, MLU)
        << "host->MLU VRAM stage should route to MluTransport (dram_to_gpu)";

    ctx.local_memory_type = MTYPE_MLU;
    ctx.remote_memory_type = MTYPE_MLU;
    result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, UNSPEC)
        << "MLU VRAM<->VRAM must not be directly routable (forces staging)";
}

TEST(TransportSelectorTest, MluIsNotRoutableToPeerSegments) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[MLU] = std::make_shared<FakeTransport>(MLU);
    auto* mlu = static_cast<FakeTransport*>(transports[MLU].get());
    mlu->setGpuToDram(true);
    mlu->setDramToGpu(true);

    std::vector<TransportType> buffer_transports = {MLU};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;  // remote hop
    ctx.local_memory_type = MTYPE_MLU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "MLU must never carry a remote hop; it is local-stage-only";
    ctx.same_machine = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "a different segment on the same host is not process-local";
    ctx.xpu_ipc = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "XPU IPC must not make MLU routable to a peer segment";
}

TEST(TransportSelectorTest, MluMemoryPatternMatchesPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"mlu_stage","segment_type":"memory","local_memory":"mlu","transports":["mlu"]}]})")
            .ok());
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[MLU] = std::make_shared<FakeTransport>(MLU);
    static_cast<FakeTransport*>(transports[MLU].get())->setGpuToDram(true);

    std::vector<TransportType> buffer_transports = {MLU};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_segment = true;  // MLU copies use process-local addresses.
    ctx.local_memory_type = MTYPE_MLU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, MLU)
        << "an 'mlu' local_memory policy must match MTYPE_MLU buffers";
}

TEST(TransportSelectorTest, MluStagingUsesHostCapsWithoutBypassingPolicy) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(conf->load(R"({"policy":[{"name":"mlu_network",
        "segment_type":"memory","local_memory":"mlu",
        "transports":["hp_tcp","rdma"]}]})")
                    .ok());
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {HP_TCP, RDMA, TCP}) {
        transports[type] = std::make_shared<FakeTransport>(type);
        static_cast<FakeTransport*>(transports[type].get())
            ->setDramToDram(true);
    }
    SelectionContext ctx{};
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = ctx.remote_memory_type = MTYPE_MLU;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
    ctx.host_staging = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, HP_TCP);
    EXPECT_EQ(selector.select(ctx, transports, 0, RDMA).transport, RDMA);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, UNSPEC);
    EXPECT_EQ(selector.select(ctx, transports, 0, MLU).transport, UNSPEC);
    ctx.local_memory_type = MTYPE_CPU;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC)
        << "staging must not bypass the original memory policy";
}

TEST(TransportSelectorTest, LocalMluStagingRequiresBothCopyDirections) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    auto mlu = std::make_shared<FakeTransport>(MLU);
    auto tcp = std::make_shared<FakeTransport>(TCP);
    transports[MLU] = mlu;
    transports[TCP] = tcp;
    tcp->setGpuToGpu(true);
    tcp->setDramToDram(true);
    mlu->setGpuToDram(true);
    std::vector<TransportType> candidates{TCP, MLU};
    SelectionContext ctx{};
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = ctx.local_segment = true;
    ctx.local_memory_type = ctx.remote_memory_type = MTYPE_MLU;
    ctx.buffer_transports = &candidates;
    ctx.local_mlu_staging = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
    mlu->setDramToGpu(true);
    EXPECT_EQ(selector.select(ctx, transports).transport, MLU);
    EXPECT_EQ(selector.select(ctx, transports, 0, MLU).transport, MLU);
    EXPECT_EQ(selector.select(ctx, transports, 0, TCP).transport, UNSPEC);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, UNSPEC);
    ctx.local_segment = false;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
}

TEST(TransportSelectorTest, FileSegmentDramToFile) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[GDS] = std::make_shared<FakeTransport>(GDS);
    auto* gds = static_cast<FakeTransport*>(transports[GDS].get());
    gds->setDramToFile(true);

    SelectionContext ctx;
    ctx.segment_type = SegmentType::File;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.buffer_transports = nullptr;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, GDS)
        << "GDS should be available for File segment with CPU memory";
}

TEST(TransportSelectorTest, FileSegmentGpuToFile) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[GDS] = std::make_shared<FakeTransport>(GDS);
    auto* gds = static_cast<FakeTransport*>(transports[GDS].get());
    gds->setGpuToFile(true);

    SelectionContext ctx;
    ctx.segment_type = SegmentType::File;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = nullptr;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, GDS)
        << "GDS should be available for File segment with CUDA memory";
}

// ---------------------------------------------------------------------------
// Test priority_offset for fallback
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, PriorityOffsetFallback) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);

    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setDramToDram(true);
    auto* tcp = static_cast<FakeTransport*>(transports[TCP].get());
    tcp->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    // priority_offset=0: first transport
    auto result = selector.select(ctx, transports, 0);
    EXPECT_EQ(result.transport, RDMA);

    // priority_offset=1: second transport (fallback)
    result = selector.select(ctx, transports, 1);
    EXPECT_EQ(result.transport, TCP);

    // priority_offset=2: no more transports
    result = selector.select(ctx, transports, 2);
    EXPECT_EQ(result.transport, UNSPEC);
}

// ---------------------------------------------------------------------------
// Test device mask handling
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, DeviceMaskDefaultAll) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.buffer_transports = nullptr;

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.device_mask, ~0ULL)
        << "Default device mask should be all devices";
}

// ---------------------------------------------------------------------------
// Test NVLINK and SHM same-machine constraint (via select)
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, NvLinkRequiresSameMachine) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[NVLINK] = std::make_shared<FakeTransport>(NVLINK);
    auto* nvlink = static_cast<FakeTransport*>(transports[NVLINK].get());
    nvlink->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {NVLINK};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;  // Remote
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    // NVLINK should not be available for remote transfers
    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, UNSPEC)
        << "NVLINK should not be available for remote transfers";
}

TEST(TransportSelectorTest, NvLinkAvailableSameMachine) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[NVLINK] = std::make_shared<FakeTransport>(NVLINK);
    auto* nvlink = static_cast<FakeTransport*>(transports[NVLINK].get());
    nvlink->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {NVLINK};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, NVLINK)
        << "NVLINK should be available for same-machine transfers";
}

TEST(TransportSelectorTest, NvLinkRequiresPeerExportAcrossProcesses) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"prefer_nvlink","segment_type":"memory","transports":["nvlink","rdma"]}]})")
            .ok());
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[NVLINK] = std::make_shared<FakeTransport>(NVLINK);
    static_cast<FakeTransport*>(transports[NVLINK].get())->setGpuToDram(true);
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[RDMA].get())->setGpuToDram(true);

    std::vector<TransportType> buffer_transports = {NVLINK, RDMA};
    SelectionContext ctx{};
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;
    ctx.nvlink_peer_ready = false;

    // Cross-process peer buffer without NVLink export must skip NVLINK.
    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
    // Same-process local segment bypasses relocation and keeps NVLINK.
    ctx.local_segment = true;
    EXPECT_EQ(selector.select(ctx, transports).transport, NVLINK);
}

TEST(TransportSelectorTest, HylinkAvailableSameMachine) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[HYLINK] = std::make_shared<FakeTransport>(HYLINK);
    auto* hylink = static_cast<FakeTransport*>(transports[HYLINK].get());
    hylink->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {HYLINK};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, HYLINK)
        << "HYLINK should carry same-machine DCU traffic over HIP IPC";
}

TEST(TransportSelectorTest, HylinkAvailableCrossMachine) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[HYLINK] = std::make_shared<FakeTransport>(HYLINK);
    auto* hylink = static_cast<FakeTransport*>(transports[HYLINK].get());
    hylink->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {HYLINK};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CUDA;
    ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, HYLINK)
        << "HYLINK should stay selectable across machines for DTK fabric";
}

// ---------------------------------------------------------------------------
// Test ROCm memory type
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, RocmMemoryTypeSupported) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    auto* rdma = static_cast<FakeTransport*>(transports[RDMA].get());
    rdma->setGpuToGpu(true);

    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = true;
    ctx.local_memory_type = MTYPE_ROCM;
    ctx.remote_memory_type = MTYPE_ROCM;
    ctx.buffer_transports = &buffer_transports;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA)
        << "RDMA should be available for ROCm-to-ROCm";
}

// ---------------------------------------------------------------------------
// Test with configuration (policy-based selection)
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, ConfigBasedPolicySelection) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(
        conf->load(
                R"({"policy":[{"name":"hp_tcp_memory","segment_type":"memory","transports":["hp_tcp"]}]})")
            .ok());
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[HP_TCP] = std::make_shared<FakeTransport>(HP_TCP);
    static_cast<FakeTransport*>(transports[HP_TCP].get())->setDramToDram(true);

    const std::vector<TransportType> buffer_transports = {HP_TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(selector.select(ctx, transports).transport, HP_TCP);
}

TEST(TransportSelectorTest, MnnvlPreferenceRequiresExportedPeerBuffer) {
    auto conf = std::make_shared<Config>();
    ASSERT_TRUE(conf->load(R"({"policy":[{"name":"peer","segment_type":"memory",
        "transports":["mnnvl","rdma"]}]})")
                    .ok());
    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    for (auto type : {MNNVL, RDMA}) {
        auto backend = std::make_shared<FakeTransport>(type);
        backend->setGpuToGpu(true);
        transports[type] = backend;
    }
    std::vector<TransportType> registered = {RDMA};
    SelectionContext ctx{};
    ctx.segment_type = SegmentType::Memory;
    ctx.local_memory_type = ctx.remote_memory_type = MTYPE_CUDA;
    ctx.buffer_transports = &registered;

    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
    EXPECT_EQ(selector.select(ctx, transports, 0, MNNVL).transport, UNSPEC);
    ctx.rdma_device_direct = false;
    EXPECT_EQ(selector.select(ctx, transports).transport, UNSPEC);
    ctx.rdma_device_direct = true;
    ctx.same_machine = true;  // A peer process still needs an exported handle.
    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
    ctx.local_segment = true;  // A process-local copy does not import a handle.
    EXPECT_EQ(selector.select(ctx, transports).transport, MNNVL);

    ctx.local_segment = ctx.same_machine = false;
    registered.push_back(MNNVL);
    EXPECT_EQ(selector.select(ctx, transports).transport, MNNVL);
    EXPECT_EQ(selector.select(ctx, transports, 1).transport, RDMA);
}

TEST(TransportSelectorTest, PolicyCanPreferUb) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "ub-preferred";
    policy["segment_type"] = "memory";
    policy["transports"] = {"ub", "rdma"};
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[UB] = std::make_shared<FakeTransport>(UB);
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[UB].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA, UB};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.buffer_transports = &buffer_transports;
    ctx.policy_name = "ub-preferred";

    EXPECT_EQ(selector.select(ctx, transports).transport, UB);
}

TEST(TransportSelectorTest, PolicyFallsBackWhenUbIsIncapable) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "ub-with-rdma-fallback";
    policy["segment_type"] = "memory";
    policy["transports"] = {"ub", "rdma"};
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[UB] = std::make_shared<FakeTransport>(UB);
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    // UB is installed but deliberately lacks dram_to_dram capability.
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {UB, RDMA};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.buffer_transports = &buffer_transports;
    ctx.policy_name = "ub-with-rdma-fallback";

    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
}

// ---------------------------------------------------------------------------
// hint: per-request transport_hint hook on select()
// ---------------------------------------------------------------------------

TEST(TransportSelectorTest, FailoverFromHintAdvancesByIndex) {
    // Policy order [TCP, RDMA], hint=RDMA. Hint is prepended; failover by
    // bumping transport_index walks past the hint into the rest of raw
    // (with RDMA de-duped), so index=1 returns TCP — never returns RDMA
    // again.
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {TCP, RDMA};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/0, /*hint=*/RDMA).transport,
        RDMA);
    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/1, /*hint=*/RDMA).transport,
        TCP);
    // Past the end -> UNSPEC.
    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/2, /*hint=*/RDMA).transport,
        UNSPEC);
}

TEST(TransportSelectorTest, HintIsPrependedToCandidateList) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);

    // Default-policy memory path uses buffer_transports order = [RDMA, TCP].
    // hint=TCP must put TCP first, RDMA second.
    std::vector<TransportType> buffer_transports = {RDMA, TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto r0 = selector.select(ctx, transports, /*index=*/0, /*hint=*/TCP);
    EXPECT_EQ(r0.transport, TCP);
    auto r1 = selector.select(ctx, transports, /*index=*/1, /*hint=*/TCP);
    EXPECT_EQ(r1.transport, RDMA);
}

TEST(TransportSelectorTest, UbHintIsPrependedAndThenFallsBackByIndex) {
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[UB] = std::make_shared<FakeTransport>(UB);
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[UB].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA, UB};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/0, /*hint=*/UB).transport,
        UB);
    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/1, /*hint=*/UB).transport,
        RDMA);
    EXPECT_EQ(
        selector.select(ctx, transports, /*index=*/2, /*hint=*/UB).transport,
        UNSPEC);
}

TEST(TransportSelectorTest, HintNotInMatchingPolicyReturnsUnspec) {
    // Selector mode: the matching policy's transports list is the
    // authorization whitelist. A hint that is not in it produces UNSPEC
    // (downstream the engine turns this into task = FAILED).
    auto conf = std::make_shared<Config>();
    TransportSelector selector(conf);

    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);

    // Buffer is only registered with TCP. hint=RDMA must fail even though
    // RDMA is installed and capable.
    std::vector<TransportType> buffer_transports = {TCP};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    auto r = selector.select(ctx, transports, /*index=*/0, /*hint=*/RDMA);
    EXPECT_EQ(r.transport, UNSPEC);
}

// RFC #2519 / #2568 step 1: a policy's link-layer QoS (service_level /
// traffic_class / qp_pool) is parsed from JSON and carried out via
// SelectionResult. (Step 1 only plumbs the values; applying them at QP setup
// is the per-class QP pool follow-up.)
TEST(TransportSelectorTest, PolicyLinkLayerQoSIsParsedAndCarried) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "kv-critical";
    policy["segment_type"] = "memory";
    policy["transports"] = {"rdma"};
    policy["service_level"] = 3;
    policy["traffic_class"] = 96;
    policy["qp_pool"] = "kv";
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;
    ctx.policy_name = "kv-critical";

    auto r = selector.select(ctx, transports, /*index=*/0);
    ASSERT_TRUE(r.service_level.has_value());
    EXPECT_EQ(r.service_level.value(), 3);
    ASSERT_TRUE(r.traffic_class.has_value());
    EXPECT_EQ(r.traffic_class.value(), 96);
    ASSERT_TRUE(r.qp_pool.has_value());
    EXPECT_EQ(r.qp_pool.value(), "kv");
}

// Out-of-range SL/TC are ignored (left as nullopt) so a bad config never
// changes selection behavior.
TEST(TransportSelectorTest, PolicyLinkLayerQoSOutOfRangeIgnored) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "bad-qos";
    policy["segment_type"] = "memory";
    policy["transports"] = {"rdma"};
    policy["service_level"] = 99;    // > 15, invalid
    policy["traffic_class"] = 9999;  // > 255, invalid
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);

    std::vector<TransportType> buffer_transports = {RDMA};
    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;
    ctx.policy_name = "bad-qos";

    auto r = selector.select(ctx, transports, /*index=*/0);
    EXPECT_FALSE(r.service_level.has_value());
    EXPECT_FALSE(r.traffic_class.has_value());
}

// An empty-string or non-string qp_pool is treated as unset (nullopt), so a
// blank / mistyped config value never looks like an explicit pool.
TEST(TransportSelectorTest, PolicyQpPoolEmptyOrNonStringIsUnset) {
    auto conf = std::make_shared<Config>();
    json empty_pool;
    empty_pool["name"] = "empty-pool";
    empty_pool["segment_type"] = "memory";
    empty_pool["transports"] = {"rdma"};
    empty_pool["qp_pool"] = "";  // empty -> unset
    json bad_pool;
    bad_pool["name"] = "bad-pool";
    bad_pool["segment_type"] = "memory";
    bad_pool["transports"] = {"rdma"};
    bad_pool["qp_pool"] = 42;  // non-string -> ignored
    conf->set("policy", json::array({empty_pool, bad_pool}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.buffer_transports = &buffer_transports;

    ctx.policy_name = "empty-pool";
    EXPECT_FALSE(
        selector.select(ctx, transports, /*index=*/0).qp_pool.has_value());
    ctx.policy_name = "bad-pool";
    EXPECT_FALSE(
        selector.select(ctx, transports, /*index=*/0).qp_pool.has_value());
}

// Intent-specific policies bind Request::intent_type to transport and
// link-layer QoS selection. Policies are first-match, so the specific entry is
// deliberately placed before the catch-all fallback.
TEST(TransportSelectorTest, IntentSpecificPolicyIsSelected) {
    auto conf = std::make_shared<Config>();
    json foreground;
    foreground["name"] = "foreground";
    foreground["segment_type"] = "memory";
    foreground["intent_type"] = "foreground_get";
    foreground["transports"] = {"rdma"};
    foreground["service_level"] = 3;
    foreground["traffic_class"] = 96;
    foreground["qp_pool"] = "foreground";
    json fallback;
    fallback["name"] = "fallback";
    fallback["segment_type"] = "memory";
    fallback["transports"] = {"tcp"};
    conf->set("policy", json::array({foreground, fallback}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {RDMA, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_HIGH;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::FOREGROUND_GET;

    auto result = selector.select(ctx, transports);
    EXPECT_EQ(result.transport, RDMA);
    EXPECT_EQ(result.service_level, 3);
    EXPECT_EQ(result.traffic_class, 96);
    EXPECT_EQ(result.qp_pool, "foreground");
}

TEST(TransportSelectorTest, IntentMismatchFallsThroughToCatchAll) {
    auto conf = std::make_shared<Config>();
    json foreground;
    foreground["name"] = "foreground";
    foreground["segment_type"] = "memory";
    foreground["intent_type"] = "foreground_get";
    foreground["transports"] = {"rdma"};
    json fallback;
    fallback["name"] = "fallback";
    fallback["segment_type"] = "memory";
    fallback["transports"] = {"tcp"};
    conf->set("policy", json::array({foreground, fallback}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {RDMA, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_LOW;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::CHECKPOINT;

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
}

TEST(TransportSelectorTest, PolicyWithoutIntentMatchesAnyIntent) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "legacy";
    policy["segment_type"] = "memory";
    policy["transports"] = {"rdma"};
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {RDMA};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_LOW;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::CHECKPOINT;

    EXPECT_EQ(selector.select(ctx, transports).transport, RDMA);
}

TEST(TransportSelectorTest, NumericIntentValueIsAccepted) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "checkpoint";
    policy["segment_type"] = "memory";
    policy["intent_type"] = static_cast<int>(IntentType::CHECKPOINT);
    policy["transports"] = {"tcp"};
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_LOW;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::CHECKPOINT;

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
}

TEST(TransportSelectorTest, InvalidIntentPolicyIsSkipped) {
    auto conf = std::make_shared<Config>();
    json bad_name;
    bad_name["name"] = "bad-name";
    bad_name["segment_type"] = "memory";
    bad_name["intent_type"] = "not_an_intent";
    bad_name["transports"] = {"rdma"};
    json bad_number;
    bad_number["name"] = "bad-number";
    bad_number["segment_type"] = "memory";
    bad_number["intent_type"] = 999;
    bad_number["transports"] = {"rdma"};
    json bad_type;
    bad_type["name"] = "bad-type";
    bad_type["segment_type"] = "memory";
    bad_type["intent_type"] = true;
    bad_type["transports"] = {"rdma"};
    json bad_unsigned;
    bad_unsigned["name"] = "bad-unsigned";
    bad_unsigned["segment_type"] = "memory";
    bad_unsigned["intent_type"] = std::numeric_limits<uint64_t>::max();
    bad_unsigned["transports"] = {"rdma"};
    json fallback;
    fallback["name"] = "fallback";
    fallback["segment_type"] = "memory";
    fallback["transports"] = {"tcp"};
    conf->set("policy", json::array({bad_name, bad_number, bad_type,
                                     bad_unsigned, fallback}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[RDMA] = std::make_shared<FakeTransport>(RDMA);
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[RDMA].get())->setDramToDram(true);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {RDMA, TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_HIGH;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::FOREGROUND_GET;

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
}

TEST(TransportSelectorTest, ExplicitPolicyNameOverridesIntentFilter) {
    auto conf = std::make_shared<Config>();
    json policy;
    policy["name"] = "operator-override";
    policy["segment_type"] = "memory";
    policy["intent_type"] = "checkpoint";
    policy["transports"] = {"tcp"};
    conf->set("policy", json::array({policy}));

    TransportSelector selector(conf);
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);
    std::vector<TransportType> buffer_transports = {TCP};

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_HIGH;
    ctx.buffer_transports = &buffer_transports;
    ctx.intent_type = IntentType::FOREGROUND_GET;
    ctx.policy_name = "operator-override";

    EXPECT_EQ(selector.select(ctx, transports).transport, TCP);
}

// ---------------------------------------------------------------------------
// Device mask resolution (names -> mask, once, at setTopology)
// ---------------------------------------------------------------------------

std::shared_ptr<Config> configWithDeviceList(
    const std::vector<std::string>& devices) {
    json policy;
    policy["name"] = "device_pinned";
    policy["segment_type"] = "memory";
    policy["transports"] = {"tcp"};
    policy["devices"] = devices;

    auto conf = std::make_shared<Config>();
    conf->set("policy", json::array({policy}));
    return conf;
}

std::shared_ptr<Topology> topologyWithNics(size_t count) {
    auto topology = std::make_shared<Topology>();
    for (size_t i = 0; i < count; ++i) {
        Topology::NicEntry nic;
        nic.name = "mlx5_" + std::to_string(i);
        nic.type = Topology::NIC_RDMA;
        topology->nic_list_.push_back(nic);
    }
    return topology;
}

uint64_t selectDeviceMask(TransportSelector& selector) {
    std::array<std::shared_ptr<Transport>, kSupportedTransportTypes>
        transports{};
    transports[TCP] = std::make_shared<FakeTransport>(TCP);
    static_cast<FakeTransport*>(transports[TCP].get())->setDramToDram(true);

    SelectionContext ctx;
    ctx.segment_type = SegmentType::Memory;
    ctx.same_machine = false;
    ctx.local_memory_type = MTYPE_CPU;
    ctx.remote_memory_type = MTYPE_CPU;
    ctx.transfer_size = 4096;
    ctx.priority_level = PRIO_HIGH;
    ctx.buffer_transports = nullptr;
    return selector.select(ctx, transports).device_mask;
}

TEST(TransportSelectorTest, DeviceMaskResolvesNamedNics) {
    TransportSelector selector(configWithDeviceList({"mlx5_1", "mlx5_3"}));
    selector.setTopology(topologyWithNics(4));

    EXPECT_EQ(selectDeviceMask(selector), (1ULL << 1) | (1ULL << 3));
}

// The mask is resolved at setTopology, so it must be stable no matter how many
// times select() runs -- this is the regression guard for resolving (and
// re-logging) per request.
TEST(TransportSelectorTest, DeviceMaskIsStableAcrossSelects) {
    TransportSelector selector(configWithDeviceList({"mlx5_0"}));
    selector.setTopology(topologyWithNics(4));

    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 0);
    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 0);
    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 0);
}

// A replaced topology must re-resolve; a stale mask would name the wrong NICs.
TEST(TransportSelectorTest, DeviceMaskReresolvesOnNewTopology) {
    TransportSelector selector(configWithDeviceList({"mlx5_2"}));

    selector.setTopology(topologyWithNics(4));
    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 2);

    // Same name, fewer NICs: mlx5_2 no longer exists, so the filter empties
    // and falls open rather than pinning a NIC id that is now someone else's.
    selector.setTopology(topologyWithNics(2));
    EXPECT_EQ(selectDeviceMask(selector), ~0ULL);
}

// Fail-open is deliberate: a typo must not stop transfers. The behavior is
// pinned here so it stays a decision rather than drifting into a hard failure.
TEST(TransportSelectorTest, DeviceMaskFailsOpenWhenNothingResolves) {
    TransportSelector selector(configWithDeviceList({"nope_0", "nope_1"}));
    selector.setTopology(topologyWithNics(4));

    EXPECT_EQ(selectDeviceMask(selector), ~0ULL);
}

// Partially unresolved: the names that do resolve still restrict the mask.
TEST(TransportSelectorTest, DeviceMaskKeepsResolvedNamesOnPartialFailure) {
    TransportSelector selector(configWithDeviceList({"mlx5_1", "nope"}));
    selector.setTopology(topologyWithNics(4));

    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 1);
}

// device_mask is 64 bits wide, so a NIC at index >= 64 cannot be named. It is
// dropped from the mask, not silently promoted to "all devices".
TEST(TransportSelectorTest, DeviceMaskDropsNicsPastMaskWidth) {
    TransportSelector selector(configWithDeviceList({"mlx5_0", "mlx5_64"}));
    selector.setTopology(topologyWithNics(66));

    EXPECT_EQ(selectDeviceMask(selector), 1ULL << 0);
}

// No topology bound: nothing to resolve names against, so the policy cannot
// restrict anything and must not restrict everything either.
TEST(TransportSelectorTest, DeviceMaskAllowsAllWithoutTopology) {
    TransportSelector selector(configWithDeviceList({"mlx5_0"}));

    EXPECT_EQ(selectDeviceMask(selector), ~0ULL);
}

TEST(TransportSelectorTest, HasSizeConstraintReflectsPolicyConfig) {
    auto default_conf = std::make_shared<Config>();
    TransportSelector default_selector(default_conf);
    EXPECT_FALSE(default_selector.hasSizeConstraint());

    auto unconstrained_conf = std::make_shared<Config>();
    unconstrained_conf->set("policy",
                            json::array({{{"name", "mem"},
                                          {"segment_type", "memory"},
                                          {"transports", {"rdma", "tcp"}}}}));
    TransportSelector unconstrained_selector(unconstrained_conf);
    EXPECT_FALSE(unconstrained_selector.hasSizeConstraint());

    auto min_conf = std::make_shared<Config>();
    min_conf->set("policy", json::array({{{"name", "large"},
                                          {"segment_type", "memory"},
                                          {"min_size", 4096},
                                          {"transports", {"rdma"}}}}));
    TransportSelector min_selector(min_conf);
    EXPECT_TRUE(min_selector.hasSizeConstraint());

    auto max_conf = std::make_shared<Config>();
    max_conf->set("policy", json::array({{{"name", "small"},
                                          {"segment_type", "memory"},
                                          {"max_size", 256},
                                          {"transports", {"tcp"}}}}));
    TransportSelector max_selector(max_conf);
    EXPECT_TRUE(max_selector.hasSizeConstraint());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
