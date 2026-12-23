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

#include "numa_first_touch.h"
#include "tent_backend.h"
#include "tent/common/config.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"

#include <algorithm>
#include <cstdlib>
#include <gtest/gtest.h>
#include <numa.h>
#include <optional>
#include <vector>

namespace mooncake {

class TransferEngineImplTestPeer {
   public:
    static void install(tent::TransferEngine& engine, tent::TransportType type,
                        std::shared_ptr<tent::Transport> transport) {
        engine.impl_->swapTransportForTest(type, std::move(transport));
    }
    static std::vector<tent::BufferDesc> localBuffers(
        const tent::TransferEngine& engine) {
        const auto local = engine.impl_->metadata_->segmentManager().getLocal();
        return std::get<tent::MemorySegmentDesc>(local->detail).buffers;
    }
};

namespace tent {

std::shared_ptr<Config> loadConfig();

class TENTBenchRunnerTestPeer {
   public:
    static std::unique_ptr<TENTBenchRunner> make(
        std::unique_ptr<TransferEngine> engine) {
        return std::unique_ptr<TENTBenchRunner>(
            new TENTBenchRunner(std::move(engine)));
    }
    static int allocateBuffers(TENTBenchRunner& runner) {
        return runner.allocateBuffers();
    }
};

namespace {

class RecordingTransport : public Transport {
   public:
    explicit RecordingTransport(TransportType type) : type_(type) {}
    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        desc.transports.push_back(type_);
        return Status::OK();
    }
    Status removeMemoryBuffer(BufferDesc& desc) override {
        desc.transports.erase(
            std::remove(desc.transports.begin(), desc.transports.end(), type_),
            desc.transports.end());
        return Status::OK();
    }

   private:
    TransportType type_;
};

class TENTConfigTest : public testing::Test {
   protected:
    void SetUp() override {
        if (const char* env = std::getenv("MC_TENT_CONF")) saved_env_ = env;
        unsetenv("MC_TENT_CONF");
        if (const char* tcp = std::getenv("MC_FORCE_TCP")) saved_tcp_ = tcp;
        unsetenv("MC_FORCE_TCP");
        saved_transport_ = XferBenchConfig::xport_type;
        saved_segment_ = XferBenchConfig::seg_type;
        saved_mix_ = XferBenchConfig::seg_type_mix;
        saved_backend_ = XferBenchConfig::backend;
        saved_numa_ = XferBenchConfig::local_numa_id;
        saved_buffer_size_ = XferBenchConfig::total_buffer_size;
        XferBenchConfig::seg_type_mix.clear();
        XferBenchConfig::seg_type = "DRAM";
        XferBenchConfig::backend = "tent";
        XferBenchConfig::local_numa_id = -1;
    }

    void TearDown() override {
        XferBenchConfig::xport_type = saved_transport_;
        XferBenchConfig::seg_type = saved_segment_;
        XferBenchConfig::seg_type_mix = saved_mix_;
        XferBenchConfig::backend = saved_backend_;
        XferBenchConfig::local_numa_id = saved_numa_;
        XferBenchConfig::total_buffer_size = saved_buffer_size_;
        if (saved_tcp_)
            setenv("MC_FORCE_TCP", saved_tcp_->c_str(), 1);
        else
            unsetenv("MC_FORCE_TCP");
        if (saved_env_)
            setenv("MC_TENT_CONF", saved_env_->c_str(), 1);
        else
            unsetenv("MC_TENT_CONF");
    }

    static auto withDefaults(const std::string& transport) {
        XferBenchConfig::xport_type = transport;
        auto config = loadConfig();
        EXPECT_TRUE(ConfigResolver().prepare(*config).ok());
        return config;
    }

    static int usableNumaNode() {
        if (numa_available() < 0 || !numa_all_nodes_ptr) return -1;
        for (int node = numa_max_node(); node >= 0; --node) {
            long long free_bytes = 0;
            if (numa_bitmask_isbitset(numa_all_nodes_ptr, node) &&
                numa_node_size64(node, &free_bytes) > 0)
                return node;
        }
        return -1;
    }

    static std::unique_ptr<TransferEngine> makeEngine() {
        auto conf = std::make_shared<Config>();
        conf->set("metadata_type", "p2p");
        conf->set("rpc_server_hostname", "127.0.0.1");
        conf->set("rpc_server_port", 0);
        conf->set("log_level", "warning");
        for (int type = 1; type < kSupportedTransportTypes; ++type) {
            conf->set("transports/" +
                          std::string(transportTypeName(
                              static_cast<TransportType>(type))) +
                          "/enable",
                      false);
        }
        auto engine = std::make_unique<TransferEngine>(conf);
        TransferEngineImplTestPeer::install(
            *engine, RDMA, std::make_shared<RecordingTransport>(RDMA));
        TransferEngineImplTestPeer::install(
            *engine, MLU, std::make_shared<RecordingTransport>(MLU));
        return engine;
    }

    std::string saved_transport_, saved_segment_, saved_mix_, saved_backend_;
    std::optional<std::string> saved_tcp_;
    std::optional<std::string> saved_env_;
    int saved_numa_ = -1;
    size_t saved_buffer_size_ = 0;
};

TEST_F(TENTConfigTest, NetworkSelectionRetainsMluHostCopies) {
    for (const auto* transport : {"tcp", "hp_tcp"}) {
        SCOPED_TRACE(transport);
        XferBenchConfig::xport_type = transport;
        for (const auto* mix : {"", " DRAM, VRAM ", "dram,vRaM\r\n"}) {
            SCOPED_TRACE(mix);
            XferBenchConfig::seg_type = "VRAM";
            XferBenchConfig::seg_type_mix = mix;
            auto config = loadConfig();
            EXPECT_TRUE(config->get(
                std::string("transports/") + transport + "/enable", false));
            EXPECT_FALSE(config->get("transports/rdma/enable", true));
#ifdef USE_MLU
            EXPECT_TRUE(config->get("transports/mlu/enable", false));
#else
            EXPECT_FALSE(config->contains("transports/mlu/enable"));
#endif
        }
    }
}

TEST_F(TENTConfigTest, DramOnlyDoesNotEnableMluHostCopies) {
    XferBenchConfig::xport_type = "tcp";
    XferBenchConfig::seg_type = "DRAM";
    EXPECT_FALSE(loadConfig()->contains("transports/mlu/enable"));
    XferBenchConfig::seg_type = "VRAM";
    XferBenchConfig::seg_type_mix = "dram";
    EXPECT_FALSE(loadConfig()->contains("transports/mlu/enable"));
}

TEST_F(TENTConfigTest, AutomaticSelectionLeavesTransportsUnset) {
    XferBenchConfig::xport_type.clear();
    XferBenchConfig::seg_type = "VRAM";
    XferBenchConfig::seg_type_mix = "dram,vram";
    auto config = loadConfig();
    EXPECT_FALSE(config->contains("transports/mlu/enable"));
    EXPECT_FALSE(config->contains("transports/tcp/enable"));
    EXPECT_FALSE(config->contains("transports/hp_tcp/enable"));
    EXPECT_FALSE(config->contains("transports/barex/enable"));
}

TEST_F(TENTConfigTest, BarexIsAnExclusiveTransportChoice) {
    XferBenchConfig::xport_type = "barex";
    auto config = loadConfig();
    EXPECT_TRUE(config->get("transports/barex/enable", false));
    EXPECT_FALSE(config->get("transports/rdma/enable", true));
    EXPECT_FALSE(config->get("transports/tcp/enable", true));

    XferBenchConfig::xport_type = "rdma";
    EXPECT_FALSE(loadConfig()->get("transports/barex/enable", true));
}

TEST_F(TENTConfigTest, ExplicitTransportSelectionSurvivesSharedDefaults) {
    setenv("MC_TENT_CONF", R"({
        "transports": {
            "barex": {"enable": false, "nic": "dev_01"},
            "tcp": {"enable": true},
            "rdma": {"enable": true},
            "shm": {"enable": true}
        },
        "transports/hp_tcp": {"enable": true, "port": 42000}
    })",
           1);
    auto config = withDefaults("barex");
    EXPECT_TRUE(config->get("transports/barex/enable", false));
    EXPECT_EQ(config->get("transports/barex/nic", ""), "dev_01");
    EXPECT_EQ(config->get("transports/hp_tcp/port", 0), 42000);
    for (const auto* name : {"tcp", "rdma", "shm", "hp_tcp", "fabric"}) {
        SCOPED_TRACE(name);
        EXPECT_FALSE(
            config->get(std::string("transports/") + name + "/enable", true));
    }

    setenv("MC_FORCE_TCP", "1", 1);
    auto forced_config = withDefaults("barex");
    EXPECT_TRUE(forced_config->get("transports/tcp/enable", false));
    EXPECT_FALSE(forced_config->get("transports/barex/enable", true));
}

TEST_F(TENTConfigTest, OnlyExplicitSelectionOverridesSharedBarex) {
    setenv("MC_TENT_CONF", R"({
        "transports": {"barex": {"enable": true}, "rdma": {"enable": false}}
    })",
           1);
    auto automatic = withDefaults("");
    EXPECT_TRUE(automatic->get("transports/barex/enable", false));
    EXPECT_FALSE(automatic->get("transports/rdma/enable", true));

    auto explicit_rdma = withDefaults("rdma");
    EXPECT_FALSE(explicit_rdma->get("transports/barex/enable", true));
    EXPECT_TRUE(explicit_rdma->get("transports/rdma/enable", false));
}

TEST_F(TENTConfigTest, SharedConfigStillWinsWithoutBarex) {
    setenv("MC_TENT_CONF", R"({
        "transports": {"tcp": {"enable": false}, "rdma": {"enable": true}}
    })",
           1);
    auto config = withDefaults("tcp");
    EXPECT_FALSE(config->get("transports/tcp/enable", true));
    EXPECT_TRUE(config->get("transports/rdma/enable", false));
    EXPECT_FALSE(config->get("transports/barex/enable", true));
}

TEST_F(TENTConfigTest, NumaFlagDefaultsToAllNodes) {
    std::string value;
    ASSERT_TRUE(gflags::GetCommandLineOption("local_numa_id", &value));
    EXPECT_EQ(value, "-1");
    std::string error;
    EXPECT_TRUE(XferBenchConfig::validateLocalNuma(error)) << error;
    std::vector<int> nodes{7};
    ASSERT_TRUE(XferBenchConfig::resolveDramNumaNodes(nodes, error)) << error;
    ASSERT_FALSE(nodes.empty());
    EXPECT_TRUE(std::is_sorted(nodes.begin(), nodes.end()));
    if (numa_available() >= 0) {
        for (int node : nodes) {
            SCOPED_TRACE(node);
            EXPECT_TRUE(numa_bitmask_isbitset(numa_all_nodes_ptr, node));
            EXPECT_GT(numa_node_size64(node, nullptr), 0);
        }
    }
    // The default must not restrict classic or VRAM-only configurations.
    XferBenchConfig::backend = "classic";
    XferBenchConfig::seg_type = "VRAM";
    EXPECT_TRUE(XferBenchConfig::validateLocalNuma(error)) << error;
}

TEST_F(TENTConfigTest, ExplicitNumaSelectsExactlyOneBuffer) {
    const int node = usableNumaNode();
    if (node < 0) GTEST_SKIP() << "No usable NUMA node";
    XferBenchConfig::local_numa_id = node;
    std::string error;
    ASSERT_TRUE(XferBenchConfig::validateLocalNuma(error)) << error;
    std::vector<int> nodes;
    ASSERT_TRUE(XferBenchConfig::resolveDramNumaNodes(nodes, error)) << error;
    EXPECT_EQ(nodes, std::vector<int>{node});
}

TEST_F(TENTConfigTest, NumaSelectionRejectsInvalidIds) {
    std::string error;
    std::vector<int> nodes{7};
    for (int node : {-2, std::numeric_limits<int>::max()}) {
        SCOPED_TRACE(node);
        XferBenchConfig::local_numa_id = node;
        EXPECT_FALSE(XferBenchConfig::validateLocalNuma(error));
        EXPECT_FALSE(error.empty());
        EXPECT_FALSE(XferBenchConfig::resolveDramNumaNodes(nodes, error));
        EXPECT_TRUE(nodes.empty());
    }
}

TEST_F(TENTConfigTest, NumaSelectionRejectsClassicAndVramOnly) {
    XferBenchConfig::local_numa_id = 0;
    XferBenchConfig::backend = "classic";
    std::string error;
    EXPECT_FALSE(XferBenchConfig::validateLocalNuma(error));
    EXPECT_NE(error.find("--backend=tent"), std::string::npos);
    XferBenchConfig::backend = "tent";
    XferBenchConfig::seg_type = "VRAM";
    EXPECT_FALSE(XferBenchConfig::validateLocalNuma(error));
    EXPECT_NE(error.find("requires DRAM"), std::string::npos);
    XferBenchConfig::seg_type = "DRAM";
    XferBenchConfig::seg_type_mix = " VRAM ";
    EXPECT_FALSE(XferBenchConfig::validateLocalNuma(error));
    EXPECT_NE(error.find("requires DRAM"), std::string::npos);
}

TEST_F(TENTConfigTest, NumaSelectionSupportsMixedDramSegments) {
    const int node = usableNumaNode();
    if (node < 0) GTEST_SKIP() << "No usable NUMA node";
    XferBenchConfig::local_numa_id = node;
    XferBenchConfig::seg_type = "VRAM";
    XferBenchConfig::seg_type_mix = " VRAM, dRaM ";
    std::string error;
    EXPECT_TRUE(XferBenchConfig::validateLocalNuma(error)) << error;
    XferBenchConfig::seg_type = "dram";
    XferBenchConfig::seg_type_mix = " , ";
    EXPECT_TRUE(XferBenchConfig::validateLocalNuma(error)) << error;
}

// Grace-like layout: node IDs 0..9 exist, but only 0 and 8 are allowed for
// this process and have memory.
static bool graceLikeUsable(int n) { return n == 0 || n == 8; }

TEST(DramNumaNodeSelection, SkipsMemorylessAndSparseNodes) {
    std::vector<int> nodes;
    std::string error;
    ASSERT_TRUE(selectDramNumaNodes(-1, true, 9, graceLikeUsable, nodes, error))
        << error;
    EXPECT_EQ(nodes, (std::vector<int>{0, 8}));
}

TEST(DramNumaNodeSelection, FallsBackToNodeZeroWithoutLibnuma) {
    std::vector<int> nodes;
    std::string error;
    auto never = [](int) { return false; };
    ASSERT_TRUE(selectDramNumaNodes(-1, false, -1, never, nodes, error))
        << error;
    EXPECT_EQ(nodes, std::vector<int>{0});
}

TEST(DramNumaNodeSelection, FailsWhenNoNodeHasMemory) {
    std::vector<int> nodes{3};
    std::string error;
    auto never = [](int) { return false; };
    EXPECT_FALSE(selectDramNumaNodes(-1, true, 3, never, nodes, error));
    EXPECT_TRUE(nodes.empty());
    EXPECT_FALSE(error.empty());
}

TEST(DramNumaNodeSelection, ExplicitNodeMustBeUsable) {
    std::vector<int> nodes;
    std::string error;
    ASSERT_TRUE(selectDramNumaNodes(8, true, 9, graceLikeUsable, nodes, error))
        << error;
    EXPECT_EQ(nodes, std::vector<int>{8});
    for (int node : {4, 10}) {
        SCOPED_TRACE(node);
        EXPECT_FALSE(
            selectDramNumaNodes(node, true, 9, graceLikeUsable, nodes, error));
        EXPECT_TRUE(nodes.empty());
    }
    EXPECT_FALSE(
        selectDramNumaNodes(0, false, -1, graceLikeUsable, nodes, error));
}

TEST_F(TENTConfigTest, DramBuffersAreOnTheNodeTheyAreLabelledWith) {
    std::string error;
    std::vector<int> nodes;
    ASSERT_TRUE(XferBenchConfig::resolveDramNumaNodes(nodes, error)) << error;
    if (nodes.size() < 2) GTEST_SKIP() << "Needs two NUMA nodes";
    XferBenchConfig::xport_type.clear();
    XferBenchConfig::total_buffer_size = 4 << 20;

    for (int node : nodes) {
        SCOPED_TRACE(node);
        if (!CpuAffinityGuard(node).pinned())
            GTEST_SKIP() << "Cannot run on node " << node;
        const int other_node =
            node == nodes.front() ? nodes.back() : nodes.front();
        CpuAffinityGuard run_on_other_node(other_node);
        if (!run_on_other_node.pinned())
            GTEST_SKIP() << "Cannot run on node " << other_node;
        XferBenchConfig::local_numa_id = node;
        auto engine = makeEngine();
        ASSERT_TRUE(engine->available());
        auto* raw_engine = engine.get();
        auto runner = TENTBenchRunnerTestPeer::make(std::move(engine));
        ASSERT_EQ(TENTBenchRunnerTestPeer::allocateBuffers(*runner), 0);
        const auto buffers =
            TransferEngineImplTestPeer::localBuffers(*raw_engine);
        ASSERT_EQ(buffers.size(), 1u);
        EXPECT_EQ(buffers.front().location, "cpu:" + std::to_string(node));
        const auto maps =
            numaMapsLineFor(reinterpret_cast<void*>(buffers.front().addr));
        EXPECT_EQ(parseNumaMapsPlacement(maps).dominant_node, node) << maps;
    }
}

TEST_F(TENTConfigTest, UnspecifiedTransportRegistersAllEnabledTransports) {
    const int node = usableNumaNode();
    if (node < 0) GTEST_SKIP() << "No usable NUMA node";
    XferBenchConfig::local_numa_id = node;
    XferBenchConfig::total_buffer_size = 4096;
    XferBenchConfig::seg_type = "DRAM";

    {
        XferBenchConfig::xport_type.clear();
        auto engine = makeEngine();
        ASSERT_TRUE(engine->available());
        auto* raw_engine = engine.get();
        auto runner = TENTBenchRunnerTestPeer::make(std::move(engine));
        ASSERT_EQ(TENTBenchRunnerTestPeer::allocateBuffers(*runner), 0);
        const auto buffers =
            TransferEngineImplTestPeer::localBuffers(*raw_engine);
        ASSERT_EQ(buffers.size(), 1u);
        const auto& registered = buffers.front().transports;
        EXPECT_NE(std::find(registered.begin(), registered.end(), RDMA),
                  registered.end());
        EXPECT_NE(std::find(registered.begin(), registered.end(), MLU),
                  registered.end());
    }

    {
        XferBenchConfig::xport_type = "rdma";
        auto engine = makeEngine();
        ASSERT_TRUE(engine->available());
        auto* raw_engine = engine.get();
        auto runner = TENTBenchRunnerTestPeer::make(std::move(engine));
        ASSERT_EQ(TENTBenchRunnerTestPeer::allocateBuffers(*runner), 0);
        const auto buffers =
            TransferEngineImplTestPeer::localBuffers(*raw_engine);
        ASSERT_EQ(buffers.size(), 1u);
        const auto& registered = buffers.front().transports;
        EXPECT_NE(std::find(registered.begin(), registered.end(), RDMA),
                  registered.end());
        EXPECT_EQ(std::find(registered.begin(), registered.end(), MLU),
                  registered.end());
    }
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
