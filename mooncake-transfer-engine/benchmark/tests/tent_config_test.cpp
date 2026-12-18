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

#include "tent_backend.h"

#include <gtest/gtest.h>
#include <numa.h>

#include <algorithm>
#include <vector>

namespace mooncake::tent {

std::shared_ptr<Config> loadConfig();

namespace {

class TENTConfigTest : public testing::Test {
   protected:
    void SetUp() override {
        saved_transport_ = XferBenchConfig::xport_type;
        saved_segment_ = XferBenchConfig::seg_type;
        saved_mix_ = XferBenchConfig::seg_type_mix;
        saved_backend_ = XferBenchConfig::backend;
        saved_numa_ = XferBenchConfig::local_numa_id;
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

    std::string saved_transport_, saved_segment_, saved_mix_, saved_backend_;
    int saved_numa_ = -1;
};

TEST_F(TENTConfigTest, NetworkSelectionRetainsMluHostCopies) {
    for (const auto* transport : {"tcp", "hp_tcp"}) {
        SCOPED_TRACE(transport);
        XferBenchConfig::xport_type = transport;
        for (const auto* mix : {"", " DRAM, VRAM "}) {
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

}  // namespace
}  // namespace mooncake::tent
