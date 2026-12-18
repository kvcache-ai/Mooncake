// Copyright 2024 KVCache.AI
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

// Hardware-free tests for MC_RDMA_NIC_SELECTION: the registration maps,
// the environment knob, and device selection over sparse (zero-key) MRs,
// including segments whose topology a peer rebuilt after an HCA went down.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <unordered_map>
#include <vector>

#include "config.h"
#include "cuda_alike.h"
#include "error.h"
#include "topology.h"
#include "transport/rdma_transport/rdma_transport.h"

namespace mooncake {
namespace {

TEST(RdmaPreferredNicIndexMapTest, PreferredOnlyWithReorderedOpenedDevices) {
    TopologyMatrix matrix;
    matrix["cuda:0"] = {"cuda:0", {"nic0", "nic1"}, {"nic2", "nic3"}};
    matrix["cuda:1"] = {"cuda:1", {"nic2", "nic3"}, {"nic0", "nic1"}};
    auto map =
        buildPreferredNicIndexMap(matrix, {"nic3", "nic1", "nic0", "nic2"});
    EXPECT_EQ(map.at("cuda:0"), (std::vector<size_t>{2, 1}));
    EXPECT_EQ(map.at("cuda:1"), (std::vector<size_t>{3, 0}));
}

TEST(RdmaPreferredNicIndexMapTest, MissingAndDuplicatePreferredDevices) {
    TopologyMatrix matrix;
    matrix["cuda:0"] = {"cuda:0", {"nic0", "nic0", "gone"}, {"nic1"}};
    matrix["cuda:1"] = {"cuda:1", {"gone"}, {"nic1"}};
    matrix["cuda:2"] = {"cuda:2", {}, {"nic1"}};
    auto map = buildPreferredNicIndexMap(matrix, {"nic1", "nic0"});
    ASSERT_EQ(map.size(), 1u);
    EXPECT_EQ(map.at("cuda:0"), (std::vector<size_t>{1}));
    EXPECT_TRUE(buildPreferredNicIndexMap(matrix, {}).empty());
}

class RdmaSwitchMapTest : public ::testing::Test {
   protected:
    std::filesystem::path sysfs;
    const std::string gpu = GPU_PREFIX + "0";
    const std::string bdf = "0000:04:00.0";
    void SetUp() override {
        char path[] = "/tmp/mc-switch-XXXXXX";
        ASSERT_NE(mkdtemp(path), nullptr);
        sysfs = path;
    }
    void TearDown() override {
        if (!sysfs.empty()) std::filesystem::remove_all(sysfs);
    }
    void link(const std::string &name, const std::string &path) {
        auto endpoint = sysfs / "devices/pci0000:00" / path;
        auto alias = name == gpu ? sysfs / "bus/pci/devices" / bdf
                                 : sysfs / "class/infiniband" / name / "device";
        std::filesystem::create_directories(endpoint);
        std::filesystem::create_directories(alias.parent_path());
        std::filesystem::create_directory_symlink(endpoint, alias);
    }
};

TEST_F(RdmaSwitchMapTest, IncludesLocalSparesAndRejectsCrossRootPreferred) {
    const std::string sw = "0000:00:01.0/0000:01:00.0/";
    link(gpu, sw + "0000:02:01.0/" + bdf);
    link("near", sw + "0000:02:02.0/0000:05:00.0");
    link("spare", sw + "0000:02:03.0/0000:06:00.0/0000:07:00.0");
    link("far", "0000:00:02.0/0000:11:00.0/0000:12:00.0");
    std::ofstream(sysfs / "devices/pci0000:00" / sw / "class") << "0x060400";
    std::ofstream(sysfs / "devices/pci0000:00/0000:00:02.0/0000:11:00.0/class")
        << "0x060400";
    auto select = [&](const TopologyMatrix &matrix) {
        return buildSwitchLocalNicIndexMap(
            matrix, {"far", "", "spare", "near", "missing"}, {bdf}, sysfs);
    };
    TopologyMatrix matrix;
    matrix["cpu:0"] = {"cpu:0", {"far"}, {}};
    EXPECT_EQ(select(matrix).at(gpu), (std::vector<size_t>{2, 3}));
    matrix["*"] = {"*", {"near"}, {}};
    EXPECT_EQ(select(matrix).at(gpu), (std::vector<size_t>{3}));
    matrix[gpu] = {gpu, {"far"}, {"spare"}};
    EXPECT_EQ(select(matrix).at(gpu), (std::vector<size_t>{2}));
    matrix[gpu] = {gpu, {"far"}, {}};
    EXPECT_TRUE(select(matrix).empty());
    matrix[gpu] = {gpu, {}, {}};
    EXPECT_TRUE(select(matrix).empty());
}

TEST_F(RdmaSwitchMapTest, RejectsRootPortAndUnknownPaths) {
    link(gpu, "0000:00:01.0/" + bdf);
    link("nic", "0000:00:01.0/0000:04:01.0");
    const auto bridge = sysfs / "devices/pci0000:00/0000:00:01.0";
    std::ofstream(bridge / "class") << "0x060400";
    EXPECT_TRUE(buildSwitchLocalNicIndexMap({}, {"nic"}, {bdf}, sysfs).empty());
    std::ofstream(bridge / "vendor") << "0x1b36";
    std::ofstream(bridge / "device") << "0x0001";
    const auto map = buildSwitchLocalNicIndexMap({}, {"missing", "nic"},
                                                 {bdf, "", "missing"}, sysfs);
    ASSERT_EQ(map.size(), 1u);
    EXPECT_EQ(map.at(gpu), (std::vector<size_t>{1}));
}

class RdmaNicSelectionEnvTest : public ::testing::Test {
   protected:
    void SetUp() override {
        const char *value = std::getenv("MC_RDMA_NIC_SELECTION");
        had_value_ = value != nullptr;
        if (value) saved_ = value;
        ::unsetenv("MC_RDMA_NIC_SELECTION");
    }
    void TearDown() override {
        if (had_value_)
            ::setenv("MC_RDMA_NIC_SELECTION", saved_.c_str(), 1);
        else
            ::unsetenv("MC_RDMA_NIC_SELECTION");
    }
    bool had_value_ = false;
    std::string saved_;
};

TEST_F(RdmaNicSelectionEnvTest, DefaultsToAll) {
    GlobalConfig config;
    loadGlobalConfig(config);
    EXPECT_EQ(config.rdma_nic_selection, NicSelection::ALL);
}

TEST_F(RdmaNicSelectionEnvTest, PoliciesAreCaseInsensitive) {
    GlobalConfig config;
    ASSERT_EQ(::setenv("MC_RDMA_NIC_SELECTION", "SwItCh", 1), 0);
    loadGlobalConfig(config);
    EXPECT_EQ(config.rdma_nic_selection, NicSelection::SWITCH);
    ASSERT_EQ(::setenv("MC_RDMA_NIC_SELECTION", "LoCaL", 1), 0);
    loadGlobalConfig(config);
    EXPECT_EQ(config.rdma_nic_selection, NicSelection::LOCAL);
    ASSERT_EQ(::setenv("MC_RDMA_NIC_SELECTION", "ALL", 1), 0);
    loadGlobalConfig(config);
    EXPECT_EQ(config.rdma_nic_selection, NicSelection::ALL);
}

TEST_F(RdmaNicSelectionEnvTest, InvalidValuesPreserveCurrentPolicy) {
    GlobalConfig config;
    config.rdma_nic_selection = NicSelection::LOCAL;
    for (const auto *value : {"", "unsupported", "1"}) {
        ASSERT_EQ(::setenv("MC_RDMA_NIC_SELECTION", value, 1), 0);
        loadGlobalConfig(config);
        EXPECT_EQ(config.rdma_nic_selection, NicSelection::LOCAL);
    }
}

// A segment with three HCAs whose single buffer starts with no keys at all;
// each test registers it on a subset, as MC_RDMA_NIC_SELECTION=local does.
class RdmaRegisteredNicTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(desc.topology.parse(R"({"cuda:0":[["nic0"],["nic1","nic2"]],
                   "cpu:0":[["nic0"],["nic1","nic2"]]})"),
                  0);
        for (const auto &name : desc.topology.getHcaList())
            desc.devices.push_back({name, 0, "gid", ""});
        RdmaTransport::BufferDesc buffer{};
        buffer.addr = 0x10000;
        buffer.length = 0x10000;
        buffer.name = "cuda:0";
        buffer.rkey.resize(desc.devices.size(), 0);
        buffer.lkey.resize(desc.devices.size(), 0);
        desc.buffers.push_back(buffer);
    }
    int index(const std::string &name) const {
        for (size_t i = 0; i < desc.devices.size(); ++i)
            if (desc.devices[i].name == name) return static_cast<int>(i);
        return -1;
    }
    void registerOn(const std::string &name, size_t buffer = 0) {
        int id = index(name);
        ASSERT_GE(id, 0);
        desc.buffers[buffer].rkey[id] = 123;
        desc.buffers[buffer].lkey[id] = 456;
    }
    // Reparse the topology with `affinity` as MC_NIC_PEER_AFFINITY.
    void reparseWithAffinity(
        std::unordered_map<std::string, std::vector<std::string>> affinity) {
        auto saved = globalConfig().nic_peer_affinity;
        globalConfig().nic_peer_affinity = std::move(affinity);
        const int ret = desc.topology.parse(desc.topology.toString());
        globalConfig().nic_peer_affinity = std::move(saved);
        ASSERT_EQ(ret, 0);
    }
    RdmaTransport::SegmentDesc desc;
};

TEST_F(RdmaRegisteredNicTest, SparsePreferredSurvivesEveryRetry) {
    registerOn("nic0");
    for (int retry = 0; retry < 30; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  0);
        EXPECT_EQ(device, index("nic0"));
    }
}

TEST_F(RdmaRegisteredNicTest, UnregisteredPreferredFallsBackToValidMr) {
    registerOn("nic2");
    for (int retry = 0; retry < 10; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  0);
        EXPECT_EQ(device, index("nic2"));
    }
}

TEST_F(RdmaRegisteredNicTest, HintCannotForceUnregisteredNic) {
    registerOn("nic2");
    int buffer = -1, device = -1;
    ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, "nic0", buffer,
                                          device),
              0);
    EXPECT_EQ(device, index("nic2"));
}

TEST_F(RdmaRegisteredNicTest, AllModeStillUsesRegisteredHint) {
    for (const auto &name : {"nic0", "nic1", "nic2"}) registerOn(name);
    int buffer = -1, device = -1;
    ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, "nic1", buffer,
                                          device),
              0);
    EXPECT_EQ(device, index("nic1"));
}

// Mirrors WorkerPool::refreshPublishedLocalTopology(): devices and keys keep
// their slots while inactive HCAs leave the published topology, then return.
TEST_F(RdmaRegisteredNicTest, SparseMrSurvivesTopologyCompactionAndRecovery) {
    const auto healthy = desc.devices.back().name;
    const auto first = desc.devices.front().name;
    const auto second = desc.devices[1].name;
    reparseWithAffinity({{"source", {healthy}}});
    const auto original_topology = desc.topology;
    registerOn(healthy);
    const auto original_keys = desc.buffers[0].rkey;

    auto expect_healthy = [&] {
        for (int retry = 0; retry < 8; ++retry) {
            int buffer = -1, device = -1;
            ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                                  device, retry),
                      0);
            EXPECT_EQ(device, index(healthy));
            for (const auto &hint : {healthy, first}) {
                ASSERT_EQ(
                    RdmaTransport::selectDevice(&desc, 0x10000, 1024, hint,
                                                buffer, device, retry),
                    0);
                EXPECT_EQ(device, index(healthy));
            }
            ASSERT_EQ(
                RdmaTransport::selectDeviceByLocalHca(
                    &desc, 0x10000, 1024, "source", buffer, device, retry),
                0);
            EXPECT_EQ(device, index(healthy));
        }
        EXPECT_EQ(desc.buffers[0].rkey, original_keys);
    };

    expect_healthy();
    for (int flap = 0; flap < 2; ++flap) {
        ASSERT_EQ(desc.topology.disableDevice(first), 0);
        expect_healthy();
        ASSERT_EQ(desc.topology.disableDevice(second), 0);
        expect_healthy();
        desc.topology = original_topology;
        expect_healthy();
    }
}

TEST_F(RdmaRegisteredNicTest, DownNicKeysCannotBeUsedForAHealthyNic) {
    const auto down = desc.devices.front().name;
    registerOn(down);
    ASSERT_EQ(desc.topology.disableDevice(down), 0);
    for (int retry = 0; retry < 8; ++retry) {
        int buffer = -1, device = -1;
        EXPECT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  ERR_ADDRESS_NOT_REGISTERED);
        EXPECT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, down,
                                              buffer, device, retry),
                  ERR_ADDRESS_NOT_REGISTERED);
        EXPECT_EQ(RdmaTransport::selectDeviceByLocalHca(
                      &desc, 0x10000, 1024, "source", buffer, device, retry),
                  ERR_ADDRESS_NOT_REGISTERED);
    }

    // A buffer registered on several HCAs still uses a surviving one, even
    // though the fixed key array keeps a nonzero key for the inactive HCA.
    const auto healthy = desc.devices.back().name;
    registerOn(healthy);
    for (int retry = 0; retry < 8; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, down,
                                              buffer, device, retry),
                  0);
        EXPECT_EQ(device, index(healthy));
    }
}

// The peer side of the case above: a peer rebuilds the topology from the
// published matrix, which no longer lists the down HCA, so resolve() compacts
// the indices of the HCAs after it. devices[] and the key arrays keep one slot
// per HCA, so a selection must be translated back by name.
TEST_F(RdmaRegisteredNicTest, ReparsedPeerTopologyPreservesDeviceIdentity) {
    const auto down = desc.devices.front().name;
    const auto healthy = desc.devices.back().name;
    registerOn(healthy);
    ASSERT_EQ(desc.topology.disableDevice(down), 0);
    const auto serialized = desc.topology.toString();
    desc.topology.clear();
    ASSERT_EQ(desc.topology.parse(serialized), 0);
    ASSERT_LT(desc.topology.getHcaList().size(), desc.devices.size());
    for (int retry = 0; retry < 8; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  0);
        EXPECT_EQ(device, index(healthy));
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, healthy,
                                              buffer, device, retry),
                  0);
        EXPECT_EQ(device, index(healthy));
        ASSERT_EQ(RdmaTransport::selectDeviceByLocalHca(
                      &desc, 0x10000, 1024, "source", buffer, device, retry),
                  0);
        EXPECT_EQ(device, index(healthy));
    }
}

// Same compaction with every HCA registered (MC_RDMA_NIC_SELECTION=all): the
// translated slot must name the selected HCA, never the down one whose keys
// are still published.
TEST_F(RdmaRegisteredNicTest, ReparsedPeerTopologyNeverSelectsDownNic) {
    for (const auto &device : desc.devices) registerOn(device.name);
    const auto down = desc.devices.front().name;
    ASSERT_EQ(desc.topology.disableDevice(down), 0);
    const auto serialized = desc.topology.toString();
    desc.topology.clear();
    ASSERT_EQ(desc.topology.parse(serialized), 0);
    const auto &hca_list = desc.topology.getHcaList();
    for (int retry = 0; retry < 16; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  0);
        EXPECT_NE(device, index(down));
        EXPECT_NE(std::find(hca_list.begin(), hca_list.end(),
                            desc.devices[device].name),
                  hca_list.end());
    }
}

TEST_F(RdmaRegisteredNicTest, LocalOnlyBufferUsesLkeyButIsNotARemoteTarget) {
    registerOn("nic1");
    desc.buffers[0].rkey.clear();
    for (int retry = 0; retry < 8; ++retry) {
        int buffer = -1, device = -1;
        ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer,
                                              device, retry),
                  0);
        EXPECT_EQ(device, index("nic1"));
        EXPECT_TRUE(
            RdmaTransport::hasValidLkey(&desc, desc.buffers[0], device));
        EXPECT_FALSE(
            RdmaTransport::hasValidRkey(&desc, desc.buffers[0], device));
    }
}

TEST_F(RdmaRegisteredNicTest, RejectsMissingKeysAndMalformedIndices) {
    int buffer = -1, device = -1;
    EXPECT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer, device),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_FALSE(RdmaTransport::hasValidKeys(&desc, desc.buffers[0], -1));
    EXPECT_FALSE(RdmaTransport::hasValidKeys(&desc, desc.buffers[0], 999));
    EXPECT_EQ(
        RdmaTransport::selectDevice(nullptr, 0x10000, 1024, buffer, device),
        ERR_ADDRESS_NOT_REGISTERED);
}

TEST_F(RdmaRegisteredNicTest, RejectsMissingTopology) {
    registerOn("nic0");
    desc.topology.clear();
    int buffer = -1, device = -1;
    EXPECT_EQ(RdmaTransport::selectDevice(&desc, 0x10000, 1024, buffer, device),
              ERR_ADDRESS_NOT_REGISTERED);
}

TEST_F(RdmaRegisteredNicTest, ChunkBoundaryUsesEachChunksOwnKeys) {
    desc.buffers.push_back(desc.buffers[0]);
    desc.buffers[1].addr += desc.buffers[0].length;
    registerOn("nic0", 0);
    registerOn("nic2", 1);
    int buffer = -1, device = -1;
    EXPECT_EQ(RdmaTransport::selectDevice(&desc, 0x1fff0, 32, buffer, device),
              ERR_ADDRESS_NOT_REGISTERED);
    ASSERT_EQ(RdmaTransport::selectDevice(&desc, 0x20000, 32, buffer, device),
              0);
    EXPECT_EQ(buffer, 1);
    EXPECT_EQ(device, index("nic2"));
    EXPECT_EQ(
        RdmaTransport::selectDevice(&desc, UINT64_MAX - 15, 32, buffer, device),
        ERR_ADDRESS_NOT_REGISTERED);
}

TEST_F(RdmaRegisteredNicTest, HostSegmentsAndUnknownLocationUseValidKeys) {
    registerOn("nic2");
    for (const auto &name : {"segments:4096:0,1", "unknown-location"}) {
        desc.buffers[0].name = name;
        int buffer = -1, device = -1;
        ASSERT_EQ(
            RdmaTransport::selectDevice(&desc, 0x18000, 1024, buffer, device),
            0);
        EXPECT_EQ(device, index("nic2"));
    }
}

}  // namespace
}  // namespace mooncake
