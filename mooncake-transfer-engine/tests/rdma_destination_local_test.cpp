// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <string_view>

#include "config.h"
#include "cuda_alike.h"
#include "topology.h"
#include "transport/rdma_transport/rdma_transport.h"

namespace mooncake {
namespace {
// Topology keys GPU memory by the build's GPU_PREFIX (cuda:, hip:, ...); the
// tests write "gpu:" and substitute it.
std::string gpus(std::string text) {
    static const std::string kPlaceholder = "gpu:";
    for (size_t at = 0; (at = text.find(kPlaceholder, at)) != std::string::npos;
         at += GPU_PREFIX.size())
        text.replace(at, kPlaceholder.size(), GPU_PREFIX);
    return text;
}

class DestinationNic : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(peer.topology.parse(gpus(R"({"gpu:0":[["rail0"],["rail1"]],
                                                "gpu:1":[["rail1"],["rail0"]]})")),
                  0);
        TransferMetadata::BufferDesc buffer;
        buffer.addr = 4096;
        buffer.length = 1024;
        buffer.name = gpus("gpu:1");
        // Device selection skips HCAs without keys for the buffer.
        buffer.lkey = {1, 2};
        buffer.rkey = {1, 2};
        peer.buffers.push_back(buffer);
    }
    // The destination NIC for [offset, offset + length); "!" when no single
    // peer MR covers the range.
    std::string nic(uint64_t offset = 4096, size_t length = 32) {
        std::string_view name;
        int buffer = -1, device = -1;
        if (RdmaTransport::selectDestinationNic(&peer, offset, length, name,
                                                buffer, device))
            return "!";
        return std::string(name);
    }
    TransferMetadata::SegmentDesc peer;
};

TEST_F(DestinationNic, NamesThePeersPickAndTheSenderUsesIt) {
    EXPECT_EQ(nic(), "rail1");
    TransferMetadata::SegmentDesc local;
    ASSERT_EQ(local.topology.parse(gpus(R"({"gpu:0":[["rail0"],["rail1"]]})")),
              0);
    local.buffers = peer.buffers;
    local.buffers[0].name = gpus("gpu:0");
    int buffer = -1, device = -1;
    ASSERT_EQ(
        RdmaTransport::selectDevice(&local, 4096, 32, nic(), buffer, device),
        0);
    EXPECT_EQ(local.topology.getHcaList().at(device), "rail1");
    // A sender without an HCA of that name keeps ordinary selection.
    ASSERT_EQ(local.topology.parse(gpus(R"({"gpu:0":[["otherrail"],[]]})")), 0);
    ASSERT_EQ(
        RdmaTransport::selectDevice(&local, 4096, 32, nic(), buffer, device),
        0);
    EXPECT_EQ(local.topology.getHcaList().at(device), "otherrail");
}

TEST_F(DestinationNic, IsEmptyForHostMemory) {
    peer.buffers[0].name = "cpu:0";
    EXPECT_EQ(nic(), "");
}

TEST_F(DestinationNic, FailsWhenNoSinglePeerMrCoversTheRange) {
    EXPECT_EQ(nic(0, 32), "!");
    EXPECT_EQ(nic(5000, 512), "!");
    // A receiver that splits one allocation by MC_MAX_MR_SIZE registers
    // adjacent MRs; a range crossing them is left to per-slice selection.
    TransferMetadata::BufferDesc next = peer.buffers[0];
    next.addr = 5120;
    peer.buffers.push_back(next);
    EXPECT_EQ(nic(5000, 512), "!");
    EXPECT_EQ(nic(5120, 512), "rail1");
}

TEST_F(DestinationNic, KeepsThePeerPickForTheSameMr) {
    ASSERT_EQ(peer.topology.parse(gpus(R"({"gpu:1":[["rail0","rail1"],[]]})")),
              0);
    std::string_view first;
    int buffer = -1, device = -1;
    ASSERT_EQ(RdmaTransport::selectDestinationNic(&peer, 4096, 32, first,
                                                  buffer, device),
              0);
    ASSERT_FALSE(first.empty());
    for (int i = 0; i < 32; ++i) {
        std::string_view name;
        int next_buffer = -1, next_device = -1;
        ASSERT_EQ(RdmaTransport::selectDestinationNic(&peer, 4096 + i, 32, name,
                                                      next_buffer, next_device,
                                                      buffer, device),
                  0);
        EXPECT_EQ(name, first);
        EXPECT_EQ(next_device, device);
    }
}

class EnvVar {
   public:
    EnvVar(const char *name, const char *value) : name_(name) {
        if (const char *old = std::getenv(name)) old_ = old;
        if (value)
            ::setenv(name, value, 1);
        else
            ::unsetenv(name);
    }
    ~EnvVar() {
        if (old_)
            ::setenv(name_, old_->c_str(), 1);
        else
            ::unsetenv(name_);
    }

   private:
    const char *name_;
    std::optional<std::string> old_;
};

GlobalConfig loadedConfig() {
    GlobalConfig config;
    loadGlobalConfig(config);
    return config;
}

class SwitchPreference : public ::testing::Test {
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

TEST_F(SwitchPreference, SamePreferenceForRegistrationAndRouting) {
    const std::string sw = "0000:00:01.0/0000:01:00.0/";
    link(gpu, sw + "0000:02:01.0/" + bdf);
    link("near", sw + "0000:02:02.0/0000:05:00.0");
    link("spare", sw + "0000:02:03.0/0000:06:00.0/0000:07:00.0");
    link("far", "0000:00:02.0/0000:11:00.0/0000:12:00.0");
    std::ofstream(sysfs / "devices/pci0000:00" / sw / "class") << "0x060400";
    std::ofstream(sysfs / "devices/pci0000:00/0000:00:02.0/0000:11:00.0/class")
        << "0x060400";

    Topology t;
    ASSERT_EQ(t.parse(gpus(R"({"gpu:0":[["far","near"],["spare"]]})")), 0);
    t.preferSameSwitch({bdf}, sysfs);
    const auto &slots = t.getHcaList();
    const auto registered = buildPreferredNicIndexMap(t.getMatrix(), slots);
    ASSERT_EQ(registered.at(gpu).size(), 1u);
    EXPECT_EQ(slots.at(registered.at(gpu).front()), "near");
    Topology peer;
    ASSERT_EQ(peer.parse(t.toString()), 0);
    EXPECT_EQ(peer, t);
    for (int retry = 0; retry < 4; ++retry) {
        const std::vector<std::string> order{"near", "near", "spare", "far"};
        EXPECT_EQ(slots.at(t.selectDevice(gpu, retry)), order[retry]);
    }
    EXPECT_EQ(slots.at(t.selectDevice(gpu, "far", 0)), "far");
    ASSERT_EQ(t.disableDevice("near"), 0);
    EXPECT_EQ(slots.at(t.selectDevice(gpu, 1)), "spare");
}

TEST_F(SwitchPreference, PreservesUnknownAndRespectsCustomCandidates) {
    const auto bridge = sysfs / "devices/pci0000:00/0000:00:01.0";
    link(gpu, "0000:00:01.0/" + bdf);
    link("near", "0000:00:01.0/0000:04:01.0");
    std::ofstream(bridge / "class") << "0x060400";
    Topology t;
    ASSERT_EQ(t.parse(R"({"cpu:0":[["far"],["near"]]})"), 0);
    const auto original = t;
    t.preferSameSwitch({bdf}, sysfs);
    EXPECT_TRUE(t == original);
    std::ofstream(bridge / "vendor") << "0x1b36";
    std::ofstream(bridge / "device") << "0x0001";
    t.preferSameSwitch({bdf}, sysfs);
    EXPECT_EQ(t.getMatrix().at("cpu:0"), original.getMatrix().at("cpu:0"));
    EXPECT_EQ(t.selectDevice(gpu), t.getDeviceIndex(gpu, "near"));
    ASSERT_EQ(t.parse(gpus(R"({"*":[["far"],["near"]],"gpu:0":[["far"],[]]})")),
              0);
    auto restricted = t;
    t.preferSameSwitch({bdf, "missing"}, sysfs);
    EXPECT_TRUE(t == restricted);
    ASSERT_EQ(t.parse(R"({"*":[["far"],["near"]]})"), 0);
    t.preferSameSwitch({bdf}, sysfs);
    EXPECT_EQ(t.getHcaList().at(t.selectDevice(gpu)), "near");
    EXPECT_EQ(t.getHcaList().at(t.selectDevice(gpu, 2)), "far");
}

TEST(DestinationNicConfig, SameSwitchIsOptIn) {
    EnvVar off("MC_RDMA_PREFER_SAME_SWITCH", nullptr);
    EXPECT_FALSE(loadedConfig().rdma_prefer_same_switch);
    EnvVar on("MC_RDMA_PREFER_SAME_SWITCH", "1");
    EXPECT_TRUE(loadedConfig().rdma_prefer_same_switch);
}

TEST(DestinationNicConfig, ImpliesDestinationAffinity) {
    EnvVar affinity("MC_ENABLE_DEST_DEVICE_AFFINITY", nullptr);
    EnvVar peer_affinity("MC_ENABLE_HCA_PEER_AFFINITY", nullptr);
    {
        EnvVar knob("MC_RDMA_WRITE_PREFER_DEST_NIC", "true");
        const auto config = loadedConfig();
        EXPECT_TRUE(config.rdma_write_prefer_dest_nic);
        EXPECT_TRUE(config.enable_dest_device_affinity);
    }
    {
        EnvVar knob("MC_RDMA_WRITE_PREFER_DEST_NIC", "false");
        const auto config = loadedConfig();
        EXPECT_FALSE(config.rdma_write_prefer_dest_nic);
        EXPECT_FALSE(config.enable_dest_device_affinity);
    }
    const auto config = loadedConfig();
    EXPECT_FALSE(config.rdma_write_prefer_dest_nic);
}

TEST(DestinationNicConfig, YieldsToHcaPeerAffinity) {
    EnvVar affinity("MC_ENABLE_DEST_DEVICE_AFFINITY", nullptr);
    EnvVar peer_affinity("MC_ENABLE_HCA_PEER_AFFINITY", "1");
    EnvVar knob("MC_RDMA_WRITE_PREFER_DEST_NIC", "1");
    const auto config = loadedConfig();
    EXPECT_FALSE(config.rdma_write_prefer_dest_nic);
    EXPECT_FALSE(config.enable_dest_device_affinity);
    EXPECT_TRUE(config.enable_hca_peer_affinity);
}

TEST(DestinationNicConfig, AllThreeKeepTheAffinityClashAsIs) {
    // The option yields to HCA peer affinity first; the existing clash between
    // the two affinities then turns both off, as without the option.
    EnvVar affinity("MC_ENABLE_DEST_DEVICE_AFFINITY", "1");
    EnvVar peer_affinity("MC_ENABLE_HCA_PEER_AFFINITY", "1");
    EnvVar knob("MC_RDMA_WRITE_PREFER_DEST_NIC", "1");
    const auto config = loadedConfig();
    EXPECT_FALSE(config.rdma_write_prefer_dest_nic);
    EXPECT_FALSE(config.enable_dest_device_affinity);
    EXPECT_FALSE(config.enable_hca_peer_affinity);
}
}  // namespace
}  // namespace mooncake
