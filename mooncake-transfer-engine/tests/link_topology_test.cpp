// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "rdma_common/link_topology.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>

using mooncake::rdma::LinkTopology;
using mooncake::rdma::readLinkTopology;

namespace {

// A throwaway sysfs tree, so the reader is checked against the layout the
// kernel actually publishes rather than against a running machine.
class FakeSysfs {
   public:
    FakeSysfs() {
        char pattern[] = "/tmp/link_topology_XXXXXX";
        const char *made = ::mkdtemp(pattern);
        root_ = made ? made : "";
    }
    ~FakeSysfs() {
        if (root_.empty()) return;
        std::error_code ignored;
        std::filesystem::remove_all(root_, ignored);
    }

    const std::string &root() const { return root_; }

    void dir(const std::string &relative) const {
        std::filesystem::create_directories(root_ + "/" + relative);
    }

    void file(const std::string &relative, const std::string &text) const {
        const std::string path = root_ + "/" + relative;
        std::filesystem::create_directories(
            std::filesystem::path(path).parent_path());
        std::ofstream out(path);
        out << text;
    }

    void symlink(const std::string &relative, const std::string &target) const {
        const std::string path = root_ + "/" + relative;
        std::filesystem::create_directories(
            std::filesystem::path(path).parent_path());
        std::filesystem::create_symlink(target, path);
    }

   private:
    std::string root_;
};

// mlx5_bond_0 on a two-port bond: device/net/reth0, reth0/master -> bond0,
// two slaves
// at 200000 Mb/s each while the master itself reads 400000.
void makeBond(const FakeSysfs &sysfs, const std::string &slaves,
              const std::string &first_speed,
              const std::string &second_speed) {
    sysfs.dir("class/infiniband/mlx5_bond_0/device/net/reth0");
    sysfs.symlink("class/net/reth0/master", "../../virtual/net/bond0");
    sysfs.file("class/net/bond0/bonding/slaves", slaves + "\n");
    sysfs.file("class/net/bond0/speed", "400000\n");
    sysfs.file("class/net/reth0/speed", first_speed + "\n");
    sysfs.file("class/net/reth1/speed", second_speed + "\n");
}

}  // namespace

TEST(LinkTopology, BondedPortReportsMembersAndMemberRate) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    makeBond(sysfs, "reth0 reth1", "200000", "200000");
    const LinkTopology topology = readLinkTopology("mlx5_bond_0", sysfs.root());
    EXPECT_TRUE(topology.bonded);
    EXPECT_EQ(topology.members, 2u);
    // The member rate, not the master's 400: one queue pair rides one member.
    EXPECT_DOUBLE_EQ(topology.member_gbitps, 200.0);
}

TEST(LinkTopology, PlainPortReportsOneMemberAndItsRate) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    sysfs.dir("class/infiniband/erdma_0/device/net/eth0");
    sysfs.file("class/net/eth0/speed", "25000\n");
    const LinkTopology topology = readLinkTopology("erdma_0", sysfs.root());
    EXPECT_FALSE(topology.bonded);
    EXPECT_EQ(topology.members, 1u);
    EXPECT_DOUBLE_EQ(topology.member_gbitps, 25.0);
}

TEST(LinkTopology, DeviceWithoutNetdevLeavesTheRateToVerbs) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    sysfs.dir("class/infiniband/erdma_0/device");
    const LinkTopology topology = readLinkTopology("erdma_0", sysfs.root());
    EXPECT_EQ(topology.members, 1u);
    EXPECT_DOUBLE_EQ(topology.member_gbitps, 0.0);
}

TEST(LinkTopology, UnknownSlaveSpeedLeavesTheRateUnknown) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    makeBond(sysfs, "reth0 reth1", "-1", "-1");
    const LinkTopology topology = readLinkTopology("mlx5_bond_0", sysfs.root());
    EXPECT_EQ(topology.members, 2u);
    EXPECT_DOUBLE_EQ(topology.member_gbitps, 0.0);
}

TEST(LinkTopology, UnevenBondPlansForTheSlowestMember) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    makeBond(sysfs, "reth0 reth1", "100000", "200000");
    const LinkTopology topology = readLinkTopology("mlx5_bond_0", sysfs.root());
    EXPECT_EQ(topology.members, 2u);
    EXPECT_DOUBLE_EQ(topology.member_gbitps, 100.0);
}

TEST(LinkTopology, MissingDeviceOrNameIsSafe) {
    FakeSysfs sysfs;
    ASSERT_FALSE(sysfs.root().empty());
    EXPECT_EQ(readLinkTopology("", sysfs.root()).members, 1u);
    EXPECT_EQ(readLinkTopology("nope", sysfs.root()).members, 1u);
    EXPECT_DOUBLE_EQ(readLinkTopology("nope", sysfs.root()).member_gbitps, 0.0);
}
