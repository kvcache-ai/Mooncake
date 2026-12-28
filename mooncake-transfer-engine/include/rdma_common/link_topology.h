// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

// Member ports and per-member line rate of an RDMA device, read from sysfs.
//
// A bonded RoCE device exposes one netdev per physical port under
// device/net/, and that netdev's master carries the slave list. On a two-port
// bond: mlx5_bond_0 -> device/net/reth0, reth0/master -> bond0,
// bond0/bonding/slaves -> "reth0 reth1", each slave 200000 Mb/s while the
// master reads 400000. The lane model needs the member rate, not the master's,
// because one queue pair is pinned to one member.
//
// Devices without that layout (eRDMA/iWARP, virtual functions) simply report
// one member and no rate; the caller then falls back to the verbs port rate.
// Nothing here parses a device name or matches a vendor.

#include <dirent.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <cstdint>
#include <string>
#include <vector>

namespace mooncake::rdma {

struct LinkTopology {
    // Member ports behind this device. One when there is no bond.
    uint32_t members = 1;
    // Line rate of one member in Gbit/s; 0 when sysfs does not report it.
    double member_gbitps = 0.0;
    bool bonded = false;
    // Member interface names, in sysfs order. Empty when the device has no
    // netdev. Callers that attribute a queue pair read these counters; the
    // names are whatever the kernel published, not a device-specific list.
    std::vector<std::string> slaves;
};

namespace link_topology_detail {

inline std::string readFirstLine(const std::string &path) {
    std::FILE *file = std::fopen(path.c_str(), "r");
    if (!file) return {};
    char buf[512] = {0};
    const char *got = std::fgets(buf, sizeof(buf), file);
    std::fclose(file);
    if (!got) return {};
    std::string line(buf);
    while (!line.empty() && (line.back() == '\n' || line.back() == '\r'))
        line.pop_back();
    return line;
}

inline std::vector<std::string> splitWords(const std::string &text) {
    std::vector<std::string> words;
    size_t i = 0;
    while (i < text.size()) {
        while (i < text.size() && (text[i] == ' ' || text[i] == '\t')) ++i;
        const size_t start = i;
        while (i < text.size() && text[i] != ' ' && text[i] != '\t') ++i;
        if (i > start) words.push_back(text.substr(start, i - start));
    }
    return words;
}

inline std::string firstEntry(const std::string &dir) {
    DIR *handle = ::opendir(dir.c_str());
    if (!handle) return {};
    std::string found;
    while (dirent *entry = ::readdir(handle)) {
        const std::string name(entry->d_name);
        if (name == "." || name == "..") continue;
        found = name;
        break;
    }
    ::closedir(handle);
    return found;
}

inline std::string baseName(const std::string &path) {
    const size_t slash = path.find_last_of('/');
    return slash == std::string::npos ? path : path.substr(slash + 1);
}

// sysfs reports Mb/s, and -1 when the driver does not know the rate.
inline double speedGbitps(const std::string &path) {
    const std::string text = readFirstLine(path);
    if (text.empty()) return 0.0;
    const long mbps = std::strtol(text.c_str(), nullptr, 10);
    return mbps > 0 ? static_cast<double>(mbps) / 1000.0 : 0.0;
}

}  // namespace link_topology_detail

inline LinkTopology readLinkTopology(const std::string &ib_device,
                                     const std::string &sysfs_root = "/sys") {
    namespace detail = link_topology_detail;
    LinkTopology topology;
    if (ib_device.empty()) return topology;

    const std::string netdev = detail::firstEntry(
        sysfs_root + "/class/infiniband/" + ib_device + "/device/net");
    if (netdev.empty()) return topology;

    const std::string net_root = sysfs_root + "/class/net/";
    char target[4096] = {0};
    const ssize_t len = ::readlink((net_root + netdev + "/master").c_str(),
                                   target, sizeof(target) - 1);
    std::vector<std::string> slaves;
    if (len > 0) {
        target[len] = '\0';
        const std::string master = detail::baseName(target);
        slaves = detail::splitWords(
            detail::readFirstLine(net_root + master + "/bonding/slaves"));
    }

    if (slaves.size() >= 2) {
        topology.bonded = true;
        topology.members = static_cast<uint32_t>(slaves.size());
        topology.slaves = slaves;
        // The slowest member sets what one queue pair can be asked to carry;
        // an uneven bond must not be planned as if every leg were the fastest.
        double slowest = 0.0;
        for (const std::string &slave : slaves) {
            const double rate =
                detail::speedGbitps(net_root + slave + "/speed");
            if (rate <= 0.0) continue;
            if (slowest == 0.0 || rate < slowest) slowest = rate;
        }
        topology.member_gbitps = slowest;
        return topology;
    }

    topology.slaves.push_back(netdev);
    topology.member_gbitps = detail::speedGbitps(net_root + netdev + "/speed");
    return topology;
}

}  // namespace mooncake::rdma
