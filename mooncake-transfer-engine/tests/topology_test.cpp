#include "topology.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <cstdlib>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include "config.h"
#include "cuda_alike.h"
#include "transfer_metadata.h"
#include "memory_location.h"

TEST(ToplogyTest, GetTopologyMatrix) {
    mooncake::Topology topology;
    topology.discover();
    std::string json_str = topology.toString();
    LOG(INFO) << json_str;
    topology.clear();
    topology.parse(json_str);
    ASSERT_EQ(topology.toString(), json_str);
}

TEST(ToplogyTest, DiscoverWithMcTeFilters) {
    ASSERT_EQ(::setenv("MC_TE_FILTERS", "erdma_0", 1), 0);
    mooncake::Topology topology;
    EXPECT_EQ(topology.discover(), 0);
    ::unsetenv("MC_TE_FILTERS");
}

TEST(ToplogyTest, TestEmpty) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]],\"cpu:1\" "
        ": [[\"erdma_1\"],[\"erdma_0\"]]}";
    topology.clear();
    topology.parse(json_str);
    ASSERT_TRUE(!topology.empty());
}

TEST(ToplogyTest, TestHcaList) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_0\"]],\"cpu:1\" "
        ": [[\"erdma_0\"],[\"erdma_0\"]]}";
    topology.clear();
    topology.parse(json_str);
    ASSERT_EQ(topology.getHcaList().size(), static_cast<size_t>(1));
    std::set<std::string> HcaList = {"erdma_0"};
    for (auto &hca : topology.getHcaList()) {
        ASSERT_TRUE(HcaList.count(hca));
    }
}

TEST(ToplogyTest, TestHcaListSize) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]],\"cpu:1\" "
        ": [[\"erdma_2\"],[\"erdma_3\"]]}";
    topology.clear();
    topology.parse(json_str);
    ASSERT_EQ(topology.getHcaList().size(), static_cast<size_t>(4));
}

TEST(ToplogyTest, TestHcaList2) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]],\"cpu:1\" "
        ": [[\"erdma_1\"],[\"erdma_0\"]]}";
    topology.clear();
    topology.parse(json_str);
    ASSERT_EQ(topology.getHcaList().size(), static_cast<size_t>(2));
    std::set<std::string> HcaList = {"erdma_0", "erdma_1"};
    for (auto &hca : topology.getHcaList()) {
        ASSERT_TRUE(HcaList.count(hca));
    }
}

// resolve() must number HCAs from the contents of the matrix, never from the
// order its entries happen to sit in matrix_ (an unordered_map, so that order
// follows insertion).  A device index is not private to one process: a peer
// rebuilds this matrix with parse() and then indexes the device and rkey arrays
// we published with the numbers *its* resolve() produced, so both ends have to
// derive the same numbering or every affinity preference is silently defeated
// on the remote side.
//
// Reversing the JSON text alone cannot catch a regression here -- jsoncpp
// returns getMemberNames() sorted, so parse() inserts in the same order either
// way.  What does catch it is pinning the numbering to the sorted keys: with
// `for (auto &entry : matrix_)` the walk order of these six keys is not their
// sort order, and the expectation below fails.
TEST(ToplogyTest, TestHcaNumberingIndependentOfInsertionOrder) {
    auto entry = [](const std::string &location, const std::string &hca) {
        return "\"" + location + "\" : [[\"" + hca + "\"],[]]";
    };
    const std::vector<std::pair<std::string, std::string>> entries = {
        {"cpu:0", "erdma_0"},    {"cpu:1", "erdma_1"},
        {"cuda:0", "erdma_2"},   {"cuda:1", "erdma_3"},
        {"neuron:0", "erdma_4"}, {"neuron:1", "erdma_5"}};

    // Same matrix, members emitted in sorted and in reverse-sorted order.
    std::string forward, reverse;
    for (size_t i = 0; i < entries.size(); ++i) {
        const auto &e = entries[i];
        const auto &r = entries[entries.size() - 1 - i];
        forward += (i ? "," : "") + entry(e.first, e.second);
        reverse += (i ? "," : "") + entry(r.first, r.second);
    }

    // entries is in sorted key order, so its HCAs are the expected numbering.
    std::vector<std::string> expected;
    for (const auto &e : entries) expected.push_back(e.second);

    mooncake::Topology from_forward, from_reverse;
    ASSERT_EQ(from_forward.parse("{" + forward + "}"), 0);
    ASSERT_EQ(from_reverse.parse("{" + reverse + "}"), 0);
    EXPECT_EQ(from_forward.getHcaList(), expected);
    EXPECT_EQ(from_reverse.getHcaList(), expected);

    // The same contract, stated the way a peer consumes it: the index handed
    // out for a location must be the position of that location's NIC in the
    // published device list.
    for (size_t i = 0; i < entries.size(); ++i) {
        EXPECT_EQ(from_forward.selectDevice(entries[i].first),
                  static_cast<int>(i))
            << entries[i].first;
    }
}

TEST(ToplogyTest, TestMatrix) {
    mooncake::Topology topology;
    std::string json_str = "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]]}";
    topology.clear();
    topology.parse(json_str);
    auto matrix = topology.getMatrix();
    ASSERT_TRUE(matrix.size() == 1);
    ASSERT_TRUE(matrix.count("cpu:0"));
}

TEST(ToplogyTest, TestSelectDevice) {
    mooncake::Topology topology;
    std::string json_str = "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]]}";
    topology.clear();
    topology.parse(json_str);
    std::set<int> items = {0, 1};
    int device;
    device = topology.selectDevice("cpu:0", 2);
    ASSERT_TRUE(items.count(device));
    items.erase(device);
    device = topology.selectDevice("cpu:0", 1);
    ASSERT_TRUE(items.count(device));
    items.erase(device);
    ASSERT_TRUE(items.empty());
}

TEST(ToplogyTest, GetDeviceIndexDoesNotApplyFallback) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"mlx5_0\"],[]],"
        "\"cpu:1\" : [[\"mlx5_1\"],[]]}";
    topology.clear();
    ASSERT_EQ(topology.parse(json_str), 0);

    const int local = topology.getDeviceIndex("cpu:0", "mlx5_0");
    const int remote = topology.getDeviceIndex("cpu:1", "mlx5_1");
    ASSERT_GE(local, 0);
    ASSERT_GE(remote, 0);
    EXPECT_EQ(topology.getDeviceIndex("cpu:0", "mlx5_1"), ERR_DEVICE_NOT_FOUND);
    EXPECT_EQ(topology.getDeviceIndex(mooncake::kWildcardLocation, "mlx5_1"),
              remote);
    EXPECT_EQ(topology.getDeviceIndex("cpu:0", "does_not_exist"),
              ERR_DEVICE_NOT_FOUND);

    ASSERT_EQ(topology.disableDevice("mlx5_1"), 0);
    EXPECT_EQ(topology.getDeviceIndex(mooncake::kWildcardLocation, "mlx5_1"),
              ERR_DEVICE_NOT_FOUND);
}

TEST(ToplogyTest, TestSelectDeviceAny) {
    mooncake::Topology topology;
    std::string json_str = "{\"cpu:0\" : [[\"erdma_0\"],[\"erdma_1\"]]}";
    topology.clear();
    topology.parse(json_str);
    std::set<int> items = {0, 1};
    int device;
    device = topology.selectDevice(mooncake::kWildcardLocation, 2);
    ASSERT_TRUE(items.count(device));
    items.erase(device);
    device = topology.selectDevice(mooncake::kWildcardLocation, 1);
    ASSERT_TRUE(items.count(device));
    items.erase(device);
    ASSERT_TRUE(items.empty());
}

TEST(ToplogyTest, TestSelectDeviceEmptyEntry) {
    mooncake::Topology topology;
    std::string json_str = "{\"gpu:0\" : [[],[]]}";
    topology.clear();
    ASSERT_EQ(topology.parse(json_str), 0);

    ASSERT_EQ(topology.selectDevice("gpu:0", 0), ERR_DEVICE_NOT_FOUND);
    ASSERT_EQ(topology.selectDevice("gpu:0", 1), ERR_DEVICE_NOT_FOUND);
}

TEST(ToplogyTest, TestDisableOnlyPreferredDeviceLeavesNoSelection) {
    mooncake::Topology topology;
    std::string json_str = "{\"gpu:0\" : [[\"mlx5_2\"],[]]}";
    topology.clear();
    ASSERT_EQ(topology.parse(json_str), 0);
    ASSERT_EQ(topology.selectDevice("gpu:0", 0), 0);

    ASSERT_EQ(topology.disableDevice("mlx5_2"), 0);
    ASSERT_EQ(topology.selectDevice("gpu:0", 0), ERR_DEVICE_NOT_FOUND);
    ASSERT_EQ(topology.selectDevice("gpu:0", 1), ERR_DEVICE_NOT_FOUND);
}

TEST(ToplogyTest, TestDisableDeviceRemovesLocalHcaAffinityCandidate) {
    mooncake::Topology topology;
    std::string json_str =
        "{\"cpu:0\" : [[\"mlx5_1\"],[\"mlx5_2\"]],"
        "\"cpu:1\" : [[\"mlx5_2\"],[\"mlx5_1\"]]}";
    topology.clear();
    ASSERT_EQ(topology.parse(json_str), 0);

    const auto &hca_list = topology.getHcaList();
    auto disabled_iter = std::find(hca_list.begin(), hca_list.end(), "mlx5_2");
    ASSERT_NE(disabled_iter, hca_list.end());
    const int disabled_index =
        static_cast<int>(std::distance(hca_list.begin(), disabled_iter));

    ASSERT_EQ(topology.disableDevice("mlx5_2"), 0);
    ASSERT_NE(topology.selectDeviceByLocalHca("cpu:0", "mlx5_2", 0),
              disabled_index);
}

// HCA peer affinity must key off GPU_PREFIX (cuda:/hip:/...), not a
// hardcoded "cuda:" string — otherwise USE_HIP builds never resolve affinity
// for discovered hip:N topology entries.
TEST(ToplogyTest, HcaPeerAffinityAppliesToGpuPrefixEntries) {
    auto &cfg = mooncake::globalConfig();
    const bool old_enable = cfg.enable_hca_peer_affinity;
    const auto old_map = cfg.nic_peer_affinity;
    cfg.enable_hca_peer_affinity = true;
    cfg.nic_peer_affinity = {{"L", {"P0"}}};

    const std::string gpu_loc = GPU_PREFIX + "0";
    const std::string json_str = "{\"" + gpu_loc + "\" : [[\"P0\",\"P1\"],[]]}";

    mooncake::Topology topology;
    ASSERT_EQ(topology.parse(json_str), 0);
    ASSERT_EQ(topology.getHcaList().size(), static_cast<size_t>(2));
    ASSERT_EQ(topology.getHcaList()[0], "P0");

    std::unordered_map<int, int> hist;
    for (int i = 0; i < 64; ++i) {
        int id = topology.selectDeviceByLocalHca(gpu_loc, "L", 0);
        hist[id]++;
    }

    cfg.enable_hca_peer_affinity = old_enable;
    cfg.nic_peer_affinity = old_map;

    ASSERT_EQ(hist.size(), static_cast<size_t>(1));
    EXPECT_EQ(hist[0], 64) << "peer affinity should pin " << gpu_loc
                           << " to P0 for local HCA L";
}

static const std::string kTwoNicTopologyJson =
    "{\"cpu:0\" : [[\"mlx5_0\"],[\"mlx5_1\"]],"
    "\"cpu:1\" : [[\"mlx5_1\"],[\"mlx5_0\"]]}";

TEST(ToplogyTest, ParseWithEmptyDeviceFilterKeepsAllDevices) {
    mooncake::Topology unfiltered;
    ASSERT_EQ(unfiltered.parse(kTwoNicTopologyJson), 0);
    mooncake::Topology filtered;
    ASSERT_EQ(filtered.parse(kTwoNicTopologyJson, {}), 0);
    EXPECT_TRUE(filtered == unfiltered);
}

TEST(ToplogyTest, ParseWithDeviceFilterKeepsOnlyListedDevices) {
    mooncake::Topology topology;
    // mlx5_9 is not in the JSON and is ignored.
    ASSERT_EQ(topology.parse(kTwoNicTopologyJson, {"mlx5_0", "mlx5_9"}), 0);

    const auto matrix = topology.getMatrix();
    EXPECT_EQ(matrix.at("cpu:0").preferred_hca,
              (std::vector<std::string>{"mlx5_0"}));
    EXPECT_TRUE(matrix.at("cpu:0").avail_hca.empty());
    EXPECT_TRUE(matrix.at("cpu:1").preferred_hca.empty());
    EXPECT_EQ(matrix.at("cpu:1").avail_hca,
              (std::vector<std::string>{"mlx5_0"}));
    EXPECT_EQ(topology.getHcaList(), (std::vector<std::string>{"mlx5_0"}));
}

TEST(ToplogyTest, ParseWithDeviceFilterPreservesOrderAndClass) {
    mooncake::Topology topology;
    const std::string json_str =
        "{\"cpu:0\" : [[\"mlx5_3\",\"mlx5_10\",\"mlx5_2\"],"
        "[\"mlx5_0\",\"mlx5_4\"]]}";
    // Matching is by exact name: mlx5_1 does not select mlx5_10.
    ASSERT_EQ(
        topology.parse(json_str, {"mlx5_2", "mlx5_0", "mlx5_3", "mlx5_1"}), 0);

    const auto entry = topology.getMatrix().at("cpu:0");
    EXPECT_EQ(entry.preferred_hca,
              (std::vector<std::string>{"mlx5_3", "mlx5_2"}));
    EXPECT_EQ(entry.avail_hca, (std::vector<std::string>{"mlx5_0"}));
}

TEST(ToplogyTest, ParseWithDeviceFilterMatchingNothing) {
    mooncake::Topology topology;
    ASSERT_EQ(topology.parse(kTwoNicTopologyJson, {"mlx5_9"}), 0);
    EXPECT_TRUE(topology.getHcaList().empty());
    EXPECT_TRUE(topology.empty());
}

namespace {
int hcaIndex(const mooncake::Topology &topology, const std::string &name) {
    return topology.getDeviceIndex(mooncake::kWildcardLocation, name);
}

std::function<bool(int)> rejecting(const mooncake::Topology &topology,
                                   std::set<std::string> names) {
    std::set<int> rejected;
    for (const auto &name : names) rejected.insert(hcaIndex(topology, name));
    return [rejected](int device_id) { return rejected.count(device_id) == 0; };
}
}  // namespace

// `device_filter` drops devices before the selection rule applies: retry 0
// picks among the accepted preferred HCAs (or accepted available ones when none
// is left), and a positive retry indexes the accepted preferred + available
// list.
TEST(ToplogyTest, SelectDeviceFilterDropsRejectedDevices) {
    mooncake::Topology topology;
    ASSERT_EQ(topology.parse(R"({"cpu:0":[["a","b","c"],["d","e"]]})"), 0);
    const auto filter = rejecting(topology, {"b", "d"});

    std::set<int> seen;
    for (int i = 0; i < 200; ++i)
        seen.insert(topology.selectDevice("cpu:0", 0, filter));
    EXPECT_EQ(seen, (std::set<int>{hcaIndex(topology, "a"),
                                   hcaIndex(topology, "c")}));

    const std::vector<std::string> order = {"a", "c", "e"};
    for (int retry = 1; retry <= 6; ++retry) {
        EXPECT_EQ(topology.selectDevice("cpu:0", retry, filter),
                  hcaIndex(topology, order[(retry - 1) % order.size()]))
            << retry;
    }

    const auto accept_only_e = rejecting(topology, {"a", "b", "c", "d"});
    EXPECT_EQ(topology.selectDevice("cpu:0", 0, accept_only_e),
              hcaIndex(topology, "e"));
}

// Round-robin first attempts cycle through the accepted devices only.
TEST(ToplogyTest, SelectDeviceFilterRoundRobinCyclesAcceptedDevices) {
    ASSERT_EQ(::setenv("MC_PATH_ROUNDROBIN", "1", 1), 0);
    mooncake::Topology topology;
    ::unsetenv("MC_PATH_ROUNDROBIN");
    ASSERT_EQ(topology.parse(R"({"cpu:0":[["a","b","c"],[]]})"), 0);
    const auto filter = rejecting(topology, {"b"});
    const std::set<int> accepted = {hcaIndex(topology, "a"),
                                    hcaIndex(topology, "c")};
    int previous = topology.selectDevice("cpu:0", 0, filter);
    ASSERT_TRUE(accepted.count(previous));
    for (int i = 0; i < 8; ++i) {
        const int device_id = topology.selectDevice("cpu:0", 0, filter);
        ASSERT_TRUE(accepted.count(device_id)) << i;
        EXPECT_NE(device_id, previous) << i;
        previous = device_id;
    }
    // A selection that finds no accepted device does not advance the turn.
    const auto accept_none = [](int) { return false; };
    ASSERT_EQ(topology.selectDevice("cpu:0", 0, accept_none),
              ERR_ADDRESS_NOT_REGISTERED);
    EXPECT_NE(topology.selectDevice("cpu:0", 0, filter), previous);
}

TEST(ToplogyTest, SelectDeviceFilterTellsEmptyFromAbsent) {
    mooncake::Topology topology;
    ASSERT_EQ(topology.parse(R"({"cpu:0":[["a"],["b"]]})"), 0);
    const auto accept_none = [](int) { return false; };
    for (int retry : {0, 1, 3}) {
        EXPECT_EQ(topology.selectDevice("cpu:0", retry, accept_none),
                  ERR_ADDRESS_NOT_REGISTERED)
            << retry;
        EXPECT_EQ(topology.selectDevice("cpu:9", retry, accept_none),
                  ERR_DEVICE_NOT_FOUND)
            << retry;
    }
}

TEST(ToplogyTest, SelectDeviceAcceptingEveryDeviceIsUnchanged) {
    mooncake::Topology topology;
    ASSERT_EQ(topology.parse(R"({"cpu:0":[["a","b"],["c"]]})"), 0);
    const auto accept_all = [](int) { return true; };
    const std::vector<std::string> order = {"a", "b", "c"};
    for (int retry = 1; retry <= 9; ++retry) {
        const int expected =
            hcaIndex(topology, order[(retry - 1) % order.size()]);
        EXPECT_EQ(topology.selectDevice("cpu:0", retry), expected) << retry;
        EXPECT_EQ(topology.selectDevice("cpu:0", retry, accept_all), expected)
            << retry;
    }
    const std::set<int> preferred = {hcaIndex(topology, "a"),
                                     hcaIndex(topology, "b")};
    for (int i = 0; i < 32; ++i) {
        EXPECT_TRUE(preferred.count(topology.selectDevice("cpu:0", 0)));
        EXPECT_TRUE(
            preferred.count(topology.selectDevice("cpu:0", 0, accept_all)));
    }
}

// With a peer-affinity mapping, filtering never widens the candidates to the
// rest of the entry.
TEST(ToplogyTest, SelectDeviceByLocalHcaFilterStaysInMapping) {
    auto &cfg = mooncake::globalConfig();
    const bool old_enable = cfg.enable_hca_peer_affinity;
    const auto old_map = cfg.nic_peer_affinity;
    cfg.enable_hca_peer_affinity = true;
    cfg.nic_peer_affinity = {{"L", {"P0"}}};
    const std::string gpu_loc = GPU_PREFIX + "0";
    mooncake::Topology topology;
    const int rc =
        topology.parse("{\"" + gpu_loc + "\" : [[\"P0\",\"P1\"],[]]}");
    cfg.enable_hca_peer_affinity = old_enable;
    cfg.nic_peer_affinity = old_map;
    ASSERT_EQ(rc, 0);

    const auto filter = rejecting(topology, {"P0"});
    for (int retry : {0, 1, 2, 3}) {
        EXPECT_EQ(topology.selectDeviceByLocalHca(gpu_loc, "L", retry, filter),
                  ERR_ADDRESS_NOT_REGISTERED)
            << retry;
        EXPECT_EQ(
            topology.selectDeviceByLocalHca(gpu_loc, "other", retry, filter),
            hcaIndex(topology, "P1"))
            << retry;
    }
}

TEST(ToplogyTest, BuildCudaTopologyEntryPrefersDataDirectOnlyWhenCrossRoot) {
    int dd_queries = 0;
    const std::map<std::string, std::string> dd_roots = {
        {"nic_a", "pci0010:00"},
        {"nic_b", "pci0011:00"},
        {"nic_remote", "pci0011:00"},
    };
    const auto lookup_dd = [&]() -> const std::map<std::string, std::string> & {
        ++dd_queries;
        return dd_roots;
    };

    // Shared PCI root: skips Data Direct lookup and selects minimum distance.
    const std::vector<mooncake::CudaHcaCandidate> shared_root = {
        {"nic_a", "pci0000:00", 4, true},
        {"nic_b", "pci0000:00", 8, true},
    };
    const auto shared = mooncake::buildCudaTopologyEntry(
        "cuda:0", "pci0000:00", shared_root, lookup_dd);
    EXPECT_EQ(dd_queries, 0);
    EXPECT_EQ(shared.preferred_hca, (std::vector<std::string>{"nic_a"}));
    EXPECT_EQ(shared.avail_hca, (std::vector<std::string>{"nic_b"}));

    // Empty candidate list and unknown roots skip Data Direct lookup.
    const auto empty =
        mooncake::buildCudaTopologyEntry("cuda:0", "pci0011:00", {}, lookup_dd);
    EXPECT_EQ(dd_queries, 0);
    EXPECT_TRUE(empty.preferred_hca.empty());
    EXPECT_TRUE(empty.avail_hca.empty());

    const std::vector<mooncake::CudaHcaCandidate> unknown_hca_root = {
        {"aux_0", "", 4, true},
        {"nic_b", "pci0001:00", 6, true},
    };
    const auto unknown_hca = mooncake::buildCudaTopologyEntry(
        "cuda:0", "pci0011:00", unknown_hca_root, lookup_dd);
    EXPECT_EQ(dd_queries, 0);
    EXPECT_EQ(unknown_hca.preferred_hca, (std::vector<std::string>{"aux_0"}));
    EXPECT_EQ(unknown_hca.avail_hca, (std::vector<std::string>{"nic_b"}));

    // Separate PCI roots: Data Direct breaks same-NUMA ties, beats a shallower
    // non-paired RNIC, respects NUMA filtering, and keeps others in avail_hca.
    const std::vector<mooncake::CudaHcaCandidate> separate_roots = {
        {"aux_0", "pci0002:00", 4, true},
        {"nic_a", "pci0000:00", 6, true},
        {"nic_b", "pci0001:00", 6, true},
        {"nic_remote", "pci0003:00", 6, false},
    };
    const auto empty_gpu = mooncake::buildCudaTopologyEntry(
        "cuda:0", "", separate_roots, lookup_dd);
    EXPECT_EQ(dd_queries, 0);
    EXPECT_EQ(empty_gpu.preferred_hca, (std::vector<std::string>{"aux_0"}));

    const auto paired = mooncake::buildCudaTopologyEntry(
        "cuda:0", "pci0011:00", separate_roots, lookup_dd);
    EXPECT_EQ(dd_queries, 1);
    EXPECT_EQ(paired.preferred_hca, (std::vector<std::string>{"nic_b"}));
    EXPECT_EQ(paired.avail_hca,
              (std::vector<std::string>{"aux_0", "nic_a", "nic_remote"}));

    // Separate PCI roots with no Data Direct match: falls back to pci_distance.
    const auto fallback = mooncake::buildCudaTopologyEntry(
        "cuda:0", "pci0099:00", separate_roots, lookup_dd);
    EXPECT_EQ(fallback.preferred_hca, (std::vector<std::string>{"aux_0"}));
    EXPECT_EQ(fallback.avail_hca,
              (std::vector<std::string>{"nic_a", "nic_b", "nic_remote"}));
}

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
