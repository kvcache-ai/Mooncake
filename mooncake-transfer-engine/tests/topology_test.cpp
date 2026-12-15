#include "topology.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <cstdlib>
#include <functional>
#include <set>
#include <string>
#include <thread>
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

// A transfer picks its local NIC from the local topology and its peer NIC
// from the peer's, turn about. Each topology must still visit every equally
// ranked device instead of taking every other turn of a shared counter.
TEST(ToplogyTest, RoundRobinTurnIsPerTopology) {
    ASSERT_EQ(::setenv("MC_PATH_ROUNDROBIN", "1", 1), 0);
    mooncake::Topology local, peer;
    ::unsetenv("MC_PATH_ROUNDROBIN");
    const std::string json = R"({"cpu:0":[["a","b","c","d"],[]]})";
    ASSERT_EQ(local.parse(json), 0);
    ASSERT_EQ(peer.parse(json), 0);

    std::set<int> local_seen, peer_seen;
    for (int i = 0; i < 8; ++i) {
        local_seen.insert(local.selectDevice("cpu:0"));
        peer_seen.insert(peer.selectDevice("cpu:0"));
    }
    EXPECT_EQ(local_seen.size(), 4u);
    EXPECT_EQ(peer_seen.size(), 4u);
}

// Submitting threads share one topology's turn, so their first picks do not
// all land on the same device.
TEST(ToplogyTest, RoundRobinTurnIsSharedAcrossThreads) {
    ASSERT_EQ(::setenv("MC_PATH_ROUNDROBIN", "1", 1), 0);
    mooncake::Topology topology;
    ::unsetenv("MC_PATH_ROUNDROBIN");
    ASSERT_EQ(topology.parse(R"({"cpu:0":[["a","b","c","d"],[]]})"), 0);

    std::vector<int> picks(4);
    std::vector<std::thread> threads;
    for (size_t i = 0; i < picks.size(); ++i)
        threads.emplace_back(
            [&, i] { picks[i] = topology.selectDevice("cpu:0"); });
    for (auto &thread : threads) thread.join();
    EXPECT_EQ(std::set<int>(picks.begin(), picks.end()).size(), 4u);
}

// A refreshed copy of a peer's topology, as installed on every fetch when the
// metadata cache is off, continues the old one's turn.
TEST(ToplogyTest, InheritedRoundRobinTurnContinues) {
    ASSERT_EQ(::setenv("MC_PATH_ROUNDROBIN", "1", 1), 0);
    mooncake::Topology old_topology;
    const std::string json = R"({"cpu:0":[["a","b","c","d"],[]]})";
    ASSERT_EQ(old_topology.parse(json), 0);
    std::set<int> seen;
    seen.insert(old_topology.selectDevice("cpu:0"));
    for (int i = 0; i < 3; ++i) {
        mooncake::Topology fetched;
        ASSERT_EQ(fetched.parse(json), 0);
        fetched.inheritSelectionTurn(old_topology);
        seen.insert(fetched.selectDevice("cpu:0"));
        old_topology = fetched;
    }
    ::unsetenv("MC_PATH_ROUNDROBIN");
    EXPECT_EQ(seen.size(), 4u);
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

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
