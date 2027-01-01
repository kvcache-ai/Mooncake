#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include <gtest/gtest.h>
#include <ylt/struct_pack.hpp>

#include "collective_local_sync.h"

#if defined(__linux__)
#include <fcntl.h>
#include <unistd.h>

#include "shared_segment/host_memfd.h"
#endif

namespace mooncake {
namespace {

// The endpoint sent by a peer that predates the local inbox.
struct LegacyGroupEndpointInfo {
    uint64_t endpoint_epoch = 0;
    uint64_t send_buffer[2] = {};
    uint64_t recv_buffer[2] = {};
    uint64_t send_sync[2] = {};
    uint64_t recv_sync[2] = {};
    uint64_t p2p_credit_region = 0;
    uint64_t p2p_ack_region = 0;
    DeviceGroupEndpoint device_collective;
    struct_pack::compatible<CollectivePeerEndpoint, 20261126> collective_peer;
};

TEST(PgLocalSyncTest, EndpointIsWireCompatible) {
    EXPECT_EQ(struct_pack::get_type_code<LegacyGroupEndpointInfo>(),
              struct_pack::get_type_code<GroupEndpointInfo>());
    LegacyGroupEndpointInfo old;
    old.endpoint_epoch = 7;
    old.recv_sync[1] = 123;
    old.collective_peer.emplace().host_id = "host";
    auto current = struct_pack::deserialize<GroupEndpointInfo>(
        struct_pack::serialize(old));
    ASSERT_TRUE(current);
    EXPECT_FALSE(current->collective_local_sync);
    EXPECT_EQ(current->collective_peer, old.collective_peer);
    EXPECT_EQ(current->recv_sync[1], old.recv_sync[1]);

    GroupView view;
    view.members.resize(2);
    view.members[0].endpoint = *current;
    current->collective_local_sync = CollectiveLocalSyncEndpoint{
        .region_bytes = 20480, .instance_id = 17, .handle = "handle"};
    view.members[1].endpoint = *current;
    auto decoded =
        struct_pack::deserialize<GroupView>(struct_pack::serialize(view));
    ASSERT_TRUE(decoded);
    EXPECT_EQ(*decoded, view);

    auto legacy = struct_pack::deserialize<LegacyGroupEndpointInfo>(
        struct_pack::serialize(*current));
    ASSERT_TRUE(legacy);
    EXPECT_EQ(legacy->endpoint_epoch, old.endpoint_epoch);
    EXPECT_EQ(legacy->recv_sync[1], old.recv_sync[1]);
    EXPECT_EQ(legacy->collective_peer, old.collective_peer);
}

#if defined(__linux__)
class LocalSyncTest : public testing::Test {
   protected:
    static constexpr InGroupRank kSender = kMaxNumRanks - 1;
    static constexpr InGroupRank kReceiver = 0;
    CollectiveLocalSync sender;
    CollectiveLocalSync receiver;
    CollectiveLocalSyncEndpoint endpoint;
    host_memfd::ParsedHandle parsed;

    void SetUp() override {
        const int fd = host_memfd::CreateAnonymousMemFd();
        if (fd < 0) GTEST_SKIP() << "memfd_create unavailable";
        close(fd);
        if (host_memfd::LocalBootId().empty()) GTEST_SKIP() << "no boot id";

        sender.initialize(kSender);
        receiver.initialize(kReceiver);
        ASSERT_TRUE(sender.hasLocalInbox());
        ASSERT_TRUE(receiver.localEndpoint());
        endpoint = *receiver.localEndpoint();
        ASSERT_TRUE(host_memfd::ParseLocalHandle(endpoint.handle, parsed));
    }
};

TEST_F(LocalSyncTest, FlagsKeepHalvesSetsAndSendersSeparate) {
    const auto page = sysconf(_SC_PAGESIZE);
    ASSERT_GT(page, 0);
    EXPECT_EQ(endpoint.region_bytes,
              (sizeof(LocalFlagInbox) + page - 1) / page * page);
    EXPECT_EQ(parsed.owner_pid, getpid());
    EXPECT_NE(parsed.inode, 0);
    EXPECT_EQ(parsed.boot_id, host_memfd::LocalBootId());
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    ASSERT_TRUE(receiver.bindPeer(kReceiver, 2, 3, endpoint));
    auto flag = [](int half, int set) {
        const uint64_t index = 2 * half + set;
        return SyncFlag{{0x100000001ULL + index, 0x200000001ULL + index}};
    };
    for (int half = 0; half < 2; ++half) {
        for (int set = 0; set < 2; ++set) {
            EXPECT_EQ(receiver.loadFlagWord(half, set, kSender, half), 0);
            sender.publishFlag(kReceiver, half, set, flag(half, set));
        }
    }
    receiver.publishFlag(kReceiver, 0, 0, flag(1, 1));
    for (int half = 0; half < 2; ++half) {
        for (int set = 0; set < 2; ++set) {
            const auto expected = flag(half, set);
            EXPECT_EQ(receiver.loadFlagWord(half, set, kSender, half),
                      expected.words[half]);
            receiver.clearFlagWord(half, set, kSender);
            EXPECT_EQ(receiver.loadFlagWord(half, set, kSender, half), 0);
            EXPECT_EQ(receiver.loadFlagWord(half, set, kSender, 1 - half),
                      expected.words[1 - half]);
        }
    }
    EXPECT_EQ(receiver.loadFlagWord(0, 0, kReceiver, 0), flag(1, 1).words[0]);
}

TEST_F(LocalSyncTest, RejectsInvalidExports) {
    // Give each invalid descriptor a fresh slot so one rejection cannot
    // prevent the following descriptors from being checked.
    InGroupRank peer = 0;
    auto reject = [&](const CollectiveLocalSyncEndpoint& bad) {
        SCOPED_TRACE(peer);
        EXPECT_FALSE(sender.bindPeer(peer, 2, 3, bad));
        EXPECT_FALSE(sender.canPublish(peer, 2, 3));
        ++peer;
    };
    auto bad = endpoint;
    bad.handle = "invalid";
    reject(bad);
    bad.handle = endpoint.handle + "-another-boot";
    reject(bad);
    bad.handle = parsed.path + ":0:" + parsed.boot_id;
    reject(bad);
    bad.handle = parsed.path + ":" + std::to_string(parsed.inode + 1) + ":" +
                 parsed.boot_id;
    reject(bad);
    bad = endpoint;
    ++bad.version;
    reject(bad);
    bad = endpoint;
    ++bad.instance_id;
    reject(bad);
    bad = endpoint;
    ++bad.region_bytes;
    reject(bad);
    bad.region_bytes = sizeof(LocalFlagInbox) - 1;
    reject(bad);
    // A descriptor agreeing with a truncated file is still too short.
    ASSERT_EQ(truncate(parsed.path.c_str(), bad.region_bytes), 0);
    reject(bad);
}

TEST_F(LocalSyncTest, RejectsInvalidInboxHeader) {
    auto overwrite = [&](off_t offset, auto value) {
        const int fd = open(parsed.path.c_str(), O_RDWR | O_CLOEXEC);
        ASSERT_GE(fd, 0);
        const auto written = pwrite(fd, &value, sizeof(value), offset);
        close(fd);
        ASSERT_EQ(written, static_cast<ssize_t>(sizeof(value)));
    };
    overwrite(offsetof(LocalFlagInbox, version), endpoint.version + 1);
    EXPECT_FALSE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    overwrite(offsetof(LocalFlagInbox, version), endpoint.version);
    overwrite(offsetof(LocalFlagInbox, magic), uint64_t{0});
    EXPECT_FALSE(sender.bindPeer(kReceiver + 1, 2, 3, endpoint));
}

TEST_F(LocalSyncTest, OnlyTheFoundingViewCanAddRoutes) {
    // In-group and global ranks need not agree.
    GroupView view;
    view.rank_order = {3, 0, 2, 1};
    view.members.resize(4);
    std::vector<uint64_t> epochs = {5, 6, 7, 8};
    for (auto& member : view.members) {
        member.status = GroupMemberState::Active;
        member.endpoint.emplace().endpoint_epoch = 11;
    }
    receiver.updatePeers(view, epochs);
    EXPECT_FALSE(receiver.canPublish(0));
    for (auto& member : view.members) {
        member.endpoint->collective_local_sync = endpoint;
    }
    view.status = GroupStatus::BootstrapSyncing;
    receiver.updatePeers(view, epochs);
    for (size_t slot = 0; slot < view.rank_order.size(); ++slot) {
        EXPECT_TRUE(
            receiver.canPublish(slot, 11, epochs[view.rank_order[slot]]));
    }
    view.status = GroupStatus::Ready;
    view.members[0].status = GroupMemberState::Inactive;
    ++view.members[2].endpoint->endpoint_epoch;
    ++epochs[1];
    receiver.updatePeers(view, epochs);
    view.members[0].status = GroupMemberState::Active;
    receiver.updatePeers(view, epochs);
    EXPECT_TRUE(receiver.canPublish(0));
    EXPECT_FALSE(receiver.canPublish(1));
    EXPECT_FALSE(receiver.canPublish(2));
    EXPECT_FALSE(receiver.canPublish(3));
}

TEST_F(LocalSyncTest, FlagRouteDependsOnDataSentToThatPeer) {
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    ASSERT_TRUE(sender.bindPeer(kSender, 4, 5, *sender.localEndpoint()));
    // One chunk used TE for the receiver but no TE payload for self.
    const uint64_t sent = uint64_t{1} << kReceiver;
    EXPECT_FALSE(sender.canPublishFlag(kReceiver, sent, false));
    EXPECT_TRUE(sender.canPublishFlag(kSender, sent, false));
    // Peer copies and payload-free runs can use the very same route.
    EXPECT_TRUE(sender.canPublishFlag(kReceiver, 0, false));
    EXPECT_TRUE(sender.canPublishFlag(kReceiver, sent, true));  // TCP v2
    sender.invalidatePeer(kReceiver);
    EXPECT_FALSE(sender.canPublishFlag(kReceiver, 0, false));
    EXPECT_FALSE(sender.canPublishFlag(kReceiver, sent, true));
}

TEST_F(LocalSyncTest, ActiveReplacementCannotReuseFoundersFlag) {
    GroupView view;
    view.status = GroupStatus::BootstrapSyncing;
    view.auto_deactivate = false;
    view.rank_order = {1, 0};
    view.members.resize(2);
    std::vector<uint64_t> epochs{7, 5};
    for (auto& member : view.members) {
        member.status = GroupMemberState::Active;
        member.endpoint.emplace().endpoint_epoch = 11;
    }
    CollectiveLocalSync peer;
    peer.initialize(1);
    ASSERT_TRUE(peer.localEndpoint());
    view.members[0].endpoint->recv_sync[0] = 0x1000;
    view.members[0].endpoint->collective_local_sync = *peer.localEndpoint();
    view.members[1].endpoint->recv_sync[0] = 0x2000;
    view.members[1].endpoint->collective_local_sync = endpoint;
    receiver.updatePeers(view, epochs);
    peer.updatePeers(view, epochs);
    ASSERT_TRUE(receiver.canPublish(1));
    ASSERT_TRUE(peer.canPublish(kReceiver));

    constexpr uint32_t run = 13;
    const auto old_tag = syncFlagTag(epochs[0], run);
    const auto word = syncFlagWord(old_tag, 23);
    peer.publishFlag(kReceiver, 1, 1, SyncFlag{{word, word}});
    ASSERT_EQ(receiver.loadRunFlag(1, 1, 1, run), word);

    // Same-process re-registration clears endpoint transiently, then
    // republishes the same communicator with bumped epochs. Outgoing local
    // publishes switch to TE, while the already-delivered flag remains valid.
    view.status = GroupStatus::Ready;
    auto saved_ep = *view.members[0].endpoint;
    view.members[0].endpoint = std::nullopt;
    ++epochs[0];
    receiver.updatePeers(view, epochs);
    EXPECT_FALSE(receiver.canPublish(1));
    EXPECT_FALSE(receiver.peerReplaced(1));
    EXPECT_EQ(receiver.loadRunFlag(1, 1, 1, run), word);

    ++saved_ep.endpoint_epoch;
    view.members[0].endpoint = saved_ep;
    receiver.updatePeers(view, epochs);
    EXPECT_FALSE(receiver.canPublish(1));
    EXPECT_FALSE(receiver.peerReplaced(1));
    EXPECT_EQ(receiver.loadRunFlag(1, 1, 1, run + 1), 0u);
    EXPECT_EQ(receiver.loadRunFlag(1, 1, 1, run), word);

    // Snapshot unreplaced founders as a pending run does in IDLE.
    const uint64_t pending_recv_mask = ~receiver.replacedPeersMask();
    ASSERT_NE(pending_recv_mask & (uint64_t{1} << 1), 0u);

    // An actual replacement communicator publishes a different instance_id
    // and recv_sync. New runs started after replacement ignore the founding
    // inbox for slot 1, while a pending run that started before replacement
    // preserves the founding peer's already-delivered flag.
    CollectiveLocalSync replacement;
    replacement.initialize(1);
    ASSERT_TRUE(replacement.localEndpoint());
    ++view.members[0].endpoint->endpoint_epoch;
    view.members[0].endpoint->recv_sync[0] = 0x3000;
    view.members[0].endpoint->collective_local_sync =
        *replacement.localEndpoint();
    ++epochs[0];
    receiver.updatePeers(view, epochs);
    ASSERT_TRUE(view.members[0].isActive());
    EXPECT_TRUE(receiver.canPublish(kReceiver));
    EXPECT_FALSE(receiver.canPublish(1));
    EXPECT_TRUE(receiver.peerReplaced(1));
    EXPECT_EQ((~receiver.replacedPeersMask()) & (uint64_t{1} << 1), 0u);
    ASSERT_TRUE(syncFlagTagIsRun(old_tag, run));
    EXPECT_EQ(receiver.loadRunFlag(1, 1, 1, run), 0u);
    EXPECT_EQ(receiver.loadPendingRunFlag(1, 1, 1, run), word);
}

TEST_F(LocalSyncTest, OneWayImportStillReceivesInFlightFlags) {
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    auto bad = *sender.localEndpoint();
    ++bad.instance_id;
    ASSERT_FALSE(receiver.bindPeer(kSender, 4, 5, bad));
    receiver.retireAll();
    const auto tag = syncFlagTag(5, 2);
    const auto word = syncFlagWord(tag, 17);
    sender.publishFlag(kReceiver, 0, 0, SyncFlag{{word, word}});
    EXPECT_EQ(receiver.loadRunFlag(0, 0, kSender, 2), word);
}

TEST_F(LocalSyncTest, LocalOnlyFailureReportsButSuccessDoesNotHealLink) {
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    ASSERT_TRUE(sender.canPublishFlag(kReceiver, 0, false));
    const auto tag = syncFlagTag(5, 0);
    const auto word = syncFlagWord(tag, 0);
    sender.publishFlag(kReceiver, 0, 0, SyncFlag{{word, word}});
    EXPECT_EQ(sender.loadRunFlag(0, 0, kReceiver, 0), 0u);
    // Only a failed liveness probe turns the missing flag into a failure.
    EXPECT_EQ(reportLink(false, false), LinkEvent::EventType::None);
    EXPECT_EQ(reportLink(true, false), LinkEvent::EventType::Failure);
    EXPECT_EQ(reportLink(false, true), LinkEvent::EventType::Success);
    EXPECT_EQ(reportLink(true, true), LinkEvent::EventType::Failure);
}

TEST_F(LocalSyncTest, RetirementKeepsOnlyInFlightRoutesAlive) {
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    ASSERT_TRUE(sender.bindPeer(kSender, 4, 5, *sender.localEndpoint()));
    EXPECT_FALSE(sender.canPublish(kReceiver, 3, 3));
    EXPECT_FALSE(sender.canPublish(kReceiver, 2, 4));
    ASSERT_TRUE(sender.canPublish(kReceiver, 2, 3));
    sender.invalidatePeer(kReceiver);
    EXPECT_FALSE(sender.canPublish(kReceiver, 2, 3));
    EXPECT_FALSE(sender.bindPeer(kReceiver, 3, 4, endpoint));
    EXPECT_TRUE(sender.canPublish(kSender, 4, 5));
    EXPECT_TRUE(sender.hasLocalInbox());

    sender.retireAll();
    EXPECT_TRUE(sender.isRetired());
    EXPECT_FALSE(sender.canPublish(kSender, 4, 5));
    EXPECT_FALSE(sender.hasLocalInbox());
    // The worker may already have selected the route before retirement.
    sender.publishFlag(kReceiver, 1, 0, SyncFlag{{11, 17}});
    EXPECT_EQ(receiver.loadFlagWord(1, 0, kSender, 1), 17);
}

TEST_F(LocalSyncTest, ClaimedRunPreservesInboxAcrossConcurrentRetirement) {
    std::atomic<uint64_t> half_runs[2]{0, 0};

    // Founding bootstrap resets counts without retiring local sync.
    EXPECT_EQ(resetBufferHalfRun(half_runs[0], false), 0u);
    EXPECT_EQ(resetBufferHalfRun(half_runs[1], false), 0u);

    const auto pre_half0 = claimBufferHalfRun(half_runs[0]);
    EXPECT_EQ(pre_half0.run, 0u);
    EXPECT_FALSE(pre_half0.local_sync_retired);

    // Concurrent admission calls retireAll() before resetting each half.
    // The already-claimed pre-reset run keeps inbox access; half 1 claimed
    // before its own reset also keeps inbox access.
    receiver.retireAll();
    EXPECT_TRUE(receiver.isRetired());
    EXPECT_EQ(resetBufferHalfRun(half_runs[0], true), 1u);

    const auto pre_half1 = claimBufferHalfRun(half_runs[1]);
    EXPECT_EQ(pre_half1.run, 0u);
    EXPECT_FALSE(pre_half1.local_sync_retired);
    EXPECT_EQ(resetBufferHalfRun(half_runs[1], true), 1u);

    // Every post-reset run restarts at 0 with the retirement bit set.
    const auto post_half0 = claimBufferHalfRun(half_runs[0]);
    EXPECT_EQ(post_half0.run, 0u);
    EXPECT_TRUE(post_half0.local_sync_retired);
    const auto post_half0_next = claimBufferHalfRun(half_runs[0]);
    EXPECT_EQ(post_half0_next.run, 1u);
    EXPECT_TRUE(post_half0_next.local_sync_retired);

    // Subsequent admissions strip the high bit and keep retirement sticky.
    EXPECT_EQ(resetBufferHalfRun(half_runs[0], true), 2u);
    const auto after_second = claimBufferHalfRun(half_runs[0]);
    EXPECT_EQ(after_second.run, 0u);
    EXPECT_TRUE(after_second.local_sync_retired);

    // A founding peer still on the old view can still deliver its flag for
    // the pre-reset run into the receiver's inbox.
    ASSERT_TRUE(sender.bindPeer(kReceiver, 2, 3, endpoint));
    const auto tag = syncFlagTag(5, pre_half0.run);
    const auto word = syncFlagWord(tag, 9);
    sender.publishFlag(kReceiver, 0, pre_half0.run % 2, SyncFlag{{word, word}});
    EXPECT_EQ(
        receiver.loadRunFlag(0, pre_half0.run % 2, kSender, pre_half0.run),
        word);
}
#else
TEST(PgLocalSyncTest, UnsupportedHostDoesNotExport) {
    CollectiveLocalSync sync;
    sync.initialize(0);
    EXPECT_FALSE(sync.localEndpoint());
    EXPECT_FALSE(sync.hasLocalInbox());
}
#endif

}  // namespace
}  // namespace mooncake
