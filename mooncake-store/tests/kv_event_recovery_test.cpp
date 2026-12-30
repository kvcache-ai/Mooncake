#include <gtest/gtest.h>

#include <atomic>
#include <future>
#include <latch>
#include <string>

#include "kv_event/kv_event_recovery.h"

namespace mooncake {
namespace {

TEST(KvRecoveryTest, SnapshotCatchesConcurrentChangesAndReplaysOnlyScope) {
    KvEventRecovery journal;
    KvRecoveryRequest req{"a", "p_"};
    const auto fence = [] { return 1u; };
    auto snapshot = journal.Recover(
        req,
        [&](auto emit) {
            EXPECT_TRUE(emit({"stored", "p_old", "cpu", "a", "", ""}));
            journal.Record(1, 1, {{"removed", "p_old", "cpu", "a", "", ""}});
            return true;
        },
        fence);
    ASSERT_TRUE(snapshot);
    ASSERT_TRUE(snapshot->snapshot);
    ASSERT_EQ(snapshot->events.size(), 2u);
    EXPECT_EQ(snapshot->events.back().event_type, "removed");
    req.epoch = snapshot->epoch;
    req.sequence = snapshot->sequence;
    journal.Record(2, 5,
                   {{"stored", "p_x", "cpu", "b", "", ""},
                    {"stored", "other", "cpu", "a", "", ""},
                    {"cleared", "", "", "a", "", ""},
                    {"stored", "p_y", "cpu", "a", "g", "s"}});
    auto delta = journal.Recover(req, [](auto) { return false; }, fence);
    ASSERT_TRUE(delta);
    EXPECT_FALSE(delta->snapshot);
    ASSERT_EQ(delta->events.size(), 2u);
    EXPECT_EQ(delta->events[0].event_type, "cleared");
    EXPECT_EQ(delta->events[1].session_id, "s");
    EXPECT_EQ(delta->sequence, 2u);

    journal.Record(4, 7, {});
    auto reset = journal.Recover(req, [](auto) { return true; }, fence);
    ASSERT_TRUE(reset);
    EXPECT_TRUE(reset->snapshot);
    EXPECT_EQ(reset->sequence, 4u);
    req.sequence = 4;
    req.epoch ^= 1;
    auto restarted = journal.Recover(req, [](auto) { return true; }, fence);
    ASSERT_TRUE(restarted);
    EXPECT_TRUE(restarted->snapshot);
}

TEST(KvRecoveryTest, DoesNotCommitLossDuringScanOrExposeAnotherTenantsPage) {
    KvEventRecovery journal;
    KvRecoveryRequest req{"a", "model_"};
    auto fence = [] { return 1u; };
    EXPECT_FALSE(journal.Recover(
        req,
        [&](auto) {
            journal.Record(2, 1, {});
            return true;
        },
        fence));
    auto page = journal.Recover(
        req,
        [](auto emit) {
            // Exceed one 512 KiB page on both libc++ and libstdc++.
            for (int i = 0; i < 3900; ++i) {
                if (!emit({"stored", "model_" + std::to_string(i), "cpu", "a",
                           "", ""}))
                    return false;
            }
            return true;
        },
        fence);
    ASSERT_TRUE(page);
    ASSERT_GT(page->next_offset, 0u);
    req.snapshot_id = page->snapshot_id;
    req.offset = page->next_offset;
    req.epoch = page->epoch;
    req.sequence = page->sequence;
    auto skip = [](auto) { return false; };
    journal.Record(3, 2, {});
    req.tenant_id = "b";
    EXPECT_FALSE(journal.Recover(req, skip, fence));
    req.tenant_id = "a";
    auto rest = journal.Recover(req, skip, fence);
    ASSERT_TRUE(rest);
    EXPECT_EQ(rest->sequence, 2u);
    EXPECT_EQ(page->events.size() + rest->events.size(), 3900u);
}

TEST(KvRecoveryTest, ExpiredJournalRequiresSnapshotAndProbeNeverScans) {
    KvEventRecovery journal;
    KvRecoveryRequest req{"default", "p"};
    req.probe = true;
    auto fence = [] { return 0u; };
    auto skip = [](auto) { return false; };
    auto head = journal.Recover(req, skip, fence);
    ASSERT_TRUE(head);
    EXPECT_EQ(head->sequence, 0u);
    req.epoch = head->epoch;
    req.probe = false;
    for (uint64_t i = 1; i <= 8193; ++i) journal.Record(i, i, {});
    auto page = journal.Recover(req, [](auto) { return true; }, fence);
    ASSERT_TRUE(page);
    EXPECT_TRUE(page->snapshot);
    EXPECT_EQ(page->sequence, 8193u);
    req.sequence = 8192;
    auto suffix = journal.Recover(req, skip, fence);
    ASSERT_TRUE(suffix);
    EXPECT_FALSE(suffix->snapshot);
    EXPECT_EQ(suffix->sequence, 8193u);
}

TEST(KvRecoveryTest, ConcurrentRoutersShareOneScanAndOneCut) {
    KvEventRecovery journal;
    const KvRecoveryRequest req{"a", "p_"};
    std::atomic<int> scans{0};
    std::latch started(3);
    std::promise<void> release;
    auto gate = release.get_future().share();
    auto router = [&] {
        started.count_down();
        return journal.Recover(
            req,
            [&](auto emit) {
                ++scans;
                gate.wait();
                return emit({"stored", "p_a", "cpu", "a", "", ""});
            },
            [] { return 0u; });
    };
    auto first = std::async(std::launch::async, router);
    auto second = std::async(std::launch::async, router);
    auto third = std::async(std::launch::async, router);
    started.wait();
    release.set_value();
    const auto a = first.get(), b = second.get(), c = third.get();
    ASSERT_TRUE(a && b && c);
    EXPECT_EQ(scans, 1);
    EXPECT_EQ(a->snapshot_id, b->snapshot_id);
    EXPECT_EQ(a->snapshot_id, c->snapshot_id);
    EXPECT_EQ(a->events.size(), 1u);
    EXPECT_EQ(b->events.size(), 1u);
    EXPECT_EQ(c->events.size(), 1u);
}

TEST(KvRecoveryTest, SharedSnapshotReplaysThroughEachReadersOwnCut) {
    KvEventRecovery journal;
    KvRecoveryRequest req{"a", "p_"};
    int scans = 0;
    auto scan = [&](auto emit) {
        ++scans;
        for (int i = 0; i < 3900; ++i) {
            if (!emit({"stored", "p_" + std::to_string(i), "cpu", "a", "", ""}))
                return false;
        }
        return true;
    };
    auto fence = [] { return 0u; };
    auto first = journal.Recover(req, scan, fence);
    ASSERT_TRUE(first && first->next_offset);
    journal.Record(1, 3,
                   {{"removed", "p_2", "cpu", "a", "", ""},
                    {"stored", "p_ignored", "cpu", "b", "", ""},
                    {"stored", "other", "cpu", "a", "", ""}});
    auto later = journal.Recover(req, scan, fence);
    ASSERT_TRUE(later && later->snapshot && later->next_offset);
    EXPECT_NE(first->snapshot_id, later->snapshot_id);
    EXPECT_EQ(later->sequence, 1u);
    journal.Record(2, 5,
                   {{"cleared", "", "", "a", "", ""},
                    {"stored", "p_new", "cpu", "a", "", ""}});
    auto last = journal.Recover(req, scan, fence);
    ASSERT_TRUE(last && last->next_offset);
    EXPECT_EQ(scans, 1);
    EXPECT_EQ(last->sequence, 2u);
    auto finish = [&](const KvRecoveryPage& start) {
        auto cursor = req;
        cursor.epoch = start.epoch;
        cursor.sequence = start.sequence;
        cursor.snapshot_id = start.snapshot_id;
        cursor.offset = start.next_offset;
        return journal.Recover(cursor, scan, fence);
    };
    auto old_page = finish(*first);
    auto middle_page = finish(*later);
    auto new_page = finish(*last);
    ASSERT_TRUE(old_page && middle_page && new_page);
    EXPECT_EQ(first->events.size() + old_page->events.size(), 3900u);
    ASSERT_EQ(later->events.size() + middle_page->events.size(), 3901u);
    EXPECT_EQ(middle_page->events.back().event_type, "removed");
    ASSERT_EQ(last->events.size() + new_page->events.size(), 3903u);
    EXPECT_EQ(new_page->events[new_page->events.size() - 2].event_type,
              "cleared");
    EXPECT_EQ(new_page->events.back().object_key, "p_new");
    EXPECT_EQ(scans, 1);
}

TEST(KvRecoveryTest, ScopeAndLostHistoryFenceSharedSnapshots) {
    KvEventRecovery journal;
    int scans = 0;
    auto load = [&](const KvRecoveryRequest& req) {
        return journal.Recover(
            req,
            [&](auto emit) {
                ++scans;
                return emit({"stored", req.prefix + std::to_string(scans),
                             "cpu", req.tenant_id, "", ""});
            },
            [] { return 0u; });
    };
    ASSERT_TRUE(load({"a", "m_"}));
    ASSERT_TRUE(load({"b", "m_"}));
    ASSERT_TRUE(load({"a", "m_1"}));
    auto again = load({"a", "m_"});
    ASSERT_TRUE(again);
    EXPECT_EQ(again->events.front().object_key, "m_1");
    EXPECT_EQ(scans, 3);
    journal.Record(2, 2, {});
    auto reset = load({"a", "m_"});
    ASSERT_TRUE(reset);
    EXPECT_EQ(scans, 4);
    EXPECT_EQ(reset->sequence, 2u);
    EXPECT_EQ(reset->events.front().object_key, "m_4");
    for (uint64_t i = 3; i <= 8195; ++i) journal.Record(i, i, {});
    ASSERT_TRUE(load({"a", "m_"}));
    EXPECT_EQ(scans, 5);
}

TEST(KvRecoveryTest, PinnedBaseSurvivesEvictionOfItsFirstCursor) {
    KvEventRecovery journal;
    KvRecoveryRequest req{"a", "p_"};
    int scans = 0;
    auto scan = [&](auto emit) {
        ++scans;
        return emit({"stored", "p_first", "cpu", "a", "", ""});
    };
    auto fence = [] { return 0u; };
    const auto first = journal.Recover(req, scan, fence);
    ASSERT_TRUE(first);
    for (uint64_t i = 1; i <= 20; ++i) {
        journal.Record(
            i, i, {{"stored", "p_" + std::to_string(i), "cpu", "a", "", ""}});
        auto view = journal.Recover(req, scan, fence);
        ASSERT_TRUE(view);
        EXPECT_EQ(view->sequence, i);
        ASSERT_EQ(view->events.size(), i + 1);
        EXPECT_EQ(view->events.front().object_key, "p_first");
        auto same = journal.Recover(req, scan, fence);
        ASSERT_TRUE(same);
        EXPECT_EQ(same->snapshot_id, view->snapshot_id);
    }
    EXPECT_EQ(scans, 1);
    req.epoch = first->epoch;
    req.sequence = 19;
    auto delta = journal.Recover(req, scan, fence);
    ASSERT_TRUE(delta);
    EXPECT_FALSE(delta->snapshot);
    ASSERT_EQ(delta->events.size(), 1u);
    EXPECT_EQ(delta->events[0].object_key, "p_20");
}

TEST(KvRecoveryTest, FailedScanIsNeverReused) {
    KvEventRecovery journal;
    const KvRecoveryRequest req{"a", ""};
    auto fence = [] { return 0u; };
    EXPECT_FALSE(journal.Recover(
        req,
        [](auto emit) {
            emit({"stored", "partial", "cpu", "a", "", ""});
            return false;
        },
        fence));
    const auto complete =
        journal.Recover(req, [](auto) { return true; }, fence);
    ASSERT_TRUE(complete);
    EXPECT_TRUE(complete->events.empty());
    const auto reused = journal.Recover(req, [](auto) { return false; }, fence);
    ASSERT_TRUE(reused);
    EXPECT_EQ(reused->snapshot_id, complete->snapshot_id);
}

}  // namespace
}  // namespace mooncake
