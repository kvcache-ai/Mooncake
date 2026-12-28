#include "eviction/evictor.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include "allocator.h"
#include "eviction/offloading_reclaimer.h"
#include "eviction/report_observers.h"
#include "master_metric_manager.h"
#include "metadata/namespace_table.h"

namespace mooncake {
namespace {

using eviction::ByteGoal;
using eviction::Clock;
using eviction::ObjectGoal;
using eviction::Outcome;
using eviction::Scope;
using eviction::SkipReason;
using std::chrono::seconds;

bool InPlan(const eviction::Plan& plan, const Replica& replica) {
    return std::find(plan.release.begin(), plan.release.end(), replica.id()) !=
           plan.release.end();
}

// Every completed memory replica nobody holds goes. A soft-pinned key is
// deferred when `defer_soft_pinned` is set, and never taken otherwise.
class FakePolicy final : public eviction::EvictionPolicy {
   public:
    bool SupportsParallel() const override { return parallel; }

    tl::expected<eviction::Plan, SkipReason> Decide(
        const eviction::Candidate& candidate) const override {
        if (!candidate.fallback && soft_pinned.count(candidate.key()) > 0) {
            return tl::make_unexpected(defer_soft_pinned
                                           ? SkipReason::kDeferred
                                           : SkipReason::kSoftPinned);
        }
        eviction::Plan plan;
        for (const Replica& replica : candidate.metadata().GetAllReplicas()) {
            if (replica.is_memory_replica() && replica.is_completed() &&
                replica.get_refcnt() == 0) {
                plan.release.push_back(replica.id());
            }
        }
        if (plan.release.empty()) {
            return tl::make_unexpected(SkipReason::kNothingToRelease);
        }
        return plan;
    }

    bool defer_soft_pinned = false;
    std::set<std::string> soft_pinned;
    // Whether it says it supports concurrent callbacks.
    bool parallel = false;
};

// Takes the planned replicas off on the spot and records what it did; fails
// the `fail_at`-th Apply, counting from zero, as an OpLog write would. Runs
// `on_apply` first, as a writer of another key would meanwhile. From the
// `exhaust_at`-th Apply on, it says nothing more can be taken
// (Effect::exhausted); with `keep`, it keeps the object (Outcome::kKept)
// instead, as an offload-on-evict run with every destination full does.
class FakeReclaimer final : public eviction::Reclaimer {
   public:
    bool SupportsParallel() const override { return parallel; }

    tl::expected<eviction::Effect, ErrorCode> Apply(
        metadata::Namespace& ns, const route::WriteGuard& hold,
        const eviction::Plan& plan, const eviction::Report&) override {
        const size_t apply_index = applies++;
        size_t& key_attempts = attempts_by_key[hold.key()];
        if (key_attempts < queue_full_attempts_per_key) {
            ++key_attempts;
            failed_key = hold.key();
            return tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
        if (static_cast<int>(apply_index) == fail_at) {
            failed_key = hold.key();
            return tl::make_unexpected(fail_error);
        }
        if (on_apply) {
            on_apply(ns, hold.key());
        }
        applied.push_back(hold.key());
        ObjectMetadata& metadata = hold.metadata();
        eviction::Effect effect;
        effect.exhausted =
            exhaust_at >= 0 && static_cast<int>(applies) > exhaust_at;
        if (keep) {
            effect.outcome = Outcome::kKept;
            return effect;
        }
        effect.detached = metadata.PopReplicas(
            [&plan](const Replica& replica) { return InPlan(plan, replica); });
        effect.released_bytes = metadata.TotalLength() * effect.detached.size();
        effect.needs_teardown = !metadata.IsValid();
        effect.outcome =
            effect.needs_teardown ? Outcome::kDropped : Outcome::kDemoted;
        return effect;
    }

    bool WaitForRetry(ErrorCode error,
                      std::chrono::milliseconds timeout) override {
        ++wait_calls;
        last_wait_error = error;
        last_wait_timeout = timeout;
        if (on_wait) {
            return on_wait(error, timeout);
        }
        return wait_result;
    }

    void TearDown(metadata::Namespace&,
                  const route::WriteGuard& hold) override {
        torn_down.push_back(hold.key());
        hold.TearDown();
    }

    int fail_at = -1;
    ErrorCode fail_error = ErrorCode::INTERNAL_ERROR;
    size_t queue_full_attempts_per_key = 0;
    int exhaust_at = -1;
    bool keep = false;
    // Whether it says it supports concurrent callbacks; it does not, but a
    // test may need an evictor that would run in parallel.
    bool parallel = false;
    std::function<void(metadata::Namespace&, const std::string&)> on_apply;
    std::function<bool(ErrorCode, std::chrono::milliseconds)> on_wait;
    bool wait_result = false;
    size_t wait_calls = 0;
    ErrorCode last_wait_error = ErrorCode::OK;
    std::chrono::milliseconds last_wait_timeout{0};
    std::string failed_key;
    std::unordered_map<std::string, size_t> attempts_by_key;
    size_t applies = 0;
    std::vector<std::string> applied;
    std::vector<std::string> torn_down;
};

static_assert(!std::is_copy_constructible_v<eviction::Candidate>);
static_assert(!std::is_copy_assignable_v<eviction::Candidate>);
static_assert(!std::is_move_constructible_v<eviction::Candidate>);
static_assert(!std::is_move_assignable_v<eviction::Candidate>);

class RecordingObserver final : public eviction::EvictionObserver {
   public:
    void OnApplied(const eviction::ObjectView& view,
                   const eviction::Effect&) override {
        applied.push_back(view.key());
    }
    void OnSkipped(const eviction::ObjectView& view,
                   SkipReason reason) override {
        skipped.emplace_back(view.key(), reason);
    }
    void OnRunEnd(const Scope&, const eviction::Report& report) override {
        ++runs;
        filed = report.filed;
    }

    std::vector<std::string> applied;
    std::vector<std::pair<std::string, SkipReason>> skipped;
    int runs = 0;
    uint64_t filed = 0;
};

class EvictorTest : public ::testing::Test {
   protected:
    // Publishes `key` in `tenant`'s namespace with `replicas` 128 B memory
    // replicas and its lease ending `age` ago.
    void Publish(const std::string& tenant, const std::string& key,
                 Clock::duration age, const std::string& group_id = {},
                 int replicas = 1) {
        metadata::Namespace& ns = namespaces_.GetOrCreate(TenantId(tenant));
        auto guard = ns.objects.WriteKey(key);
        std::vector<Replica> list;
        for (int i = 0; i < replicas; ++i) {
            list.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        }
        (void)guard.Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(list), std::nullopt, false,
                            ObjectDataType::UNKNOWN, group_id);
        SetDeadline(guard.metadata(), Clock::now() - age);
    }

    static void SetDeadline(const ObjectMetadata& metadata,
                            Clock::time_point deadline) {
        metadata.SetLeaseDeadline(deadline);
    }

    // Publishes `key` in `tenant`'s namespace with its lease ending at
    // `deadline`, so keys published apart can share one rank.
    void PublishAt(const std::string& tenant, const std::string& key,
                   Clock::time_point deadline) {
        Publish(tenant, key, seconds(0));
        auto hold =
            namespaces_.GetOrCreate(TenantId(tenant)).objects.Write(key);
        ASSERT_TRUE(hold.has_value());
        SetDeadline(hold->metadata(), deadline);
    }

    // Adds `count` 128 B memory replicas to `key` in `tenant`'s namespace.
    void AddMemoryReplicas(const std::string& tenant, const std::string& key,
                           int count) {
        auto hold =
            namespaces_.GetOrCreate(TenantId(tenant)).objects.Write(key);
        ASSERT_TRUE(hold.has_value());
        std::vector<Replica> list;
        for (int i = 0; i < count; ++i) {
            list.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        }
        hold->metadata().AddReplicas(std::move(list));
    }

    eviction::Report Run(const ObjectGoal& goal) {
        eviction::Evictor evictor(namespaces_, policy_, reclaimer_,
                                  {&observer_});
        return evictor.Run(Scope::All(), goal);
    }

    eviction::Report Run(const ByteGoal& goal) {
        eviction::Evictor evictor(namespaces_, policy_, reclaimer_,
                                  {&observer_});
        return evictor.Run(TenantId("a"), goal);
    }

    // Declared first, so it outlives the replicas it gave out.
    std::shared_ptr<OffsetBufferAllocator> allocator_ =
        std::make_shared<OffsetBufferAllocator>(
            "segment", 0x100000000ULL, 64 * 1024 * 1024, "segment", "tcp");
    metadata::NamespaceTable namespaces_{[](const TenantId& tenant_id) {
        return std::make_unique<metadata::Namespace>(tenant_id);
    }};
    FakePolicy policy_;
    FakeReclaimer reclaimer_;
    RecordingObserver observer_;
};

// Each namespace gives up its own share first, however much older another
// namespace's objects are.
TEST_F(EvictorTest, EachNamespaceGivesUpItsOwnShare) {
    Publish("a", "a1", seconds(20));
    Publish("a", "a2", seconds(18));
    Publish("a", "a3", seconds(16));
    Publish("a", "a4", seconds(14));
    Publish("b", "b1", seconds(8));
    Publish("b", "b2", seconds(6));
    Publish("b", "b3", seconds(4));
    Publish("b", "b4", seconds(2));

    const auto report = Run(ObjectGoal{.target_ratio = 0.5, .min_ratio = 0.5});

    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin(),
                                    reclaimer_.applied.end()),
              (std::set<std::string>{"a1", "a2", "b1", "b2"}));
    EXPECT_EQ(reclaimer_.torn_down, reclaimer_.applied);
    EXPECT_EQ(report.filed, 8u);
    EXPECT_EQ(report.evicted_objects, 4u);
    EXPECT_EQ(report.released_bytes, 4u * 128);
    EXPECT_EQ(report.Count(Outcome::kDropped), 4u);
}

// A share is rounded up, so a namespace too small for a whole object of it
// still gives one up.
TEST_F(EvictorTest, AShareIsRoundedUp) {
    Publish("a", "a1", seconds(20));
    Publish("a", "a2", seconds(18));
    Publish("a", "a3", seconds(16));
    Publish("a", "a4", seconds(14));
    Publish("b", "b1", seconds(2));

    const auto report =
        Run(ObjectGoal{.target_ratio = 0.25, .min_ratio = 0.25});

    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin(),
                                    reclaimer_.applied.end()),
              (std::set<std::string>{"a1", "b1"}));
    EXPECT_EQ(report.evicted_objects, 2u);
}

// What a namespace cannot give up of its share is not made up by another.
TEST_F(EvictorTest, ANamespaceShortOfItsShareIsNotMadeUpByAnother) {
    Publish("a", "a1", seconds(20));
    Publish("a", "a2", seconds(18));
    Publish("a", "a3", seconds(16));
    Publish("a", "a4", seconds(14));
    Publish("c", "c1", seconds(9));
    Publish("c", "c2", seconds(5));
    policy_.soft_pinned = {"c1", "c2"};

    // Shares of 2 and 1, of which c gives up nothing.
    const auto report = Run(ObjectGoal{.target_ratio = 0.5, .min_ratio = 0.5});

    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin(),
                                    reclaimer_.applied.end()),
              (std::set<std::string>{"a1", "a2"}));
    EXPECT_EQ(report.evicted_objects, 2u);
}

// A run cut short leaves the namespaces after the one it stopped in to the
// next run, which starts one namespace further on.
TEST_F(EvictorTest, ARunCutShortLeavesTheRestToTheNextRun) {
    Publish("a", "a1", seconds(10));
    Publish("a", "a2", seconds(8));
    Publish("b", "b1", seconds(10));
    Publish("b", "b2", seconds(8));
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {});
    const ObjectGoal goal{.target_ratio = 0.5, .min_ratio = 0.5};

    // Shares of one each; the second reclaim fails, as an OpLog write would.
    reclaimer_.fail_at = 1;
    EXPECT_TRUE(evictor.Run(Scope::All(), goal).stopped);
    ASSERT_EQ(reclaimer_.applied.size(), 1u);
    const char first = reclaimer_.applied.front()[0];

    reclaimer_.fail_at = -1;
    reclaimer_.applied.clear();
    EXPECT_FALSE(evictor.Run(Scope::All(), goal).stopped);
    ASSERT_EQ(reclaimer_.applied.size(), 2u);
    EXPECT_NE(reclaimer_.applied.front()[0], first);
}

// A run whose reclaimer can take nothing more ends after that object, and
// leaves the namespaces after it to the next run, which starts one namespace
// further on: three runs that each end at their first object take one from
// each of the three namespaces.
TEST_F(EvictorTest, AnExhaustedRunLeavesTheRestToTheNextRun) {
    for (const std::string tenant : {"a", "b", "c"}) {
        Publish(tenant, tenant + "1", seconds(10));
        Publish(tenant, tenant + "2", seconds(8));
    }
    reclaimer_.exhaust_at = 0;
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {});
    const ObjectGoal all{.target_ratio = 1.0, .min_ratio = 1.0};

    std::set<char> taken_from;
    for (int run = 0; run < 3; ++run) {
        reclaimer_.applied.clear();
        EXPECT_TRUE(evictor.Run(Scope::All(), all).exhausted);
        ASSERT_EQ(reclaimer_.applied.size(), 1u);
        EXPECT_EQ(reclaimer_.applied.front()[1], '1');
        taken_from.insert(reclaimer_.applied.front()[0]);
    }
    EXPECT_EQ(taken_from, (std::set<char>{'a', 'b', 'c'}));
}

// An object kept because nothing more can be taken (every offload destination
// full) ends the run though it released nothing, and keeps its rank: the next
// run meets it first.
TEST_F(EvictorTest, AKeptObjectThatExhaustsTheReclaimerEndsTheRun) {
    Publish("a", "k1", seconds(10));
    Publish("a", "k2", seconds(8));
    Publish("a", "k3", seconds(6));
    reclaimer_.keep = true;
    reclaimer_.exhaust_at = 0;

    auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});
    EXPECT_TRUE(report.exhausted);
    EXPECT_EQ(report.Count(Outcome::kKept), 1u);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"k1"});

    reclaimer_.keep = false;
    reclaimer_.exhaust_at = -1;
    reclaimer_.applied.clear();
    report = Run(ObjectGoal{.target_ratio = 0.3, .min_ratio = 0.3});
    EXPECT_FALSE(report.exhausted);
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"k1"});
}

// Nor does an exhausted run go on to the fallback: what the policy deferred
// stays, though the minimum is not met.
TEST_F(EvictorTest, AnExhaustedRunSkipsTheFallback) {
    Publish("a", "pinned", seconds(10));
    Publish("a", "k1", seconds(8));
    Publish("a", "k2", seconds(6));
    policy_.soft_pinned = {"pinned"};
    policy_.defer_soft_pinned = true;
    reclaimer_.exhaust_at = 0;

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(report.exhausted);
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"k1"});
    ASSERT_FALSE(observer_.skipped.empty());
    EXPECT_EQ(observer_.skipped.front(),
              std::make_pair(std::string("pinned"), SkipReason::kDeferred));
}

// A ratio above 1 asks for every eligible object; one that is negative or not
// a number asks for none.
TEST_F(EvictorTest, ARatioOutsideZeroToOneIsClamped) {
    Publish("a", "k1", seconds(10));
    Publish("a", "k2", seconds(8));

    for (const double ratio :
         {std::numeric_limits<double>::quiet_NaN(), -0.5}) {
        const auto report =
            Run(ObjectGoal{.target_ratio = ratio, .min_ratio = ratio});
        EXPECT_EQ(report.evicted_objects, 0u) << ratio;
    }
    EXPECT_TRUE(reclaimer_.applied.empty());

    const auto report = Run(ObjectGoal{.target_ratio = 1.5, .min_ratio = 1.5});
    EXPECT_EQ(report.evicted_objects, 2u);
}

TEST_F(EvictorTest, StopsOnceTheTargetShareIsMet) {
    Publish("a", "k1", seconds(10));
    Publish("a", "k2", seconds(8));
    Publish("a", "k3", seconds(6));
    Publish("a", "k4", seconds(4));

    const auto report = Run(ObjectGoal{.target_ratio = 0.5, .min_ratio = 0.5});

    EXPECT_EQ(reclaimer_.applied, (std::vector<std::string>{"k1", "k2"}));
    EXPECT_EQ(report.filed, 4u);
    EXPECT_EQ(report.evicted_objects, 2u);
}

TEST_F(EvictorTest, BytesGoalCountsReleasedMemory) {
    Publish("a", "k1", seconds(10), {}, /*replicas=*/2);
    Publish("a", "k2", seconds(8));

    const auto report = Run(ByteGoal{.target_bytes = 200});

    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"k1"});
    EXPECT_EQ(report.released_bytes, 256u);
}

TEST_F(EvictorTest, DeferredObjectsGoOnlyWhileShortOfTheMinimum) {
    Publish("a", "pinned", seconds(10));
    Publish("a", "plain", seconds(8));
    policy_.soft_pinned = {"pinned"};

    // Not deferred: the soft pin holds.
    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"plain"});
    ASSERT_FALSE(observer_.skipped.empty());
    EXPECT_EQ(observer_.skipped.front(),
              std::make_pair(std::string("pinned"), SkipReason::kSoftPinned));

    // Deferred: still short of the minimum once the walk is done, so the
    // pinned one goes too.
    Publish("a", "plain", seconds(8));
    reclaimer_.applied.clear();
    observer_.skipped.clear();
    policy_.defer_soft_pinned = true;
    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});
    EXPECT_EQ(reclaimer_.applied,
              (std::vector<std::string>{"plain", "pinned"}));
    EXPECT_EQ(observer_.skipped.front(),
              std::make_pair(std::string("pinned"), SkipReason::kDeferred));
}

TEST_F(EvictorTest, DeferredObjectsStayOnceTheMinimumIsMet) {
    Publish("a", "pinned", seconds(10));
    Publish("a", "plain", seconds(8));
    policy_.soft_pinned = {"pinned"};
    policy_.defer_soft_pinned = true;

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 0.5});

    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"plain"});
}

TEST_F(EvictorTest, AMinimumAboveTheTargetIsLowered) {
    Publish("a", "pinned", seconds(10));
    Publish("a", "plain", seconds(8));
    policy_.soft_pinned = {"pinned"};
    policy_.defer_soft_pinned = true;

    Run(ObjectGoal{.target_ratio = 0.5, .min_ratio = 1.0});

    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"plain"});
}

// The fallback comes back to the publication the policy deferred; one that
// replaced it meanwhile was never judged.
TEST_F(EvictorTest, AReplacedDeferredObjectIsLeftAlone) {
    Publish("a", "pinned", seconds(10));
    Publish("a", "plain", seconds(8));
    policy_.soft_pinned = {"pinned"};
    policy_.defer_soft_pinned = true;
    reclaimer_.on_apply = [this](metadata::Namespace& ns,
                                 const std::string& key) {
        if (key != "plain") {
            return;
        }
        auto hold = ns.objects.Write("pinned");
        ASSERT_TRUE(hold.has_value());
        hold->TearDown();
        std::vector<Replica> list;
        list.emplace_back(allocator_->allocate(128), ReplicaStatus::COMPLETE);
        (void)hold->Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(list), std::nullopt, false,
                            ObjectDataType::UNKNOWN, std::string());
    };

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"plain"});
}

TEST_F(EvictorTest, AFailedReclaimStopsTheRun) {
    Publish("a", "k1", seconds(10));
    Publish("a", "k2", seconds(8));
    Publish("a", "k3", seconds(6));
    reclaimer_.fail_at = 1;

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(report.stopped);
    EXPECT_EQ(reclaimer_.wait_calls, 0u);
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"k1"});
    EXPECT_EQ(reclaimer_.applies, 2u);
}

TEST_F(EvictorTest, QueueFullRetryReleasesKeyLockAndContinuesSameRun) {
    Publish("a", "k1", seconds(10));
    Publish("a", "k2", seconds(8));
    Publish("a", "k3", seconds(6));
    reclaimer_.fail_at = 0;
    reclaimer_.fail_error = ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
    reclaimer_.wait_result = true;
    reclaimer_.on_wait = [this](ErrorCode, std::chrono::milliseconds) {
        auto& ns = namespaces_.GetOrCreate(TenantId("a"));
        auto hold = ns.objects.TryWrite(reclaimer_.failed_key);
        EXPECT_TRUE(hold.has_value());
        return true;
    };

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_FALSE(report.stopped);
    EXPECT_EQ(report.evicted_objects, 3u);
    EXPECT_EQ(reclaimer_.wait_calls, 1u);
    EXPECT_EQ(reclaimer_.applies, 4u);
    EXPECT_EQ(reclaimer_.applied, (std::vector<std::string>{"k1", "k2", "k3"}));
}

TEST_F(EvictorTest, QueueFullRetryLimitStopsRun) {
    Publish("a", "k", seconds(10));
    reclaimer_.queue_full_attempts_per_key = 4;
    reclaimer_.wait_result = true;

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(report.stopped);
    EXPECT_EQ(reclaimer_.wait_calls, 3u);
    EXPECT_EQ(reclaimer_.applies, 4u);
    EXPECT_TRUE(reclaimer_.applied.empty());
}

TEST_F(EvictorTest, PublicationReplacedDuringQueueFullWaitIsNotEvicted) {
    Publish("a", "k", seconds(10));
    reclaimer_.fail_at = 0;
    reclaimer_.fail_error = ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
    reclaimer_.on_wait = [this](ErrorCode, std::chrono::milliseconds) {
        auto& ns = namespaces_.GetOrCreate(TenantId("a"));
        auto hold = ns.objects.Write(reclaimer_.failed_key);
        EXPECT_TRUE(hold.has_value());
        hold->TearDown();
        std::vector<Replica> replicas;
        replicas.emplace_back(allocator_->allocate(128),
                              ReplicaStatus::COMPLETE);
        (void)hold->Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(replicas), std::nullopt, true,
                            ObjectDataType::UNKNOWN, std::string());
        SetDeadline(hold->metadata(), Clock::now() - seconds(10));
        return true;
    };

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_FALSE(report.stopped);
    EXPECT_EQ(report.evicted_objects, 0u);
    EXPECT_TRUE(reclaimer_.applied.empty());
    auto& ns = namespaces_.GetOrCreate(TenantId("a"));
    auto hold = ns.objects.Read("k");
    ASSERT_TRUE(hold.has_value());
    EXPECT_TRUE(hold->metadata().IsHardPinned());
}

TEST_F(EvictorTest, QueueFullWaitBudgetIsSharedAcrossNamespaces) {
    for (int i = 0; i < 4; ++i) {
        Publish("a", "a" + std::to_string(i), seconds(20 - i));
    }
    for (int i = 0; i < 15; ++i) {
        Publish("b", "b" + std::to_string(i), seconds(20 - i));
    }
    reclaimer_.queue_full_attempts_per_key = 2;
    std::mutex wait_mutex;
    std::condition_variable wait_cv;
    reclaimer_.on_wait = [&](ErrorCode, std::chrono::milliseconds timeout) {
        std::unique_lock lock(wait_mutex);
        wait_cv.wait_for(lock, timeout, [] { return false; });
        return true;
    };

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(report.stopped);
    // Must cross into the second namespace, yet stop within the single 1s
    // run-wide budget (<= 20 slices of 50ms) rather than resetting per ns.
    EXPECT_GT(report.evicted_objects, 4u);
    EXPECT_LE(report.evicted_objects, 10u);
    EXPECT_EQ(reclaimer_.applied.size(), report.evicted_objects);
    EXPECT_LE(reclaimer_.wait_calls, 20u);
}

TEST_F(EvictorTest, GroupContinuesAfterMidGroupQueueFull) {
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    Publish("a", "later", seconds(5));
    reclaimer_.fail_at = 1;
    reclaimer_.fail_error = ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
    reclaimer_.wait_result = true;

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_FALSE(report.stopped);
    EXPECT_EQ(report.evicted_objects, 3u);
    EXPECT_EQ(reclaimer_.wait_calls, 1u);
    EXPECT_EQ(reclaimer_.applied.size(), 3u);
    EXPECT_EQ(reclaimer_.torn_down.size(), 3u);
}

TEST_F(EvictorTest, GroupStopsOnMidGroupTerminalError) {
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    Publish("a", "later", seconds(5));
    reclaimer_.fail_at = 1;
    reclaimer_.fail_error = ErrorCode::ETCD_TRANSACTION_FAIL;

    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(report.stopped);
    EXPECT_EQ(reclaimer_.wait_calls, 0u);
    EXPECT_EQ(reclaimer_.applied.size(), 1u);
    EXPECT_EQ(reclaimer_.torn_down.size(), 1u);
    EXPECT_EQ(report.evicted_objects, 1u);
}

TEST_F(EvictorTest, AGroupGoesTogetherByItsSharedLease) {
    // Members share one lease, so the last one published sets it for both.
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    Publish("a", "x", seconds(5));
    Publish("a", "y", seconds(3));

    // One object's worth of target, but the group goes whole.
    const auto report =
        Run(ObjectGoal{.target_ratio = 0.25, .min_ratio = 0.25});

    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin(),
                                    reclaimer_.applied.end()),
              (std::set<std::string>{"g1", "g2"}));
    EXPECT_EQ(std::set<std::string>(reclaimer_.torn_down.begin(),
                                    reclaimer_.torn_down.end()),
              (std::set<std::string>{"g1", "g2"}));
    EXPECT_EQ(report.evicted_objects, 2u);
}

// Each member is judged again under its own lock: one replaced with an object
// outside the group, while the walk was on another member, is left alone.
TEST_F(EvictorTest, AMemberReplacedBeforeItsTurnIsLeftAlone) {
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    std::string replaced;
    reclaimer_.on_apply = [this, &replaced](metadata::Namespace& ns,
                                            const std::string& key) {
        if (!replaced.empty()) {
            return;
        }
        replaced = key == "g1" ? "g2" : "g1";
        auto hold = ns.objects.Write(replaced);
        ASSERT_TRUE(hold.has_value());
        hold->TearDown();
        std::vector<Replica> list;
        list.emplace_back(allocator_->allocate(128), ReplicaStatus::COMPLETE);
        (void)hold->Publish(UUID{1, 2}, Clock::time_point{}, 128,
                            std::move(list), std::nullopt, false,
                            ObjectDataType::UNKNOWN, std::string());
        SetDeadline(hold->metadata(), Clock::now() + std::chrono::hours(1));
    };

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    ASSERT_FALSE(replaced.empty());
    ASSERT_EQ(reclaimer_.applied.size(), 1u);
    EXPECT_NE(reclaimer_.applied.front(), replaced);
    EXPECT_EQ(reclaimer_.torn_down, reclaimer_.applied);
    auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Read(replaced);
    ASSERT_TRUE(hold.has_value());
    EXPECT_TRUE(hold->metadata().IsValid());
}

// The walk meets a group once, so a member the policy defers is kept for the
// fallback once, however many members the group has.
TEST_F(EvictorTest, AGroupMemberIsDeferredOnce) {
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    Publish("a", "g3", seconds(10), "g");
    policy_.soft_pinned = {"g2"};
    policy_.defer_soft_pinned = true;

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin(),
                                    reclaimer_.applied.end() - 1),
              (std::set<std::string>{"g1", "g3"}));
    EXPECT_EQ(reclaimer_.applied.back(), "g2");
    EXPECT_EQ(
        std::count(observer_.skipped.begin(), observer_.skipped.end(),
                   std::make_pair(std::string("g2"), SkipReason::kDeferred)),
        1);
}

// The fallback asks whether the minimum is met only between entries, so a
// group's deferred members go together even past the minimum.
TEST_F(EvictorTest, AGroupsDeferredMembersGoTogetherInTheFallback) {
    Publish("a", "g1", seconds(10), "g");
    Publish("a", "g2", seconds(10), "g");
    Publish("a", "g3", seconds(10), "g");
    Publish("a", "x", seconds(5));
    Publish("a", "y", seconds(3));
    policy_.soft_pinned = {"g1", "g2", "g3"};
    policy_.defer_soft_pinned = true;

    // The walk frees x and y, one short of the minimum of 3 (2.5 rounded up).
    const auto report = Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 0.5});

    ASSERT_EQ(reclaimer_.applied.size(), 5u);
    EXPECT_EQ(std::vector<std::string>(reclaimer_.applied.begin(),
                                       reclaimer_.applied.begin() + 2),
              (std::vector<std::string>{"x", "y"}));
    EXPECT_EQ(std::set<std::string>(reclaimer_.applied.begin() + 2,
                                    reclaimer_.applied.end()),
              (std::set<std::string>{"g1", "g2", "g3"}));
    EXPECT_EQ(report.evicted_objects, 5u);
}

// A read that extends a lease leaves the key filed where it was. The run meets
// it there, leaves it alone, and refiles it at its real deadline.
TEST_F(EvictorTest, AKeyWhoseLeaseWasExtendedIsRefiledNotEvicted) {
    Publish("a", "k", seconds(10));
    metadata::Namespace& ns = namespaces_.GetOrCreate(TenantId("a"));
    {
        auto hold = ns.objects.Read("k");
        ASSERT_TRUE(hold.has_value());
        SetDeadline(hold->metadata(), Clock::now() + std::chrono::hours(1));
    }

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_TRUE(reclaimer_.applied.empty());
    ASSERT_EQ(observer_.skipped.size(), 1u);
    EXPECT_EQ(observer_.skipped.front(),
              std::make_pair(std::string("k"), SkipReason::kMoved));
    EXPECT_FALSE(ns.eviction_index().Scan(Clock::now())->Next().has_value());
}

// A key whose only memory replica a task holds (an offload in flight, say)
// has nothing to release. Its index leaves it out while it is held, so a run
// neither visits nor counts it, rather than locking and skipping it every run;
// once let go, under the key's write lock, the next run takes it.
TEST_F(EvictorTest, AKeyWhoseMemoryIsHeldIsLeftOutUntilLetGo) {
    Publish("a", "held", seconds(10));
    Publish("a", "free", seconds(10));
    metadata::Namespace& ns = namespaces_.GetOrCreate(TenantId("a"));
    ReplicaPin pin;
    const auto refcount = [&](bool hold) {
        auto guard = ns.objects.Write("held");
        ASSERT_TRUE(guard.has_value());
        Replica* replica = guard->metadata().GetReplicaByID(
            guard->metadata().GetAllReplicas()[0].id());
        if (hold) {
            pin = replica->Pin();
        } else {
            pin.Reset();  // under the guard, whose release refiles the key
        }
    };
    const ObjectGoal all{.target_ratio = 1.0, .min_ratio = 1.0};

    refcount(/*hold=*/true);
    auto report = Run(all);
    EXPECT_EQ(report.filed, 1u);
    EXPECT_EQ(report.visited, 1u);
    EXPECT_TRUE(observer_.skipped.empty());
    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"free"});

    refcount(/*hold=*/false);
    report = Run(all);
    EXPECT_EQ(report.filed, 1u);
    EXPECT_EQ(reclaimer_.applied, (std::vector<std::string>{"free", "held"}));
}

TEST_F(EvictorTest, ObserversHearOfEachObjectAndTheRun) {
    Publish("a", "k1", seconds(10));
    Publish("b", "k2", seconds(8));

    Run(ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_EQ(std::set<std::string>(observer_.applied.begin(),
                                    observer_.applied.end()),
              (std::set<std::string>{"k1", "k2"}));
    EXPECT_EQ(observer_.runs, 1);
    EXPECT_EQ(observer_.filed, 2u);
}

TEST_F(EvictorTest, AScopedRunStaysInItsNamespace) {
    Publish("a", "a1", seconds(10));
    Publish("b", "b1", seconds(10));

    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {});
    const TenantId tenant("b");
    const auto report = evictor.Run(tenant, ByteGoal{.target_bytes = 1 << 20});

    EXPECT_EQ(reclaimer_.applied, std::vector<std::string>{"b1"});
    EXPECT_EQ(report.filed, 1u);

    // A tenant with no namespace owns nothing to evict.
    const TenantId absent("absent");
    EXPECT_EQ(evictor.Run(absent, ByteGoal{.target_bytes = 1}).filed, 0u);
}

// --- OffloadingReclaimer -----------------------------------------------------

// Accepts the first `capacity` offloads from eligible sources, each with
// `token`.
class FakeOffloadQueue final : public eviction::OffloadQueue {
   public:
    Pushed Push(const TenantId&, const std::string& key, Replica& source,
                std::vector<UUID>* mirror_clients) override {
        ++attempts;
        Pushed result;
        if (source.id() == rejected_source) {
            result.result = Pushed::Result::kRejected;
            return result;
        }
        if (pushed.size() >= capacity) {
            result.result = refused_as;
            return result;
        }
        pushed.push_back(key);
        mirror_clients->push_back(UUID{7, 7});
        result.result = Pushed::Result::kQueued;
        result.token = token;
        return result;
    }

    bool AllFull() const override {
        return report_all_full && pushed.size() >= capacity;
    }

    size_t capacity = SIZE_MAX;
    std::optional<ReplicaID> rejected_source;
    Pushed::Result refused_as = Pushed::Result::kOwnerFull;
    bool report_all_full = false;
    uint64_t token = 0;
    size_t attempts = 0;
    std::vector<std::string> pushed;
};

class OffloadingReclaimerTest : public EvictorTest {
   protected:
    tl::expected<eviction::Effect, ErrorCode> Apply(
        const std::string& key, eviction::OffloadingReclaimer::Options options,
        const eviction::Report& so_far = {}, bool pressure = false) {
        eviction::OffloadingReclaimer reclaimer(inner_, queue_, options);
        reclaimer.SetPressure(pressure);
        metadata::Namespace& ns = namespaces_.GetOrCreate(TenantId("a"));
        auto hold = ns.objects.Write(key);
        EXPECT_TRUE(hold.has_value());
        eviction::Candidate candidate{ns.View(*hold), Clock::now(), false};
        auto plan = policy_.Decide(candidate);
        EXPECT_TRUE(plan.has_value());
        auto effect = reclaimer.Apply(ns, *hold, *plan, so_far);
        if (effect && hold->state().offloading_task()) {
            offloading_source_ = hold->state().offloading_task()->source_id;
        }
        return effect;
    }

    FakeReclaimer inner_;
    FakeOffloadQueue queue_;
    std::optional<ReplicaID> offloading_source_;
};

TEST_F(OffloadingReclaimerTest, PinsOneReplicaAndReleasesTheRest) {
    Publish("a", "k", seconds(10), {}, /*replicas=*/3);
    auto& objects = namespaces_.GetOrCreate(TenantId("a")).objects;
    ReplicaID expected_source;
    {
        auto hold = objects.Read("k");
        const auto replicas = hold->metadata().GetAllReplicas();
        queue_.rejected_source = replicas[0].id();
        expected_source = replicas[1].id();
    }

    auto effect = Apply("k", {});

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kOffloadQueued);
    EXPECT_EQ(effect->offload_bytes, 128u);
    EXPECT_EQ(effect->released_bytes, 256u);
    EXPECT_FALSE(effect->needs_teardown);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k"});
    EXPECT_EQ(offloading_source_, expected_source);
    auto hold = objects.Read("k");
    const auto remaining = hold->metadata().GetAllReplicas();
    ASSERT_EQ(remaining.size(), 1u);
    EXPECT_EQ(remaining.front().id(), expected_source);
    EXPECT_EQ(remaining.front().get_refcnt(), 1u);
}

TEST_F(OffloadingReclaimerTest, AnObjectOnLocalDiskIsDemotedWithoutOffload) {
    Publish("a", "k", seconds(10));
    auto session = std::make_shared<ClientLivenessRecord>(
        UUID{3, 4}, ClientLivenessRecord::Clock::now());
    {
        auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
        std::vector<Replica> disk;
        disk.emplace_back(UUID{3, 4}, 128, "endpoint", ReplicaStatus::COMPLETE,
                          session);
        hold->metadata().AddReplicas(std::move(disk));
    }

    auto effect = Apply("k", {});

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kDemoted);
    EXPECT_TRUE(queue_.pushed.empty());
}

// With the OpLog on, a local-disk replica being evicted stays attached,
// marked removed, until its removal is durable: it keeps nothing by then.
TEST_F(OffloadingReclaimerTest,
       ALocalDiskReplicaBeingRemovedStillNeedsOffload) {
    Publish("a", "k", seconds(10));
    {
        auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
        std::vector<Replica> disk;
        disk.emplace_back(UUID{3, 4}, 128, "endpoint", ReplicaStatus::COMPLETE);
        disk.back().mark_removed();
        hold->metadata().AddReplicas(std::move(disk));
    }

    auto effect = Apply("k", {});

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kOffloadQueued);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k"});
}

TEST_F(OffloadingReclaimerTest, AnUnmountedLocalDiskReplicaStillNeedsOffload) {
    Publish("a", "k", seconds(10));
    auto session = std::make_shared<ClientLivenessRecord>(
        UUID{3, 4}, ClientLivenessRecord::Clock::now());
    auto mount = std::make_shared<LocalDiskMountState>(session);
    {
        auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
        std::vector<Replica> disk;
        disk.emplace_back(UUID{3, 4}, 128, "endpoint", ReplicaStatus::COMPLETE,
                          mount);
        hold->metadata().AddReplicas(std::move(disk));
    }
    mount->valid.store(false, std::memory_order_release);

    auto effect = Apply("k", {});

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kOffloadQueued);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k"});
}

// The replica the offload in flight pinned keeps the data, so memory added
// since goes without a second offload, which nothing would unpin.
TEST_F(OffloadingReclaimerTest, AnOffloadInFlightIsNotQueuedAgain) {
    Publish("a", "k", seconds(10));
    ASSERT_EQ(Apply("k", {})->outcome, Outcome::kOffloadQueued);
    const auto source = offloading_source_;
    AddMemoryReplicas("a", "k", 1);

    auto effect = Apply("k", {});

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kDemoted);
    EXPECT_EQ(effect->released_bytes, 128u);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k"});
    EXPECT_EQ(offloading_source_, source);
}

TEST_F(OffloadingReclaimerTest, ARejectedOffloadKeepsTheObjectUnlessForced) {
    Publish("a", "kept", seconds(10));
    Publish("a", "forced", seconds(10));
    queue_.capacity = 0;

    auto kept = Apply("kept", {});
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->outcome, Outcome::kKept);
    EXPECT_TRUE(inner_.applied.empty());

    auto forced = Apply("forced", {.cap = 100, .force_evict = true});
    ASSERT_TRUE(forced.has_value());
    EXPECT_EQ(forced->outcome, Outcome::kDropped);
    EXPECT_EQ(forced->reason, eviction::DropReason::kOffloadRejected);
}

TEST_F(OffloadingReclaimerTest, PastTheCapAForcedRunDropsWithoutOffload) {
    Publish("a", "k", seconds(10));
    eviction::Report so_far;
    so_far.outcomes[static_cast<size_t>(Outcome::kOffloadQueued)] = 2;

    auto effect = Apply("k", {.cap = 2, .force_evict = true}, so_far);

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kDropped);
    EXPECT_EQ(effect->reason, eviction::DropReason::kOffloadCap);
    EXPECT_TRUE(queue_.pushed.empty());
}

// Async: each owner's room bounds the offloads in flight, not a run's cap.
TEST_F(OffloadingReclaimerTest, AnAsyncRunIsNotCapped) {
    Publish("a", "k", seconds(10));
    eviction::Report so_far;
    so_far.outcomes[static_cast<size_t>(Outcome::kOffloadQueued)] = 2;

    auto effect =
        Apply("k", {.cap = 2, .force_evict = true, .async = true}, so_far);

    ASSERT_TRUE(effect.has_value());
    EXPECT_EQ(effect->outcome, Outcome::kOffloadQueued);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k"});
}

// Async force_evict drops an object it cannot queue only under pressure.
TEST_F(OffloadingReclaimerTest, AsyncForceEvictDropsOnlyUnderPressure) {
    Publish("a", "k", seconds(10));
    queue_.capacity = 0;
    const eviction::OffloadingReclaimer::Options options{
        .cap = 100, .force_evict = true, .async = true};

    auto kept = Apply("k", options);
    ASSERT_TRUE(kept.has_value());
    EXPECT_EQ(kept->outcome, Outcome::kKept);
    EXPECT_TRUE(inner_.applied.empty());

    auto dropped = Apply("k", options, {}, /*pressure=*/true);
    ASSERT_TRUE(dropped.has_value());
    EXPECT_EQ(dropped->outcome, Outcome::kDropped);
    EXPECT_EQ(dropped->reason, eviction::DropReason::kOffloadRejected);
}

// The task carries the token the copy was queued with.
TEST_F(OffloadingReclaimerTest, TheTaskCarriesTheCopyToken) {
    queue_.token = 42;
    Publish("a", "k", seconds(10));

    ASSERT_EQ(Apply("k", {.async = true})->outcome, Outcome::kOffloadQueued);

    auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
    ASSERT_TRUE(hold.has_value());
    ASSERT_NE(hold->state().offloading_task(), nullptr);
    EXPECT_EQ(hold->state().offloading_task()->token, 42u);
    EXPECT_EQ(hold->state().offloading_task()->mirror_clients,
              std::vector<UUID>{UUID(7, 7)});
}

// A destination that refuses for another reason than a full queue is not
// asked about the object again for a while, unless the round may drop it.
TEST_F(OffloadingReclaimerTest, ARefusedObjectWaitsBeforeItIsAskedAgain) {
    Publish("a", "k", seconds(10));
    queue_.capacity = 0;
    queue_.refused_as = eviction::OffloadQueue::Pushed::Result::kRejected;
    const eviction::OffloadingReclaimer::Options options{.force_evict = true,
                                                         .async = true};

    ASSERT_EQ(Apply("k", options)->outcome, Outcome::kKept);
    EXPECT_EQ(queue_.attempts, 1u);
    ASSERT_EQ(Apply("k", options)->outcome, Outcome::kKept);
    EXPECT_EQ(queue_.attempts, 1u);
    {
        auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
        ASSERT_TRUE(hold.has_value());
        EXPECT_NE(hold->state().offload_retry_after, 0u);
    }

    auto dropped = Apply("k", options, {}, /*pressure=*/true);
    ASSERT_TRUE(dropped.has_value());
    EXPECT_EQ(dropped->outcome, Outcome::kDropped);
    EXPECT_EQ(queue_.attempts, 1u);
}

// A full destination leaves no wait on the object: it is asked again as soon
// as a round reaches it.
TEST_F(OffloadingReclaimerTest, AFullDestinationLeavesNoWait) {
    Publish("a", "k", seconds(10));
    queue_.capacity = 0;

    ASSERT_EQ(Apply("k", {.async = true})->outcome, Outcome::kKept);
    ASSERT_EQ(Apply("k", {.async = true})->outcome, Outcome::kKept);
    EXPECT_EQ(queue_.attempts, 2u);
    auto hold = namespaces_.GetOrCreate(TenantId("a")).objects.Write("k");
    ASSERT_TRUE(hold.has_value());
    EXPECT_EQ(hold->state().offload_retry_after, 0u);
}

// A run that queues nothing new (RunScope with queueing off, as while
// eviction waits for the copies in flight to land) does not ask the queue,
// keeps what it cannot free, and puts the defaults back when it ends.
TEST_F(OffloadingReclaimerTest, ARunThatQueuesNothingNewDoesNotAsk) {
    Publish("a", "idle", seconds(10));
    eviction::OffloadingReclaimer reclaimer(inner_, queue_, {.async = true});
    metadata::Namespace& ns = namespaces_.GetOrCreate(TenantId("a"));
    auto apply = [&] {
        auto hold = ns.objects.Write("idle");
        EXPECT_TRUE(hold.has_value());
        auto plan = policy_.Decide(
            eviction::Candidate{ns.View(*hold), Clock::now(), false});
        EXPECT_TRUE(plan.has_value());
        return reclaimer.Apply(ns, *hold, *plan, {});
    };
    {
        const eviction::OffloadingReclaimer::RunScope scope(
            reclaimer, /*pressure=*/false, /*queueing=*/false);
        auto idle = apply();
        ASSERT_TRUE(idle.has_value());
        EXPECT_EQ(idle->outcome, Outcome::kKept);
        EXPECT_EQ(queue_.attempts, 0u);
    }
    auto queued = apply();
    ASSERT_TRUE(queued.has_value());
    EXPECT_EQ(queued->outcome, Outcome::kOffloadQueued);
    EXPECT_EQ(queue_.attempts, 1u);
}

// --- Counting queued offloads ------------------------------------------------

// Runs the evictor over an OffloadingReclaimer that queues into queue_ and
// releases through inner_.
class QueuedOffloadTest : public OffloadingReclaimerTest {
   protected:
    template <typename Goal>
    eviction::Report RunOffloading(
        const Goal& goal, eviction::OffloadingReclaimer::Options options = {}) {
        eviction::OffloadingReclaimer reclaimer(inner_, queue_, options);
        eviction::Evictor evictor(namespaces_, policy_, reclaimer,
                                  {&observer_});
        if constexpr (std::is_same_v<Goal, ByteGoal>) {
            return evictor.Run(TenantId("a"), goal);
        } else {
            return evictor.Run(Scope::All(), goal);
        }
    }

    void PublishFour() {
        for (int i = 0; i < 4; ++i) {
            Publish("a", "k" + std::to_string(i), seconds(10 - i));
        }
    }
};

// A queued single-replica object releases nothing until its copy lands, so a
// run that does not count it walks on past its share and queues everything.
TEST_F(QueuedOffloadTest, AQueuedObjectCountsOnlyWhenAsked) {
    PublishFour();
    auto report = RunOffloading(ObjectGoal{.target_ratio = 0.5});
    EXPECT_EQ(queue_.pushed.size(), 4u);
    EXPECT_EQ(report.Count(Outcome::kOffloadQueued), 4u);
    EXPECT_EQ(report.evicted_objects, 0u);
}

TEST_F(QueuedOffloadTest, ACountedRunQueuesItsShareOldestFirst) {
    PublishFour();
    auto report =
        RunOffloading(ObjectGoal{.target_ratio = 0.5, .count_queued = true});
    EXPECT_EQ(queue_.pushed, (std::vector<std::string>{"k0", "k1"}));
    EXPECT_EQ(report.Count(Outcome::kOffloadQueued), 2u);
    // Queued objects count toward the goal, not toward evicted_objects.
    EXPECT_EQ(report.evicted_objects, 0u);
}

// An object that queues one replica and releases another counts once.
TEST_F(QueuedOffloadTest, AnObjectThatQueuesAndReleasesCountsOnce) {
    for (int i = 0; i < 4; ++i) {
        Publish("a", "k" + std::to_string(i), seconds(10 - i), {},
                /*replicas=*/2);
    }
    auto report =
        RunOffloading(ObjectGoal{.target_ratio = 0.5, .count_queued = true});
    EXPECT_EQ(queue_.pushed, (std::vector<std::string>{"k0", "k1"}));
    EXPECT_EQ(report.evicted_objects, 2u);
}

TEST_F(QueuedOffloadTest, AByteGoalCountsOffloadBytesOnlyWhenAsked) {
    PublishFour();
    RunOffloading(ByteGoal{.target_bytes = 256});
    EXPECT_EQ(queue_.pushed.size(), 4u);

    queue_.pushed.clear();
    for (int i = 0; i < 4; ++i) {
        Publish("b", "k" + std::to_string(i), seconds(10 - i));
    }
    eviction::OffloadingReclaimer reclaimer(inner_, queue_, {});
    eviction::Evictor evictor(namespaces_, policy_, reclaimer, {&observer_});
    const auto report = evictor.Run(
        TenantId("b"), ByteGoal{.target_bytes = 256, .count_queued = true});
    EXPECT_EQ(queue_.pushed, (std::vector<std::string>{"k0", "k1"}));
    EXPECT_EQ(report.offload_bytes, 256u);
}

// A key kept because its destination is full keeps its rank: the next run
// meets it first again, ahead of anything newer.
TEST_F(QueuedOffloadTest, AKeptKeyKeepsItsRank) {
    Publish("a", "old", seconds(20));
    queue_.capacity = 0;
    const ObjectGoal counted{.target_ratio = 1.0, .count_queued = true};

    const auto first = RunOffloading(counted);
    EXPECT_EQ(first.Count(Outcome::kKept), 1u);
    Publish("a", "new", seconds(10));
    observer_.applied.clear();
    queue_.capacity = 1;
    RunOffloading(ObjectGoal{.target_ratio = 0.5, .count_queued = true});
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"old"});
    EXPECT_EQ(observer_.applied, std::vector<std::string>{"old"});
}

// Once every destination is full the run ends: nothing after it could be
// queued, and the keys it did not reach keep their rank.
TEST_F(QueuedOffloadTest, ARunEndsOnceEveryDestinationIsFull) {
    PublishFour();
    queue_.capacity = 1;
    queue_.report_all_full = true;

    const auto report = RunOffloading(
        ObjectGoal{.target_ratio = 1.0, .count_queued = true}, {.async = true});

    EXPECT_TRUE(report.exhausted);
    EXPECT_EQ(queue_.pushed, std::vector<std::string>{"k0"});
    EXPECT_EQ(observer_.applied, (std::vector<std::string>{"k0", "k1"}));
    EXPECT_EQ(queue_.attempts, 2u);
}

// Under pressure the run goes on: objects already on disk can still go.
TEST_F(QueuedOffloadTest, UnderPressureAFullSetOfDestinationsDoesNotEndTheRun) {
    PublishFour();
    queue_.capacity = 1;
    queue_.report_all_full = true;
    eviction::OffloadingReclaimer reclaimer(inner_, queue_, {.async = true});
    reclaimer.SetPressure(true);
    eviction::Evictor evictor(namespaces_, policy_, reclaimer, {&observer_});

    const auto report = evictor.Run(
        Scope::All(), ObjectGoal{.target_ratio = 1.0, .count_queued = true});

    EXPECT_FALSE(report.exhausted);
    EXPECT_EQ(queue_.attempts, 4u);
}

// The OffloadingReclaimer keeps the run-wide state of its runs (the cap, the
// pressure a RunScope sets) and does not support concurrent callbacks, so an
// evictor with it runs serially whatever its worker count and however
// parallel the policy and the reclaimer it wraps: count_queued and the kept
// keys' rank hold as on the serial walk, for a tenant's run too.
TEST_F(QueuedOffloadTest, AnOffloadingRunStaysSerialWithWorkers) {
    PublishFour();
    policy_.parallel = true;
    inner_.parallel = true;
    eviction::OffloadingReclaimer reclaimer(inner_, queue_, {.async = true});
    EXPECT_FALSE(reclaimer.SupportsParallel());
    eviction::Evictor evictor(namespaces_, policy_, reclaimer, {}, 4);

    auto report = evictor.Run(
        Scope::All(), ObjectGoal{.target_ratio = 0.5, .count_queued = true});
    EXPECT_EQ(report.workers, 1u);
    EXPECT_EQ(report.scan_waves, 0u);
    EXPECT_EQ(queue_.pushed, (std::vector<std::string>{"k0", "k1"}));

    // A tenant's run, as EvictNamespaceMemory makes it.
    report = evictor.Run(TenantId("a"),
                         ByteGoal{.target_bytes = 256, .count_queued = true});
    EXPECT_EQ(report.workers, 1u);
    EXPECT_EQ(report.scan_waves, 0u);
    EXPECT_EQ(queue_.pushed,
              (std::vector<std::string>{"k0", "k1", "k2", "k3"}));
}

// --- Report observers --------------------------------------------------------

TEST_F(EvictorTest, MetricsLeaveAPoolRunToItsCaller) {
    Publish("a", "k1", seconds(10));
    Publish("b", "k2", seconds(8));
    auto& metrics = MasterMetricManager::instance();
    const int64_t attempts = metrics.get_mem_eviction_attempts();

    eviction::MetricsObserver observer;
    eviction::Evictor evictor(namespaces_, policy_, reclaimer_, {&observer});
    const auto report = evictor.Run(
        Scope::All(), ObjectGoal{.target_ratio = 1.0, .min_ratio = 1.0});

    EXPECT_EQ(report.evicted_objects, 2u);
    EXPECT_EQ(metrics.get_mem_eviction_attempts(), attempts);
}

}  // namespace
}  // namespace mooncake
