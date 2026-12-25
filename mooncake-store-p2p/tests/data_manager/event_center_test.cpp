// Component tests for the event pipeline.
//
// Everything below is about what a queue does when it is full. The pipeline
// exists so that a fact can never stall the request path that produced it, so
// each case fixes one of the three permitted outcomes -- fold, lose, or apply
// on the producer's thread -- and none of them is "wait".

#include "client/data_manager/event_center.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "client/data_manager/block.h"
#include "client/data_manager/block_registry.h"
#include "client/data_manager/movement.h"
#include "common/types.h"

namespace mooncake {
namespace {

constexpr UUID TILER_A{0xA1, 0x0A};
constexpr UUID TILER_B{0xB2, 0x0B};

// Upper bound on a wait that must not deadlock. It is a liveness guard, not a
// timing assertion: a pipeline that behaves satisfies it immediately, and only
// one that parks a producer ever reaches it.
constexpr std::chrono::seconds LIVENESS_BOUND{5};

BlockEvent MakeEvent(EventType type, std::string key, const UUID& tiler) {
    BlockEvent event;
    event.type = type;
    event.key = std::move(key);
    event.tiler_id = tiler;
    event.size_bytes = 4096;
    return event;
}

/**
 * @class RecordingPolicy
 * @brief A PlacementPolicy that only remembers, and answers Consume with
 *        whatever the test scripted. Scripting the commands is what lets the
 *        dedup assertions name exact requests instead of depending on what a
 *        real policy happens to propose for a given fact.
 */
class RecordingConsumer final : public EventConsumer {
   public:
    /**
     * The two delivery modes, under their old names. A queued delivery is
     * what the shard worker does; an inline one is the producer applying a
     * lifecycle event it could not queue. Keeping the names means every
     * assertion written against the single-consumer center still says what it
     * said before.
     */
    enum class CallKind : uint8_t { CONSUME, APPLY_INLINE };

    RecordingConsumer() = default;
    RecordingConsumer(std::string name, uint32_t mask)
        : name_(std::move(name)), mask_(mask) {}

    Subscription subscription_info() const override {
        Subscription subscription;
        subscription.name = name_;
        subscription.event_mask = mask_;
        return subscription;
    }

    /** The Nth Consume returns the Nth scripted list, then nothing. */
    void script_next(std::vector<MovementRequest> commands) {
        std::lock_guard<std::mutex> lock(mu_);
        scripted_.push_back(std::move(commands));
    }

    ConsumeResult consume(const BlockEvent& event, DeliveryMode mode) override {
        std::vector<MovementRequest> commands;
        {
            std::lock_guard<std::mutex> lock(mu_);
            calls_.push_back(Call{mode == DeliveryMode::INLINE
                                      ? CallKind::APPLY_INLINE
                                      : CallKind::CONSUME,
                                  event});
            if (mode == DeliveryMode::QUEUED && !scripted_.empty()) {
                commands = std::move(scripted_.front());
                scripted_.pop_front();
            }
        }
        cv_.notify_all();
        return commands.empty() ? ConsumeResult::APPLIED
                                : ConsumeResult::COMMAND_ENQUEUED;
    }

    std::vector<BlockEvent> events_of(CallKind kind) const {
        std::lock_guard<std::mutex> lock(mu_);
        std::vector<BlockEvent> events;
        for (const auto& call : calls_) {
            if (call.kind == kind) events.push_back(call.event);
        }
        return events;
    }

    size_t count_of(CallKind kind) const { return events_of(kind).size(); }

    size_t total_calls() const {
        std::lock_guard<std::mutex> lock(mu_);
        return calls_.size();
    }

    /** False if the calls never arrived, which means a worker is stuck. */
    bool wait_for_total_calls(size_t expected) const {
        std::unique_lock<std::mutex> lock(mu_);
        return cv_.wait_for(lock, LIVENESS_BOUND,
                            [&] { return calls_.size() >= expected; });
    }

   private:
    struct Call {
        CallKind kind;
        BlockEvent event;
    };

    std::string name_ = "recording";
    uint32_t mask_ = SubscriptionMask(
        {EventType::ACCESS, EventType::COMMIT, EventType::DELETE,
         EventType::ALLOCATION_FAILURE, EventType::WATERMARK});
    mutable std::mutex mu_;
    mutable std::condition_variable cv_;
    std::vector<Call> calls_;
    std::deque<std::vector<MovementRequest>> scripted_;
};

/** A value with something to fold, so a fold can be told from a drop. */
struct Sample {
    std::string key;
    int count = 1;
};

BoundedQueue<Sample>::Coalescer SumSamplesWithTheSameKey() {
    return [](Sample& existing, const Sample& incoming) {
        if (existing.key != incoming.key) return false;
        existing.count += incoming.count;
        return true;
    };
}

}  // namespace

// ---------------------------------------------------------------------------
// BoundedQueue
// ---------------------------------------------------------------------------

TEST(BoundedQueueTest, PushAndPopRoundTripInOrder) {
    BoundedQueue<int> queue(4);
    EXPECT_EQ(queue.capacity(), 4U);
    EXPECT_EQ(queue.size(), 0U);

    EXPECT_EQ(queue.push(1, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.push(2, QueuePushMode::RELIABLE),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.size(), 2U);

    EXPECT_EQ(queue.pop(), std::optional<int>(1));
    EXPECT_EQ(queue.pop(), std::optional<int>(2));
    EXPECT_EQ(queue.size(), 0U);
    EXPECT_EQ(queue.dropped_count(), 0U);
    EXPECT_EQ(queue.coalesced_count(), 0U);
}

// The answer to a full queue is the same for both modes on purpose: a
// reliable push must get a deterministic value back so its producer can apply
// the event itself. Blocking here would drive a stalled policy worker into
// every write path.
TEST(BoundedQueueTest, AFullQueueReportsDroppedForEveryPushMode) {
    BoundedQueue<int> queue(2);
    ASSERT_EQ(queue.push(1, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(queue.push(2, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(queue.push(3, QueuePushMode::BEST_EFFORT),
              QueuePushResult::DROPPED);
    EXPECT_EQ(queue.push(4, QueuePushMode::RELIABLE), QueuePushResult::DROPPED);

    EXPECT_EQ(queue.dropped_count(), 2U);
    // The queued values are the ones that arrived first; a full queue rejects
    // newcomers rather than evicting what a consumer is about to read.
    EXPECT_EQ(queue.size(), 2U);
    EXPECT_EQ(queue.pop(), std::optional<int>(1));
    EXPECT_EQ(queue.pop(), std::optional<int>(2));
}

// Shutdown has to release a consumer that is already parked, or stop() would
// join a thread that never returns.
TEST(BoundedQueueTest, CloseWakesABlockedPopWithNoValue) {
    BoundedQueue<int> queue(2);
    auto popped =
        std::async(std::launch::async, [&queue] { return queue.pop(); });

    queue.close();
    ASSERT_EQ(popped.wait_for(LIVENESS_BOUND), std::future_status::ready)
        << "Close() left a consumer parked in Pop()";
    EXPECT_FALSE(popped.get().has_value());

    // Still empty and still closed: every later Pop answers at once.
    EXPECT_FALSE(queue.pop().has_value());
}

TEST(BoundedQueueTest, PushOnAClosedQueueIsRejectedRatherThanQueued) {
    BoundedQueue<int> queue(4);
    ASSERT_EQ(queue.push(1, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    queue.close();

    EXPECT_EQ(queue.push(2, QueuePushMode::BEST_EFFORT),
              QueuePushResult::CLOSED);
    EXPECT_EQ(queue.push(3, QueuePushMode::RELIABLE), QueuePushResult::CLOSED);
    // CLOSED is not DROPPED: nothing was lost, so the drop counter must not
    // move and a draining shutdown still sees what was already queued.
    EXPECT_EQ(queue.dropped_count(), 0U);
    EXPECT_EQ(queue.size(), 1U);
    EXPECT_EQ(queue.try_pop(), std::optional<int>(1));
}

TEST(BoundedQueueTest, TryPopNeverWaitsForAProducer) {
    BoundedQueue<int> queue(4);
    EXPECT_FALSE(queue.try_pop().has_value());

    ASSERT_EQ(queue.push(7, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.try_pop(), std::optional<int>(7));
    EXPECT_FALSE(queue.try_pop().has_value());
}

TEST(BoundedQueueTest, ClearDiscardsEverythingQueuedAndLeavesTheQueueUsable) {
    BoundedQueue<int> queue(4);
    ASSERT_EQ(queue.push(1, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(queue.push(2, QueuePushMode::RELIABLE),
              QueuePushResult::ENQUEUED);

    queue.clear();
    EXPECT_EQ(queue.size(), 0U);
    EXPECT_FALSE(queue.try_pop().has_value());
    // clear() drops content, not the queue itself: a cancelling shutdown
    // clears before it closes, and the two steps must stay independent.
    EXPECT_EQ(queue.push(3, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.try_pop(), std::optional<int>(3));
}

TEST(BoundedQueueTest, TheCoalescerFoldsAMatchingEntryWhenTheQueueIsFull) {
    BoundedQueue<Sample> queue(1, SumSamplesWithTheSameKey());
    ASSERT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::COALESCED);
    EXPECT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::COALESCED);
    // A fold that never reaches the queued value would be a silent drop
    // wearing a different name, so the merged payload is what is checked.
    EXPECT_EQ(queue.coalesced_count(), 2U);
    EXPECT_EQ(queue.dropped_count(), 0U);
    ASSERT_EQ(queue.size(), 1U);
    auto merged = queue.try_pop();
    ASSERT_TRUE(merged.has_value());
    EXPECT_EQ(merged->count, 3);

    // Nothing to fold into means the value is simply lost.
    ASSERT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.push(Sample{"b", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::DROPPED);
    EXPECT_EQ(queue.dropped_count(), 1U);
    EXPECT_EQ(queue.coalesced_count(), 2U);
}

// This is what separates BoundedQueue from bounded_dedup_queue: coalescing is
// a spill valve for a full queue, not a deduplicator on every push. Folding
// while there is room would silently discard facts the consumer could have
// processed individually.
TEST(BoundedQueueTest, TheCoalescerIsOnlyConsultedOnAFullQueue) {
    BoundedQueue<Sample> queue(2, SumSamplesWithTheSameKey());
    ASSERT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.push(Sample{"a", 1}, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(queue.coalesced_count(), 0U);
    EXPECT_EQ(queue.size(), 2U);
    EXPECT_EQ(queue.try_pop()->count, 1);
    EXPECT_EQ(queue.try_pop()->count, 1);
}

// A capacity of zero would make every push fail forever, which for the
// movement queue means no command is ever executed again.
TEST(BoundedQueueTest, ZeroCapacityIsClampedToOne) {
    BoundedQueue<int> queue(0);
    EXPECT_EQ(queue.capacity(), 1U);
    EXPECT_EQ(queue.push(1, QueuePushMode::BEST_EFFORT),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(queue.push(2, QueuePushMode::BEST_EFFORT),
              QueuePushResult::DROPPED);
}

// ---------------------------------------------------------------------------
// EventCenter
// ---------------------------------------------------------------------------

class EventCenterTest : public ::testing::Test {
   protected:
    using CallKind = RecordingConsumer::CallKind;

    static void SetUpTestSuite() {
        static std::once_flag logging_once;
        std::call_once(logging_once, [] {
            google::InitGoogleLogging("EventCenterTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        registry_ = BlockRegistry(BlockRegistryConfig{});
        policy_ = std::make_unique<RecordingConsumer>();
    }

    void TearDown() override {
        if (center_) center_->stop(EventCenterStopMode::CANCEL);
        center_.reset();
    }

    // A single shard on purpose: "the queue is full" is only a statement a
    // test can make when every key lands in the same queue.
    void make_center_(size_t event_capacity, size_t /*unused*/ = 0) {
        EventCenterConfig config;
        config.shard_count = 1;
        config.event_queue_capacity = event_capacity;
        center_ = std::make_shared<EventCenter>(config);
        CHECK(center_->register_consumer(policy_.get()).has_value());
    }

    QueuePushResult publish_(EventType type, std::string key,
                             const UUID& tiler) {
        return center_->publish(MakeEvent(type, std::move(key), tiler));
    }

    /** A live registration, kept strong so its weak handles stay upgradable. */
    WeakBlockRegistrationHandle registration_(std::string_view key) {
        auto handle = registry_.register_block(key);
        CHECK(handle.has_value()) << "test setup: Register failed";
        registrations_.push_back(handle.value());
        return handle->downgrade();
    }

    static MovementRequest make_request_(
        MovementKind kind, const WeakBlockRegistrationHandle& registration,
        const BlockId& source_block, const UUID& source, const UUID& dest) {
        MovementRequest request;
        request.kind = kind;
        request.key = "movement_key";
        request.source_tiler = source;
        request.destination_tiler = dest;
        request.source_block_id = source_block;
        request.registration = registration;
        return request;
    }

    BlockRegistry registry_;
    std::vector<BlockRegistrationHandle> registrations_;
    std::unique_ptr<RecordingConsumer> policy_;
    std::shared_ptr<EventCenter> center_;
};

// Access is a sampling signal. Folding a burst is what stops it from pushing
// the lifecycle events queued behind it out of a full queue.
TEST_F(EventCenterTest, RepeatedAccessOnOneKeyAndTierFoldsIntoTheQueuedFact) {
    make_center_(/*event_capacity=*/1, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::ACCESS, "hot", TILER_A),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(publish_(EventType::ACCESS, "hot", TILER_A),
              QueuePushResult::COALESCED);
    EXPECT_EQ(publish_(EventType::ACCESS, "hot", TILER_A),
              QueuePushResult::COALESCED);

    const EventCenterMetrics metrics = center_->metrics();
    EXPECT_EQ(metrics.events_coalesced, 2U);
    EXPECT_EQ(metrics.events_enqueued, 1U);
    EXPECT_EQ(metrics.event_queue_depth, 1U);

    center_->drain_for_test();
    EXPECT_EQ(policy_->count_of(CallKind::CONSUME), 1U);
}

// Coalescing is only sound when the two facts really are the same fact: a
// different key is a different object, and the same key on another tier is a
// different replica, so folding either would corrupt the policy's view.
TEST_F(EventCenterTest, OnlyAccessOnTheSameKeyAndTierIsAllowedToFold) {
    make_center_(/*event_capacity=*/1, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::ACCESS, "hot", TILER_A),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(publish_(EventType::ACCESS, "cold", TILER_A),
              QueuePushResult::DROPPED);
    EXPECT_EQ(publish_(EventType::ACCESS, "hot", TILER_B),
              QueuePushResult::DROPPED);
    EXPECT_EQ(publish_(EventType::ALLOCATION_FAILURE, "hot", TILER_A),
              QueuePushResult::DROPPED);

    const EventCenterMetrics metrics = center_->metrics();
    EXPECT_EQ(metrics.events_coalesced, 0U);
    EXPECT_EQ(metrics.event_queue_depth, 1U);
}

TEST_F(EventCenterTest, AnAccessEventThatCannotBeQueuedIsSimplyLost) {
    make_center_(/*event_capacity=*/1, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::ACCESS, "hot", TILER_A),
              QueuePushResult::ENQUEUED);

    EXPECT_EQ(publish_(EventType::ACCESS, "cold", TILER_A),
              QueuePushResult::DROPPED);

    // Best effort means exactly that: no synchronous policy work on the
    // reader's thread, and no inline accounting either.
    EXPECT_EQ(policy_->count_of(CallKind::APPLY_INLINE), 0U);
    EXPECT_EQ(center_->metrics().lifecycle_event_inline_applied, 0U);
    EXPECT_EQ(center_->metrics().events_enqueued, 1U);
}

// Commit and Delete events may not be silently
// lost, and may not block their publisher either. A full queue therefore
// leaves exactly one option, applying the fact on the producer's thread.
TEST_F(EventCenterTest, ALifecycleEventThatCannotBeQueuedIsAppliedInline) {
    make_center_(/*event_capacity=*/1, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::ACCESS, "filler", TILER_A),
              QueuePushResult::ENQUEUED);

    // Published from another thread with a liveness bound, because the
    // failure being pinned is a producer parking on a full queue and only an
    // off-thread publish can tell "hung" from "finished".
    auto published = std::async(std::launch::async, [this] {
        std::vector<QueuePushResult> results;
        results.push_back(publish_(EventType::COMMIT, "commit_key", TILER_A));
        results.push_back(publish_(EventType::DELETE, "delete_key", TILER_A));
        return results;
    });
    ASSERT_EQ(published.wait_for(LIVENESS_BOUND), std::future_status::ready)
        << "Publish blocked on a full event queue";

    const std::vector<QueuePushResult> results = published.get();
    ASSERT_EQ(results.size(), 2U);
    EXPECT_EQ(results[0], QueuePushResult::DROPPED);
    EXPECT_EQ(results[1], QueuePushResult::DROPPED);

    const std::vector<BlockEvent> applied =
        policy_->events_of(CallKind::APPLY_INLINE);
    ASSERT_EQ(applied.size(), 2U);
    EXPECT_EQ(applied[0].type, EventType::COMMIT);
    EXPECT_EQ(applied[0].key, "commit_key");
    EXPECT_EQ(applied[1].type, EventType::DELETE);
    EXPECT_EQ(applied[1].key, "delete_key");

    const EventCenterMetrics metrics = center_->metrics();
    EXPECT_EQ(metrics.lifecycle_event_inline_applied, 2U);
    // Applied, not queued: the queue is exactly as full as it was, and the
    // asynchronous path never ran for these two facts.
    EXPECT_EQ(metrics.events_enqueued, 1U);
    EXPECT_EQ(metrics.event_queue_depth, 1U);
    EXPECT_EQ(policy_->count_of(CallKind::CONSUME), 0U);
}

TEST_F(EventCenterTest, PublishAfterStopIsRejectedAndNotAppliedInline) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    center_->stop(EventCenterStopMode::DRAIN);

    EXPECT_EQ(publish_(EventType::COMMIT, "late_commit", TILER_A),
              QueuePushResult::CLOSED);
    EXPECT_EQ(publish_(EventType::DELETE, "late_delete", TILER_A),
              QueuePushResult::CLOSED);
    EXPECT_EQ(publish_(EventType::ACCESS, "late_access", TILER_A),
              QueuePushResult::CLOSED);

    EXPECT_EQ(policy_->total_calls(), 0U);
    EXPECT_EQ(center_->metrics().lifecycle_event_inline_applied, 0U);
}

// A Commit published just before Stop still has to reach the policy, so a
// draining stop consumes the backlog before it closes the queues.
TEST_F(EventCenterTest, ADrainingStopAppliesWhatWasStillQueued) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::COMMIT, "drain_first", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::ACCESS, "drain_second", TILER_A),
              QueuePushResult::ENQUEUED);

    center_->stop(EventCenterStopMode::DRAIN);

    const std::vector<BlockEvent> consumed =
        policy_->events_of(CallKind::CONSUME);
    ASSERT_EQ(consumed.size(), 2U);
    EXPECT_EQ(consumed[0].key, "drain_first");
    EXPECT_EQ(consumed[1].key, "drain_second");
    EXPECT_TRUE(center_->is_stopped());
}

// The other half of the choice: a cancelling stop is for a teardown that can
// no longer afford to call into the policy at all, so the backlog is dropped.
TEST_F(EventCenterTest, ACancellingStopDiscardsWhatWasStillQueued) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    ASSERT_EQ(publish_(EventType::COMMIT, "cancel_first", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::ACCESS, "cancel_second", TILER_A),
              QueuePushResult::ENQUEUED);

    center_->stop(EventCenterStopMode::CANCEL);

    EXPECT_EQ(policy_->total_calls(), 0U);
    EXPECT_TRUE(center_->is_stopped());
    EXPECT_EQ(center_->metrics().event_queue_depth, 0U);
}

// The destructor calls Stop as well, so a second Stop must be a no-op rather
// than a second join of already-joined threads.
TEST_F(EventCenterTest, StopIsIdempotentAndLeavesNoWorkerRunning) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    const WeakBlockRegistrationHandle registration = registration_("worker");
    policy_->script_next(
        {make_request_(MovementKind::REPLICATE, registration,
                       BlockId{TILER_A, 3, 1}, TILER_A, TILER_B)});
    center_->start();

    ASSERT_EQ(publish_(EventType::COMMIT, "worker", TILER_A),
              QueuePushResult::ENQUEUED);
    // The shard worker, not the test thread, is what turns the fact into a
    // command here.
    ASSERT_TRUE(policy_->wait_for_total_calls(1))
        << "the shard worker never consumed the queued fact";

    center_->stop(EventCenterStopMode::DRAIN);
    const size_t calls_after_stop = policy_->total_calls();

    center_->stop(EventCenterStopMode::CANCEL);
    center_->stop(EventCenterStopMode::DRAIN);
    EXPECT_TRUE(center_->is_stopped());
    EXPECT_EQ(policy_->total_calls(), calls_after_stop);
}

// ---------------------------------------------------------------------------
// EventPublisher
// ---------------------------------------------------------------------------

// A producer built before its sink exists (or in a test that never wires one)
// must degrade to "closed", not to a null dereference.
TEST_F(EventCenterTest, ADefaultConstructedPublisherReportsClosed) {
    EventPublisher publisher;
    EXPECT_FALSE(publisher.is_attached());
    EXPECT_EQ(
        publisher.publish(MakeEvent(EventType::COMMIT, "orphan", TILER_A)),
        QueuePushResult::CLOSED);
}

// The handle is weak precisely so a producer can still be running while the
// center is torn down; losing a fact then beats keeping the sink alive from
// the producer side.
TEST_F(EventCenterTest, APublisherWhoseSinkIsGoneReportsClosed) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    EventPublisher publisher = center_->publisher();
    ASSERT_TRUE(publisher.is_attached());
    ASSERT_EQ(publisher.publish(MakeEvent(EventType::ACCESS, "live", TILER_A)),
              QueuePushResult::ENQUEUED);

    center_->stop(EventCenterStopMode::CANCEL);
    center_.reset();

    EXPECT_FALSE(publisher.is_attached());
    EXPECT_EQ(
        publisher.publish(MakeEvent(EventType::COMMIT, "after_sink", TILER_A)),
        QueuePushResult::CLOSED);
}

// ---------------------------------------------------------------------------
// Broadcast
// ---------------------------------------------------------------------------

// The defining property of the pub/sub model: an accepted event reaches every
// consumer subscribed to its type, and reaches each of them once. A center
// that delivered to the first subscriber only would look correct in every
// single-consumer test in this file.
TEST_F(EventCenterTest, EveryAcceptedEventReachesEverySubscriberExactlyOnce) {
    make_center_(/*event_capacity=*/16, /*movement_capacity=*/8);
    RecordingConsumer second("second", SubscriptionMask({EventType::COMMIT}));
    RecordingConsumer third("third", SubscriptionMask({EventType::COMMIT}));
    ASSERT_TRUE(center_->register_consumer(&second).has_value());
    ASSERT_TRUE(center_->register_consumer(&third).has_value());

    ASSERT_EQ(publish_(EventType::COMMIT, "fan", TILER_A),
              QueuePushResult::ENQUEUED);
    center_->drain_for_test();

    EXPECT_EQ(policy_->count_of(CallKind::CONSUME), 1U);
    EXPECT_EQ(second.count_of(CallKind::CONSUME), 1U);
    EXPECT_EQ(third.count_of(CallKind::CONSUME), 1U);

    const EventCenterMetrics metrics = center_->metrics();
    EXPECT_EQ(metrics.events_broadcast, 1U);
    EXPECT_EQ(metrics.consumer_deliveries, 3U);
}

// A consumer sees only what it asked for. Without this the subscription is
// decoration and every consumer pays for every event.
TEST_F(EventCenterTest, AConsumerNeverSeesATypeItDidNotSubscribeTo) {
    make_center_(/*event_capacity=*/16, /*movement_capacity=*/8);
    RecordingConsumer commits_only("commits",
                                   SubscriptionMask({EventType::COMMIT}));
    ASSERT_TRUE(center_->register_consumer(&commits_only).has_value());

    ASSERT_EQ(publish_(EventType::ACCESS, "only_access", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::COMMIT, "a_commit", TILER_A),
              QueuePushResult::ENQUEUED);
    center_->drain_for_test();

    EXPECT_EQ(commits_only.count_of(CallKind::CONSUME), 1U);
    const auto seen = commits_only.events_of(CallKind::CONSUME);
    ASSERT_EQ(seen.size(), 1U);
    EXPECT_EQ(seen[0].type, EventType::COMMIT);
    // The subscriber to everything still saw both.
    EXPECT_EQ(policy_->count_of(CallKind::CONSUME), 2U);
}

// Ordering is per consumer, not merely global: two consumers must each see a
// key's Commit before its Delete, or one of them will act on a block the other
// already knows is gone.
TEST_F(EventCenterTest, EveryConsumerSeesOneKeysEventsInOrder) {
    make_center_(/*event_capacity=*/16, /*movement_capacity=*/8);
    RecordingConsumer second(
        "second", SubscriptionMask({EventType::COMMIT, EventType::ACCESS,
                                    EventType::DELETE}));
    ASSERT_TRUE(center_->register_consumer(&second).has_value());

    ASSERT_EQ(publish_(EventType::COMMIT, "ordered", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::ACCESS, "ordered", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::DELETE, "ordered", TILER_A),
              QueuePushResult::ENQUEUED);
    center_->drain_for_test();

    for (const RecordingConsumer* consumer : {policy_.get(), &second}) {
        const auto seen = consumer->events_of(CallKind::CONSUME);
        ASSERT_EQ(seen.size(), 3U);
        EXPECT_EQ(seen[0].type, EventType::COMMIT);
        EXPECT_EQ(seen[1].type, EventType::ACCESS);
        EXPECT_EQ(seen[2].type, EventType::DELETE);
    }
}

// The inline fallback is a delivery path like any other: a lifecycle event
// that could not be queued still has to reach every subscriber, or one
// consumer's state silently diverges from the rest exactly when the node is
// busiest.
TEST_F(EventCenterTest, TheInlineFallbackAlsoReachesEverySubscriber) {
    make_center_(/*event_capacity=*/1, /*movement_capacity=*/8);
    RecordingConsumer second("second", SubscriptionMask({EventType::COMMIT}));
    ASSERT_TRUE(center_->register_consumer(&second).has_value());

    // Fill the single slot, then publish a lifecycle event into a full queue.
    ASSERT_EQ(publish_(EventType::COMMIT, "filler", TILER_A),
              QueuePushResult::ENQUEUED);
    auto commit = MakeEvent(EventType::COMMIT, "inlined", TILER_A);
    commit.commit_source = CommitSource::USER_WRITE;
    ASSERT_EQ(center_->publish(std::move(commit)), QueuePushResult::DROPPED);

    EXPECT_EQ(policy_->count_of(CallKind::APPLY_INLINE), 1U);
    const auto events = second.events_of(CallKind::APPLY_INLINE);
    ASSERT_EQ(events.size(), 1U);
    EXPECT_EQ(events.front().commit_source, CommitSource::USER_WRITE);
    EXPECT_EQ(center_->metrics().lifecycle_event_inline_applied, 1U);
}

// A read burst must not push a lifecycle event onto the inline path. The
// inline path applies the event immediately, ahead of everything already
// queued for that key -- so a Delete could be applied before the Commit that
// is still waiting in the shard queue, and with N consumers that is N
// out-of-order deliveries. The reserve is what keeps the fallback for a flood
// of lifecycle events rather than a consequence of reads.
TEST_F(EventCenterTest, AReadBurstDoesNotPushLifecycleEventsInline) {
    make_center_(/*event_capacity=*/16, /*movement_capacity=*/8);

    // No worker is running, so nothing drains: the queue fills as far as the
    // best-effort limit and stops.
    size_t accepted = 0;
    for (int i = 0; i < 64; ++i) {
        if (publish_(EventType::ACCESS, "burst" + std::to_string(i), TILER_A) ==
            QueuePushResult::ENQUEUED) {
            ++accepted;
        }
    }
    ASSERT_GT(accepted, 0U) << "the burst never got in, so nothing is proven";
    ASSERT_LT(accepted, 16U)
        << "the access stream filled the whole queue, leaving no reserve";

    // The lifecycle event still gets a slot.
    EXPECT_EQ(publish_(EventType::COMMIT, "after_burst", TILER_A),
              QueuePushResult::ENQUEUED);
    EXPECT_EQ(center_->metrics().lifecycle_event_inline_applied, 0U);
    // And the dropped reads are visible rather than silent.
    EXPECT_GT(center_->metrics().events_dropped, 0U);
}

// ---------------------------------------------------------------------------
// Registration
// ---------------------------------------------------------------------------

TEST_F(EventCenterTest, RegistrationIsFrozenOnceTheCenterStarts) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    center_->start();

    RecordingConsumer late("late", SubscriptionMask({EventType::COMMIT}));
    auto refused = center_->register_consumer(&late);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(EventCenterTest, ADuplicateConsumerNameIsRefused) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    // Same name as the fixture's consumer: names are metric labels, and two
    // consumers sharing one would merge their counters into nonsense.
    RecordingConsumer clash("recording", SubscriptionMask({EventType::COMMIT}));
    auto refused = center_->register_consumer(&clash);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(EventCenterTest, AConsumerThatWantsNothingIsRefused) {
    make_center_(/*event_capacity=*/8, /*movement_capacity=*/8);
    RecordingConsumer silent("silent", 0);
    auto refused = center_->register_consumer(&silent);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::INVALID_PARAMS);

    EXPECT_FALSE(center_->register_consumer(nullptr).has_value());
}

// ---------------------------------------------------------------------------
// Per-consumer accounting
// ---------------------------------------------------------------------------

// A failing consumer must be visible. The design is explicit that a Failed
// result is counted and alarmed on rather than swallowed, because a consumer
// that cannot apply a fact has diverged from the index.
TEST_F(EventCenterTest, EachConsumersOutcomesAreCountedSeparately) {
    make_center_(/*event_capacity=*/16, /*movement_capacity=*/8);
    RecordingConsumer second("second", SubscriptionMask({EventType::COMMIT}));
    ASSERT_TRUE(center_->register_consumer(&second).has_value());

    ASSERT_EQ(publish_(EventType::COMMIT, "counted", TILER_A),
              QueuePushResult::ENQUEUED);
    ASSERT_EQ(publish_(EventType::ACCESS, "counted", TILER_A),
              QueuePushResult::ENQUEUED);
    center_->drain_for_test();

    const EventCenterMetrics metrics = center_->metrics();
    ASSERT_EQ(metrics.consumers.size(), 2U);
    EXPECT_EQ(metrics.consumers[0].name, "recording");
    EXPECT_EQ(metrics.consumers[1].name, "second");
    // The first saw both events, the second only the commit.
    EXPECT_EQ(metrics.consumers[0].applied, 2U);
    EXPECT_EQ(metrics.consumers[1].applied, 1U);
}

}  // namespace mooncake
