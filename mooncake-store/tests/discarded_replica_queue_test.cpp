#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <memory>
#include <utility>
#include <vector>

#include "allocator.h"
#include "master_metric_manager.h"
#include "storage/discarded_replica_queue.h"
#include "replica.h"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

std::vector<Replica> MakeGroup(OffsetBufferAllocator& allocator,
                               ReplicaType type = ReplicaType::MEMORY) {
    auto buffer = allocator.allocate(256);
    EXPECT_NE(buffer, nullptr);
    if (!buffer) return {};
    std::vector<Replica> replicas;
    replicas.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING, type);
    return replicas;
}

TEST(DiscardedReplicaQueueTest, EmptyGroupsHaveNoAccounting) {
    auto& metrics = MasterMetricManager::instance();
    const auto discarded = metrics.get_put_start_discard_cnt();
    const auto released = metrics.get_put_start_release_cnt();
    DiscardedReplicaQueue queue;
    queue.Push(std::vector<Replica>{}, {});
    queue.DrainAll();
    EXPECT_EQ(metrics.get_put_start_discard_cnt(), discarded);
    EXPECT_EQ(metrics.get_put_start_release_cnt(), released);
}

TEST(DiscardedReplicaQueueTest, ReleasesOutOfOrderDeadlinesOncePerGroup) {
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    auto& metrics = MasterMetricManager::instance();
    const auto discarded = metrics.get_put_start_discard_cnt();
    const auto released = metrics.get_put_start_release_cnt();
    const auto staged = metrics.get_put_start_discarded_staging_size();
    DiscardedReplicaQueue queue;
    const DiscardedReplicaQueue::TimePoint now{};
    queue.Push(MakeGroup(*allocator), now + 1s);
    auto group = MakeGroup(*allocator);
    auto extra = allocator->allocate(256);
    ASSERT_NE(extra, nullptr);
    group.emplace_back(std::move(extra), ReplicaStatus::PROCESSING);
    DiscardedReplicaQueue::Batch batch;
    batch.emplace_back(std::move(group), now);
    batch.emplace_back(MakeGroup(*allocator, ReplicaType::NOF_SSD), now);
    queue.Push(std::move(batch));

    EXPECT_EQ(queue.ReleaseDue(now - 1ms), 0u);
    EXPECT_EQ(allocator->size(), 1024u);
    EXPECT_EQ(metrics.get_put_start_discard_cnt(), discarded + 3);
    EXPECT_EQ(metrics.get_put_start_discarded_staging_size(), staged + 768);
    EXPECT_EQ(queue.ReleaseDue(now), 1u);
    EXPECT_EQ(allocator->size(), 256u);
    EXPECT_EQ(metrics.get_put_start_release_cnt(), released + 2);
    EXPECT_EQ(metrics.get_put_start_discarded_staging_size(), staged + 256);
    EXPECT_EQ(queue.ReleaseDue(now), 0u);
    EXPECT_EQ(queue.ReleaseDue(now + 1s), 1u);
    EXPECT_EQ(allocator->size(), 0u);
    EXPECT_EQ(metrics.get_put_start_release_cnt(), released + 3);
    EXPECT_EQ(metrics.get_put_start_discarded_staging_size(), staged);
}

TEST(DiscardedReplicaQueueTest, ShutdownDrainsFutureDeadlinesOnlyOnce) {
    auto allocator = std::make_shared<OffsetBufferAllocator>(
        "seg", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    DiscardedReplicaQueue queue;
    const auto deadline = DiscardedReplicaQueue::TimePoint::max();
    queue.Push(MakeGroup(*allocator), deadline);
    ASSERT_EQ(allocator->size(), 256u);
    queue.DrainAll();
    EXPECT_EQ(allocator->size(), 0u);
    queue.DrainAll();
    EXPECT_EQ(queue.ReleaseDue(deadline), 0u);
}

class BlockingAllocator final : public OffsetBufferAllocator {
   public:
    using OffsetBufferAllocator::OffsetBufferAllocator;

    void deallocate(AllocatedBuffer* handle) override {
        entered.set_value();
        EXPECT_EQ(resume.get_future().wait_for(15s), std::future_status::ready);
        OffsetBufferAllocator::deallocate(handle);
    }

    std::promise<void> entered;
    std::promise<void> resume;
};

TEST(DiscardedReplicaQueueTest, BlockedDeallocationDoesNotBlockQueue) {
    auto slow = std::make_shared<BlockingAllocator>(
        "slow", 0x100000, 64 * 1024 * 1024, "tcp://127.0.0.1:9100", "tcp");
    auto fast = std::make_shared<OffsetBufferAllocator>(
        "fast", 0x200000, 64 * 1024 * 1024, "tcp://127.0.0.1:9200", "tcp");
    DiscardedReplicaQueue queue;
    const DiscardedReplicaQueue::TimePoint now{};
    auto entered = slow->entered.get_future();
    queue.Push(MakeGroup(*slow), now);
    auto first =
        std::async(std::launch::async, [&] { return queue.ReleaseDue(now); });
    EXPECT_EQ(entered.wait_for(5s), std::future_status::ready);
    auto second = std::async(std::launch::async, [&] {
        queue.Push(MakeGroup(*fast), now);
        return queue.ReleaseDue(now);
    });
    // Always unblock the allocator before joining, even on a lock regression.
    const auto progress = second.wait_for(5s);
    slow->resume.set_value();
    EXPECT_EQ(progress, std::future_status::ready);
    EXPECT_EQ(first.get(), 1u);
    EXPECT_EQ(second.get(), 1u);
    EXPECT_EQ(slow->size(), 0u);
    EXPECT_EQ(fast->size(), 0u);
}

}  // namespace
}  // namespace mooncake
