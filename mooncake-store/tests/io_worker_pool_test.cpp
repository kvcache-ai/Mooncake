#include "io_worker_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>

namespace mooncake {
namespace {

using namespace std::chrono_literals;
using Result = IoWorkerPool::Result;

Result Succeed() { return {}; }

TEST(IoWorkerPoolTest, AWaitingGroupDoesNotHoldUpAnotherGroupOrWorker) {
    auto pool = IoWorkerPool::Create(2, "mc-test");
    ASSERT_TRUE(pool);

    std::promise<void> started, release;
    auto gate = release.get_future();
    auto group_a = (*pool)->SubmitGroup(
        {{0, [&]() -> Result {
              started.set_value();
              EXPECT_EQ(gate.wait_for(5s), std::future_status::ready);
              return {};
          }}});
    ASSERT_TRUE(group_a);
    EXPECT_EQ(started.get_future().wait_for(2s), std::future_status::ready);

    auto group_b = (*pool)->SubmitGroup({{1, Succeed}});
    EXPECT_TRUE(group_b);
    auto waiting_a =
        std::async(std::launch::async, [&] { return group_a->Wait(); });
    auto waiting_b = std::async(std::launch::async, [&]() -> Result {
        if (!group_b) return tl::make_unexpected(group_b.error());
        return group_b->Wait();
    });
    EXPECT_EQ(waiting_b.wait_for(2s), std::future_status::ready);
    EXPECT_EQ(waiting_a.wait_for(0s), std::future_status::timeout);
    release.set_value();
    EXPECT_TRUE(waiting_a.get());
    EXPECT_TRUE(waiting_b.get());
}

TEST(IoWorkerPoolTest, PreservesFifoAcrossGroupsOnOneWorker) {
    auto pool = IoWorkerPool::Create(2, "mc-test");
    ASSERT_TRUE(pool);

    std::vector<int> seen;
    auto record = [&](int value) {
        return [&, value]() -> Result {
            seen.push_back(value);
            return {};
        };
    };

    auto groups = (*pool)->SubmitGroups(
        {{0, record(0), 0}, {2, record(1), 1}, {0, record(2), 0}}, {{}, {}});
    ASSERT_TRUE(groups);
    ASSERT_EQ(groups->size(), 2);
    EXPECT_TRUE((*groups)[0].Wait());
    EXPECT_TRUE((*groups)[1].Wait());
    EXPECT_EQ(seen, (std::vector<int>{0, 1, 2}));
}

TEST(IoWorkerPoolTest, GroupFailureCancelsSiblingsAndRunsItsFinalizer) {
    auto pool = IoWorkerPool::Create(1, "mc-test");
    ASSERT_TRUE(pool);

    int executed = 0, finalized = 0;
    auto groups = (*pool)->SubmitGroups(
        {{0, []() -> Result { throw std::runtime_error("job"); }, 0},
         {0,
          [&]() -> Result {
              ADD_FAILURE();
              return {};
          },
          0},
         {0,
          [&]() -> Result {
              ++executed;
              return {};
          },
          1}},
        {[&](Result result) -> Result {
             EXPECT_FALSE(result);
             ++finalized;
             return {};
         },
         {}});
    ASSERT_TRUE(groups);
    auto failed = (*groups)[0].Wait();
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE((*groups)[1].Wait());
    EXPECT_EQ(executed, 1);
    EXPECT_EQ(finalized, 1);
}

TEST(IoWorkerPoolTest, InvalidJobRejectsWholeSubmission) {
    auto pool = IoWorkerPool::Create(2, "mc-test");
    ASSERT_TRUE(pool);

    auto groups = (*pool)->SubmitGroups({{0,
                                          []() -> Result {
                                              ADD_FAILURE();
                                              return {};
                                          },
                                          0},
                                         {1, Succeed, 2}},
                                        {{}});
    ASSERT_FALSE(groups);
    EXPECT_EQ(groups.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE((*pool)->RunAll({{0, Succeed}, {1, Succeed}}));
}

TEST(IoWorkerPoolTest, WaitIncludesFinalizerAndItsError) {
    auto pool = IoWorkerPool::Create(1, "mc-test");
    ASSERT_TRUE(pool);
    std::promise<void> started, release;
    auto gate = release.get_future();
    auto group =
        (*pool)->SubmitGroup({{0, Succeed}}, [&](Result result) -> Result {
            EXPECT_TRUE(result);
            started.set_value();
            EXPECT_EQ(gate.wait_for(5s), std::future_status::ready);
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        });
    ASSERT_TRUE(group);

    auto waiting =
        std::async(std::launch::async, [&] { return group->Wait(); });
    EXPECT_EQ(started.get_future().wait_for(2s), std::future_status::ready);
    EXPECT_EQ(waiting.wait_for(0s), std::future_status::timeout);
    release.set_value();
    auto result = waiting.get();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::FILE_WRITE_FAIL);
}

TEST(IoWorkerPoolTest, ShutdownSettlesQueuedWorkAndRejectsNewWork) {
    auto pool = IoWorkerPool::Create(2, "mc-test");
    ASSERT_TRUE(pool);

    std::promise<void> started, release;
    auto gate = release.get_future();
    auto group = (*pool)->SubmitGroup(
        {{0,
          [&]() -> Result {
              started.set_value();
              EXPECT_EQ(gate.wait_for(5s), std::future_status::ready);
              return {};
          }},
         {0, []() -> Result {
              ADD_FAILURE();
              return {};
          }}});
    ASSERT_TRUE(group);
    EXPECT_EQ(started.get_future().wait_for(2s), std::future_status::ready);

    auto shutdown =
        std::async(std::launch::async, [&] { (*pool)->Shutdown(); });
    bool rejected = false;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline) {
        auto probe = (*pool)->SubmitGroup({{1, Succeed}});
        if (!probe) {
            EXPECT_EQ(probe.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            rejected = true;
            break;
        }
        probe->Wait();
    }
    EXPECT_TRUE(rejected);
    release.set_value();
    shutdown.get();

    // The handle also works after the pool owning the workers has gone away.
    pool->reset();
    auto stopped = group->Wait();
    ASSERT_FALSE(stopped);
    EXPECT_EQ(stopped.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

}  // namespace
}  // namespace mooncake
