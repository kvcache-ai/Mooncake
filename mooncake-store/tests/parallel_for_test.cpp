#include "parallel_for.h"
#include "thread_pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <functional>
#include <future>
#include <stdexcept>
#include <vector>

namespace mooncake {
namespace {

TEST(ParallelForTest, EmptyBatchNeedsNoWorkers) {
    ThreadPool pool(0);
    auto process = [](size_t) {
        ADD_FAILURE() << "Unexpected callback";
        return LoopControl::Continue;
    };
    EXPECT_FALSE(ParallelFor(pool, 0, process));
    auto status = ParallelFor(pool, 1, process);
    ASSERT_TRUE(status);
    EXPECT_THROW(std::rethrow_exception(status), std::invalid_argument);
}

TEST(ParallelForTest, ConcurrentCallersShareWorkerLimit) {
    ThreadPool pool(2);
    std::atomic<size_t> active{0};
    std::barrier start(2);
    auto batch = [&] {
        std::vector<int> visits(64);
        start.arrive_and_wait();
        auto status = ParallelFor(pool, visits.size(), [&](size_t i) {
            EXPECT_LE(++active, pool.size());
            ++visits[i];
            --active;
            return LoopControl::Continue;
        });
        EXPECT_FALSE(status);
        EXPECT_EQ(visits, std::vector<int>(visits.size(), 1));
    };
    auto other = std::async(std::launch::async, batch);
    batch();
    other.get();
}

TEST(ParallelForTest, BreakStopsNewClaimsAndJoinsOutstandingWork) {
    ThreadPool pool(2);
    std::promise<void> started;
    auto ready = started.get_future();
    std::promise<void> release;
    auto gate = release.get_future();
    std::atomic<size_t> visits{0};
    bool finished = false;
    auto status = ParallelFor(pool, 10, [&](size_t index) {
        ++visits;
        if (index == 0) {
            started.set_value();
            EXPECT_EQ(gate.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            finished = true;
        } else if (index == 1) {
            EXPECT_EQ(ready.wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            release.set_value();
        }
        return LoopControl::Break;
    });
    EXPECT_FALSE(status);
    EXPECT_TRUE(finished);
    EXPECT_EQ(visits.load(), 2u);
}

TEST(ParallelForTest, WorkerFailureStopsClaimsAndPoolRemainsUsable) {
    ThreadPool pool(1);
    size_t visits = 0;
    auto failed = ParallelFor(pool, 4, [&](size_t) -> LoopControl {
        ++visits;
        throw std::runtime_error("worker failure");
    });
    ASSERT_TRUE(failed);
    EXPECT_THROW(std::rethrow_exception(failed), std::runtime_error);
    EXPECT_EQ(visits, 1u);
    EXPECT_FALSE(
        ParallelFor(pool, 1, [](size_t) { return LoopControl::Continue; }));
}

class RejectSecondSubmission {
   public:
    size_t size() const { return 2; }
    void enqueue(std::function<void()> task) {
        if (submitted_++) {
            EXPECT_EQ(started.get_future().wait_for(std::chrono::seconds(5)),
                      std::future_status::ready);
            release.set_value();
            throw std::runtime_error("submission failure");
        }
        pool_.enqueue(std::move(task));
    }
    std::promise<void> started;
    std::promise<void> release;

   private:
    size_t submitted_ = 0;
    ThreadPool pool_{1};
};

TEST(ParallelForTest, PartialSubmissionJoinsAndPreservesException) {
    RejectSecondSubmission pool;
    bool finished = false;
    auto error = ParallelFor(pool, 2, [&](size_t i) {
        EXPECT_EQ(i, 0u);
        pool.started.set_value();
        EXPECT_EQ(pool.release.get_future().wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        finished = true;
        return LoopControl::Break;
    });
    ASSERT_TRUE(error);
    EXPECT_THROW(std::rethrow_exception(error), std::runtime_error);
    EXPECT_TRUE(finished);
}

}  // namespace
}  // namespace mooncake
