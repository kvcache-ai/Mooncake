#include "parallel_for.h"
#include "real_client.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace mooncake {
namespace {

constexpr size_t kPoolWorkers = 4;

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

class OwnerReadTest : public ::testing::Test {
   protected:
    using Status = tl::expected<void, ErrorCode>;

    template <typename T, typename F, typename Pool>
    static auto Read(const std::vector<T>& owners, F&& read, Pool& pool) {
        return RealClient::parallel_read_owners(owners, read, pool);
    }
};

namespace {

TEST_F(OwnerReadTest, EmptyInputReturnsNoResults) {
    ThreadPool pool(kPoolWorkers);
    std::vector<int> items;

    const auto results =
        Read(items, [](const int&) -> Status { return {}; }, pool);

    EXPECT_TRUE(results.empty());
}

TEST_F(OwnerReadTest, ResultsFollowInputOrder) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{4, 1, 7, 2};

    const auto results = Read(
        items, [](int item) -> tl::expected<int, ErrorCode> { return item; },
        pool);

    ASSERT_EQ(results.size(), items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        ASSERT_TRUE(results[i]);
        EXPECT_EQ(*results[i], items[i]);
    }
}

TEST_F(OwnerReadTest, EveryItemIsInFlightAtOnce) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{0, 1, 2, 3};

    std::mutex mutex;
    std::condition_variable cv;
    size_t arrived = 0;
    std::atomic<bool> all_in_flight{false};

    const auto results = Read(
        items,
        [&](const int&) -> Status {
            std::unique_lock<std::mutex> lock(mutex);
            ++arrived;
            cv.notify_all();
            if (cv.wait_for(lock, std::chrono::seconds(5),
                            [&] { return arrived == items.size(); })) {
                all_in_flight.store(true);
            }
            return {};
        },
        pool);

    EXPECT_TRUE(all_in_flight.load());
    EXPECT_EQ(results.size(), items.size());
}

TEST_F(OwnerReadTest, MultiItemReadsRunOnlyOnPoolWorkers) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{0, 1, 2};
    std::vector<std::thread::id> ran_on(items.size());

    Read(
        items,
        [&](const int& item) -> Status {
            ran_on[item] = std::this_thread::get_id();
            return {};
        },
        pool);

    for (const auto& id : ran_on) {
        EXPECT_NE(id, std::this_thread::get_id());
        EXPECT_NE(id, std::thread::id{});
    }
}

TEST_F(OwnerReadTest, SingleItemNeverReachesThePool) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{0};
    std::thread::id ran_on;

    Read(
        items,
        [&](const int&) -> Status {
            ran_on = std::this_thread::get_id();
            return {};
        },
        pool);

    EXPECT_EQ(ran_on, std::this_thread::get_id());
}

TEST_F(OwnerReadTest, ThrowingTaskBecomesInternalErrorAndSparesTheRest) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{0, 1, 2, 3};

    const auto results = Read(
        items,
        [](const int& item) -> Status {
            if (item == 1) {
                throw std::runtime_error("boom");
            }
            if (item == 2) {
                throw 42;
            }
            return {};
        },
        pool);

    ASSERT_EQ(results.size(), items.size());
    EXPECT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::INTERNAL_ERROR);
    ASSERT_FALSE(results[2]);
    EXPECT_EQ(results[2].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(results[3]);
}

TEST_F(OwnerReadTest, ExpectedResultsCarryTheErrorAsUnexpected) {
    ThreadPool pool(kPoolWorkers);
    const std::vector<int> items{0, 1};

    const auto results = Read(
        items,
        [](const int& item) -> tl::expected<void, ErrorCode> {
            if (item == 0) {
                throw std::runtime_error("boom");
            }
            return {};
        },
        pool);

    ASSERT_EQ(results.size(), items.size());
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_TRUE(results[1]);
}

TEST_F(OwnerReadTest, PartialRejectionNeverReplaysStartedReads) {
    RejectSecondSubmission pool;
    const std::vector<int> items{0, 1, 2, 3};
    std::vector<int> visits(items.size());
    const auto results = Read(
        items,
        [&](int item) -> Status {
            if (++visits[item] > 1) {
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (item == 0) {
                pool.started.set_value();
                EXPECT_EQ(
                    pool.release.get_future().wait_for(std::chrono::seconds(5)),
                    std::future_status::ready);
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            }
            return {};
        },
        pool);

    EXPECT_EQ(visits, std::vector<int>(items.size(), 1));
    ASSERT_EQ(results.size(), items.size());
    ASSERT_FALSE(results[0]);
    EXPECT_EQ(results[0].error(), ErrorCode::FILE_READ_FAIL);
    for (size_t i = 1; i < results.size(); ++i) {
        EXPECT_TRUE(results[i]);
    }
}

TEST_F(OwnerReadTest, ZeroWorkersFallsBackToCaller) {
    ThreadPool pool(0);
    const auto caller = std::this_thread::get_id();
    const std::vector<int> items{0, 1};
    const auto results = Read(
        items,
        [&](int) -> Status {
            EXPECT_EQ(std::this_thread::get_id(), caller);
            return {};
        },
        pool);
    ASSERT_EQ(results.size(), items.size());
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
}

TEST_F(OwnerReadTest, StoppedPoolStillRunsEveryItem) {
    ThreadPool pool(kPoolWorkers);
    pool.stop();
    const std::vector<int> items{0, 1, 2, 3};
    std::atomic<size_t> ran{0};

    const auto results = Read(
        items,
        [&](const int&) -> Status {
            ran.fetch_add(1);
            return {};
        },
        pool);

    EXPECT_EQ(ran.load(), items.size());
    ASSERT_EQ(results.size(), items.size());
    for (const auto& result : results) {
        EXPECT_TRUE(result);
    }
}

}  // namespace
}  // namespace mooncake
