// Unit tests for IoWorkerPool's worker loop and shutdown semantics.
#include "io_worker_pool.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

using namespace std::chrono_literals;

TEST(IoWorkerPoolTest, RejectsZeroWorkers) {
    auto pool = IoWorkerPool::Create(0, "mc-test-w");
    ASSERT_FALSE(pool.has_value());
    EXPECT_EQ(pool.error(), ErrorCode::INVALID_PARAMS);
}

TEST(IoWorkerPoolTest, RunsEveryJobExactlyOnce) {
    auto created = IoWorkerPool::Create(4, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    auto& pool = *created.value();
    std::atomic<int> counter{0};
    std::vector<IoWorkerPool::Job> jobs;
    for (size_t i = 0; i < 100; ++i) {
        jobs.push_back({i, [&counter] { counter.fetch_add(1); }});
    }
    pool.RunAll(jobs);
    EXPECT_EQ(counter.load(), 100);
}

TEST(IoWorkerPoolTest, EmptyBatchIsNoOp) {
    auto created = IoWorkerPool::Create(2, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    created.value()->RunAll({});
}

TEST(IoWorkerPoolTest, AffinityKeepsOneKeyOnOneWorker) {
    auto created = IoWorkerPool::Create(4, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    auto& pool = *created.value();
    std::mutex mutex;
    std::map<uint64_t, std::set<std::thread::id>> threads_by_key;
    std::vector<IoWorkerPool::Job> jobs;
    for (uint64_t key = 0; key < 8; ++key) {
        for (int j = 0; j < 20; ++j) {
            jobs.push_back({key, [key, &mutex, &threads_by_key] {
                                std::lock_guard<std::mutex> lock(mutex);
                                threads_by_key[key].insert(
                                    std::this_thread::get_id());
                            }});
        }
    }
    pool.RunAll(jobs);
    ASSERT_EQ(threads_by_key.size(), 8u);
    for (const auto& [key, ids] : threads_by_key) {
        EXPECT_EQ(ids.size(), 1u) << "affinity_key=" << key;
    }
}

TEST(IoWorkerPoolTest, ConcurrentBatchesAllComplete) {
    auto created = IoWorkerPool::Create(3, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    auto& pool = *created.value();
    std::atomic<int> counter{0};
    std::vector<std::thread> producers;
    for (int t = 0; t < 8; ++t) {
        producers.emplace_back([&pool, &counter] {
            for (int b = 0; b < 10; ++b) {
                std::vector<IoWorkerPool::Job> jobs;
                for (size_t i = 0; i < 25; ++i) {
                    jobs.push_back({i, [&counter] { counter.fetch_add(1); }});
                }
                pool.RunAll(jobs);
            }
        });
    }
    for (auto& producer : producers) producer.join();
    EXPECT_EQ(counter.load(), 8 * 10 * 25);
}

TEST(IoWorkerPoolTest, ExceptionInJobIsSwallowedAndBatchFinishes) {
    auto created = IoWorkerPool::Create(1, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    auto& pool = *created.value();
    std::atomic<int> counter{0};
    std::vector<IoWorkerPool::Job> jobs;
    jobs.push_back({0, [] { throw std::runtime_error("boom"); }});
    jobs.push_back({0, [&counter] { counter.fetch_add(1); }});
    pool.RunAll(jobs);
    // Both jobs ran on the same queue in order; the throw did not kill the
    // worker or the batch wait.
    EXPECT_EQ(counter.load(), 1);
}

// Regression for the shutdown lost-wakeup: stopping_ is published under each
// queue's mutex, so an idle worker cannot slip between its predicate check
// and its wait, and Shutdown() must always join.
TEST(IoWorkerPoolTest, ShutdownJoinsIdleWorkers) {
    for (int round = 0; round < 50; ++round) {
        auto created = IoWorkerPool::Create(4, "mc-test-w");
        ASSERT_TRUE(created.has_value());
        created.value()->Shutdown();
    }
}

TEST(IoWorkerPoolTest, ShutdownDiscardsQueuedJobsAndReleasesRunAll) {
    auto created = IoWorkerPool::Create(1, "mc-test-w");
    ASSERT_TRUE(created.has_value());
    auto& pool = *created.value();

    std::mutex mutex;
    std::condition_variable cv;
    bool release = false;
    bool blocker_started = false;
    std::atomic<int> ran{0};

    std::vector<IoWorkerPool::Job> jobs;
    jobs.push_back({0, [&] {
                        std::unique_lock<std::mutex> lock(mutex);
                        blocker_started = true;
                        cv.notify_all();
                        cv.wait(lock, [&] { return release; });
                    }});
    for (int i = 0; i < 10; ++i) {
        jobs.push_back({0, [&ran] { ran.fetch_add(1); }});
    }

    std::thread submitter([&pool, &jobs] { pool.RunAll(jobs); });
    {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock, [&] { return blocker_started; });
    }
    std::thread closer([&pool] { pool.Shutdown(); });
    // Shutdown publishes stopping_ in its first steps; give the closer time
    // to reach it before the blocker unblocks, so the queued jobs are seen
    // while stopping and discarded instead of executed.
    std::this_thread::sleep_for(200ms);
    {
        std::lock_guard<std::mutex> lock(mutex);
        release = true;
    }
    cv.notify_all();

    submitter.join();
    closer.join();
    EXPECT_EQ(ran.load(), 0);
}

}  // namespace
}  // namespace mooncake
