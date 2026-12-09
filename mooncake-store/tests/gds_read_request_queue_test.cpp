#include "gds/gds_read_request_queue.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

namespace mooncake {
namespace {
using Request = GdsReadRequestQueue::Request;
using namespace std::chrono_literals;

TEST(GdsReadRequestQueueTest, PreservesSubmissionOrderDespiteReverseWaitOrder) {
    GdsReadRequestQueue queue;
    auto first = std::make_unique<Request>(queue);
    first->Wait();
    std::vector<std::unique_ptr<Request>> requests;
    for (int i = 0; i < 16; ++i)
        requests.push_back(std::make_unique<Request>(queue));

    std::mutex result_mutex;
    std::vector<int> order;
    std::atomic<int> active{0};
    std::vector<std::thread> threads;
    for (int i = 15; i >= 0; --i) {
        threads.emplace_back([&, i, turn = std::move(requests[i])]() mutable {
            turn->Wait();
            EXPECT_EQ(active.fetch_add(1), 0);
            {
                std::lock_guard lock(result_mutex);
                order.push_back(i);
            }
            EXPECT_EQ(active.fetch_sub(1), 1);
            turn.reset();
        });
    }
    first.reset();
    for (auto& thread : threads) thread.join();
    std::vector<int> expected;
    for (int i = 0; i < 16; ++i) expected.push_back(i);
    EXPECT_EQ(order, expected);
}

TEST(GdsReadRequestQueueTest, TurnIncludesAsynchronousDrainAndExceptionUnwind) {
    GdsReadRequestQueue queue;
    auto first = std::make_unique<Request>(queue);
    auto second = std::make_unique<Request>(queue);
    std::promise<void> finish_io;
    auto finished = finish_io.get_future();
    std::promise<void> started;
    auto started_future = started.get_future();
    auto worker = std::async(std::launch::async,
                            [turn = std::move(first), &finished, &started]() mutable {
        auto active_turn = std::move(turn);
        active_turn->Wait();
        started.set_value();
        finished.get();  // I/O/scatter must drain before releasing the turn.
        throw std::runtime_error("simulated read failure after drain");
    });
    started_future.get();
    auto next = std::async(std::launch::async,
                          [turn = std::move(second)]() mutable {
        turn->Wait();
        turn.reset();
    });
    EXPECT_EQ(next.wait_for(20ms), std::future_status::timeout);
    finish_io.set_value();
    EXPECT_THROW(worker.get(), std::runtime_error);
    EXPECT_EQ(next.wait_for(2s), std::future_status::ready);
    next.get();
}

TEST(GdsReadRequestQueueTest, CancelledQueuedRequestDoesNotBlockSuccessors) {
    GdsReadRequestQueue queue;
    auto first = std::make_unique<Request>(queue);
    auto cancelled = std::make_unique<Request>(queue);
    auto last = std::make_unique<Request>(queue);
    first->Wait();
    cancelled.reset();
    auto next = std::async(std::launch::async,
                          [turn = std::move(last)]() mutable {
        turn->Wait();
        turn.reset();
    });
    EXPECT_EQ(next.wait_for(20ms), std::future_status::timeout);
    first.reset();
    EXPECT_EQ(next.wait_for(2s), std::future_status::ready);
    next.get();
}
}  // namespace
}  // namespace mooncake
