// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "path_stats.h"
#include "rail_metrics.h"
#include "transfer_engine_impl.h"
#include "transfer_engine_metrics.h"
#include "transport/transport.h"

namespace mooncake {

// Builds batches and tasks without RDMA or TCP plumbing.
class TransferEngineImplTestPeer {
   public:
    static void installTransport(TransferEngineImpl& engine,
                                 std::shared_ptr<Transport> transport) {
        engine.multi_transports_->transport_map_.clear();
        engine.multi_transports_->transport_map_.emplace("fake",
                                                         std::move(transport));
    }

    static BatchID allocateBatch(TransferEngineImpl& engine, size_t size) {
        return engine.multi_transports_->allocateBatchID(size);
    }

    // Append a task stamped as submitTransfer() would, with one slice.
    static void addSubmittedTask(TransferEngineImpl& engine, BatchID batch_id,
                                 Transport* transport,
                                 const Transport::TransferRequest& request) {
        auto& batch = Transport::toBatchDesc(batch_id);
        batch.task_list.emplace_back();
        auto& task = batch.task_list.back();
        task.batch_id = batch_id;
        task.transport_ = transport;
        task.request = &request;
        engine.multi_transports_->recordTaskStart(task, request);
        task.slice_count = 1;
    }

    static void markAllFinished(BatchID batch_id) {
        auto& batch = Transport::toBatchDesc(batch_id);
        for (auto& task : batch.task_list) {
            task.is_finished = true;
        }
    }

    static Status freeBatch(TransferEngineImpl& engine, BatchID batch_id) {
        return engine.multi_transports_->freeBatchID(batch_id);
    }

    static Status tryFreeBatch(TransferEngineImpl& engine, BatchID batch_id) {
        return engine.multi_transports_->tryFreeBatchID(batch_id, {});
    }
};

namespace {

TEST(RailMetricsTest, KeepsEntriesAndSharesOneOverflowAcrossLocalNics) {
    RailMetricsRegistry registry(2);
    auto* first = registry.getOrAdd("mlx5_0", "server:1234@mlx5_1");
    ASSERT_NE(first, nullptr);
    first->completions.fetch_add(3, std::memory_order_relaxed);
    auto* second = registry.getOrAdd("mlx5_1", "server:1234@mlx5_1");
    EXPECT_NE(second, first);
    auto* overflow = registry.getOrAdd("mlx5_0", "third@mlx5_2");
    ASSERT_NE(overflow, nullptr);
    EXPECT_EQ(overflow, registry.getOrAdd("mlx5_1", "fourth@mlx5_3"));
    EXPECT_NE(overflow, first);
    EXPECT_NE(overflow, second);
    EXPECT_EQ(registry.getOrAdd("mlx5_0", "server:1234@mlx5_1"), first);
    EXPECT_EQ(first->completions.load(), 3);
    EXPECT_EQ(registry.getOrAdd("mlx5_0", "invalid"), nullptr);
    EXPECT_EQ(registry.getOrAdd("mlx5_0", "server:1234@"), nullptr);
    overflow->bytes.fetch_add(32, std::memory_order_relaxed);

    std::string text;
    registry.appendPrometheus(text);
    EXPECT_NE(
        text.find(
            "mooncake_te_rail_bytes_total"
            "{local_nic=\"other\",peer=\"other\",peer_nic=\"other\"} 32\n"),
        std::string::npos);
    EXPECT_EQ(text.find("third"), std::string::npos);
    EXPECT_EQ(text.find("fourth"), std::string::npos);
}

TEST(RailMetricsTest, WritesCounterFamiliesWithEscapedLabels) {
    RailMetricsRegistry registry(1);
    auto* counters = registry.getOrAdd("mlx\\5", "[::1]:15001@nic\"\n0");
    ASSERT_NE(counters, nullptr);
    counters->latency_ns.fetch_add(1234, std::memory_order_relaxed);

    std::string text;
    registry.appendPrometheus(text);
    const std::string labels =
        R"({local_nic="mlx\\5",peer="[::1]:15001",peer_nic="nic\"\n0"})";
    for (const auto* suffix : {"completions_total", "bytes_total",
                               "latency_us_total", "errors_total"}) {
        const std::string name = std::string("mooncake_te_rail_") + suffix;
        EXPECT_NE(text.find("# HELP " + name + " "), std::string::npos);
        EXPECT_NE(text.find("# TYPE " + name + " counter\n" + name + labels),
                  std::string::npos);
    }
    EXPECT_NE(
        text.find("mooncake_te_rail_latency_us_total" + labels + " 1.234\n"),
        std::string::npos);
}

TEST(RailMetricsDeathTest, OptInRegistersTextSourceAfterFixedMetrics) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            setenv("MC_TE_METRIC_RAIL", "1", 1);
            setenv("MC_TE_METRIC_RAIL_MAX", "0", 1);
            auto& metrics = TransferEngineMetrics::instance();
            auto* registry = RailMetricsRegistry::instanceIfEnabled();
            if (!registry) std::exit(1);
            auto* overflow = registry->getOrAdd("mlx5_0", "peer@mlx5_1");
            if (!overflow) std::exit(1);
            overflow->completions.fetch_add(2, std::memory_order_relaxed);
            const auto text = metrics.prometheusText();
            EXPECT_LT(text.find("mooncake_te_write_size_bytes_count"),
                      text.find("# HELP mooncake_te_rail_completions_total"));
            EXPECT_NE(text.find("mooncake_te_rail_completions_total"
                                "{local_nic=\"other\",peer=\"other\",peer_nic="
                                "\"other\"} 2\n"),
                      std::string::npos);
            EXPECT_EQ(metrics.jsonText().find("mooncake_te_rail_"),
                      std::string::npos);
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// Reports `task_status[task_id]` if set, else `status` (COMPLETED by default),
// and marks the task finished on COMPLETED or FAILED as real transports do.
class FakeTransport : public Transport {
   public:
    explicit FakeTransport(size_t transferred_bytes)
        : transferred_bytes_(transferred_bytes) {}

    TransferStatusEnum status = TransferStatusEnum::COMPLETED;
    std::map<size_t, TransferStatusEnum> task_status;
    std::atomic<size_t> polls{0};
    // Fail submitTransferTask() before creating any slice.
    bool refuse_tasks = false;

    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest>&) override {
        return Status::OK();
    }

    Status submitTransferTask(
        const std::vector<TransferTask*>& tasks) override {
        if (refuse_tasks) return Status::InvalidArgument("refused");
        for (auto* task : tasks) __sync_fetch_and_add(&task->slice_count, 1);
        return Status::OK();
    }

    Status getTransferStatus(BatchID batch_id, size_t task_id,
                             TransferStatus& status) override {
        polls.fetch_add(1, std::memory_order_relaxed);
        auto it = task_status.find(task_id);
        status.s = it == task_status.end() ? this->status : it->second;
        status.transferred_bytes = transferred_bytes_;
        if (status.s == TransferStatusEnum::COMPLETED ||
            status.s == TransferStatusEnum::FAILED) {
            __atomic_store_n(
                &toBatchDesc(batch_id).task_list[task_id].is_finished, true,
                __ATOMIC_RELEASE);
        }
        return Status::OK();
    }

   private:
    int registerLocalMemory(void*, size_t, const std::string&, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void*, bool) override { return 0; }
    int registerLocalMemoryBatch(const std::vector<BufferEntry>&,
                                 const std::string&) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void*>&) override {
        return 0;
    }
    const char* getName() const override { return "fake"; }

    size_t transferred_bytes_;
};

using Direction = TransferEngineMetrics::Direction;

TransferEngineMetrics::DirectionMetrics& seriesFor(Direction direction) {
    return TransferEngineMetrics::instance().forDirection(direction);
}
int64_t bytesTotal(Direction d) { return seriesFor(d).bytes_total.value(); }
int64_t requestsTotal(Direction d) {
    return seriesFor(d).requests_total.value();
}
int64_t failuresTotal(Direction d) {
    return seriesFor(d).failures_total.value();
}
int64_t timeoutsTotal(Direction d) {
    return seriesFor(d).timeouts_total.value();
}
int64_t latencyCount(Direction d) { return seriesFor(d).latency_us.count(); }
int64_t sizeCount(Direction d) { return seriesFor(d).size_bytes.count(); }

Transport::TransferRequest makeRequest(
    Transport::TransferRequest::OpCode opcode, size_t length) {
    Transport::TransferRequest request{};
    request.opcode = opcode;
    request.length = length;
    return request;
}

// Collection is process-global and cannot be disabled after enable(). Run in
// a fresh process so this check is independent of test order and repetition.
TEST(EngineMetricsDeathTest, DisabledCollectionDoesNotRecordTransfers) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_METRIC");
            unsetenv("MC_TE_METRIC_HTTP_PORT");
            unsetenv("MC_TE_METRIC_RAIL");
            auto check = ([] {
                ASSERT_FALSE(TransferEngineMetrics::isEnabled());
                TransferEngineImpl engine(false);
                ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
                auto transport = std::make_shared<FakeTransport>(8192);
                TransferEngineImplTestPeer::installTransport(engine, transport);
                auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
                desc->name = "fake-segment";
                desc->protocol = "fake";
                engine.getMetadata()->addLocalSegment(42, "fake-segment",
                                                      std::move(desc));
                auto request = makeRequest(TransferRequest::READ, 8192);
                request.target_id = 42;
                std::vector<TransferRequest> entries{request};
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 1);
                EXPECT_TRUE(engine.submitTransfer(batch, entries).ok());
                TransferStatus status;
                EXPECT_TRUE(engine.getTransferStatus(batch, 0, status).ok());
                EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
                EXPECT_TRUE(engine.getBatchTransferStatus(batch, status).ok());
                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
                EXPECT_FALSE(TransferEngineMetrics::isEnabled());
                EXPECT_EQ(
                    TransferEngineMetrics::instance().prometheusText().find(
                        "mooncake_te_rail_"),
                    std::string::npos);
                for (auto direction : {Direction::Read, Direction::Write}) {
                    EXPECT_EQ(requestsTotal(direction), 0);
                    EXPECT_EQ(bytesTotal(direction), 0);
                    EXPECT_EQ(failuresTotal(direction), 0);
                    EXPECT_EQ(timeoutsTotal(direction), 0);
                    EXPECT_EQ(latencyCount(direction), 0);
                    EXPECT_EQ(sizeCount(direction), 0);
                }
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// The path stats registry reads MC_TE_PATH_STATS once per process.
TEST(PathStatsDeathTest, EngineReportsWindowedStatsPerTargetSegment) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_METRIC");
            setenv("MC_TE_PATH_STATS", "1", 1);
            auto check = ([] {
                // Independent of the Prometheus exporter.
                ASSERT_FALSE(TransferEngineMetrics::isEnabled());
                TransferEngineImpl engine(false);
                ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
                auto transport = std::make_shared<FakeTransport>(65536);
                TransferEngineImplTestPeer::installTransport(engine, transport);
                for (SegmentID id : {42, 43}) {
                    auto desc =
                        std::make_shared<TransferMetadata::SegmentDesc>();
                    desc->name = "fake-segment-" + std::to_string(id);
                    desc->protocol = "fake";
                    engine.getMetadata()->addLocalSegment(id, desc->name,
                                                          std::move(desc));
                }
                std::vector<TransferRequest> entries;
                for (SegmentID id : {42, 42, 43}) {
                    auto request = makeRequest(TransferRequest::READ, 65536);
                    request.target_id = id;
                    entries.push_back(request);
                }
                transport->task_status[2] = TransferStatusEnum::FAILED;
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 3);
                ASSERT_TRUE(engine.submitTransfer(batch, entries).ok());

                PathStatsSnapshot stats;
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.transport, "fake");
                EXPECT_EQ(stats.inflight_bytes, 2u * 65536);

                TransferStatus status;
                for (size_t task = 0; task < entries.size(); ++task) {
                    EXPECT_TRUE(
                        engine.getTransferStatus(batch, task, status).ok());
                    // A second terminal observation is not counted again.
                    EXPECT_TRUE(
                        engine.getTransferStatus(batch, task, status).ok());
                }
                const size_t size_class = pathStatsSizeClass(65536);
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.inflight_bytes, 0u);
                EXPECT_EQ(stats.window[size_class].count, 2u);
                EXPECT_EQ(stats.window[size_class].bytes, 2u * 65536);
                EXPECT_EQ(stats.window[size_class].failures, 0u);
                ASSERT_TRUE(engine.getPathStats("fake-segment-43", stats).ok());
                EXPECT_EQ(stats.window[size_class].count, 0u);
                EXPECT_EQ(stats.window[size_class].failures, 1u);
                EXPECT_EQ(stats.inflight_bytes, 0u);

                // Unknown names never trigger a metadata fetch.
                EXPECT_EQ(engine.getPathStats("never-opened", stats).code(),
                          Status::Code::kInvalidArgument);
                // A segment without samples reads as empty.
                ASSERT_TRUE(engine.getPathStats(44, stats).ok());
                EXPECT_EQ(stats.window[size_class].count, 0u);
                EXPECT_EQ(engine.listPathStats().size(), 2u);
                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

TEST(PathStatsDeathTest, DisabledPathStatsReportNotImplemented) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_PATH_STATS");
            auto check = ([] {
                TransferEngineImpl engine(false);
                ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
                auto transport = std::make_shared<FakeTransport>(4096);
                TransferEngineImplTestPeer::installTransport(engine, transport);
                auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
                desc->name = "fake-segment";
                desc->protocol = "fake";
                engine.getMetadata()->addLocalSegment(42, "fake-segment",
                                                      std::move(desc));
                auto request = makeRequest(TransferRequest::READ, 4096);
                request.target_id = 42;
                std::vector<TransferRequest> entries{request};
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 1);
                ASSERT_TRUE(engine.submitTransfer(batch, entries).ok());
                auto& task = Transport::toBatchDesc(batch).task_list[0];
                EXPECT_EQ(task.path_stats, nullptr);
                PathStatsSnapshot stats;
                EXPECT_EQ(engine.getPathStats(42, stats).code(),
                          Status::Code::kNotImplemented);
                EXPECT_TRUE(engine.listPathStats().empty());
                EXPECT_EQ(PathStatsRegistry::instanceIfEnabled(), nullptr);
                TransferStatus status;
                EXPECT_TRUE(engine.getTransferStatus(batch, 0, status).ok());
                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// Initializes `engine` with `transport` installed and segment 42 on it.
void initWithFakeSegment(TransferEngineImpl& engine,
                         std::shared_ptr<FakeTransport> transport) {
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), 0);
    TransferEngineImplTestPeer::installTransport(engine, std::move(transport));
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = "fake-segment";
    desc->protocol = "fake";
    engine.getMetadata()->addLocalSegment(42, "fake-segment", std::move(desc));
}

// A task can finish without a status poll (event-driven completion, then
// freeBatchID()). A free attempt records it, as it does for the metrics, even
// while another task keeps the batch busy.
TEST(PathStatsDeathTest, FreeBatchRecordsTasksFinishedWithoutAPoll) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_METRIC");
            setenv("MC_TE_PATH_STATS", "1", 1);
            auto check = ([] {
                ASSERT_FALSE(TransferEngineMetrics::isEnabled());
                TransferEngineImpl engine(false);
                auto transport = std::make_shared<FakeTransport>(4096);
                transport->status = TransferStatusEnum::WAITING;
                ASSERT_NO_FATAL_FAILURE(initWithFakeSegment(engine, transport));
                auto request = makeRequest(TransferRequest::WRITE, 4096);
                request.target_id = 42;
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 2);
                for (int i = 0; i < 2; ++i) {
                    TransferEngineImplTestPeer::addSubmittedTask(
                        engine, batch, transport.get(), request);
                }
                // Task 0 is in flight; task 1 is as the completion callback
                // leaves it.
                auto& task = Transport::toBatchDesc(batch).task_list[1];
                task.success_slice_count = 1;
                task.transferred_bytes = 4096;
                task.is_finished = true;

                EXPECT_TRUE(
                    TransferEngineImplTestPeer::tryFreeBatch(engine, batch)
                        .IsBatchBusy());
                PathStatsSnapshot stats;
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.inflight_bytes, 4096u);
                EXPECT_EQ(stats.window[0].count, 1u);

                transport->status = TransferStatusEnum::COMPLETED;
                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.inflight_bytes, 0u);
                EXPECT_EQ(stats.window[0].count, 2u);
                EXPECT_EQ(stats.window[0].bytes, 2u * 4096);
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// A task that its transport refuses has no slices and moves nothing. Freeing
// its batch gives back the bytes that submit counted in flight, and records
// no sample.
TEST(PathStatsDeathTest, FreeBatchReleasesTasksRefusedAtSubmit) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_METRIC");
            setenv("MC_TE_PATH_STATS", "1", 1);
            auto check = ([] {
                TransferEngineImpl engine(false);
                auto transport = std::make_shared<FakeTransport>(4096);
                transport->refuse_tasks = true;
                ASSERT_NO_FATAL_FAILURE(initWithFakeSegment(engine, transport));
                auto request = makeRequest(TransferRequest::READ, 4096);
                request.target_id = 42;
                std::vector<TransferRequest> entries{request};
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 1);
                EXPECT_FALSE(engine.submitTransfer(batch, entries).ok());
                PathStatsSnapshot stats;
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.inflight_bytes, 4096u);

                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.inflight_bytes, 0u);
                for (const auto& bucket : stats.window) {
                    EXPECT_EQ(bucket.count, 0u);
                    EXPECT_EQ(bucket.failures, 0u);
                }
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// Latency ends when the last slice completes, not at the poll that observes
// it: a caller that polls the tasks of a batch in order, as Store does, would
// otherwise add its delay to later tasks. Task 0 completes through
// markSuccess(), task 1 through markSuccessBatch().
TEST(PathStatsDeathTest, LatencyEndsWhenTheLastSliceCompletes) {
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    ASSERT_EXIT(
        {
            unsetenv("MC_TE_METRIC");
            setenv("MC_TE_PATH_STATS", "1", 1);
            auto check = ([] {
                ASSERT_FALSE(TransferEngineMetrics::isEnabled());
                TransferEngineImpl engine(false);
                auto transport = std::make_shared<FakeTransport>(4096);
                ASSERT_NO_FATAL_FAILURE(initWithFakeSegment(engine, transport));
                auto request = makeRequest(TransferRequest::WRITE, 4096);
                request.target_id = 42;
                auto batch =
                    TransferEngineImplTestPeer::allocateBatch(engine, 2);
                for (int i = 0; i < 2; ++i) {
                    TransferEngineImplTestPeer::addSubmittedTask(
                        engine, batch, transport.get(), request);
                }
                auto& tasks = Transport::toBatchDesc(batch).task_list;
                std::vector<Transport::Slice> slices(tasks.size());
                for (size_t i = 0; i < tasks.size(); ++i) {
                    slices[i].task = &tasks[i];
                    slices[i].length = 4096;
                }
                slices[0].markSuccess();
                Transport::Slice::markSuccessBatch({&slices[1]});

                using Clock = std::chrono::steady_clock;
                uint64_t expected_latency_us = 0;
                for (const auto& task : tasks) {
                    const int64_t end_ticks = task.end_ticks;
                    ASSERT_NE(end_ticks, 0);
                    expected_latency_us +=
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            Clock::duration(end_ticks -
                                            task.path_stats_start_ticks))
                            .count();
                }
                TransferStatus status;
                for (size_t i = 0; i < tasks.size(); ++i) {
                    EXPECT_TRUE(
                        engine.getTransferStatus(batch, i, status).ok());
                    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
                }
                PathStatsSnapshot stats;
                ASSERT_TRUE(engine.getPathStats(42, stats).ok());
                EXPECT_EQ(stats.window[0].count, 2u);
                EXPECT_EQ(stats.window[0].latency_us_sum, expected_latency_us);
                EXPECT_TRUE(
                    TransferEngineImplTestPeer::freeBatch(engine, batch).ok());
            });
            check();
            std::exit(::testing::Test::HasFailure() ? 1 : 0);
        },
        ::testing::ExitedWithCode(0), "");
}

// The path statistics fields follow the members that predate them, so code
// built against the previous header finds `request`, `request_count` and
// `slice_list` at the same offsets.
TEST(PathStatsLayoutTest, TaskFieldsFollowThePreviousMembers) {
    Transport::TransferTask task;
    const auto address = [](const auto& member) {
        return reinterpret_cast<uintptr_t>(&member);
    };
    for (const uintptr_t field :
         {address(task.path_stats), address(task.path_stats_bytes),
          address(task.path_stats_start_ticks),
          address(task.path_stats_recorded)}) {
        EXPECT_GT(field, address(task.slice_list));
        EXPECT_GT(field, address(task.end_status));
    }
}

class MetricsTestBase : public ::testing::Test {
   protected:
    void SetUp() override {
        unsetenv("MC_TE_METRIC_HTTP_PORT");
        auto& metrics = TransferEngineMetrics::instance();
        // Reset only in this fixture, while no engine or HTTP server is active.
        for (auto direction : {Direction::Read, Direction::Write}) {
            auto& dir = metrics.forDirection(direction);
            for (auto* counter : {&dir.bytes_total, &dir.requests_total,
                                  &dir.failures_total, &dir.timeouts_total}) {
                counter->reset();
            }
            for (auto* histogram : {&dir.latency_us, &dir.size_bytes}) {
                histogram->histogram = ylt::metric::histogram_t(
                    histogram->histogram.str_name(),
                    std::string(histogram->histogram.help()),
                    histogram->boundaries);
                histogram->sum.store(0, std::memory_order_relaxed);
            }
        }
    }

    TransferEngineMetrics& metrics() {
        return TransferEngineMetrics::instance();
    }
};

TEST_F(MetricsTestBase, ReadAndWriteAreAccountedSeparately) {
    auto& m = metrics();
    m.recordCompleted(Direction::Read, 4096, 2000);
    m.recordCompleted(Direction::Read, 128, 0);  // Zero latency still counts.
    m.recordFailed(Direction::Write);

    EXPECT_EQ(requestsTotal(Direction::Read), 2);
    EXPECT_EQ(bytesTotal(Direction::Read), 4224);
    EXPECT_EQ(failuresTotal(Direction::Read), 0);
    EXPECT_EQ(latencyCount(Direction::Read), 2);
    EXPECT_EQ(sizeCount(Direction::Read), 2);

    EXPECT_EQ(requestsTotal(Direction::Write), 1);
    EXPECT_EQ(bytesTotal(Direction::Write), 0);
    EXPECT_EQ(failuresTotal(Direction::Write), 1);
    EXPECT_EQ(latencyCount(Direction::Write), 0);
}

TEST_F(MetricsTestBase, TimeoutsAreSeparateFromFailuresAndExported) {
    auto& m = metrics();
    for (auto direction : {Direction::Read, Direction::Write}) {
        m.recordTimeout(direction);
        EXPECT_EQ(requestsTotal(direction), 1);
        EXPECT_EQ(timeoutsTotal(direction), 1);
        EXPECT_EQ(failuresTotal(direction), 0);
        EXPECT_EQ(bytesTotal(direction), 0);
        EXPECT_EQ(latencyCount(direction), 0);
        EXPECT_EQ(sizeCount(direction), 0);
    }
    EXPECT_NE(m.prometheusText().find("mooncake_te_read_timeouts_total 1"),
              std::string::npos);
    EXPECT_NE(m.prometheusText().find("mooncake_te_write_timeouts_total 1"),
              std::string::npos);
    EXPECT_NE(m.jsonText().find("\"mooncake_te_read_timeouts_total\":1"),
              std::string::npos);
    EXPECT_NE(m.summaryText().find("1 timeouts"), std::string::npos);
}

TEST_F(MetricsTestBase, PrometheusTextCarriesPrefixedSeries) {
    auto& m = metrics();
    m.recordCompleted(Direction::Read, 1048576, 12345);

    const std::string text = m.prometheusText();
    EXPECT_NE(text.find("mooncake_te_read_bytes_total"), std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_requests_total"), std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_latency_us_bucket"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_latency_us_sum"), std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_latency_us_count"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_size_bytes_bucket"),
              std::string::npos);
    // Untouched counters are still exported as 0.
    EXPECT_NE(text.find("mooncake_te_read_failures_total 0"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_te_write_requests_total 0"),
              std::string::npos);
}

// ylt's own serializer drops a histogram whose sum is 0.
TEST_F(MetricsTestBase, ZeroLatencyHistogramIsExported) {
    metrics().recordCompleted(Direction::Read, 64, 0);

    const std::string text = metrics().prometheusText();
    EXPECT_NE(text.find("mooncake_te_read_latency_us_sum 0\n"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_te_read_latency_us_count 1\n"),
              std::string::npos);
}

TEST_F(MetricsTestBase, JsonTextCarriesHistogramSums) {
    auto& m = metrics();
    m.recordCompleted(Direction::Read, 1048576, 2000000);
    m.recordCompleted(Direction::Read, 1024, 500000);

    const std::string text = m.jsonText();
    EXPECT_NE(text.find("\"mooncake_te_read_latency_us\":{\"count\":2,"
                        "\"sum\":2500000,\"buckets\":{"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("\"mooncake_te_read_size_bytes\":{\"count\":2,"
                        "\"sum\":1049600,\"buckets\":{"),
              std::string::npos)
        << text;
    EXPECT_NE(text.find("\"mooncake_te_write_latency_us\":{\"count\":0,"
                        "\"sum\":0,\"buckets\":{"),
              std::string::npos)
        << text;
}

class EngineMetricsTest : public MetricsTestBase {
   protected:
    void SetUp() override {
        setenv("MC_TE_METRIC", "1", /*overwrite=*/1);
        MetricsTestBase::SetUp();
        // The engine reads MC_TE_METRIC on construction.
        engine_ = std::make_unique<TransferEngineImpl>(false);
    }

    void TearDown() override {
        if (batch_) {
            TransferEngineImplTestPeer::markAllFinished(batch_);
            EXPECT_TRUE(
                TransferEngineImplTestPeer::freeBatch(*engine_, batch_).ok());
        }
    }

    // Engine with `transport` and a batch of `task_count` submitted tasks.
    void buildBatch(const char* listen_addr,
                    std::shared_ptr<Transport> transport,
                    Transport::TransferRequest::OpCode opcode,
                    size_t task_count) {
        ASSERT_EQ(engine_->init(P2PHANDSHAKE, listen_addr), 0);
        TransferEngineImplTestPeer::installTransport(*engine_, transport);
        request_ = makeRequest(opcode, 8192);
        batch_ =
            TransferEngineImplTestPeer::allocateBatch(*engine_, task_count);
        for (size_t i = 0; i < task_count; ++i) {
            TransferEngineImplTestPeer::addSubmittedTask(
                *engine_, batch_, transport.get(), request_);
        }
    }

    // Frees the batch without forcing its tasks finished.
    Status tryFree() {
        Status s = TransferEngineImplTestPeer::tryFreeBatch(*engine_, batch_);
        if (s.ok()) batch_ = 0;
        return s;
    }

    // Finish a task through its slice counters alone, without a poll.
    static void finishOk(Transport::TransferTask& task, size_t bytes) {
        task.success_slice_count = 1;
        task.transferred_bytes = bytes;
        task.is_finished = true;
    }
    static void finishFailed(Transport::TransferTask& task) {
        task.failed_slice_count = 1;
        task.is_finished = true;
    }

    std::unique_ptr<TransferEngineImpl> engine_;
    Transport::TransferRequest request_{};
    BatchID batch_ = 0;
};

TEST_F(EngineMetricsTest, ConcurrentPollsRecordOnce) {
    auto transport = std::make_shared<FakeTransport>(4096);
    constexpr size_t kTasks = 64;
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::READ,
               kTasks);

    std::vector<std::thread> pollers;
    for (int t = 0; t < 4; ++t) {
        pollers.emplace_back([&] {
            TransferStatus status;
            for (size_t i = 0; i < kTasks; ++i)
                engine_->getTransferStatus(batch_, i, status);
        });
    }
    for (auto& p : pollers) p.join();

    EXPECT_EQ(requestsTotal(Direction::Read), kTasks);
    EXPECT_EQ(bytesTotal(Direction::Read), kTasks * 4096);
    EXPECT_EQ(latencyCount(Direction::Read), kTasks);
}

// A batch poll records every task even when has_failure is already set, and
// a repeated poll records nothing new.
TEST_F(EngineMetricsTest, BatchPollRecordsTasksAfterFailure) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 3);
    transport->task_status[0] = TransferStatusEnum::FAILED;
    transport->task_status[1] = TransferStatusEnum::TIMEOUT;
    Transport::toBatchDesc(batch_).has_failure.store(true);

    TransferStatus status;
    engine_->getBatchTransferStatus(batch_, status);

    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_EQ(transport->polls.load(), 3u);
    EXPECT_EQ(requestsTotal(Direction::Write), 3);
    EXPECT_EQ(failuresTotal(Direction::Write), 1);
    EXPECT_EQ(timeoutsTotal(Direction::Write), 1);
    EXPECT_EQ(bytesTotal(Direction::Write), 4096);

    engine_->getBatchTransferStatus(batch_, status);
    EXPECT_EQ(requestsTotal(Direction::Write), 3);
    // Only the failed task is polled again; recorded tasks are skipped.
    EXPECT_EQ(transport->polls.load(), 4u);
}

// A timed-out batch poll must not flag the batch as failed: the tasks can
// still complete, and mooncake-store reads has_failure for the result.
TEST_F(EngineMetricsTest, TimeoutDoesNotSetHasFailure) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 2);
    auto& batch = Transport::toBatchDesc(batch_);

    TransferStatus status;
    transport->status = TransferStatusEnum::TIMEOUT;
    engine_->getBatchTransferStatus(batch_, status);
    EXPECT_EQ(status.s, TransferStatusEnum::FAILED);
    EXPECT_FALSE(batch.has_failure.load());

    transport->status = TransferStatusEnum::COMPLETED;
    engine_->getBatchTransferStatus(batch_, status);
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(status.transferred_bytes, 2 * 4096u);
    EXPECT_FALSE(batch.has_failure.load());
    EXPECT_EQ(timeoutsTotal(Direction::Write), 2);
}

// A busy task does not free the batch, but tasks behind it that never got a
// poll are still queried and recorded.
TEST_F(EngineMetricsTest, FreeBatchRecordsTasksBehindBusyTask) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 3);
    transport->task_status[0] = TransferStatusEnum::TIMEOUT;
    transport->task_status[2] = TransferStatusEnum::FAILED;

    EXPECT_TRUE(tryFree().IsBatchBusy());
    EXPECT_EQ(transport->polls.load(), 3u);
    EXPECT_EQ(requestsTotal(Direction::Write), 3);
    EXPECT_EQ(timeoutsTotal(Direction::Write), 1);
    EXPECT_EQ(failuresTotal(Direction::Write), 1);
    EXPECT_EQ(bytesTotal(Direction::Write), 4096);

    // Already-recorded tasks are not counted again on the next attempt.
    EXPECT_TRUE(tryFree().IsBatchBusy());
    EXPECT_EQ(requestsTotal(Direction::Write), 3);
}

// A task can be finished without any poll or completion callback, as the
// scatter drain does once its slice counters are complete. Freeing the batch
// records such tasks from their counters.
TEST_F(EngineMetricsTest, FreeBatchRecordsTasksFinishedWithoutPoll) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::READ, 3);
    auto& tasks = Transport::toBatchDesc(batch_).task_list;
    finishOk(tasks[0], 4096);
    finishFailed(tasks[1]);
    // Counters still incomplete: not a known outcome, so not recorded.
    tasks[2].slice_count = 2;
    tasks[2].success_slice_count = 1;
    tasks[2].is_finished = true;

    ASSERT_TRUE(tryFree().ok());
    EXPECT_EQ(requestsTotal(Direction::Read), 2);
    EXPECT_EQ(failuresTotal(Direction::Read), 1);
    EXPECT_EQ(timeoutsTotal(Direction::Read), 0);
    EXPECT_EQ(bytesTotal(Direction::Read), 4096);
    EXPECT_EQ(latencyCount(Direction::Read), 1);
}

#ifdef USE_EVENT_DRIVEN_COMPLETION
// Latency from submission to the completion time the callback stamped.
int64_t latencyUs(const Transport::TransferTask& task) {
    using Clock = std::chrono::steady_clock;
    const auto end = Clock::time_point(Clock::duration(task.end_ticks));
    return std::chrono::duration_cast<std::chrono::microseconds>(
               end - task.start_time)
        .count();
}

// The completion callback finishes tasks that nobody polls; freeing the batch
// records them, and a task that was already polled is not counted again.
TEST_F(EngineMetricsTest, FreeBatchRecordsEventDrivenCompletions) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 3);
    // Only task 0 is polled.
    transport->status = TransferStatusEnum::WAITING;
    transport->task_status[0] = TransferStatusEnum::COMPLETED;
    auto& tasks = Transport::toBatchDesc(batch_).task_list;
    std::vector<Transport::Slice> slices(tasks.size());
    for (size_t i = 0; i < tasks.size(); ++i) {
        slices[i].task = &tasks[i];
        slices[i].length = 4096;
    }

    slices[0].markSuccess();
    TransferStatus status;
    engine_->getTransferStatus(batch_, 0, status);
    ASSERT_FALSE(tasks[1].is_finished);
    ASSERT_FALSE(tasks[2].is_finished);
    slices[1].markSuccess();
    slices[2].markFailed();
    ASSERT_TRUE(Transport::toBatchDesc(batch_).is_finished.load());
    const int64_t expected_latency_us =
        latencyUs(tasks[0]) + latencyUs(tasks[1]);

    // Latency ends at the callback, so this delay before the free is excluded.
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ASSERT_TRUE(tryFree().ok());
    EXPECT_EQ(requestsTotal(Direction::Write), 3);
    EXPECT_EQ(failuresTotal(Direction::Write), 1);
    EXPECT_EQ(timeoutsTotal(Direction::Write), 0);
    EXPECT_EQ(bytesTotal(Direction::Write), 2 * 4096);
    EXPECT_EQ(latencyCount(Direction::Write), 2);
    EXPECT_EQ(seriesFor(Direction::Write).latency_us.sum.load(),
              expected_latency_us);
}
#endif

class EngineMetricsOutcomeTest
    : public EngineMetricsTest,
      public ::testing::WithParamInterface<TransferStatusEnum> {};

// The first terminal status decides the outcome; later COMPLETED polls of
// the same tasks must not record again.
TEST_P(EngineMetricsOutcomeTest, FirstTerminalStatusIsRecordedOnce) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 2);

    TransferStatus status;
    transport->status = GetParam();
    for (size_t task = 0; task < 2; ++task)
        engine_->getTransferStatus(batch_, task, status);
    transport->status = TransferStatusEnum::COMPLETED;
    engine_->getBatchTransferStatus(batch_, status);
    for (size_t task = 0; task < 2; ++task)
        engine_->getTransferStatus(batch_, task, status);

    const bool timed_out = GetParam() == TransferStatusEnum::TIMEOUT;
    EXPECT_EQ(requestsTotal(Direction::Write), 2);
    EXPECT_EQ(failuresTotal(Direction::Write), timed_out ? 0 : 2);
    EXPECT_EQ(timeoutsTotal(Direction::Write), timed_out ? 2 : 0);
    EXPECT_EQ(bytesTotal(Direction::Write), 0);
    EXPECT_EQ(latencyCount(Direction::Write), 0);
}

// The reverse order: tasks recorded as COMPLETED must keep that outcome
// when a later poll reports a terminal failure status.
TEST_P(EngineMetricsOutcomeTest, CompletionBlocksLaterTerminalStatuses) {
    auto transport = std::make_shared<FakeTransport>(4096);
    buildBatch("127.0.0.1:0", transport, Transport::TransferRequest::WRITE, 2);

    TransferStatus status;
    for (size_t task = 0; task < 2; ++task)
        engine_->getTransferStatus(batch_, task, status);
    transport->status = GetParam();
    for (size_t task = 0; task < 2; ++task)
        engine_->getTransferStatus(batch_, task, status);

    EXPECT_EQ(requestsTotal(Direction::Write), 2);
    EXPECT_EQ(failuresTotal(Direction::Write), 0);
    EXPECT_EQ(timeoutsTotal(Direction::Write), 0);
    EXPECT_EQ(bytesTotal(Direction::Write), 2 * 4096);
    EXPECT_EQ(latencyCount(Direction::Write), 2);
}

INSTANTIATE_TEST_SUITE_P(TerminalStatuses, EngineMetricsOutcomeTest,
                         ::testing::Values(TransferStatusEnum::FAILED,
                                           TransferStatusEnum::CANCELED,
                                           TransferStatusEnum::TIMEOUT));

}  // namespace
}  // namespace mooncake
