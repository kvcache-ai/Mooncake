// Copyright 2025 KVCache.AI
//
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

#include "utils.h"
#include "split_output.h"
#include "common.h"
#include "bench_config.h"

#include "bench_runner.h"
#include "qos_metrics_adapter.h"
#include "target_metrics.h"
#include "workload_config.h"
#ifndef TEBENCH_NO_MAIN
#include "te_backend.h"
#ifdef USE_TENT
#include "tent_backend.h"
#endif
#endif

#include <atomic>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <random>
#include <thread>

using namespace mooncake::tent;

uint64_t steadyClockNs() {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    return std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
}

double gbPerSecond(uint64_t bytes, double duration_us) {
    if (duration_us <= 0.0) return 0.0;
    return static_cast<double>(bytes) / (1000.0 * duration_us);
}

uint64_t pickTargetSlot(std::mt19937_64& rng, uint64_t slots, uint64_t prev) {
    if (prev == slots) return rng() % slots;
    const uint64_t slot = rng() % (slots - 1);
    return slot >= prev ? slot + 1 : slot;
}

// The previous READ (including warmup) may have left exactly the expected
// bytes. Invalidate every payload run before submitting each verified READ.
static void prepareVerifiedRead(uint64_t base, uint64_t block_size,
                                const AddressLayout& layout, uint8_t seed) {
    fillOrVerifyLayoutRuns(base, block_size, layout, seed ^ 0xFF, false);
    syncDeviceFill(reinterpret_cast<void*>(base));
}

int mooncake::tent::processBatchSizes(
    BenchRunner& runner, size_t block_size, size_t batch_size, int num_threads,
    const OpMode& op_mode, const std::vector<QosClassConfig>& qos_classes,
    const std::vector<WorkloadClassConfig>& workload_classes,
    const WriteLayout* replay) {
    const bool mixed_opcode = op_mode.mixed_opcode;
    const bool write_seed = op_mode.write_seed;
    const bool read_verify = op_mode.read_verify;
    const OpCode opcode = op_mode.opcode;
    const bool random_access = op_mode.random_access;
    const uint64_t warmup_ns = XferBenchConfig::warmup_ms * 1000000ull;

    XferBenchStats stats;
    std::vector<XferBenchStats> qos_stats(qos_classes.size());
    std::vector<TargetBenchStats> target_stats(runner.getTargetCount());
    const auto target_names =
        splitCommaSeparated(XferBenchConfig::target_seg_name);
    LOG_ASSERT(target_names.size() == target_stats.size());
    for (size_t i = 0; i < target_stats.size(); ++i)
        target_stats[i].segment_name = target_names[i];
    XferBenchStats tight_stats;
    XferBenchStats loose_stats;
    // Per-target and deadline-group stats are copies of the samples above;
    // only collect them when the reporting below uses them.
    const bool report_targets = runner.getTargetCount() > 1 ||
                                !XferBenchConfig::result_output_jsonl.empty();
    const bool report_deadline_groups =
        XferBenchConfig::deadline_us > 0 && workload_classes.empty();
    std::mutex mutex;
    std::atomic<int> measurement_ready{0};
    std::atomic<bool> measurement_started{false};
    auto paceRequest = [&]() {
        if (XferBenchConfig::request_interval_us == 0) return;
        const uint64_t interval_ns =
            XferBenchConfig::request_interval_us * 1000ull;
        const uint64_t target_ns = steadyClockNs() + interval_ns;
        while (steadyClockNs() < target_ns) {
            std::this_thread::yield();
        }
    };
    size_t address_stride_bytes = 0;
    std::vector<AddressLayout> layouts(1);
    if (replay) {
        address_stride_bytes = replay->source_span;
    } else if (workload_classes.empty()) {
        address_stride_bytes = sweepSpanBytes();
        LOG_ASSERT(buildAddressLayout(XferBenchConfig::addr_layout, block_size,
                                      batch_size, &layouts[0], nullptr));
    } else {
        layouts.resize(workload_classes.size());
        for (size_t i = 0; i < workload_classes.size(); ++i) {
            LOG_ASSERT(buildAddressLayout(
                XferBenchConfig::addr_layout, workload_classes[i].block_size,
                workload_classes[i].batch_size, &layouts[i], nullptr));
            address_stride_bytes =
                std::max<size_t>(address_stride_bytes, layouts[i].span_bytes);
        }
    }
    const size_t target_stride =
        replay ? replay->target_span : address_stride_bytes;
    const size_t target_window_bytes = XferBenchConfig::target_window_size != 0
                                           ? XferBenchConfig::target_window_size
                                           : target_stride;
    if (target_window_bytes < target_stride) {
        LOG(ERROR) << "--target_window_size (" << target_window_bytes
                   << ") must be at least the largest operation span ("
                   << target_stride << ")";
        exit(EXIT_FAILURE);
    }
    // Every worker's regions must fit before any transfer starts; the layout
    // depends on the thread count and the largest operation, not on the
    // current block and batch size.
    for (int thread_id = 0; thread_id < num_threads; ++thread_id) {
        const char* side = nullptr;
        uint64_t bytes = 0;
        if (!runner.getLocalBufferBase(thread_id, address_stride_bytes)) {
            side = "local";
            bytes = address_stride_bytes;
        } else if (!runner.getTargetBufferBase(thread_id,
                                               target_window_bytes)) {
            side = "target";
            bytes = target_window_bytes;
        }
        if (side != nullptr) {
            LOG(INFO) << "Skipped for block_size " << block_size
                      << " batch_size " << batch_size << ": the " << side
                      << " region of thread " << thread_id << " (" << bytes
                      << " bytes per thread) does not fit in its buffer";
            return 1;
        }
    }
    int rc = runner.runInitiatorTasks([&](int thread_id) -> int {
        runner.pinThread(thread_id);
        const auto local_base =
            runner.getLocalBufferBase(thread_id, address_stride_bytes);
        const auto target_base =
            runner.getTargetBufferBase(thread_id, target_window_bytes);
        LOG_ASSERT(local_base.has_value() && target_base.has_value())
            << "Buffer layout of thread " << thread_id
            << " passed the pre-flight check but no longer fits";
        const uint64_t local_addr = *local_base;
        const uint64_t target_addr = *target_base;
        uint64_t target_id = runner.getTargetSegmentId(thread_id);
        if (replay) {
            if (local_addr > UINT64_MAX - replay->source_span ||
                target_addr > UINT64_MAX - replay->target_span) {
                LOG(ERROR) << "WRITE layout address overflow";
                return -1;
            }
            if (XferBenchConfig::check_consistency)
                return runner.checkWriteLayout(local_addr, target_id,
                                               target_addr, *replay);
        }
        const size_t target_index = runner.getTargetIndex(thread_id);
        const bool qos_enabled = !qos_classes.empty();
        const size_t qos_class =
            qos_enabled ? qosClassForThread(qos_classes, thread_id) : 0;
        const auto* workload =
            workload_classes.empty() ? nullptr : &workload_classes[qos_class];
        const size_t thread_block_size =
            workload ? workload->block_size : block_size;
        const size_t thread_batch_size =
            workload ? workload->batch_size : batch_size;
        const AddressLayout& layout = layouts[workload ? qos_class : 0];
        const IntentType intent_type =
            workload ? workload->intent_type : IntentType::INTENT_UNSPEC;
        const BatchLayout batch{layout.offsetData(),
                                replay ? replay->ranges.data() : nullptr};
        const uint64_t op_bytes =
            replay ? replay->payload_bytes
                   : checkedMul(thread_block_size, thread_batch_size,
                                "operation payload size");
        const uint64_t op_span =
            replay ? replay->target_span : layout.span_bytes;
        const uint64_t target_slots = target_window_bytes / op_span;
        uint64_t prev_slot = target_slots;  // none yet
        std::mt19937_64 rng(thread_id + 1);
        // A window holding a single operation stays at a fixed offset.
        auto nextTargetAddr = [&]() -> uint64_t {
            if (!random_access || target_slots < 2) return target_addr;
            prev_slot = pickTargetSlot(rng, target_slots, prev_slot);
            return target_addr + prev_slot * op_span;
        };
        const bool tight = XferBenchConfig::deadline_us > 0 &&
                           thread_id < XferBenchConfig::deadline_tight_threads;
        auto deadlineNs = [&]() -> uint64_t {
            const uint64_t deadline_us =
                workload ? workload->deadline_us
                         : (tight ? XferBenchConfig::deadline_us : 0);
            if (deadline_us == 0) return 0;
            const auto now =
                std::chrono::steady_clock::now().time_since_epoch();
            return std::chrono::duration_cast<std::chrono::nanoseconds>(now)
                       .count() +
                   deadline_us * 1000ull;
        };

        auto failTask = [&]() {
            measurement_started.store(true, std::memory_order_release);
            return -1;
        };

        XferBenchTimer timer;
        setSplitWarmup(true);
        while (timer.lap_ns(false) < warmup_ns) {
            if (runner.runSingleTransfer(
                    local_addr, target_id, nextTargetAddr(), thread_block_size,
                    thread_batch_size, opcode, deadlineNs(), intent_type,
                    batch) < 0) {
                setSplitWarmup(false);
                return failTask();
            }
        }
        setSplitWarmup(false);
        if (measurement_ready.fetch_add(1, std::memory_order_acq_rel) + 1 ==
            num_threads) {
            measurement_started.store(true, std::memory_order_release);
        } else {
            while (!measurement_started.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
        }
        timer.reset();
        std::vector<double> transfer_duration;
        std::vector<double> thread_instant_bandwidth;
        if (mixed_opcode) {
            while (timer.lap_us(false) <
                   XferBenchConfig::duration * 1000000ull) {
                uint8_t pattern = 0;
                if (XferBenchConfig::check_consistency) {
                    pattern =
                        static_cast<uint8_t>(SimpleRandom::Get().next(256));
                    fillOrVerifyLayoutGaps(local_addr, thread_block_size,
                                           layout, pattern ^ 0xFF, false);
                    fillOrVerifyLayoutRuns(local_addr, thread_block_size,
                                           layout, pattern, false);
                }
                // Read back from where this iteration wrote.
                const uint64_t op_target_addr = nextTargetAddr();
                paceRequest();
                auto val = runner.runSingleTransfer(
                    local_addr, target_id, op_target_addr, thread_block_size,
                    thread_batch_size, WRITE, deadlineNs(), intent_type, batch);
                if (val < 0) return failTask();
                thread_instant_bandwidth.push_back(gbPerSecond(op_bytes, val));
                transfer_duration.push_back(val);
                // Clobber the local copy so the READ must bring the data
                // back; a value distinct from pattern keeps a no-op READ
                // from passing verification.
                if (XferBenchConfig::check_consistency) {
                    fillOrVerifyLayoutRuns(local_addr, thread_block_size,
                                           layout, pattern ^ 0xFF, false);
                }
                paceRequest();
                val = runner.runSingleTransfer(
                    local_addr, target_id, op_target_addr, thread_block_size,
                    thread_batch_size, READ, deadlineNs(), intent_type, batch);
                if (val < 0) return failTask();
                thread_instant_bandwidth.push_back(gbPerSecond(op_bytes, val));
                if (XferBenchConfig::check_consistency) {
                    fillOrVerifyLayoutRuns(local_addr, thread_block_size,
                                           layout, pattern, true);
                    fillOrVerifyLayoutGaps(local_addr, thread_block_size,
                                           layout, pattern ^ 0xFF, true);
                }
                transfer_duration.push_back(val);
            }
        } else {
            const bool seeded = write_seed || read_verify;
            const uint8_t seed = seeded ? stableDataSeed(target_addr) : 0;
            while (timer.lap_us(false) <
                   XferBenchConfig::duration * 1000000ull) {
                if (seeded) {
                    if (read_verify) {
                        prepareVerifiedRead(local_addr, thread_block_size,
                                            layout, seed);
                    } else {
                        fillOrVerifyLayoutRuns(local_addr, thread_block_size,
                                               layout, seed, false);
                    }
                }
                paceRequest();
                auto val = runner.runSingleTransfer(
                    local_addr, target_id, nextTargetAddr(), thread_block_size,
                    thread_batch_size, opcode, deadlineNs(), intent_type,
                    batch);
                if (val < 0) return failTask();
                thread_instant_bandwidth.push_back(gbPerSecond(op_bytes, val));
                if (read_verify) {
                    fillOrVerifyLayoutRuns(local_addr, thread_block_size,
                                           layout, seed, true);
                }
                transfer_duration.push_back(val);
            }
        }
        auto total_duration = timer.lap_us();
        const uint64_t transferred_bytes = checkedMul(
            op_bytes, transfer_duration.size(), "thread transferred bytes");
        std::lock_guard<std::mutex> lock(mutex);
        stats.total_duration.add(total_duration);
        stats.transfer_duration.add(transfer_duration);
        stats.instant_bandwidth.add(thread_instant_bandwidth);
        if (report_targets) {
            auto& target = target_stats[target_index];
            ++target.threads;
            target.transferred_bytes =
                checkedAdd(target.transferred_bytes, transferred_bytes,
                           "target transferred bytes");
            target.stats.total_duration.add(total_duration);
            target.stats.transfer_duration.add(transfer_duration);
            target.stats.instant_bandwidth.add(thread_instant_bandwidth);
        }
        if (qos_enabled) {
            qos_stats[qos_class].total_duration.add(total_duration);
            qos_stats[qos_class].transfer_duration.add(transfer_duration);
            qos_stats[qos_class].instant_bandwidth.add(
                thread_instant_bandwidth);
        }
        if (report_deadline_groups) {
            auto& group_stats = tight ? tight_stats : loose_stats;
            group_stats.total_duration.add(total_duration);
            group_stats.transfer_duration.add(transfer_duration);
        }
        return 0;
    });

    if (rc != 0) return -1;
    if (replay) {
        const bool check = XferBenchConfig::check_consistency;
        std::cout << "[write_layout] descriptors=" << batch_size
                  << " payload_bytes=" << replay->payload_bytes
                  << " source_span=" << replay->source_span
                  << " target_span=" << replay->target_span << " batches="
                  << (check ? 1 : stats.transfer_duration.count())
                  << " verified=" << (check ? "yes" : "no") << std::endl;
        if (!check) {
            printStatsHeader();
            printStats(0, batch_size, stats, 1, replay->payload_bytes);
        }
        return 0;
    }
    if (workload_classes.empty()) {
        printStats(block_size, batch_size, stats, num_threads);
        if (layouts[0].isDiscrete()) {
            std::cout << "  [addr] layout=" << XferBenchConfig::addr_layout
                      << " runs=" << layouts[0].run_lengths.size()
                      << " span_bytes=" << layouts[0].span_bytes << std::endl;
        }
    }
    if (report_targets) {
        auto target_report = calculateTargetMetrics(
            block_size, batch_size, num_threads, XferBenchConfig::backend,
            mixed_opcode ? "mix" : XferBenchConfig::op_type, &target_stats);
        if (runner.getTargetCount() > 1) printTargetMetrics(target_report);
        if (!XferBenchConfig::result_output_jsonl.empty()) {
            std::string error;
            if (!appendTargetMetricsJsonl(XferBenchConfig::result_output_jsonl,
                                          target_report, &error)) {
                LOG(ERROR) << error;
                return -1;
            }
        }
    }
    if (!qos_classes.empty()) {
        std::vector<uint64_t> bytes_per_operation;
        for (const auto& config : workload_classes) {
            bytes_per_operation.push_back(config.block_size *
                                          config.batch_size);
        }
        auto report = calculateQosMetricsFromBenchStats(
            block_size, batch_size, num_threads, qos_classes, &qos_stats,
            XferBenchConfig::qos_link_capacity_gbps, bytes_per_operation);
        printQosMetrics(report);
        if (!XferBenchConfig::qos_output_jsonl.empty()) {
            std::string error;
            if (!appendQosMetricsJsonl(XferBenchConfig::qos_output_jsonl,
                                       report, &error)) {
                LOG(ERROR) << error;
                return -1;
            }
        }
    }
    if (report_deadline_groups) {
        const int tight_threads =
            std::min(num_threads, XferBenchConfig::deadline_tight_threads);
        printDeadlineGroupStats("tight", block_size, batch_size, tight_stats,
                                tight_threads, XferBenchConfig::deadline_us);
        printDeadlineGroupStats("loose", block_size, batch_size, loose_stats,
                                num_threads - tight_threads, 0);
    }
    return 0;
}

bool everyWorkerFitsInBuffers(const BenchRunner& runner,
                              const AddressLayout& layout, int num_threads) {
    for (int thread_id = 0; thread_id < num_threads; ++thread_id) {
        if (!runner.getLocalBufferBase(thread_id, layout.span_bytes) ||
            !runner.getTargetBufferBase(thread_id, layout.span_bytes)) {
            LOG(ERROR) << "One operation of " << layout.span_bytes
                       << " bytes does not fit in the buffers of thread "
                       << thread_id;
            return false;
        }
    }
    return true;
}

// Runs one operation between the worker's own regions, at the start block and
// batch sizes. The regions must fit, see everyWorkerFitsInBuffers. Returns
// elapsed microseconds, or a negative value on failure.
double runColdTransfer(BenchRunner& runner, const OpMode& op_mode,
                       const AddressLayout& layout, int thread_id) {
    return runner.runSingleTransfer(
        runner.getLocalBufferBase(thread_id, layout.span_bytes).value(),
        runner.getTargetSegmentId(thread_id),
        runner.getTargetBufferBase(thread_id, layout.span_bytes).value(),
        XferBenchConfig::start_block_size, XferBenchConfig::start_batch_size,
        op_mode.opcode, 0, IntentType::INTENT_UNSPEC, {layout.offsetData()});
}

int warmUpColdTransfers(const std::function<double()>& transfer) {
    setSplitWarmup(true);
    XferBenchTimer timer;
    int rc = 0;
    while (rc == 0 &&
           timer.lap_ns(false) < XferBenchConfig::warmup_ms * 1000000ull) {
        if (transfer() < 0) rc = -1;
    }
    setSplitWarmup(false);
    return rc;
}

int measureSteadyTransfers(const std::function<double()>& transfer,
                           XferMetricStats* steady) {
    XferBenchTimer timer;
    while (timer.lap_us(false) < XferBenchConfig::duration * 1000000ull) {
        const double us = transfer();
        if (us < 0) return -1;
        steady->add(us);
    }
    return 0;
}

int waitForColdStart() {
    if (XferBenchConfig::cold_start_at_ms == 0) return 0;
    const std::chrono::system_clock::time_point start{
        std::chrono::milliseconds(XferBenchConfig::cold_start_at_ms)};
    auto now = std::chrono::system_clock::now();
    if (now >= start) {
        LOG(ERROR) << "--cold_start_at_ms passed before this process was ready "
                      "to connect; choose a later time";
        return -1;
    }
    while (now < start) {
        if (BenchRunner::stopRequested()) return -1;
        std::this_thread::sleep_until(
            std::min(start, now + std::chrono::milliseconds(10)));
        now = std::chrono::system_clock::now();
    }
    return 0;
}

int measureFirstTransfer(BenchRunner& runner, const OpMode& op_mode,
                         const AddressLayout& layout) {
    return runner.runInitiatorTasks([&](int thread_id) -> int {
        runner.pinThread(thread_id);
        auto transfer = [&]() {
            return runColdTransfer(runner, op_mode, layout, thread_id);
        };
        const double first_us = transfer();
        const double second_us = first_us < 0 ? -1.0 : transfer();
        if (second_us < 0) return -1;
        XferMetricStats steady;
        if (warmUpColdTransfers(transfer) != 0 ||
            measureSteadyTransfers(transfer, &steady) != 0) {
            return -1;
        }
        const double steady_p50 = steady.percentile(50.0);
        recordColdPhase("first_us", first_us);
        recordColdPhase("second_us", second_us);
        recordColdCount("steady_batches", steady.count());
        recordColdPhase("steady_p50_us", steady_p50);
        recordColdPhase("first_minus_steady_us", first_us - steady_p50);
        return 0;
    });
}

void recordColdDistribution(const std::string& name,
                            const XferMetricStats& stats) {
    recordColdPhase(name + "_p50_us", stats.percentile(50.0));
    recordColdPhase(name + "_p99_us", stats.p99());
    recordColdPhase(name + "_max_us", stats.max());
}

// Leaves the connections open, so that this process does not tear them down
// while other initiators are still connecting.
void holdConnections() {
    XferBenchTimer timer;
    while (!BenchRunner::stopRequested() &&
           timer.lap_us(false) < XferBenchConfig::duration * 1000000ull) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

// Worker i serves target i. The first --cold_connected_targets workers connect
// beforehand and keep transferring while the others make their first transfer.
// Returns 0 on success, 1 if some targets failed while connecting, and -1 if
// the run was not completed.
int measureConcurrentConnect(BenchRunner& runner, const OpMode& op_mode,
                             const AddressLayout& layout) {
    const int targets = static_cast<int>(runner.getTargetCount());
    const int connected = XferBenchConfig::cold_connected_targets;
    std::mutex mutex;
    XferMetricStats before;
    int rc = runner.runInitiatorTasks([&](int thread_id) -> int {
        runner.pinThread(thread_id);
        if (thread_id >= connected) return 0;
        auto transfer = [&]() {
            return runColdTransfer(runner, op_mode, layout, thread_id);
        };
        XferMetricStats samples;
        if (transfer() < 0 || warmUpColdTransfers(transfer) != 0 ||
            measureSteadyTransfers(transfer, &samples) != 0) {
            return -1;
        }
        std::lock_guard<std::mutex> lock(mutex);
        before.add(samples.values());
        return 0;
    });
    if (rc != 0 || waitForColdStart() != 0) return -1;

    runner.setStopOnFailure(false);
    std::atomic<int> connecting{targets - connected};
    uint64_t connect_all_ns = 0;
    size_t connected_failed = 0;
    XferMetricStats first;
    XferMetricStats during;
    XferBenchTimer timer;
    rc = runner.runInitiatorTasks([&](int thread_id) -> int {
        auto transfer = [&]() {
            return runColdTransfer(runner, op_mode, layout, thread_id);
        };
        if (thread_id < connected) {
            XferMetricStats samples;
            double us;
            do {
                us = transfer();
                if (us >= 0) samples.add(us);
            } while (us >= 0 && connecting.load(std::memory_order_acquire) > 0);
            std::lock_guard<std::mutex> lock(mutex);
            if (us < 0) ++connected_failed;
            during.add(samples.values());
            return 0;
        }
        const double us = transfer();
        const uint64_t done_ns = timer.lap_ns(false);
        connecting.fetch_sub(1, std::memory_order_release);
        std::lock_guard<std::mutex> lock(mutex);
        connect_all_ns = std::max(connect_all_ns, done_ns);
        if (us >= 0) first.add(us);
        return 0;
    });
    if (rc != 0) return -1;
    holdConnections();

    const size_t failed = targets - connected - first.count();
    recordColdCount("connecting_targets", targets - connected);
    recordColdCount("failed_targets", failed);
    recordColdPhaseNs("connect_all_us", connect_all_ns);
    if (first.count() > 0) recordColdDistribution("first", first);
    if (connected > 0) {
        recordColdCount("connected_targets", connected);
        recordColdCount("connected_failed_targets", connected_failed);
        recordColdDistribution("connected_before", before);
        if (during.count() > 0) {
            recordColdDistribution("connected_during", during);
        }
    }
    return failed == 0 && connected_failed == 0 ? 0 : 1;
}

int runColdInitiator(BenchRunner& runner, const OpMode& op_mode) {
    AddressLayout layout;
    std::string error;
    if (!buildAddressLayout(
            XferBenchConfig::addr_layout, XferBenchConfig::start_block_size,
            XferBenchConfig::start_batch_size, &layout, &error)) {
        LOG(ERROR) << error;
        return -1;
    }
    const size_t targets =
        splitCommaSeparated(XferBenchConfig::target_seg_name).size();
    if (runner.startInitiator(static_cast<int>(targets)) != 0) return -1;
    if (!everyWorkerFitsInBuffers(runner, layout, static_cast<int>(targets))) {
        runner.stopInitiator();
        return -1;
    }
    const bool concurrent_connect =
        targets > 1 || XferBenchConfig::cold_start_at_ms != 0;
    const int rc = concurrent_connect
                       ? measureConcurrentConnect(runner, op_mode, layout)
                       : measureFirstTransfer(runner, op_mode, layout);
    runner.stopInitiator();
    return rc;
}

#ifndef TEBENCH_NO_MAIN
int main(int argc, char* argv[]) {
    gflags::SetUsageMessage(
        "Mooncake Transfer Engine Benchmarking Tool\n"
        "Usage: ./tebench [options]");
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    XferBenchConfig::loadFromFlags();
    std::string numa_error;
    if (!XferBenchConfig::validateLocalNuma(numa_error)) {
        LOG(ERROR) << numa_error;
        return EXIT_FAILURE;
    }
    BenchConfig config;
    std::string config_error;
    if (!validateConfig(&config, &config_error)) {
        LOG(ERROR) << config_error;
        return EXIT_FAILURE;
    }
    if (!XferBenchConfig::split_output_jsonl.empty()) {
        std::string error;
        if (!openSplitOutput(XferBenchConfig::split_output_jsonl, &error)) {
            LOG(ERROR) << error;
            return EXIT_FAILURE;
        }
    }
    const auto& qos_classes = config.qos_classes;
    const auto& workload_classes = config.workload_classes;
    std::unique_ptr<BenchRunner> runner;
    if (XferBenchConfig::backend == "classic") {
        // The Classic runner needs segment metadata unavailable through TENT.
        unsetenv("MC_USE_TENT");
        unsetenv("MC_USE_TEV1");
        runner = std::make_unique<TEBenchRunner>();
    } else {
#ifdef USE_TENT
        runner = std::make_unique<TENTBenchRunner>();
#else
        LOG(ERROR) << "Backend '" << XferBenchConfig::backend
                   << "' requires building with -DUSE_TENT=ON; only the "
                      "'classic' backend is available in this build";
        return EXIT_FAILURE;
#endif
    }
    if (XferBenchConfig::target_seg_name.empty()) {
        std::cout << "\033[33mTo start initiators, run " << std::endl
                  << "  ./tebench --target_seg_name="
                  << runner->getSegmentName()
                  << " --seg_type=" << XferBenchConfig::seg_type
                  << " --backend=" << XferBenchConfig::backend << std::endl
                  << "Press Ctrl-C to terminate\033[0m" << std::endl;
        if (!XferBenchConfig::cold_path) return runner->runTarget();
        const int rc = runner->runTarget();
        runner.reset();
        if (rc == 0) std::cout << coldPhaseLine("target") << std::endl;
        return rc;
    }
    if (XferBenchConfig::cold_path) {
        const int rc = runColdInitiator(*runner, config.op_mode);
        runner.reset();
        if (rc < 0) return EXIT_FAILURE;
        std::cout << coldPhaseLine("initiator") << std::endl;
        return rc == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }
    if (!config.write_layout.ranges.empty()) {
        if (runner->startInitiator(1) != 0) return EXIT_FAILURE;
        const int rc =
            processBatchSizes(*runner, 0, config.write_layout.ranges.size(), 1,
                              config.op_mode, {}, {}, &config.write_layout);
        runner->stopInitiator();
        return rc == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }
    if (!workload_classes.empty()) {
        const int num_threads = XferBenchConfig::start_num_threads;
        if (runner->startInitiator(num_threads) != 0) return EXIT_FAILURE;
        const int rc =
            processBatchSizes(*runner, 0, 0, num_threads, config.op_mode,
                              qos_classes, workload_classes);
        runner->stopInitiator();
        return rc == 0 ? EXIT_SUCCESS : EXIT_FAILURE;
    }
    printStatsHeader();
    bool interrupted = false;
    bool ran_any = false;
    for (int num_threads = XferBenchConfig::start_num_threads;
         !interrupted && num_threads <= XferBenchConfig::max_num_threads;
         num_threads *= 2) {
        if (runner->startInitiator(num_threads) != 0) {
            interrupted = true;
            break;
        }
        for (size_t block_size = XferBenchConfig::start_block_size;
             !interrupted && block_size <= XferBenchConfig::max_block_size;
             block_size *= 2) {
            for (size_t batch_size = XferBenchConfig::start_batch_size;
                 !interrupted && batch_size <= XferBenchConfig::max_batch_size;
                 batch_size *= 2) {
                AddressLayout layout;
                LOG_ASSERT(buildAddressLayout(XferBenchConfig::addr_layout,
                                              block_size, batch_size, &layout,
                                              nullptr));
                const size_t bytes_per_thread = layout.span_bytes;
                if (XferBenchConfig::target_range_size != 0 &&
                    bytes_per_thread > XferBenchConfig::target_range_size) {
                    LOG(ERROR) << "target range is smaller than one operation";
                    interrupted = true;
                } else {
                    const int rc = processBatchSizes(
                        *runner, block_size, batch_size, num_threads,
                        config.op_mode, qos_classes);
                    if (rc < 0) interrupted = true;
                    if (rc == 0) ran_any = true;
                }
            }
        }
        runner->stopInitiator();
    }
    if (!interrupted && !ran_any) {
        // A run that measured nothing must not look like a pass.
        LOG(ERROR) << "No benchmark case ran: every sweep point was skipped";
    }
    return sweepExitStatus(interrupted, ran_any);
}
#endif  // TEBENCH_NO_MAIN
