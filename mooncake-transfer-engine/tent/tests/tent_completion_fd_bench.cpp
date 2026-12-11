// Copyright 2026 KVCache.AI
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

// Microbenchmark comparing epoll(completionFd()) against tight-spin polling
// and waitTransfer()/backoff polling over TCP and SHM batches in TENT, both
// sequentially (depth=1) and under concurrent reactor multiplexing (depth=16).

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#ifdef __linux__
#include <sys/epoll.h>
#include <time.h>
#include <unistd.h>
#endif

#include "tent/common/config.h"
#include "tent/transfer_engine.h"

#ifdef __linux__

using namespace mooncake::tent;
using Clock = std::chrono::steady_clock;

namespace {

void check(const Status& s) {
    if (!s.ok()) throw std::runtime_error(s.ToString());
}

uint64_t threadCpuNs() {
    timespec ts{};
    ::clock_gettime(CLOCK_THREAD_CPUTIME_ID, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
           static_cast<uint64_t>(ts.tv_nsec);
}

size_t roundUp4K(size_t n) { return ((n + 4095) / 4096) * 4096; }

std::shared_ptr<Config> makeConfig(bool tcp, bool shm) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "P2PHANDSHAKE");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("rpc_server_threads", 2);
    cfg->set("log_level", "error");
    cfg->set("transports/tcp/enable", tcp);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/shm/enable", shm);
    cfg->set("transports/io_uring/enable", false);
    return cfg;
}

struct BenchResult {
    double wall_ms{0.0};
    double caller_cpu_ms{0.0};
    double p50_us{0.0};
    double p99_us{0.0};
};

BenchResult summarize(double wall_ms, double cpu_ms,
                      std::vector<double>& latencies_us) {
    std::sort(latencies_us.begin(), latencies_us.end());
    const size_t n = latencies_us.size();
    BenchResult r;
    r.wall_ms = wall_ms;
    r.caller_cpu_ms = cpu_ms;
    r.p50_us = latencies_us[n / 2];
    r.p99_us = latencies_us[(n * 99) / 100];
    return r;
}

void printRow(const char* name, const BenchResult& r) {
    std::cout << "  " << std::left << std::setw(13) << name
              << ": wall=" << std::setw(7) << r.wall_ms
              << " ms  caller_cpu=" << std::setw(7) << r.caller_cpu_ms
              << " ms  p50=" << std::setw(7) << r.p50_us
              << " us  p99=" << std::setw(7) << r.p99_us << " us\n";
}

struct InflightSlot {
    BatchID batch_id{0};
    size_t buf_slot{0};
    Clock::time_point start_ts{};
};

void runTransportBench(const std::string& label, bool tcp, bool shm,
                       size_t batches, size_t payload_bytes, size_t depth) {
    TransferEngine server(makeConfig(tcp, shm));
    TransferEngine client(makeConfig(tcp, shm));
    if (!server.available() || !client.available()) {
        throw std::runtime_error("engine init failed for " + label);
    }

    const size_t stride = roundUp4K(payload_bytes);
    const size_t total_alloc = stride * depth;
    void* local_buf = nullptr;
    void* remote_buf = nullptr;
    if (shm) {
        check(client.allocateLocalMemory(&local_buf, total_alloc, "cpu:0"));
        check(server.allocateLocalMemory(&remote_buf, total_alloc, "cpu:0"));
        check(client.registerLocalMemory(local_buf, total_alloc));
        check(server.registerLocalMemory(remote_buf, total_alloc));
    } else {
        local_buf = ::aligned_alloc(4096, total_alloc);
        remote_buf = ::aligned_alloc(4096, total_alloc);
        if (!local_buf || !remote_buf) {
            throw std::runtime_error("aligned_alloc failed");
        }
        check(client.registerLocalMemory(local_buf, total_alloc));
        check(server.registerLocalMemory(remote_buf, total_alloc));
    }
    std::memset(local_buf, 'B', total_alloc);
    std::memset(remote_buf, 0, total_alloc);

    SegmentID peer = 0;
    check(client.openSegment(peer, server.getSegmentName()));

    auto makeReq = [&](size_t slot) {
        Request req{};
        req.opcode = Request::WRITE;
        req.source = static_cast<char*>(local_buf) + slot * stride;
        req.target_id = peer;
        req.target_offset = reinterpret_cast<uint64_t>(
            static_cast<char*>(remote_buf) + slot * stride);
        req.length = payload_bytes;
        return req;
    };

    // Warmup 5 batches.
    for (int i = 0; i < 5; ++i) {
        BatchID b = client.allocateBatch(1);
        check(client.submitTransfer(b, {makeReq(0)}));
        TransferStatus st{PENDING, 0};
        while (st.s == PENDING) check(client.getTransferStatus(b, st));
        check(client.freeBatch(b));
    }

    const size_t max_inflight = std::min(depth, batches);

    // 1. Tight-spin getTransferStatus() (O(depth) scan per iteration)
    BenchResult spin_res;
    {
        std::vector<double> lat;
        lat.reserve(batches);
        std::vector<InflightSlot> inflight;
        inflight.reserve(max_inflight);
        std::vector<size_t> free_slots;
        for (size_t s = 0; s < max_inflight; ++s) free_slots.push_back(s);

        size_t submitted = 0;
        const auto wall_start = Clock::now();
        const uint64_t cpu_start = threadCpuNs();
        while (lat.size() < batches) {
            while (submitted < batches && !free_slots.empty()) {
                const size_t slot = free_slots.back();
                free_slots.pop_back();
                BatchID b = client.allocateBatch(1);
                const auto t0 = Clock::now();
                check(client.submitTransfer(b, {makeReq(slot)}));
                inflight.push_back({b, slot, t0});
                ++submitted;
            }
            for (size_t i = 0; i < inflight.size();) {
                TransferStatus st{PENDING, 0};
                check(client.getTransferStatus(inflight[i].batch_id, st));
                if (st.s == PENDING) {
                    ++i;
                    continue;
                }
                const auto t1 = Clock::now();
                if (st.s != COMPLETED) {
                    throw std::runtime_error("tight-spin transfer failed");
                }
                lat.push_back(std::chrono::duration<double, std::micro>(
                                  t1 - inflight[i].start_ts)
                                  .count());
                check(client.freeBatch(inflight[i].batch_id));
                free_slots.push_back(inflight[i].buf_slot);
                inflight[i] = inflight.back();
                inflight.pop_back();
            }
        }
        const uint64_t cpu_end = threadCpuNs();
        const auto wall_end = Clock::now();
        spin_res = summarize(
            std::chrono::duration<double, std::milli>(wall_end - wall_start)
                .count(),
            static_cast<double>(cpu_end - cpu_start) / 1e6, lat);
    }

    // 2. waitTransfer() (depth=1) or backoff-poll (depth>1)
    BenchResult backoff_res;
    {
        std::vector<double> lat;
        lat.reserve(batches);
        const auto wall_start = Clock::now();
        const uint64_t cpu_start = threadCpuNs();
        if (max_inflight == 1) {
            for (size_t i = 0; i < batches; ++i) {
                BatchID b = client.allocateBatch(1);
                const auto t0 = Clock::now();
                check(client.submitTransfer(b, {makeReq(0)}));
                check(client.waitTransfer(b));
                const auto t1 = Clock::now();
                lat.push_back(
                    std::chrono::duration<double, std::micro>(t1 - t0).count());
                check(client.freeBatch(b));
            }
        } else {
            std::vector<InflightSlot> inflight;
            inflight.reserve(max_inflight);
            std::vector<size_t> free_slots;
            for (size_t s = 0; s < max_inflight; ++s) free_slots.push_back(s);
            size_t submitted = 0;
            uint64_t idle_polls = 0;
            while (lat.size() < batches) {
                while (submitted < batches && !free_slots.empty()) {
                    const size_t slot = free_slots.back();
                    free_slots.pop_back();
                    BatchID b = client.allocateBatch(1);
                    const auto t0 = Clock::now();
                    check(client.submitTransfer(b, {makeReq(slot)}));
                    inflight.push_back({b, slot, t0});
                    ++submitted;
                }
                bool progressed = false;
                for (size_t i = 0; i < inflight.size();) {
                    TransferStatus st{PENDING, 0};
                    check(client.getTransferStatus(inflight[i].batch_id, st));
                    if (st.s == PENDING) {
                        ++i;
                        continue;
                    }
                    const auto t1 = Clock::now();
                    if (st.s != COMPLETED) {
                        throw std::runtime_error("backoff-poll failed");
                    }
                    lat.push_back(std::chrono::duration<double, std::micro>(
                                      t1 - inflight[i].start_ts)
                                      .count());
                    check(client.freeBatch(inflight[i].batch_id));
                    free_slots.push_back(inflight[i].buf_slot);
                    inflight[i] = inflight.back();
                    inflight.pop_back();
                    progressed = true;
                }
                if (progressed) {
                    idle_polls = 0;
                } else {
                    ++idle_polls;
                    if (idle_polls < 16) {
                        std::this_thread::yield();
                    } else {
                        std::this_thread::sleep_for(
                            std::chrono::microseconds(50));
                    }
                }
            }
        }
        const uint64_t cpu_end = threadCpuNs();
        const auto wall_end = Clock::now();
        backoff_res = summarize(
            std::chrono::duration<double, std::milli>(wall_end - wall_start)
                .count(),
            static_cast<double>(cpu_end - cpu_start) / 1e6, lat);
    }

    // 3. epoll(completionFd()) + drainCompletions() (O(1) wake per wave)
    BenchResult ep_res;
    {
        int epfd = ::epoll_create1(EPOLL_CLOEXEC);
        if (epfd < 0) {
            throw std::runtime_error("epoll_create1 failed");
        }
        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = client.completionFd();
        if (::epoll_ctl(epfd, EPOLL_CTL_ADD, client.completionFd(), &ev) != 0) {
            ::close(epfd);
            throw std::runtime_error("epoll_ctl failed");
        }

        std::vector<double> lat;
        lat.reserve(batches);
        std::vector<BatchCompletion> drained;
        std::unordered_map<BatchID, InflightSlot> inflight;
        inflight.reserve(max_inflight * 2);
        std::vector<size_t> free_slots;
        for (size_t s = 0; s < max_inflight; ++s) free_slots.push_back(s);

        size_t submitted = 0;
        const auto wall_start = Clock::now();
        const uint64_t cpu_start = threadCpuNs();
        while (lat.size() < batches) {
            while (submitted < batches && !free_slots.empty()) {
                const size_t slot = free_slots.back();
                free_slots.pop_back();
                BatchID b = client.allocateBatch(1);
                // Measure from before enableBatchCompletionNotification for a
                // fair per-batch window against the polling baselines.
                const auto t0 = Clock::now();
                check(client.enableBatchCompletionNotification(b));
                check(client.submitTransfer(b, {makeReq(slot)}));
                inflight.emplace(b, InflightSlot{b, slot, t0});
                ++submitted;
            }
            epoll_event ready{};
            int rc = ::epoll_wait(epfd, &ready, 1, 10000);
            if (rc != 1) {
                ::close(epfd);
                throw std::runtime_error("epoll_wait timeout");
            }
            check(client.drainCompletions(drained));
            const auto t1 = Clock::now();
            for (const auto& row : drained) {
                auto it = inflight.find(row.batch_id);
                if (it == inflight.end()) continue;
                if (row.status.s != COMPLETED) {
                    ::close(epfd);
                    throw std::runtime_error("epoll transfer failed");
                }
                lat.push_back(std::chrono::duration<double, std::micro>(
                                  t1 - it->second.start_ts)
                                  .count());
                free_slots.push_back(it->second.buf_slot);
                check(client.freeBatch(row.batch_id));
                inflight.erase(it);
            }
        }
        const uint64_t cpu_end = threadCpuNs();
        const auto wall_end = Clock::now();
        ::close(epfd);
        ep_res = summarize(
            std::chrono::duration<double, std::milli>(wall_end - wall_start)
                .count(),
            static_cast<double>(cpu_end - cpu_start) / 1e6, lat);
    }

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "[" << label << ", depth=" << max_inflight << ", " << batches
              << " batches x " << payload_bytes << "B]\n";
    printRow("tight-spin", spin_res);
    printRow(max_inflight == 1 ? "waitTransfer" : "backoff-poll", backoff_res);
    printRow("epoll(fd)", ep_res);

    check(client.closeSegment(peer));
    if (shm) {
        check(client.unregisterLocalMemory(local_buf));
        check(server.unregisterLocalMemory(remote_buf));
        check(client.freeLocalMemory(local_buf));
        check(server.freeLocalMemory(remote_buf));
    } else {
        check(client.unregisterLocalMemory(local_buf));
        check(server.unregisterLocalMemory(remote_buf));
        ::free(local_buf);
        ::free(remote_buf);
    }
}

size_t parsePositiveSize(const char* arg, const char* name) {
    char* end = nullptr;
    unsigned long long val = std::strtoull(arg, &end, 10);
    if (!arg || *arg == '\0' || arg[0] == '-' || !end || *end != '\0' ||
        val == 0) {
        throw std::invalid_argument(std::string(name) +
                                    " must be a positive integer");
    }
    return static_cast<size_t>(val);
}

}  // namespace

int main(int argc, char** argv) {
    try {
        const size_t batches =
            argc > 1 ? parsePositiveSize(argv[1], "batches") : 100;
        const size_t bytes =
            argc > 2 ? parsePositiveSize(argv[2], "payload_bytes") : 65536;
        const size_t depth =
            argc > 3 ? parsePositiveSize(argv[3], "depth") : 16;
        runTransportBench("TCP", /*tcp=*/true, /*shm=*/false, batches, bytes,
                          1);
        runTransportBench("TCP", /*tcp=*/true, /*shm=*/false, batches, bytes,
                          depth);
        runTransportBench("SHM", /*tcp=*/false, /*shm=*/true, batches, bytes,
                          1);
        runTransportBench("SHM", /*tcp=*/false, /*shm=*/true, batches, bytes,
                          depth);
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "benchmark failed: " << e.what() << "\n";
        return 1;
    }
}

#else

int main() {
    std::cout << "tent_completion_fd_bench requires Linux (eventfd/epoll).\n";
    return 0;
}

#endif
