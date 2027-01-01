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

#include <cuda_runtime.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>
#include <signal.h>
#include <algorithm>
#include <chrono>
#include <cstring>
#include <cmath>
#include <deque>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include "transfer_engine.h"

using namespace mooncake;
using Clock = std::chrono::steady_clock;
void check(cudaError_t e) {
    if (e != cudaSuccess) throw std::runtime_error(cudaGetErrorString(e));
}
void check(Status s) {
    if (!s.ok()) throw std::runtime_error(s.ToString());
}
void require(bool v, const char* message) {
    if (!v) throw std::runtime_error(message);
}
void send_all(int fd, const void* p, size_t n) {
    auto s = (const char*)p;
    while (n) {
        auto k = write(fd, s, n);
        require(k > 0, "pipe write");
        s += k;
        n -= k;
    }
}
void recv_all(int fd, void* p, size_t n) {
    auto s = (char*)p;
    while (n) {
        auto k = read(fd, s, n);
        require(k > 0, "pipe read");
        s += k;
        n -= k;
    }
}
double micros(Clock::duration d) {
    return std::chrono::duration<double, std::micro>(d).count();
}
double pct(std::vector<double> v, double q) {
    std::sort(v.begin(), v.end());
    return v.at((size_t)((v.size() - 1) * q));
}
struct ChildOwner {
    pid_t pid;
    ~ChildOwner() {
        if (pid > 0) {
            kill(pid, SIGTERM);
            waitpid(pid, nullptr, 0);
        }
    }
};
struct Pending {
    BatchID id;
    size_t slot, bytes;
    Clock::time_point start;
};
int main(int argc, char** argv) {
    try {
        size_t window = argc > 1 ? std::stoul(argv[1]) : 32;
        size_t count = argc > 2 ? std::stoul(argv[2]) : 512;
        std::string mix = argc > 3 ? argv[3] : "mixed";
        double offered_rps = argc > 4 ? std::stod(argv[4]) : 0;
        require(window > 0 && window <= 256 && count > 0,
                "window must be 1..256 and count positive");
        require(std::isfinite(offered_rps) && offered_rps >= 0,
                "rate must be finite and nonnegative");
        require(mix == "small" || mix == "large" || mix == "uniform" ||
                    mix == "mixed",
                "unknown workload");
        constexpr size_t stride = 64UL << 20;
        size_t allocation = window * stride;
        int pc[2], cp[2];
        require(pipe(pc) == 0 && pipe(cp) == 0, "pipe");
        pid_t child = fork();
        require(child >= 0, "fork");
        if (child == 0) {
            prctl(PR_SET_PDEATHSIG, SIGTERM);
            close(pc[1]);
            close(cp[0]);
            check(cudaSetDevice(1));
            void* dest;
            check(cudaMalloc(&dest, allocation));
            check(cudaMemset(dest, 0, allocation));
            check(cudaDeviceSynchronize());
            TransferEngine engine(false);
            require(engine.init(P2PHANDSHAKE, "127.0.0.1:31207", "127.0.0.1",
                                31207) == 0,
                    "target init");
            require(engine.installTransport("nvlink_intra", nullptr) != nullptr,
                    "target transport");
            require(engine.registerLocalMemory(dest, allocation, "cuda:1") == 0,
                    "target register");
            auto address = (uint64_t)dest;
            send_all(cp[1], &address, sizeof(address));
            auto endpoint = engine.getLocalIpAndPort();
            size_t endpoint_size = endpoint.size();
            send_all(cp[1], &endpoint_size, sizeof(endpoint_size));
            send_all(cp[1], endpoint.data(), endpoint_size);
            char finish;
            recv_all(pc[0], &finish, 1);
            bool correct = true;
            std::vector<unsigned char> sample(65536);
            for (size_t slot = 0; slot < window; ++slot) {
                check(cudaMemcpy(sample.data(), (char*)dest + slot * stride,
                                 sample.size(), cudaMemcpyDeviceToHost));
                for (auto b : sample)
                    correct &= b == (unsigned char)(slot % 251 + 1);
            }
            send_all(cp[1], &correct, sizeof(correct));
            recv_all(pc[0], &finish, 1);
            require(engine.unregisterLocalMemory(dest) == 0,
                    "target unregister");
            engine.freeEngine();
            check(cudaFree(dest));
            return correct ? 0 : 2;
        }
        ChildOwner child_owner{child};
        close(pc[0]);
        close(cp[1]);
        uint64_t remote;
        recv_all(cp[0], &remote, sizeof(remote));
        size_t endpoint_size;
        recv_all(cp[0], &endpoint_size, sizeof(endpoint_size));
        std::string endpoint(endpoint_size, 0);
        recv_all(cp[0], endpoint.data(), endpoint_size);
        check(cudaSetDevice(0));
        void* src;
        check(cudaMalloc(&src, allocation));
        for (size_t slot = 0; slot < window; ++slot)
            check(
                cudaMemset((char*)src + slot * stride, slot % 251 + 1, stride));
        check(cudaDeviceSynchronize());
        TransferEngine engine(false);
        require(engine.init(P2PHANDSHAKE, "127.0.0.1:31206", "127.0.0.1",
                            31206) == 0,
                "client init");
        require(engine.installTransport("nvlink_intra", nullptr) != nullptr,
                "client transport");
        require(engine.registerLocalMemory(src, allocation, "cuda:0") == 0,
                "client register");
        auto peer = engine.openSegment(endpoint);
        require(peer != INVALID_BATCH_ID, "open peer");
        // Rotate through every slot during warmup even at low request rates.
        std::deque<size_t> free;
        for (size_t i = 0; i < window; ++i) free.push_back(i);
        std::vector<Pending> pending;
        auto run = [&](size_t requests, bool output) {
            size_t submitted = 0, completed = 0, total_bytes = 0;
            std::vector<double> small_latency, large_latency, submit_latency;
            auto start = Clock::now();
            while (completed < requests) {
                while (submitted < requests && !free.empty()) {
                    auto due =
                        offered_rps > 0
                            ? start +
                                  std::chrono::duration_cast<Clock::duration>(
                                      std::chrono::duration<double>(
                                          submitted / offered_rps))
                            : Clock::now();
                    if (offered_rps > 0 && Clock::now() < due) break;
                    auto slot = free.front();
                    free.pop_front();
                    size_t n = mix == "small"   ? 65536
                               : mix == "large" ? stride
                               : mix == "uniform"
                                   ? (1UL << 20)
                                   : (submitted % 10 == 9 ? stride : 65536);
                    TransferRequest r{};
                    r.opcode = TransferRequest::WRITE;
                    r.source = (char*)src + slot * stride;
                    r.length = n;
                    r.target_id = peer;
                    r.target_offset = remote + slot * stride;
                    auto id = engine.allocateBatchID(1);
                    auto begin = Clock::now();
                    check(engine.submitTransfer(id, {r}));
                    submit_latency.push_back(micros(Clock::now() - begin));
                    pending.push_back(
                        {id, slot, n, offered_rps > 0 ? due : begin});
                    ++submitted;
                    total_bytes += n;
                }
                for (size_t i = 0; i < pending.size();) {
                    TransferStatus status;
                    check(engine.getBatchTransferStatus(pending[i].id, status));
                    if (status.s == TransferStatusEnum::COMPLETED) {
                        auto& p = pending[i];
                        require(status.transferred_bytes == p.bytes,
                                "byte count");
                        (p.bytes <= 65536 ? small_latency : large_latency)
                            .push_back(micros(Clock::now() - p.start));
                        check(engine.freeBatchID(p.id));
                        free.push_back(p.slot);
                        pending.erase(pending.begin() + i);
                        ++completed;
                    } else {
                        require(status.s == TransferStatusEnum::WAITING ||
                                    status.s == TransferStatusEnum::PENDING,
                                "transfer failed");
                        ++i;
                    }
                }
            }
            double secs =
                std::chrono::duration<double>(Clock::now() - start).count();
            if (output) {
                std::cout << "{\"mix\":\"" << mix << "\",\"window\":" << window
                          << ",\"requests\":" << requests
                          << ",\"offered_rps\":" << offered_rps
                          << ",\"bytes\":" << total_bytes
                          << ",\"seconds\":" << secs
                          << ",\"GBps\":" << total_bytes / secs / 1e9
                          << ",\"submit_p50_us\":" << pct(submit_latency, .5);
                if (!small_latency.empty())
                    std::cout
                        << ",\"small_p50_us\":" << pct(small_latency, .5)
                        << ",\"small_p99_us\":" << pct(small_latency, .99);
                if (!large_latency.empty())
                    std::cout
                        << ",\"large_p50_us\":" << pct(large_latency, .5)
                        << ",\"large_p99_us\":" << pct(large_latency, .99);
                std::cout << "}" << std::endl;
            }
        };
        run(std::max(window, size_t(64)), false);
        for (int repeat = 0; repeat < 5; ++repeat) run(count, true);
        char finish = 'x';
        send_all(pc[1], &finish, 1);
        bool correct;
        recv_all(cp[0], &correct, sizeof(correct));
        engine.closeSegment(peer);
        require(engine.unregisterLocalMemory(src) == 0, "client unregister");
        engine.freeEngine();
        check(cudaFree(src));
        send_all(pc[1], &finish, 1);
        int status;
        waitpid(child, &status, 0);
        child_owner.pid = -1;
        require(correct && WIFEXITED(status) && WEXITSTATUS(status) == 0,
                "destination validation");
        std::cout << "{\"destination_checked\":true}" << std::endl;
    } catch (const std::exception& e) {
        std::cerr << e.what() << std::endl;
        return 1;
    }
}
