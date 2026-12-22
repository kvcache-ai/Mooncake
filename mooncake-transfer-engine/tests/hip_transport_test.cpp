// Copyright 2025 Mooncake Authors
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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "cuda_alike.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"  // P2PHANDSHAKE
#include "transport/hip_transport/hip_transport.h"
#include "transport/transport.h"

namespace mooncake {
class HipTransportTestPeer {
   public:
    static hipStream_t nextStream(HipTransport* transport, int device) {
        return transport->stream_pool_.getNextStream(device);
    }
};
}  // namespace mooncake

using namespace mooncake;

// startAsyncTransfer() switches the active device to the source GPU; if it does
// not restore it, the calling thread (which also launches the engine's compute
// kernels) is left on the wrong GPU and the next kernel fails with
// hipErrorInvalidDevice. This pins the caller to one GPU, transfers from a
// buffer on a different GPU, and asserts the active device is unchanged.

namespace {
constexpr size_t kLen = 64 * 1024;

void* allocOnDevice(size_t size, int device) {
    EXPECT_EQ(cudaSetDevice(device), cudaSuccess);
    void* ptr = nullptr;
    EXPECT_EQ(cudaMalloc(&ptr, size), cudaSuccess);
    return ptr;
}
}  // namespace

TEST(HipTransportTest, RestoresActiveDeviceAfterTransfer) {
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 2) {
        GTEST_SKIP() << "Needs >= 2 GPUs: the transfer source must live on a "
                        "different device than the calling thread's device.";
    }

    const int kCallerDevice = 0;  // device the engine thread runs on
    const int kSourceDevice = 1;  // KV source lives on a different GPU

    // P2PHANDSHAKE: self-contained loopback, no external metadata server.
    auto engine = std::make_unique<TransferEngine>(false);
    const std::string server_name = "127.0.0.1:17813";
    if (engine->init(P2PHANDSHAKE, server_name, "127.0.0.1", 17813) != 0) {
        GTEST_SKIP() << "TransferEngine init failed in this environment.";
    }

    Transport* transport = engine->installTransport("hip", nullptr);
    if (transport == nullptr) {
        GTEST_SKIP()
            << "HIP transport unavailable (built without -DUSE_HIP=ON?).";
    }

    // Both buffers on kSourceDevice so the source GPU differs from the caller.
    void* src = allocOnDevice(kLen, kSourceDevice);
    void* dst = allocOnDevice(kLen, kSourceDevice);
    ASSERT_EQ(engine->registerLocalMemory(
                  src, kLen, GPU_PREFIX + std::to_string(kSourceDevice)),
              0);
    ASSERT_EQ(engine->registerLocalMemory(
                  dst, kLen, GPU_PREFIX + std::to_string(kSourceDevice)),
              0);

    // P2PHANDSHAKE may bind a different RPC port than the one requested.
    auto segment_id = engine->openSegment(engine->getLocalIpAndPort());
    ASSERT_GE(segment_id, 0);

    ASSERT_EQ(cudaSetDevice(kSourceDevice), cudaSuccess);
    ASSERT_EQ(cudaMemset(src, 0xAB, kLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    // Pin the caller to a different device than the source, as the engine does.
    ASSERT_EQ(cudaSetDevice(kCallerDevice), cudaSuccess);

    auto batch_id = engine->allocateBatchID(1);
    TransferRequest entry;
    entry.opcode = TransferRequest::WRITE;
    entry.length = kLen;
    entry.source = src;
    entry.target_id = segment_id;
    entry.target_offset = reinterpret_cast<uint64_t>(dst);
    Status s = engine->submitTransfer(batch_id, {entry});
    ASSERT_TRUE(s.ok());

    // Invariant: the caller's device is unchanged (== kSourceDevice before
    // fix).
    int active_after_submit = -1;
    ASSERT_EQ(cudaGetDevice(&active_after_submit), cudaSuccess);
    EXPECT_EQ(active_after_submit, kCallerDevice)
        << "startAsyncTransfer() must restore the caller's active device. "
           "Leaving it on the source GPU corrupts the engine thread's HIP "
           "context, so its next kernel launch fails with "
           "hipErrorInvalidDevice.";

    // Drain the transfer (also a basic functional check).
    TransferStatus status;
    do {
        ASSERT_TRUE(engine->getTransferStatus(batch_id, 0, status).ok());
    } while (status.s == TransferStatusEnum::WAITING);
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);

    int active_after_wait = -1;
    ASSERT_EQ(cudaGetDevice(&active_after_wait), cudaSuccess);
    EXPECT_EQ(active_after_wait, kCallerDevice);

    engine->freeBatchID(batch_id);
    engine->unregisterLocalMemory(src);
    engine->unregisterLocalMemory(dst);
    (void)cudaSetDevice(kSourceDevice);
    (void)cudaFree(src);
    (void)cudaFree(dst);
}

class HipTransportAsyncTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_EQ(cudaGetDeviceCount(&device_count_), cudaSuccess);
        if (device_count_ < 1) GTEST_SKIP() << "Needs a GPU.";
        engine_ = std::make_unique<TransferEngine>(false);
        ASSERT_EQ(
            engine_->init(P2PHANDSHAKE, "127.0.0.1:17814", "127.0.0.1", 17814),
            0);
        ASSERT_NE(engine_->installTransport("hip", nullptr), nullptr);
        // A self-opened segment is LOCAL_SEGMENT_ID: no IPC relocation.
        segment_id_ = engine_->openSegment(engine_->getLocalIpAndPort());
        ASSERT_GE(segment_id_, 0);
    }

    void TearDown() override {
        for (auto [ptr, device] : buffers_) {
            engine_->unregisterLocalMemory(ptr);
            (void)cudaSetDevice(device);
            (void)cudaFree(ptr);
        }
    }

    void* allocRegistered(size_t size, int device, int fill) {
        void* ptr = allocOnDevice(size, device);
        EXPECT_EQ(cudaMemset(ptr, fill, size), cudaSuccess);
        EXPECT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        EXPECT_EQ(engine_->registerLocalMemory(
                      ptr, size, GPU_PREFIX + std::to_string(device)),
                  0);
        buffers_.emplace_back(ptr, device);
        return ptr;
    }

    TransferRequest request(TransferRequest::OpCode op, void* local,
                            void* remote, size_t len) {
        TransferRequest r;
        r.opcode = op;
        r.length = len;
        r.source = local;
        r.target_id = segment_id_;
        r.target_offset = reinterpret_cast<uint64_t>(remote);
        return r;
    }

    TransferStatusEnum wait(Transport::BatchID batch_id, size_t task_id) {
        TransferStatus status;
        do {
            EXPECT_TRUE(
                engine_->getTransferStatus(batch_id, task_id, status).ok());
        } while (status.s == TransferStatusEnum::WAITING);
        return status.s;
    }

    static bool allEqual(const void* device_ptr, size_t len, uint8_t value) {
        std::vector<uint8_t> host(len);
        EXPECT_EQ(cudaMemcpy(host.data(), device_ptr, len, cudaMemcpyDefault),
                  cudaSuccess);
        return std::all_of(host.begin(), host.end(),
                           [value](uint8_t b) { return b == value; });
    }

    int device_count_ = 0;
    std::unique_ptr<TransferEngine> engine_;
    SegmentID segment_id_ = -1;
    std::vector<std::pair<void*, int>> buffers_;
};

#ifndef USE_EVENT_DRIVEN_COMPLETION
// Holds every copy stream of a device behind a GPU-side wait on a host flag
// until release() or destruction, so a submitted copy cannot finish early.
class StreamGate {
   public:
    StreamGate(Transport* transport, int device) {
        int supported = 0;
        if (hipDeviceGetAttribute(&supported,
                                  hipDeviceAttributeCanUseStreamWaitValue,
                                  device) != hipSuccess ||
            !supported) {
            return;
        }
        if (hipExtMallocWithFlags(reinterpret_cast<void**>(&flag_),
                                  sizeof(*flag_),
                                  hipMallocSignalMemory) != hipSuccess) {
            flag_ = nullptr;
            return;
        }
        *flag_ = 0;
        // The pool hands out its streams round robin: gate each one until it
        // comes around again.
        auto* hip = static_cast<HipTransport*>(transport);
        hipStream_t first = HipTransportTestPeer::nextStream(hip, device);
        hipStream_t stream = first;
        do {
            if (stream == nullptr ||
                hipStreamWaitValue64(stream, flag_, 1, hipStreamWaitValueEq) !=
                    hipSuccess) {
                release();
                return;
            }
            stream = HipTransportTestPeer::nextStream(hip, device);
        } while (stream != first);
        armed_ = true;
    }
    ~StreamGate() { release(); }

    bool armed() const { return armed_; }

    void release() {
        if (flag_ == nullptr) return;
        __atomic_store_n(flag_, uint64_t{1}, __ATOMIC_RELEASE);
        (void)hipDeviceSynchronize();
        (void)hipFree(flag_);
        flag_ = nullptr;
    }

   private:
    uint64_t* flag_ = nullptr;
    bool armed_ = false;
};

// submitTransfer only enqueues the copy: while the copy streams are held,
// the task stays WAITING and freeBatchID defers cleanup; once they are let
// go, the copy lands.
TEST_F(HipTransportAsyncTest, SubmitDoesNotWaitForCopy) {
    void* src = allocRegistered(kLen, 0, 0x5A);
    void* dst = allocRegistered(kLen, 0, 0);

    StreamGate gate(engine_->getTransport("hip"), 0);
    if (!gate.armed()) GTEST_SKIP() << "hipStreamWaitValue64 unsupported.";
    auto batch_id = engine_->allocateBatchID(1);
    ASSERT_TRUE(engine_
                    ->submitTransfer(batch_id, {request(TransferRequest::WRITE,
                                                        src, dst, kLen)})
                    .ok());
    TransferStatus status;
    ASSERT_TRUE(engine_->getTransferStatus(batch_id, 0, status).ok());
    EXPECT_EQ(status.s, TransferStatusEnum::WAITING);
    EXPECT_TRUE(engine_->freeBatchID(batch_id).IsBatchCleanupDeferred());

    gate.release();
    EXPECT_TRUE(allEqual(dst, kLen, 0x5A));
}
#else
// Event-driven waiters (Mooncake Store) block on the batch's condition
// variable and never poll, so the batch must be finished when submit returns.
TEST_F(HipTransportAsyncTest, SubmitFinishesBatchForEventDrivenWaiters) {
    constexpr size_t kBigLen = 256ull << 20;
    void* src = allocRegistered(kBigLen, 0, 0x5A);
    void* dst = allocRegistered(kBigLen, 0, 0);

    auto batch_id = engine_->allocateBatchID(1);
    ASSERT_TRUE(engine_
                    ->submitTransfer(batch_id, {request(TransferRequest::WRITE,
                                                        src, dst, kBigLen)})
                    .ok());
    EXPECT_TRUE(Transport::toBatchDesc(batch_id).is_finished.load(
        std::memory_order_acquire));
    EXPECT_TRUE(engine_->freeBatchID(batch_id).ok());
    EXPECT_TRUE(allEqual((char*)dst + kBigLen - kLen, kLen, 0x5A));
}
#endif

// Small WRITE and READ requests from buffers on two GPUs are grouped per
// device; every chunk must complete and every byte must be copied.
TEST_F(HipTransportAsyncTest, ManySmallCopiesAcrossDevices) {
    constexpr size_t kChunk = 16 * 1024, kChunks = 256;
    const int num_devices = std::min(device_count_, 2);
    std::vector<TransferRequest> entries;
    std::vector<std::pair<void*, uint8_t>> expected;
    for (int d = 0; d < num_devices; ++d) {
        const uint8_t value = 0x10 + d;
        void* local_src = allocRegistered(kChunk * kChunks, d, value);
        void* local_dst = allocRegistered(kChunk * kChunks, d, 0);
        void* remote = allocRegistered(kChunk * kChunks, device_count_ - 1, 0);
        void* remote_src =
            allocRegistered(kChunk * kChunks, device_count_ - 1, value);
        for (size_t off = 0; off < kChunk * kChunks; off += kChunk) {
            entries.push_back(request(TransferRequest::WRITE,
                                      (char*)local_src + off,
                                      (char*)remote + off, kChunk));
            entries.push_back(request(TransferRequest::READ,
                                      (char*)local_dst + off,
                                      (char*)remote_src + off, kChunk));
        }
        expected.emplace_back(remote, value);
        expected.emplace_back(local_dst, value);
    }

    auto batch_id = engine_->allocateBatchID(entries.size());
    ASSERT_TRUE(engine_->submitTransfer(batch_id, entries).ok());
    for (size_t i = 0; i < entries.size(); ++i) {
        ASSERT_EQ(wait(batch_id, i), TransferStatusEnum::COMPLETED) << i;
    }
    EXPECT_TRUE(engine_->freeBatchID(batch_id).ok());
    for (auto [ptr, value] : expected) {
        EXPECT_TRUE(allEqual(ptr, kChunk * kChunks, value));
    }
}

// More device-to-device copies than one hipMemcpyBatchAsync call takes, mixed
// with copies from host memory, which go through hipMemcpyAsync, in one
// submission.
TEST_F(HipTransportAsyncTest, LargeSubmissionMixingHostAndDeviceSources) {
    constexpr size_t kChunk = 4096, kChunks = 10000, kHostChunks = 16;
    void* src = allocRegistered(kChunk * kChunks, 0, 0x21);
    void* dst = allocRegistered(kChunk * kChunks, device_count_ - 1, 0);
    void* host_dst = allocRegistered(kChunk * kHostChunks, 0, 0);
    void* host_src = nullptr;
    ASSERT_EQ(hipHostMalloc(&host_src, kChunk * kHostChunks), hipSuccess);
    memset(host_src, 0x42, kChunk * kHostChunks);

    std::vector<TransferRequest> entries;
    size_t host_off = 0;
    for (size_t i = 0; i < kChunks; ++i) {
        if (i % (kChunks / kHostChunks) == 0) {
            entries.push_back(request(TransferRequest::WRITE,
                                      (char*)host_src + host_off,
                                      (char*)host_dst + host_off, kChunk));
            host_off += kChunk;
        }
        entries.push_back(request(TransferRequest::WRITE,
                                  (char*)src + i * kChunk,
                                  (char*)dst + i * kChunk, kChunk));
    }
    ASSERT_EQ(entries.size(), kChunks + kHostChunks);

    auto batch_id = engine_->allocateBatchID(entries.size());
    ASSERT_TRUE(engine_->submitTransfer(batch_id, entries).ok());
    for (size_t i = 0; i < entries.size(); ++i) {
        ASSERT_EQ(wait(batch_id, i), TransferStatusEnum::COMPLETED) << i;
    }
    EXPECT_TRUE(engine_->freeBatchID(batch_id).ok());
    EXPECT_TRUE(allEqual(dst, kChunk * kChunks, 0x21));
    EXPECT_TRUE(allEqual(host_dst, kChunk * kHostChunks, 0x42));
    (void)hipHostFree(host_src);
}

// An unresolvable target fails the whole submission before anything is
// enqueued, and every task still reaches FAILED so the batch can be freed.
// A second engine opens this one as a remote segment so the address is
// relocated, and submits to its HIP transport directly because MultiTransport
// already rejects such a request while routing it.
TEST_F(HipTransportAsyncTest, UnregisteredTargetFailsEveryTask) {
    void* src = allocRegistered(kLen, 0, 0);
    void* dst = allocRegistered(kLen, 0, 0);
    void* unregistered = allocOnDevice(kLen, 0);

    TransferEngine peer(false);
    ASSERT_EQ(peer.init(P2PHANDSHAKE, "127.0.0.1:17815", "127.0.0.1", 17815),
              0);
    Transport* peer_transport = peer.installTransport("hip", nullptr);
    ASSERT_NE(peer_transport, nullptr);
    segment_id_ = peer.openSegment(engine_->getLocalIpAndPort());
    ASSERT_NE(segment_id_, LOCAL_SEGMENT_ID);

    auto good = request(TransferRequest::WRITE, src, dst, kLen);
    auto bad = request(TransferRequest::WRITE, src, unregistered, kLen);
    auto batch_id = peer.allocateBatchID(3);
    EXPECT_FALSE(
        peer_transport->submitTransfer(batch_id, {good, bad, good}).ok());
    for (size_t i = 0; i < 3; ++i) {
        TransferStatus status;
        ASSERT_TRUE(
            peer_transport->getTransferStatus(batch_id, i, status).ok());
        EXPECT_EQ(status.s, TransferStatusEnum::FAILED) << i;
    }
    EXPECT_TRUE(peer.freeBatchID(batch_id).ok());
    (void)cudaFree(unregistered);
}

// Two processes, so the target address goes through a real IPC handle. The
// child is this binary running only HipIpcTest.Target with
// MC_HIP_TEST_IPC_TARGET=<port>: it registers a GPU buffer filled with 0x5A
// and serves it until its stdin closes.
constexpr size_t kIpcLen = 4 << 20;

TEST(HipIpcTest, Target) {
    const char* port = getenv("MC_HIP_TEST_IPC_TARGET");
    if (!port) GTEST_SKIP() << "Runs as the child of TwoProcessCopies.";
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    TransferEngine engine(false);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, std::string("127.0.0.1:") + port,
                          "127.0.0.1", atoi(port)),
              0);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
    void* buf = allocOnDevice(kIpcLen, device_count - 1);
    ASSERT_EQ(cudaMemset(buf, 0x5A, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(engine.registerLocalMemory(
                  buf, kIpcLen, GPU_PREFIX + std::to_string(device_count - 1)),
              0);
    printf("\nIPC_TARGET_READY %s\n", engine.getLocalIpAndPort().c_str());
    fflush(stdout);
    char c;
    while (read(STDIN_FILENO, &c, 1) > 0) {
    }
    engine.unregisterLocalMemory(buf);
    (void)cudaFree(buf);
}

// The calling thread stays on a GPU other than the local buffer's, so the
// IPC handle must still be opened for the local buffer's GPU, which runs the
// copy. READ checks the child's data, WRITE then READ checks a round trip.
TEST(HipIpcTest, TwoProcessCopies) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 2) GTEST_SKIP() << "Needs two GPUs.";

    int to_child[2], from_child[2];
    ASSERT_EQ(pipe(to_child), 0);
    ASSERT_EQ(pipe(from_child), 0);
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_adddup2(&actions, to_child[0], STDIN_FILENO);
    posix_spawn_file_actions_adddup2(&actions, from_child[1], STDOUT_FILENO);
    posix_spawn_file_actions_addclose(&actions, to_child[1]);
    posix_spawn_file_actions_addclose(&actions, from_child[0]);
    // Ours come first, so they win over the same names in the environment.
    // Inherited GoogleTest settings are dropped: under sharding the child's
    // only test may belong to another shard, and it must not write the
    // parent's report.
    std::vector<std::string> env = {"MC_HIP_TEST_IPC_TARGET=17820",
                                    "GTEST_FILTER=HipIpcTest.Target"};
    for (char** e = environ; *e; ++e) {
        if (strncmp(*e, "GTEST_", 6) != 0) env.emplace_back(*e);
    }
    std::vector<char*> envp;
    for (auto& e : env) envp.push_back(e.data());
    envp.push_back(nullptr);
    char exe[] = "/proc/self/exe";
    char* argv[] = {exe, nullptr};
    pid_t pid;
    ASSERT_EQ(posix_spawn(&pid, exe, &actions, nullptr, argv, envp.data()), 0);
    posix_spawn_file_actions_destroy(&actions);
    close(to_child[0]);
    close(from_child[1]);

    std::string target;
    FILE* out = fdopen(from_child[0], "r");
    char line[512];
    while (target.empty() && fgets(line, sizeof(line), out)) {
        char addr[256];
        if (sscanf(line, "IPC_TARGET_READY %255s", addr) == 1) target = addr;
    }
    ASSERT_FALSE(target.empty()) << "child did not start";

    TransferEngine engine(false);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17821", "127.0.0.1", 17821),
              0);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
    auto segment = engine.openSegment(target);
    ASSERT_GE(segment, 0);
    auto desc = engine.getMetadata()->getSegmentDescByID(segment);
    ASSERT_TRUE(desc && !desc->buffers.empty());
    const uint64_t remote = desc->buffers[0].addr;

    void* local = allocOnDevice(kIpcLen, 0);
    void* back = allocOnDevice(kIpcLen, 0);
    ASSERT_EQ(cudaMemset(local, 0x3C, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    for (void* ptr : {local, back}) {
        ASSERT_EQ(engine.registerLocalMemory(ptr, kIpcLen, GPU_PREFIX + "0"),
                  0);
    }
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);

    auto copy = [&](TransferRequest::OpCode op, void* buf) {
        TransferRequest r;
        r.opcode = op;
        r.length = kIpcLen;
        r.source = buf;
        r.target_id = segment;
        r.target_offset = remote;
        auto batch_id = engine.allocateBatchID(1);
        EXPECT_TRUE(engine.submitTransfer(batch_id, {r}).ok());
        TransferStatus status;
        do {
            EXPECT_TRUE(engine.getTransferStatus(batch_id, 0, status).ok());
        } while (status.s == TransferStatusEnum::WAITING);
        EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);
        EXPECT_TRUE(engine.freeBatchID(batch_id).ok());
    };
    auto all = [](void* ptr, uint8_t value) {
        std::vector<uint8_t> host(kIpcLen);
        EXPECT_EQ(cudaMemcpy(host.data(), ptr, kIpcLen, cudaMemcpyDefault),
                  cudaSuccess);
        return std::all_of(host.begin(), host.end(),
                           [value](uint8_t b) { return b == value; });
    };
    copy(TransferRequest::READ, back);
    EXPECT_TRUE(all(back, 0x5A));
    copy(TransferRequest::WRITE, local);
    copy(TransferRequest::READ, back);
    EXPECT_TRUE(all(back, 0x3C));
    int current = -1;
    EXPECT_EQ(cudaGetDevice(&current), cudaSuccess);
    EXPECT_EQ(current, 1);

    for (void* ptr : {local, back}) {
        engine.unregisterLocalMemory(ptr);
        (void)cudaFree(ptr);
    }
    // Read the child's output to EOF: it still prints GoogleTest results
    // after its stdin closes, and closing the pipe first could SIGPIPE it.
    close(to_child[1]);
    while (fgets(line, sizeof(line), out)) {
    }
    fclose(out);
    int wstatus = 0;
    ASSERT_EQ(waitpid(pid, &wstatus, 0), pid);
    EXPECT_TRUE(WIFEXITED(wstatus) && WEXITSTATUS(wstatus) == 0);
}

namespace {

// One kIpcLen copy between `buf` and `target` in `segment`. Returns the final
// status, FAILED when the submission itself is rejected.
TransferStatusEnum copyOnce(TransferEngine& engine, TransferRequest::OpCode op,
                            void* buf, SegmentHandle segment, void* target) {
    TransferRequest r;
    r.opcode = op;
    r.length = kIpcLen;
    r.source = buf;
    r.target_id = segment;
    r.target_offset = reinterpret_cast<uint64_t>(target);
    auto batch_id = engine.allocateBatchID(1);
    TransferStatus status;
    status.s = TransferStatusEnum::FAILED;
    if (engine.submitTransfer(batch_id, {r}).ok()) {
        do {
            EXPECT_TRUE(engine.getTransferStatus(batch_id, 0, status).ok());
        } while (status.s == TransferStatusEnum::WAITING);
    }
    EXPECT_TRUE(engine.freeBatchID(batch_id).ok());
    return status.s;
}

bool allBytes(void* ptr, uint8_t value) {
    std::vector<uint8_t> host(kIpcLen);
    EXPECT_EQ(cudaMemcpy(host.data(), ptr, kIpcLen, cudaMemcpyDefault),
              cudaSuccess);
    return std::all_of(host.begin(), host.end(),
                       [value](uint8_t b) { return b == value; });
}

}  // namespace

// Two engines in one process: the target's IPC handle was exported by this
// process, which HIP cannot reopen, so the copy must use the buffer directly.
// Once its owner unregisters it, the target must no longer be reachable.
TEST(HipIpcTest, SameProcessCopies) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";

    TransferEngine owner(false), engine(false);
    ASSERT_EQ(owner.init(P2PHANDSHAKE, "127.0.0.1:17822", "127.0.0.1", 17822),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17823", "127.0.0.1", 17823),
              0);
    ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);

    void* target = allocOnDevice(kIpcLen, 0);
    void* local = allocOnDevice(kIpcLen, 0);
    void* back = allocOnDevice(kIpcLen, 0);
    ASSERT_EQ(cudaMemset(target, 0x5A, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(local, 0x3C, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(owner.registerLocalMemory(target, kIpcLen, GPU_PREFIX + "0"), 0);
    for (void* ptr : {local, back}) {
        ASSERT_EQ(engine.registerLocalMemory(ptr, kIpcLen, GPU_PREFIX + "0"),
                  0);
    }
    auto segment = engine.openSegment(owner.getLocalIpAndPort());
    ASSERT_GE(segment, 0);

    EXPECT_EQ(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));
    EXPECT_EQ(copyOnce(engine, TransferRequest::WRITE, local, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(target, 0x3C));

    ASSERT_EQ(owner.unregisterLocalMemory(target), 0);
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    EXPECT_NE(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);

    for (void* ptr : {local, back}) engine.unregisterLocalMemory(ptr);
    for (void* ptr : {target, local, back}) (void)cudaFree(ptr);
}

// The owning engine is destroyed without unregistering its target. Its export
// must go with it, so a copy fails instead of reaching the buffer it left
// behind.
TEST(HipIpcTest, SameProcessOwnerDestroyedWithoutUnregister) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";

    auto owner = std::make_unique<TransferEngine>(false);
    TransferEngine engine(false);
    ASSERT_EQ(owner->init(P2PHANDSHAKE, "127.0.0.1:17824", "127.0.0.1", 17824),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17825", "127.0.0.1", 17825),
              0);
    ASSERT_NE(owner->installTransport("hip", nullptr), nullptr);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);

    void* target = allocOnDevice(kIpcLen, 0);
    void* back = allocOnDevice(kIpcLen, 0);
    ASSERT_EQ(cudaMemset(target, 0x5A, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(owner->registerLocalMemory(target, kIpcLen, GPU_PREFIX + "0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(back, kIpcLen, GPU_PREFIX + "0"), 0);
    auto segment = engine.openSegment(owner->getLocalIpAndPort());
    ASSERT_GE(segment, 0);

    EXPECT_EQ(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));

    owner.reset();
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    EXPECT_NE(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0));

    engine.unregisterLocalMemory(back);
    for (void* ptr : {target, back}) (void)cudaFree(ptr);
}

// Two engines export buffers from one hipMalloc allocation. The second
// registers with another current device, so its IPC handle differs from the
// first's. Both targets must stay reachable, and unregistering one must not
// drop the other.
TEST(HipIpcTest, SameProcessOwnersShareAllocation) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 2) GTEST_SKIP() << "Needs two GPUs.";

    TransferEngine owner_a(false), owner_b(false), engine(false);
    ASSERT_EQ(owner_a.init(P2PHANDSHAKE, "127.0.0.1:17826", "127.0.0.1", 17826),
              0);
    ASSERT_EQ(owner_b.init(P2PHANDSHAKE, "127.0.0.1:17827", "127.0.0.1", 17827),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17828", "127.0.0.1", 17828),
              0);
    for (auto* e : {&owner_a, &owner_b, &engine}) {
        ASSERT_NE(e->installTransport("hip", nullptr), nullptr);
    }

    void* block = allocOnDevice(2 * kIpcLen, 0);
    void* target_a = block;
    void* target_b = static_cast<char*>(block) + kIpcLen;
    void* back = allocOnDevice(kIpcLen, 0);
    ASSERT_EQ(cudaMemset(target_a, 0x5A, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(target_b, 0x6B, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    ASSERT_EQ(owner_a.registerLocalMemory(target_a, kIpcLen, GPU_PREFIX + "0"),
              0);
    ASSERT_EQ(cudaSetDevice(1), cudaSuccess);
    ASSERT_EQ(owner_b.registerLocalMemory(target_b, kIpcLen, GPU_PREFIX + "0"),
              0);
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    ASSERT_EQ(engine.registerLocalMemory(back, kIpcLen, GPU_PREFIX + "0"), 0);
    auto segment_a = engine.openSegment(owner_a.getLocalIpAndPort());
    auto segment_b = engine.openSegment(owner_b.getLocalIpAndPort());
    ASSERT_GE(segment_a, 0);
    ASSERT_GE(segment_b, 0);

    EXPECT_EQ(
        copyOnce(engine, TransferRequest::READ, back, segment_a, target_a),
        TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));
    EXPECT_EQ(
        copyOnce(engine, TransferRequest::READ, back, segment_b, target_b),
        TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x6B));

    ASSERT_EQ(owner_b.unregisterLocalMemory(target_b), 0);
    EXPECT_NE(
        copyOnce(engine, TransferRequest::READ, back, segment_b, target_b),
        TransferStatusEnum::COMPLETED);
    EXPECT_EQ(
        copyOnce(engine, TransferRequest::READ, back, segment_a, target_a),
        TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));

    owner_a.unregisterLocalMemory(target_a);
    engine.unregisterLocalMemory(back);
    for (void* ptr : {block, back}) (void)cudaFree(ptr);
}

namespace {

class ScopedEnv {
   public:
    ScopedEnv(const char* name, const char* value) : name_(name) {
        const char* old = getenv(name);
        if (old) old_ = old;
        had_old_ = old != nullptr;
        setenv(name, value, 1);
    }
    ~ScopedEnv() {
        if (had_old_)
            setenv(name_, old_.c_str(), 1);
        else
            unsetenv(name_);
    }

   private:
    const char* name_;
    std::string old_;
    bool had_old_ = false;
};

// MC_USE_HIP_IPC=0 shares VMM memory through POSIX fds. Read when a
// transport is constructed and by the pinned allocator. On UALink devices
// the memory would be shared as fabric memory instead.
class PosixFdMode {
   private:
    ScopedEnv posix_fd_{"MC_USE_HIP_IPC", "0"};
    ScopedEnv no_fabric_{"MC_HIP_FABRIC_DISABLE", "1"};
};

void* allocVmm(size_t size, uint8_t fill) {
    EXPECT_EQ(cudaSetDevice(0), cudaSuccess);
    void* ptr = HipTransport::allocatePinnedLocalMemory(size);
    EXPECT_NE(ptr, nullptr);
    if (ptr) {
        EXPECT_EQ(cudaMemset(ptr, fill, size), cudaSuccess);
        EXPECT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    }
    return ptr;
}

size_t freeDeviceMemory() {
    EXPECT_EQ(cudaSetDevice(0), cudaSuccess);
    size_t free_bytes = 0, total_bytes = 0;
    EXPECT_EQ(hipMemGetInfo(&free_bytes, &total_bytes), hipSuccess);
    return free_bytes;
}

// Allocations large enough that a leak stands out from other activity on
// the device.
constexpr size_t kLeakProbeLen = 1ull << 30;
constexpr size_t kLeakSlack = 256ull << 20;

}  // namespace

// Two engines in one process sharing VMM memory over a POSIX fd: the fd is
// imported and mapped like a peer process's would be.
TEST(HipPosixFdTest, SameProcessCopies) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";
    PosixFdMode mode;

    TransferEngine owner(false), engine(false);
    ASSERT_EQ(owner.init(P2PHANDSHAKE, "127.0.0.1:17829", "127.0.0.1", 17829),
              0);
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17830", "127.0.0.1", 17830),
              0);
    ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);

    void* target = allocVmm(kIpcLen, 0x5A);
    void* local = allocVmm(kIpcLen, 0x3C);
    void* back = allocVmm(kIpcLen, 0);
    ASSERT_TRUE(target && local && back);
    ASSERT_EQ(owner.registerLocalMemory(target, kIpcLen, GPU_PREFIX + "0"), 0);
    for (void* ptr : {local, back}) {
        ASSERT_EQ(engine.registerLocalMemory(ptr, kIpcLen, GPU_PREFIX + "0"),
                  0);
    }
    auto segment = engine.openSegment(owner.getLocalIpAndPort());
    ASSERT_GE(segment, 0);

    EXPECT_EQ(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));
    EXPECT_EQ(copyOnce(engine, TransferRequest::WRITE, local, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(target, 0x3C));

    for (void* ptr : {local, back}) engine.unregisterLocalMemory(ptr);
    owner.unregisterLocalMemory(target);
    for (void* ptr : {target, local, back}) {
        HipTransport::freePinnedLocalMemory(ptr);
    }
}

// The handle kind decides how a buffer is opened, not the opener's mode: an
// engine in IPC mode opens a POSIX fd export.
TEST(HipPosixFdTest, OpenedByIpcModeEngine) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";

    TransferEngine owner(false), engine(false);
    void* target = nullptr;
    {
        PosixFdMode mode;
        ASSERT_EQ(
            owner.init(P2PHANDSHAKE, "127.0.0.1:17833", "127.0.0.1", 17833), 0);
        ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
        target = allocVmm(kIpcLen, 0x5A);
        ASSERT_NE(target, nullptr);
        ASSERT_EQ(owner.registerLocalMemory(target, kIpcLen, GPU_PREFIX + "0"),
                  0);
    }
    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17834", "127.0.0.1", 17834),
              0);
    ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
    void* local = allocOnDevice(kIpcLen, 0);
    void* back = allocOnDevice(kIpcLen, 0);
    ASSERT_EQ(cudaMemset(local, 0x3C, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaMemset(back, 0, kIpcLen), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    for (void* ptr : {local, back}) {
        ASSERT_EQ(engine.registerLocalMemory(ptr, kIpcLen, GPU_PREFIX + "0"),
                  0);
    }
    auto segment = engine.openSegment(owner.getLocalIpAndPort());
    ASSERT_GE(segment, 0);

    EXPECT_EQ(copyOnce(engine, TransferRequest::READ, back, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(back, 0x5A));
    EXPECT_EQ(copyOnce(engine, TransferRequest::WRITE, local, segment, target),
              TransferStatusEnum::COMPLETED);
    EXPECT_TRUE(allBytes(target, 0x3C));

    for (void* ptr : {local, back}) {
        engine.unregisterLocalMemory(ptr);
        (void)cudaFree(ptr);
    }
    owner.unregisterLocalMemory(target);
    HipTransport::freePinnedLocalMemory(target);
}

TEST(HipPosixFdTest, PinnedMemoryIsReleased) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";
    PosixFdMode mode;

    const size_t before = freeDeviceMemory();
    for (int i = 0; i < 4; ++i) {
        void* ptr = allocVmm(kLeakProbeLen, 0);
        ASSERT_NE(ptr, nullptr);
        HipTransport::freePinnedLocalMemory(ptr);
    }
    EXPECT_GE(freeDeviceMemory() + kLeakSlack, before);
}

// Once the importer closes its mapping and the owner frees the buffer, the
// device memory must come back: the import must not hold a reference of its
// own.
TEST(HipPosixFdTest, ImportedBufferIsReleased) {
    if (getenv("MC_HIP_TEST_IPC_TARGET")) GTEST_SKIP();
    int device_count = 0;
    ASSERT_EQ(cudaGetDeviceCount(&device_count), cudaSuccess);
    if (device_count < 1) GTEST_SKIP() << "Needs a GPU.";
    PosixFdMode mode;

    const size_t before = freeDeviceMemory();
    for (int i = 0; i < 2; ++i) {
        TransferEngine owner(false);
        ASSERT_EQ(
            owner.init(P2PHANDSHAKE, "127.0.0.1:17831", "127.0.0.1", 17831), 0);
        ASSERT_NE(owner.installTransport("hip", nullptr), nullptr);
        void* target = allocVmm(kLeakProbeLen, 0x5A);
        void* back = allocVmm(kIpcLen, 0);
        ASSERT_TRUE(target && back);
        ASSERT_EQ(
            owner.registerLocalMemory(target, kLeakProbeLen, GPU_PREFIX + "0"),
            0);
        {
            TransferEngine engine(false);
            ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:17832", "127.0.0.1",
                                  17832),
                      0);
            ASSERT_NE(engine.installTransport("hip", nullptr), nullptr);
            ASSERT_EQ(
                engine.registerLocalMemory(back, kIpcLen, GPU_PREFIX + "0"), 0);
            auto segment = engine.openSegment(owner.getLocalIpAndPort());
            ASSERT_GE(segment, 0);
            EXPECT_EQ(
                copyOnce(engine, TransferRequest::READ, back, segment, target),
                TransferStatusEnum::COMPLETED);
            EXPECT_TRUE(allBytes(back, 0x5A));
            engine.unregisterLocalMemory(back);
        }
        owner.unregisterLocalMemory(target);
        HipTransport::freePinnedLocalMemory(target);
        HipTransport::freePinnedLocalMemory(back);
    }
    EXPECT_GE(freeDeviceMemory() + kLeakSlack, before);
}

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, false);
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
