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

#include <gtest/gtest.h>

#ifdef __linux__
#include <dirent.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/epoll.h>
#include <unistd.h>
#endif

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "tent/common/config.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/transfer_engine.h"
#include "tent/transport/rdma/cq.h"
#include "tent/transport/rdma/endpoint.h"
#include "tent/transport/rdma/endpoint_store.h"
#include "tent/transport/rdma/slice.h"

namespace mooncake {
namespace tent {

class RdmaContextTestPeer {
   public:
    static IbvSymbols& verbs(RdmaContext& context) { return context.verbs_; }
    static void bindCq(RdmaContext& context, std::shared_ptr<RdmaParams> params,
                       ibv_context* native_ctx, RdmaCQ* cq) {
        context.params_ = std::move(params);
        context.native_context_ = native_ctx;
        context.cq_list_.assign(1, cq);
    }
    static void clearCq(RdmaContext& context) {
        context.cq_list_.clear();
        context.native_context_ = nullptr;
    }
    static void bindStore(RdmaContext& context,
                          std::shared_ptr<EndpointStore> store) {
        context.endpoint_store_ = std::move(store);
    }
};

class EndpointStoreTestAccess {
   public:
    static void insertActive(FIFOEndpointStore& store, const std::string& key,
                             std::shared_ptr<RdmaEndPoint> ep) {
        store.endpoint_map_[key] = std::move(ep);
        store.fifo_list_.push_back(key);
        auto it = store.fifo_list_.end();
        store.fifo_map_[key] = --it;
    }
};

class RdmaEndPointTestPeer {
   public:
    static void attachDataQp(RdmaEndPoint& ep, RdmaContext& context, ibv_qp& qp,
                             const std::vector<RdmaSlice*>& queued_slices,
                             int wr_depth = 0, size_t recv_cqes = 0) {
        ep.context_ = &context;
        ep.qp_list_.assign(1, &qp);
        ep.slice_queue_.clear();
        ep.slice_queue_.emplace_back(8);
        ep.queue_lock_list_ = new TicketLock[1]();
        ep.wr_depth_list_ = new RdmaEndPoint::WrDepthBlock[1]();
        ep.wr_depth_list_[0].value.store(wr_depth, std::memory_order_relaxed);
        ep.inflight_slices_.store(wr_depth, std::memory_order_relaxed);
        ep.recv_cqe_counts_.assign(1, recv_cqes);
        for (RdmaSlice* s : queued_slices) {
            if (!s) continue;
            s->qp_index = 0;
            ep.slice_queue_[0].push(s);
        }
        ep.status_.store(RdmaEndPoint::EP_READY, std::memory_order_release);
    }

    static void attachDataQp(RdmaEndPoint& ep, RdmaContext& context, ibv_qp& qp,
                             RdmaSlice* queued_slice) {
        std::vector<RdmaSlice*> slices;
        if (queued_slice) slices.push_back(queued_slice);
        attachDataQp(ep, context, qp, slices);
    }
};

namespace {

#ifdef __linux__
size_t countOpenFds() {
    DIR* dir = ::opendir("/proc/self/fd");
    if (!dir) return 0;
    size_t count = 0;
    while (struct dirent* entry = ::readdir(dir)) {
        if (entry->d_name[0] == '.') continue;
        ++count;
    }
    ::closedir(dir);
    return count;
}

size_t countOpenEventfds() {
    DIR* dir = ::opendir("/proc/self/fd");
    if (!dir) return 0;
    size_t count = 0;
    char link_target[128];
    while (struct dirent* entry = ::readdir(dir)) {
        if (entry->d_name[0] == '.') continue;
        std::string path = std::string("/proc/self/fd/") + entry->d_name;
        ssize_t n =
            ::readlink(path.c_str(), link_target, sizeof(link_target) - 1);
        if (n > 0) {
            link_target[n] = '\0';
            if (std::strcmp(link_target, "anon_inode:[eventfd]") == 0) {
                ++count;
            }
        }
    }
    ::closedir(dir);
    return count;
}

class ScopedEpoll {
   public:
    explicit ScopedEpoll(int target_fd, uint32_t events = EPOLLIN) {
        epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
        EXPECT_GE(epfd_, 0);
        if (epfd_ >= 0) {
            epoll_event ev{};
            ev.events = events;
            ev.data.fd = target_fd;
            EXPECT_EQ(::epoll_ctl(epfd_, EPOLL_CTL_ADD, target_fd, &ev), 0);
        }
    }

    ~ScopedEpoll() {
        if (epfd_ >= 0) ::close(epfd_);
    }

    bool waitReadable(int timeout_ms) const {
        if (epfd_ < 0) return false;
        epoll_event ev{};
        int rc = ::epoll_wait(epfd_, &ev, 1, timeout_ms);
        return rc == 1 && (ev.events & EPOLLIN);
    }

   private:
    int epfd_{-1};
};

bool pollReadable(int fd, int timeout_ms) {
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    int rc = ::poll(&pfd, 1, timeout_ms);
    return rc == 1 && (pfd.revents & POLLIN);
}
#endif

std::shared_ptr<Config> makeLoopbackConfig(bool enable_tcp, bool enable_shm,
                                           bool merge_requests = true) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "P2PHANDSHAKE");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("rpc_server_threads", 2);
    cfg->set("log_level", "error");
    cfg->set("merge_requests", merge_requests);
    cfg->set("transports/tcp/enable", enable_tcp);
    cfg->set("transports/tcp/max_retry_count", 0);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/shm/enable", enable_shm);
    cfg->set("transports/io_uring/enable", false);
    return cfg;
}

class FakeControlledTransport : public Transport {
   public:
    struct FakeTask {
        Request request;
        std::atomic<TransferStatusEnum> status{PENDING};
        std::atomic<size_t> transferred{0};
        SubBatch::TaskCompleteCallback on_complete;
    };

    struct FakeSubBatch : public SubBatch {
        std::vector<std::unique_ptr<FakeTask>> tasks;
        size_t size() const override { return tasks.size(); }
    };

    explicit FakeControlledTransport(
        bool supports_notify,
        TransportType advertised_type = TransportType::TCP)
        : supports_notify_(supports_notify), advertised_type_(advertised_type) {
        caps.dram_to_dram = true;
    }

    bool supportsCompletionNotification() const override {
        return supports_notify_;
    }

    Status allocateSubBatch(SubBatchRef& batch, size_t max_size) override {
        auto* sb = new FakeSubBatch();
        sb->tasks.reserve(max_size);
        batch = sb;
        return Status::OK();
    }

    Status freeSubBatch(SubBatchRef& batch) override {
        delete dynamic_cast<FakeSubBatch*>(batch);
        batch = nullptr;
        return Status::OK();
    }

    Status submitTransferTasks(
        SubBatchRef batch, const std::vector<Request>& request_list) override {
        if (reject_submit_) {
            return Status::InternalError("injected submit failure");
        }
        auto* sb = dynamic_cast<FakeSubBatch*>(batch);
        std::lock_guard<std::mutex> lk(mu_);
        for (const auto& req : request_list) {
            auto task = std::make_unique<FakeTask>();
            task->request = req;
            task->on_complete = sb->on_task_complete;
            FakeTask* raw = task.get();
            sb->tasks.push_back(std::move(task));
            tasks_.push_back(raw);
            if (complete_inline_) {
                raw->transferred.store(req.length, std::memory_order_release);
                raw->status.store(COMPLETED, std::memory_order_release);
                auto cb = std::move(raw->on_complete);
                if (cb) cb(COMPLETED, req.length);
            }
        }
        return Status::OK();
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        auto* sb = dynamic_cast<FakeSubBatch*>(batch);
        if (!sb || task_id < 0 || task_id >= static_cast<int>(sb->tasks.size()))
            return Status::InvalidArgument("invalid task id");
        auto& task = sb->tasks[task_id];
        status.s = task->status.load(std::memory_order_acquire);
        status.transferred_bytes =
            task->transferred.load(std::memory_order_acquire);
        return Status::OK();
    }

    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        desc.transports.push_back(advertised_type_);
        return Status::OK();
    }

    Status removeMemoryBuffer(BufferDesc&) override { return Status::OK(); }

    const char* getName() const override { return "fake_controlled"; }

    void completeTask(size_t index, TransferStatusEnum terminal,
                      size_t bytes = 0) {
        FakeTask* task = nullptr;
        SubBatch::TaskCompleteCallback cb;
        {
            std::lock_guard<std::mutex> lk(mu_);
            task = tasks_.at(index);
            if (terminal == COMPLETED) {
                task->transferred.store(bytes, std::memory_order_release);
            } else {
                task->transferred.store(0, std::memory_order_release);
            }
            cb = std::move(task->on_complete);
            task->status.store(terminal, std::memory_order_release);
        }
        if (cb) cb(terminal, terminal == COMPLETED ? bytes : 0);
    }

    size_t taskCount() const {
        std::lock_guard<std::mutex> lk(mu_);
        return tasks_.size();
    }

    void setRejectSubmit(bool v) { reject_submit_ = v; }
    void setCompleteInline(bool v) { complete_inline_ = v; }

   private:
    bool supports_notify_{true};
    TransportType advertised_type_{TransportType::TCP};
    bool reject_submit_{false};
    bool complete_inline_{false};
    mutable std::mutex mu_;
    std::vector<FakeTask*> tasks_;
};

bool waitForTaskCount(
    const FakeControlledTransport& fake, size_t expected,
    std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (fake.taskCount() < expected) {
        if (std::chrono::steady_clock::now() >= deadline) return false;
        std::this_thread::yield();
    }
    return true;
}

TEST(TentCompletionFdTest, ShmSingleAndMultiTaskReadWriteEpoll) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngine server(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true,
                                             /*merge=*/false));
    TransferEngine client(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true,
                                             /*merge=*/false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());
    ASSERT_GE(client.completionFd(), 0);

    constexpr size_t kChunk = 4096;
    constexpr size_t kTasks = 4;
    constexpr size_t kTotal = kChunk * kTasks;

    void* remote_buf = nullptr;
    void* local_src = nullptr;
    void* local_dst = nullptr;
    ASSERT_TRUE(server.allocateLocalMemory(&remote_buf, kTotal, "cpu:0").ok());
    ASSERT_TRUE(client.allocateLocalMemory(&local_src, kTotal, "cpu:0").ok());
    ASSERT_TRUE(client.allocateLocalMemory(&local_dst, kTotal, "cpu:0").ok());
    ASSERT_TRUE(server.registerLocalMemory(remote_buf, kTotal).ok());
    ASSERT_TRUE(client.registerLocalMemory(local_src, kTotal).ok());
    ASSERT_TRUE(client.registerLocalMemory(local_dst, kTotal).ok());

    for (size_t i = 0; i < kTasks; ++i) {
        std::memset(static_cast<char*>(local_src) + i * kChunk,
                    static_cast<int>('A' + i), kChunk);
    }
    std::memset(remote_buf, 0, kTotal);
    std::memset(local_dst, 0, kTotal);

    SegmentID peer = 0;
    ASSERT_TRUE(client.openSegment(peer, server.getSegmentName()).ok());

    ScopedEpoll ep(client.completionFd());

    // Single-task WRITE over SHM (immediate synchronous completion).
    BatchID write_one = client.allocateBatch(1);
    ASSERT_NE(write_one, 0u);
    ASSERT_TRUE(client.enableBatchCompletionNotification(write_one).ok());
    Request wreq{};
    wreq.opcode = Request::WRITE;
    wreq.source = local_src;
    wreq.target_id = peer;
    wreq.target_offset = reinterpret_cast<uint64_t>(remote_buf);
    wreq.length = kChunk;
    ASSERT_TRUE(client.submitTransfer(write_one, {wreq}).ok());

    ASSERT_TRUE(ep.waitReadable(5000));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(client.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, write_one);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, kChunk);
    EXPECT_FALSE(ep.waitReadable(0));
    EXPECT_EQ(std::memcmp(local_src, remote_buf, kChunk), 0);
    ASSERT_TRUE(client.freeBatch(write_one).ok());

    // Multi-task WRITE + READ over SHM.
    BatchID write_multi = client.allocateBatch(kTasks);
    ASSERT_NE(write_multi, 0u);
    ASSERT_TRUE(client.enableBatchCompletionNotification(write_multi).ok());
    std::vector<Request> write_reqs(kTasks);
    for (size_t i = 0; i < kTasks; ++i) {
        write_reqs[i].opcode = Request::WRITE;
        write_reqs[i].source = static_cast<char*>(local_src) + i * kChunk;
        write_reqs[i].target_id = peer;
        write_reqs[i].target_offset =
            reinterpret_cast<uint64_t>(remote_buf) + i * kChunk;
        write_reqs[i].length = kChunk;
    }
    ASSERT_TRUE(client.submitTransfer(write_multi, write_reqs).ok());
    ASSERT_TRUE(ep.waitReadable(5000));
    ASSERT_TRUE(client.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, write_multi);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, kTotal);
    ASSERT_TRUE(client.freeBatch(write_multi).ok());

    BatchID read_multi = client.allocateBatch(kTasks);
    ASSERT_NE(read_multi, 0u);
    ASSERT_TRUE(client.enableBatchCompletionNotification(read_multi).ok());
    std::vector<Request> read_reqs(kTasks);
    for (size_t i = 0; i < kTasks; ++i) {
        read_reqs[i].opcode = Request::READ;
        read_reqs[i].source = static_cast<char*>(local_dst) + i * kChunk;
        read_reqs[i].target_id = peer;
        read_reqs[i].target_offset =
            reinterpret_cast<uint64_t>(remote_buf) + i * kChunk;
        read_reqs[i].length = kChunk;
    }
    ASSERT_TRUE(client.submitTransfer(read_multi, read_reqs).ok());
    ASSERT_TRUE(ep.waitReadable(5000));
    ASSERT_TRUE(client.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, read_multi);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, kTotal);
    EXPECT_EQ(std::memcmp(local_src, local_dst, kTotal), 0);

    TransferStatus queried{};
    ASSERT_TRUE(client.getTransferStatus(read_multi, queried).ok());
    EXPECT_EQ(queried.s, COMPLETED);
    EXPECT_EQ(queried.transferred_bytes, kTotal);
    ASSERT_TRUE(client.freeBatch(read_multi).ok());

    ASSERT_TRUE(client.closeSegment(peer).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(local_src).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(local_dst).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(remote_buf).ok());
    ASSERT_TRUE(client.freeLocalMemory(local_src).ok());
    ASSERT_TRUE(client.freeLocalMemory(local_dst).ok());
    ASSERT_TRUE(server.freeLocalMemory(remote_buf).ok());
#endif
}

TEST(TentCompletionFdTest, TcpLoopbackReadWriteMergedAndUnmerged) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    for (bool merge_requests : {false, true}) {
        SCOPED_TRACE(::testing::Message()
                     << "merge_requests=" << merge_requests);
        TransferEngine server(
            makeLoopbackConfig(/*tcp=*/true, /*shm=*/false, merge_requests));
        TransferEngine client(
            makeLoopbackConfig(/*tcp=*/true, /*shm=*/false, merge_requests));
        ASSERT_TRUE(server.available());
        ASSERT_TRUE(client.available());
        ASSERT_GE(client.completionFd(), 0);

        constexpr size_t kChunk = 4096;
        constexpr size_t kTasks = 4;
        constexpr size_t kTotal = kChunk * kTasks;

        std::vector<char> src(kTotal);
        std::vector<char> remote(kTotal, 0);
        std::vector<char> dst(kTotal, 0);
        for (size_t i = 0; i < kTotal; ++i) {
            src[i] = static_cast<char>((i * 31 + 17) & 0xff);
        }
        ASSERT_TRUE(
            server.registerLocalMemory(remote.data(), remote.size()).ok());
        ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());
        ASSERT_TRUE(client.registerLocalMemory(dst.data(), dst.size()).ok());

        SegmentID peer = 0;
        ASSERT_TRUE(client.openSegment(peer, server.getSegmentName()).ok());

        ScopedEpoll ep(client.completionFd());

        // Async TCP WRITE batch.
        BatchID wb = client.allocateBatch(kTasks);
        ASSERT_NE(wb, 0u);
        ASSERT_TRUE(client.enableBatchCompletionNotification(wb).ok());
        std::vector<Request> wreqs(kTasks);
        for (size_t i = 0; i < kTasks; ++i) {
            wreqs[i].opcode = Request::WRITE;
            wreqs[i].source = src.data() + i * kChunk;
            wreqs[i].target_id = peer;
            wreqs[i].target_offset =
                reinterpret_cast<uint64_t>(remote.data() + i * kChunk);
            wreqs[i].length = kChunk;
        }
        ASSERT_TRUE(client.submitTransfer(wb, wreqs).ok());
        ASSERT_TRUE(ep.waitReadable(10000));
        std::vector<BatchCompletion> done;
        ASSERT_TRUE(client.drainCompletions(done).ok());
        ASSERT_EQ(done.size(), 1u);
        EXPECT_EQ(done[0].batch_id, wb);
        EXPECT_EQ(done[0].status.s, COMPLETED);
        EXPECT_EQ(done[0].status.transferred_bytes, kTotal);
        EXPECT_FALSE(pollReadable(client.completionFd(), 0));
        EXPECT_EQ(std::memcmp(src.data(), remote.data(), kTotal), 0);
        ASSERT_TRUE(client.freeBatch(wb).ok());

        // Async TCP READ batch.
        BatchID rb = client.allocateBatch(kTasks);
        ASSERT_NE(rb, 0u);
        ASSERT_TRUE(client.enableBatchCompletionNotification(rb).ok());
        std::vector<Request> rreqs(kTasks);
        for (size_t i = 0; i < kTasks; ++i) {
            rreqs[i].opcode = Request::READ;
            rreqs[i].source = dst.data() + i * kChunk;
            rreqs[i].target_id = peer;
            rreqs[i].target_offset =
                reinterpret_cast<uint64_t>(remote.data() + i * kChunk);
            rreqs[i].length = kChunk;
        }
        ASSERT_TRUE(client.submitTransfer(rb, rreqs).ok());
        ASSERT_TRUE(pollReadable(client.completionFd(), 10000));
        ASSERT_TRUE(client.drainCompletions(done).ok());
        ASSERT_EQ(done.size(), 1u);
        EXPECT_EQ(done[0].batch_id, rb);
        EXPECT_EQ(done[0].status.s, COMPLETED);
        EXPECT_EQ(done[0].status.transferred_bytes, kTotal);
        EXPECT_EQ(std::memcmp(src.data(), dst.data(), kTotal), 0);
        ASSERT_TRUE(client.freeBatch(rb).ok());

        ASSERT_TRUE(client.closeSegment(peer).ok());
    }
#endif
}

TEST(TentCompletionFdTest, ConcurrentMultiBatchStressExactOnce) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngine server(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    TransferEngine client(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());
    ASSERT_GE(client.completionFd(), 0);

    constexpr int kSubmitters = 4;
    constexpr int kBatchesPerSubmitter = 16;
    constexpr int kTotalBatches = kSubmitters * kBatchesPerSubmitter;
    constexpr size_t kLen = 4096;

    std::vector<char> src(kTotalBatches * kLen);
    std::vector<char> remote(kTotalBatches * kLen, 0);
    for (int i = 0; i < kTotalBatches; ++i) {
        std::memset(src.data() + i * kLen, static_cast<int>('a' + (i % 26)),
                    kLen);
    }
    ASSERT_TRUE(server.registerLocalMemory(remote.data(), remote.size()).ok());
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());

    SegmentID peer = 0;
    ASSERT_TRUE(client.openSegment(peer, server.getSegmentName()).ok());

    std::mutex expected_mu;
    std::unordered_set<BatchID> expected;
    std::atomic<bool> submit_error{false};
    std::vector<std::thread> submitters;
    submitters.reserve(kSubmitters);
    for (int w = 0; w < kSubmitters; ++w) {
        submitters.emplace_back([&, w] {
            for (int i = 0; i < kBatchesPerSubmitter; ++i) {
                const int idx = w * kBatchesPerSubmitter + i;
                BatchID bid = client.allocateBatch(1);
                if (bid == 0 ||
                    !client.enableBatchCompletionNotification(bid).ok()) {
                    submit_error.store(true, std::memory_order_release);
                    return;
                }
                {
                    std::lock_guard<std::mutex> lk(expected_mu);
                    expected.insert(bid);
                }
                Request req{};
                req.opcode = Request::WRITE;
                req.source = src.data() + idx * kLen;
                req.target_id = peer;
                req.target_offset =
                    reinterpret_cast<uint64_t>(remote.data() + idx * kLen);
                req.length = kLen;
                if (!client.submitTransfer(bid, {req}).ok()) {
                    submit_error.store(true, std::memory_order_release);
                    return;
                }
            }
        });
    }

    ScopedEpoll ep(client.completionFd());
    std::unordered_set<BatchID> seen;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (seen.size() < static_cast<size_t>(kTotalBatches) &&
           std::chrono::steady_clock::now() < deadline) {
        if (!ep.waitReadable(100)) continue;
        std::vector<BatchCompletion> rows;
        ASSERT_TRUE(client.drainCompletions(rows).ok());
        for (const auto& row : rows) {
            EXPECT_TRUE(seen.insert(row.batch_id).second)
                << "duplicate completion for batch " << row.batch_id;
            EXPECT_EQ(row.status.s, COMPLETED);
            EXPECT_EQ(row.status.transferred_bytes, kLen);
        }
    }

    for (auto& t : submitters) t.join();
    ASSERT_FALSE(submit_error.load());
    ASSERT_EQ(expected.size(), static_cast<size_t>(kTotalBatches));
    ASSERT_EQ(seen.size(), static_cast<size_t>(kTotalBatches));
    for (BatchID bid : expected) {
        EXPECT_EQ(seen.count(bid), 1u);
        ASSERT_TRUE(client.freeBatch(bid).ok());
    }
    // No stray completions left behind.
    std::vector<BatchCompletion> tail;
    ASSERT_TRUE(client.drainCompletions(tail).ok());
    EXPECT_TRUE(tail.empty());
    EXPECT_FALSE(ep.waitReadable(0));
    EXPECT_EQ(std::memcmp(src.data(), remote.data(), src.size()), 0);
    ASSERT_TRUE(client.closeSegment(peer).ok());
#endif
}

TEST(TentCompletionFdTest, ValidationAndFailedSubmitPublishNothing) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngineImpl engine(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    ASSERT_TRUE(engine.available());
    ASSERT_GE(engine.completionFd(), 0);

    // Invalid batch handles.
    EXPECT_TRUE(
        engine.enableBatchCompletionNotification(0).IsInvalidArgument());
    EXPECT_TRUE(engine.enableBatchCompletionNotification(UINT64_MAX)
                    .IsInvalidArgument());
    EXPECT_TRUE(engine.enableBatchCompletionNotification(0xdeadbeefULL)
                    .IsInvalidArgument());

    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'X');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 1024;

    // Duplicate opt-in before submit is idempotent (Classic TE parity).
    BatchID b1 = engine.allocateBatch(2);
    ASSERT_NE(b1, 0u);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(b1).ok());
    EXPECT_TRUE(engine.enableBatchCompletionNotification(b1).ok());

    // submitTransfer with Notification rejected and publishes nothing.
    Notification notifi{"peer", "msg"};
    EXPECT_TRUE(engine.submitTransfer(b1, {req}, notifi).IsInvalidArgument());
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));

    // Empty submit rejected, publishes nothing, and does not consume the slot.
    EXPECT_TRUE(engine.submitTransfer(b1, {}).IsInvalidArgument());
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));

    // Capacity exceeded rejected and publishes nothing.
    EXPECT_TRUE(engine.submitTransfer(b1, {req, req, req}).IsTooManyRequests());
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));

    // Real submit succeeds; post-submit opt-in and second submit rejected.
    ASSERT_TRUE(engine.submitTransfer(b1, {req}).ok());
    EXPECT_TRUE(
        engine.enableBatchCompletionNotification(b1).IsInvalidArgument());
    EXPECT_TRUE(engine.submitTransfer(b1, {req}).IsInvalidArgument());

    fake->completeTask(0, COMPLETED, req.length);
    ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, b1);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, req.length);
    ASSERT_TRUE(engine.freeBatch(b1).ok());

    // Freed batch handle rejected.
    EXPECT_TRUE(
        engine.enableBatchCompletionNotification(b1).IsInvalidArgument());

    // Non-opted-in batch does not wake eventfd.
    BatchID legacy = engine.allocateBatch(1);
    ASSERT_TRUE(engine.submitTransfer(legacy, {req}).ok());
    EXPECT_TRUE(
        engine.enableBatchCompletionNotification(legacy).IsInvalidArgument());
    fake->completeTask(1, COMPLETED, req.length);
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
    ASSERT_TRUE(engine.freeBatch(legacy).ok());

    // Poll-only transport rejected with CompletionNotificationUnsupported.
    auto poll_only =
        std::make_shared<FakeControlledTransport>(/*supports=*/false);
    engine.swapTransportForTest(TransportType::TCP, poll_only);
    BatchID unsupported = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(unsupported).ok());
    EXPECT_TRUE(engine.submitTransfer(unsupported, {req})
                    .IsCompletionNotificationUnsupported());
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
    ASSERT_TRUE(engine.freeBatch(unsupported).ok());
#endif
}

TEST(TentCompletionFdTest, FreeBatchDropsQueuedAndRacesCleanly) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngineImpl engine(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'Z');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 512;

    // Case 1: complete -> freeBatch BEFORE drain -> drain drops queued row.
    BatchID queued = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(queued).ok());
    ASSERT_TRUE(engine.submitTransfer(queued, {req}).ok());
    fake->completeTask(0, COMPLETED, req.length);
    ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
    ASSERT_TRUE(engine.freeBatch(queued).ok());
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());

    // Case 2: concurrent race between freeBatch() and async completion.
    constexpr int kIters = 100;
    for (int i = 0; i < kIters; ++i) {
        BatchID bid = engine.allocateBatch(1);
        ASSERT_TRUE(engine.enableBatchCompletionNotification(bid).ok());
        ASSERT_TRUE(engine.submitTransfer(bid, {req}).ok());
        const size_t task_idx = fake->taskCount() - 1;

        std::atomic<bool> go{false};
        std::thread completer([&] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            fake->completeTask(task_idx, COMPLETED, req.length);
        });
        std::thread freer([&] {
            while (!go.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            Status free_status = engine.freeBatch(bid);
            EXPECT_TRUE(free_status.ok() ||
                        free_status.IsBatchCleanupDeferred());
        });
        go.store(true, std::memory_order_release);
        completer.join();
        freer.join();

        ASSERT_TRUE(engine.drainCompletions(done).ok());
        for (const auto& item : done) {
            EXPECT_NE(item.batch_id, bid);
        }
    }
#endif
}

TEST(TentCompletionFdTest, FailedTransferAndTerminalStatusesPublishFailed) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngineImpl engine(
        makeLoopbackConfig(/*tcp=*/true, /*shm=*/false, /*merge=*/false));
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(8192, 'F');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request r0{};
    r0.opcode = Request::WRITE;
    r0.source = buf.data();
    r0.target_id = LOCAL_SEGMENT_ID;
    r0.target_offset = reinterpret_cast<uint64_t>(buf.data());
    r0.length = 4096;
    Request r1 = r0;
    r1.source = buf.data() + 4096;
    r1.target_offset = reinterpret_cast<uint64_t>(buf.data() + 4096);

    // Mixed batch: task 0 succeeds (4096B), task 1 fails (0B).
    // Wake happens ONLY after both tasks settle.
    BatchID mixed = engine.allocateBatch(2);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(mixed).ok());
    ASSERT_TRUE(engine.submitTransfer(mixed, {r0, r1}).ok());
    fake->completeTask(0, COMPLETED, 4096);
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    fake->completeTask(1, FAILED, 0);
    ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, mixed);
    EXPECT_EQ(done[0].status.s, FAILED);
    EXPECT_EQ(done[0].status.transferred_bytes, 4096u);
    ASSERT_TRUE(engine.freeBatch(mixed).ok());

    // TIMEOUT and CANCELED map to FAILED with 0 bytes.
    for (TransferStatusEnum term : {TIMEOUT, CANCELED}) {
        BatchID b = engine.allocateBatch(1);
        ASSERT_TRUE(engine.enableBatchCompletionNotification(b).ok());
        ASSERT_TRUE(engine.submitTransfer(b, {r0}).ok());
        fake->completeTask(fake->taskCount() - 1, term, 0);
        ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
        ASSERT_TRUE(engine.drainCompletions(done).ok());
        ASSERT_EQ(done.size(), 1u);
        EXPECT_EQ(done[0].batch_id, b);
        EXPECT_EQ(done[0].status.s, FAILED);
        EXPECT_EQ(done[0].status.transferred_bytes, 0u);
        ASSERT_TRUE(engine.freeBatch(b).ok());
    }

    // Synchronous submitTransferTasks rejection (with no fallback) settles task
    // as FAILED and wakes eventfd once after submit returns OK.
    fake->setRejectSubmit(true);
    BatchID rej = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(rej).ok());
    ASSERT_TRUE(engine.submitTransfer(rej, {r0}).ok());
    ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, rej);
    EXPECT_EQ(done[0].status.s, FAILED);
    EXPECT_EQ(done[0].status.transferred_bytes, 0u);
    ASSERT_TRUE(engine.freeBatch(rej).ok());

    // Inline synchronous completion publishes cleanly on submit return.
    fake->setRejectSubmit(false);
    fake->setCompleteInline(true);
    BatchID sync_ok = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(sync_ok).ok());
    ASSERT_TRUE(engine.submitTransfer(sync_ok, {r0}).ok());
    ASSERT_TRUE(pollReadable(engine.completionFd(), 2000));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, sync_ok);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, 4096u);
    ASSERT_TRUE(engine.freeBatch(sync_ok).ok());
#endif
}

TEST(TentCompletionFdTest, TcpRealFailedTransferWakesWithFailedRow) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngine server(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    TransferEngine client(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    std::vector<char> src(4096, 'R');
    std::vector<char> remote(4096, 0);
    ASSERT_TRUE(client.registerLocalMemory(src.data(), src.size()).ok());
    ASSERT_TRUE(server.registerLocalMemory(remote.data(), remote.size()).ok());

    SegmentID peer = 0;
    ASSERT_TRUE(client.openSegment(peer, server.getSegmentName()).ok());
    // Unregister remote memory after client opened the segment so the TCP
    // transfer fails asynchronously on the remote server.
    ASSERT_TRUE(server.unregisterLocalMemory(remote.data()).ok());

    BatchID b = client.allocateBatch(1);
    ASSERT_TRUE(client.enableBatchCompletionNotification(b).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = src.data();
    req.target_id = peer;
    req.target_offset = reinterpret_cast<uint64_t>(remote.data());
    req.length = src.size();
    ASSERT_TRUE(client.submitTransfer(b, {req}).ok());

    ASSERT_TRUE(pollReadable(client.completionFd(), 10000));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(client.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, b);
    EXPECT_EQ(done[0].status.s, FAILED);
    EXPECT_EQ(done[0].status.transferred_bytes, 0u);
    ASSERT_TRUE(client.freeBatch(b).ok());
    ASSERT_TRUE(client.closeSegment(peer).ok());
#endif
}

TEST(TentCompletionFdTest, EngineDestructionWakesDupAndLeaksZeroFds) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    const size_t baseline_eventfds = countOpenEventfds();

    // Failed engine construction must not leak an eventfd.
    {
        auto bad_cfg = makeLoopbackConfig(/*tcp=*/true, /*shm=*/false);
        bad_cfg->set("rpc_server_port", 999999);
        TransferEngine broken(bad_cfg);
        EXPECT_FALSE(broken.available());
        EXPECT_EQ(broken.completionFd(), -1);
        std::vector<BatchCompletion> done;
        EXPECT_TRUE(broken.drainCompletions(done)
                        .IsCompletionNotificationUnsupported());
    }
    EXPECT_EQ(countOpenEventfds(), baseline_eventfds);

    // Normal engine destruction wakes a thread blocked on dup(completionFd())
    // and closes the original eventfd cleanly.
    int duped = -1;
    int saved_fd = -1;
    std::promise<void> waiter_entered;
    auto entered_future = waiter_entered.get_future();
    std::atomic<int> poll_rc{-1};
    std::thread waiter;
    {
        TransferEngine engine(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true));
        ASSERT_TRUE(engine.available());
        saved_fd = engine.completionFd();
        ASSERT_GE(saved_fd, 0);
        EXPECT_GE(countOpenEventfds(), baseline_eventfds + 1);
        duped = ::dup(saved_fd);
        ASSERT_GE(duped, 0);
        waiter = std::thread([&] {
            pollfd pfd{};
            pfd.fd = duped;
            pfd.events = POLLIN;
            waiter_entered.set_value();
            poll_rc.store(::poll(&pfd, 1, 5000), std::memory_order_release);
        });
        entered_future.wait();
    }
    waiter.join();
    EXPECT_EQ(poll_rc.load(std::memory_order_acquire), 1);
    EXPECT_EQ(::fcntl(saved_fd, F_GETFD), -1);
    EXPECT_EQ(errno, EBADF);
    uint64_t val = 0;
    ASSERT_EQ(::read(duped, &val, sizeof(val)),
              static_cast<ssize_t>(sizeof(val)));
    EXPECT_GE(val, 1u);
    ::close(duped);

    EXPECT_EQ(countOpenEventfds(), baseline_eventfds);

    // Repeated create/destroy cycles leave total /proc/self/fd count unchanged.
    const size_t steady_fds = countOpenFds();
    ASSERT_GT(steady_fds, 0u);
    for (int i = 0; i < 4; ++i) {
        TransferEngine probe(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true));
        ASSERT_TRUE(probe.available());
        ASSERT_GE(probe.completionFd(), 0);
    }
    EXPECT_EQ(countOpenFds(), steady_fds);
    EXPECT_EQ(countOpenEventfds(), baseline_eventfds);
#endif
}

TEST(TentCompletionFdTest, RdmaUpdateSliceStatusFiresCallbackOnce) {
    // Success multi-slice task.
    {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 2;
        task->status_word = PENDING;
        task->transferred_bytes = 0;
        task->success_slices.store(0, std::memory_order_relaxed);
        task->resolved_slices.store(0, std::memory_order_relaxed);
        task->first_error = PENDING;
        task->ref();  // owner ref
        task->ref();  // slice 0
        task->ref();  // slice 1

        int calls = 0;
        TransferStatusEnum got_status = PENDING;
        size_t got_bytes = 0;
        task->on_task_complete = [&](TransferStatusEnum st, size_t bytes) {
            ++calls;
            got_status = st;
            got_bytes = bytes;
        };

        RdmaSlice s0{}, s1{};
        s0.task = task;
        s0.length = 1000;
        s0.word = PENDING;
        s1.task = task;
        s1.length = 2000;
        s1.word = PENDING;

        updateSliceStatus(&s0, COMPLETED);
        EXPECT_EQ(calls, 0);
        updateSliceStatus(&s1, COMPLETED);
        EXPECT_EQ(calls, 1);
        EXPECT_EQ(got_status, COMPLETED);
        EXPECT_EQ(got_bytes, 3000u);
        task->deref();
    }

    // Partially failed multi-slice task reports FAILED with 0 bytes once.
    {
        auto* task = RdmaTaskStorage::Get().allocate();
        task->num_slices = 2;
        task->status_word = PENDING;
        task->transferred_bytes = 0;
        task->success_slices.store(0, std::memory_order_relaxed);
        task->resolved_slices.store(0, std::memory_order_relaxed);
        task->first_error = PENDING;
        task->ref();  // owner ref
        task->ref();  // slice 0
        task->ref();  // slice 1

        int calls = 0;
        TransferStatusEnum got_status = PENDING;
        size_t got_bytes = 999;
        task->on_task_complete = [&](TransferStatusEnum st, size_t bytes) {
            ++calls;
            got_status = st;
            got_bytes = bytes;
        };

        RdmaSlice s0{}, s1{};
        s0.task = task;
        s0.length = 1000;
        s0.word = PENDING;
        s1.task = task;
        s1.length = 2000;
        s1.word = PENDING;

        updateSliceStatus(&s0, FAILED);
        EXPECT_EQ(calls, 0);
        updateSliceStatus(&s1, COMPLETED);
        EXPECT_EQ(calls, 1);
        EXPECT_EQ(got_status, FAILED);
        EXPECT_EQ(got_bytes, 0u);
        task->deref();
    }
}

TEST(TentCompletionFdTest, EpollEdgeTriggeredMultiWave) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngineImpl engine(makeLoopbackConfig(/*tcp=*/true, /*shm=*/false));
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'E');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 256;

    ScopedEpoll ep(engine.completionFd(), EPOLLIN | EPOLLET);

    // Wave 1: 2 batches complete before a single edge-triggered wait + drain.
    BatchID w1_a = engine.allocateBatch(1);
    BatchID w1_b = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(w1_a).ok());
    ASSERT_TRUE(engine.enableBatchCompletionNotification(w1_b).ok());
    ASSERT_TRUE(engine.submitTransfer(w1_a, {req}).ok());
    ASSERT_TRUE(engine.submitTransfer(w1_b, {req}).ok());
    fake->completeTask(0, COMPLETED, req.length);
    fake->completeTask(1, COMPLETED, req.length);
    ASSERT_TRUE(ep.waitReadable(2000));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 2u);
    EXPECT_FALSE(ep.waitReadable(0));
    ASSERT_TRUE(engine.freeBatch(w1_a).ok());
    ASSERT_TRUE(engine.freeBatch(w1_b).ok());

    // Wave 2: 1st completes -> edge fires; 2nd & 3rd complete before drain.
    BatchID w2_a = engine.allocateBatch(1);
    BatchID w2_b = engine.allocateBatch(1);
    BatchID w2_c = engine.allocateBatch(1);
    for (BatchID b : {w2_a, w2_b, w2_c}) {
        ASSERT_TRUE(engine.enableBatchCompletionNotification(b).ok());
        ASSERT_TRUE(engine.submitTransfer(b, {req}).ok());
    }
    fake->completeTask(2, COMPLETED, req.length);
    ASSERT_TRUE(ep.waitReadable(2000));
    fake->completeTask(3, COMPLETED, req.length);
    fake->completeTask(4, FAILED, 0);
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 3u);
    EXPECT_FALSE(ep.waitReadable(0));
    for (BatchID b : {w2_a, w2_b, w2_c}) ASSERT_TRUE(engine.freeBatch(b).ok());

    // Wave 3: fresh edge wakes EPOLLET waiter again after full drain.
    BatchID w3 = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(w3).ok());
    ASSERT_TRUE(engine.submitTransfer(w3, {req}).ok());
    fake->completeTask(5, COMPLETED, req.length);
    ASSERT_TRUE(ep.waitReadable(2000));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, w3);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    ASSERT_TRUE(engine.freeBatch(w3).ok());
#endif
}

TEST(TentCompletionFdTest, MixedTransportBatchAtomicRejection) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngineImpl engine(
        makeLoopbackConfig(/*tcp=*/true, /*shm=*/true, /*merge=*/false));
    ASSERT_TRUE(engine.available());
    auto push_shm = std::make_shared<FakeControlledTransport>(
        /*supports=*/true, TransportType::SHM);
    auto poll_tcp = std::make_shared<FakeControlledTransport>(
        /*supports=*/false, TransportType::TCP);
    engine.swapTransportForTest(TransportType::SHM, push_shm);
    engine.swapTransportForTest(TransportType::TCP, poll_tcp);

    std::vector<char> buf(4096, 'M');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());

    Request req_shm{};
    req_shm.opcode = Request::WRITE;
    req_shm.source = buf.data();
    req_shm.target_id = LOCAL_SEGMENT_ID;
    req_shm.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req_shm.length = 512;
    req_shm.transport_hint = TransportType::SHM;

    Request req_tcp = req_shm;
    req_tcp.source = buf.data() + 1024;
    req_tcp.target_offset = reinterpret_cast<uint64_t>(buf.data() + 1024);
    req_tcp.transport_hint = TransportType::TCP;

    BatchID mixed = engine.allocateBatch(2);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(mixed).ok());
    EXPECT_TRUE(engine.submitTransfer(mixed, {req_shm, req_tcp})
                    .IsCompletionNotificationUnsupported());
    // Atomic rejection: zero tasks executed on either transport, zero records.
    EXPECT_EQ(push_shm->taskCount(), 0u);
    EXPECT_EQ(poll_tcp->taskCount(), 0u);
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
    ASSERT_TRUE(engine.freeBatch(mixed).ok());
#endif
}

TEST(TentCompletionFdTest,
     ProgressWorkerAndRuntimeQueueNoPollFailoverOrResurrection) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    for (bool enable_runtime_queue : {false, true}) {
        SCOPED_TRACE(enable_runtime_queue ? "runtime_queue=true"
                                          : "runtime_queue=false");
        auto cfg =
            makeLoopbackConfig(/*tcp=*/true, /*shm=*/true, /*merge=*/false);
        cfg->set("enable_progress_worker", true);
        cfg->set("enable_runtime_queue", enable_runtime_queue);
        cfg->set("enable_auto_failover_on_poll", true);
        cfg->set("max_failover_attempts", 3);

        TransferEngineImpl engine(cfg);
        ASSERT_TRUE(engine.available());
        auto primary = std::make_shared<FakeControlledTransport>(
            /*supports=*/true, TransportType::SHM);
        auto fallback = std::make_shared<FakeControlledTransport>(
            /*supports=*/true, TransportType::TCP);
        engine.swapTransportForTest(TransportType::SHM, primary);
        engine.swapTransportForTest(TransportType::TCP, fallback);

        std::vector<char> buf(4096, 'P');
        ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
        Request req{};
        req.opcode = Request::WRITE;
        req.source = buf.data();
        req.target_id = LOCAL_SEGMENT_ID;
        req.target_offset = reinterpret_cast<uint64_t>(buf.data());
        req.length = 1024;

        BatchID bid = engine.allocateBatch(1);
        ASSERT_TRUE(engine.enableBatchCompletionNotification(bid).ok());
        ASSERT_TRUE(engine.submitTransfer(bid, {req}).ok());

        // Wait until the primary task has been dispatched (immediately in
        // direct mode, or via refillDispatchWindow in queue mode).
        ASSERT_TRUE(waitForTaskCount(*primary, 1));
        ASSERT_GT(primary->taskCount(), 0u);
        primary->completeTask(0, FAILED, 0);

        ASSERT_TRUE(pollReadable(engine.completionFd(), 5000));
        std::vector<BatchCompletion> done;
        ASSERT_TRUE(engine.drainCompletions(done).ok());
        ASSERT_EQ(done.size(), 1u);
        EXPECT_EQ(done[0].batch_id, bid);
        EXPECT_EQ(done[0].status.s, FAILED);
        EXPECT_EQ(done[0].status.transferred_bytes, 0u);

        // Poll via both getTransferStatus() and progressBatch(): poll-time
        // failover must stay disabled so no fallback task is ever created and
        // the batch cannot resurrect or publish a second record.
        TransferStatus st{};
        ASSERT_TRUE(engine.getTransferStatus(bid, st).ok());
        EXPECT_EQ(st.s, FAILED);
        ASSERT_TRUE(engine.progressBatch(bid, st).ok());
        EXPECT_EQ(st.s, FAILED);
        EXPECT_EQ(fallback->taskCount(), 0u);
        EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
        ASSERT_TRUE(engine.drainCompletions(done).ok());
        EXPECT_TRUE(done.empty());

        ASSERT_TRUE(engine.freeBatch(bid).ok());
    }
#endif
}

TEST(TentCompletionFdTest, RuntimeQueueRejectedSubmitDisarmsLatchCleanly) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    auto cfg = makeLoopbackConfig(/*tcp=*/true, /*shm=*/false, /*merge=*/false);
    cfg->set("enable_runtime_queue", true);
    cfg->set("runtime_queue/max_dispatch_owners", 1);
    cfg->set("runtime_queue/max_dispatch_bytes", 1024);
    cfg->set("runtime_queue/max_queued_owners", 1);
    cfg->set("runtime_queue/max_queued_bytes", 1024);

    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'Q');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request small_req{};
    small_req.opcode = Request::WRITE;
    small_req.source = buf.data();
    small_req.target_id = LOCAL_SEGMENT_ID;
    small_req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    small_req.length = 512;

    Request oversized_req = small_req;
    oversized_req.length = 2048;  // Exceeds max_queued_bytes = 1024.

    BatchID rejected = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(rejected).ok());
    Status st = engine.submitTransfer(rejected, {oversized_req});
    EXPECT_FALSE(st.ok());
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
    ASSERT_TRUE(engine.freeBatch(rejected).ok());

    // Subsequent valid batch still works cleanly.
    BatchID ok_batch = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(ok_batch).ok());
    ASSERT_TRUE(engine.submitTransfer(ok_batch, {small_req}).ok());
    ASSERT_TRUE(waitForTaskCount(*fake, 1));
    ASSERT_GT(fake->taskCount(), 0u);
    fake->completeTask(0, COMPLETED, small_req.length);
    ASSERT_TRUE(pollReadable(engine.completionFd(), 5000));
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, ok_batch);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, small_req.length);
    ASSERT_TRUE(engine.freeBatch(ok_batch).ok());
#endif
}

TEST(TentCompletionFdTest, DrainClearsOutputAndHandlesZeroByteTransfer) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    TransferEngine server(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true));
    TransferEngine client(makeLoopbackConfig(/*tcp=*/false, /*shm=*/true));
    ASSERT_TRUE(server.available());
    ASSERT_TRUE(client.available());

    constexpr size_t kBufSize = 4096;
    void* src = nullptr;
    void* dst = nullptr;
    ASSERT_TRUE(client.allocateLocalMemory(&src, kBufSize, "cpu:0").ok());
    ASSERT_TRUE(server.allocateLocalMemory(&dst, kBufSize, "cpu:0").ok());
    ASSERT_TRUE(client.registerLocalMemory(src, kBufSize).ok());
    ASSERT_TRUE(server.registerLocalMemory(dst, kBufSize).ok());
    std::memset(src, '0', kBufSize);
    std::memset(dst, '1', kBufSize);

    SegmentID peer = 0;
    ASSERT_TRUE(client.openSegment(peer, server.getSegmentName()).ok());

    // Pre-existing elements in `out` must be cleared on drainCompletions().
    std::vector<BatchCompletion> done;
    done.push_back(BatchCompletion{0x1234ULL, {FAILED, 999}});
    ASSERT_TRUE(client.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());

    // 0-byte transfer wakes eventfd and reports COMPLETED with 0 bytes.
    BatchID zero_b = client.allocateBatch(1);
    ASSERT_TRUE(client.enableBatchCompletionNotification(zero_b).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = src;
    req.target_id = peer;
    req.target_offset = reinterpret_cast<uint64_t>(dst);
    req.length = 0;
    ASSERT_TRUE(client.submitTransfer(zero_b, {req}).ok());
    ASSERT_TRUE(pollReadable(client.completionFd(), 10000));

    done.push_back(BatchCompletion{0x5678ULL, {FAILED, 123}});
    ASSERT_TRUE(client.drainCompletions(done).ok());
    ASSERT_EQ(done.size(), 1u);
    EXPECT_EQ(done[0].batch_id, zero_b);
    EXPECT_EQ(done[0].status.s, COMPLETED);
    EXPECT_EQ(done[0].status.transferred_bytes, 0u);
    ASSERT_TRUE(client.freeBatch(zero_b).ok());
    ASSERT_TRUE(client.closeSegment(peer).ok());
    ASSERT_TRUE(client.unregisterLocalMemory(src).ok());
    ASSERT_TRUE(server.unregisterLocalMemory(dst).ok());
    ASSERT_TRUE(client.freeLocalMemory(src).ok());
    ASSERT_TRUE(server.freeLocalMemory(dst).ok());
#endif
}

TEST(TentCompletionFdTest, FreeBatchInFlightReturnsDeferredAndSweeps) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    auto cfg = makeLoopbackConfig(/*tcp=*/true, /*shm=*/false);
    cfg->set("enable_progress_worker", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'D');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 512;

    BatchID inflight = engine.allocateBatch(1);
    ASSERT_TRUE(engine.enableBatchCompletionNotification(inflight).ok());
    ASSERT_TRUE(engine.submitTransfer(inflight, {req}).ok());

    // Freeing an in-flight opted-in batch must report BatchCleanupDeferred.
    EXPECT_TRUE(engine.freeBatch(inflight).IsBatchCleanupDeferred());

    // Once the task completes, the suppressed record is never queued and
    // opportunistic sweeping reclaims the deferred batch even with
    // enable_progress_worker=false.
    fake->completeTask(0, COMPLETED, req.length);
    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());

    BatchID next = engine.allocateBatch(1);
    ASSERT_NE(next, 0u);
    ASSERT_TRUE(engine.freeBatch(next).ok());
    EXPECT_EQ(engine.aliveBatchCountForTest(), 0u);
#endif
}

TEST(TentCompletionFdTest, RdmaDeferredNotificationFiresOnlyAfterFence) {
    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 1;
    task->status_word = PENDING;
    task->transferred_bytes = 0;
    task->success_slices.store(0, std::memory_order_relaxed);
    task->resolved_slices.store(0, std::memory_order_relaxed);
    task->first_error = PENDING;
    task->ref();  // owner ref
    task->ref();  // slice ref

    std::vector<std::string> events;
    task->on_task_complete = [&](TransferStatusEnum st, size_t bytes) {
        EXPECT_EQ(st, TIMEOUT);
        EXPECT_EQ(bytes, 0u);
        events.push_back("callback");
    };

    RdmaSlice slice{};
    slice.task = task;
    slice.length = 4096;
    slice.word = PENDING;

    std::vector<DeferredTaskNotification> deferred;
    updateSliceStatus(&slice, TIMEOUT, &deferred);
    // Callback must NOT have fired before the DMA fence completes.
    EXPECT_TRUE(events.empty());
    ASSERT_EQ(deferred.size(), 1u);

    events.push_back("qp_err_fence");
    for (auto& n : deferred) n.invoke();

    ASSERT_EQ(events.size(), 2u);
    EXPECT_EQ(events[0], "qp_err_fence");
    EXPECT_EQ(events[1], "callback");
    task->deref();
}

TEST(TentCompletionFdTest, RdmaTwoSliceSiblingRaceDoesNotPublishBeforeFence) {
    struct FenceSync {
        std::mutex mu;
        std::vector<std::string> events;
        std::promise<void> entered_modify;
        std::promise<void> release_modify;
        std::shared_future<void> release_future;
        FenceSync() : release_future(release_modify.get_future().share()) {}
    };
    static FenceSync* g_sync = nullptr;
    FenceSync sync;
    g_sync = &sync;

    RdmaTransport transport;
    auto context = std::make_unique<RdmaContext>(transport);
    auto& verbs = RdmaContextTestPeer::verbs(*context);
    verbs.ibv_modify_qp = [](ibv_qp*, ibv_qp_attr* attr, int) {
        if (attr && attr->qp_state == IBV_QPS_ERR && g_sync) {
            {
                std::lock_guard<std::mutex> lk(g_sync->mu);
                g_sync->events.push_back("qp_err_enter");
            }
            g_sync->entered_modify.set_value();
            g_sync->release_future.wait();
            {
                std::lock_guard<std::mutex> lk(g_sync->mu);
                g_sync->events.push_back("qp_err_done");
            }
        }
        return 0;
    };
    verbs.ibv_destroy_qp = [](ibv_qp*) { return 0; };

    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 2;
    task->status_word = PENDING;
    task->transferred_bytes = 0;
    task->success_slices.store(0, std::memory_order_relaxed);
    task->resolved_slices.store(0, std::memory_order_relaxed);
    task->first_error = PENDING;
    task->ref();  // owner
    task->ref();  // slice 0
    task->ref();  // slice 1

    std::atomic<int> callback_calls{0};
    TransferStatusEnum got_status = PENDING;
    size_t got_bytes = 999;
    task->on_task_complete = [&](TransferStatusEnum st, size_t bytes) {
        got_status = st;
        got_bytes = bytes;
        callback_calls.fetch_add(1, std::memory_order_acq_rel);
        std::lock_guard<std::mutex> lk(sync.mu);
        sync.events.push_back("callback");
    };

    RdmaSlice slice0{}, slice1{};
    slice0.task = task;
    slice0.length = 4096;
    slice0.word = PENDING;
    slice1.task = task;
    slice1.length = 4096;
    slice1.word = PENDING;

    ibv_qp qp{};
    auto ep = std::make_shared<RdmaEndPoint>();
    RdmaEndPointTestPeer::attachDataQp(*ep, *context, qp, &slice0);

    // Worker A runs the timeout fence-before-resolve protocol on slice 0.
    std::thread worker_a([&] {
        ASSERT_TRUE(ep->containsInflightSlice(&slice0));
        ASSERT_TRUE(ep->beginDestroy());
        std::vector<DeferredTaskNotification> deferred;
        ASSERT_EQ(ep->markPrefix(&slice0, TIMEOUT, {}, &deferred), 1u);
        for (auto& n : deferred) n.invoke();
    });

    // Wait until Worker A is mid-fence (QP 0 not yet confirmed in ERR).
    ASSERT_EQ(
        sync.entered_modify.get_future().wait_for(std::chrono::seconds(5)),
        std::future_status::ready);

    // Sibling Worker B completes slice 1 while slice 0's QP is still unfenced.
    // Because Worker A has not mutated slice0 or resolved_slices yet, task
    // completion MUST NOT publish yet.
    updateSliceStatus(&slice1, COMPLETED);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 1);
    EXPECT_EQ(callback_calls.load(std::memory_order_acquire), 0);
    {
        std::lock_guard<std::mutex> lk(sync.mu);
        sync.events.push_back("slice1_completed_before_fence");
    }

    // Allow QP 0's IBV_QPS_ERR fence to finish; Worker A then resolves slice 0
    // and fires the callback strictly after qp_err_done.
    sync.release_modify.set_value();
    worker_a.join();

    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 2);
    EXPECT_EQ(callback_calls.load(std::memory_order_acquire), 1);
    EXPECT_EQ(got_status, TIMEOUT);
    EXPECT_EQ(got_bytes, 0u);
    {
        std::lock_guard<std::mutex> lk(sync.mu);
        ASSERT_EQ(sync.events.size(), 4u);
        EXPECT_EQ(sync.events[0], "qp_err_enter");
        EXPECT_EQ(sync.events[1], "slice1_completed_before_fence");
        EXPECT_EQ(sync.events[2], "qp_err_done");
        EXPECT_EQ(sync.events[3], "callback");
    }

    ASSERT_EQ(ep->deconstruct(), 0);
    task->deref();
    g_sync = nullptr;
}

TEST(TentCompletionFdTest, RdmaFailedFenceSuppressesResolutionAndCallback) {
    static std::atomic<bool> fail_modify{true};
    static std::atomic<bool> fail_destroy{true};
    fail_modify.store(true, std::memory_order_release);
    fail_destroy.store(true, std::memory_order_release);

    RdmaTransport transport;
    auto context = std::make_unique<RdmaContext>(transport);
    auto& verbs = RdmaContextTestPeer::verbs(*context);
    verbs.ibv_modify_qp = [](ibv_qp*, ibv_qp_attr*, int) {
        if (fail_modify.load(std::memory_order_acquire)) {
            errno = EIO;
            return EIO;
        }
        return 0;
    };
    verbs.ibv_destroy_qp = [](ibv_qp*) {
        if (fail_destroy.load(std::memory_order_acquire)) {
            errno = EIO;
            return EIO;
        }
        return 0;
    };

    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 2;
    task->status_word = PENDING;
    task->transferred_bytes = 0;
    task->success_slices.store(0, std::memory_order_relaxed);
    task->resolved_slices.store(0, std::memory_order_relaxed);
    task->first_error = PENDING;
    task->ref();  // owner
    task->ref();  // slice 0
    task->ref();  // slice 1

    int callback_calls = 0;
    TransferStatusEnum got_status = PENDING;
    size_t got_bytes = 999;
    task->on_task_complete = [&](TransferStatusEnum st, size_t bytes) {
        ++callback_calls;
        got_status = st;
        got_bytes = bytes;
    };

    RdmaSlice slice0{}, slice1{};
    slice0.task = task;
    slice0.length = 4096;
    slice0.word = PENDING;
    slice1.task = task;
    slice1.length = 4096;
    slice1.word = PENDING;

    ibv_qp qp{};
    auto ep = std::make_shared<RdmaEndPoint>();
    RdmaEndPointTestPeer::attachDataQp(*ep, *context, qp, &slice0);

    // 1. Failing ibv_modify_qp(ERR) must NOT confirm fence and must NOT resolve
    // slice 0.
    EXPECT_TRUE(ep->containsInflightSlice(&slice0));
    EXPECT_FALSE(ep->beginDestroy());
    EXPECT_NE(ep->resetConnection("failed fence"), 0);
    EXPECT_EQ(slice0.word, PENDING);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 0);
    EXPECT_EQ(callback_calls, 0);

    // 2. Even if deconstruct()/finishDestroy() also fail ibv_destroy_qp, slice
    // 0 stays unresolved and no completion callback fires.
    EXPECT_NE(ep->deconstruct(), 0);
    EXPECT_FALSE(ep->finishDestroy());
    EXPECT_EQ(slice0.word, PENDING);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 0);
    EXPECT_EQ(callback_calls, 0);

    // 3. Sibling slice 1 completing while slice 0's QP is unfenced still must
    // NOT fire completion.
    updateSliceStatus(&slice1, COMPLETED);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 1);
    EXPECT_EQ(callback_calls, 0);

    // 4. Once verbs fencing/destruction succeeds, retrying finishDestroy()
    // resolves slice 0 and fires on_task_complete exactly once.
    fail_modify.store(false, std::memory_order_release);
    fail_destroy.store(false, std::memory_order_release);
    EXPECT_TRUE(ep->finishDestroy());
    EXPECT_EQ(slice0.word, CANCELED);
    EXPECT_EQ(task->resolved_slices.load(std::memory_order_acquire), 2);
    EXPECT_EQ(callback_calls, 1);
    EXPECT_EQ(got_status, CANCELED);
    EXPECT_EQ(got_bytes, 0u);

    task->deref();
}

TEST(TentCompletionFdTest, RdmaCqQuotaPreservedAcrossFailedDestroyRetry) {
    static std::atomic<bool> fail_destroy{true};
    static ibv_cq fake_ibv_cq{};
    fail_destroy.store(true, std::memory_order_release);

    RdmaTransport transport;
    auto context = std::make_unique<RdmaContext>(transport);
    auto& verbs = RdmaContextTestPeer::verbs(*context);
    verbs.ibv_create_cq = [](ibv_context*, int, void*, ibv_comp_channel*, int) {
        return &fake_ibv_cq;
    };
    verbs.ibv_destroy_cq = [](ibv_cq*) { return 0; };
    verbs.ibv_modify_qp = [](ibv_qp*, ibv_qp_attr*, int) { return 0; };
    verbs.ibv_destroy_qp = [](ibv_qp*) {
        if (fail_destroy.load(std::memory_order_acquire)) {
            errno = EIO;
            return EIO;
        }
        return 0;
    };

    auto params = std::make_shared<RdmaParams>();
    params->device.num_cq_list = 1;
    ibv_context fake_native_ctx{};
    fake_native_ctx.num_comp_vectors = 1;

    RdmaCQ cq;
    RdmaContextTestPeer::bindCq(*context, params, &fake_native_ctx, &cq);
    ASSERT_EQ(cq.construct(context.get(), 16, 0), 0);
    // Reserve 2 send-WR CQEs + 1 recv-WR CQE = 3 total CQEs.
    ASSERT_TRUE(cq.reserveQuota(3));
    ASSERT_EQ(cq.getQuota(), 3);

    auto* task = RdmaTaskStorage::Get().allocate();
    task->num_slices = 2;
    task->status_word = PENDING;
    task->transferred_bytes = 0;
    task->success_slices.store(0, std::memory_order_relaxed);
    task->resolved_slices.store(0, std::memory_order_relaxed);
    task->first_error = PENDING;
    task->ref();  // owner
    task->ref();  // slice 0
    task->ref();  // slice 1

    RdmaSlice s0{}, s1{};
    s0.task = task;
    s0.length = 1024;
    s0.word = PENDING;
    s1.task = task;
    s1.length = 1024;
    s1.word = PENDING;

    ibv_qp qp{};
    auto ep = std::make_shared<RdmaEndPoint>();
    RdmaEndPointTestPeer::attachDataQp(*ep, *context, qp, {&s0, &s1},
                                       /*wr_depth=*/2, /*recv_cqes=*/1);

    // Attempt 1: ibv_modify_qp(ERR) succeeds (fencing QP & emptying
    // slice_queue_), but ibv_destroy_qp() fails. CQ quota must stay reserved.
    EXPECT_NE(ep->deconstruct(), 0);
    EXPECT_EQ(s0.word, CANCELED);
    EXPECT_EQ(s1.word, CANCELED);
    EXPECT_EQ(cq.getQuota(), 3);

    // Attempt 2: ibv_destroy_qp() succeeds. Preserved send-WR + recv-WR CQ
    // quota must be released exact-once down to 0.
    fail_destroy.store(false, std::memory_order_release);
    EXPECT_EQ(ep->deconstruct(), 0);
    EXPECT_EQ(cq.getQuota(), 0);

    // Attempt 3: idempotent repeat does not double-release quota.
    EXPECT_EQ(ep->deconstruct(), 0);
    EXPECT_EQ(cq.getQuota(), 0);

    RdmaContextTestPeer::clearCq(*context);
    task->deref();
}

TEST(TentCompletionFdTest, RdmaResetConnectionRecoversTransientFenceFailure) {
    static std::atomic<int> modify_calls{0};
    modify_calls.store(0, std::memory_order_release);

    RdmaTransport transport;
    auto context = std::make_unique<RdmaContext>(transport);
    auto& verbs = RdmaContextTestPeer::verbs(*context);
    // Call 1 (initial beginDestroyNoLock inside resetConnection) fails
    // transiently; call 2 (retry via endpointStore()->remove()) succeeds.
    verbs.ibv_modify_qp = [](ibv_qp*, ibv_qp_attr*, int) {
        const int n = modify_calls.fetch_add(1, std::memory_order_acq_rel) + 1;
        if (n == 1) {
            errno = EAGAIN;
            return EAGAIN;
        }
        return 0;
    };
    verbs.ibv_destroy_qp = [](ibv_qp*) { return 0; };

    auto store = std::make_shared<FIFOEndpointStore>(*context, 4);
    RdmaContextTestPeer::bindStore(*context, store);

    ibv_qp qp{};
    auto ep = std::make_shared<RdmaEndPoint>();
    RdmaEndPointTestPeer::attachDataQp(*ep, *context, qp, nullptr);
    EndpointStoreTestAccess::insertActive(*store, "peer-0", ep);

    // resetConnection() must recheck fence state after store removal and
    // return 0 immediately once the retry fenced the QP.
    EXPECT_EQ(ep->resetConnection("transient fence failure"), 0);
    EXPECT_EQ(modify_calls.load(std::memory_order_acquire), 2);
    EXPECT_EQ(ep->deconstruct(), 0);
    RdmaContextTestPeer::bindStore(*context, nullptr);
}

TEST(TentCompletionFdTest, ConcurrentFreeBatchInFlightNeverReturnsPrematureOk) {
#ifndef __linux__
    GTEST_SKIP() << "eventfd is Linux-only";
#else
    auto cfg = makeLoopbackConfig(/*tcp=*/true, /*shm=*/false);
    cfg->set("enable_progress_worker", false);
    TransferEngineImpl engine(cfg);
    ASSERT_TRUE(engine.available());
    auto fake = std::make_shared<FakeControlledTransport>(/*supports=*/true);
    engine.swapTransportForTest(TransportType::TCP, fake);

    std::vector<char> buf(4096, 'C');
    ASSERT_TRUE(engine.registerLocalMemory(buf.data(), buf.size()).ok());
    Request req{};
    req.opcode = Request::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 512;

    constexpr int kIters = 64;
    constexpr int kThreads = 4;
    for (int iter = 0; iter < kIters; ++iter) {
        BatchID inflight = engine.allocateBatch(1);
        ASSERT_TRUE(engine.enableBatchCompletionNotification(inflight).ok());
        ASSERT_TRUE(engine.submitTransfer(inflight, {req}).ok());
        const size_t task_idx = fake->taskCount() - 1;

        std::atomic<int> ready{0};
        std::atomic<bool> go{false};
        std::atomic<int> premature_ok{0};
        std::atomic<int> unexpected_err{0};
        std::vector<std::thread> racers;
        racers.reserve(kThreads);
        for (int t = 0; t < kThreads; ++t) {
            racers.emplace_back([&] {
                ready.fetch_add(1, std::memory_order_acq_rel);
                while (!go.load(std::memory_order_acquire)) {
                    std::this_thread::yield();
                }
                Status s = engine.freeBatch(inflight);
                if (s.ok()) {
                    premature_ok.fetch_add(1, std::memory_order_relaxed);
                } else if (!s.IsBatchCleanupDeferred()) {
                    unexpected_err.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }
        while (ready.load(std::memory_order_acquire) < kThreads) {
            std::this_thread::yield();
        }
        go.store(true, std::memory_order_release);
        for (auto& th : racers) th.join();

        EXPECT_EQ(premature_ok.load(std::memory_order_relaxed), 0)
            << "concurrent freeBatch() returned OK while transfer was pending";
        EXPECT_EQ(unexpected_err.load(std::memory_order_relaxed), 0);

        // Complete the transfer; suppressed latch publishes nothing and
        // follow-up freeBatch() now reclaims and returns OK.
        fake->completeTask(task_idx, COMPLETED, req.length);
        EXPECT_TRUE(engine.freeBatch(inflight).ok());
        EXPECT_EQ(engine.aliveBatchCountForTest(), 0u);
    }

    EXPECT_FALSE(pollReadable(engine.completionFd(), 0));
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(engine.drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
#endif
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
