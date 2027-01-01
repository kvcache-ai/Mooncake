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

// A direct-mode submit larger than "submit_segment_size" reaches the transport
// segment by segment. These tests check what the caller can observe: the
// transport sees the segments in order, every public task completes, requests
// merge as in a single submit (except that, in a list already in merge order,
// a merged request takes at most a segment's worth of inputs), and a list that
// a single submit would reject is still rejected whole, before any segment is
// published.

#include <gtest/gtest.h>

#include <cstdlib>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "tent/common/config.h"
#include "tent/common/types.h"
#include "tent/runtime/transfer_engine_impl.h"
#include "tent/runtime/transport.h"

namespace mooncake {
namespace tent {
namespace {

class RecordingSubBatch : public Transport::SubBatch {
   public:
    size_t size() const override { return statuses.size(); }

    std::vector<TransferStatus> statuses;
};

// Completes every request at submit and records each submitTransferTasks()
// call, so a test can see how a submit reached the transport.
class RecordingTransport : public Transport {
   public:
    RecordingTransport() { caps.dram_to_dram = true; }

    Status install(std::string&, std::shared_ptr<ControlService>,
                   std::shared_ptr<Topology>,
                   std::shared_ptr<Config>) override {
        return Status::OK();
    }

    Status allocateSubBatch(SubBatchRef& batch, size_t) override {
        batch = new RecordingSubBatch();
        return Status::OK();
    }

    Status freeSubBatch(SubBatchRef& batch) override {
        delete static_cast<RecordingSubBatch*>(batch);
        batch = nullptr;
        return Status::OK();
    }

    Status submitTransferTasks(SubBatchRef batch,
                               const std::vector<Request>& requests) override {
        {
            std::lock_guard<std::mutex> lk(mu_);
            calls_.push_back(requests);
            pools_.push_back(batch->qp_pool);
            if (calls_.size() == fail_call) {
                return Status::InternalError("injected failure" LOC_MARK);
            }
        }
        auto* sub = static_cast<RecordingSubBatch*>(batch);
        for (const auto& request : requests)
            sub->statuses.push_back({COMPLETED, request.length});
        batch->notifyProgress();
        return Status::OK();
    }

    Status submitTransferRange(SubBatchRef batch,
                               std::span<const Request> requests) override {
        {
            std::lock_guard<std::mutex> lk(mu_);
            ranges_.push_back(requests.data());
        }
        return Transport::submitTransferRange(batch, requests);
    }

    Status getTransferStatus(SubBatchRef batch, int task_id,
                             TransferStatus& status) override {
        auto* sub = static_cast<RecordingSubBatch*>(batch);
        if (task_id < 0 || task_id >= (int)sub->statuses.size())
            return Status::InvalidArgument("bad task_id" LOC_MARK);
        status = sub->statuses[task_id];
        return Status::OK();
    }

    Status addMemoryBuffer(BufferDesc& desc, const MemoryOptions&) override {
        desc.transports.push_back(RDMA);
        return Status::OK();
    }

    Status addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                           const MemoryOptions& options) override {
        for (auto& desc : desc_list) {
            auto s = addMemoryBuffer(desc, options);
            if (!s.ok()) return s;
        }
        return Status::OK();
    }

    Status removeMemoryBuffer(BufferDesc&) override { return Status::OK(); }

    Status allocateLocalMemory(void** addr, size_t size,
                               MemoryOptions&) override {
        *addr = std::malloc(size);
        return *addr ? Status::OK()
                     : Status::InternalError("malloc failed" LOC_MARK);
    }

    Status freeLocalMemory(void* addr, size_t) override {
        std::free(addr);
        return Status::OK();
    }

    bool warmupMemory(void*, size_t) override { return false; }

    const char* getName() const override { return "<recording>"; }

    std::vector<std::vector<Request>> calls() {
        std::lock_guard<std::mutex> lk(mu_);
        return calls_;
    }

    // Where the requests of each submitTransferRange() call were read from.
    std::vector<const Request*> ranges() {
        std::lock_guard<std::mutex> lk(mu_);
        return ranges_;
    }

    // The QP pool of each call.
    std::vector<std::string> pools() {
        std::lock_guard<std::mutex> lk(mu_);
        return pools_;
    }

    // Rejects this call, counted from 1.
    size_t fail_call = 0;

   private:
    std::mutex mu_;
    std::vector<std::vector<Request>> calls_;
    std::vector<const Request*> ranges_;
    std::vector<std::string> pools_;
};

constexpr size_t kLen = 4096;

std::shared_ptr<Config> makeConfig(size_t segment_size, bool merge) {
    auto cfg = std::make_shared<Config>();
    cfg->set("metadata_type", "p2p");
    cfg->set("metadata_servers", "");
    cfg->set("rpc_server_hostname", "127.0.0.1");
    cfg->set("rpc_server_port", "0");
    cfg->set("log_level", "warning");
    cfg->set("merge_requests", merge);
    cfg->set("submit_segment_size", segment_size);
    cfg->set("transports/tcp/enable", false);
    cfg->set("transports/shm/enable", false);
    cfg->set("transports/rdma/enable", false);
    cfg->set("transports/io_uring/enable", false);
    cfg->set("transports/nvlink/enable", false);
    cfg->set("transports/mnnvl/enable", false);
    cfg->set("transports/gds/enable", false);
    cfg->set("transports/ascend_direct/enable", false);
    return cfg;
}

class SubmitSegmentTest : public ::testing::Test {
   protected:
    void start(size_t segment_size, bool merge = true,
               const std::vector<std::string>& pools = {}) {
        auto config = makeConfig(segment_size, merge);
        // One policy per QP pool, both with the pool's name.
        json policies = json::array();
        for (const auto& pool : pools) {
            json policy;
            policy["name"] = pool;
            policy["segment_type"] = "memory";
            policy["transports"] = {"rdma"};
            policy["qp_pool"] = pool;
            policies.push_back(policy);
        }
        if (!pools.empty()) config->set("policy", policies);
        engine_ = std::make_unique<TransferEngineImpl>(config);
        ASSERT_TRUE(engine_->available());
        xport_ = std::make_shared<RecordingTransport>();
        std::string name = engine_->getSegmentName();
        ASSERT_TRUE(xport_->install(name, nullptr, nullptr, nullptr).ok());
        engine_->swapTransportForTest(RDMA, xport_);
        buf_.assign(64 * kLen, 0);
        ASSERT_TRUE(
            engine_->registerLocalMemory(buf_.data(), buf_.size()).ok());
    }

    // Local write from offset src to offset dst of the registered buffer.
    Request write(size_t src, size_t dst) {
        Request request;
        request.opcode = Request::WRITE;
        request.source = buf_.data() + src;
        request.target_id = LOCAL_SEGMENT_ID;
        request.target_offset = reinterpret_cast<uint64_t>(buf_.data() + dst);
        request.length = kLen;
        request.transport_hint = RDMA;
        return request;
    }

    // No two requests are contiguous on both sides, so none can merge.
    std::vector<Request> fragmented(size_t count) {
        std::vector<Request> list;
        for (size_t i = 0; i < count; ++i)
            list.push_back(write(2 * i * kLen, (2 * i + 1) * kLen));
        return list;
    }

    // Each request continues the previous one on both sides.
    std::vector<Request> contiguous(size_t count) {
        std::vector<Request> list;
        for (size_t i = 0; i < count; ++i)
            list.push_back(write(i * kLen, (count + i) * kLen));
        return list;
    }

    // count pairs of requests; each pair merges, no two pairs do.
    std::vector<Request> pairs(size_t count) {
        std::vector<Request> list;
        for (size_t p = 0; p < count; ++p) {
            list.push_back(write(4 * p * kLen, (4 * p + 2) * kLen));
            list.push_back(write((4 * p + 1) * kLen, (4 * p + 3) * kLen));
        }
        return list;
    }

    std::vector<size_t> callSizes() {
        std::vector<size_t> sizes;
        for (const auto& call : xport_->calls()) sizes.push_back(call.size());
        return sizes;
    }

    void expectAllCompleted(BatchID batch, size_t count) {
        for (size_t i = 0; i < count; ++i) {
            TransferStatus status{};
            ASSERT_TRUE(engine_->getTransferStatus(batch, i, status).ok())
                << "task " << i;
            EXPECT_EQ(status.s, COMPLETED) << "task " << i;
        }
        TransferStatus overall{};
        ASSERT_TRUE(engine_->getTransferStatus(batch, overall).ok());
        EXPECT_EQ(overall.s, COMPLETED);
    }

    std::unique_ptr<TransferEngineImpl> engine_;
    std::shared_ptr<RecordingTransport> xport_;
    std::vector<uint8_t> buf_;
};

TEST_F(SubmitSegmentTest, SplitsALargeSubmitInOrder) {
    start(4);
    auto list = fragmented(10);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_NE(batch, (BatchID)0);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());

    EXPECT_EQ(callSizes(), (std::vector<size_t>{4, 4, 2}));
    size_t next = 0;
    for (const auto& call : xport_->calls()) {
        for (const auto& request : call) {
            ASSERT_LT(next, list.size());
            EXPECT_EQ(request.source, list[next].source) << "request " << next;
            ++next;
        }
    }
    EXPECT_EQ(next, list.size());
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, LeavesAListOfOneSegmentWhole) {
    start(4);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, fragmented(4)).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{4}));
    expectAllCompleted(batch, 4);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, ZeroDisablesSplitting) {
    start(0);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, fragmented(10)).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{10}));
    expectAllCompleted(batch, 10);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// A list in merge order is merged a segment at a time, so the transport can
// start before the rest is merged: a run longer than a segment reaches it as
// merged requests of a segment's worth of inputs.
TEST_F(SubmitSegmentTest, EndsAnOrderedMergeAtASegmentOfInputs) {
    start(4);
    auto list = contiguous(10);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{1, 1, 1}));
    const auto calls = xport_->calls();
    const std::vector<size_t> firsts{0, 4, 8}, lengths{4, 4, 2};
    for (size_t c = 0; c < calls.size(); ++c) {
        EXPECT_EQ(calls[c].front().source, list[firsts[c]].source) << c;
        EXPECT_EQ(calls[c].front().target_offset, list[firsts[c]].target_offset)
            << c;
        EXPECT_EQ(calls[c].front().length, lengths[c] * kLen) << c;
    }
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// The cap counts the inputs of one merged request; a segment ends where a
// merged request ends once it holds a segment's worth of inputs.
TEST_F(SubmitSegmentTest, SplitsAnOrderedRunAfterASegmentOfInputs) {
    start(4);
    // Targets in order: A and B merge with nothing, C0..C5 continue each
    // other, D merges with nothing.
    std::vector<Request> list = {write(0, 20 * kLen),
                                 write(2 * kLen, 22 * kLen)};
    for (size_t i = 0; i < 6; ++i)
        list.push_back(write((4 + i) * kLen, (24 + i) * kLen));
    list.push_back(write(12 * kLen, 32 * kLen));
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{3, 2}));
    const auto calls = xport_->calls();
    EXPECT_EQ(calls[0][0].length, kLen);
    EXPECT_EQ(calls[0][1].length, kLen);
    EXPECT_EQ(calls[0][2].source, list[2].source);
    EXPECT_EQ(calls[0][2].length, 4 * kLen);
    EXPECT_EQ(calls[1][0].source, list[6].source);
    EXPECT_EQ(calls[1][0].length, 2 * kLen);
    EXPECT_EQ(calls[1][1].source, list[8].source);
    EXPECT_EQ(calls[1][1].length, kLen);
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// Out of merge order, the list is merged whole first, as before.
TEST_F(SubmitSegmentTest, KeepsAMergeLongerThanASegmentOutOfOrder) {
    start(4);
    auto ordered = contiguous(8);
    std::vector<Request> list(ordered.rbegin(), ordered.rend());
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{1}));
    EXPECT_EQ(xport_->calls().front().front().length, 8 * kLen);
    EXPECT_EQ(xport_->calls().front().front().source, ordered.front().source);
    expectAllCompleted(batch, 8);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, MergesAShuffledListAsASingleSubmitDoes) {
    for (size_t segment_size : {0, 2}) {
        start(segment_size);
        auto ordered = contiguous(8);
        std::vector<Request> list;
        for (size_t i : {3, 0, 6, 1, 7, 2, 5, 4}) list.push_back(ordered[i]);
        BatchID batch = engine_->allocateBatch(16);
        ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
        ASSERT_EQ(callSizes(), (std::vector<size_t>{1}))
            << "segment size " << segment_size;
        EXPECT_EQ(xport_->calls().front().front().length, 8 * kLen);
        expectAllCompleted(batch, 8);
        EXPECT_TRUE(engine_->freeBatch(batch).ok());
    }
}

// Owners point at their requests instead of copying them. On the path that
// submits a list whole, the merged requests must still be there when the
// transport is called.
TEST_F(SubmitSegmentTest, AWholeListHandsTheTransportItsMergedRequest) {
    start(0);
    auto list = contiguous(8);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{1}));
    const Request merged = xport_->calls().front().front();
    EXPECT_EQ(merged.source, list.front().source);
    EXPECT_EQ(merged.target_id, list.front().target_id);
    EXPECT_EQ(merged.target_offset, list.front().target_offset);
    EXPECT_EQ(merged.length, 8 * kLen);
    EXPECT_EQ(merged.opcode, list.front().opcode);
    expectAllCompleted(batch, 8);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, EndsSegmentsBetweenMergedRequests) {
    start(3);
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, pairs(5)).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{2, 2, 1}));
    for (const auto& call : xport_->calls())
        for (const auto& request : call) EXPECT_EQ(request.length, 2 * kLen);
    expectAllCompleted(batch, 10);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, KeepsInterleavedMergedRequestsTogether) {
    start(1);
    auto merged = pairs(2);
    // A0 B0 A1 B1 C D: A and B overlap in the list, C and D merge with
    // nothing.
    std::vector<Request> list = {merged[0],
                                 merged[2],
                                 merged[1],
                                 merged[3],
                                 write(40 * kLen, 42 * kLen),
                                 write(44 * kLen, 46 * kLen)};
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{2, 1, 1}));
    const auto first = xport_->calls().front();
    EXPECT_EQ(first[0].source, list[0].source);
    EXPECT_EQ(first[1].source, list[1].source);
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, LeavesAListWithAProducerEventWhole) {
    start(4);
    auto list = fragmented(10);
    int event = 0;
    // The recording transport cannot honor a producer_event, so a single
    // submit rejects the list; no earlier segment may reach the transport.
    list.back().producer_event = &event;
    BatchID batch = engine_->allocateBatch(16);
    EXPECT_FALSE(engine_->submitTransfer(batch, list).ok());
    EXPECT_TRUE(xport_->calls().empty());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, RejectsAnInvalidLaterRequestBeforeAnySegment) {
    start(4);
    auto list = fragmented(10);
    list.back().transport_hint = TCP;  // TCP is not enabled
    BatchID batch = engine_->allocateBatch(16);
    EXPECT_FALSE(engine_->submitTransfer(batch, list).ok());
    EXPECT_TRUE(xport_->calls().empty());
    TransferStatus status{};
    EXPECT_FALSE(engine_->getTransferStatus(batch, 0, status).ok());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, ChecksCapacityForTheWholeList) {
    start(4);
    BatchID batch = engine_->allocateBatch(8);
    EXPECT_FALSE(engine_->submitTransfer(batch, fragmented(10)).ok());
    EXPECT_TRUE(xport_->calls().empty());
    TransferStatus status{};
    EXPECT_FALSE(engine_->getTransferStatus(batch, 0, status).ok());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

TEST_F(SubmitSegmentTest, KeepsTaskIdsContiguousAcrossSubmits) {
    start(4);
    auto list = fragmented(12);
    BatchID batch = engine_->allocateBatch(16);
    std::vector<Request> first(list.begin(), list.begin() + 6);
    std::vector<Request> second(list.begin() + 6, list.end());
    ASSERT_TRUE(engine_->submitTransfer(batch, first).ok());
    ASSERT_TRUE(engine_->submitTransfer(batch, second).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{4, 2, 4, 2}));
    expectAllCompleted(batch, 12);
    TransferStatus status{};
    EXPECT_FALSE(engine_->getTransferStatus(batch, 12, status).ok());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// Requests that do not merge reach the transport from the caller's list, in
// any order.
TEST_F(SubmitSegmentTest, ReadsUnmergedRequestsFromTheCallersList) {
    for (const bool ordered : {true, false}) {
        start(4);
        auto list = fragmented(10);
        if (!ordered) std::swap(list[1], list[8]);
        BatchID batch = engine_->allocateBatch(16);
        ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
        EXPECT_EQ(xport_->ranges(),
                  (std::vector<const Request*>{&list[0], &list[4], &list[8]}));
        const auto calls = xport_->calls();
        ASSERT_EQ(callSizes(), (std::vector<size_t>{4, 4, 2}));
        for (size_t i = 0; i < list.size(); ++i) {
            const auto& request = calls[i / 4][i % 4];
            EXPECT_EQ(request.source, list[i].source) << i;
            EXPECT_EQ(request.target_offset, list[i].target_offset) << i;
        }
        expectAllCompleted(batch, list.size());
        EXPECT_TRUE(engine_->freeBatch(batch).ok());
    }
}

// A segment boundary may not cut a merged request in two: the last request
// of the first segment continues into the next one.
TEST_F(SubmitSegmentTest, KeepsAMergeAcrossTheEndOfAnUnmergedSegment) {
    start(4);
    auto list = fragmented(3);
    for (size_t i = 0; i < 2; ++i)
        list.push_back(write((10 + i) * kLen, (20 + i) * kLen));
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    ASSERT_EQ(callSizes(), (std::vector<size_t>{4}));
    EXPECT_TRUE(xport_->ranges().empty());
    EXPECT_EQ(xport_->calls()[0][3].length, 2 * kLen);
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// Neighbours that take different QP pools go to the transport in calls of
// their own, and every task keeps its own route.
TEST_F(SubmitSegmentTest, SplitsAnUnmergedSegmentWhereThePolicyChanges) {
    start(6, true, {"pool-a", "pool-b"});
    auto list = fragmented(8);
    for (size_t i = 0; i < list.size(); ++i)
        list[i].policy_name = i == 2 || i == 3 ? "pool-b" : "pool-a";
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{2, 2, 2, 2}));
    EXPECT_EQ(xport_->pools(), (std::vector<std::string>{"pool-a", "pool-b",
                                                         "pool-a", "pool-a"}));
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// Policies that alternate all the time would leave a request per call; they
// are still grouped by policy.
TEST_F(SubmitSegmentTest, GroupsAlternatingPoliciesOfAnUnmergedSegment) {
    start(20, true, {"pool-a", "pool-b"});
    auto list = fragmented(24);
    for (size_t i = 0; i < list.size(); ++i)
        list[i].policy_name = i % 2 ? "pool-b" : "pool-a";
    BatchID batch = engine_->allocateBatch(32);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{10, 10, 1, 1, 1, 1}));
    expectAllCompleted(batch, list.size());
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// A rejected call fails its own tasks only, and later calls still get the
// transport task ids they are polled with.
TEST_F(SubmitSegmentTest, ARejectedUnmergedCallFailsOnlyItsOwnTasks) {
    start(4, true, {"pool-a", "pool-b"});
    xport_->fail_call = 2;
    auto list = fragmented(8);
    for (size_t i = 0; i < list.size(); ++i) {
        list[i].policy_name = i == 2 || i == 3 ? "pool-b" : "pool-a";
        list[i].length = (i + 1) * 64;
    }
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{2, 2, 4}));
    for (size_t i = 0; i < list.size(); ++i) {
        TransferStatus status{};
        ASSERT_TRUE(engine_->getTransferStatus(batch, i, status).ok()) << i;
        if (i == 2 || i == 3) {
            EXPECT_EQ(status.s, FAILED) << i;
        } else {
            EXPECT_EQ(status.s, COMPLETED) << i;
            EXPECT_EQ(status.transferred_bytes, list[i].length) << i;
        }
    }
    TransferStatus overall{};
    ASSERT_TRUE(engine_->getTransferStatus(batch, overall).ok());
    EXPECT_EQ(overall.s, FAILED);
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

// A request outside the registered memory has no route. It fails alone; the
// rest of its segment is submitted as before.
TEST_F(SubmitSegmentTest, AnUnroutableRequestFailsAlone) {
    start(4);
    auto list = fragmented(8);
    std::vector<uint8_t> other(2 * kLen);
    list[5].target_offset = reinterpret_cast<uint64_t>(other.data());
    BatchID batch = engine_->allocateBatch(16);
    ASSERT_TRUE(engine_->submitTransfer(batch, list).ok());
    EXPECT_EQ(callSizes(), (std::vector<size_t>{4, 3}));
    for (size_t i = 0; i < list.size(); ++i) {
        TransferStatus status{};
        ASSERT_TRUE(engine_->getTransferStatus(batch, i, status).ok()) << i;
        EXPECT_EQ(status.s, i == 5 ? FAILED : COMPLETED) << i;
    }
    EXPECT_TRUE(engine_->freeBatch(batch).ok());
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
