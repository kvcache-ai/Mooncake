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

#include "common.h"
#include "config.h"
#include "multi_transport.h"
#include "transfer_metadata.h"

namespace mooncake {
class MultiTransportBatchTestPeer {
   public:
    static void install(MultiTransport &multi, const std::string &name,
                        std::shared_ptr<Transport> transport) {
        multi.transport_map_[name] = std::move(transport);
    }
};
namespace {
class RecordingTransport : public Transport {
   public:
    std::vector<uint64_t> addresses;
    static Slice *allocateSlice() { return getSliceCache().allocate(); }
    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest> &) override {
        return Status::OK();
    }
    Status submitTransferTask(
        const std::vector<TransferTask *> &tasks) override {
        for (auto *task : tasks) {
            addresses.push_back(task->request->target_offset);
            task->is_finished = true;
        }
        return Status::OK();
    }
    Status getTransferStatus(BatchID, size_t, TransferStatus &) override {
        return Status::OK();
    }

   private:
    int registerLocalMemory(void *, size_t, const std::string &, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void *, bool) override { return 0; }
    int registerLocalMemoryBatch(const std::vector<BufferEntry> &,
                                 const std::string &) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void *> &) override {
        return 0;
    }
    const char *getName() const override { return "recording"; }
};
struct ScopedMetacache {
    bool old;
    explicit ScopedMetacache(bool enabled) : old(globalConfig().metacache) {
        globalConfig().metacache = enabled;
    }
    ~ScopedMetacache() { globalConfig().metacache = old; }
};
class BatchRouting : public ::testing::Test {
   protected:
    std::string local = "local:1";
    std::shared_ptr<TransferMetadata> md =
        std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    MultiTransport multi{md, local};
    std::shared_ptr<RecordingTransport> rdma =
        std::make_shared<RecordingTransport>();
    std::shared_ptr<RecordingTransport> tcp =
        std::make_shared<RecordingTransport>();
    void SetUp() override {
        MultiTransportBatchTestPeer::install(multi, "rdma", rdma);
        MultiTransportBatchTestPeer::install(multi, "tcp", tcp);
    }
    std::shared_ptr<TransferMetadata::SegmentDesc> add(uint64_t id,
                                                       std::string proto) {
        auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
        desc->name = "remote:" + std::to_string(id);
        desc->protocol = proto;
        auto held = desc;
        md->addLocalSegment(id, desc->name, std::move(held));
        return desc;
    }
    Status submit(
        std::initializer_list<std::pair<uint64_t, uint64_t>> targets) {
        std::vector<Transport::TransferRequest> entries;
        for (auto [id, addr] : targets) {
            Transport::TransferRequest entry{};
            entry.target_id = id;
            entry.target_offset = addr;
            entry.length = 16;
            entries.push_back(entry);
        }
        auto batch = multi.allocateBatchID(entries.size());
        auto status = multi.submitTransfer(batch, entries);
        EXPECT_TRUE(multi.freeBatchID(batch).ok());
        return status;
    }
};
TEST_F(BatchRouting, CancelKeepsNonRdmaTasksAndClosesTheBatch) {
    add(1, "tcp");
    Transport::TransferRequest request{};
    request.target_id = 1;
    request.target_offset = 64;
    request.length = 16;
    const auto id = multi.allocateBatchID(2);
    ASSERT_TRUE(multi.submitTransfer(id, {request}).ok());
    EXPECT_TRUE(multi.cancelBatch(id).ok());
    EXPECT_TRUE(multi.submitTransfer(id, {request}).IsInvalidArgument());
    EXPECT_EQ(tcp->addresses, std::vector<uint64_t>{64});
    EXPECT_TRUE(multi.freeBatchID(id).ok());
}

TEST_F(BatchRouting, RepeatedAndAlternatingTargetsReachCorrectTransport) {
    add(1, "rdma");
    add(2, "tcp");
    ASSERT_TRUE(
        submit({{1, 100}, {1, 200}, {2, 300}, {1, 400}, {2, 500}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200, 400}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 500}));
}
TEST_F(BatchRouting, NextBatchObservesMetadataReplacement) {
    add(1, "rdma");
    ASSERT_TRUE(submit({{1, 100}, {1, 200}}).ok());
    add(1, "tcp");
    ASSERT_TRUE(submit({{1, 300}, {1, 400}}).ok());
    EXPECT_EQ(rdma->addresses.size(), 2u);
    EXPECT_EQ(tcp->addresses.size(), 2u);
}
TEST_F(BatchRouting, UnsupportedTargetDoesNotPartiallySubmit) {
    add(1, "rdma");
    add(2, "not-installed");
    ASSERT_FALSE(submit({{1, 100}, {2, 200}}).ok());
    EXPECT_TRUE(rdma->addresses.empty());
}
TEST_F(BatchRouting, TwoSidedFallbackIsRetained) {
    auto other = std::make_shared<RecordingTransport>();
    MultiTransport second(md, local);
    MultiTransportBatchTestPeer::install(second, "rdma_twosided", other);
    add(1, "rdma");
    auto batch = second.allocateBatchID(2);
    Transport::TransferRequest request{};
    request.target_id = 1;
    request.length = 16;
    ASSERT_TRUE(second.submitTransfer(batch, {request, request}).ok());
    EXPECT_EQ(other->addresses.size(), 2u);
    EXPECT_TRUE(second.freeBatchID(batch).ok());
}
TEST_F(BatchRouting, DisabledMetacacheStillRoutesLocalSegment) {
    ScopedMetacache disable(false);
    // LOCAL_SEGMENT_ID is excluded from getSegmentDescByID's metacache-off
    // refresh (segment_id != LOCAL_SEGMENT_ID). This only checks that
    // MC_DISABLE_METACACHE=1 still routes a local segment; it does not
    // verify per-request remote refresh.
    add(LOCAL_SEGMENT_ID, "rdma");
    ASSERT_TRUE(
        submit({{LOCAL_SEGMENT_ID, 100}, {LOCAL_SEGMENT_ID, 200}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 200}));
}
#ifdef ENABLE_MULTI_PROTOCOL
TEST_F(BatchRouting, MixedProtocolSameTargetStillRoutesByAddress) {
    auto desc = add(1, "rdma,tcp");
    TransferMetadata::BufferDesc a;
    a.addr = 100;
    a.length = 100;
    a.protocol = "rdma";
    TransferMetadata::BufferDesc b;
    b.addr = 300;
    b.length = 100;
    b.protocol = "tcp";
    desc->buffers = {a, b};
    ASSERT_TRUE(submit({{1, 100}, {1, 300}, {1, 116}, {1, 316}}).ok());
    EXPECT_EQ(rdma->addresses, (std::vector<uint64_t>{100, 116}));
    EXPECT_EQ(tcp->addresses, (std::vector<uint64_t>{300, 316}));
}
#endif

TEST_F(BatchRouting, ScatterStatusesConsumeLeadingZeroLengthSlice) {
    // Leading 0-length request backed by a failed 0-length slice (as emitted
    // by TcpTransport) followed by a successful non-zero request must not
    // invert their per-request statuses.
    std::vector<Transport::TransferRequest> requests(2);
    requests[0].length = 0;
    requests[1].length = 64;

    auto batch = multi.allocateBatchID(1);
    auto *desc = reinterpret_cast<Transport::BatchDesc *>(batch);
    auto &task = desc->task_list.emplace_back();
    task.batch_id = batch;
    task.request = requests.data();
    task.request_count = requests.size();

    auto *zero_slice = RecordingTransport::allocateSlice();
    zero_slice->length = 0;
    zero_slice->status = Transport::Slice::FAILED;
    zero_slice->task = &task;

    auto *data_slice = RecordingTransport::allocateSlice();
    data_slice->length = 64;
    data_slice->status = Transport::Slice::SUCCESS;
    data_slice->task = &task;

    task.slice_list.push_back(zero_slice);
    task.slice_list.push_back(data_slice);
    task.slice_count = 2;
    task.success_slice_count = 1;
    task.failed_slice_count = 1;

    std::vector<Transport::TransferStatusEnum> statuses;
    ASSERT_EQ(multi.getScatterRequestStatuses(batch, 0, statuses),
              Status::OK());
    EXPECT_EQ(statuses, (std::vector<Transport::TransferStatusEnum>{
                            Transport::TransferStatusEnum::FAILED,
                            Transport::TransferStatusEnum::COMPLETED}));
    EXPECT_TRUE(multi.freeBatchID(batch).ok());
}

TEST_F(BatchRouting, ScatterStatusesConsumeTrailingZeroLengthSlice) {
    // Trailing 0-length slice must be consumed rather than leaving trailing
    // slices that trigger InvalidArgument("Invalid grouped scatter slice
    // layout").
    std::vector<Transport::TransferRequest> requests(2);
    requests[0].length = 64;
    requests[1].length = 0;

    auto batch = multi.allocateBatchID(1);
    auto *desc = reinterpret_cast<Transport::BatchDesc *>(batch);
    auto &task = desc->task_list.emplace_back();
    task.batch_id = batch;
    task.request = requests.data();
    task.request_count = requests.size();

    auto *data_slice = RecordingTransport::allocateSlice();
    data_slice->length = 64;
    data_slice->status = Transport::Slice::FAILED;
    data_slice->task = &task;

    auto *zero_slice = RecordingTransport::allocateSlice();
    zero_slice->length = 0;
    zero_slice->status = Transport::Slice::SUCCESS;
    zero_slice->task = &task;

    task.slice_list.push_back(data_slice);
    task.slice_list.push_back(zero_slice);
    task.slice_count = 2;
    task.success_slice_count = 1;
    task.failed_slice_count = 1;

    std::vector<Transport::TransferStatusEnum> statuses;
    ASSERT_EQ(multi.getScatterRequestStatuses(batch, 0, statuses),
              Status::OK());
    EXPECT_EQ(statuses, (std::vector<Transport::TransferStatusEnum>{
                            Transport::TransferStatusEnum::FAILED,
                            Transport::TransferStatusEnum::COMPLETED}));
    EXPECT_TRUE(multi.freeBatchID(batch).ok());
}

TEST_F(BatchRouting, ScatterStatusesMarkAllFailedOnSingleUnstartedZeroSlice) {
    // RdmaTransport::fail_unstarted_tasks fabricates a single 0-length FAILED
    // slice for an entire unstarted grouped task; every request in the group
    // (including 0-length ones) must be reported as FAILED.
    for (const auto &lengths :
         std::vector<std::vector<size_t>>{{0, 64}, {0, 0}, {64, 0}}) {
        std::vector<Transport::TransferRequest> requests(lengths.size());
        for (size_t i = 0; i < lengths.size(); ++i) {
            requests[i].length = lengths[i];
        }

        auto batch = multi.allocateBatchID(1);
        auto *desc = reinterpret_cast<Transport::BatchDesc *>(batch);
        auto &task = desc->task_list.emplace_back();
        task.batch_id = batch;
        task.request = requests.data();
        task.request_count = requests.size();

        auto *sentinel = RecordingTransport::allocateSlice();
        sentinel->length = 0;
        sentinel->status = Transport::Slice::FAILED;
        sentinel->task = &task;

        task.slice_list.push_back(sentinel);
        task.slice_count = 1;
        task.success_slice_count = 0;
        task.failed_slice_count = 1;

        std::vector<Transport::TransferStatusEnum> statuses;
        ASSERT_EQ(multi.getScatterRequestStatuses(batch, 0, statuses),
                  Status::OK());
        EXPECT_EQ(statuses, (std::vector<Transport::TransferStatusEnum>{
                                Transport::TransferStatusEnum::FAILED,
                                Transport::TransferStatusEnum::FAILED}));
        EXPECT_TRUE(multi.freeBatchID(batch).ok());
    }
}
}  // namespace
}  // namespace mooncake
