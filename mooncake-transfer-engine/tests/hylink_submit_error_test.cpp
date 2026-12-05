// Port of #3198's PartialSubmitFailsBatch to the classic HyLink transport
// on a CPU HIP mock. The RDMA transport passes after #3198; classic HyLink
// does not: the earlier task stays WAITING and freeBatchID is deferred.
//
// Build: -DUSE_CUDA=OFF, with the HIP mock (mock_hip.cpp + hip/hip_runtime.h).
//        hylink_transport.cpp is compiled unmodified; only test/mock files are added.
// Run:   ./build/.../hylink_submit_error_test

#include <gtest/gtest.h>

#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <chrono>

#include "multi_transport.h"
#include "transfer_metadata.h"
#include "transport/hylink_transport/hylink_transport.h"

using namespace mooncake;

namespace mooncake {
class MultiTransportBatchTestPeer {
   public:
    static void install(MultiTransport& m, const std::string& n,
                        std::shared_ptr<Transport> t) {
        m.transport_map_[n] = std::move(t);
    }
};
}  // namespace mooncake

namespace mooncake {
struct HyExposed : HylinkTransport {
    using HylinkTransport::install;
};
}  // namespace mooncake

class HylinkSubmitErrorTest : public ::testing::Test {
   protected:
    std::shared_ptr<TransferMetadata> md_;
    std::unique_ptr<MultiTransport> multi_;
    char* src_ = nullptr;
    char* dst_ = nullptr;
    static constexpr size_t kBufSize = 1 << 16;  // 64 KiB

    void SetUp() override {
        md_ = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
        std::string local = "local:1";
        multi_ = std::make_unique<MultiTransport>(md_, local);

        auto hy = std::make_shared<HyExposed>();
        auto topo = std::make_shared<Topology>();
        ASSERT_EQ(hy->install(local, md_, topo), 0)
            << "HylinkTransport::install failed";
        MultiTransportBatchTestPeer::install(*multi_, "hylink", hy);

        // A remote segment that claims hylink but has no mapped buffer.
        // relocateSharedMemoryAddress will fail for entries targeting it.
        auto rem = std::make_shared<TransferMetadata::SegmentDesc>();
        rem->name = "remote:7";
        rem->protocol = "hylink";
        md_->addLocalSegment(7, rem->name, std::move(rem));

        src_ = static_cast<char*>(malloc(kBufSize));
        dst_ = static_cast<char*>(malloc(kBufSize));
        memset(src_, 0x5a, kBufSize);
        memset(dst_, 0, kBufSize);
    }

    void TearDown() override {
        multi_.reset();
        md_.reset();
        free(src_);
        free(dst_);
    }

    Transport::TransferRequest validRequest() {
        Transport::TransferRequest r{};
        r.opcode = Transport::TransferRequest::WRITE;
        r.length = 4096;
        r.source = src_;
        r.target_id = LOCAL_SEGMENT_ID;
        r.target_offset = reinterpret_cast<uint64_t>(dst_);
        return r;
    }

    Transport::TransferRequest unmappableRequest() {
        Transport::TransferRequest r{};
        r.opcode = Transport::TransferRequest::WRITE;
        r.length = 4096;
        r.source = src_ + 8192;
        r.target_id = 7;  // the remote segment with no buffer
        r.target_offset = 0x1000;
        return r;
    }
};

// Port of PartialSubmitFailsBatch (#3198 rdma_transport_submit_task_test:353).
// Two-entry batch: [valid local write, write to unmappable remote segment].
// The first entry's copy is accepted by the mock; the second triggers
// "device memory not registered" from relocateSharedMemoryAddress.
// Expected (RDMA after #3198): task 0 terminal, task 1 FAILED, freeBatchID OK.
// Actual (HyLink on main): task 0 WAITING, task 1 COMPLETED,
// freeBatchID BatchCleanupDeferred.
TEST_F(HylinkSubmitErrorTest, PartialSubmitFailsBatch) {
    auto batch = multi_->allocateBatchID(2);
    auto ok = validRequest();
    auto bad = unmappableRequest();

    auto status = multi_->submitTransfer(batch, {ok, bad});
    ASSERT_FALSE(status.ok());

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    Transport::TransferStatus ts;
    ASSERT_EQ(multi_->getTransferStatus(batch, 0, ts), Status::OK());
    EXPECT_NE(ts.s, Transport::TransferStatusEnum::WAITING)
        << "task 0 must not stay WAITING after a mid-batch submit error, got "
        << static_cast<int>(ts.s)
        << " (0=WAITING 4=COMPLETED 5=TIMEOUT 6=FAILED)";

    // The entry that failed to submit must read FAILED (RDMA after #3198).
    Transport::TransferStatus ts1;
    ASSERT_EQ(multi_->getTransferStatus(batch, 1, ts1), Status::OK());
    EXPECT_EQ(ts1.s, Transport::TransferStatusEnum::FAILED)
        << "task 1 failed to submit and must read FAILED, got "
        << static_cast<int>(ts1.s);

    EXPECT_TRUE(multi_->freeBatchID(batch).ok())
        << "freeBatchID should succeed once all tasks are terminal";
}

// Ordering control: [unmappable, valid]. The error fires before any copy
// is dispatched, so both tasks settle and the batch is freed.
TEST_F(HylinkSubmitErrorTest, BadFirstControlFreed) {
    auto batch = multi_->allocateBatchID(2);
    auto ok = validRequest();
    auto bad = unmappableRequest();

    auto status = multi_->submitTransfer(batch, {bad, ok});
    ASSERT_FALSE(status.ok());

    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    EXPECT_TRUE(multi_->freeBatchID(batch).ok());
}

// Valid/valid control: no error, both tasks complete.
TEST_F(HylinkSubmitErrorTest, ValidControlCompletes) {
    auto batch = multi_->allocateBatchID(2);
    auto ok1 = validRequest();
    auto ok2 = validRequest();
    ok2.source = src_ + 8192;

    auto status = multi_->submitTransfer(batch, {ok1, ok2});
    EXPECT_TRUE(status.ok()) << "valid/valid should succeed: "
                             << status.ToString();

    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    for (int t = 0; t < 2; ++t) {
        Transport::TransferStatus ts;
        ASSERT_EQ(multi_->getTransferStatus(batch, t, ts), Status::OK());
        EXPECT_EQ(ts.s, Transport::TransferStatusEnum::COMPLETED)
            << "task " << t << " should be COMPLETED";
    }
    EXPECT_TRUE(multi_->freeBatchID(batch).ok());
}
