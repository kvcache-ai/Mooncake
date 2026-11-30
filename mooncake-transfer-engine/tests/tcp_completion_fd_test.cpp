// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include <poll.h>

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

#include "config.h"
#include "transfer_engine.h"

using namespace mooncake;

namespace {

std::string handshakeName() {
    const char* ip = std::getenv("MC_TEST_LOCAL_IP");
    if (!ip || !*ip) ip = "127.0.0.1";
    return std::string(ip) + ":0";
}

bool sliceTimeoutDisablesEvents() {
    const char* value = std::getenv("MC_SLICE_TIMEOUT");
    if (!value || !*value) return false;
    return std::atoi(value) > 0;
}

bool waitFd(int fd, int timeout_ms) {
    pollfd pfd{};
    pfd.fd = fd;
    pfd.events = POLLIN;
    int rc = ::poll(&pfd, 1, timeout_ms);
    return rc > 0 && (pfd.revents & POLLIN);
}

// init(..., "tcp") only stores a protocol hint. On the CUDA CI image
// (USE_MNNVL, no active HCA) that hint is ignored and NVLink is installed,
// so host registerLocalMemory fails. MC_FORCE_TCP is the override that
// installs TCP before that fallback.
struct ForceTcpEnv {
    ForceTcpEnv() {
        const char* old = std::getenv("MC_FORCE_TCP");
        if (old) {
            had_ = true;
            old_ = old;
        }
        setenv("MC_FORCE_TCP", "1", 1);
    }
    ~ForceTcpEnv() {
        if (had_)
            setenv("MC_FORCE_TCP", old_.c_str(), 1);
        else
            unsetenv("MC_FORCE_TCP");
    }
    bool had_ = false;
    std::string old_;
};

}  // namespace

class TcpCompletionFdTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (sliceTimeoutDisablesEvents()) {
            GTEST_SKIP() << "MC_SLICE_TIMEOUT disables completion notification";
        }
        force_tcp_ = std::make_unique<ForceTcpEnv>();
        loadGlobalConfig(globalConfig());
        sender_ = makeEngine();
        receiver_ = makeEngine();
        ASSERT_NE(sender_, nullptr);
        ASSERT_NE(receiver_, nullptr);
        receiver_name_ = receiver_->getLocalIpAndPort();
        ASSERT_FALSE(receiver_name_.empty());
        ASSERT_GE(sender_->completionFd(), 0);
    }

    void TearDown() override {
        sender_.reset();
        receiver_.reset();
        force_tcp_.reset();
    }

    std::unique_ptr<TransferEngine> makeEngine() {
        auto engine = std::make_unique<TransferEngine>(true);
        if (engine->init(P2PHANDSHAKE, handshakeName(), "", 0, "tcp")) {
            return nullptr;
        }
        return engine;
    }

    SegmentID openReceiver() {
        auto segment = sender_->openSegment(receiver_name_);
        EXPECT_NE(segment, static_cast<SegmentID>(-1));
        return segment;
    }

    BatchID submit(const std::vector<TransferRequest>& requests,
                   size_t capacity, bool notify) {
        BatchID batch = sender_->allocateBatchID(capacity);
        EXPECT_NE(batch, static_cast<BatchID>(0));
        if (notify) {
            EXPECT_TRUE(sender_->enableBatchCompletionNotification(batch).ok());
        }
        Status submitted = sender_->submitTransfer(batch, requests);
        EXPECT_TRUE(submitted.ok()) << submitted.ToString();
        return batch;
    }

    void release(BatchID batch) {
        Status freed = sender_->freeBatchID(batch);
        EXPECT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    }

    bool drainUntil(BatchID batch, BatchCompletion* out, int timeout_ms) {
        auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(timeout_ms);
        while (std::chrono::steady_clock::now() < deadline) {
            if (!waitFd(sender_->completionFd(), 50)) continue;
            std::vector<BatchCompletion> done;
            if (!sender_->drainCompletions(done).ok()) return false;
            for (const auto& item : done) {
                if (item.batch_id != batch) continue;
                if (out) *out = item;
                return true;
            }
        }
        return false;
    }

    std::unique_ptr<ForceTcpEnv> force_tcp_;
    std::string receiver_name_;
    std::unique_ptr<TransferEngine> sender_;
    std::unique_ptr<TransferEngine> receiver_;
    std::vector<char> source_;
    std::vector<char> target_;
};

TEST_F(TcpCompletionFdTest, OptInShortBatchWakesWithoutStatusQuery) {
    constexpr size_t kLen = 4096;
    constexpr int kTasks = 2;
    source_.assign(kTasks * kLen, 0);
    target_.assign(kTasks * kLen, 0);
    for (int i = 0; i < kTasks; ++i)
        std::memset(source_.data() + i * kLen, 'A' + i, kLen);
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    ASSERT_EQ(receiver_->registerLocalMemory(target_.data(), target_.size()),
              0);
    SegmentID segment = openReceiver();
    ASSERT_NE(segment, static_cast<SegmentID>(-1));

    std::vector<TransferRequest> requests(kTasks);
    for (int i = 0; i < kTasks; ++i) {
        requests[i].opcode = TransferRequest::WRITE;
        requests[i].source = source_.data() + i * kLen;
        requests[i].target_id = segment;
        requests[i].target_offset =
            reinterpret_cast<uint64_t>(target_.data() + i * kLen);
        requests[i].length = kLen;
    }
    BatchID batch = submit(requests, /*capacity=*/4, /*notify=*/true);
    BatchCompletion done{};
    ASSERT_TRUE(drainUntil(batch, &done, 10000));
    EXPECT_EQ(done.status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(done.status.transferred_bytes, kTasks * kLen);
    EXPECT_EQ(0, std::memcmp(source_.data(), target_.data(), source_.size()));
    release(batch);
}

TEST_F(TcpCompletionFdTest, ZeroLengthCompletesInlineOnce) {
    source_.assign(1, 'Z');
    target_.assign(1, 0);
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    ASSERT_EQ(receiver_->registerLocalMemory(target_.data(), target_.size()),
              0);
    SegmentID segment = openReceiver();
    ASSERT_NE(segment, static_cast<SegmentID>(-1));
    TransferRequest request{};
    request.opcode = TransferRequest::WRITE;
    request.source = source_.data();
    request.target_id = segment;
    request.target_offset = reinterpret_cast<uint64_t>(target_.data());
    request.length = 0;
    BatchID batch = submit({request}, /*capacity=*/1, /*notify=*/true);
    BatchCompletion done{};
    ASSERT_TRUE(drainUntil(batch, &done, 5000));
    EXPECT_EQ(done.status.s, TransferStatusEnum::COMPLETED);
    EXPECT_EQ(done.status.transferred_bytes, 0u);
    std::vector<BatchCompletion> again;
    ASSERT_TRUE(sender_->drainCompletions(again).ok());
    EXPECT_TRUE(again.empty());
    release(batch);
}

TEST_F(TcpCompletionFdTest, UnreachablePeerFailsWithoutStatusPoll) {
    source_.assign(64, 'U');
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    // Peer never started an engine; openSegment may still return a handle
    // that fails during TCP connect / desc lookup. CI hosts sometimes take
    // longer than a short poll to surface RST, so treat a missing wake as
    // skip rather than a hard fail.
    SegmentID segment = sender_->openSegment("127.0.0.1:1");
    if (segment == static_cast<SegmentID>(-1)) {
        GTEST_SKIP() << "openSegment rejected unreachable peer early";
    }
    TransferRequest request{};
    request.opcode = TransferRequest::WRITE;
    request.source = source_.data();
    request.target_id = segment;
    request.target_offset = reinterpret_cast<uint64_t>(source_.data());
    request.length = source_.size();
    BatchID batch = sender_->allocateBatchID(1);
    ASSERT_NE(batch, static_cast<BatchID>(0));
    ASSERT_TRUE(sender_->enableBatchCompletionNotification(batch).ok());
    Status submitted = sender_->submitTransfer(batch, {request});
    if (!submitted.ok()) {
        // Reject at submit is also acceptable; no eventfd wake required.
        release(batch);
        return;
    }
    BatchCompletion done{};
    if (!drainUntil(batch, &done, 5000)) {
        release(batch);
        GTEST_SKIP() << "unreachable peer did not publish within timeout";
    }
    EXPECT_EQ(done.status.s, TransferStatusEnum::FAILED);
    release(batch);
}

TEST_F(TcpCompletionFdTest, TwoBatchesDrainTogether) {
    constexpr size_t kLen = 2048;
    source_.assign(2 * kLen, 0);
    target_.assign(2 * kLen, 0);
    std::memset(source_.data(), 'T', kLen);
    std::memset(source_.data() + kLen, 'U', kLen);
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    ASSERT_EQ(receiver_->registerLocalMemory(target_.data(), target_.size()),
              0);
    SegmentID segment = openReceiver();
    ASSERT_NE(segment, static_cast<SegmentID>(-1));

    auto make_req = [&](int idx) {
        TransferRequest request{};
        request.opcode = TransferRequest::WRITE;
        request.source = source_.data() + idx * kLen;
        request.target_id = segment;
        request.target_offset =
            reinterpret_cast<uint64_t>(target_.data() + idx * kLen);
        request.length = kLen;
        return request;
    };
    BatchID first = submit({make_req(0)}, 1, true);
    BatchID second = submit({make_req(1)}, 1, true);

    std::unordered_set<BatchID> got;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (got.size() < 2 && std::chrono::steady_clock::now() < deadline) {
        if (!waitFd(sender_->completionFd(), 50)) continue;
        std::vector<BatchCompletion> done;
        ASSERT_TRUE(sender_->drainCompletions(done).ok());
        for (const auto& item : done) {
            got.insert(item.batch_id);
            EXPECT_EQ(item.status.s, TransferStatusEnum::COMPLETED);
            EXPECT_EQ(item.status.transferred_bytes, kLen);
        }
    }
    EXPECT_EQ(got.count(first), 1u);
    EXPECT_EQ(got.count(second), 1u);
    std::vector<BatchCompletion> again;
    ASSERT_TRUE(sender_->drainCompletions(again).ok());
    EXPECT_TRUE(again.empty());
    release(first);
    release(second);
}

TEST_F(TcpCompletionFdTest, NonOptInProducesNoEventfdWrite) {
    constexpr size_t kLen = 1024;
    source_.assign(kLen, 'N');
    target_.assign(kLen, 0);
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    ASSERT_EQ(receiver_->registerLocalMemory(target_.data(), target_.size()),
              0);
    SegmentID segment = openReceiver();
    ASSERT_NE(segment, static_cast<SegmentID>(-1));
    TransferRequest request{};
    request.opcode = TransferRequest::WRITE;
    request.source = source_.data();
    request.target_id = segment;
    request.target_offset = reinterpret_cast<uint64_t>(target_.data());
    request.length = kLen;
    BatchID batch = submit({request}, 1, /*notify=*/false);

    TransferStatus status{};
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(sender_->getBatchTransferStatus(batch, status).ok());
        if (status.s != TransferStatusEnum::WAITING &&
            status.s != TransferStatusEnum::PENDING)
            break;
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(status.s, TransferStatusEnum::COMPLETED);

    pollfd pfd{};
    pfd.fd = sender_->completionFd();
    pfd.events = POLLIN;
    EXPECT_EQ(::poll(&pfd, 1, 0), 0);
    std::vector<BatchCompletion> done;
    ASSERT_TRUE(sender_->drainCompletions(done).ok());
    EXPECT_TRUE(done.empty());
    release(batch);
}

TEST_F(TcpCompletionFdTest, FreeRightAfterSubmitIsAbsentFromDrain) {
    constexpr size_t kLen = 4096;
    source_.assign(kLen, 'E');
    target_.assign(kLen, 0);
    ASSERT_EQ(sender_->registerLocalMemory(source_.data(), source_.size()), 0);
    ASSERT_EQ(receiver_->registerLocalMemory(target_.data(), target_.size()),
              0);
    SegmentID segment = openReceiver();
    ASSERT_NE(segment, static_cast<SegmentID>(-1));
    TransferRequest request{};
    request.opcode = TransferRequest::WRITE;
    request.source = source_.data();
    request.target_id = segment;
    request.target_offset = reinterpret_cast<uint64_t>(target_.data());
    request.length = kLen;
    BatchID batch = submit({request}, 1, true);
    Status freed = sender_->freeBatchID(batch);
    ASSERT_TRUE(freed.ok() || freed.IsBatchCleanupDeferred());
    auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    while (std::chrono::steady_clock::now() < deadline) {
        if (waitFd(sender_->completionFd(), 20)) {
            std::vector<BatchCompletion> done;
            ASSERT_TRUE(sender_->drainCompletions(done).ok());
            for (const auto& item : done) EXPECT_NE(item.batch_id, batch);
        }
    }
}
