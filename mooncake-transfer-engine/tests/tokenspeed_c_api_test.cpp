// Copyright 2024 KVCache.AI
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

// TokenSpeed's C entry points between two engines in one process, over TCP
// on host memory: span and page transfers in both directions.

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "transfer_engine_tokenspeed.h"

namespace {

constexpr size_t kPage = 4096;
constexpr size_t kPages = 16;

struct EngineDeleter {
    void operator()(ts_mooncake_engine_t *engine) const {
        ts_mooncake_destroy(engine);
    }
};
using Engine = std::unique_ptr<ts_mooncake_engine_t, EngineDeleter>;

Engine create_engine() {
    return Engine(ts_mooncake_create("127.0.0.1", "P2PHANDSHAKE", "tcp", ""));
}

std::string segment_of(ts_mooncake_engine_t *engine) {
    return "127.0.0.1:" + std::to_string(ts_mooncake_rpc_port(engine));
}

uint64_t addr(const std::vector<uint8_t> &buffer, size_t offset = 0) {
    return reinterpret_cast<uint64_t>(buffer.data() + offset);
}

class TokenSpeedCApiTest : public ::testing::Test {
   protected:
    void SetUp() override {
        local_ = create_engine();
        peer_ = create_engine();
        ASSERT_NE(local_, nullptr);
        ASSERT_NE(peer_, nullptr);
        // Two fields, each a run of pages.
        local_buf_.assign(2 * kPages * kPage, 0);
        peer_buf_.assign(2 * kPages * kPage, 0);
        ASSERT_EQ(ts_mooncake_register(local_.get(), local_buf_.data(),
                                       local_buf_.size()),
                  0);
        ASSERT_EQ(ts_mooncake_register(peer_.get(), peer_buf_.data(),
                                       peer_buf_.size()),
                  0);
        target_ = segment_of(peer_.get());
    }

    void TearDown() override {
        if (local_) ts_mooncake_unregister(local_.get(), local_buf_.data());
        if (peer_) ts_mooncake_unregister(peer_.get(), peer_buf_.data());
    }

    void fill(std::vector<uint8_t> &buffer, uint8_t seed) {
        for (size_t i = 0; i < buffer.size(); ++i)
            buffer[i] = static_cast<uint8_t>(seed + i * 7 + i / kPage);
    }

    // Page-grid rows: {src_base, src_stride, dst_base, dst_stride, length}.
    std::vector<int64_t> grid_rows(const std::vector<uint8_t> &src,
                                   const std::vector<uint8_t> &dst) {
        std::vector<int64_t> rows;
        for (size_t f = 0; f < 2; ++f) {
            rows.push_back(static_cast<int64_t>(addr(src, f * kPages * kPage)));
            rows.push_back(kPage);
            rows.push_back(static_cast<int64_t>(addr(dst, f * kPages * kPage)));
            rows.push_back(kPage);
            rows.push_back(kPage);
        }
        return rows;
    }

    Engine local_, peer_;
    std::vector<uint8_t> local_buf_, peer_buf_;
    std::string target_;
};

TEST(TokenSpeedCApi, ReportsAbiVersion1) {
    EXPECT_EQ(ts_mooncake_abi_version(), 1);
}

TEST_F(TokenSpeedCApiTest, WriteAndReadSpans) {
    fill(local_buf_, 11);
    const std::vector<uint64_t> src = {addr(local_buf_, 0),
                                       addr(local_buf_, 3 * kPage)};
    const std::vector<uint64_t> dst = {addr(peer_buf_, 5 * kPage),
                                       addr(peer_buf_, 1 * kPage)};
    const std::vector<uint64_t> len = {kPage, 2 * kPage};
    ASSERT_EQ(ts_mooncake_write(local_.get(), target_.c_str(), src.data(),
                                dst.data(), len.data(), src.size()),
              0);
    EXPECT_EQ(
        std::memcmp(peer_buf_.data() + 5 * kPage, local_buf_.data(), kPage), 0);
    EXPECT_EQ(std::memcmp(peer_buf_.data() + 1 * kPage,
                          local_buf_.data() + 3 * kPage, 2 * kPage),
              0);

    // READ: peer sources into local destinations.
    fill(peer_buf_, 29);
    std::fill(local_buf_.begin(), local_buf_.end(), 0);
    const std::vector<uint64_t> rsrc = {addr(peer_buf_, 7 * kPage)};
    const std::vector<uint64_t> rdst = {addr(local_buf_, 2 * kPage)};
    const std::vector<uint64_t> rlen = {3 * kPage};
    ASSERT_EQ(ts_mooncake_read(local_.get(), target_.c_str(), rsrc.data(),
                               rdst.data(), rlen.data(), rsrc.size()),
              0);
    EXPECT_EQ(std::memcmp(local_buf_.data() + 2 * kPage,
                          peer_buf_.data() + 7 * kPage, 3 * kPage),
              0);
}

TEST_F(TokenSpeedCApiTest, WriteAndReadPagesInOneOrSeveralBatches) {
    const std::vector<int64_t> src_pages = {3, 0, 7, 12, 5};
    const std::vector<int64_t> dst_pages = {9, 14, 1, 2, 6};
    for (size_t max_batch : {size_t{0}, size_t{3}}) {
        SCOPED_TRACE("max_batch_size " + std::to_string(max_batch));
        fill(local_buf_, static_cast<uint8_t>(40 + max_batch));
        std::fill(peer_buf_.begin(), peer_buf_.end(), 0);
        auto rows = grid_rows(local_buf_, peer_buf_);
        ASSERT_EQ(ts_mooncake_write_pages(local_.get(), target_.c_str(),
                                          src_pages.data(), dst_pages.data(),
                                          src_pages.size(), rows.data(), 2,
                                          max_batch),
                  0);
        for (size_t f = 0; f < 2; ++f)
            for (size_t i = 0; i < src_pages.size(); ++i)
                EXPECT_EQ(
                    std::memcmp(
                        peer_buf_.data() + (f * kPages + dst_pages[i]) * kPage,
                        local_buf_.data() + (f * kPages + src_pages[i]) * kPage,
                        kPage),
                    0)
                    << "write field " << f << " page " << i;

        // READ: the peer's pages are the source, the local pages the
        // destination.
        fill(peer_buf_, static_cast<uint8_t>(90 + max_batch));
        std::fill(local_buf_.begin(), local_buf_.end(), 0);
        auto read_rows = grid_rows(peer_buf_, local_buf_);
        ASSERT_EQ(ts_mooncake_read_pages(local_.get(), target_.c_str(),
                                         src_pages.data(), dst_pages.data(),
                                         src_pages.size(), read_rows.data(), 2,
                                         max_batch),
                  0);
        for (size_t f = 0; f < 2; ++f)
            for (size_t i = 0; i < src_pages.size(); ++i)
                EXPECT_EQ(
                    std::memcmp(
                        local_buf_.data() + (f * kPages + dst_pages[i]) * kPage,
                        peer_buf_.data() + (f * kPages + src_pages[i]) * kPage,
                        kPage),
                    0)
                    << "read field " << f << " page " << i;
    }
}

TEST_F(TokenSpeedCApiTest, EmptyTransfersSucceed) {
    EXPECT_EQ(ts_mooncake_write(local_.get(), target_.c_str(), nullptr, nullptr,
                                nullptr, 0),
              0);
    EXPECT_EQ(ts_mooncake_write_pages(local_.get(), target_.c_str(), nullptr,
                                      nullptr, 0, nullptr, 0, 0),
              0);
}

// A peer that goes away after a successful transfer fails the next one and
// leaves the caller's engine usable, with the classic engine and with TENT.
TEST_F(TokenSpeedCApiTest, DeadPeerFailsAndEngineStaysUsable) {
    fill(local_buf_, 5);
    const std::vector<uint64_t> src = {addr(local_buf_)};
    const std::vector<uint64_t> dst = {addr(peer_buf_)};
    const std::vector<uint64_t> len = {kPage};
    ASSERT_EQ(ts_mooncake_write(local_.get(), target_.c_str(), src.data(),
                                dst.data(), len.data(), 1),
              0);

    ASSERT_EQ(ts_mooncake_unregister(peer_.get(), peer_buf_.data()), 0);
    peer_.reset();
    for (int attempt = 0; attempt < 2; ++attempt)
        EXPECT_NE(ts_mooncake_write(local_.get(), target_.c_str(), src.data(),
                                    dst.data(), len.data(), 1),
                  0);

    peer_ = create_engine();
    ASSERT_NE(peer_, nullptr);
    ASSERT_EQ(
        ts_mooncake_register(peer_.get(), peer_buf_.data(), peer_buf_.size()),
        0);
    std::fill(peer_buf_.begin(), peer_buf_.end(), 0);
    ASSERT_EQ(ts_mooncake_write(local_.get(), segment_of(peer_.get()).c_str(),
                                src.data(), dst.data(), len.data(), 1),
              0);
    EXPECT_EQ(std::memcmp(peer_buf_.data(), local_buf_.data(), kPage), 0);
}

TEST_F(TokenSpeedCApiTest, UnknownTargetFails) {
    fill(local_buf_, 3);
    const std::vector<uint64_t> src = {addr(local_buf_)};
    const std::vector<uint64_t> dst = {addr(peer_buf_)};
    const std::vector<uint64_t> len = {kPage};
    EXPECT_NE(ts_mooncake_write(local_.get(), "127.0.0.1:1", src.data(),
                                dst.data(), len.data(), 1),
              0);
}

}  // namespace
