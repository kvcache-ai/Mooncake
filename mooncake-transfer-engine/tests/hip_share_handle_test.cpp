// Copyright 2026 Mooncake Authors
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

#include <cstring>
#include <vector>

#include "transport/hip_transport/hip_share_handle.h"

using namespace mooncake;

namespace {

hip_share::Chunk makeChunk(uint64_t offset, uint64_t size, uint8_t fill) {
    hip_share::Chunk chunk;
    chunk.offset = offset;
    chunk.size = size;
    chunk.handle.assign(64, fill);
    return chunk;
}

}  // namespace

TEST(HipShareHandleTest, TypedRoundTrip) {
    hip_share::Descriptor desc;
    desc.kind = hip_share::Kind::kFabric;
    desc.owner_pid = 1234;
    desc.owner_device = 3;
    desc.ppod_id = "a674683c-423e-4398-91fe-4f132ece26fa";
    desc.vpod_id = 16;
    desc.chunks.push_back(makeChunk(0, 2ull << 30, 0x11));
    desc.chunks.push_back(makeChunk(2ull << 30, 2ull << 30, 0x22));
    desc.chunks.push_back(makeChunk(4ull << 30, 1ull << 21, 0x33));

    auto bytes = hip_share::encode(desc);
    EXPECT_NE(bytes.size(), hip_share::kLegacyIpcBytes);
    EXPECT_NE(bytes.size(), hip_share::kLegacyPosixFdBytes);

    hip_share::Descriptor out;
    ASSERT_TRUE(hip_share::decode(bytes, out));
    EXPECT_FALSE(out.legacy);
    EXPECT_EQ(out.kind, hip_share::Kind::kFabric);
    EXPECT_EQ(out.owner_pid, 1234);
    EXPECT_EQ(out.owner_device, 3);
    EXPECT_EQ(out.ppod_id, desc.ppod_id);
    EXPECT_EQ(out.vpod_id, 16u);
    ASSERT_EQ(out.chunks.size(), 3u);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(out.chunks[i].offset, desc.chunks[i].offset);
        EXPECT_EQ(out.chunks[i].size, desc.chunks[i].size);
        EXPECT_EQ(out.chunks[i].handle, desc.chunks[i].handle);
    }

    hip_share::Descriptor from_hex;
    ASSERT_TRUE(hip_share::decodeFromShmName(hip_share::encodeToShmName(desc),
                                             from_hex));
    EXPECT_EQ(from_hex.chunks.size(), 3u);
}

TEST(HipShareHandleTest, LegacyLayouts) {
    std::vector<uint8_t> ipc(64, 0xab);
    hip_share::Descriptor out;
    ASSERT_TRUE(hip_share::decode(ipc, out));
    EXPECT_TRUE(out.legacy);
    EXPECT_EQ(out.kind, hip_share::Kind::kIpc);
    ASSERT_EQ(out.chunks.size(), 1u);
    EXPECT_EQ(out.chunks[0].handle, ipc);

    int32_t fd_pid[2] = {17, 4242};
    std::vector<uint8_t> posix(sizeof(fd_pid));
    memcpy(posix.data(), fd_pid, sizeof(fd_pid));
    ASSERT_TRUE(hip_share::decode(posix, out));
    EXPECT_TRUE(out.legacy);
    EXPECT_EQ(out.kind, hip_share::Kind::kPosixFd);
    EXPECT_EQ(out.owner_pid, 4242);
}

TEST(HipShareHandleTest, RejectsMalformed) {
    hip_share::Descriptor desc;
    desc.kind = hip_share::Kind::kFabric;
    desc.chunks.push_back(makeChunk(0, 4096, 1));
    desc.chunks.push_back(makeChunk(4096, 4096, 2));
    auto good = hip_share::encode(desc);
    hip_share::Descriptor out;

    auto bad_magic = good;
    bad_magic[0] = 'X';
    EXPECT_FALSE(hip_share::decode(bad_magic, out));

    auto truncated = good;
    truncated.pop_back();
    EXPECT_FALSE(hip_share::decode(truncated, out));

    auto trailing = good;
    trailing.push_back(0);
    EXPECT_FALSE(hip_share::decode(trailing, out));

    desc.chunks[1].offset = 8192;  // gap between chunks
    EXPECT_FALSE(hip_share::decode(hip_share::encode(desc), out));

    EXPECT_FALSE(hip_share::decodeFromShmName("XYZ", out));
    EXPECT_FALSE(hip_share::decode(nullptr, 0, out));
}
