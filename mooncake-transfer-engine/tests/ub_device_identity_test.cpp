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

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "common.h"
#include "error.h"
#include "topology.h"
#include "transfer_metadata.h"
#include "transport/kunpeng_transport/ub_transport.h"

namespace mooncake {
namespace {

// mock_urma only exposes "mock_urma_device", so any other name fails to
// initialize.
constexpr char kBadDevice[] = "ub_missing";
constexpr char kGoodDevice[] = "mock_urma_device";

// #6053: the failed device is listed first, so the healthy one keeps topology
// index 1 while it is the only entry (slot 0) in context_list_.
TEST(UbDeviceIdentityTest, FailedDeviceKeepsHandshakeAndTransferAligned) {
    auto topology = std::make_shared<Topology>();
    ASSERT_EQ(topology->parse(
                  R"({"cpu:0": [["ub_missing", "mock_urma_device"], []]})"),
              0);

    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    TransferMetadata::RpcMetaDesc rpc_meta{};
    rpc_meta.ip_or_host_name = "127.0.0.1";
    rpc_meta.rpc_port = 0;
    rpc_meta.sockfd = -1;
    std::string server_name = "127.0.0.1:0";
    ASSERT_EQ(metadata->addRpcMetaEntry(server_name, rpc_meta), 0);

    UbTransport transport;
    ASSERT_EQ(transport.install(server_name, metadata, topology), 0);
    auto local_desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(local_desc, nullptr);
    ASSERT_EQ(local_desc->topology.getHcaList().size(), 2u);
    ASSERT_EQ(local_desc->devices.size(), 1u);

    // Passive handshake: the healthy device resolves, the failed one is
    // rejected with a reason.
    TransferMetadata::HandShakeDesc peer, reply;
    peer.local_nic_path = MakeNicPath(server_name, kGoodDevice);
    peer.peer_nic_path = MakeNicPath(server_name, kGoodDevice);
    peer.jetty_num = {1};
    EXPECT_EQ(transport.onSetupConnections(peer, reply), 0);
    EXPECT_EQ(reply.local_nic_path, MakeNicPath(server_name, kGoodDevice));

    TransferMetadata::HandShakeDesc bad_reply;
    peer.peer_nic_path = MakeNicPath(server_name, kBadDevice);
    EXPECT_EQ(transport.onSetupConnections(peer, bad_reply),
              ERR_INVALID_ARGUMENT);
    EXPECT_FALSE(bad_reply.reply_msg.empty());

    // Local transfer is routed through slot 0.
    std::vector<uint8_t> buf(4096, 0x5A);
    ASSERT_EQ(transport.registerLocalMemory(buf.data(), buf.size(), "cpu:0",
                                            true, true),
              0);
    auto batch_id = transport.allocateBatchID(1);
    Transport::TransferRequest req;
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = buf.size();
    ASSERT_TRUE(transport.submitTransfer(batch_id, {req}).ok());

    Transport::TransferStatus status{};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    do {
        ASSERT_TRUE(transport.getTransferStatus(batch_id, 0, status).ok());
        if (status.s != Transport::WAITING) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    } while (std::chrono::steady_clock::now() < deadline);
    EXPECT_EQ(status.s, Transport::COMPLETED);
    EXPECT_TRUE(transport.freeBatchID(batch_id).ok());
    EXPECT_EQ(transport.unregisterLocalMemory(buf.data(), false), 0);
}

TEST(UbDeviceIdentityTest, RejectsMalformedSegmentBeforePosting) {
    auto topology = std::make_shared<Topology>();
    ASSERT_EQ(topology->parse(R"({"cpu:0": [["mock_urma_device"], []]})"), 0);
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    TransferMetadata::RpcMetaDesc rpc{};
    rpc.ip_or_host_name = "127.0.0.1";
    rpc.rpc_port = 0;
    rpc.sockfd = -1;
    std::string name = "127.0.0.1:0";
    ASSERT_EQ(metadata->addRpcMetaEntry(name, rpc), 0);
    std::vector<uint8_t> buf(4096);
    UbTransport transport;
    ASSERT_EQ(transport.install(name, metadata, topology), 0);
    ASSERT_EQ(transport.registerLocalMemory(buf.data(), buf.size(), "cpu:0",
                                            true, true),
              0);
    auto desc = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    ASSERT_NE(desc, nullptr);
    ASSERT_EQ(desc->buffers.size(), 1u);
    ASSERT_EQ(desc->buffers[0].tseg.size(), 1u);
    auto& encoded = desc->buffers[0].tseg[0];
    const auto valid = encoded;
    ASSERT_GT(valid.size(), 2u);
    Transport::TransferRequest req{};
    req.opcode = Transport::TransferRequest::WRITE;
    req.source = buf.data();
    req.target_id = LOCAL_SEGMENT_ID;
    req.target_offset = reinterpret_cast<uint64_t>(buf.data());
    req.length = 1;
    // Invalid descriptors must settle synchronously, without a worker post.
    for (const auto& bad :
         {valid + "00", valid.substr(2), valid.substr(1), "G" + valid.substr(1),
          valid.substr(0, valid.size() - 1) + "!"}) {
        encoded = bad;
        auto batch = transport.allocateBatchID(1);
        ASSERT_TRUE(transport.submitTransfer(batch, {req}).ok());
        Transport::TransferStatus status{};
        ASSERT_TRUE(transport.getTransferStatus(batch, 0, status).ok());
        ASSERT_EQ(status.s, Transport::FAILED);
        EXPECT_EQ(status.transferred_bytes, 0u);
        EXPECT_TRUE(transport.freeBatchID(batch).ok());
    }
    encoded = valid;
    EXPECT_EQ(transport.unregisterLocalMemory(buf.data(), false), 0);
}

TEST(UbDeviceIdentityTest, SelectDeviceMapsByNameAndSkipsMissingSegments) {
    TransferMetadata::SegmentDesc desc;
    desc.protocol = "ub";
    ASSERT_EQ(desc.topology.parse(R"({"cpu:0": [["ub0", "ub1"], []]})"), 0);
    // Slots are in the opposite order to the topology indexes.
    desc.devices.resize(2);
    desc.devices[0].name = "ub1";
    desc.devices[1].name = "ub0";
    TransferMetadata::BufferDesc buffer;
    buffer.name = "cpu:0";
    buffer.addr = 0x10000;
    buffer.length = 4096;
    buffer.tseg = {"AABB", "CCDD"};
    desc.buffers.push_back(buffer);

    int buffer_id = -1, device_id = -1;
    auto select = [&](const char* hint, int retry_cnt) {
        buffer_id = device_id = -1;
        return UbTransport::selectDevice(&desc, 0x10000, 1024, hint, buffer_id,
                                         device_id, retry_cnt);
    };

    ASSERT_EQ(select("ub0", 0), 0);
    EXPECT_EQ(device_id, 1);
    ASSERT_EQ(select("ub1", 0), 0);
    EXPECT_EQ(device_id, 0);

    // ub0 has no segment: every attempt lands on ub1, even when hinted.
    desc.buffers[0].tseg = {"AABB", ""};
    for (int retry_cnt = 0; retry_cnt < 4; ++retry_cnt) {
        ASSERT_EQ(select("", retry_cnt), 0);
        EXPECT_EQ(device_id, 0);
        ASSERT_EQ(select("ub0", retry_cnt), 0);
        EXPECT_EQ(device_id, 0);
    }

    desc.buffers[0].tseg = {"", ""};
    EXPECT_EQ(select("", 0), ERR_ADDRESS_NOT_REGISTERED);
}

}  // namespace
}  // namespace mooncake
