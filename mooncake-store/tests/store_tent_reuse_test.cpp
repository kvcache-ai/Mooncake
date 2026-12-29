#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "embedded_master.h"
#include "real_client.h"
#include "tent/common/config.h"
#include "tent/transfer_engine.h"
#include "transfer_engine.h"

namespace mooncake::testing {
namespace {

std::shared_ptr<tent::TransferEngine> CreateLoopbackTentEngine() {
    auto config = std::make_shared<tent::Config>();
    config->set("metadata_type", "p2p");
    config->set("rpc_server_address", "127.0.0.1");
    config->set("rpc_server_port", 0);
    config->set("transports/rdma/enable", false);
    config->set("transports/tcp/enable", true);
    config->set("transports/gds/enable", false);
    config->set("transports/shm/enable", false);
    config->set("transports/nvlink/enable", false);
    config->set("transports/mnnvl/enable", false);
    return std::make_shared<tent::TransferEngine>(config);
}

class StoreTentReuseTest : public ::testing::Test {
   protected:
    void SetUp() override {
        ASSERT_TRUE(master_.Start({}));
        master_addr_ = master_.master_address();
    }

    void TearDown() override { master_.Stop(); }

    EmbeddedMaster master_;
    std::string master_addr_;
};

TEST_F(StoreTentReuseTest, RejectsUnavailableTentEngine) {
    EXPECT_EQ(TransferEngine::FromTent(nullptr), nullptr);

    auto bad_engine = std::make_shared<tent::TransferEngine>(
        "/nonexistent/mooncake_tent_config_does_not_exist.json");
    ASSERT_FALSE(bad_engine->available());
    auto wrapped = TransferEngine::FromTent(bad_engine);
    ASSERT_NE(wrapped, nullptr);
    EXPECT_FALSE(wrapped->available());

    auto client = RealClient::create();
    auto res =
        client->setup_internal("127.0.0.1:0", "P2PHANDSHAKE", 0, 16 << 20,
                               "tcp", "", master_addr_, wrapped);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StoreTentReuseTest, TwoClientsTransferAcrossReusedNativeTentEngines) {
    auto writer_tent = CreateLoopbackTentEngine();
    auto reader_tent = CreateLoopbackTentEngine();
    ASSERT_TRUE(writer_tent->available());
    ASSERT_TRUE(reader_tent->available());

    // Writer uses positional setup_internal with TransferEngine::FromTent.
    auto writer = RealClient::create();
    ASSERT_TRUE(writer
                    ->setup_internal(writer_tent->getSegmentName(),
                                     "P2PHANDSHAKE", 32 << 20, 16 << 20, "tcp",
                                     "", master_addr_,
                                     TransferEngine::FromTent(writer_tent))
                    .has_value());

    // Reader uses ConfigDict overload with empty metadata_server.
    ConfigDict reader_cfg;
    reader_cfg[CONFIG_KEY_LOCAL_HOSTNAME] = reader_tent->getSegmentName();
    reader_cfg[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = "0";
    reader_cfg[CONFIG_KEY_LOCAL_BUFFER_SIZE] = std::to_string(16 << 20);
    reader_cfg[CONFIG_KEY_PROTOCOL] = "tcp";
    reader_cfg[CONFIG_KEY_MASTER_SERVER_ADDR] = master_addr_;

    auto reader = RealClient::create();
    ASSERT_TRUE(
        reader
            ->setup_internal(reader_cfg, TransferEngine::FromTent(reader_tent))
            .has_value());

    const std::string key = "tent-reuse-cross-client-key";
    const std::string payload = "hello from native reused TENT engine";
    ASSERT_EQ(
        writer->put(key, std::span<const char>(payload.data(), payload.size())),
        0);

    // Pre-register a caller-owned buffer directly on reader_tent before Store
    // also registers it, mirroring a serving engine sharing KV buffers with
    // Mooncake Store.
    std::vector<char> dst(4096, 0);
    ASSERT_TRUE(reader_tent->registerLocalMemory(dst.data(), dst.size()).ok());
    ASSERT_EQ(reader->register_buffer(dst.data(), dst.size()), 0);

    const int64_t bytes_read = reader->get_into(key, dst.data(), dst.size());
    ASSERT_EQ(bytes_read, static_cast<int64_t>(payload.size()));
    EXPECT_EQ(std::string(dst.data(), payload.size()), payload);

    // Exercise ranged scatter read path on native TENT.
    std::vector<char> range_dst(4096, 0);
    ASSERT_EQ(reader->register_buffer(range_dst.data(), range_dst.size()), 0);
    auto range_res = reader->get_into_ranges({range_dst.data()}, {{key}},
                                             {{{0}}}, {{{6}}}, {{{4}}});
    ASSERT_EQ(range_res.size(), 1u);
    ASSERT_EQ(range_res[0].size(), 1u);
    ASSERT_EQ(range_res[0][0].size(), 1u);
    EXPECT_EQ(range_res[0][0][0], 4);
    EXPECT_EQ(std::string(range_dst.data(), 4), "from");

    ASSERT_EQ(reader->unregister_buffer(range_dst.data()), 0);
    ASSERT_EQ(reader->unregister_buffer(dst.data()), 0);

    ASSERT_TRUE(reader->tearDownAll_internal().has_value());
    ASSERT_TRUE(writer->tearDownAll_internal().has_value());

    // Both injected TENT engines must remain alive after Store teardown, and
    // reader_tent's own registration refcount must still be live.
    EXPECT_TRUE(reader_tent->available());
    EXPECT_TRUE(writer_tent->available());
    EXPECT_TRUE(
        reader_tent->unregisterLocalMemory(dst.data(), dst.size()).ok());
}

TEST_F(StoreTentReuseTest, RejectsUninitializedClassicEngine) {
    auto uninit_classic = std::make_shared<TransferEngine>(false);
    EXPECT_FALSE(uninit_classic->available());

    auto client = RealClient::create();
    auto res =
        client->setup_internal("127.0.0.1:0", "P2PHANDSHAKE", 0, 16 << 20,
                               "tcp", "", master_addr_, uninit_classic);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StoreTentReuseTest,
       UnregisterPreservesExternalSameAddressDifferentLength) {
    auto tent_engine = CreateLoopbackTentEngine();
    ASSERT_TRUE(tent_engine->available());

    auto client = RealClient::create();
    ASSERT_TRUE(client
                    ->setup_internal(tent_engine->getSegmentName(),
                                     "P2PHANDSHAKE", 0, 16 << 20, "tcp", "",
                                     master_addr_,
                                     TransferEngine::FromTent(tent_engine))
                    .has_value());

    // External caller registers 8 KiB, while Store registers a 4 KiB prefix
    // at the same base address. Unregistering Store's 4 KiB entry must not
    // remove the external 8 KiB registration.
    std::vector<char> shared_buf(8192, 0);
    ASSERT_TRUE(tent_engine->registerLocalMemory(shared_buf.data(), 8192).ok());
    ASSERT_EQ(client->register_buffer(shared_buf.data(), 4096), 0);
    ASSERT_EQ(client->unregister_buffer(shared_buf.data()), 0);

    // Store's 4 KiB registration should be gone, while the caller's 8 KiB
    // registration must still be present in the local segment and unregister
    // cleanly.
    const uint64_t base = reinterpret_cast<uint64_t>(shared_buf.data());
    tent::SegmentInfo info;
    ASSERT_TRUE(tent_engine->getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    bool found_4k = false;
    bool found_8k = false;
    for (const auto& buf : info.buffers) {
        if (buf.base == base && buf.length == 4096) found_4k = true;
        if (buf.base == base && buf.length == 8192) found_8k = true;
    }
    EXPECT_FALSE(found_4k);
    EXPECT_TRUE(found_8k);

    // Also verify a user buffer registered via Store without an explicit
    // unregister_buffer() call is cleaned up on Store teardown.
    std::vector<char> auto_cleanup_buf(4096, 0);
    ASSERT_EQ(client->register_buffer(auto_cleanup_buf.data(),
                                      auto_cleanup_buf.size()),
              0);

    ASSERT_TRUE(client->tearDownAll_internal().has_value());
    ASSERT_TRUE(tent_engine->getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    const uint64_t auto_base =
        reinterpret_cast<uint64_t>(auto_cleanup_buf.data());
    bool found_auto = false;
    found_8k = false;
    for (const auto& buf : info.buffers) {
        if (buf.base == auto_base && buf.length == auto_cleanup_buf.size()) {
            found_auto = true;
        }
        if (buf.base == base && buf.length == 8192) found_8k = true;
    }
    EXPECT_FALSE(found_auto);
    EXPECT_TRUE(found_8k);

    EXPECT_TRUE(
        tent_engine->unregisterLocalMemory(shared_buf.data(), 8192).ok());
    ASSERT_TRUE(tent_engine->getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(info.buffers.empty());
}

TEST_F(StoreTentReuseTest, TeardownUnregistersSegmentWhenMasterUnavailable) {
    auto writer_tent = CreateLoopbackTentEngine();
    ASSERT_TRUE(writer_tent->available());

    auto writer = RealClient::create();
    ASSERT_TRUE(writer
                    ->setup_internal(writer_tent->getSegmentName(),
                                     "P2PHANDSHAKE", 32 << 20, 16 << 20, "tcp",
                                     "", master_addr_,
                                     TransferEngine::FromTent(writer_tent))
                    .has_value());

    // Hold an extra shared_ptr<Client> across tearDownAll_internal() so
    // Client::~Client() is deferred, and stop the master so Master
    // UnmountSegment fails. Teardown must still explicitly unmount and locally
    // unregister mounted segments on the surviving external TENT engine before
    // RealClient frees segment backing memory.
    auto extra_client_ref = writer->client_;
    ASSERT_NE(extra_client_ref, nullptr);
    master_.Stop();
    ASSERT_TRUE(writer->tearDownAll_internal().has_value());
    EXPECT_TRUE(writer_tent->available());
    tent::SegmentInfo info;
    ASSERT_TRUE(writer_tent->getSegmentInfo(LOCAL_SEGMENT_ID, info).ok());
    EXPECT_TRUE(info.buffers.empty());
    extra_client_ref.reset();
}

TEST_F(StoreTentReuseTest, RejectsRpcOnlyWithNonZeroDataBuffers) {
    auto tent_engine = CreateLoopbackTentEngine();
    ASSERT_TRUE(tent_engine->available());

    ConfigDict cfg;
    cfg[CONFIG_KEY_LOCAL_HOSTNAME] = tent_engine->getSegmentName();
    cfg[CONFIG_KEY_PROTOCOL] = "rpc_only";
    cfg[CONFIG_KEY_MASTER_SERVER_ADDR] = master_addr_;

    auto client = RealClient::create();
    auto res =
        client->setup_internal(cfg, TransferEngine::FromTent(tent_engine));
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);

    // Zero-buffer rpc_only succeeds, but dynamic segment mounting and buffer
    // registration must fail cleanly rather than dereferencing null TE.
    cfg[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = "0";
    cfg[CONFIG_KEY_LOCAL_BUFFER_SIZE] = "0";
    ASSERT_TRUE(
        client->setup_internal(cfg, TransferEngine::FromTent(tent_engine))
            .has_value());
    std::vector<char> buf(4096, 0);
    EXPECT_EQ(client->register_buffer(buf.data(), buf.size()),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_FALSE(client->client_->MountSegment(buf.data(), buf.size(), "tcp")
                     .has_value());
    ASSERT_TRUE(client->tearDownAll_internal().has_value());
}

}  // namespace
}  // namespace mooncake::testing
