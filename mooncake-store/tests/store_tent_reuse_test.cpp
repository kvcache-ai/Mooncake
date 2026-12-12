#include <gtest/gtest.h>

#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "embedded_master.h"
#include "real_client.h"
#include "store_transfer_engine.h"
#include "tent/common/config.h"
#include "tent/transfer_engine.h"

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
    auto bad_engine = std::make_shared<tent::TransferEngine>(
        "/nonexistent/mooncake_tent_config_does_not_exist.json");
    ASSERT_FALSE(bad_engine->available());

    auto client = RealClient::create();
    auto res = client->setup_internal(
        "127.0.0.1:0", "P2PHANDSHAKE", 0, 16 << 20, "tcp", "", master_addr_,
        StoreTransferEngine::FromTent(bad_engine));
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(StoreTentReuseTest, TwoClientsTransferAcrossReusedNativeTentEngines) {
    auto writer_tent = CreateLoopbackTentEngine();
    auto reader_tent = CreateLoopbackTentEngine();
    ASSERT_TRUE(writer_tent->available());
    ASSERT_TRUE(reader_tent->available());

    // Writer uses positional setup_internal with StoreTransferEngine::FromTent.
    auto writer = RealClient::create();
    ASSERT_TRUE(writer
                    ->setup_internal(writer_tent->getSegmentName(),
                                     "P2PHANDSHAKE", 32 << 20, 16 << 20, "tcp",
                                     "", master_addr_,
                                     StoreTransferEngine::FromTent(writer_tent))
                    .has_value());

    // Reader uses ConfigDict overload with empty metadata_server.
    ConfigDict reader_cfg;
    reader_cfg[CONFIG_KEY_LOCAL_HOSTNAME] = reader_tent->getSegmentName();
    reader_cfg[CONFIG_KEY_GLOBAL_SEGMENT_SIZE] = "0";
    reader_cfg[CONFIG_KEY_LOCAL_BUFFER_SIZE] = std::to_string(16 << 20);
    reader_cfg[CONFIG_KEY_PROTOCOL] = "tcp";
    reader_cfg[CONFIG_KEY_MASTER_SERVER_ADDR] = master_addr_;

    auto reader = RealClient::create();
    ASSERT_TRUE(reader
                    ->setup_internal(reader_cfg,
                                     StoreTransferEngine::FromTent(reader_tent))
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

}  // namespace
}  // namespace mooncake::testing
