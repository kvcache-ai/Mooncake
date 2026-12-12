// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <array>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <asio/ip/tcp.hpp>
#include <gtest/gtest.h>
#ifdef MEMORY_ENGINE_TEST_WITH_HYBM
#include <acl/acl.h>
#endif

#include "memory_engine_client.h"
#include "memory_engine_common.h"
#include "memory_engine_server.h"

namespace mooncake {
namespace tent {
namespace {

constexpr uint32_t WORLD_SIZE = 2;
constexpr char LOOPBACK[] = "127.0.0.1";

std::string LoopbackEndpoint() {
    asio::io_context context;
    asio::ip::tcp::acceptor listener(context,
                                     {asio::ip::address_v4::loopback(), 0});
    return std::string(LOOPBACK) + ":" +
           std::to_string(listener.local_endpoint().port());
}

TEST(MemoryEngineConfigTest, RejectsNullOutputAndDisabledClient) {
    Config config;
    std::unique_ptr<MemoryEngine> engine;
    EXPECT_TRUE(MemoryEngine::Create(config, nullptr).IsInvalidArgument());
    config.set(config_keys::CONFIG_ENABLED, false);
    EXPECT_TRUE(MemoryEngine::Create(config, &engine).IsNotImplemented());
    EXPECT_EQ(engine, nullptr);
}

TEST(MemoryEngineConfigTest, RejectsInvalidLayoutAndExplicitRank) {
    Config config;
    config.set(config_keys::CONFIG_SERVER_URL, LoopbackEndpoint());
    config.set(config_keys::CONFIG_WORLD_SIZE, WORLD_SIZE);
    std::unique_ptr<MemoryEngine> engine;
    EXPECT_TRUE(MemoryEngine::Create(config, &engine).IsInvalidArgument());
    config.set(config_keys::CONFIG_DEVICE_MEM_MAX_GIB, 0.5);
    EXPECT_TRUE(MemoryEngine::Create(config, &engine).IsInvalidArgument());
    constexpr uint64_t ONE_PIB_IN_GIB = 1ULL << 20;
    config.set(config_keys::CONFIG_DEVICE_MEM_MAX_GIB, ONE_PIB_IN_GIB);
    EXPECT_TRUE(MemoryEngine::Create(config, &engine).IsInvalidArgument());
    config.set(config_keys::CONFIG_DEVICE_MEM_MAX_GIB, 1);
    constexpr uint64_t HOST_GIB = 3;
    config.set(config_keys::CONFIG_HOST_MEM_MAX_GIB, HOST_GIB);
    Layout layout;
    ASSERT_TRUE(ReadLayout(config, layout).ok());
    EXPECT_EQ(layout.hostWindow, HOST_GIB * GIB);
    EXPECT_EQ(layout.deviceWindow, GIB);
    config.set(config_keys::CONFIG_AUTO_RANKING, false);
    config.set(config_keys::CONFIG_LOCAL_RANK, WORLD_SIZE);
    EXPECT_TRUE(MemoryEngine::Create(config, &engine).IsInvalidArgument());
    EXPECT_EQ(engine, nullptr);
}

class MemoryEngineServerTest : public ::testing::Test {
   protected:
    void SetUp() override {
        mEndpoint = LoopbackEndpoint();
        mConfig.set(config_keys::CONFIG_SERVER_URL, mEndpoint);
        mConfig.set(config_keys::CONFIG_CLIENT_HOST, LOOPBACK);
        mConfig.set(config_keys::CONFIG_WORLD_SIZE, WORLD_SIZE);
        mConfig.set(config_keys::CONFIG_DEVICE_MEM_MAX_GIB, 1);
        const auto started = mServer.Start(mConfig);
        ASSERT_TRUE(started.ok()) << started;
    }

    void TearDown() override { mServer.Stop(); }

    Status Register(MemoryEngineRpc &rpc, const RegisterRequest &request,
                    RegisterResponse &response) {
        json reply;
        CHECK_STATUS(Call(rpc, mEndpoint, MemoryRpc::Register,
                          EncodeRegisterRequest(request), reply));
        return DecodeRegisterResponse(reply, WORLD_SIZE, response);
    }

    Status JoinRank(MemoryEngineRpc &rpc, const std::string &id,
                    const std::string &callback) {
        RegisterResponse registration;
        CHECK_STATUS(
            Register(rpc, {id, {WORLD_SIZE, 0, GIB}, callback, std::nullopt},
                     registration));
        CHECK_STATUS(Call(rpc, mEndpoint, MemoryRpc::Confirm,
                          EncodeConfirmRequest({id, registration.rank})));
        return Call(rpc, mEndpoint, MemoryRpc::Join,
                    EncodeJoinRequest({id, id}));
    }

    MemoryEngineServer &mServer = MemoryEngineServer::Instance();
    Config mConfig;
    std::string mEndpoint;
};

TEST_F(MemoryEngineServerTest, StartIsIdempotentAndStopAllowsAnotherEndpoint) {
    EXPECT_TRUE(mServer.Start(mConfig).ok());
    Config other;
    other.set(config_keys::CONFIG_SERVER_URL, LoopbackEndpoint());
    EXPECT_TRUE(mServer.Start(other).IsInvalidEntry());
    mServer.Stop();
    mServer.Stop();
    EXPECT_TRUE(mServer.Start(other).ok());
}

TEST_F(MemoryEngineServerTest, RegistrationReplayAndRankReuse) {
    MemoryEngineRpc rpc;
    RegisterRequest first{"first", {WORLD_SIZE, 0, GIB}, mEndpoint, 0};
    RegisterResponse response, replay;
    ASSERT_TRUE(Register(rpc, first, response).ok());
    ASSERT_TRUE(Register(rpc, first, replay).ok());
    EXPECT_EQ(response.rank, 0U);
    EXPECT_EQ(replay.rank, response.rank);
    EXPECT_EQ(replay.gvaBase, response.gvaBase);

    RegisterRequest second{"second", first.layout, mEndpoint,
                           first.requestedRank};
    EXPECT_TRUE(Register(rpc, second, response).IsInvalidEntry());
    second.requestedRank.reset();
    ASSERT_TRUE(Register(rpc, second, response).ok());
    EXPECT_EQ(response.rank, 1U);
    RegisterRequest third{"third", first.layout, mEndpoint,
                          first.requestedRank};
    EXPECT_TRUE(Register(rpc, third, response).IsTooManyRequests());
    ASSERT_TRUE(Call(rpc, mEndpoint, MemoryRpc::Cancel,
                     EncodeCancelRequest({first.id, mEndpoint}))
                    .ok());
    ASSERT_TRUE(Register(rpc, third, response).ok());
    EXPECT_EQ(response.rank, 0U);
}

TEST_F(MemoryEngineServerTest,
       LateJoinSharesExistingRegionAfterPeerPreparation) {
    std::mutex mutex;
    std::vector<SharedPeer> received;
    MemoryEngineRpc callbacks;
    auto capture = [&](const json &payload, json &) {
        SharePeersRequest request;
        CHECK_STATUS(DecodeSharePeersRequest(payload, WORLD_SIZE, request));
        if (request.id == "joiner") {
            std::lock_guard lock(mutex);
            received.push_back(std::move(request.peers.front()));
        }
        return Status::OK();
    };
    ASSERT_TRUE(
        RegisterHandler(callbacks, MemoryRpc::SharePeers, capture).ok());
    uint16_t port = 0;
    ASSERT_TRUE(callbacks.Start(port).ok());
    const auto callback = std::string(LOOPBACK) + ":" + std::to_string(port);
    MemoryEngineRpc client;
    ASSERT_TRUE(JoinRank(client, "owner", callback).ok());
    const GvaRegion region{GIB, GIB};
    ASSERT_TRUE(Call(client, mEndpoint, MemoryRpc::PublishRegion,
                     EncodeRegionRequest({"owner", region}))
                    .ok());
    const auto joined = JoinRank(client, "joiner", callback);
    ASSERT_TRUE(joined.ok()) << joined;

    std::lock_guard lock(mutex);
    constexpr size_t PREPARE_AND_MAP_REQUESTS = 2;
    ASSERT_EQ(received.size(), PREPARE_AND_MAP_REQUESTS);
    EXPECT_EQ(received.front().segment, "owner");
    EXPECT_TRUE(received.front().regions.empty());
    EXPECT_EQ(received.back().generation, received.front().generation);
    EXPECT_EQ(received.back().segment, "owner");
    ASSERT_EQ(received.back().regions.size(), 1U);
    EXPECT_EQ(received.back().regions.front().address, region.address);
    EXPECT_EQ(received.back().regions.front().size, region.size);
}

#ifdef MEMORY_ENGINE_TEST_WITH_HYBM
class MemoryEngineDeviceTest : public MemoryEngineServerTest {
   protected:
    void SetUp() override {
        ASSERT_NO_FATAL_FAILURE(MemoryEngineServerTest::SetUp());
        if (!std::getenv("MF_PROTOCOL")) {
            GTEST_SKIP()
                << "Set MF_PROTOCOL to the MemFabric protocol for this device";
        }
        uint32_t count = 0;
        if (aclrtGetDeviceCount(&count) != ACL_SUCCESS || !count) {
            GTEST_SKIP() << "No accessible Ascend device";
        }
        ASSERT_EQ(aclInit(nullptr), ACL_SUCCESS);
        mInitialized = true;
        ASSERT_EQ(aclrtSetDevice(0), ACL_SUCCESS);
        mBound = true;
        const auto created = MemoryEngine::Create(mConfig, &mEngine);
        ASSERT_TRUE(created.ok()) << created;
    }

    void TearDown() override {
        mEngine.reset();
        if (mBound) {
            EXPECT_EQ(aclrtResetDevice(0), ACL_SUCCESS);
        }
        if (mInitialized) {
            EXPECT_EQ(aclFinalize(), ACL_SUCCESS);
        }
        MemoryEngineServerTest::TearDown();
    }

    std::unique_ptr<MemoryEngine> mEngine;
    bool mInitialized{};
    bool mBound{};
};

TEST_F(MemoryEngineDeviceTest, EmptyJoinLeaveAndRejoinPreserveFullWindow) {
    void *region = nullptr;
    constexpr auto type = MemoryEngineMemType::Device;
    EXPECT_TRUE(mEngine->Allocate(GIB, type, &region).IsInvalidEntry());
    ASSERT_TRUE(mEngine->Join().ok());
    ASSERT_TRUE(mEngine->Join().ok());
    ASSERT_TRUE(mEngine->Leave().ok());
    ASSERT_TRUE(mEngine->Leave().ok());
    EXPECT_TRUE(mEngine->Allocate(GIB, type, &region).IsInvalidEntry());
    ASSERT_TRUE(mEngine->Join().ok());
    EXPECT_TRUE(mEngine->Allocate(0, type, &region).IsInvalidArgument());
    EXPECT_TRUE(mEngine->Allocate(GIB + 1, type, &region).IsTooManyRequests());
    ASSERT_TRUE(mEngine->Allocate(GIB, type, &region).ok());
    ASSERT_NE(region, nullptr);
    EXPECT_TRUE(
        mEngine->Free(static_cast<uint8_t *>(region) + 1).IsInvalidArgument());
    ASSERT_TRUE(mEngine->Free(region).ok());
    EXPECT_TRUE(mEngine->Free(region).IsInvalidArgument());
    EXPECT_TRUE(mEngine->Leave().ok());
}

TEST_F(MemoryEngineDeviceTest, BatchCopyPreservesDataAndPerEntryResults) {
    constexpr std::array<uint8_t, 8> input{2, 7, 3, 1, 9, 5, 8, 4};
    std::array<uint8_t, input.size()> output{};
    ASSERT_TRUE(mEngine->Join().ok());
    void *region = nullptr;
    ASSERT_TRUE(mEngine
                    ->Allocate(input.size() + output.size(),
                               MemoryEngineMemType::Device, &region)
                    .ok());
    auto *target = static_cast<uint8_t *>(region) + input.size();
    ASSERT_EQ(aclrtMemcpy(region, input.size(), input.data(), input.size(),
                          ACL_MEMCPY_HOST_TO_DEVICE),
              ACL_SUCCESS);
    ASSERT_EQ(aclrtMemcpy(target, output.size(), output.data(), output.size(),
                          ACL_MEMCPY_HOST_TO_DEVICE),
              ACL_SUCCESS);

    const auto *controlGva = reinterpret_cast<const void *>(uintptr_t{1});
    const std::vector<MemoryEngineCopyEntry> entries{
        {controlGva, target, input.size()},
        {region, target, input.size()},
        {region, nullptr, input.size()}};
    std::vector<int32_t> results;
    EXPECT_TRUE(mEngine->BatchCopy({}, &results).IsInvalidArgument());
    EXPECT_TRUE(mEngine->BatchCopy(entries, nullptr).IsInvalidArgument());
    const auto copied = mEngine->BatchCopy(entries, &results);
    ASSERT_TRUE(copied.ok()) << copied;
    constexpr auto invalid =
        static_cast<int32_t>(MemoryEngineCopyResult::InvalidArgument);
    constexpr auto ok = static_cast<int32_t>(MemoryEngineCopyResult::Ok);
    EXPECT_EQ(results, (std::vector<int32_t>{invalid, ok, invalid}));
    ASSERT_EQ(aclrtMemcpy(output.data(), output.size(), target, output.size(),
                          ACL_MEMCPY_DEVICE_TO_HOST),
              ACL_SUCCESS);
    EXPECT_EQ(output, input);
    EXPECT_TRUE(mEngine->Leave().ok());
}
#endif

}  // namespace
}  // namespace tent
}  // namespace mooncake
