// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "bm_api.h"
#include "memory_engine.h"

namespace mooncake::bm {
namespace {

constexpr char STORE_URL[] = "tcp://127.0.0.1:5124";
constexpr char OTHER_URL[] = "tcp://127.0.0.1:5125";
constexpr uint32_t WORLD_SIZE = 2;
constexpr uint32_t LOCAL_RANK = 1;
constexpr uint64_t GIB = 1ULL << 30;
constexpr int32_t ERROR_CODE = -1;

struct FakeMemFabric {
    BmCreateOptions options{};
    std::string hcomUrl;
    uint32_t worldSize = 0;
    uint16_t deviceId = 0;
    bool failLoad = false;
    bool failCreate = false;
    int32_t initResult = 0;
    int32_t joinResult = 0;
    int32_t leaveResult = 0;
    int32_t mappingResult = 0;
    int32_t copyResult = 0;
    int32_t registrationResult = 0;
    int initCalls = 0;
    int uninitCalls = 0;
    int destroyCalls = 0;
    int joinCalls = 0;
    int leaveCalls = 0;
    int mappingCalls = 0;
    int copyCalls = 0;
    int registrationCalls = 0;
    uint64_t address = 0;
    uint64_t size = 0;
    void *gva = nullptr;
    void *deviceVa = nullptr;
    uint16_t rank = 0;
    BmMemoryType type{};
    std::string serverUrl;
    int startCalls = 0;
    int stopCalls = 0;
};

FakeMemFabric gMf;

}  // namespace

// Resolve the BM and ConfigStore symbols from this executable through the
// production dlsym path, even on hosts with a real MemFabric installation.
extern "C" void *__real_dlopen(const char *, int);
extern "C" void *__wrap_dlopen(const char *name, int flags) {
    if (name && std::strcmp(name, "libmf_smem.so") == 0) {
        return __real_dlopen(gMf.failLoad ? "/dev/null" : nullptr, flags);
    }
    return __real_dlopen(name, flags);
}

extern "C" int32_t smem_bm_config_init(BmConfig *config) {
    config->startConfigStoreServer = true;
    return 0;
}

extern "C" int32_t smem_bm_init(const char *url, uint32_t worldSize,
                                uint16_t deviceId, const BmConfig *config) {
    EXPECT_STREQ(url, STORE_URL);
    EXPECT_FALSE(config->startConfigStoreServer);
    gMf.worldSize = worldSize;
    gMf.deviceId = deviceId;
    gMf.hcomUrl = config->hcomUrl;
    ++gMf.initCalls;
    return gMf.initResult;
}

extern "C" void smem_bm_uninit(uint32_t) { ++gMf.uninitCalls; }

extern "C" BmHandle smem_bm_create2(uint32_t, const BmCreateOptions *options) {
    gMf.options = *options;
    return gMf.failCreate ? nullptr : &gMf;
}

extern "C" void smem_bm_destroy(BmHandle handle) {
    EXPECT_EQ(handle, &gMf);
    ++gMf.destroyCalls;
}

extern "C" int32_t smem_bm_join(BmHandle handle, uint32_t) {
    EXPECT_EQ(handle, &gMf);
    ++gMf.joinCalls;
    return gMf.joinResult;
}

extern "C" int32_t smem_bm_leave(BmHandle handle, uint32_t) {
    EXPECT_EQ(handle, &gMf);
    ++gMf.leaveCalls;
    return gMf.leaveResult;
}

extern "C" uint32_t smem_bm_get_rank_id() { return LOCAL_RANK; }

extern "C" void *smem_bm_ptr_by_mem_type(BmHandle handle, BmMemoryType type,
                                         uint16_t rank) {
    EXPECT_EQ(handle, &gMf);
    gMf.type = type;
    gMf.rank = rank;
    return gMf.gva;
}

extern "C" int32_t smem_bm_gva_to_va(BmHandle handle, void *gva,
                                     BmMemoryType type, void **va) {
    EXPECT_EQ(handle, &gMf);
    EXPECT_EQ(gva, gMf.gva);
    EXPECT_EQ(type, BmMemoryType::LOCAL_DEVICE);
    ++gMf.mappingCalls;
    *va = gMf.deviceVa;
    return gMf.mappingResult;
}

extern "C" int32_t smem_bm_copy_batch(BmHandle handle,
                                      BmBatchCopyParams *params,
                                      BmCopyType type, uint32_t flags) {
    EXPECT_EQ(handle, &gMf);
    EXPECT_EQ(type, BmCopyType::AUTO);
    EXPECT_EQ(flags, 0U);
    EXPECT_EQ(params->stream, nullptr);
    ++gMf.copyCalls;
    if (gMf.copyResult != 0) {
        return gMf.copyResult;
    }
    for (uint32_t i = 0; i < params->batchSize; ++i) {
        std::copy_n(static_cast<const uint8_t *>(params->sources[i]),
                    params->dataSizes[i],
                    static_cast<uint8_t *>(params->destinations[i]));
    }
    return 0;
}

extern "C" int32_t smem_bm_register_user_mem(BmHandle handle, uint64_t address,
                                             uint64_t size) {
    EXPECT_EQ(handle, &gMf);
    ++gMf.registrationCalls;
    gMf.address = address;
    gMf.size = size;
    return gMf.registrationResult;
}

extern "C" int32_t smem_bm_unregister_user_mem(BmHandle handle,
                                               uint64_t address) {
    EXPECT_EQ(handle, &gMf);
    EXPECT_EQ(address, gMf.address);
    ++gMf.registrationCalls;
    return gMf.registrationResult;
}

extern "C" ConfigStoreHandle smem_config_store_create_server(const char *url) {
    ++gMf.startCalls;
    gMf.serverUrl = url;
    return gMf.failCreate ? nullptr : &gMf;
}

extern "C" void smem_config_store_destroy_server(ConfigStoreHandle handle,
                                                 const char *url) {
    EXPECT_EQ(handle, &gMf);
    EXPECT_EQ(gMf.serverUrl, url);
    ++gMf.stopCalls;
}

namespace {

class MemoryEngineTest : public ::testing::Test {
   protected:
    void SetUp() override {
        gMf = {};
        mConfig.storeUrl = STORE_URL;
        mConfig.worldSize = WORLD_SIZE;
    }

    void TearDown() override {
        mEngine.reset();
        MemoryEngineServer::Instance().Stop();
    }

    Status Create() { return MemoryEngine::Create(mConfig, mEngine); }

    MemoryEngineConfig mConfig;
    std::unique_ptr<MemoryEngine> mEngine;
};

TEST_F(MemoryEngineTest, RejectsInvalidConfigBeforeInitializingBm) {
    mConfig.storeUrl.clear();
    EXPECT_TRUE(Create().IsInvalidArgument());
    mConfig.storeUrl = std::string(STORE_URL) + '\0';
    EXPECT_TRUE(Create().IsInvalidArgument());
    mConfig.storeUrl = STORE_URL;
    mConfig.worldSize = 0;
    EXPECT_TRUE(Create().IsInvalidArgument());
    mConfig.worldSize = WORLD_SIZE;
    mConfig.hostMemSizeGiB = mConfig.maxHostMemSizeGiB + 1;
    EXPECT_TRUE(Create().IsInvalidArgument());
    mConfig.hostMemSizeGiB = 0;
    mConfig.deviceMemSizeGiB = mConfig.maxDeviceMemSizeGiB + 1;
    EXPECT_TRUE(Create().IsInvalidArgument());
    mConfig.deviceMemSizeGiB = 0;
    mConfig.transport = static_cast<MemoryEngineTransport>(-1);
    EXPECT_TRUE(Create().IsInvalidArgument());
    EXPECT_EQ(gMf.initCalls, 0);
    EXPECT_EQ(mEngine, nullptr);
}

TEST_F(MemoryEngineTest, PassesConfiguredWindowsAndContributionsToBm) {
    mConfig.worldSize = 1025;
    mConfig.deviceId = 3;
    mConfig.maxHostMemSizeGiB = 4096;
    mConfig.maxDeviceMemSizeGiB = 128;
    mConfig.hostMemSizeGiB = mConfig.maxHostMemSizeGiB;
    mConfig.deviceMemSizeGiB = 96;
    mConfig.transport = MemoryEngineTransport::DEVICE_RDMA;
    ASSERT_TRUE(Create().ok());
    EXPECT_EQ(gMf.worldSize, mConfig.worldSize);
    EXPECT_EQ(gMf.deviceId, mConfig.deviceId);
    EXPECT_EQ(gMf.hcomUrl, "tcp://127.0.0.1:7000");
    EXPECT_EQ(gMf.options.dataOpType, BmDataOpType::DEVICE_RDMA);
    EXPECT_EQ(gMf.options.maxDramSize, mConfig.maxHostMemSizeGiB * GIB);
    EXPECT_EQ(gMf.options.maxHbmSize, mConfig.maxDeviceMemSizeGiB * GIB);
    EXPECT_EQ(gMf.options.localDRAMSize, mConfig.hostMemSizeGiB * GIB);
    EXPECT_EQ(gMf.options.localHBMSize, mConfig.deviceMemSizeGiB * GIB);
    EXPECT_EQ(gMf.options.deploymentMode, BmDeploymentMode::IN_PROCESS);
}

TEST_F(MemoryEngineTest, ZeroContributionUsesReservedWindowsForGvaWidth) {
    constexpr uint32_t THRESHOLD_GIB = 32 * 1024;
    mConfig.maxHostMemSizeGiB = THRESHOLD_GIB / WORLD_SIZE;
    mConfig.maxDeviceMemSizeGiB = 0;
    ASSERT_TRUE(Create().ok());
    EXPECT_EQ(gMf.options.dataOpType, BmDataOpType::SDMA);
    EXPECT_EQ(gMf.options.localDRAMSize, 0U);
    EXPECT_EQ(gMf.options.localHBMSize, 0U);
    EXPECT_EQ(gMf.options.maxDramSize, mConfig.maxHostMemSizeGiB * GIB);
    EXPECT_EQ(gMf.options.maxHbmSize, 0U);
    EXPECT_FALSE(gMf.options.enable56BitsGva);
    mEngine.reset();

    mConfig.maxDeviceMemSizeGiB = 1;
    mConfig.transport = MemoryEngineTransport::DEVICE_URMA;
    ASSERT_TRUE(Create().ok());
    EXPECT_EQ(gMf.options.dataOpType, BmDataOpType::DEVICE_URMA);
    EXPECT_TRUE(gMf.hcomUrl.empty());
    EXPECT_TRUE(gMf.options.enable56BitsGva);
}

TEST_F(MemoryEngineTest, GvaWidthHandlesLargeWindowsWithoutOverflow) {
    // The combined window size in bytes would wrap to zero in uint64_t.
    mConfig.worldSize = 8;
    mConfig.maxHostMemSizeGiB = 1U << 31;
    mConfig.maxDeviceMemSizeGiB = 0;
    ASSERT_TRUE(Create().ok());
    EXPECT_TRUE(gMf.options.enable56BitsGva);
}

TEST_F(MemoryEngineTest, FailedCreateReleasesRuntimeForRetry) {
    gMf.failLoad = true;
    EXPECT_TRUE(Create().IsContext());
    EXPECT_EQ(gMf.initCalls, 0);
    gMf.failLoad = false;
    gMf.initResult = ERROR_CODE;
    EXPECT_TRUE(Create().IsContext());
    EXPECT_EQ(gMf.uninitCalls, 0);
    gMf.initResult = 0;
    gMf.failCreate = true;
    EXPECT_TRUE(Create().IsMemory());
    EXPECT_EQ(mEngine, nullptr);
    EXPECT_EQ(gMf.uninitCalls, 1);
    EXPECT_EQ(gMf.destroyCalls, 0);
    gMf.failCreate = false;
    EXPECT_TRUE(Create().ok());
}

TEST_F(MemoryEngineTest, SingleRuntimeCanBeRecreatedAfterDestruction) {
    ASSERT_TRUE(Create().ok());
    std::unique_ptr<MemoryEngine> other;
    EXPECT_TRUE(MemoryEngine::Create(mConfig, other).IsContext());
    EXPECT_EQ(other, nullptr);
    EXPECT_EQ(gMf.initCalls, 1);
    EXPECT_EQ(gMf.uninitCalls, 0);
    mEngine.reset();
    EXPECT_EQ(gMf.destroyCalls, 1);
    EXPECT_EQ(gMf.uninitCalls, 1);
    EXPECT_TRUE(Create().ok());
}

TEST_F(MemoryEngineTest, QueriesRankAndWindowsBeforeJoin) {
    ASSERT_TRUE(Create().ok());
    EXPECT_EQ(mEngine->GetLocalRank(), LOCAL_RANK);
    using Type = MemoryEngineMemType;
    void *gva = nullptr;
    EXPECT_TRUE(
        mEngine->GetGvaByRank(0, Type::HOST, nullptr).IsInvalidArgument());
    EXPECT_TRUE(mEngine->GetGvaByRank(WORLD_SIZE, Type::HOST, &gva)
                    .IsInvalidArgument());
    EXPECT_TRUE(mEngine->GetGvaByRank(0, static_cast<Type>(-1), &gva)
                    .IsInvalidArgument());
    EXPECT_TRUE(mEngine->GetGvaByRank(0, Type::HOST, &gva).IsMemory());

    uint8_t buffer{};
    gMf.gva = &buffer;
    ASSERT_TRUE(mEngine->GetGvaByRank(LOCAL_RANK, Type::HOST, &gva).ok());
    EXPECT_EQ(gva, &buffer);
    EXPECT_EQ(gMf.type, BmMemoryType::HOST);
    EXPECT_EQ(gMf.rank, LOCAL_RANK);
    ASSERT_TRUE(mEngine->GetGvaByRank(0, Type::DEVICE, &gva).ok());
    EXPECT_EQ(gMf.type, BmMemoryType::DEVICE);
    EXPECT_EQ(gMf.rank, 0U);
}

TEST_F(MemoryEngineTest, DeviceVaRequiresJoinedPoolAndValidPointers) {
    ASSERT_TRUE(Create().ok());
    uint8_t buffer{};
    void *va = nullptr;
    EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, &va).IsInvalidArgument());
    ASSERT_TRUE(mEngine->Join().ok());
    EXPECT_TRUE(mEngine->GetDeviceVa(nullptr, &va).IsInvalidArgument());
    EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, nullptr).IsInvalidArgument());
    ASSERT_TRUE(mEngine->Leave().ok());
    EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, &va).IsInvalidArgument());
    EXPECT_EQ(gMf.mappingCalls, 0);
}

TEST_F(MemoryEngineTest, DeviceVaTranslatesSdmaGvaAndReportsMappingFailures) {
    ASSERT_TRUE(Create().ok());
    ASSERT_TRUE(mEngine->Join().ok());
    uint8_t buffer{};
    uint8_t mapped{};
    gMf.gva = &buffer;
    void *va = nullptr;
    EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, &va).IsMemory());
    gMf.deviceVa = &mapped;
    gMf.mappingResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, &va).IsMemory());
    EXPECT_EQ(va, nullptr);

    gMf.mappingResult = 0;
    ASSERT_TRUE(mEngine->GetDeviceVa(&buffer, &va).ok());
    EXPECT_EQ(va, &mapped);
    EXPECT_EQ(gMf.mappingCalls, 3);
}

TEST_F(MemoryEngineTest, DeviceVaRejectsRdmaAndUrmaBeforeCallingBm) {
    for (auto transport : {MemoryEngineTransport::DEVICE_RDMA,
                           MemoryEngineTransport::DEVICE_URMA}) {
        mConfig.transport = transport;
        ASSERT_TRUE(Create().ok());
        ASSERT_TRUE(mEngine->Join().ok());
        uint8_t buffer{};
        void *va = nullptr;
        EXPECT_TRUE(mEngine->GetDeviceVa(&buffer, &va).IsNotImplemented());
        EXPECT_EQ(gMf.mappingCalls, 0);
        mEngine.reset();
    }
}

TEST_F(MemoryEngineTest, MembershipRetriesAndRejoinGateCopies) {
    ASSERT_TRUE(Create().ok());
    uint8_t src = 1;
    uint8_t dst = 0;
    const std::vector<MemoryEngineCopyEntry> batch{{&src, &dst, sizeof(src)}};
    EXPECT_TRUE(mEngine->Leave().ok());
    EXPECT_EQ(gMf.leaveCalls, 0);
    gMf.joinResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->Join().IsEndpoint());
    EXPECT_TRUE(mEngine->BatchCopy(batch).IsContext());
    EXPECT_EQ(gMf.copyCalls, 0);
    gMf.joinResult = 0;
    ASSERT_TRUE(mEngine->Join().ok());
    EXPECT_TRUE(mEngine->Join().ok());
    EXPECT_EQ(gMf.joinCalls, 2);

    gMf.leaveResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->Leave().IsEndpoint());
    EXPECT_TRUE(mEngine->BatchCopy(batch).ok());
    gMf.leaveResult = 0;
    ASSERT_TRUE(mEngine->Leave().ok());
    EXPECT_TRUE(mEngine->Leave().ok());
    EXPECT_EQ(gMf.leaveCalls, 2);
    EXPECT_TRUE(mEngine->BatchCopy(batch).IsContext());
    ASSERT_TRUE(mEngine->Join().ok());
    EXPECT_TRUE(mEngine->BatchCopy(batch).ok());
    EXPECT_EQ(gMf.joinCalls, 3);
    EXPECT_EQ(gMf.copyCalls, 2);
}

TEST_F(MemoryEngineTest, BatchCopyValidatesEveryEntryBeforeSubmitting) {
    ASSERT_TRUE(Create().ok());
    ASSERT_TRUE(mEngine->Join().ok());
    uint8_t src = 1;
    uint8_t dst = 0;
    const MemoryEngineCopyEntry valid{&src, &dst, sizeof(src)};
    EXPECT_TRUE(mEngine->BatchCopy({}).IsInvalidArgument());
    EXPECT_TRUE(
        mEngine->BatchCopy({valid, {nullptr, &dst, 1}}).IsInvalidArgument());
    EXPECT_TRUE(
        mEngine->BatchCopy({valid, {&src, nullptr, 1}}).IsInvalidArgument());
    EXPECT_TRUE(
        mEngine->BatchCopy({valid, {&src, &dst, 0}}).IsInvalidArgument());
    EXPECT_EQ(gMf.copyCalls, 0);
    EXPECT_EQ(dst, 0);
}

TEST_F(MemoryEngineTest, BatchCopyPreservesOffsetsLengthsAndReportsFailure) {
    ASSERT_TRUE(Create().ok());
    ASSERT_TRUE(mEngine->Join().ok());
    std::array<uint8_t, 6> src{1, 2, 3, 4, 5, 6};
    std::array<uint8_t, 6> dst{};
    const std::vector<MemoryEngineCopyEntry> batch{
        {src.data() + 1, dst.data() + 3, 3}, {src.data() + 4, dst.data(), 2}};
    gMf.copyResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->BatchCopy(batch).IsMemory());
    gMf.copyResult = 0;
    ASSERT_TRUE(mEngine->BatchCopy(batch).ok());
    const std::array<uint8_t, 6> expected{5, 6, 0, 2, 3, 4};
    EXPECT_EQ(dst, expected);
    EXPECT_EQ(gMf.copyCalls, 2);
}

TEST_F(MemoryEngineTest, ValidatesRegistrationRangeAndForwardsOriginalAddress) {
    ASSERT_TRUE(Create().ok());
    uint8_t buffer{};
    EXPECT_TRUE(mEngine->RegisterMemory(nullptr, 1).IsInvalidArgument());
    EXPECT_TRUE(mEngine->RegisterMemory(&buffer, 0).IsInvalidArgument());
    EXPECT_TRUE(
        mEngine->RegisterMemory(&buffer, std::numeric_limits<uint64_t>::max())
            .IsInvalidArgument());
    EXPECT_TRUE(mEngine->UnregisterMemory(nullptr).IsInvalidArgument());
    EXPECT_EQ(gMf.registrationCalls, 0);

    gMf.registrationResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->RegisterMemory(&buffer, sizeof(buffer)).IsMemory());
    gMf.registrationResult = 0;
    ASSERT_TRUE(mEngine->RegisterMemory(&buffer, sizeof(buffer)).ok());
    EXPECT_EQ(gMf.address, reinterpret_cast<uintptr_t>(&buffer));
    EXPECT_EQ(gMf.size, sizeof(buffer));
    gMf.registrationResult = ERROR_CODE;
    EXPECT_TRUE(mEngine->UnregisterMemory(&buffer).IsMemory());
    gMf.registrationResult = 0;
    EXPECT_TRUE(mEngine->UnregisterMemory(&buffer).ok());
    EXPECT_EQ(gMf.registrationCalls, 4);
}

TEST_F(MemoryEngineTest, DynamicAllocationIsNotImplemented) {
    ASSERT_TRUE(Create().ok());
    void *gva = nullptr;
    EXPECT_TRUE(mEngine->Allocate(GIB, MemoryEngineMemType::HOST, &gva)
                    .IsNotImplemented());
    EXPECT_EQ(gva, nullptr);
    uint8_t buffer{};
    EXPECT_TRUE(mEngine->Free(&buffer).IsNotImplemented());
}

TEST_F(MemoryEngineTest, ConfigStoreStartStopAndRetry) {
    auto &server = MemoryEngineServer::Instance();
    EXPECT_TRUE(server.Start("").IsInvalidArgument());
    EXPECT_TRUE(
        server.Start(std::string(STORE_URL) + '\0').IsInvalidArgument());
    EXPECT_EQ(gMf.startCalls, 0);
    gMf.failCreate = true;
    EXPECT_TRUE(server.Start(STORE_URL).IsEndpoint());
    EXPECT_EQ(gMf.stopCalls, 0);

    gMf.failCreate = false;
    ASSERT_TRUE(server.Start(STORE_URL).ok());
    EXPECT_EQ(gMf.serverUrl, STORE_URL);
    EXPECT_TRUE(server.Start(STORE_URL).ok());
    EXPECT_TRUE(server.Start(OTHER_URL).IsContext());
    EXPECT_EQ(gMf.startCalls, 2);
    server.Stop();
    server.Stop();
    EXPECT_EQ(gMf.stopCalls, 1);
    ASSERT_TRUE(server.Start(OTHER_URL).ok());
    EXPECT_EQ(gMf.serverUrl, OTHER_URL);
}

}  // namespace
}  // namespace mooncake::bm
