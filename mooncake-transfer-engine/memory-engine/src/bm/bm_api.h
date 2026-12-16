// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstdint>
#include <memory>
#include <optional>

namespace mooncake::bm {

using BmHandle = void *;
using ConfigStoreHandle = void *;

enum class BmMemoryType : uint32_t {
    LOCAL_DEVICE = 0,
    DEVICE = 2,
    HOST = 3,
};

enum class BmDataOpType : uint32_t {
    SDMA = 1U << 0,
    HOST_RDMA = 1U << 1,
    HOST_TCP = 1U << 2,
    DEVICE_RDMA = 1U << 3,
    HOST_URMA = 1U << 4,
    HOST_SHM = 1U << 5,
    DEVICE_URMA = 1U << 6,
};

enum class BmCopyType : uint32_t { AUTO = 9 };

enum class BmDeploymentMode : uint32_t { IN_PROCESS = 0, STANDALONE = 1 };

struct BmTlsConfig {
    static constexpr uint32_t PATH_SIZE = 256;
    bool tlsEnable;
    char caPath[PATH_SIZE];
    char crlPath[PATH_SIZE];
    char certPath[PATH_SIZE];
    char keyPath[PATH_SIZE];
    char keyPassPath[PATH_SIZE];
    char packagePath[PATH_SIZE];
    char decrypterLibPath[PATH_SIZE];
};

struct BmConfig {
    uint32_t initTimeout;
    uint32_t createTimeout;
    uint32_t controlOperationTimeout;
    bool startConfigStoreServer;
    bool startConfigStoreOnly;
    bool dynamicWorldSize;
    bool unifiedAddressSpace;
    bool autoRanking;
    uint32_t rankId;
    uint32_t flags;
    char hcomUrl[64];
    BmTlsConfig hcomTlsConfig;
    BmTlsConfig storeTlsConfig;
};

struct BmCreateOptions {
    uint64_t maxDramSize;
    uint64_t maxHbmSize;
    uint64_t localDRAMSize;
    uint64_t localHBMSize;
    BmDataOpType dataOpType;
    bool enable56BitsGva;
    uint32_t flags;
    char tag[32];
    char tagOpInfo[256];
    int dramShmFd;
    BmDeploymentMode deploymentMode;
};

struct BmBatchCopyParams {
    void **sources;
    void **destinations;
    const uint64_t *dataSizes;
    uint32_t batchSize;
    void *stream;
};

struct SmemLibraryCloser {
    void operator()(void *library) const;
};

using SmemLibrary = std::unique_ptr<void, SmemLibraryCloser>;

struct BmApi {
    static std::optional<BmApi> Load();

    int32_t (*ConfigInit)(BmConfig *) = nullptr;
    int32_t (*Init)(const char *, uint32_t, uint16_t,
                    const BmConfig *) = nullptr;
    void (*Uninit)(uint32_t) = nullptr;
    BmHandle (*Create)(uint32_t, const BmCreateOptions *) = nullptr;
    void (*Destroy)(BmHandle) = nullptr;
    int32_t (*Join)(BmHandle, uint32_t) = nullptr;
    int32_t (*Leave)(BmHandle, uint32_t) = nullptr;
    void *(*GetGvaByRank)(BmHandle, BmMemoryType, uint16_t) = nullptr;
    int32_t (*GvaToVa)(BmHandle, void *, BmMemoryType, void **) = nullptr;
    uint32_t (*GetLocalRank)() = nullptr;
    int32_t (*BatchCopy)(BmHandle, BmBatchCopyParams *, BmCopyType,
                         uint32_t) = nullptr;
    int32_t (*RegisterMemory)(BmHandle, uint64_t, uint64_t) = nullptr;
    int32_t (*UnregisterMemory)(BmHandle, uint64_t) = nullptr;

   private:
    BmApi() = default;
    SmemLibrary mLibrary;
};

struct ConfigStoreApi {
    static std::optional<ConfigStoreApi> Load();

    ConfigStoreHandle (*CreateServer)(const char *) = nullptr;
    void (*DestroyServer)(ConfigStoreHandle, const char *) = nullptr;

   private:
    ConfigStoreApi() = default;
    SmemLibrary mLibrary;
};

}  // namespace mooncake::bm
