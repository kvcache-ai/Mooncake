// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <limits>
#include <new>
#include <utility>

#include <glog/logging.h>

#include "memory_engine_mf.h"

namespace mooncake::mf {
namespace {

constexpr uint64_t GIB = 1ULL << 30;
constexpr uint64_t GVA_56_BIT_THRESHOLD = 32ULL << 40;
constexpr uint32_t BM_ID = 0;

// BM uninitialization tears down every handle in the process.
std::atomic_flag gRuntimeOwned = ATOMIC_FLAG_INIT;

Status SetTransport(MemoryEngineTransport transport, BmDataOpType &op) {
    switch (transport) {
        case MemoryEngineTransport::DEVICE_SDMA:
            op = BmDataOpType::SDMA;
            break;
        case MemoryEngineTransport::DEVICE_RDMA:
            op = BmDataOpType::DEVICE_RDMA;
            break;
        case MemoryEngineTransport::DEVICE_URMA:
            op = BmDataOpType::DEVICE_URMA;
            break;
        default:
            return Status::InvalidArgument("Unknown MemoryEngine transport.");
    }
    return Status::OK();
}

Status BuildOptions(const MemoryEngineConfig &config,
                    BmCreateOptions &options) {
    if (config.storeUrl.empty() ||
        config.storeUrl.find('\0') != std::string::npos) {
        return Status::InvalidArgument("Invalid ConfigStore URL.");
    }
    if (config.worldSize == 0) {
        return Status::InvalidArgument("World size must be greater than zero.");
    }
    if (config.hostMemSizeGiB > config.maxHostMemSizeGiB ||
        config.deviceMemSizeGiB > config.maxDeviceMemSizeGiB) {
        return Status::InvalidArgument(
            "Local DRAM or HBM size exceeds its configured GVA window.");
    }

    options.maxDramSize = static_cast<uint64_t>(config.maxHostMemSizeGiB) * GIB;
    options.maxHbmSize =
        static_cast<uint64_t>(config.maxDeviceMemSizeGiB) * GIB;
    options.localDRAMSize = static_cast<uint64_t>(config.hostMemSizeGiB) * GIB;
    options.localHBMSize = static_cast<uint64_t>(config.deviceMemSizeGiB) * GIB;
    const auto perRankSize = options.maxDramSize + options.maxHbmSize;
    options.enable56BitsGva =
        perRankSize > GVA_56_BIT_THRESHOLD / config.worldSize;
    options.dramShmFd = -1;
    options.deploymentMode = BmDeploymentMode::IN_PROCESS;
    return SetTransport(config.transport, options.dataOpType);
}

Status InitRuntime(const BmApi &api, const MemoryEngineConfig &config) {
    BmConfig runtime{};
    const auto configRet = api.ConfigInit(&runtime);
    if (configRet != 0) {
        LOG(ERROR) << "BM config initialization failed, ret: " << configRet
                   << ".";
        return Status::Context("BM config initialization failed, ret: " +
                               std::to_string(configRet));
    }
    runtime.startConfigStoreServer = false;
    if (config.transport == MemoryEngineTransport::DEVICE_RDMA) {
        // AICPU RDMA reads the port from this URL and discovers the NPU IP.
        constexpr char DEFAULT_HCOM_URL[] = "tcp://127.0.0.1:7000";
        std::copy_n(DEFAULT_HCOM_URL, sizeof(DEFAULT_HCOM_URL),
                    runtime.hcomUrl);
    }
    if (gRuntimeOwned.test_and_set()) {
        return Status::Context("A MemoryEngine already owns the BM runtime.");
    }
    const auto ret = api.Init(config.storeUrl.c_str(), config.worldSize,
                              config.deviceId, &runtime);
    if (ret != 0) {
        gRuntimeOwned.clear();
        LOG(ERROR) << "BM initialization failed, device: " << config.deviceId
                   << ", world size: " << config.worldSize << ", ret: " << ret
                   << ".";
        return Status::Context("BM initialization failed, ret: " +
                               std::to_string(ret));
    }
    return Status::OK();
}

Status FillCopyDescriptors(const std::vector<MemoryEngineCopyEntry> &entries,
                           void **sources, void **destinations,
                           uint64_t *sizes) {
    for (std::size_t i = 0; i < entries.size(); ++i) {
        const auto &entry = entries[i];
        if (!entry.src || !entry.dst || entry.size == 0) {
            return Status::InvalidArgument("Invalid copy entry at index " +
                                           std::to_string(i));
        }
        // BM declares sources as void ** even though it only reads the buffers.
        sources[i] = const_cast<void *>(entry.src);
        destinations[i] = entry.dst;
        sizes[i] = entry.size;
    }
    return Status::OK();
}

}  // namespace

MemoryEngineMf::MemoryEngineMf(BmApi &&api, uint32_t worldSize)
    : mApi(std::move(api)), mWorldSize(worldSize) {}

Status MemoryEngineMf::Create(const MemoryEngineConfig &config,
                              std::unique_ptr<MemoryEngine> &engine) {
    BmCreateOptions options{};
    auto status = BuildOptions(config, options);
    if (!status.ok()) {
        return status;
    }
    auto api = BmApi::Load();
    if (!api) {
        return Status::Context("Failed to load the MemFabric BM API.");
    }
    status = InitRuntime(*api, config);
    if (!status.ok()) {
        return status;
    }

    std::unique_ptr<MemoryEngineMf> instance(
        new (std::nothrow) MemoryEngineMf(std::move(*api), config.worldSize));
    if (!instance) {
        api->Uninit(0);
        gRuntimeOwned.clear();
        return Status::Memory("Failed to allocate MemoryEngine.");
    }
    instance->mHandle = instance->mApi.Create(BM_ID, &options);
    if (!instance->mHandle) {
        LOG(ERROR) << "BM creation failed, device: " << config.deviceId
                   << ", host GiB: " << config.hostMemSizeGiB
                   << ", device GiB: " << config.deviceMemSizeGiB << ".";
        return Status::Memory("Failed to create the BM memory pool.");
    }
    instance->mSdma = config.transport == MemoryEngineTransport::DEVICE_SDMA;
    engine = std::move(instance);
    return Status::OK();
}

MemoryEngineMf::~MemoryEngineMf() {
    if (mHandle) {
        // BM destroys membership before releasing local memory.
        mApi.Destroy(mHandle);
    }
    mApi.Uninit(0);
    gRuntimeOwned.clear();
}

Status MemoryEngineMf::Join() {
    if (mJoined) {
        return Status::OK();
    }
    const auto ret = mApi.Join(mHandle, 0);
    if (ret != 0) {
        LOG(ERROR) << "BM join failed, rank: " << GetLocalRank()
                   << ", ret: " << ret << ".";
        return Status::Endpoint("BM join failed, ret: " + std::to_string(ret));
    }
    mJoined = true;
    return Status::OK();
}

Status MemoryEngineMf::Leave() {
    if (!mJoined) {
        return Status::OK();
    }
    const auto ret = mApi.Leave(mHandle, 0);
    if (ret != 0) {
        LOG(ERROR) << "BM leave failed, rank: " << GetLocalRank()
                   << ", ret: " << ret << ".";
        return Status::Endpoint("BM leave failed, ret: " + std::to_string(ret));
    }
    mJoined = false;
    return Status::OK();
}

Status MemoryEngineMf::GetGvaByRank(uint32_t rank, MemoryEngineMemType type,
                                    void **gva) const {
    if (!gva || rank >= mWorldSize) {
        return Status::InvalidArgument("Invalid GVA output or rank.");
    }
    BmMemoryType memType;
    switch (type) {
        case MemoryEngineMemType::HOST:
            memType = BmMemoryType::HOST;
            break;
        case MemoryEngineMemType::DEVICE:
            memType = BmMemoryType::DEVICE;
            break;
        default:
            return Status::InvalidArgument("Unknown memory type.");
    }
    *gva = mApi.GetGvaByRank(mHandle, memType, static_cast<uint16_t>(rank));
    if (!*gva) {
        return Status::Memory("BM GVA lookup failed for rank " +
                              std::to_string(rank));
    }
    return Status::OK();
}

Status MemoryEngineMf::GetDeviceVa(void *gva, void **deviceVa) const {
    if (!mJoined || !gva || !deviceVa) {
        return Status::InvalidArgument("Expected a joined pool and a GVA.");
    }
    if (!mSdma) {
        return Status::NotImplemented("BM device mapping unavailable.");
    }

    void *va = nullptr;
    const auto ret =
        mApi.GvaToVa(mHandle, gva, BmMemoryType::LOCAL_DEVICE, &va);
    if (ret != 0 || !va) {
        return Status::Memory("No device mapping for this BM address.");
    }
    *deviceVa = va;
    return Status::OK();
}

uint32_t MemoryEngineMf::GetLocalRank() const { return mApi.GetLocalRank(); }

Status MemoryEngineMf::BatchCopy(
    const std::vector<MemoryEngineCopyEntry> &entries) {
    if (!mJoined) {
        return Status::Context("Join the memory pool before copying.");
    }
    const auto count = entries.size();
    if (count == 0 || count > std::numeric_limits<uint32_t>::max()) {
        return Status::InvalidArgument("Invalid BM batch size.");
    }

    std::unique_ptr<void *[]> sources(new (std::nothrow) void *[count]);
    std::unique_ptr<void *[]> destinations(new (std::nothrow) void *[count]);
    std::unique_ptr<uint64_t[]> sizes(new (std::nothrow) uint64_t[count]);
    if (!sources || !destinations || !sizes) {
        return Status::Memory("Failed to allocate BM batch descriptors.");
    }
    const auto status = FillCopyDescriptors(entries, sources.get(),
                                            destinations.get(), sizes.get());
    if (!status.ok()) {
        return status;
    }

    BmBatchCopyParams params{sources.get(), destinations.get(), sizes.get(),
                             static_cast<uint32_t>(count), nullptr};
    const auto ret = mApi.BatchCopy(mHandle, &params, BmCopyType::AUTO, 0);
    if (ret != 0) {
        constexpr int LOG_INTERVAL = 100;
        LOG_EVERY_N(ERROR, LOG_INTERVAL)
            << "BM batch copy failed, rank: " << GetLocalRank()
            << ", batch size: " << count << ", ret: " << ret << ".";
        return Status::Memory("BM batch copy failed, ret: " +
                              std::to_string(ret));
    }
    return Status::OK();
}

Status MemoryEngineMf::RegisterMemory(void *addr, uint64_t size) {
    const auto base = reinterpret_cast<uintptr_t>(addr);
    if (!addr || size == 0 ||
        size > std::numeric_limits<uintptr_t>::max() - base) {
        return Status::InvalidArgument("Invalid memory registration range.");
    }

    const auto ret = mApi.RegisterMemory(mHandle, base, size);
    if (ret != 0) {
        LOG(ERROR) << "BM memory registration failed, rank: " << GetLocalRank()
                   << ", size: " << size << ", ret: " << ret << ".";
        return Status::Memory("BM memory registration failed, ret: " +
                              std::to_string(ret));
    }
    return Status::OK();
}

Status MemoryEngineMf::UnregisterMemory(void *addr) {
    if (!addr) {
        return Status::InvalidArgument(
            "Invalid memory unregistration address.");
    }

    const auto ret =
        mApi.UnregisterMemory(mHandle, reinterpret_cast<uintptr_t>(addr));
    if (ret != 0) {
        LOG(ERROR) << "BM memory unregistration failed, rank: "
                   << GetLocalRank() << ", ret: " << ret << ".";
        return Status::Memory("BM memory unregistration failed, ret: " +
                              std::to_string(ret));
    }
    return Status::OK();
}

Status MemoryEngineMf::Allocate(uint64_t, MemoryEngineMemType, void **) {
    return Status::NotImplemented("BM does not yet support Allocate.");
}

Status MemoryEngineMf::Free(void *) {
    return Status::NotImplemented("BM does not yet support Free.");
}

}  // namespace mooncake::mf
