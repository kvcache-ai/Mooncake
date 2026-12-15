// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <random>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>

#include <glog/logging.h>

#include "tent/common/utils/ip.h"
#include "tent/transfer_engine.h"
#include "memory_engine_common.h"
#include "memory_engine_client.h"

namespace mooncake {
namespace tent {
namespace {

constexpr uint64_t BATCH_COPY_TIMEOUT_MS = 30000;
constexpr int REGISTRATION_ID_WORDS = 4;
// MemFabric peer preparation uses this reserved address and size through TENT.
constexpr uintptr_t MEMFABRIC_PEER_CONTROL_GVA = 1;
constexpr size_t MEMFABRIC_PEER_CONTROL_SIZE = 1;
#ifdef USE_MEMFABRIC
constexpr char TENT_METADATA_TYPE[] = "metadata_type";
constexpr char TENT_METADATA_SERVERS[] = "metadata_servers";
constexpr char TENT_MEMFABRIC_ENABLED[] = "transports/memfabric/enable";
constexpr char TENT_GVA_CONFIG[] = "transports/memfabric/gva";
constexpr char MEMFABRIC_PEER_CONTROL_READY_KEY[] =
    "transports/memfabric/gva/peer_control_ready";
constexpr char MEMFABRIC_DIRECT_PEER_KEY[] =
    "transports/memfabric/gva/direct_peer_access";
#endif

struct ClientOptions {
    Endpoint server;
    std::string callbackHost;
    Layout layout;
    std::optional<uint32_t> requestedRank;
};

struct RemoteRegion {
    size_t size{};
    bool mapped{};
};

struct PeerMapping {
    SegmentID segmentId{LOCAL_SEGMENT_ID};
    uint64_t generation{};
    bool revoked{};
    std::string segmentName;
    std::unordered_map<uint64_t, RemoteRegion> regions;
    std::unordered_set<uint64_t> revokedRegions;
    size_t liveRegions{};
};

enum class RegionState { Pending, Published, Revoking, Retired };

struct LocalRegion {
    size_t size{};
    bool registered{};
    RegionState state{RegionState::Pending};
};

struct RemoteCopyRegion {
    size_t size{};
    SegmentID segmentId{};
};

template <typename Region>
const Region *FindCopyRegion(const std::map<uint64_t, Region> &regions,
                             uint64_t address) {
    const auto next = regions.upper_bound(address);
    if (next == regions.begin()) {
        return nullptr;
    }
    const auto range = std::prev(next);
    return address - range->first < range->second.size ? &range->second
                                                       : nullptr;
}

MemoryEngineCopyResult CopyResult(TransferStatusEnum status) {
    switch (status) {
        case COMPLETED:
            return MemoryEngineCopyResult::Ok;
        case INITIAL:
        case PENDING:
        case CANCELED:
        case TIMEOUT:
            return MemoryEngineCopyResult::TimedOut;
        case INVALID:
            return MemoryEngineCopyResult::InvalidArgument;
        default:
            return MemoryEngineCopyResult::TransferFailed;
    }
}

Status ReadClientOptions(const Config &config, ClientOptions &options) {
    if (!config.get(config_keys::CONFIG_ENABLED, true)) {
        return Status::NotImplemented("MemoryEngine is disabled");
    }
    CHECK_STATUS(ParseEndpoint(config.get(config_keys::CONFIG_SERVER_URL, ""),
                               options.server));
    CHECK_STATUS(ReadLayout(config, options.layout));
    CHECK_STATUS(ValidateLayout(options.layout));
    if (!config.get(config_keys::CONFIG_AUTO_RANKING, true)) {
        const auto rank =
            ReadUnsigned(config.get(config_keys::CONFIG_LOCAL_RANK, json()),
                         options.layout.worldSize - 1);
        if (!rank) {
            return Status::InvalidArgument(
                "Explicit local_rank is required and must be in range");
        }
        options.requestedRank = static_cast<uint32_t>(*rank);
    }
    options.callbackHost = config.get(config_keys::CONFIG_CLIENT_HOST, "");
    return Status::OK();
}

std::string NewRegistrationId() {
    std::random_device random;
    std::ostringstream id;
    id << std::hex;
    for (int index = 0; index < REGISTRATION_ID_WORDS; ++index) {
        id << random() << '-';
    }
    return id.str();
}

Status CallControl(MemoryEngineRpc &rpc, MemoryRpc op, const PeerCall &server,
                   Clock::time_point deadline) {
    do {
        auto status = CallAsync(rpc, op, server, deadline).get();
        if (!Retryable(status)) {
            return status;
        }
        std::this_thread::sleep_until(
            std::min(deadline, Clock::now() + RETRY_INTERVAL));
    } while (Clock::now() < deadline);
    return Status::TimedOut("MemoryEngine control request timed out");
}

}  // namespace

struct MemoryEngine::Impl {
    ~Impl();
    Status Start(std::shared_ptr<const Config> config);
    Status StartCallbacks(std::string host);
    Status Register(const std::optional<uint32_t> &requestedRank,
                    RegisterResponse &response);
    Status CreateTransferEngine(const Config &config, uint64_t gvaBase);
    Status InitializeRegistration();
    Status ConfirmRegistration();
    Status Join();
    Status Leave();
    Status Allocate(size_t size, MemoryEngineMemType type, void **address);
    Status Free(void *address);
    Status BatchCopy(const std::vector<MemoryEngineCopyEntry> &entries,
                     std::vector<int32_t> &results);
    MemoryEngineCopyResult PlanCopy(const MemoryEngineCopyEntry &entry,
                                    std::vector<Request> &requests) const;
    Status FinishCopyBatch(BatchID batch, const Status &submitted,
                           std::vector<TransferStatus> &statuses);
    Status SharePeers(const json &payload);
    Status UnsharePeer(const json &payload);
    Status OpenSharedPeer(const std::string &id, uint32_t rank,
                          uint64_t generation, const std::string &segmentName);
    Status ValidatePeerRequest(const std::string &id, uint32_t rank) const;
    Status MapPeerRegion(uint32_t rank, PeerMapping &peer,
                         const GvaRegion &region);
    Status UpdatePeerRegion(const json &payload, PeerRegionAction action);
    Status RevokePeerRegion(uint32_t rank, PeerMapping &peer,
                            const GvaRegion &region);
    Status DrainPeerMappings(PeerMapping &peer);
    Status ClosePeer(PeerMapping &peer);
    bool RemoveRemoteCopyRegion(SegmentID segmentId, uint64_t address);
    Status DestroyTent();
    Status AllocateLocal(size_t size, MemoryEngineMemType type,
                         GvaRegion &region);
    Status SendRegionUpdateToServer(const GvaRegion &region,
                                    RegionUpdateAction action);
    Status ReleaseLocal(uint64_t address, LocalRegion &local,
                        bool releaseMemory);
    Status ReconcileAllocation();
    Status RetireLocal(uint64_t address, LocalRegion &local);
    Status DrainRetired(std::optional<uint64_t> requested = std::nullopt);
    Status ReleaseMembership();
    Status CancelRegistration();

    std::shared_mutex mApiMutex;
    std::mutex mPeerMutex;
    std::shared_ptr<const Config> mConfig;
    Layout mLayout;
    std::optional<uint32_t> mRequestedRank;
    uint32_t mRank{};
    std::string mServer;
    std::string mId;
    std::string mCallbackAddress;
    bool mRegistrationAttempted{};
    bool mJoinAttempted{};
    bool mJoined{};
    bool mDirectPeerAccess{};
    bool mLeaving{};
    std::unordered_map<uint32_t, PeerMapping> mPeers;
    std::map<uint64_t, RemoteCopyRegion> mRemoteCopyRegions;
    std::map<uint64_t, LocalRegion> mLocalRegions;
    std::unordered_set<uint64_t> mRetired;
    std::optional<uint64_t> mFailedAllocation;
    size_t mLiveRegions{};
    MemoryEngineRpc mRpc;
    std::unique_ptr<TransferEngine> mTent;
};

MemoryEngine::Impl::~Impl() {
    if (mJoinAttempted || mLeaving) {
        const auto status = ReleaseMembership();
        if (!status.ok()) [[unlikely]] {
            LOG(ERROR) << "MemoryEngine destructor could not release "
                          "membership, registration ID:"
                       << mId << ", rank:" << mRank
                       << ", status:" << static_cast<uint16_t>(status.code())
                       << ".";
        }
    }
    const auto stopped = mRpc.Stop();
    if (!stopped.ok()) [[unlikely]] {
        LOG(ERROR)
            << "Failed to stop MemoryEngine callback RPC, registration ID:"
            << mId << ", status:" << static_cast<uint16_t>(stopped.code())
            << ".";
    }
    if (!mJoinAttempted && !mLeaving) {
        const auto cleanup = DestroyTent();
        if (!cleanup.ok()) [[unlikely]] {
            LOG(ERROR) << "MemoryEngine destructor could not release Join "
                          "resources, registration ID:"
                       << mId << ", rank:" << mRank
                       << ", status:" << static_cast<uint16_t>(cleanup.code())
                       << ".";
            mTent.reset();
        }
        const auto status = CancelRegistration();
        if (!status.ok()) [[unlikely]] {
            LOG(ERROR) << "MemoryEngine Cancel RPC failed, registration ID:"
                       << mId
                       << ", status:" << static_cast<uint16_t>(status.code())
                       << ".";
        }
    }
}

Status MemoryEngine::Impl::StartCallbacks(std::string host) {
    bool ipv6 = false;
    const auto resolved = host.empty() ? discoverLocalIpAddress(host, ipv6)
                                       : checkLocalIpAddress(host, ipv6);
    CHECK_STATUS(resolved);
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::SharePeers,
        [this](const json &request, json &) { return SharePeers(request); },
        true));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::UnsharePeer,
        [this](const json &request, json &) { return UnsharePeer(request); },
        true));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::MapRegion,
        [this](const json &request, json &) {
            return UpdatePeerRegion(request, PeerRegionAction::Map);
        },
        true));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::UnmapRegion,
        [this](const json &request, json &) {
            return UpdatePeerRegion(request, PeerRegionAction::Unmap);
        },
        true));
    uint16_t port{};
    CHECK_STATUS(mRpc.Start(port, ipv6));
    mCallbackAddress = buildIpAddrWithPort(host, port, ipv6);
    return Status::OK();
}

Status MemoryEngine::Impl::Register(
    const std::optional<uint32_t> &requestedRank, RegisterResponse &response) {
    {
        std::lock_guard lock(mPeerMutex);
        mId = NewRegistrationId();
        mPeers.clear();
    }
    const RegisterRequest request{mId, mLayout, mCallbackAddress,
                                  requestedRank};
    mRegistrationAttempted = true;
    json reply;
    const auto status = Call(mRpc, mServer, MemoryRpc::Register,
                             EncodeRegisterRequest(request), reply);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine Register RPC failed, registration ID:"
                   << mId << ", requested rank:"
                   << (requestedRank ? std::to_string(*requestedRank) : "auto")
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }
    const auto decodeRet =
        DecodeRegisterResponse(reply, mLayout.worldSize, response);
    if (!decodeRet.ok()) [[unlikely]] {
        LOG(ERROR) << "Invalid MemoryEngine Register response, registration ID:"
                   << mId << ", error:" << decodeRet.message() << ".";
        return decodeRet;
    }
    std::lock_guard lock(mPeerMutex);
    mRank = response.rank;
    return Status::OK();
}

Status MemoryEngine::Impl::CreateTransferEngine(const Config &config,
                                                uint64_t gvaBase) {
#ifndef USE_MEMFABRIC
    static_cast<void>(config);
    static_cast<void>(gvaBase);
    LOG(ERROR) << "MemoryEngine requires MemFabric support, registration ID:"
               << mId << ", rank:" << mRank << ".";
    return Status::NotImplemented(
        "MemoryEngine requires TENT with MemFabric support");
#else
    auto native = std::make_shared<Config>();
    CHECK_STATUS(native->load(config.dump()));
    native->set(TENT_METADATA_TYPE, "p2p");
    native->set(TENT_METADATA_SERVERS, "");
    native->set(TENT_MEMFABRIC_ENABLED, true);
    const json gva{{"enabled", true},
                   {"peer_control", mLayout.worldSize > 1},
                   {"rank", mRank},
                   {"rank_count", mLayout.worldSize},
                   {"dram_window", mLayout.hostWindow / GIB},
                   {"hbm_window", mLayout.deviceWindow / GIB}};
    for (const auto &[key, value] : gva.items()) {
        native->set(std::string(TENT_GVA_CONFIG) + '/' + key, value);
    }
    native->set(MEMFABRIC_GVA_RESERVE_BASE_KEY, gvaBase);
    native->set(MEMFABRIC_PEER_CONTROL_READY_KEY, false);
    native->set(MEMFABRIC_DIRECT_PEER_KEY, false);

    auto tent = std::unique_ptr<TransferEngine>(new (std::nothrow)
                                                    TransferEngine(native));
    if (!tent || !tent->available()) [[unlikely]] {
        LOG(ERROR) << "Failed to initialize MemoryEngine TENT instance, "
                      "registration ID:"
                   << mId << ", rank:" << mRank << ".";
        return Status::InternalError(
            "Could not initialize the MemoryEngine TENT instance");
    }
    if (mLayout.worldSize > 1 &&
        !native->get(MEMFABRIC_PEER_CONTROL_READY_KEY, false)) [[unlikely]] {
        LOG(ERROR)
            << "MemFabric peer control initialization failed, registration ID:"
            << mId << ", rank:" << mRank << ".";
        return Status::InvalidEntry("MemFabric peer control is unavailable");
    }
    // TENT can reload MC_TENT_CONF in its constructor. Check the effective
    // layout.
    const auto effective = native->get(TENT_GVA_CONFIG, json::object());
    for (const auto &[key, value] : gva.items()) {
        const auto entry = effective.find(key);
        if (entry == effective.end() || *entry != value) [[unlikely]] {
            LOG(ERROR) << "MemoryEngine TENT GVA configuration changed, "
                          "registration ID:"
                       << mId << ", rank:" << mRank << ", key:" << key << ".";
            return Status::InvalidArgument(
                "TENT configuration changed the registered GVA layout");
        }
    }

    std::lock_guard lock(mPeerMutex);
    mDirectPeerAccess = native->get(MEMFABRIC_DIRECT_PEER_KEY, false);
    mTent = std::move(tent);
    return Status::OK();
#endif
}

Status MemoryEngine::Impl::ValidatePeerRequest(const std::string &id,
                                               uint32_t rank) const {
    if (id != mId || rank >= mLayout.worldSize || rank == mRank) [[unlikely]] {
        LOG(ERROR) << "Invalid MemoryEngine peer callback, request ID:" << id
                   << ", registration ID:" << mId << ", rank:" << mRank
                   << ", peer rank:" << rank << ".";
        return Status::InvalidArgument("Invalid MemoryEngine peer callback");
    }
    return Status::OK();
}

Status MemoryEngine::Impl::DrainPeerMappings(PeerMapping &peer) {
    Status result;
    for (const auto &[address, region] : peer.regions) {
        const auto status = mTent->unmapRemoteMemory(
            peer.segmentId, reinterpret_cast<void *>(address), MEMFABRIC);
        // MemFabric cleans the rank after its last active slice is unmapped.
        if (status.ok()) {
            result = status;
            break;
        }
        if (!status.IsInvalidArgument() || region.mapped) {
            result = status;
        }
    }
    if (result.ok()) {
        peer.regions.clear();
    }
    return result;
}

Status MemoryEngine::Impl::ClosePeer(PeerMapping &peer) {
    if (peer.segmentId != LOCAL_SEGMENT_ID) {
        peer.revoked = true;
        for (const auto &entry : peer.regions) {
            if (RemoveRemoteCopyRegion(peer.segmentId, entry.first)) {
                --peer.liveRegions;
            }
        }
        auto *controlGva = reinterpret_cast<void *>(MEMFABRIC_PEER_CONTROL_GVA);
        CHECK_STATUS(
            mTent->unmapRemoteMemory(peer.segmentId, controlGva, MEMFABRIC));
        peer.regions.clear();
        peer.liveRegions = 0;
        CHECK_STATUS(mTent->closeSegment(peer.segmentId));
        peer.segmentId = LOCAL_SEGMENT_ID;
    }
    peer.revokedRegions.clear();
    peer.segmentName.clear();
    return Status::OK();
}

bool MemoryEngine::Impl::RemoveRemoteCopyRegion(SegmentID segmentId,
                                                uint64_t address) {
    const auto found = mRemoteCopyRegions.find(address);
    if (found == mRemoteCopyRegions.end() ||
        found->second.segmentId != segmentId) {
        return false;
    }
    mRemoteCopyRegions.erase(found);
    return true;
}

Status MemoryEngine::Impl::OpenSharedPeer(const std::string &id, uint32_t rank,
                                          uint64_t generation,
                                          const std::string &segmentName) {
    CHECK_STATUS(ValidatePeerRequest(id, rank));
    if (!mTent || segmentName == mTent->getSegmentName()) [[unlikely]] {
        return Status::InvalidEntry("Invalid MemoryEngine peer segment");
    }
    auto &peer = mPeers[rank];
    if (peer.generation > generation ||
        (peer.generation == generation && peer.revoked)) [[unlikely]] {
        return Status::InvalidEntry(
            "MemoryEngine peer generation was replaced or revoked");
    }
    if (peer.generation < generation) {
        CHECK_STATUS(ClosePeer(peer));
        peer.generation = generation;
        peer.revoked = false;
    }
    if (peer.segmentId != LOCAL_SEGMENT_ID) {
        return peer.segmentName == segmentName
                   ? Status::OK()
                   : Status::InvalidEntry(
                         "MemoryEngine peer changed its segment");
    }
    CHECK_STATUS(mTent->openSegment(peer.segmentId, segmentName));
    peer.segmentName = segmentName;
    return Status::OK();
}

Status MemoryEngine::Impl::MapPeerRegion(uint32_t rank, PeerMapping &peer,
                                         const GvaRegion &region) {
    if (peer.revokedRegions.contains(region.address)) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine peer region was revoked, registration ID:"
                   << mId << ", rank:" << mRank << ", peer rank:" << rank
                   << ", bytes:" << region.size << ".";
        return Status::InvalidEntry("MemoryEngine peer region was revoked");
    }
    auto &mapped =
        peer.regions.try_emplace(region.address, RemoteRegion{region.size})
            .first->second;
    if (mapped.size != region.size) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine peer region conflicts with existing "
                      "record, registration ID:"
                   << mId << ", rank:" << mRank << ", peer rank:" << rank
                   << ", bytes:" << region.size << ".";
        return Status::InvalidEntry(
            "MemoryEngine peer region conflicts with existing record");
    }
    if (mapped.mapped) {
        return Status::OK();
    }
    const auto next = mRemoteCopyRegions.lower_bound(region.address);
    if ((next != mRemoteCopyRegions.end() &&
         next->first - region.address < region.size) ||
        FindCopyRegion(mRemoteCopyRegions, region.address)) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine remote region overlaps a mapped region, "
                      "registration ID:"
                   << mId << ", rank:" << mRank << ", peer rank:" << rank
                   << ", bytes:" << region.size << ".";
        return Status::InvalidEntry(
            "MemoryEngine remote GVA routing would be ambiguous");
    }
    // The default transport selection refreshes metadata when the region is
    // missing from the cache.
    const auto status = mTent->mapRemoteMemory(
        peer.segmentId, reinterpret_cast<void *>(region.address), region.size);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "Failed to map MemoryEngine peer region, registration ID:"
                   << mId << ", rank:" << mRank << ", peer rank:" << rank
                   << ", bytes:" << region.size
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }
    mapped.mapped = true;
    ++peer.liveRegions;
    mRemoteCopyRegions.emplace(region.address,
                               RemoteCopyRegion{region.size, peer.segmentId});
    return Status::OK();
}

Status MemoryEngine::Impl::RevokePeerRegion(uint32_t rank, PeerMapping &peer,
                                            const GvaRegion &region) {
    const auto found = peer.regions.find(region.address);
    if (found != peer.regions.end() && found->second.size != region.size)
        [[unlikely]] {
        LOG(ERROR) << "MemoryEngine UnmapRegion size mismatch, registration ID:"
                   << mId << ", rank:" << mRank << ", peer rank:" << rank
                   << ", requested bytes:" << region.size
                   << ", mapped bytes:" << found->second.size << ".";
        return Status::InvalidArgument("Conflicting MemoryEngine region size");
    }
    peer.revokedRegions.insert(region.address);
    if (RemoveRemoteCopyRegion(peer.segmentId, region.address)) {
        --peer.liveRegions;
    }
    return peer.liveRegions ? Status::OK() : DrainPeerMappings(peer);
}

Status MemoryEngine::Impl::UpdatePeerRegion(const json &payload,
                                            PeerRegionAction action) {
    PeerRegionRequest request;
    CHECK_STATUS(DecodePeerRegion(payload, request));
    std::lock_guard lock(mPeerMutex);
    const auto rank = request.peer.rank;
    CHECK_STATUS(ValidatePeerRequest(request.peer.id, rank));
    const auto found = mPeers.find(rank);
    const bool map = action == PeerRegionAction::Map;
    if (!mTent || found == mPeers.end() || found->second.revoked ||
        found->second.generation != request.peer.generation) {
        return map ? Status::InvalidEntry(
                         "MemoryEngine peer relationship is not current")
                   : Status::OK();
    }
    return map ? MapPeerRegion(rank, found->second, request.region)
               : RevokePeerRegion(rank, found->second, request.region);
}

Status MemoryEngine::Impl::SharePeers(const json &payload) {
    SharePeersRequest request;
    CHECK_STATUS(DecodeSharePeersRequest(payload, mLayout.worldSize, request));
    std::lock_guard lock(mPeerMutex);
    for (const auto &shared : request.peers) {
        CHECK_STATUS(OpenSharedPeer(request.id, shared.rank, shared.generation,
                                    shared.segment));
        auto &peer = mPeers.at(shared.rank);
        if (shared.regions.empty()) {
            auto *controlGva =
                reinterpret_cast<void *>(MEMFABRIC_PEER_CONTROL_GVA);
            CHECK_STATUS(mTent->mapRemoteMemory(peer.segmentId, controlGva,
                                                MEMFABRIC_PEER_CONTROL_SIZE,
                                                MEMFABRIC));
        }
        for (const auto &region : shared.regions) {
            CHECK_STATUS(MapPeerRegion(shared.rank, peer, region));
        }
    }
    return Status::OK();
}

Status MemoryEngine::Impl::UnsharePeer(const json &payload) {
    PeerRequest request;
    CHECK_STATUS(DecodePeerRequest(payload, request));
    std::lock_guard lock(mPeerMutex);
    CHECK_STATUS(ValidatePeerRequest(request.id, request.rank));
    auto &peer = mPeers[request.rank];
    if (peer.generation > request.generation) {
        return Status::OK();
    }
    peer.revoked = true;
    peer.generation = request.generation;
    return ClosePeer(peer);
}

Status MemoryEngine::Impl::Join() {
    std::lock_guard lock(mApiMutex);
    if (mLeaving) {
        return Status::TooManyRequests(
            "Retry MemoryEngine leave before rejoining");
    }
    if (mJoined) {
        return Status::OK();
    }
    if (!mTent) {
        CHECK_STATUS(InitializeRegistration());
    }
    const PeerCall server{mServer,
                          EncodeJoinRequest({mId, mTent->getSegmentName()})};
    mJoinAttempted = true;
    const auto status = CallControl(mRpc, MemoryRpc::Join, server,
                                    Clock::now() + JOIN_TIMEOUT + RPC_TIMEOUT);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine Join request failed, registration ID:"
                   << mId << ", rank:" << mRank
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }
    mJoined = true;
    return Status::OK();
}

Status MemoryEngine::Impl::Leave() {
    std::lock_guard lock(mApiMutex);
    if (!mRegistrationAttempted) {
        return Status::OK();
    }
    return ReleaseMembership();
}

Status MemoryEngine::Impl::AllocateLocal(size_t size, MemoryEngineMemType type,
                                         GvaRegion &region) {
    MemoryOptions options;
    options.location = type == MemoryEngineMemType::Host ? "cpu" : "npu";
    void *memory = nullptr;
    options.type = MEMFABRIC;
    auto status = mTent->allocateLocalMemory(&memory, size, options);
    if (!status.ok()) {
        LOG(ERROR) << "MemoryEngine local allocation failed, registration ID:"
                   << mId << ", rank:" << mRank
                   << ", location:" << options.location << ", bytes:" << size
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }

    region.address = reinterpret_cast<uint64_t>(memory);
    region.size = size;
    auto &local = mLocalRegions.try_emplace(region.address, LocalRegion{size})
                      .first->second;
    // Registration can have published metadata before reporting an error.
    local.registered = true;
    status = mTent->registerLocalMemory(memory, size, options);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "Failed to register MemoryEngine region, registration ID:"
                   << mId << ", rank:" << mRank << ", bytes:" << size
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        if (ReleaseLocal(region.address, local, true).ok()) {
            mLocalRegions.erase(region.address);
        } else {
            mFailedAllocation = region.address;
        }
    }
    return status;
}

Status MemoryEngine::Impl::SendRegionUpdateToServer(const GvaRegion &region,
                                                    RegionUpdateAction action) {
    const auto op = action == RegionUpdateAction::Publish
                        ? MemoryRpc::PublishRegion
                        : MemoryRpc::RevokeRegion;
    const RegionRequest request{mId, region};
    const PeerCall server{mServer, EncodeRegionRequest(request)};
    const auto status = CallControl(mRpc, op, server,
                                    Clock::now() + JOIN_TIMEOUT + RPC_TIMEOUT);
    if (!status.ok()) {
        LOG(ERROR) << "MemoryEngine region update failed, registration ID:"
                   << mId << ", rank:" << mRank
                   << ", bytes:" << request.region.size
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
    }
    return status;
}

Status MemoryEngine::Impl::ReleaseLocal(uint64_t address, LocalRegion &local,
                                        bool releaseMemory) {
    auto *memory = reinterpret_cast<void *>(address);
    if (local.registered) {
        const auto unregisterRet =
            mTent->unregisterLocalMemory(memory, local.size);
        if (!unregisterRet.ok()) [[unlikely]] {
            LOG(ERROR) << "Failed to unregister MemoryEngine allocation, "
                          "registration ID:"
                       << mId << ", rank:" << mRank << ", bytes:" << local.size
                       << ", status:"
                       << static_cast<uint16_t>(unregisterRet.code()) << ".";
            return unregisterRet;
        }
        local.registered = false;
    }

    if (releaseMemory) {
        const auto freeRet = mTent->freeLocalMemory(memory);
        if (!freeRet.ok()) [[unlikely]] {
            LOG(ERROR)
                << "Failed to free MemoryEngine allocation, registration ID:"
                << mId << ", rank:" << mRank << ", bytes:" << local.size
                << ", status:" << static_cast<uint16_t>(freeRet.code()) << ".";
        }
        return freeRet;
    }
    return Status::OK();
}

Status MemoryEngine::Impl::ReconcileAllocation() {
    if (!mFailedAllocation) {
        return Status::OK();
    }
    auto &local = mLocalRegions.at(*mFailedAllocation);
    const bool exported = local.state == RegionState::Revoking;
    if (exported) {
        CHECK_STATUS(SendRegionUpdateToServer({*mFailedAllocation, local.size},
                                              RegionUpdateAction::Revoke));
    }
    const bool release = !exported || !mLiveRegions;
    CHECK_STATUS(ReleaseLocal(*mFailedAllocation, local, release));
    if (release) {
        mLocalRegions.erase(*mFailedAllocation);
    } else {
        local.state = RegionState::Retired;
        mRetired.insert(*mFailedAllocation);
    }
    mFailedAllocation.reset();
    return Status::OK();
}

Status MemoryEngine::Impl::Allocate(size_t size, MemoryEngineMemType type,
                                    void **address) {
    std::lock_guard lock(mApiMutex);
    if (!mJoined) {
        return Status::InvalidEntry("Join MemoryEngine before allocating");
    }
    if (!address || !size ||
        (type != MemoryEngineMemType::Host &&
         type != MemoryEngineMemType::Device)) {
        return Status::InvalidArgument(
            "Invalid MemoryEngine allocation request");
    }
    const auto window = type == MemoryEngineMemType::Host
                            ? mLayout.hostWindow
                            : mLayout.deviceWindow;
    if (size > window) {
        LOG(WARNING) << "MemoryEngine allocation exceeds the rank window, "
                        "registration ID:"
                     << mId << ", rank:" << mRank << ", location:"
                     << (type == MemoryEngineMemType::Host ? "cpu" : "npu")
                     << ", bytes:" << size << ", window bytes:" << window
                     << ".";
        return Status::TooManyRequests(
            "MemoryEngine allocation exceeds the rank window");
    }
    // The rank window is a multiple of 1 GiB, so rounding stays within it.
    const auto aligned = ((static_cast<uint64_t>(size) - 1) / GIB + 1) * GIB;
    if (aligned > std::numeric_limits<size_t>::max()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine aligned allocation size exceeds size_t, "
                      "registration ID:"
                   << mId << ", rank:" << mRank << ", bytes:" << aligned << ".";
        return Status::InvalidArgument(
            "Aligned MemoryEngine allocation does not fit size_t");
    }
    CHECK_STATUS(ReconcileAllocation());
    CHECK_STATUS(DrainRetired());

    GvaRegion region;
    CHECK_STATUS(AllocateLocal(static_cast<size_t>(aligned), type, region));
    const auto allocated = region.address;
    const auto status =
        SendRegionUpdateToServer(region, RegionUpdateAction::Publish);
    auto &local = mLocalRegions.at(allocated);
    if (!status.ok()) {
        local.state = RegionState::Revoking;
        mFailedAllocation = allocated;
        const auto cleanup = ReconcileAllocation();
        if (!cleanup.ok()) {
            LOG(ERROR) << "Failed to roll back MemoryEngine allocation, "
                          "registration ID:"
                       << mId << ", rank:" << mRank << ", bytes:" << aligned
                       << ", status:" << static_cast<uint16_t>(cleanup.code())
                       << ".";
        }
        return status;
    }
    local.state = RegionState::Published;
    ++mLiveRegions;
    *address = reinterpret_cast<void *>(allocated);
    return Status::OK();
}

Status MemoryEngine::Impl::DrainRetired(std::optional<uint64_t> requested) {
    // HYBM unmaps an imported rank as a unit. Its revoked slices can still
    // have native mappings until peers revoke the last live slice.
    if (mLiveRegions || mFailedAllocation) {
        return Status::OK();
    }
    Status result;
    for (auto it = mRetired.begin(); it != mRetired.end();) {
        auto local = mLocalRegions.find(*it);
        auto status = ReleaseLocal(local->first, local->second, true);
        if (status.ok()) {
            mLocalRegions.erase(local);
            it = mRetired.erase(it);
        } else {
            if (!requested || *it == *requested) {
                result = status;
            }
            ++it;
        }
    }
    return result;
}

Status MemoryEngine::Impl::RetireLocal(uint64_t address, LocalRegion &local) {
    local.state = RegionState::Revoking;
    CHECK_STATUS(SendRegionUpdateToServer({address, local.size},
                                          RegionUpdateAction::Revoke));
    CHECK_STATUS(ReleaseLocal(address, local, false));
    local.state = RegionState::Retired;
    mRetired.insert(address);
    --mLiveRegions;
    return Status::OK();
}

Status MemoryEngine::Impl::Free(void *address) {
    std::lock_guard lock(mApiMutex);
    if (!mJoined) {
        return Status::InvalidEntry("Join MemoryEngine before freeing");
    }
    const auto key = reinterpret_cast<uint64_t>(address);
    const auto found = mLocalRegions.find(key);
    if (found == mLocalRegions.end() || mFailedAllocation == key) [[unlikely]] {
        const char *reason = found == mLocalRegions.end() ? "base not owned"
                                                          : "rollback pending";
        LOG(WARNING)
            << "MemoryEngine Free rejected an allocation, registration ID:"
            << mId << ", rank:" << mRank << ", reason:" << reason << ".";
        return Status::InvalidArgument(
            "MemoryEngine Free requires a user allocation base");
    }
    auto &local = found->second;
    if (local.state != RegionState::Retired) {
        CHECK_STATUS(RetireLocal(key, local));
    }
    return DrainRetired(key);
}

MemoryEngineCopyResult MemoryEngine::Impl::PlanCopy(
    const MemoryEngineCopyEntry &entry, std::vector<Request> &requests) const {
    const auto sourceAddress = reinterpret_cast<uint64_t>(entry.src);
    const auto targetAddress = reinterpret_cast<uint64_t>(entry.dst);
    if (!entry.src || !entry.dst ||
        sourceAddress == MEMFABRIC_PEER_CONTROL_GVA ||
        targetAddress == MEMFABRIC_PEER_CONTROL_GVA || !entry.size ||
        entry.size > std::numeric_limits<size_t>::max() ||
        entry.size > UINT64_MAX - std::max(sourceAddress, targetAddress))
        [[unlikely]] {
        return MemoryEngineCopyResult::InvalidArgument;
    }

    const auto *targetPeer = FindCopyRegion(mRemoteCopyRegions, targetAddress);
    const auto *sourcePeer =
        targetPeer ? nullptr
                   : FindCopyRegion(mRemoteCopyRegions, sourceAddress);
    const auto *peer = targetPeer ? targetPeer : sourcePeer;
    const auto *localSource =
        peer ? nullptr : FindCopyRegion(mLocalRegions, sourceAddress);
    // Route local readback through the registered GVA in target_offset.
    const bool localRead = localSource &&
                           localSource->state == RegionState::Published &&
                           !FindCopyRegion(mLocalRegions, targetAddress);
    const bool read = sourcePeer != nullptr || localRead;
    Request request{};
    request.opcode = read ? Request::READ : Request::WRITE;
    request.source = read ? entry.dst : const_cast<void *>(entry.src);
    request.target_id = peer ? peer->segmentId : LOCAL_SEGMENT_ID;
    request.target_offset = read ? sourceAddress : targetAddress;
    request.length = static_cast<size_t>(entry.size);
    request.transport_hint = peer ? MEMFABRIC : UNSPEC;
    requests.push_back(request);
    return MemoryEngineCopyResult::Ok;
}

Status MemoryEngine::Impl::FinishCopyBatch(
    BatchID batch, const Status &submitted,
    std::vector<TransferStatus> &statuses) {
    auto wait = mTent->waitTransfer(batch, &statuses, BATCH_COPY_TIMEOUT_MS);
    const bool pending =
        std::any_of(statuses.begin(), statuses.end(), [](const auto &task) {
            return task.s == PENDING || task.s == INITIAL;
        });
    // Preserve timeout results and wait for accepted work to stop using the
    // buffers.
    if (!wait.ok() || pending) {
        std::vector<TransferStatus> drained;
        const auto drain = mTent->waitTransfer(batch, &drained);
        if (!drain.ok()) [[unlikely]] {
            LOG(ERROR)
                << "Failed to drain MemoryEngine copy batch, registration ID:"
                << mId << ", rank:" << mRank
                << ", status:" << static_cast<uint16_t>(drain.code()) << ".";
            if (wait.ok()) {
                wait = drain;
            }
        } else if (!wait.ok()) {
            statuses = std::move(drained);
        }
    }
    const auto released = mTent->freeBatch(batch);
    if (!released.ok()) [[unlikely]] {
        LOG(ERROR)
            << "Failed to release MemoryEngine copy batch, registration ID:"
            << mId << ", rank:" << mRank
            << ", status:" << static_cast<uint16_t>(released.code()) << ".";
    }
    if (!submitted.ok()) {
        return submitted;
    }
    return wait.ok() ? released : wait;
}

Status MemoryEngine::Impl::BatchCopy(
    const std::vector<MemoryEngineCopyEntry> &entries,
    std::vector<int32_t> &results) {
    std::shared_lock apiLock(mApiMutex);
    if (!mJoined) {
        return Status::InvalidEntry("Join MemoryEngine before copying");
    }
    results.resize(entries.size());
    std::vector<Request> requests;
    std::vector<size_t> indices;
    requests.reserve(entries.size());
    indices.reserve(entries.size());

    std::unique_lock peerLock(mPeerMutex);
    for (size_t index = 0; index < entries.size(); ++index) {
        auto result = PlanCopy(entries[index], requests);
        if (result == MemoryEngineCopyResult::Ok) {
            indices.push_back(index);
            result = MemoryEngineCopyResult::TransferFailed;
        }
        results[index] = static_cast<int32_t>(result);
    }
    if (requests.empty()) {
        return Status::OK();
    }

    const auto batch = mTent->allocateBatch(requests.size());
    if (!batch) [[unlikely]] {
        return Status::InternalError(
            "Could not allocate MemoryEngine copy batch");
    }
    const auto submitted = mTent->submitTransfer(batch, requests);
    peerLock.unlock();

    std::vector<TransferStatus> statuses;
    const auto status = FinishCopyBatch(batch, submitted, statuses);
    const auto reported = std::min(statuses.size(), indices.size());
    for (size_t i = 0; i < reported; ++i) {
        results[indices[i]] = static_cast<int32_t>(CopyResult(statuses[i].s));
    }
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine copy batch failed, registration ID:" << mId
                   << ", rank:" << mRank << ", requests:" << requests.size()
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }
    if (statuses.size() != indices.size()) [[unlikely]] {
        return Status::InternalError(
            "MemoryEngine copy batch returned an invalid status count");
    }
    return Status::OK();
}

Status MemoryEngine::Impl::DestroyTent() {
    std::lock_guard lock(mPeerMutex);
    for (auto &[rank, peer] : mPeers) {
        const auto status = ClosePeer(peer);
        if (!status.ok()) [[unlikely]] {
            LOG(ERROR) << "Failed to close MemoryEngine peer, registration ID:"
                       << mId << ", rank:" << mRank << ", peer rank:" << rank
                       << ", status:" << static_cast<uint16_t>(status.code())
                       << ".";
            return status;
        }
    }
    mPeers.clear();
    for (auto it = mLocalRegions.begin(); it != mLocalRegions.end();) {
        CHECK_STATUS(ReleaseLocal(it->first, it->second, true));
        it = mLocalRegions.erase(it);
    }
    mRetired.clear();
    mFailedAllocation.reset();
    mLiveRegions = 0;
    mTent.reset();
    return Status::OK();
}

Status MemoryEngine::Impl::ReleaseMembership() {
    mLeaving = true;
    mJoined = false;
    const PeerCall server{mServer, EncodeRegistrationIdRequest({mId})};
    const auto begin = CallControl(mRpc, MemoryRpc::BeginLeave, server,
                                   Clock::now() + JOIN_TIMEOUT);
    if (!begin.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine BeginLeave failed, registration ID:" << mId
                   << ", rank:" << mRank
                   << ", status:" << static_cast<uint16_t>(begin.code()) << ".";
        return begin;
    }
    CHECK_STATUS(DestroyTent());
    const auto finish = CallAsync(mRpc, MemoryRpc::FinishLeave, server,
                                  Clock::now() + RPC_TIMEOUT)
                            .get();
    if (!finish.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine FinishLeave failed, registration ID:" << mId
                   << ", rank:" << mRank
                   << ", status:" << static_cast<uint16_t>(finish.code())
                   << ".";
        return finish;
    }
    mJoinAttempted = false;
    mRegistrationAttempted = false;
    mLeaving = false;
    return Status::OK();
}

Status MemoryEngine::Impl::CancelRegistration() {
    if (!mRegistrationAttempted) {
        return Status::OK();
    }
    const auto status = Call(mRpc, mServer, MemoryRpc::Cancel,
                             EncodeCancelRequest({mId, mCallbackAddress}));
    if (status.ok()) {
        mRegistrationAttempted = false;
    }
    return status;
}

Status MemoryEngine::Impl::Start(std::shared_ptr<const Config> config) {
    ClientOptions options;
    CHECK_STATUS(ReadClientOptions(*config, options));
    mConfig = std::move(config);
    mLayout = options.layout;
    mRequestedRank = options.requestedRank;
    const auto &server = options.server;
    mServer = buildIpAddrWithPort(server.host, server.port, server.ipv6);

    const bool autoDetectCallbackHost = options.callbackHost.empty();
    const auto status = StartCallbacks(std::move(options.callbackHost));
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR)
            << "Failed to start MemoryEngine callbacks, callback host mode:"
            << (autoDetectCallbackHost ? "auto" : "configured")
            << ", error:" << status.message() << ".";
        return status;
    }
    return InitializeRegistration();
}

Status MemoryEngine::Impl::InitializeRegistration() {
    CHECK_STATUS(CancelRegistration());
    const auto status = ConfirmRegistration();
    if (!status.ok()) [[unlikely]] {
        auto cleanup = DestroyTent();
        if (cleanup.ok()) {
            cleanup = CancelRegistration();
        }
        if (!cleanup.ok()) [[unlikely]] {
            LOG(ERROR) << "Failed to roll back MemoryEngine registration, "
                          "registration ID:"
                       << mId << ", rank:" << mRank
                       << ", status:" << static_cast<uint16_t>(cleanup.code())
                       << ".";
        }
        return status;
    }
    return Status::OK();
}

Status MemoryEngine::Impl::ConfirmRegistration() {
    RegisterResponse response;
    CHECK_STATUS(Register(mRequestedRank, response));
    CHECK_STATUS(CreateTransferEngine(*mConfig, response.gvaBase));
    const auto status = Call(mRpc, mServer, MemoryRpc::Confirm,
                             EncodeConfirmRequest({mId, mRank}));
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "MemoryEngine Confirm request failed, registration ID:"
                   << mId << ", rank:" << mRank
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
    }
    return status;
}

MemoryEngine::MemoryEngine(std::unique_ptr<Impl> impl)
    : mImpl(std::move(impl)) {}

MemoryEngine::~MemoryEngine() = default;

Status MemoryEngine::Create(const Config &config,
                            std::unique_ptr<MemoryEngine> *engine) {
    if (!engine || *engine) {
        return Status::InvalidArgument("MemoryEngine requires an empty output");
    }
    auto impl = std::unique_ptr<Impl>(new (std::nothrow) Impl);
    if (!impl) {
        return Status::InternalError("Could not allocate MemoryEngine state");
    }
    auto result = std::unique_ptr<MemoryEngine>(
        new (std::nothrow) MemoryEngine(std::move(impl)));
    if (!result) {
        return Status::InternalError("Could not allocate MemoryEngine");
    }
    const auto status = result->mImpl->Start(config.freeze());
    if (!status.ok()) {
        LOG(ERROR) << "Failed to create MemoryEngine, status:"
                   << static_cast<uint16_t>(status.code()) << ".";
        return status;
    }
    *engine = std::move(result);
    return Status::OK();
}

Status MemoryEngine::Create(std::unique_ptr<MemoryEngine> *engine) {
    Config config;
    CHECK_STATUS(LoadMemoryEngineConfig(config));
    return Create(config, engine);
}

Status MemoryEngine::Join() { return mImpl->Join(); }

Status MemoryEngine::Leave() { return mImpl->Leave(); }

Status MemoryEngine::Allocate(size_t size, MemoryEngineMemType type,
                              void **address) {
    return mImpl->Allocate(size, type, address);
}

Status MemoryEngine::Free(void *address) { return mImpl->Free(address); }

Status MemoryEngine::ValidateDeviceMapping(const void *base,
                                           size_t bytes) const {
    std::shared_lock apiLock(mImpl->mApiMutex);
    if (!mImpl->mJoined)
        return Status::InvalidEntry("Join MemoryEngine before direct access");
    std::lock_guard peerLock(mImpl->mPeerMutex);
    if (!mImpl->mDirectPeerAccess)
        return Status::NotImplemented("No direct peer device mapping");
    const auto region =
        mImpl->mRemoteCopyRegions.find(reinterpret_cast<uint64_t>(base));
    if (!bytes || region == mImpl->mRemoteCopyRegions.end() ||
        bytes > region->second.size)
        return Status::InvalidArgument("Invalid MemoryEngine peer allocation");
    return Status::OK();
}

Status MemoryEngine::BatchCopy(
    const std::vector<MemoryEngineCopyEntry> &entries,
    std::vector<int32_t> *results) {
    if (!results || entries.empty() || entries.size() > UINT32_MAX)
        [[unlikely]] {
        return Status::InvalidArgument("Invalid MemoryEngine copy batch");
    }
    return mImpl->BatchCopy(entries, *results);
}

}  // namespace tent
}  // namespace mooncake
