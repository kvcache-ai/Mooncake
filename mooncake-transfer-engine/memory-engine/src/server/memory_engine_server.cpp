// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "tent/common/utils/ip.h"
#include "memory_engine_common.h"
#include "memory_engine_server.h"

namespace mooncake {
namespace tent {
namespace {

constexpr size_t RPC_SERVER_THREADS = 4;
// Use the common DEFAULT range starting after the A5 offload window.
constexpr uint64_t GVA_RESERVE_BASE = 0x360000000000UL;

enum class MemberState { Pending, Registered, Joining, Joined, Leaving };
constexpr std::array MEMBER_STATE_NAMES{"Pending", "Registered", "Joining",
                                        "Joined", "Leaving"};

struct Registration {
    uint32_t rank{};
    std::string id;
    std::string callback;
    MemberState state{MemberState::Pending};
    std::string segment{};
    uint64_t generation{};
    std::map<uint64_t, GvaRegion> regions{};
    std::unordered_set<uint64_t> revokedRegions{};
    bool leavePrepared = false;
};

struct PeerCallback {
    PeerCall call;
    uint32_t targetRank{};
    std::optional<uint32_t> ownerRank;
};

class Mutation {
   public:
    explicit Mutation(std::atomic<uint64_t> &active, bool exclusive = true)
        : mActive(active),
          mWeight(exclusive ? EXCLUSIVE : SHARED),
          mAcquired(Acquire(exclusive)) {}

    ~Mutation() {
        if (mAcquired) {
            mActive.fetch_sub(mWeight, std::memory_order_release);
        }
    }

    bool Acquired() const { return mAcquired; }

   private:
    bool Acquire(bool exclusive) {
        uint64_t active = 0;
        if (exclusive) {
            return mActive.compare_exchange_strong(active, EXCLUSIVE,
                                                   std::memory_order_acquire);
        }
        active = mActive.load(std::memory_order_relaxed);
        while (active < EXCLUSIVE - SHARED) {
            if (mActive.compare_exchange_weak(active, active + SHARED,
                                              std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    static constexpr uint64_t EXCLUSIVE = 1ULL << 63;
    static constexpr uint64_t SHARED = 1;
    std::atomic<uint64_t> &mActive;
    const uint64_t mWeight;
    const bool mAcquired;
};

class OwnerMutation {
   public:
    OwnerMutation(std::mutex &mutex, std::unordered_set<std::string> &active,
                  const std::string &id)
        : mMutex(mutex), mActive(active), mId(id) {
        std::lock_guard lock(mMutex);
        mAcquired = mActive.insert(id).second;
    }

    ~OwnerMutation() {
        if (mAcquired) {
            std::lock_guard lock(mMutex);
            mActive.erase(mId);
        }
    }

    bool Acquired() const { return mAcquired; }

   private:
    std::mutex &mMutex;
    std::unordered_set<std::string> &mActive;
    const std::string &mId;
    bool mAcquired{};
};

Status SendToPeersInParallel(MemoryEngineRpc &rpc, MemoryRpc op,
                             const std::vector<PeerCallback> &peers,
                             Clock::time_point deadline) {
    std::vector<size_t> pending(peers.size());
    std::iota(pending.begin(), pending.end(), size_t{0});
    while (!pending.empty()) {
        const auto rpcDeadline = std::min(deadline, Clock::now() + RPC_TIMEOUT);
        std::vector<std::future<Status>> calls;
        calls.reserve(pending.size());
        for (const auto peerIndex : pending) {
            calls.emplace_back(
                CallAsync(rpc, op, peers[peerIndex].call, rpcDeadline));
        }

        Status failure;
        size_t retryCount = 0;
        for (size_t index = 0; index < calls.size(); ++index) {
            const auto peerIndex = pending[index];
            auto status = calls[index].get();
            if (Retryable(status)) {
                pending[retryCount++] = peerIndex;
            } else if (!status.ok() && failure.ok()) {
                const auto &peer = peers[peerIndex];
                LOG(ERROR) << "MemoryEngine peer callback failed, target rank:"
                           << peer.targetRank << ", owner rank:"
                           << (peer.ownerRank ? std::to_string(*peer.ownerRank)
                                              : "batch")
                           << ", status:"
                           << static_cast<uint16_t>(status.code()) << ".";
                failure = std::move(status);
            }
        }

        if (!failure.ok()) {
            return failure;
        }
        pending.resize(retryCount);
        if (retryCount && Clock::now() >= deadline) {
            const auto status =
                Status::TimedOut("MemoryEngine callbacks did not settle");
            const auto &peer = peers[pending.front()];
            LOG(ERROR)
                << "MemoryEngine peer callbacks did not settle, pending count:"
                << retryCount << ", first pending rank:" << peer.targetRank
                << ", owner rank:"
                << (peer.ownerRank ? std::to_string(*peer.ownerRank) : "batch")
                << ", status:" << static_cast<uint16_t>(status.code()) << ".";
            return status;
        }
        if (retryCount) {
            std::this_thread::sleep_for(RETRY_INTERVAL);
        }
    }
    return Status::OK();
}

SharedPeer BuildSharedPeer(const Registration &target,
                           const Registration &owner) {
    return {owner.rank,
            std::max(target.generation, owner.generation),
            owner.segment,
            {}};
}

PeerCallback UnshareRequest(const Registration &target,
                            const Registration &owner) {
    const auto generation = std::max(target.generation, owner.generation);
    return {{target.callback,
             EncodePeerRequest({target.id, owner.rank, generation})},
            target.rank,
            owner.rank};
}

bool RegionOverlaps(const std::map<uint64_t, GvaRegion> &regions,
                    const GvaRegion &region) {
    const auto next = regions.lower_bound(region.address);
    if (next != regions.end() && next->first - region.address < region.size) {
        return true;
    }
    if (next == regions.begin()) {
        return false;
    }
    const auto previous = std::prev(next);
    return region.address - previous->first < previous->second.size;
}

}  // namespace

struct MemoryEngineServer::Impl {
    ~Impl();
    Status Start(const Endpoint &endpoint);
    Status CheckEndpoint(const Endpoint &endpoint) const;
    Status RegisterRpcHandlers();
    Status HandleRegister(const json &payload, json &reply);
    Status HandleBeginLeave(const json &payload);
    Status Register(const RegisterRequest &request, RegisterResponse &response);
    Status Confirm(const ConfirmRequest &request);
    Status Cancel(const CancelRequest &request);
    Status Join(const json &payload);
    Status PrepareJoin(const JoinRequest &request, Registration &member,
                       std::vector<Registration> &peers);
    Status SharePeersForJoin(const Registration &member,
                             const std::vector<Registration> &peers);
    Status RollbackJoin(const Registration &member,
                        const std::vector<Registration> &peers);
    Status BeginLeave(const std::string &id);
    Status FinishLeave(const std::string &id);
    Status PrepareLeave(const std::string &id,
                        std::vector<PeerCallback> &calls);
    Status UpdateRegion(const json &payload, RegionUpdateAction action);
    Status PrepareRegion(const std::string &id, const GvaRegion &region,
                         RegionUpdateAction action,
                         std::vector<PeerCallback> &calls);
    void CommitRegion(const std::string &id, const GvaRegion &region,
                      RegionUpdateAction action);
    Status ClaimRank(std::optional<uint32_t> requested, uint32_t &rank);
    void ReleaseRank(uint32_t rank);
    void ResetUnconfirmedLayout();

    std::mutex mMutex;
    std::atomic<uint64_t> mMutating{0};
    std::unordered_set<std::string> mUpdatingOwners;
    uint64_t mGeneration{};
    Layout mLayout;
    Endpoint mEndpoint;
    bool mLayoutConfirmed{};
    std::unordered_map<std::string, Registration> mRegistrations;
    std::set<uint32_t> mFreeRanks;
    MemoryEngineRpc mRpc;
};

MemoryEngineServer::Impl::~Impl() {
    const auto status = mRpc.Stop();
    if (!status.ok()) {
        LOG(ERROR) << "Failed to stop MemoryEngine server RPC, port:"
                   << mEndpoint.port
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
    }
}

Status MemoryEngineServer::Impl::Start(const Endpoint &endpoint) {
    CHECK_STATUS(RegisterRpcHandlers());
    auto listener = endpoint;
    CHECK_STATUS(checkLocalIpAddress(listener.host, listener.ipv6));
    return mRpc.StartAt(listener.host, listener.port, RPC_SERVER_THREADS);
}

Status MemoryEngineServer::Impl::CheckEndpoint(const Endpoint &endpoint) const {
    if (mEndpoint.host == endpoint.host && mEndpoint.port == endpoint.port) {
        return Status::OK();
    }
    return Status::InvalidEntry(
        "MemoryEngine server is already listening on another endpoint");
}

Status MemoryEngineServer::Impl::RegisterRpcHandlers() {
    CHECK_STATUS(RegisterHandler(mRpc, MemoryRpc::Register,
                                 [this](const json &payload, json &reply) {
                                     return HandleRegister(payload, reply);
                                 }));
    CHECK_STATUS(RegisterRequestHandler(
        mRpc, MemoryRpc::Confirm, DecodeConfirmRequest,
        [this](const ConfirmRequest &request) { return Confirm(request); }));
    CHECK_STATUS(RegisterRequestHandler(
        mRpc, MemoryRpc::Cancel, DecodeCancelRequest,
        [this](const CancelRequest &request) { return Cancel(request); }));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::Join,
        [this](const json &request, json &) { return Join(request); }, true));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::BeginLeave,
        [this](const json &request, json &) {
            return HandleBeginLeave(request);
        },
        true));
    CHECK_STATUS(RegisterRequestHandler(
        mRpc, MemoryRpc::FinishLeave, DecodeRegistrationIdRequest,
        [this](const RegistrationIdRequest &request) {
            return FinishLeave(request.id);
        }));
    CHECK_STATUS(RegisterHandler(
        mRpc, MemoryRpc::PublishRegion,
        [this](const json &request, json &) {
            return UpdateRegion(request, RegionUpdateAction::Publish);
        },
        true));
    return RegisterHandler(
        mRpc, MemoryRpc::RevokeRegion,
        [this](const json &request, json &) {
            return UpdateRegion(request, RegionUpdateAction::Revoke);
        },
        true);
}

Status MemoryEngineServer::Impl::HandleRegister(const json &payload,
                                                json &reply) {
    RegisterRequest request;
    const auto decodeRet = DecodeRegisterRequest(payload, request);
    if (!decodeRet.ok()) [[unlikely]] {
        LOG(ERROR) << "Failed to decode MemoryEngine Register request, error:"
                   << decodeRet.message() << ".";
        return decodeRet;
    }

    RegisterResponse response;
    CHECK_STATUS(Register(request, response));
    reply = EncodeRegisterResponse(response);
    return Status::OK();
}

Status MemoryEngineServer::Impl::HandleBeginLeave(const json &payload) {
    Mutation mutation(mMutating);
    if (!mutation.Acquired()) {
        return Status::TooManyRequests(
            "MemoryEngine membership operation in progress");
    }
    RegistrationIdRequest request;
    CHECK_STATUS(DecodeRegistrationIdRequest(payload, request));
    return BeginLeave(request.id);
}

Status MemoryEngineServer::Impl::ClaimRank(std::optional<uint32_t> requested,
                                           uint32_t &rank) {
    if (mFreeRanks.empty()) {
        return Status::TooManyRequests("No free MemoryEngine rank");
    }
    const auto freeRank =
        requested ? mFreeRanks.find(*requested) : mFreeRanks.begin();
    if (freeRank == mFreeRanks.end()) {
        return Status::InvalidEntry(
            "Requested MemoryEngine rank is already in use");
    }
    rank = *freeRank;
    mFreeRanks.erase(freeRank);
    return Status::OK();
}

void MemoryEngineServer::Impl::ReleaseRank(uint32_t rank) {
    mFreeRanks.emplace(rank);
}

void MemoryEngineServer::Impl::ResetUnconfirmedLayout() {
    if (!mLayoutConfirmed && mRegistrations.empty()) {
        mLayout = {};
        mFreeRanks.clear();
    }
}

Status MemoryEngineServer::Impl::Register(const RegisterRequest &request,
                                          RegisterResponse &response) {
    const auto &layout = request.layout;
    std::lock_guard lock(mMutex);
    if (mLayout == Layout{}) {
        std::set<uint32_t> freeRanks;
        for (uint32_t rank = 0; rank < layout.worldSize; ++rank) {
            freeRanks.emplace_hint(freeRanks.end(), rank);
        }
        mFreeRanks = std::move(freeRanks);
        mLayout = layout;
    }
    if (layout != mLayout) {
        LOG(ERROR) << "MemoryEngine Register layout differs from cluster, "
                      "registration ID:"
                   << request.id << ", client world size:" << layout.worldSize
                   << ", cluster world size:" << mLayout.worldSize
                   << ", client host window bytes:" << layout.hostWindow
                   << ", cluster host window bytes:" << mLayout.hostWindow
                   << ", client device window bytes:" << layout.deviceWindow
                   << ", cluster device window bytes:" << mLayout.deviceWindow
                   << ".";
        return Status::InvalidArgument(
            "MemoryEngine rank layout differs from registered server layout");
    }
    response.gvaBase = GVA_RESERVE_BASE;
    auto found = mRegistrations.find(request.id);
    if (found != mRegistrations.end()) {
        if (found->second.callback != request.callbackAddress ||
            (request.requestedRank &&
             *request.requestedRank != found->second.rank)) {
            LOG(WARNING) << "MemoryEngine Register ID is already in use, "
                            "registration ID:"
                         << request.id
                         << ", registered rank:" << found->second.rank
                         << ", requested rank:"
                         << (request.requestedRank
                                 ? std::to_string(*request.requestedRank)
                                 : "auto")
                         << ".";
            return Status::InvalidEntry(
                "MemoryEngine registration ID already in use");
        }
        response.rank = found->second.rank;
        return Status::OK();
    }

    uint32_t rank{};
    const auto status = ClaimRank(request.requestedRank, rank);
    if (!status.ok()) {
        LOG(WARNING)
            << "MemoryEngine Register could not claim a rank, registration ID:"
            << request.id << ", requested rank:"
            << (request.requestedRank ? std::to_string(*request.requestedRank)
                                      : "auto")
            << ", free rank count:" << mFreeRanks.size()
            << ", status:" << static_cast<uint16_t>(status.code()) << ".";
        return status;
    }
    mRegistrations.emplace(
        request.id, Registration{rank, request.id, request.callbackAddress});
    response.rank = rank;
    return Status::OK();
}

Status MemoryEngineServer::Impl::Confirm(const ConfirmRequest &request) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(request.id);
    if (found == mRegistrations.end() || found->second.rank != request.rank) {
        LOG(WARNING) << "MemoryEngine Confirm registration unknown or "
                        "mismatched, registration ID:"
                     << request.id << ", reported rank:" << request.rank
                     << ", registered rank:"
                     << (found != mRegistrations.end()
                             ? std::to_string(found->second.rank)
                             : "unknown")
                     << ".";
        return Status::InvalidEntry(
            "MemoryEngine registration unknown or mismatched");
    }
    mLayoutConfirmed = true;
    if (found->second.state == MemberState::Pending) {
        found->second.state = MemberState::Registered;
    }
    return Status::OK();
}

Status MemoryEngineServer::Impl::Cancel(const CancelRequest &request) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(request.id);
    if (found != mRegistrations.end() &&
        found->second.callback == request.callbackAddress) {
        if (found->second.state != MemberState::Pending &&
            found->second.state != MemberState::Registered) {
            LOG(WARNING)
                << "MemoryEngine Cancel requires unsharing, registration ID:"
                << request.id << ", rank:" << found->second.rank << ".";
            return Status::InvalidEntry(
                "Unshare joined MemoryEngine rank before canceling");
        }
        ReleaseRank(found->second.rank);
        mRegistrations.erase(found);
        ResetUnconfirmedLayout();
    }
    return Status::OK();
}

Status MemoryEngineServer::Impl::PrepareLeave(
    const std::string &id, std::vector<PeerCallback> &calls) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(id);
    if (found == mRegistrations.end() || found->second.leavePrepared) {
        return Status::OK();
    }
    auto &member = found->second;
    member.state = MemberState::Leaving;
    if (!member.generation) {
        return Status::OK();
    }

    for (const auto &[peerId, peer] : mRegistrations) {
        if (peerId == id || !peer.generation) {
            continue;
        }
        calls.push_back(UnshareRequest(peer, member));
    }
    return Status::OK();
}

Status MemoryEngineServer::Impl::BeginLeave(const std::string &id) {
    std::vector<PeerCallback> calls;
    CHECK_STATUS(PrepareLeave(id, calls));
    const auto deadline = Clock::now() + RPC_TIMEOUT;
    CHECK_STATUS(
        SendToPeersInParallel(mRpc, MemoryRpc::UnsharePeer, calls, deadline));
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(id);
    if (found != mRegistrations.end()) {
        found->second.leavePrepared = true;
    }
    return Status::OK();
}

Status MemoryEngineServer::Impl::FinishLeave(const std::string &id) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(id);
    if (found == mRegistrations.end()) {
        return Status::OK();
    }
    if (!found->second.leavePrepared) {
        LOG(WARNING)
            << "MemoryEngine FinishLeave requires unsharing, registration ID:"
            << id << ", rank:" << found->second.rank << ".";
        return Status::InvalidEntry(
            "MemoryEngine rank has not finished unsharing");
    }
    ReleaseRank(found->second.rank);
    mRegistrations.erase(found);
    ResetUnconfirmedLayout();
    return Status::OK();
}

Status MemoryEngineServer::Impl::PrepareJoin(const JoinRequest &request,
                                             Registration &member,
                                             std::vector<Registration> &peers) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(request.id);
    if (found == mRegistrations.end() ||
        found->second.state == MemberState::Pending ||
        found->second.state == MemberState::Leaving) {
        LOG(WARNING)
            << "MemoryEngine Join registration unavailable, registration ID:"
            << request.id << ", rank:"
            << (found != mRegistrations.end()
                    ? std::to_string(found->second.rank)
                    : "unknown")
            << ".";
        return Status::InvalidEntry("MemoryEngine registration unavailable");
    }

    auto &current = found->second;
    if (current.state == MemberState::Joined) {
        if (current.segment != request.segment) {
            LOG(ERROR) << "MemoryEngine Join rank already uses another "
                          "segment, registration ID:"
                       << request.id << ", rank:" << current.rank
                       << ", generation:" << current.generation << ".";
            return Status::InvalidEntry(
                "MemoryEngine rank already joined with another segment");
        }
        member = current;
        return Status::OK();
    }

    if (current.state == MemberState::Registered) {
        current.segment = request.segment;
        current.generation = ++mGeneration;
    }
    for (const auto &[peerId, peer] : mRegistrations) {
        if (peerId != request.id && peer.state == MemberState::Joined) {
            peers.push_back(peer);
        }
    }
    member = current;
    current.state = MemberState::Joining;
    return Status::OK();
}

Status MemoryEngineServer::Impl::SharePeersForJoin(
    const Registration &member, const std::vector<Registration> &peers) {
    if (peers.empty()) {
        return Status::OK();
    }

    std::vector<PeerCallback> calls;
    calls.reserve(peers.size() + 1);
    SharePeersRequest joinerRequest{member.id, {}};
    SharePeersRequest existingRegions{member.id, {}};
    joinerRequest.peers.reserve(peers.size());
    for (const auto &peer : peers) {
        auto request =
            EncodeSharePeersRequest({peer.id, {BuildSharedPeer(peer, member)}});
        calls.push_back(
            {{peer.callback, std::move(request)}, peer.rank, member.rank});
        auto shared = BuildSharedPeer(member, peer);
        joinerRequest.peers.push_back(shared);
        for (const auto &[address, region] : peer.regions) {
            if (!region.revoking) {
                shared.regions.push_back(region);
            }
        }
        if (!shared.regions.empty()) {
            existingRegions.peers.push_back(std::move(shared));
        }
    }
    calls.push_back({{member.callback, EncodeSharePeersRequest(joinerRequest)},
                     member.rank,
                     std::nullopt});

    // Start both directions before waiting for peer readiness. Map existing
    // slices only after both sides acknowledge.
    const auto deadline = Clock::now() + JOIN_TIMEOUT;
    CHECK_STATUS(
        SendToPeersInParallel(mRpc, MemoryRpc::SharePeers, calls, deadline));
    if (existingRegions.peers.empty()) {
        return Status::OK();
    }
    const PeerCallback mapExisting{
        {member.callback, EncodeSharePeersRequest(existingRegions)},
        member.rank,
        std::nullopt};
    return SendToPeersInParallel(mRpc, MemoryRpc::SharePeers, {mapExisting},
                                 deadline);
}

Status MemoryEngineServer::Impl::RollbackJoin(
    const Registration &member, const std::vector<Registration> &peers) {
    std::vector<PeerCallback> calls;
    calls.reserve(peers.size() + peers.size());
    for (const auto &peer : peers) {
        calls.push_back(UnshareRequest(peer, member));
        calls.push_back(UnshareRequest(member, peer));
    }
    const auto deadline = Clock::now() + RPC_TIMEOUT;
    auto status =
        SendToPeersInParallel(mRpc, MemoryRpc::UnsharePeer, calls, deadline);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to roll back MemoryEngine join, registration ID:"
                   << member.id << ", rank:" << member.rank
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }
    std::lock_guard lock(mMutex);
    auto &current = mRegistrations.at(member.id);
    current.state = MemberState::Registered;
    return Status::OK();
}

Status MemoryEngineServer::Impl::Join(const json &payload) {
    Mutation mutation(mMutating);
    if (!mutation.Acquired()) {
        return Status::TooManyRequests(
            "MemoryEngine membership operation in progress");
    }
    JoinRequest request;
    auto status = DecodeJoinRequest(payload, request);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "Failed to decode MemoryEngine Join request, error:"
                   << status.message() << ".";
        return status;
    }

    Registration member;
    std::vector<Registration> peers;
    status = PrepareJoin(request, member, peers);
    if (!status.ok()) [[unlikely]] {
        LOG(ERROR) << "Failed to prepare Join, request ID:" << request.id
                   << ", segment:" << request.segment
                   << ", status:" << status.message() << ".";
        return status;
    }

    if (member.state == MemberState::Joined) {
        return Status::OK();
    }
    if (member.state == MemberState::Joining) {
        CHECK_STATUS(RollbackJoin(member, peers));
        peers.clear();
        CHECK_STATUS(PrepareJoin(request, member, peers));
    }

    status = SharePeersForJoin(member, peers);
    if (status.ok()) {
        std::lock_guard lock(mMutex);
        mRegistrations.at(request.id).state = MemberState::Joined;
        return status;
    }
    const auto cleanup = RollbackJoin(member, peers);
    return cleanup.ok() ? status : cleanup;
}

Status MemoryEngineServer::Impl::PrepareRegion(
    const std::string &id, const GvaRegion &region, RegionUpdateAction action,
    std::vector<PeerCallback> &calls) {
    std::lock_guard lock(mMutex);
    auto found = mRegistrations.find(id);
    const bool registered = found != mRegistrations.end();
    if (!registered || found->second.state != MemberState::Joined)
        [[unlikely]] {
        const auto state =
            registered
                ? MEMBER_STATE_NAMES[static_cast<size_t>(found->second.state)]
                : "unknown";
        LOG(WARNING) << "MemoryEngine region owner rejected, registration ID:"
                     << id << ", rank:"
                     << (registered ? std::to_string(found->second.rank)
                                    : "unknown")
                     << ", state:" << state << ", bytes:" << region.size << ".";
        return Status::InvalidEntry("MemoryEngine owner is not joined");
    }
    auto &owner = found->second;

    const bool publish = action == RegionUpdateAction::Publish;
    const auto existing = owner.regions.find(region.address);
    if (publish && owner.revokedRegions.contains(region.address)) {
        LOG(WARNING) << "Region was already revoked, registration ID:" << id
                     << ", rank:" << owner.rank << ", bytes:" << region.size
                     << ".";
        return Status::InvalidEntry("MemoryEngine region was already revoked");
    }
    if (existing != owner.regions.end() &&
        existing->second.size != region.size) {
        LOG(ERROR) << "Region size conflicts with existing allocation, "
                      "registration ID:"
                   << id << ", rank:" << owner.rank << ", bytes:" << region.size
                   << ", registered bytes:" << existing->second.size << ".";
        return Status::InvalidArgument("Conflicting MemoryEngine region size");
    }
    if (publish && existing != owner.regions.end()) {
        return Status::OK();
    }
    if (publish && RegionOverlaps(owner.regions, region)) {
        LOG(ERROR) << "Region overlaps an existing allocation, registration ID:"
                   << id << ", rank:" << owner.rank << ", bytes:" << region.size
                   << ".";
        return Status::InvalidArgument(
            "MemoryEngine region overlaps an existing allocation");
    }
    if (!publish) {
        owner.revokedRegions.insert(region.address);
        if (existing != owner.regions.end()) {
            existing->second.revoking = true;
        }
    }

    for (const auto &[peerId, peer] : mRegistrations) {
        const bool available =
            publish ? peer.state == MemberState::Joined : peer.generation != 0;
        if (peerId == id || !available) {
            continue;
        }
        const PeerRequest request{peerId, owner.rank,
                                  std::max(peer.generation, owner.generation)};
        calls.push_back(
            {{peer.callback, EncodePeerRegionRequest(request, region)},
             peer.rank,
             owner.rank});
    }
    return Status::OK();
}

void MemoryEngineServer::Impl::CommitRegion(const std::string &id,
                                            const GvaRegion &region,
                                            RegionUpdateAction action) {
    std::lock_guard lock(mMutex);
    auto &regions = mRegistrations.at(id).regions;
    if (action == RegionUpdateAction::Publish) {
        regions.try_emplace(region.address, region);
    } else {
        regions.erase(region.address);
    }
}

Status MemoryEngineServer::Impl::UpdateRegion(const json &payload,
                                              RegionUpdateAction action) {
    Mutation mutation(mMutating, false);
    if (!mutation.Acquired()) {
        return Status::TooManyRequests(
            "MemoryEngine region operation in progress");
    }
    RegionRequest request;
    const auto decodeRet = DecodeRegionRequest(payload, request);
    if (!decodeRet.ok()) [[unlikely]] {
        LOG(ERROR)
            << "Failed to decode MemoryEngine region update request, error:"
            << decodeRet.message() << ".";
        return decodeRet;
    }

    const auto &id = request.id;
    const auto &region = request.region;
    OwnerMutation owner(mMutex, mUpdatingOwners, id);
    if (!owner.Acquired()) {
        return Status::TooManyRequests(
            "MemoryEngine owner region operation in progress");
    }
    std::vector<PeerCallback> peers;
    CHECK_STATUS(PrepareRegion(id, region, action, peers));
    const bool publish = action == RegionUpdateAction::Publish;
    const auto op = publish ? MemoryRpc::MapRegion : MemoryRpc::UnmapRegion;
    auto status =
        SendToPeersInParallel(mRpc, op, peers, Clock::now() + RPC_TIMEOUT);
    if (!status.ok()) {
        if (publish) {
            const auto deadline = Clock::now() + RPC_TIMEOUT;
            const auto cleanup = SendToPeersInParallel(
                mRpc, MemoryRpc::UnmapRegion, peers, deadline);
            if (!cleanup.ok()) {
                return cleanup;
            }
        }
        return status;
    }
    CommitRegion(id, region, action);
    return Status::OK();
}

MemoryEngineServer &MemoryEngineServer::Instance() {
    static MemoryEngineServer instance;
    return instance;
}

MemoryEngineServer::MemoryEngineServer() = default;

MemoryEngineServer::~MemoryEngineServer() = default;

Status MemoryEngineServer::Start(const Config &config) {
    Endpoint endpoint;
    const auto parsed =
        ParseEndpoint(config.get(config_keys::CONFIG_SERVER_URL, ""), endpoint);
    if (!parsed.ok()) {
        LOG(ERROR) << "Invalid MemoryEngine server endpoint, config:"
                   << config_keys::CONFIG_SERVER_URL
                   << ", status:" << static_cast<uint16_t>(parsed.code())
                   << ".";
        return parsed;
    }

    std::lock_guard lock(mLifecycleMutex);
    if (mImpl) {
        return mImpl->CheckEndpoint(endpoint);
    }

    auto impl = std::unique_ptr<Impl>(new (std::nothrow) Impl);
    if (!impl) [[unlikely]] {
        return Status::InternalError(
            "Could not allocate MemoryEngineServer state");
    }
    const auto status = impl->Start(endpoint);
    if (!status.ok()) {
        LOG(ERROR) << "Failed to start MemoryEngine server, port:"
                   << endpoint.port
                   << ", status:" << static_cast<uint16_t>(status.code())
                   << ".";
        return status;
    }

    impl->mEndpoint = std::move(endpoint);
    mImpl = std::move(impl);
    return Status::OK();
}

Status MemoryEngineServer::Start() {
    Config config;
    CHECK_STATUS(LoadMemoryEngineConfig(config));
    return Start(config);
}

void MemoryEngineServer::Stop() {
    std::lock_guard lock(mLifecycleMutex);
    mImpl.reset();
}

}  // namespace tent
}  // namespace mooncake
