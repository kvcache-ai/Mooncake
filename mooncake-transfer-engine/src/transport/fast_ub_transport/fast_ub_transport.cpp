/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "transport/fast_ub_transport/fast_ub_transport.h"

#include "urma/urma_manager.h"

namespace mooncake::fast_ub_transport {
namespace {

Status CheckReady()
{
    return IsFastUbTransportEnabled() ? Status::OK() : Status(K_NOT_READY, "FastUbTransport is not initialized");
}

Status ConstructIdentity(const std::string &peer, UrmaHandshakeReqPb &request)
{
    auto &manager = UrmaManager::Instance();
    uint32_t jettyId = 0;
    RETURN_IF_NOT_OK(manager.GetOrCreateLocalJetty(peer, jettyId, JettyType::RECV));
    std::shared_ptr<UrmaJetty> jetty;
    RETURN_IF_NOT_OK(manager.GetLocalJetty(peer, jetty, JettyType::RECV));

    auto info = manager.GetLocalUrmaInfo();
    info.jfrId = jettyId;
    urma_rjetty_t *context = nullptr;
    uint32_t length = 0;
    auto rc = ds_urma_get_rjetty(jetty->Raw(), &context, &length);
    if (context != nullptr) {
        Raii release([context] { ds_urma_put_rjetty(context); });
        if (rc == URMA_SUCCESS && length != 0) {
            info.rjettyBuf.assign(reinterpret_cast<const char *>(context), length);
        }
    }
    info.ToProto(request);
    request.set_client_id(RuntimeConfig().connection_id);
    return Status::OK();
}

Status ValidateSources(const std::vector<LocalSgeInfo> &sources)
{
    uint64_t total = 0;
    for (const auto &source : sources) {
        RETURN_IF_NOT_OK(ValidateLocalSge(source));
        CHECK_FAIL_RETURN_STATUS(source.writeSize <= UINT64_MAX - total, K_OUT_OF_RANGE,
                                 "URMA gather length overflows");
        total += source.writeSize;
    }
    return Status::OK();
}

}  // namespace

Status InitializeFastUbTransport(const FastUbTransportConfig &config)
{
    CHECK_FAIL_RETURN_STATUS(!config.host.empty() && config.port >= 0 && config.port <= 65535
                                 && !config.device_name.empty() && config.urma_send_jetty_lane_pool_size > 0
                                 && config.urma_send_lane_count_per_peer > 0
                                 && config.ub_numa_rr_type <= static_cast<uint32_t>(UbNumaRrType::PER_POST)
                                 && config.ub_numa_src_chip_policy
                                        <= static_cast<uint32_t>(UbNumaSrcChipPolicy::ROUND_ROBIN_WITH_AFFINITY)
                                 && config.urma_perf_interval_ms > 0,
                             K_INVALID, "Invalid FastUbTransport configuration");
    try {
        return UrmaManager::Instance().Init(config);
    } catch (const std::exception &error) {
        return {K_RUNTIME_ERROR, error.what()};
    }
}

bool IsFastUbTransportEnabled()
{
    return UrmaManager::Instance().IsReady();
}

Status RegisterFastUbTransportMemory(void *address, uint64_t size)
{
    RETURN_IF_NOT_OK(CheckReady());
    const auto base = reinterpret_cast<uint64_t>(address);
    RETURN_IF_NOT_OK(ValidateRemoteSpan(base, size, 0, size));
    return UrmaManager::Instance().RegisterSegment(base, size);
}

Status ConstructHandshakePb(const std::string &peer, UrmaHandshakeReqPb &request, const std::string &entityId)
{
    request.Clear();
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_IF_NOT_OK(ConstructIdentity(peer, request));
    if (!entityId.empty()) request.set_client_entity_id(entityId);
    return UrmaManager::Instance().GetSegmentInfo(request);
}

Status ExchangeJfr(const UrmaHandshakeReqPb &request, UrmaHandshakeRspPb &response)
{
    response.Clear();
    RETURN_IF_NOT_OK(CheckReady());
    auto &manager = UrmaManager::Instance();
    uint64_t address = 0;
    uint64_t offset = 0;
    const auto probeStatus = manager.GetRecoveryProbeSegmentInfo(address, offset);
    LOG_IF_ERROR(probeStatus, "URMA recovery probe buffer unavailable");
    RETURN_IF_NOT_OK(manager.ExchangeJfr(request, response));
    if (response.has_hand_shake()) {
        response.mutable_hand_shake()->set_client_id(RuntimeConfig().connection_id);
        if (probeStatus.IsOk()) {
            auto *probe = response.mutable_recovery_probe_addr();
            probe->set_seg_va(address);
            probe->set_seg_data_offset(offset);
            probe->mutable_request_address()->CopyFrom(response.hand_shake().address());
            probe->set_client_id(response.hand_shake().client_id());
        }
    }
    return Status::OK();
}

Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &response)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().FinalizeOutboundConnection(response, UrmaManager::ConnectionOwnership::WORKER_OWNED);
}

Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &response, std::shared_ptr<UrmaConnection> &owner)
{
    RETURN_IF_NOT_OK(CheckReady());
    CHECK_FAIL_RETURN_STATUS(!owner, K_INVALID, "Release the existing URMA connection reference first");
    return UrmaManager::Instance().FinalizeOutboundConnection(response, UrmaManager::ConnectionOwnership::CLIENT_REF,
                                                               &owner);
}

void ReleasePeerConnection(std::shared_ptr<UrmaConnection> &owner)
{
    if (owner && IsFastUbTransportEnabled()) {
        const auto address = owner->GetUrmaJfrInfo().localAddress.ToString();
        UrmaManager::Instance().ReleaseClientConnection(address, owner);
    }
    owner.reset();
}

Status CheckTransportConnectionStable(const std::string &peer, const std::string &instanceId,
                                      const std::string &fallbackAddress)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().CheckUrmaConnectionStable(peer, instanceId, fallbackAddress);
}

Status GetLocalTransportInstanceId(std::string &instanceId)
{
    RETURN_IF_NOT_OK(CheckReady());
    instanceId = UrmaManager::Instance().GetLocalUrmaInfo().uniqueInstanceId;
    return Status::OK();
}

Status RemoveRemoteFastUbTransportNode(const std::string &peer)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().RemoveRemoteDevice(peer);
}

Status RemoveRemoteFastUbTransportClient(const std::string &entityId)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().RemoveRemoteClient(entityId);
}

Status ConstructRecoveryProbeHandshakePb(const std::string &peer, UrmaHandshakeReqPb &request,
                                         UrmaRemoteAddrPb &probeAddress)
{
    request.Clear();
    probeAddress.Clear();
    RETURN_IF_NOT_OK(CheckReady());
    auto &manager = UrmaManager::Instance();
    uint64_t base = 0;
    uint64_t offset = 0;
    RETURN_IF_NOT_OK(manager.GetRecoveryProbeSegmentInfo(base, offset));
    RETURN_IF_NOT_OK(ConstructIdentity(peer, request));
    RETURN_IF_NOT_OK(manager.GetSegmentInfo(base, *request.add_seg_infos()));
    probeAddress.set_seg_va(base);
    probeAddress.set_seg_data_offset(offset);
    probeAddress.mutable_request_address()->CopyFrom(request.address());
    probeAddress.set_client_id(request.client_id());
    return Status::OK();
}

Status ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &request)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().ImportRecoveryProbeHandshake(request);
}

Status ProbeUbDataPlane(const UrmaHandshakeRspPb &response, UrmaWriteFailure *failure)
{
    RETURN_IF_NOT_OK(CheckReady());
    CHECK_FAIL_RETURN_STATUS(response.has_recovery_probe_addr(), K_NOT_SUPPORTED, "No peer URMA recovery probe");
    LocalSgeInfo source{};
    RETURN_IF_NOT_OK(UrmaManager::Instance().GetRecoveryProbeSourceInfo(source.segAddr, source.segSize, source.sgeAddr));
    source.writeSize = 1;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(500);
    const RemainingTime remaining = [deadline] {
        return std::max<int64_t>(0, std::chrono::duration_cast<std::chrono::milliseconds>(
                                       deadline - std::chrono::steady_clock::now()).count());
    };
    std::vector<uint64_t> events;
    return UrmaWritePayload(response.recovery_probe_addr(), source, true, remaining, events, nullptr, failure);
}

Status GetLocalUbPortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor)
{
    monitor.reset();
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().GetOrCreatePortHealthMonitor(monitor);
}

void TriggerLocalUbPortHealthQuery()
{
    if (IsFastUbTransportEnabled()) UrmaManager::Instance().TriggerClientPortHealthQuery();
}

Status UrmaWritePayload(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local, bool blocking,
                        const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                        std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                        std::optional<UrmaLateCompletionContext> lateCompletion)
{
    eventKeys.clear();
    if (failure != nullptr) *failure = {};
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_IF_NOT_OK(ValidateLocalSge(local));
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().UrmaWritePayload(remote, local.segAddr, local.segSize, local.sgeAddr, 0,
                                                    local.writeSize, 0, local.srcChipId, RemoteChipId(remote),
                                                    blocking, eventKeys, std::move(waiter), failure,
                                                    std::move(lateCompletion));
}

Status UrmaRead(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local, const RemainingTime &remainingTime,
                std::vector<uint64_t> &eventKeys)
{
    eventKeys.clear();
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_OK_IF_TRUE(local.writeSize == 0);
    RETURN_IF_NOT_OK(ValidateLocalSge(local));
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().UrmaRead(remote, local.segAddr, local.segSize, local.sgeAddr, local.writeSize, 0,
                                            eventKeys);
}

Status UrmaGatherWrite(const RemoteSegInfo &remote, const std::vector<LocalSgeInfo> &sources, bool blocking,
                       const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                       std::optional<UrmaLateCompletionContext> lateCompletion, const UrmaRemoteAddrPb *peer)
{
    eventKeys.clear();
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_IF_NOT_OK(ValidateSources(sources));
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().UrmaGatherWrite(remote, sources, blocking, eventKeys, std::move(lateCompletion), peer);
}

Status AcquireUrmaSendLane(const UrmaRemoteAddrPb &remote, const RemainingTime &remainingTime,
                           std::shared_ptr<UrmaSendLaneLease> &lane)
{
    RETURN_IF_NOT_OK(CheckReady());
    CHECK_FAIL_RETURN_STATUS(!lane, K_INVALID, "Seal and release the existing send lane first");
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().AcquireSendLane(remote, lane);
}

Status SealUrmaSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &lane)
{
    RETURN_IF_NOT_OK(CheckReady());
    return UrmaManager::Instance().SealSendLaneLease(lane);
}

Status UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local, bool blocking,
                                const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                                const std::shared_ptr<UrmaSendLaneLease> &lane, std::shared_ptr<EventWaiter> waiter,
                                UrmaWriteFailure *failure, std::optional<UrmaLateCompletionContext> lateCompletion)
{
    eventKeys.clear();
    if (failure != nullptr) *failure = {};
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_IF_NOT_OK(ValidateLocalSge(local));
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().UrmaWritePayloadWithLane(
        remote, local.segAddr, local.segSize, local.sgeAddr, 0, local.writeSize, 0, local.srcChipId, RemoteChipId(remote),
        blocking, eventKeys, lane, std::move(waiter), failure, std::move(lateCompletion));
}

Status UrmaGatherWriteWithLane(const RemoteSegInfo &remote, const std::vector<LocalSgeInfo> &sources, bool blocking,
                               const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                               const std::shared_ptr<UrmaSendLaneLease> &lane,
                               std::optional<UrmaLateCompletionContext> lateCompletion)
{
    eventKeys.clear();
    RETURN_IF_NOT_OK(CheckReady());
    RETURN_IF_NOT_OK(ValidateSources(sources));
    const DeadlineScope budget(remainingTime);
    return UrmaManager::Instance().UrmaGatherWriteWithLane(
        remote, sources, blocking, eventKeys, lane, std::move(lateCompletion));
}

Status WaitFastUbTransportEvent(std::vector<uint64_t> &keys, const RemainingTime &remainingTime,
                               const ErrorHandler &errorHandler)
{
    return WaitFastUbTransportEventWithFailure(keys, remainingTime, errorHandler, nullptr);
}

Status WaitFastUbTransportEventWithFailure(std::vector<uint64_t> &keys, const RemainingTime &remainingTime,
                                          const ErrorHandler &errorHandler, UrmaWriteFailure *failure)
{
    RETURN_IF_NOT_OK(CheckReady());
    auto &manager = UrmaManager::Instance();
    UrmaSequentialWaitContext waitContext;
    Status firstError = Status::OK();
    for (uint64_t key : keys) {
        auto rc = manager.WaitToFinish(key, remainingTime ? remainingTime() : 0, failure, &waitContext);
        if (rc.IsError() && firstError.IsOk()) firstError = errorHandler ? errorHandler(rc) : rc;
    }
    return firstError;
}

}  // namespace mooncake::fast_ub_transport
