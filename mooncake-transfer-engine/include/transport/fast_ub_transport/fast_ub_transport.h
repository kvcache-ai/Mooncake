#pragma once

#include "fast_ub_transport.pb.h"
#include "transport/fast_ub_transport/event.h"
#include "transport/fast_ub_transport/fast_ub_transport_types.h"
#include "transport/fast_ub_transport/ub_port_health.h"

namespace mooncake::fast_ub_transport {

// Initializes the process singleton. The first initialization fixes the configuration.
// The process must grant this module sole ownership of the URMA runtime.
Status InitializeFastUbTransport(const FastUbTransportConfig &config);
bool IsFastUbTransportEnabled();

// The registered Host mapping must remain valid for the lifetime of the URMA runtime.
Status RegisterFastUbTransportMemory(void *address, uint64_t size);

Status ConstructHandshakePb(const std::string &peer, UrmaHandshakeReqPb &request,
                            const std::string &entityId = {});
Status ExchangeJfr(const UrmaHandshakeReqPb &request, UrmaHandshakeRspPb &response);
Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &response);
Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &response, std::shared_ptr<UrmaConnection> &owner);

// Releases the retained reference and clears the handle.
void ReleasePeerConnection(std::shared_ptr<UrmaConnection> &owner);
Status CheckTransportConnectionStable(const std::string &peer, const std::string &instanceId,
                                      const std::string &fallbackAddress = {});
Status GetLocalTransportInstanceId(std::string &instanceId);
Status RemoveRemoteFastUbTransportNode(const std::string &peer);
Status RemoveRemoteFastUbTransportClient(const std::string &entityId);

Status ConstructRecoveryProbeHandshakePb(const std::string &peer, UrmaHandshakeReqPb &request,
                                         UrmaRemoteAddrPb &probeAddress);
Status ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &request);
Status ProbeUbDataPlane(const UrmaHandshakeRspPb &response, UrmaWriteFailure *failure = nullptr);
// The process singleton owns the monitor lifecycle.
Status GetLocalUbPortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor);
void TriggerLocalUbPortHealthQuery();

// seg_data_offset is relative to remote seg_va. Local sgeAddr is the first payload byte.
// remainingTime supplies a shared steady-clock budget in milliseconds, including failure cleanup.
// A successful asynchronous submission returns event keys to consume exactly once.
// Blocking submissions wait internally. Error paths may have submitted WRs. Keep the affected
// byte ranges valid until completion or until the provider has stopped DMA.
Status UrmaWritePayload(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local, bool blocking,
                        const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                        std::shared_ptr<EventWaiter> waiter = nullptr, UrmaWriteFailure *failure = nullptr,
                        std::optional<UrmaLateCompletionContext> lateCompletion = std::nullopt);
Status UrmaRead(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local,
                const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys);
Status UrmaGatherWrite(const RemoteSegInfo &remote, const std::vector<LocalSgeInfo> &sources, bool blocking,
                       const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                       std::optional<UrmaLateCompletionContext> lateCompletion = std::nullopt,
                       const UrmaRemoteAddrPb *peer = nullptr);

// Seal the lease after the last submission, including on error. Wait for all returned keys separately.
Status AcquireUrmaSendLane(const UrmaRemoteAddrPb &remote, const RemainingTime &remainingTime,
                           std::shared_ptr<UrmaSendLaneLease> &lane);
Status SealUrmaSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &lane);
Status UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &remote, const LocalSgeInfo &local, bool blocking,
                                const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                                const std::shared_ptr<UrmaSendLaneLease> &lane,
                                std::shared_ptr<EventWaiter> waiter = nullptr, UrmaWriteFailure *failure = nullptr,
                                std::optional<UrmaLateCompletionContext> lateCompletion = std::nullopt);
Status UrmaGatherWriteWithLane(const RemoteSegInfo &remote, const std::vector<LocalSgeInfo> &sources,
                               bool blocking, const RemainingTime &remainingTime, std::vector<uint64_t> &eventKeys,
                               const std::shared_ptr<UrmaSendLaneLease> &lane,
                               std::optional<UrmaLateCompletionContext> lateCompletion = std::nullopt);

// Consumes each listed event. A wait timeout alone does not establish that DMA has finished.
Status WaitFastUbTransportEvent(std::vector<uint64_t> &keys, const RemainingTime &remainingTime,
                               const ErrorHandler &errorHandler = {});
Status WaitFastUbTransportEventWithFailure(std::vector<uint64_t> &keys, const RemainingTime &remainingTime,
                                          const ErrorHandler &errorHandler, UrmaWriteFailure *failure);

}  // namespace mooncake::fast_ub_transport
