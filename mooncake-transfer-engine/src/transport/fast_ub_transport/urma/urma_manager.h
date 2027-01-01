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

/**
 * Description: Urma manager for urma context, jfce, jfs, jfr, jfc queues, etc.
 */
#ifndef MOONCAKE_FAST_UB_TRANSPORT_URMA_MANAGER_H
#define MOONCAKE_FAST_UB_TRANSPORT_URMA_MANAGER_H

#include <chrono>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>
#include <unordered_map>
#include <tbb/concurrent_hash_map.h>

#include "common/support.h"
#include "transport/fast_ub_transport/ub_port_health.h"
#include "urma/urma_async_event_handler.h"
#include "urma/urma_dlopen_util.h"

#include "urma/urma_info.h"
#include "urma/urma_resource.h"
#include "fast_ub_transport.pb.h"

namespace mooncake::fast_ub_transport {


#define MAX_POLL_JFC_TRY_CNT 10

using TbbUrmaConnectionMap = tbb::concurrent_hash_map<std::string, std::shared_ptr<UrmaConnection>>;
using TbbEventMap = tbb::concurrent_hash_map<uint64_t, std::shared_ptr<UrmaEvent>>;
using TbbJettyMap = tbb::concurrent_hash_map<std::string, std::shared_ptr<UrmaJetty>>;

/**
 * @brief Own the local resources required by one synchronous receive-provider post.
 *
 * The segment accessor keeps the registered local segment alive, while the post permit prevents
 * the shared receive Jetty from being modified or deleted until this lease is destroyed.
 */
class UrmaRecvTargetLease {
public:
    UrmaRecvTargetLease() = default;
    ~UrmaRecvTargetLease() = default;

    UrmaRecvTargetLease(const UrmaRecvTargetLease &) = delete;
    UrmaRecvTargetLease &operator=(const UrmaRecvTargetLease &) = delete;
    UrmaRecvTargetLease(UrmaRecvTargetLease &&) = delete;
    UrmaRecvTargetLease &operator=(UrmaRecvTargetLease &&) = delete;

    urma_target_seg_t *TargetSeg() const
    {
        return segmentAccessor_->second->Raw();
    }

    urma_jfr_t *TargetJfr() const
    {
        return targetJfr_;
    }

    urma_jetty_t *TargetJetty() const
    {
        return postPermit_.Raw();
    }

private:
    friend class UrmaManager;

    void Reset()
    {
        postPermit_ = {};
        segmentAccessor_.release();
        targetJfr_ = nullptr;
    }

    // Keep this declaration order: destruction releases the permit before the segment accessor.
    UrmaLocalSegmentMap::const_accessor segmentAccessor_;
    UrmaJetty::PostPermit postPermit_;
    urma_jfr_t *targetJfr_ = nullptr;
};

class UrmaManager {
    friend class UrmaAsyncEventHandler;

public:
    /**
     * @brief Singleton mode, obtaining instance.
     * @return Reference of UrmaManager
     */
    static UrmaManager &Instance();

    ~UrmaManager();

    /**
     * @brief Init a Urma device
     * @param[in] hostport
     * @return Status of the call.
     */
    Status Init(const FastUbTransportConfig &config);

    bool IsReady() const { return initState_.load(std::memory_order_acquire) == INITIALIZED; }
    Status GetOrCreatePortHealthMonitor(std::shared_ptr<UbPortHealthMonitor> &monitor);
    void TriggerClientPortHealthQuery();
    bool IsUbNumaAffinityConfigured() const;

    /**
     * @brief Get EID of the device
     * @return EID as String
     */
    std::string GetEid();

    /**
     * @brief Get uasid of the device
     * @return uasid as string
     */
    uint64_t GetUasid();

    /**
     * @brief Get or create a local Jetty.
     *        SEND Jettys are keyed by the remote connection key. RECV Jetty is process-level
     *        and shared by all remote import handshakes.
     * @param[in] key Connection key (remote address or client id) for SEND, diagnostic context for RECV.
     * @param[out] jettyId The Jetty ID to publish in the handshake.
     * @return Status of the call.
     */
    Status GetOrCreateLocalJetty(const std::string &key, uint32_t &jettyId, JettyType jettyType = JettyType::SEND);

    /**
     * @brief Get an existing local Jetty for a given connection key.
     * @param[in] key Connection key (remote address or client id).
     * @param[out] jetty Shared pointer to the existing Jetty.
     * @param[in] jettyType Jetty type.
     * @return Status of the call.
     */
    Status GetLocalJetty(const std::string &key, std::shared_ptr<UrmaJetty> &jetty,
                         JettyType jettyType = JettyType::SEND);

    /**
     * @brief Register segment
     * @param[in] segAddress Starting address of the segment
     * @param[in] segSize Size of the segment
     * @return Status of the call.
     */
    Status RegisterSegment(const uint64_t &segAddress, const uint64_t &segSize);

    /**
     * @brief Get the manager-owned memory segment used for UB recovery probes.
     * @param[out] segmentAddress Starting virtual address of the segment.
     * @param[out] dataOffset Data offset within the segment.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetRecoveryProbeSegmentInfo(uint64_t &segmentAddress, uint64_t &dataOffset);

    /**
     * @brief Get the manager-owned source segment used to issue UB recovery probes.
     * @param[out] segmentAddress Starting virtual address of the segment.
     * @param[out] segmentSize Registered size of the segment.
     * @param[out] dataAddress Address of the immutable probe byte.
     * @return K_OK on success; the error code otherwise.
     */
    Status GetRecoveryProbeSourceInfo(uint64_t &segmentAddress, uint64_t &segmentSize, uint64_t &dataAddress);

    /**
     * @brief Fill segment info into request
     * @param[out] handshakeReq The protobuf to fill with segment info
     * @return Status of the call.
     */
    Status GetSegmentInfo(UrmaHandshakeReqPb &handshakeReq);

    /**
     * @brief Fill one registered local segment into a handshake segment descriptor.
     * @param[in] segmentAddress Starting virtual address of the registered segment.
     * @param[out] segmentInfo The protobuf descriptor to fill.
     * @return Status of the call.
     */
    Status GetSegmentInfo(uint64_t segmentAddress, UrmaImportSegmentPb &segmentInfo);

    /**
     * @brief Fill local segment info into handshake response.
     */
    Status GetSegmentInfo(UrmaHandshakeRspPb &handshakeRsp);


    /**
     * @brief Does a RDMA write to remote worker memory location
     * 1. Registers the segment if address is not already registered
     * 2. Imports remote segment
     * 3. Does a urma write
     * @param[in] UrmaRemoteAddrPb Protobuf contians remote host address, remote urma segment address and data offset
     * @param[in] localSegAddress Starting address of the segment (e.g. Arena start address)
     * @param[in] localSegSize Total size of the segment (e.g. Arena size)
     * @param[in] localObjectAddress Object address
     * @param[in] readOffset Offset in the object to read
     * @param[in] readSize Size of the object
     * @param[in] metaDataSize Size of metadata (SHM metadata stored as part of object)
     * @param[in] blocking Whether to blocking wait for the urma_write to finish.
     * @param[out] eventKeys The new request id to wait for if not blocking.
     * @param[in] waiter The optional event waiter.
     * @return Status of the call.
     */
    Status UrmaWritePayload(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                            const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                            const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                            uint8_t srcChipId, uint8_t dstChipId, bool blocking, std::vector<uint64_t> &eventKeys,
                            std::shared_ptr<EventWaiter> waiter = nullptr, UrmaWriteFailure *failure = nullptr,
                            std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

    /**
     * @brief Acquire the single send lane owned by a worker-to-worker Batch Get RPC.
     * @param[in] urmaInfo Remote address information from one sub-request.
     * @param[out] laneLease RPC-scoped send lane lease.
     * @return Status of the call (K_URMA_TRY_AGAIN if the pool is exhausted).
     */
    Status AcquireSendLane(const UrmaRemoteAddrPb &urmaInfo,
                           std::shared_ptr<UrmaSendLaneLease> &laneLease);

    /**
     * @brief Write payloads using an already acquired Batch Get RPC lane.
     *
     * The caller owns the lease lifetime and seals it after all sub-requests have
     * finished creating events. This method never acquires or seals a Jetty lane.
     */
    Status UrmaWritePayloadWithLane(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                    const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                    const uint64_t &readOffset, const uint64_t &readSize,
                                    const uint64_t &metaDataSize, uint8_t srcChipId, uint8_t dstChipId,
                                    bool blocking, std::vector<uint64_t> &eventKeys,
                                    const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                    std::shared_ptr<EventWaiter> waiter = nullptr,
                                    UrmaWriteFailure *failure = nullptr,
                                    std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

    /**
     * @brief Does a RDMA read from remote worker memory location
     * 1. Registers the segment if address is not already registered
     * 2. Imports remote segment
     * 3. Does a urma read
     * @param[in] UrmaRemoteAddrPb Protobuf contians remote host address, remote urma segment address and data offset
     * @param[in] localSegAddress Starting address of the segment (e.g. Arena start address)
     * @param[in] localSegSize Total size of the segment (e.g. Arena size)
     * @param[in] localObjectAddress Object address
     * @param[in] dataSize Size of the object
     * @param[in] metaDataSize Size of metadata (SHM metadata stored as part of object)
     * @param[out] keys The new request id to wait for if not blocking.
     * @return Status of the call.
     */
    Status UrmaRead(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress, const uint64_t &localSegSize,
                    const uint64_t &localObjectAddress, const uint64_t &dataSize, const uint64_t &metaDataSize,
                    std::vector<uint64_t> &keys);

    /**
     * @brief Trigger UrmaManager logic to import segment and write payload, without memcopy.
     * @param[in] RemoteSegInfo  The remote destination address info of data.
     * @param[in] LocalSgeInfo   The local source address info of data.
     * @param[in] readOffset Offset in the object to read.
     * @param[in] blocking Whether to blocking wait for the urma_write to finish.
     * @param[out] eventKeys The new request id to wait for if not blocking.
     * @param[in] urmaInfo Original destination info for resolving a client connection if supplied.
     * @return Status of the call.
     */
    Status UrmaGatherWrite(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos, bool blocking,
                           std::vector<uint64_t> &eventKeys,
                           std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt,
                           const UrmaRemoteAddrPb *urmaInfo = nullptr);

    /**
     * @brief Gather write using an already acquired Batch Get RPC lane.
     * @see UrmaWritePayloadWithLane
     */
    Status UrmaGatherWriteWithLane(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                   bool blocking, std::vector<uint64_t> &eventKeys,
                                   const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                   std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt);

    /**
     * @brief Seal a Batch Get RPC send lane after no more WRs can be created.
     */
    Status SealSendLaneLease(const std::shared_ptr<UrmaSendLaneLease> &laneLease);

    /**
     * @brief Remove the connection-side state for a remote device.
     *        The local JFR is intentionally retained for worker reconnect/false-positive recovery.
     * @param[in] deviceId The device id to remove.
     * @return Status of the call.
     */
    Status RemoveRemoteDevice(const std::string &deviceId);


    /**
     * @brief Urma write operation waits on the CV to check completion status
     * @param[in] requestId unique id for the urma request (passed as user_ctx in urma_write)
     * @param[in] timeoutMs timeout waiting for the request to end
     * @param[in] failure Optional URMA provider or completion failure detail.
     * @param[in,out] waitContext Sequential wait context shared by chunks of one write.
     * @return Status of the call.
     */
    Status WaitToFinish(uint64_t requestId, int64_t timeoutMs, UrmaWriteFailure *failure = nullptr,
                        UrmaSequentialWaitContext *waitContext = nullptr);

    /**
     * @brief Converts Urma device eid to string
     * @param[in] eid Urma device eid object
     * @return String
     */
    static std::string EidToStr(const urma_eid_t &eid)
    {
        return std::string(reinterpret_cast<const char *>(eid.raw), URMA_EID_SIZE);
    }

    /**
     * @brief Converts a valid string to Urma Eid
     * @param[in] eid Urma device eid in string
     * @param[out] out Urma device eid object
     * @return String
     */
    static Status StrToEid(const std::string &eid, urma_eid_t &out);

    /**
     * @brief Exchange Jfr for URMA purposes.
     * @param[in] req Urma handshake request.
     * @param[out] rsp Urma handshake response.
     * @return Status of the call.
     */
    Status ExchangeJfr(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb &rsp);

    /**
     * @brief Import the peer Jetty and recovery segment without constructing a reverse handshake response.
     * @param[in] req Minimal recovery-probe handshake request.
     * @return Status of the call.
     */
    Status ImportRecoveryProbeHandshake(const UrmaHandshakeReqPb &req);

    /**
     * @brief Get local URMA JFR info
     * @return local UrmaJfrInfo
     */
    const UrmaJfrInfo &GetLocalUrmaInfo()
    {
        return localUrmaInfo_;
    }

    /**
     * @brief Check if the connection is stable.
     * @param[in] hostAddress The dst port address.
     * @param[in] instanceId The unqiue instance uuid from dst port.
     * @param[in] fallbackAddress Optional peer address used only when hostAddress has no connection at all.
     *                            Mirrors AcquireSendLane's address fallback; never applied to the stale
     *                            instance-id path so a real inconsistency stays visible.
     * @return Status of the connection.
     */
    Status CheckUrmaConnectionStable(const std::string &hostAddress, const std::string &instanceId = "",
                                     const std::string &fallbackAddress = "");

    /**
     * @brief Get local transport unique instance id.
     * @param[out] instanceId The local instance uuid.
     */
    void GetLocalInstanceId(std::string &instanceId)
    {
        instanceId = localUrmaInfo_.uniqueInstanceId;
    }

    enum class ConnectionOwnership { WORKER_OWNED, CLIENT_REF };

    /**
     * @brief Finalize initiator-side connection from handshake response.
     * @param[in] rsp Urma handshake response containing remote JFR and segment info.
     * @return Status of the call.
     */
    Status FinalizeOutboundConnection(const UrmaHandshakeRspPb &rsp, ConnectionOwnership ownership,
                                      std::shared_ptr<UrmaConnection> *clientOwner = nullptr);

    void ReleaseClientConnection(const std::string &address, const std::shared_ptr<UrmaConnection> &owner);

    /**
     * @brief Remove all URMA state associated with a client entity.
     *        Unlike RemoveRemoteDevice, this also removes the retained local JFR.
     * @param[in] clientEntityId Client entity id used for cleanup.
     * @return Status of the call.
     */
    Status RemoveRemoteClient(const std::string &clientEntityId);

    /**
     * @brief Check whether the worker has observed a URMA client handshake for the given client entity.
     * @param[in] clientEntityId Client entity id.
     * @return True if a remote client mapping exists.
     */
    bool HasRemoteClient(const std::string &clientEntityId);

    /**
     * @brief Acquire the local resources required to post one synchronous receive operation.
     * @param[in] segAddress segment start address.
     * @param[in] segSize segment size.
     * @param[in] address remote sender address.
     * @param[out] lease Lease that keeps the local segment, shared JFR, and receive Jetty valid.
     * @return Status.
     */
    Status AcquireRecvTarget(uint64_t segAddress, uint64_t segSize, const std::string &address,
                             UrmaRecvTargetLease &lease);

    /**
     * @return Contiguous request ID in the low 40-bit range, starting from 0.
     */
    uint64_t GenerateReqId();

private:
    static constexpr size_t URMA_INFLIGHT_COUNTER_CACHE_LINE_SIZE = 64;

    struct alignas(URMA_INFLIGHT_COUNTER_CACHE_LINE_SIZE) SrcChipInflightCounter {
        std::atomic<int> value{ 0 };
    };

    struct SrcChipSelectionDecision {
        uint8_t candidate;
        uint8_t selected;
        uint32_t policy;
        uint32_t threshold;
        uint64_t estimatedWrCount;
        int chip1Inflight{ 0 };
        int chip2Inflight{ 0 };
        uint64_t difference{ 0 };
        bool depthOverride{ false };
        bool affinityOverride{ false };
    };

    Status InitializeOutboundConnection(const UrmaHandshakeReqPb &handShake, const UrmaJfrInfo &remoteInfo,
                                        std::shared_ptr<UrmaConnection> &connection);
    Status ImportOutboundSegments(const UrmaHandshakeReqPb &handShake, UrmaConnection &connection);
    Status TryReuseOutboundConnection(const UrmaHandshakeReqPb &handShake,
                                     const std::shared_ptr<UrmaConnection> &connection,
                                     const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                     std::shared_ptr<UrmaConnection> *clientOwner, bool &reused);
    Status FindReusableOutboundConnection(const UrmaHandshakeReqPb &handShake, const std::string &id,
                                         const UrmaJfrInfo &remoteInfo, ConnectionOwnership ownership,
                                         std::shared_ptr<UrmaConnection> *clientOwner, bool &reused);
    static void RetainClientConnection(const std::shared_ptr<UrmaConnection> &connection,
                                       std::shared_ptr<UrmaConnection> &clientOwner);
    static void MarkWorkerConnectionOwned(const std::shared_ptr<UrmaConnection> &connection);
    static void RetainFinalizedConnection(const std::shared_ptr<UrmaConnection> &connection,
                                          ConnectionOwnership ownership, std::shared_ptr<UrmaConnection> *clientOwner);
    static Status ValidateConnectionOwnership(ConnectionOwnership ownership,
                                              const std::shared_ptr<UrmaConnection> *clientOwner);
    UrmaManager();

    /**
     * @brief Initialize urma.
     * @return Status of the call.
     */
    Status UrmaInit();

    /**
     * @brief Uninitialize urma.
     * @return Status of the call.
     */
    Status UrmaUninit();

    Status GetOrCreateRecoveryProbeBuffer(void *&probeBuffer, std::mutex &mutex, const std::string &purpose);
    Status ProcessHandshakePeer(const UrmaHandshakeReqPb &req, UrmaHandshakeRspPb *rsp);

    /**
     * @brief Register log for urma.
     * @return Status of the call.
     */
    Status RegisterUrmaLog();

    /**
     * @brief UnRegister log for urma.
     * @return Status of the call.
     */
    Status UnRegisterUrmaLog();

    /**
     * @brief Collects effective URMA bonding device candidates to try in order.
     *
     * The configured device name (env DS_UB_DEV_NAME, default bonding_dev_0) is placed first when it matches a live
     * device, followed by every remaining device whose name starts with "bonding". On bare-metal hosts where the
     * first bonding device is occupied by a container, the caller falls through to the next candidate so that worker
     * startup can succeed without a restart.
     * @param[in] configuredName Device name preferred by configuration (env or default).
     * @param[out] candidates Ordered candidate device names to try.
     * @return Status of the call.
     */
    Status UrmaGetEffectiveDevices(const std::string &configuredName, std::vector<std::string> &candidates);

    /**
     * @brief Collect URMA device candidates and eid index for a given hostport
     * @param[out] candidates Ordered candidate device names to try.
     * @param[out] eidIndex Eid index to use for the device
     * @return Status of the call.
     */
    Status GetUrmaDeviceName(std::vector<std::string> &candidates, int &eidIndex);

    /**
     * @brief Gets Urma effective device from devList
     * @param[in] urmaDevName Urma device name
     * @param[in] devList Urma device list
     * @param[in] devCount Urma device list cout
     * @return Device index.
     */
    int CompareDeviceName(const std::string &urmaDevName, urma_device_t **devList, int devCount);

    /**
     * @brief Gets Urma device object
     * @param[in] deviceName name of the interface in local machine
     * @param[out] urmaDevice Urma device object
     * @return Status of the call.
     */
    Status UrmaGetDeviceByName(const std::string &deviceName, urma_device_t *&urmaDevice);

    /**
     * @brief Gets list of all Eids in local device
     * @param[in] urmaDevice local Urma device
     * @param[out] eidList list of eids
     * @param[out] eidCount eid count
     * @return Status of the call.
     */
    Status UrmaGetEidList(urma_device_t *&urmaDevice, urma_eid_info_t *&eidList, uint32_t &eidCount);

    /**
     * @brief Gets index of local eid list
     * @param[in] urmaDevice local Urma device
     * @param[out] eidIndex eid index
     * @return Status of the call.
     */
    Status GetEidIndex(urma_device_t *&urmaDevice, int &eidIndex);

    /**
     * @brief Continously running Event handler thread that polls JFC
     * @return Status of the call.
     */
    Status ServerEventHandleThreadMain();

    Status PollJfcEvent(urma_jfc_t *jfc, std::unordered_set<uint64_t> &successCompletedReqs,
        std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace);

    Status DrainJfcCompletions(urma_jfc_t *jfc, std::unordered_set<uint64_t> &successCompletedReqs,
        std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace);

    /**
     * @brief Polls the Jfc(s) for maxTryCount times
     * @param[in] maxTryCount number of times to try polling
     * @param[out] successCompletedReqs set of successful request ids
     * @param[out] failedCompletedReqs map of failed request ids to status codes
     * @return Status of the call.
     */
    Status PollJfcWait(urma_jfc_t *jfc, const uint64_t maxTryCount, std::unordered_set<uint64_t> &successCompletedReqs,
                       std::unordered_map<uint64_t, int> &failedCompletedReqs, UrmaWriteTrace &pollTrace);

    /**
     * @brief Given list of CRs, fills successful req and failed req lists
     * @param[in] completeRecords list of CRs from polling
     * @param[in] count number of CRs in the list
     * @param[out] successCompletedReqs set of successful request ids
     * @param[out] failedCompletedReqs map of failed request ids to status codes
     * @return Status of the call.
     */
    Status CheckCompletionRecordStatus(urma_cr_t completeRecords[], int count,
                                       std::unordered_set<uint64_t> &successCompletedReqs,
                                       std::unordered_map<uint64_t, int> &failedCompletedReqs);

    Status TryRecoverFailedJettyFromCompletion(uint64_t requestId, int statusCode, uint32_t jettyId);

    Status HandleUrmaEvent(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event);

    /**
     * @brief Acquire a local send Jetty from the process-level pool and get the
     *        connection's imported remote target Jetty.
     * @param[in] connection URMA connection (for target Jetty lookup).
     * @param[out] jetty Acquired local send Jetty from the UrmaResource pool.
     * @param[out] targetJetty Connection's imported remote target Jetty.
     * @return Status of the call (K_URMA_TRY_AGAIN if pool exhausted).
     */
    Status AcquireSendLaneFromConnection(const std::shared_ptr<UrmaConnection> &connection,
                                         std::shared_ptr<UrmaJetty> &jetty, urma_target_jetty_t *&targetJetty);

    /**
     * @brief Import a remote Jetty as a target jetty (used by both initiator and responder).
     * @param[in] remoteInfo Remote Jetty metadata containing the Jetty ID to import.
     * @param[out] targetJetty Imported target Jetty handle.
     * @return Status of the call.
     */
    Status ImportTargetJetty(const UrmaJfrInfo &remoteInfo, std::unique_ptr<UrmaTargetJetty> &targetJetty,
        urma_jetty_t *localJetty);

    /**
     * @brief Register segment
     * @param[in] segAddress Starting address of the segment
     * @param[in] segSize Size of the segment
     * @param[out] constAccessor const accessor to Segment map
     * @return Status of the call.
     */
    Status GetOrRegisterSegment(const uint64_t &segAddress, const uint64_t &segSize,
                                UrmaLocalSegmentMap::const_accessor &constAccessor);

    /**
     * @brief Stops the polling thread
     * @return Status of the call.
     */
    Status Stop();
    Status PerfThreadMain();

    /**
     * @brief Checks if waiting requests are completed and notifys them
     * @return Status of the call.
     */
    Status CheckAndNotify(const UrmaWriteTrace &pollTrace);
    void StartOrphanSweepThread(std::chrono::seconds interval);
    void OrphanSweepThreadMain(std::chrono::seconds interval);
    // Caller holds remoteMapMutex_ through connection import and mapping registration.
    void RegisterClientMapping(const std::string &entityId, const std::string &connectionKey);
    Status ImportRemoteJettyLocked(const UrmaJfrInfo &jfrInfo, const UrmaHandshakeReqPb &request,
                                  uint32_t &localJettyId);
    Status RemoveRemoteResourcesLocked(const std::string &connectionKey,
                                       std::shared_ptr<UrmaConnection> &removedConnection);

    struct RemovedOrphanConnection {
        std::string key;
        std::shared_ptr<UrmaConnection> connection;
        size_t mapSize;
    };

    void CollectExpiredOrphanConnections(uint64_t nowMs, std::vector<RemovedOrphanConnection> &removed);

    /**
     * @brief Drops client-keyed connections with no clientIdMapping_ owner after a long idle period.
     * @param[in] nowMs Current steady-clock time in milliseconds.
     * @param[in] stopAware Allow background lock acquisition to stop during shutdown.
     */
    void SweepOrphanClientConnections(uint64_t nowMs, bool stopAware = false);

    /**
     * @brief Gets event object of request id
     * @param[in] requestId unique id of the Urma request
     * @param[out] event event object for the request
     * @return Status of the call.
     */
    Status GetEvent(uint64_t requestId, std::shared_ptr<UrmaEvent> &event);

    /**
     * @brief Create UrmaEvent object for the request.
     * @param[in] requestId Unique id for the Urma request.
     * @param[in] connection The connection associated with the request.
     * @param[in] laneLease Request-level send lane lease shared by all chunks.
     * @param[in] waiter Optional event waiter.
     * @return Status of the call.
     */
    Status CreateEvent(uint64_t requestId, const std::shared_ptr<UrmaConnection> &connection,
                       const std::shared_ptr<UrmaSendLaneLease> &laneLease, const std::string &remoteAddress,
                       uint64_t dataSize, UrmaEvent::OperationType operationType,
                       std::atomic<int> *srcChipInflightCounter = nullptr,
                       std::shared_ptr<EventWaiter> waiter = nullptr, std::shared_ptr<UrmaEvent> *event = nullptr,
                       std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt,
                       bool observeGatherInflightDrain = false);
    struct UrmaWriteArgs {
        std::shared_ptr<UrmaConnection> connection;
        std::shared_ptr<EventWaiter> waiter;
        std::string remoteAddress;
        urma_target_seg_t *remoteSeg = nullptr;
        urma_target_seg_t *localSeg = nullptr;
        uint64_t remoteDataAddress = 0;
        uint64_t localDataAddress = 0;
        uint64_t size = 0;
        uint8_t srcChipId = INVALID_CHIP_ID;
        uint8_t dstChipId = INVALID_CHIP_ID;
        std::optional<UrmaLateCompletionContext> lateCompletionContext;
    };

    struct UrmaGatherWriteContext {
        std::string remoteAddress;
        TbbUrmaConnectionMap::const_accessor connectionAccessor;
        std::shared_ptr<UrmaConnection> connection;
        UrmaRemoteSegmentMap::const_accessor remoteSegAccessor;
        std::shared_ptr<UrmaJetty> jetty;
        urma_target_jetty_t *targetJetty = nullptr;
        std::shared_ptr<UrmaSendLaneLease> laneLease;
        bool ownsLaneLease = false;
        bool laneLeaseSealed = false;
        std::vector<urma_sge_t> srcSgeList;
        std::vector<urma_sge_t> dstSgeList;
        std::vector<bondp_jfs_wr_t> wrList;
        std::vector<uint8_t> transmittedSrcChipIds;
        std::vector<uint64_t> createdEventKeys;
        std::vector<uint64_t> submittedEventKeys;
        uint8_t logicalWriteChipId = INVALID_CHIP_ID;
        uint8_t logicalWriteCandidateChipId = INVALID_CHIP_ID;
        uint32_t totalWriteSize = 0;
    };

    struct UrmaNumaPostConfig {
        bool enabled = false;
        uint8_t srcChipId = INVALID_CHIP_ID;
        uint8_t candidateChipId = INVALID_CHIP_ID;
        std::atomic<int> *inflightCounter = nullptr;
    };

    Status UrmaWriteImpl(const UrmaWriteArgs &args, std::vector<uint64_t> &eventKeys,
                         const std::shared_ptr<UrmaSendLaneLease> &laneLease = nullptr,
                         UrmaWriteFailure *failure = nullptr);

    Status UrmaWritePayloadImpl(const UrmaRemoteAddrPb &urmaInfo, const uint64_t &localSegAddress,
                                const uint64_t &localSegSize, const uint64_t &localObjectAddress,
                                const uint64_t &readOffset, const uint64_t &readSize, const uint64_t &metaDataSize,
                                uint8_t srcChipId, uint8_t dstChipId, bool blocking,
                                std::vector<uint64_t> &eventKeys,
                                const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                std::shared_ptr<EventWaiter> waiter, UrmaWriteFailure *failure,
                                std::optional<UrmaLateCompletionContext> lateCompletionContext);

    Status UrmaGatherWriteImpl(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                               bool blocking, std::vector<uint64_t> &eventKeys,
                               const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                               std::optional<UrmaLateCompletionContext> lateCompletionContext,
                               const UrmaRemoteAddrPb *urmaInfo = nullptr);
    Status ResolveGatherWriteConnection(const UrmaRemoteAddrPb *urmaInfo, UrmaGatherWriteContext &context);
    Status InitGatherWriteContext(const RemoteSegInfo &remoteInfo, size_t sgeNum,
                                  const std::shared_ptr<UrmaSendLaneLease> &externalLaneLease,
                                  UrmaGatherWriteContext &context, const UrmaRemoteAddrPb *urmaInfo);
    Status AppendGatherWriteRequest(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    size_t dstSgeIdx, size_t &srcSgeIdx,
                                    const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                                    UrmaGatherWriteContext &context);
    Status CreateGatherWriteEvent(size_t dstSgeIdx, uint64_t writeSize, uint8_t transmittedSrcChipId,
                                  uint8_t dstChipId, const urma_sg_t &srcSg, const urma_sg_t &dstSg,
                                  const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                                  UrmaGatherWriteContext &context);
    Status BuildGatherWriteRequests(const RemoteSegInfo &remoteInfo, const std::vector<LocalSgeInfo> &objInfos,
                                    const std::optional<UrmaLateCompletionContext> &lateCompletionContext,
                                    UrmaGatherWriteContext &context);
    Status PostGatherWriteRequests(const RemoteSegInfo &remoteInfo, UrmaGatherWriteContext &context);
    size_t ResolveSubmittedGatherWriteCount(const RemoteSegInfo &remoteInfo, const urma_jfs_wr_t *badWr,
                                            const UrmaGatherWriteContext &context) const;
    Status SealGatherWriteLane(UrmaGatherWriteContext &context);
    void CleanupGatherWriteEvents(UrmaGatherWriteContext &context, size_t submittedCount);

    /**
     * @brief Deletes the UrmaEvent object for the request
     * @param[in] requestId unique id for the Urma request
     * @return Status of the call.
     */
    void DeleteEvent(uint64_t requestId);
    void RegisterRetainedTimeoutEvent(uint64_t requestId);
    bool ConsumeRetainedTimeoutEvent(uint64_t requestId);
    void PruneRetainedTimeoutEvents(uint64_t nowMs);
    void ClearRetainedTimeoutEvents();
    static void DispatchLateCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus);
    static void DispatchObservedCompletion(const std::shared_ptr<UrmaEvent> &event, int cqeStatus,
                                           UrmaEvent::CompletionDisposition disposition, bool retained);

    Status InitLocalUrmaInfo(const HostPort &hostport);
    Status RemoveRemoteResources(const std::string &connectionKey);
    uint8_t GetAffinitySrcChipId(uint8_t transmittedChipId, bool useNumaAffinity, uint64_t logicalWriteWrCount,
                                 uint8_t *candidateChipId = nullptr);
    SrcChipSelectionDecision BuildSrcChipSelectionDecision(uint8_t transmittedChipId, uint64_t logicalWriteWrCount);
    SrcChipSelectionDecision BuildSrcChipSelectionDecisionWithCandidate(uint8_t transmittedChipId,
                                                                        uint64_t logicalWriteWrCount,
                                                                        uint8_t candidateChipId);
    static void ApplySrcChipDepthFeedback(uint8_t transmittedChipId, SrcChipSelectionDecision &decision);
    static bool ShouldLogSrcChipSelection(const SrcChipSelectionDecision &decision);
    static void ObserveSrcChipSelection(const SrcChipSelectionDecision &decision);
    static uint8_t FinalizeSrcChipSelection(const SrcChipSelectionDecision &decision);
    static uint8_t SelectDominantGatherSrcChipId(const std::vector<LocalSgeInfo> &objInfos, size_t begin, size_t end);
    uint8_t GetAffinitySrcChipIdForPost(uint8_t transmittedChipId, bool useNumaAffinity, bool firstPost,
                                        uint8_t logicalWriteChipId, uint64_t logicalWriteWrCount = 1,
                                        uint8_t *candidateChipId = nullptr);
    uint8_t GetAffinitySrcChipIdWithCandidate(uint8_t transmittedChipId, bool useNumaAffinity,
                                              uint64_t logicalWriteWrCount, uint8_t candidateChipId);
    UrmaNumaPostConfig ResolveNumaPostConfig(uint8_t transmittedSrcChipId, uint8_t dstChipId, bool firstPost,
                                             uint8_t logicalWriteChipId, uint64_t logicalWriteWrCount,
                                             uint8_t candidateChipId = INVALID_CHIP_ID);

    std::atomic<int> *GetSrcChipInflightWrCounter(uint8_t chipId);
    const char *GetSrcChipInflightWrCountsString() const;
    void RecordNumaWriteChipCounts(uint8_t srcChipId, uint8_t dstChipId);
    void RecordNumaWriteSourceSwitchCount(uint8_t transmittedSrcChipId, uint8_t selectedSrcChipId);
    const char *GetNumaWriteChipCountsString() const;
    void LogUrmaWaitToFinishElapsed(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                    uint64_t totalElapsedUs, double totalElapsedMs, double waitElapsedMs,
                                    uint64_t wakeSchedLatencyUs, uint64_t completionObservationLatencyUs,
                                    uint64_t eventProcessingAndWaitLatencyUs, const Status &waitRc,
                                    bool isWaitTimeout) const;
    Status CreateUrmaWaitTimeoutStatus(uint64_t requestId, const std::shared_ptr<UrmaEvent> &event,
                                       double elapsedMs, const std::string &reason) const;
    Status WaitForUrmaEvent(uint64_t requestId, int64_t timeoutMs, const std::shared_ptr<UrmaEvent> &event,
                            UrmaWriteFailure *failure, UrmaSequentialWaitContext *waitContext);
    uint64_t pollLastStartUs_{ 0 };
    uint64_t pollLastEndUs_{ 0 };

    // Polling thread
    std::unique_ptr<std::thread> serverEventThread_{ nullptr };
    std::unique_ptr<std::thread> perfThread_{ nullptr };
    std::unique_ptr<std::thread> orphanSweepThread_{ nullptr };
    std::mutex orphanSweepMutex_;
    std::condition_variable orphanSweepCv_;
    mutable std::mutex clientPortHealthMutex_;
    std::shared_ptr<UbPortHealthMonitor> clientPortHealthMonitor_;
    bool portHealthStopping_{ false };
    std::shared_ptr<UbPortHealthMonitor> clientPortHealthMonitor_;
    UrmaAsyncEventHandler aeHandler_;
    std::unique_ptr<UrmaResource> urmaResource_;
    std::atomic<uint64_t> requestId_{ 0 };
    urma_reg_seg_flag_t registerSegmentFlag_{};
    urma_import_seg_flag_t importSegmentFlag_{};
    UrmaJfrInfo localUrmaInfo_;
    // Local send Jettys keyed by remote connection ID. The receive Jetty published for remote
    // import is process-level and owned by UrmaResource.
    TbbJettyMap localJettyMap_;

    // protect for segment maps.
    mutable std::shared_timed_mutex localMapMutex_;
    friend class UrmaConnectionTestAccess;
    mutable std::shared_timed_mutex remoteMapMutex_;
    // Memory address to local segment mapping.
    std::unique_ptr<UrmaLocalSegmentMap> localSegmentMap_;
    // Eid to segment maps mapping for remote jfr and segment.
    TbbUrmaConnectionMap urmaConnectionMap_;
    TbbEventMap tbbEventMap_;
    std::unordered_set<uint64_t> finishedRequests_;
    std::unordered_map<uint64_t, int> failedRequests_;
    static constexpr uint64_t RETAINED_TIMEOUT_EVENT_TTL_MS = 5'000;
    static constexpr size_t MAX_RETAINED_TIMEOUT_EVENTS = 1'024;
    std::mutex retainedTimeoutMutex_;
    std::unordered_map<uint64_t, uint64_t> retainedTimeoutDeadlines_;
    std::deque<uint64_t> retainedTimeoutOrder_;
    std::atomic<uint64_t> nextRetainedTimeoutPruneMs_{ 0 };
    std::atomic<bool> serverStop_{ false };
    std::atomic<uint64_t> affinitySrcChipIdSequence_{ 0 };
    // Isolate chips on separate cache lines because completion threads update these counters concurrently.
    std::vector<SrcChipInflightCounter> srcChipInflightWrCounts_;
    std::vector<std::atomic<uint64_t>> srcChipWriteCounts_;
    std::vector<std::atomic<uint64_t>> dstChipWriteCounts_;
    std::atomic<uint64_t> src1Src2WriteCount_{ 0 };
    std::atomic<uint64_t> src2Src1WriteCount_{ 0 };
    mutable std::mutex connectionKeyMutex_;
    std::unordered_map<UrmaConnection *, std::string> connectionKeys_;
    urma_log_cb_t urmaLogCallback_{};

    enum InitState { UNINITIALIZED = 0, INITIALIZING, INITIALIZED, DISABLED };
    std::atomic<InitState> initState_{ UNINITIALIZED };
    WaitPost waitInit_;
    bool ownsRuntime_ = false;
    bool ubNumaAffinityEnabled_ = true;
    uint32_t ubNumaInflightWrDiffThreshold_ = UB_NUMA_INFLIGHT_WR_DIFF_THRESHOLD;
    std::mutex recoveryProbeMutex_;
    void *recoveryProbeBuffer_ = nullptr;
    std::mutex recoveryProbeSourceMutex_;
    void *recoveryProbeSourceBuffer_ = nullptr;
    std::mutex clientIdMutex_;
    // Nest clientIdMutex_ only after remoteMapMutex_; both maps below use clientIdMutex_.
    std::unordered_map<std::string, std::string> clientIdMapping_;
    std::unordered_map<std::string, size_t> clientConnectionOwners_;
};

}  // namespace mooncake::fast_ub_transport
#endif
