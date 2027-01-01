/**
 * Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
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
 * Description: Urma resource manager.
 */

#ifndef MOONCAKE_FAST_UB_TRANSPORT_URMA_RESOURCE_H
#define MOONCAKE_FAST_UB_TRANSPORT_URMA_RESOURCE_H

#include "common/support.h"
#include "urma/urma_util.h"

#include <atomic>
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <tbb/concurrent_hash_map.h>

#include <urma_api.h>
#include <urma_ubagg.h>

#include "urma/urma_util.h"
#include "urma/urma_info.h"
#include "urma/urma_send_lane.h"
#include "fast_ub_transport.pb.h"

#define URMA_DISABLE_COPY_AND_MOVE(CLASS)     \
    CLASS(const CLASS &) = delete;            \
    CLASS &operator=(const CLASS &) = delete; \
    CLASS(CLASS &&) = delete;                 \
    CLASS &operator=(CLASS &&) = delete

namespace mooncake::fast_ub_transport {
class UrmaConnection;
class UrmaJetty;
class UrmaResource;
enum class JettyType : uint8_t {
    SEND = 0,
    RECV = 1,
};

struct UrmaWriteTrace {
    uint64_t postUs{ 0 };
    uint64_t waitUs{ 0 };
    uint64_t pollBeginUs{ 0 };
    uint64_t sleepStartUs{ 0 };
    uint64_t sleepEndUs{ 0 };
    uint64_t pollEndUs{ 0 };
    uint64_t notifyUs{ 0 };
    // A pre-completed event has no own wake point, so awakeUs equals notifyUs; observedUs is its actual check time.
    uint64_t awakeUs{ 0 };
    uint64_t observedUs{ 0 };
    uint64_t writeChunkIndex{ 0 };
    uint64_t writeChunkCount{ 0 };
    bool waitedForNotification{ false };
    bool preCompletedBeforeWait{ false };
    bool wokenByPreviousEvent{ false };
    bool eventProcessingAndWaitLatencyValid{ false };
};

struct UrmaSequentialWaitContext {
    // Carries the actual wake latency to later chunks of the same write while event keys are waited in order.
    uint64_t wakeSchedLatencyUs{ 0 };
    uint64_t firstCompletionUs{ 0 };
    uint64_t totalActualWakeSchedLatencyUs{ 0 };
    bool hasWakeSchedLatency{ false };
};

class UrmaEvent : public Event {
public:
    static constexpr int FAILURE_LOG_RATE = 100;
    enum class OperationType : uint8_t { UNKNOWN = 0, READ = 1, WRITE = 2 };
    enum class CompletionDisposition : uint8_t {
        WAKE_WAITER,
        RETAINED_TIMEOUT,
        DISCARDED_TIMEOUT,
        ALREADY_COMPLETED
    };

    /**
     * @brief Construct an Urma event for an in-flight request.
     * @param[in] requestId Unique request id.
     * @param[in] laneLease Request-level send lane lease shared by all chunks in one transfer.
     * @param[in] remoteAddress Remote address string for logging.
     * @param[in] remoteInstanceId Remote instance id for logging.
     * @param[in] dataSize Request data size for logging.
     * @param[in] operationType Read or write.
     * @param[in] waiter Optional waiter used for notification.
     */
    UrmaEvent(uint64_t requestId, std::shared_ptr<UrmaSendLaneLease> laneLease, std::string remoteAddress,
              std::string remoteInstanceId, uint64_t dataSize, OperationType operationType,
              std::atomic<int> *srcChipInflightCounter,
              std::shared_ptr<EventWaiter> waiter = nullptr,
              std::optional<UrmaLateCompletionContext> lateCompletionContext = std::nullopt,
              bool observeGatherInflightDrain = false)
        : Event(requestId, std::move(waiter)),
          laneLease_(std::move(laneLease)),
          remoteAddress_(std::move(remoteAddress)),
          remoteInstanceId_(std::move(remoteInstanceId)),
          dataSize_(dataSize),
          operationType_(operationType),
          srcChipInflightCounter_(srcChipInflightCounter),
          observeGatherInflightDrain_(observeGatherInflightDrain),
          lateCompletionContext_(std::move(lateCompletionContext))
    {
        if (srcChipInflightCounter_ != nullptr) {
            srcChipInflightCounter_->fetch_add(1, std::memory_order_relaxed);
        }
    }

    ~UrmaEvent() override
    {
        if (srcChipInflightCounter_ != nullptr) {
            const auto previous = srcChipInflightCounter_->fetch_sub(1, std::memory_order_relaxed);
        }
    }

    /**
     * @brief Get the event creation timestamp used for end-to-end event lifetime timing.
     * @return Event creation timestamp in microseconds from a monotonic clock.
     */
    uint64_t GetCreateTimeUs() const
    {
        return createTimeUs_;
    }

    uint64_t GetWakeSchedLatencyUs() const
    {
        return wakeSchedLatencyUs_.load(std::memory_order_relaxed);
    }

    uint64_t GetCompletionObservationLatencyUs() const
    {
        return completionObservationLatencyUs_.load(std::memory_order_relaxed);
    }

    uint64_t GetEventProcessingAndWaitLatencyUs() const
    {
        return eventProcessingAndWaitLatencyUs_.load(std::memory_order_relaxed);
    }

    void SetWritePostTimeUs(uint64_t postUs)
    {
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.postUs = postUs;
        }
    }

    void SetPostSrcChipInflight(std::string postSrcChipInflight)
    {
        postSrcChipInflight_ = std::move(postSrcChipInflight);
    }

    std::string GetPostSrcChipInflight() const
    {
        return postSrcChipInflight_;
    }

    void SetSendChipId(uint8_t chipId) { sendChipId_ = chipId; }
    uint8_t GetSendChipId() const { return sendChipId_; }
    void SetDstChipId(uint8_t chipId) { dstChipId_ = chipId; }
    uint8_t GetDstChipId() const { return dstChipId_; }

    void SetWriteChunkInfo(uint64_t chunkIndex, uint64_t chunkCount)
    {
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.writeChunkIndex = chunkIndex;
            writeTrace_.writeChunkCount = chunkCount;
        }
    }

    void SetWriteWaitTimeUs(uint64_t waitUs)
    {
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.waitUs = waitUs;
        }
    }

    void SetPollTrace(const UrmaWriteTrace &pollTrace)
    {
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.pollBeginUs = pollTrace.pollBeginUs;
            writeTrace_.sleepStartUs = pollTrace.sleepStartUs;
            writeTrace_.sleepEndUs = pollTrace.sleepEndUs;
            writeTrace_.pollEndUs = pollTrace.pollEndUs;
        }
    }

    UrmaWriteTrace GetWriteTrace() const
    {
        return writeTrace_;
    }

    /**
     * @brief Mark the event as failed and store the completion status code.
     * @param[in] statusCode Completion status code returned by Urma.
     */
    void SetFailed(int statusCode)
    {
        failed_ = true;
        statusCode_ = statusCode;
    }

    void SetLocalPortId(uint16_t portId) { localPortId_ = portId; }
    uint16_t GetLocalPortId() const { return localPortId_; }
    void SetLocalPortChipId(uint32_t chipId) { localPortChipId_ = chipId; }
    uint32_t GetLocalPortChipId() const { return localPortChipId_; }

    /**
     * @brief Get the connection that owned the Jetty at request-submit time.
     *        Derived from the lane lease's Jetty rather than stored directly.
     * @return Weak pointer to the associated connection (empty if Jetty expired).
     */
    std::weak_ptr<UrmaConnection> GetConnection() const;

    /**
     * @brief Get the Jetty associated with this request when it was submitted.
     * @return Weak pointer to the request Jetty.
     */
    std::weak_ptr<UrmaJetty> GetJetty() const
    {
        auto laneLease = laneLease_.lock();
        return laneLease == nullptr ? std::weak_ptr<UrmaJetty>() : std::weak_ptr<UrmaJetty>(laneLease->GetJetty());
    }

    std::weak_ptr<UrmaSendLaneLease> GetLaneLease() const
    {
        return laneLease_;
    }

    /**
     * @brief Get the recorded Urma status code.
     * @return Urma completion status code.
     */
    int GetStatusCode() const
    {
        return statusCode_;
    }

    const std::string &GetRemoteAddress() const
    {
        return remoteAddress_;
    }

    uint64_t GetDataSize() const
    {
        return dataSize_;
    }

    const std::string &GetRemoteInstanceId() const
    {
        return remoteInstanceId_;
    }

    OperationType GetOperationType() const
    {
        return operationType_;
    }

    static const char *OperationTypeName(OperationType type)
    {
        switch (type) {
            case OperationType::READ:
                return "READ";
            case OperationType::WRITE:
                return "WRITE";
            default:
                return "UNKNOWN";
        }
    }

    Status WaitFor(std::chrono::milliseconds timeout) override
    {
        return WaitFor(timeout, nullptr, {});
    }

    Status WaitFor(std::chrono::milliseconds timeout, UrmaSequentialWaitContext *waitContext,
                   const std::function<void()> &onRetainedTimeout = {})
    {
        std::unique_lock<std::mutex> lock(eventMutex_);
        const bool waitedForNotification = !ready_;
        bool gotNotification = false;
        RETURN_IF_NOT_OK(WaitUntilReadyLocked(lock, timeout, gotNotification));
        RecordCompletionObservationLocked(waitedForNotification, waitContext);
        if (gotNotification) {
            return Status::OK();
        }
        MarkTimedOutLocked(onRetainedTimeout);
        // URMA wait timeout is a transport completion timeout, not an RPC API deadline.
        LOG_EVERY_N(ERROR, FAILURE_LOG_RATE) << "Timed out waiting for urma_request_id:" << requestId_;
        return Status(K_URMA_WAIT_TIMEOUT, FormatString("Timed out waiting for urma_request_id:%zu", requestId_));
    }

    void MarkWaitTimedOut(const std::function<void()> &onRetainedTimeout)
    {
        std::unique_lock<std::mutex> lock(eventMutex_);
        MarkTimedOutLocked(onRetainedTimeout);
    }

    void NotifyAll() override
    {
        (void)NotifyAllAndGetDisposition();
    }

    CompletionDisposition NotifyAllAndGetDisposition()
    {
        std::shared_ptr<EventWaiter> waiter;
        CompletionDisposition disposition = CompletionDisposition::ALREADY_COMPLETED;
        {
            std::unique_lock<std::mutex> lock(eventMutex_);
            if (lifecycle_ == Lifecycle::COMPLETED) {
                return disposition;
            }
            notifyTimeUs_ = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
            if (operationType_ == OperationType::WRITE) {
                writeTrace_.notifyUs = notifyTimeUs_;
            }
            ready_ = true;
            switch (lifecycle_) {
                case Lifecycle::WAITING:
                    disposition = CompletionDisposition::WAKE_WAITER;
                    waiter = waiter_.lock();
                    break;
                case Lifecycle::TIMED_OUT_RETAINED:
                    disposition = CompletionDisposition::RETAINED_TIMEOUT;
                    break;
                case Lifecycle::TIMED_OUT_DISCARD:
                    disposition = CompletionDisposition::DISCARDED_TIMEOUT;
                    break;
                case Lifecycle::COMPLETED:
                    break;
            }
            lifecycle_ = Lifecycle::COMPLETED;
        }
        if (waiter) {
            waiter->Notify(shared_from_this());
        }
        cv_.notify_all();
        return disposition;
    }

    bool IsTimedOutRetained() const
    {
        std::unique_lock<std::mutex> lock(eventMutex_);
        return lifecycle_ == Lifecycle::TIMED_OUT_RETAINED;
    }

    const std::optional<UrmaLateCompletionContext> &GetLateCompletionContext() const
    {
        return lateCompletionContext_;
    }

private:
    enum class Lifecycle : uint8_t { WAITING, TIMED_OUT_RETAINED, TIMED_OUT_DISCARD, COMPLETED };

    void MarkTimedOutLocked(const std::function<void()> &onRetainedTimeout)
    {
        if (lifecycle_ != Lifecycle::WAITING) {
            return;
        }
        const bool retain = operationType_ == OperationType::WRITE && lateCompletionContext_.has_value()
                            && !lateCompletionContext_->observer.expired() && onRetainedTimeout;
        lifecycle_ = retain ? Lifecycle::TIMED_OUT_RETAINED : Lifecycle::TIMED_OUT_DISCARD;
        waiter_.reset();
        if (retain) {
            onRetainedTimeout();
        }
    }

    void ResetSequentialWaitContextIfNeeded(UrmaSequentialWaitContext *waitContext) const
    {
        const bool startsNewWrite = writeTrace_.writeChunkCount <= 1 || writeTrace_.writeChunkIndex <= 1;
        if (waitContext != nullptr && startsNewWrite) {
            *waitContext = UrmaSequentialWaitContext{};
        }
    }

    uint64_t ResolveWakeSchedLatencyLocked(bool waitedForNotification, uint64_t observationLatencyUs,
                                           UrmaSequentialWaitContext *waitContext)
    {
        uint64_t effectiveWakeSchedLatencyUs = waitedForNotification ? observationLatencyUs : 0;
        if (waitContext == nullptr) {
            return effectiveWakeSchedLatencyUs;
        }
        if (waitContext->firstCompletionUs == 0 || notifyTimeUs_ < waitContext->firstCompletionUs) {
            waitContext->firstCompletionUs = notifyTimeUs_;
        }
        if (waitedForNotification) {
            waitContext->wakeSchedLatencyUs = observationLatencyUs;
            waitContext->totalActualWakeSchedLatencyUs += observationLatencyUs;
            waitContext->hasWakeSchedLatency = true;
        } else if (waitContext->hasWakeSchedLatency) {
            effectiveWakeSchedLatencyUs = waitContext->wakeSchedLatencyUs;
            writeTrace_.wokenByPreviousEvent = operationType_ == OperationType::WRITE;
        }
        return effectiveWakeSchedLatencyUs;
    }

    void RecordEventProcessingAndWaitLatencyLocked(uint64_t observedUs, UrmaSequentialWaitContext *waitContext)
    {
        const bool endsCurrentWrite = writeTrace_.writeChunkCount <= 1
                                      || writeTrace_.writeChunkIndex == writeTrace_.writeChunkCount;
        if (waitContext == nullptr || !endsCurrentWrite || observedUs < waitContext->firstCompletionUs) {
            return;
        }
        const auto completionToObservationUs = observedUs - waitContext->firstCompletionUs;
        const auto processingAndWaitUs = completionToObservationUs >= waitContext->totalActualWakeSchedLatencyUs
                                             ? completionToObservationUs
                                                   - waitContext->totalActualWakeSchedLatencyUs
                                             : 0;
        eventProcessingAndWaitLatencyUs_.store(processingAndWaitUs, std::memory_order_relaxed);
        writeTrace_.eventProcessingAndWaitLatencyValid = operationType_ == OperationType::WRITE;
    }

    void RecordCompletionObservationLocked(bool waitedForNotification, UrmaSequentialWaitContext *waitContext)
    {
        if (wakeSchedLatencyRecorded_) {
            return;
        }
        wakeSchedLatencyRecorded_ = true;
        const auto nowUs = static_cast<uint64_t>(GetSteadyClockTimeStampUs());
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.observedUs = nowUs;
            writeTrace_.waitedForNotification = waitedForNotification;
            writeTrace_.preCompletedBeforeWait = !waitedForNotification;
        }
        ResetSequentialWaitContextIfNeeded(waitContext);
        if (notifyTimeUs_ == 0) {
            wakeSchedLatencyUs_.store(0, std::memory_order_relaxed);
            completionObservationLatencyUs_.store(0, std::memory_order_relaxed);
            eventProcessingAndWaitLatencyUs_.store(0, std::memory_order_relaxed);
            return;
        }
        const auto observationLatencyUs = nowUs >= notifyTimeUs_ ? nowUs - notifyTimeUs_ : 0;
        completionObservationLatencyUs_.store(observationLatencyUs, std::memory_order_relaxed);
        const auto effectiveWakeSchedLatencyUs =
            ResolveWakeSchedLatencyLocked(waitedForNotification, observationLatencyUs, waitContext);
        if (operationType_ == OperationType::WRITE) {
            writeTrace_.awakeUs = waitedForNotification ? nowUs : notifyTimeUs_;
        }
        wakeSchedLatencyUs_.store(effectiveWakeSchedLatencyUs, std::memory_order_relaxed);
        RecordEventProcessingAndWaitLatencyLocked(nowUs, waitContext);
    }

    int statusCode_{ 0 };
    // Event lifetime is business-owned. The resource-level active-lane registry owns
    // transport drain after a waiter times out.
    std::weak_ptr<UrmaSendLaneLease> laneLease_;
    std::string remoteAddress_;
    std::string remoteInstanceId_;
    uint64_t dataSize_{ 0 };
    OperationType operationType_{ OperationType::UNKNOWN };
    uint64_t createTimeUs_{ static_cast<uint64_t>(GetSteadyClockTimeStampUs()) };
    uint64_t notifyTimeUs_{ 0 };
    bool wakeSchedLatencyRecorded_{ false };
    std::atomic<uint64_t> wakeSchedLatencyUs_{ 0 };
    std::atomic<uint64_t> completionObservationLatencyUs_{ 0 };
    std::atomic<uint64_t> eventProcessingAndWaitLatencyUs_{ 0 };
    UrmaWriteTrace writeTrace_;
    std::string postSrcChipInflight_;
    uint8_t sendChipId_{ UINT8_MAX };
    uint8_t dstChipId_{ UINT8_MAX };
    std::atomic<int> *srcChipInflightCounter_{ nullptr };
    uint16_t localPortId_{ UINT16_MAX };
    uint32_t localPortChipId_{ UINT32_MAX };
    bool observeGatherInflightDrain_{ false };
    Lifecycle lifecycle_{ Lifecycle::WAITING };
    std::optional<UrmaLateCompletionContext> lateCompletionContext_;
};

class UrmaContext {
public:
    explicit UrmaContext(urma_context_t *raw) : raw_(raw)
    {
    }
    ~UrmaContext();

    URMA_DISABLE_COPY_AND_MOVE(UrmaContext);

    /**
     * @brief Create a local Urma context on the specified device and EID.
     * @param[in] device Local Urma device.
     * @param[in] eidIndex EID index to bind.
     * @param[out] context Created context wrapper.
     * @return Status of the call.
     */
    static Status Create(urma_device_t *device, uint32_t eidIndex, std::unique_ptr<UrmaContext> &context);

    /**
     * @brief Disable failover for the context.
     * @return Status of the call.
     */
    Status DisableFailover() const;

    /**
     * @brief Switch bonding context to balance aggregation mode.
     * @return Status of the call.
     */
    Status ChangeBondingBalanceMode() const;

    /**
     * @brief Enable context-scoped automatic skipping of faulty ports.
     * @return Status of the call.
     */
    Status EnableAutoSkipFaulty() const;

    /**
     * @brief Disable MSN
     * @return Status of the call.
     */
    Status BondpDisableMSN() const;

    /**
     * @brief Get the underlying Urma context handle.
     * @return Raw Urma context handle.
     */
    urma_context_t *Raw() const
    {
        return raw_;
    }

private:
    urma_context_t *raw_ = nullptr;
};

class UrmaJfce {
public:
    explicit UrmaJfce(urma_jfce_t *raw) : raw_(raw)
    {
    }
    ~UrmaJfce();

    URMA_DISABLE_COPY_AND_MOVE(UrmaJfce);

    /**
     * @brief Create the event channel used by JFC.
     * @param[in] context Local Urma context.
     * @param[out] jfce Created JFCE wrapper.
     * @return Status of the call.
     */
    static Status Create(urma_context_t *context, std::unique_ptr<UrmaJfce> &jfce);

    /**
     * @brief Get the underlying JFCE handle.
     * @return Raw JFCE handle.
     */
    urma_jfce_t *Raw() const
    {
        return raw_;
    }

private:
    urma_jfce_t *raw_ = nullptr;
};

class UrmaJfc {
public:
    explicit UrmaJfc(urma_jfc_t *raw) : raw_(raw)
    {
    }
    ~UrmaJfc();

    URMA_DISABLE_COPY_AND_MOVE(UrmaJfc);

    /**
     * @brief Create a JFC for completion polling or event notification.
     * @param[in] context Local Urma context.
     * @param[in] deviceAttr Attributes of the selected Urma device.
     * @param[out] jfc Created JFC wrapper.
     * @param[in] jfce Notification channel; null for polling mode.
     * @return Status of the call.
     */
    static Status Create(urma_context_t *context, const urma_device_attr_t &deviceAttr,
                         std::unique_ptr<UrmaJfc> &jfc, urma_jfce_t *jfce = nullptr);

    /**
     * @brief Rearm the JFC when event mode is enabled.
     * @return Status of the call.
     */
    Status Rearm() const;

    /**
     * @brief Get the underlying JFC handle.
     * @return Raw JFC handle.
     */
    urma_jfc_t *Raw() const
    {
        return raw_;
    }

private:
    urma_jfc_t *raw_ = nullptr;
};

class UrmaJfr {
public:
    explicit UrmaJfr(urma_jfr_t *raw) : raw_(raw)
    {
        counter_.fetch_add(1);
    }
    ~UrmaJfr();

    URMA_DISABLE_COPY_AND_MOVE(UrmaJfr);

    /**
     * @brief Create a jetty for receive.
     * @param[in] resource Owning UrmaResource that provides context, jfc, and token.
     * @param[out] jfr Created JFR wrapper.
     * @return Status of the call.
     */
    static Status Create(const UrmaResource &resource, uint32_t depth, std::shared_ptr<UrmaJfr> &jfr);

    /**
     * @brief Get the underlying JFR handle.
     * @return Raw JFR handle.
     */
    urma_jfr_t *Raw() const
    {
        return raw_;
    }

private:
    static std::atomic<uint32_t> counter_;
    urma_jfr_t *raw_ = nullptr;
};

class UrmaJetty : public std::enable_shared_from_this<UrmaJetty> {
    // postGate_ is updated as one atomic word so post admission and retirement have one
    // linearization point. A C++ bit-field struct is deliberately not used: its layout is
    // implementation-defined and updating one field would not provide a whole-word atomic CAS.
    //
    // Bit layout:
    //   [63] closing             - reject all future provider-post permits.
    //   [62] retire armed        - pool detach and pending-retire publication are complete.
    //   [61] finalizer scheduled - the exactly-once modify/delete finalizer has been claimed.
    //   [60:0] active posts      - synchronous provider-post calls currently holding a permit.
    struct PostGate {
        static constexpr uint64_t kClosing = 1ull << 63;
        static constexpr uint64_t kRetireArmed = 1ull << 62;
        static constexpr uint64_t kFinalizerScheduled = 1ull << 61;
        static constexpr uint64_t kActiveMask = kFinalizerScheduled - 1;

        static bool IsClosing(uint64_t value) { return (value & kClosing) != 0; }
        static bool IsRetireArmed(uint64_t value) { return (value & kRetireArmed) != 0; }
        static bool IsFinalizerScheduled(uint64_t value) { return (value & kFinalizerScheduled) != 0; }
        static uint64_t ActivePosts(uint64_t value) { return value & kActiveMask; }
    };

public:
    enum class LifecycleState : uint8_t {
        ACTIVE,        // Provider handle admits new post permits and may be leased from its pool.
        QUIESCING,     // Admission is closed; already admitted synchronous posts are draining.
        MODIFYING,     // The exactly-once finalizer is executing provider modify(ERROR).
        WAIT_FLUSH,    // Modify succeeded; waiting for FLUSH_ERR_DONE.
        DELETE_READY,  // FLUSH_ERR_DONE was observed and provider delete is permitted.
        DELETING,      // The exactly-once delete operation has been claimed.
        DESTROYED,     // Provider delete succeeded; raw_ is null and the lifecycle is terminal.
        QUARANTINED,   // A control operation failed; never reopen or implicitly delete this Jetty.
    };

    // A permit owns the Jetty while a synchronous provider post can touch raw_.  The gate state word
    // is the sole linearization point for admission and close: no separate valid/inflight TOCTOU.
    class PostPermit {
    public:
        PostPermit() = default;
        ~PostPermit() { Reset(); }
        PostPermit(const PostPermit &) = delete;
        PostPermit &operator=(const PostPermit &) = delete;
        PostPermit(PostPermit &&other) noexcept : jetty_(std::move(other.jetty_)) {}
        PostPermit &operator=(PostPermit &&other) noexcept
        {
            if (this != &other) {
                Reset();
                jetty_ = std::move(other.jetty_);
            }
            return *this;
        }
        explicit operator bool() const { return jetty_ != nullptr; }
        urma_jetty_t *Raw() const { return jetty_ == nullptr ? nullptr : jetty_->raw_; }

    private:
        friend class UrmaJetty;
        explicit PostPermit(std::shared_ptr<UrmaJetty> jetty) : jetty_(std::move(jetty)) {}
        void Reset();
        std::shared_ptr<UrmaJetty> jetty_;
    };

    UrmaJetty(urma_jetty_t *raw, std::shared_ptr<UrmaJfr> sharedJfr, UrmaResource *resource,
              JettyType type = JettyType::SEND)
        : jettyId_(raw == nullptr ? 0 : raw->jetty_id.id),
          raw_(raw),
          sharedJfr_(std::move(sharedJfr)),
          resource_(resource),
          type_(type)
    {
        counter_.fetch_add(1);
    }
    ~UrmaJetty();

    URMA_DISABLE_COPY_AND_MOVE(UrmaJetty);

    /**
     * @brief Create a local Jetty. The implementation uses a shared JFR because UB providers require
     *        jetty_cfg.shared.jfr to be populated.
     * @param[in] resource Owning UrmaResource that provides context, JFC, priority, and token.
     * @param[out] jetty Created Jetty wrapper.
     * @return Status of the call.
     */
    static Status Create(UrmaResource &resource, JettyType jettyType, std::shared_ptr<UrmaJetty> &jetty);

    urma_jetty_t *Raw() const
    {
        // Control-plane only. All paths that can call provider post must hold PostPermit.
        return raw_;
    }

    urma_jfr_t *SharedJfrRaw() const
    {
        return sharedJfr_ == nullptr ? nullptr : sharedJfr_->Raw();
    }

    bool IsValid() const
    {
        return !PostGate::IsClosing(postGate_.load(std::memory_order_acquire)) &&
               lifecycle_.load(std::memory_order_acquire) == LifecycleState::ACTIVE;
    }

    PostPermit TryAcquirePostPermit();

    // Close admission. The caller must detach from a pool and install its retire record before
    // ArmRetireFinalizer; a last permit release cannot schedule control-plane work before then.
    bool BeginRetire();
    bool ArmRetireFinalizer();
    bool BeginModify();
    bool CompleteModify();
    bool ObserveFlushErrDone();
    bool BeginDelete();
    Status DeleteAfterFlush();
    void Quarantine();
    LifecycleState GetLifecycleState() const { return lifecycle_.load(std::memory_order_acquire); }
    JettyType GetType() const { return type_; }
    uint32_t ActivePostCalls() const
    {
        return static_cast<uint32_t>(PostGate::ActivePosts(postGate_.load(std::memory_order_acquire)));
    }
    bool IsFinalizerScheduled() const
    {
        return PostGate::IsFinalizerScheduled(postGate_.load(std::memory_order_acquire));
    }

    uint32_t AddOrphanWrs(uint32_t count)
    {
        return orphanWrs_.fetch_add(count, std::memory_order_acq_rel) + count;
    }

    bool CompleteOrphanWr()
    {
        uint32_t pending = orphanWrs_.load(std::memory_order_acquire);
        while (pending != 0) {
            if (orphanWrs_.compare_exchange_weak(pending, pending - 1, std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
                return true;
            }
        }
        return false;
    }

    uint32_t GetOrphanWrCount() const
    {
        return orphanWrs_.load(std::memory_order_acquire);
    }

    Status ModifyToError();

    uint32_t GetJettyId() const
    {
        return jettyId_;
    }

    void BindConnection(const std::shared_ptr<UrmaConnection> &connection);

    std::weak_ptr<UrmaConnection> GetConnection() const;

private:
    void ReleasePostPermit();
    void ReleaseCounter();
    bool TryScheduleFinalizer();
    static std::atomic<uint32_t> counter_;
    // Provider deletion clears raw_, but a wrapper can remain referenced by a timeout lease or
    // pending-delete work. Keep its immutable provider-assigned identity separate from the handle.
    const uint32_t jettyId_;
    urma_jetty_t *raw_ = nullptr;
    std::shared_ptr<UrmaJfr> sharedJfr_;
    UrmaResource *resource_ = nullptr;
    mutable std::mutex connectionMutex_;
    std::weak_ptr<UrmaConnection> connection_;
    const JettyType type_;
    // Encodes PostGate's flags and counter. Never update flags or the counter separately.
    std::atomic<uint64_t> postGate_{ 0 };
    std::atomic<LifecycleState> lifecycle_{ LifecycleState::ACTIVE };
    std::atomic<bool> flushSeen_{ false };
    std::atomic<uint32_t> orphanWrs_{ 0 };
    bool counted_ = true;
};

class UrmaTargetJetty {
public:
    explicit UrmaTargetJetty(urma_target_jetty_t *raw) : raw_(raw)
    {
    }
    ~UrmaTargetJetty();

    URMA_DISABLE_COPY_AND_MOVE(UrmaTargetJetty);

    static Status Import(urma_context_t *context, urma_rjetty_t *remoteJetty, urma_token_t urmaToken,
                         std::unique_ptr<UrmaTargetJetty> &tjetty);

    urma_target_jetty_t *Raw() const
    {
        return raw_;
    }

private:
    urma_target_jetty_t *raw_ = nullptr;
};

class UrmaLocalSegment {
public:
    explicit UrmaLocalSegment(urma_target_seg_t *raw) : raw_(raw)
    {
    }
    ~UrmaLocalSegment();

    URMA_DISABLE_COPY_AND_MOVE(UrmaLocalSegment);

    /**
     * @brief Register a local memory segment for Urma access.
     * @param[in] context Local Urma context.
     * @param[in] segAddress Starting virtual address of the segment.
     * @param[in] segSize Segment size in bytes.
     * @param[in] urmaToken Token used to protect the segment.
     * @param[in] registerSegmentFlag Registration flags.
     * @param[out] segment Registered segment wrapper.
     * @return Status of the call.
     */
    static Status Register(urma_context_t *context, uint64_t segAddress, uint64_t segSize, urma_token_t urmaToken,
                           urma_reg_seg_flag_t registerSegmentFlag, std::unique_ptr<UrmaLocalSegment> &segment);

    /**
     * @brief Get the underlying local segment handle.
     * @return Raw local segment handle.
     */
    urma_target_seg_t *Raw() const
    {
        return raw_;
    }

private:
    urma_target_seg_t *raw_ = nullptr;
};

class UrmaRemoteSegment {
public:
    explicit UrmaRemoteSegment(urma_target_seg_t *raw) : raw_(raw)
    {
    }
    ~UrmaRemoteSegment();

    URMA_DISABLE_COPY_AND_MOVE(UrmaRemoteSegment);

    /**
     * @brief Import a remote memory segment for local access.
     * @param[in] context Local Urma context.
     * @param[in] urmaToken Token used to import the segment.
     * @param[in] importSegmentFlag Import flags.
     * @param[in] remoteSegment Remote segment descriptor.
     * @param[out] segment Imported remote segment wrapper.
     * @return Status of the call.
     */
    static Status Import(urma_context_t *context, urma_token_t urmaToken, urma_import_seg_flag_t importSegmentFlag,
                         urma_seg_t &remoteSegment, std::unique_ptr<UrmaRemoteSegment> &segment);

    /**
     * @brief Get the underlying imported segment handle.
     * @return Raw imported segment handle.
     */
    urma_target_seg_t *Raw() const
    {
        return raw_;
    }

private:
    urma_target_seg_t *raw_ = nullptr;
};

using UrmaLocalSegmentMap = tbb::concurrent_hash_map<uint64_t, std::unique_ptr<UrmaLocalSegment>>;
using UrmaRemoteSegmentMap = tbb::concurrent_hash_map<uint64_t, std::unique_ptr<UrmaRemoteSegment>>;

class UrmaResource;

/**
 * @brief A URMA connection to a remote peer.
 *
 * Each connection holds a single imported remote target Jetty (TJetty) and
 * the remote segment cache. Local send Jetties are owned by the process-level
 * pool in UrmaResource and borrowed per-WR.
 */
class UrmaConnection : public std::enable_shared_from_this<UrmaConnection> {
public:
    /**
     * @brief Construct a connection with an imported remote target Jetty.
     *        Local send Jetties are acquired from the UrmaResource pool at WR-submit time.
     * @param[in] tjetty Imported remote target Jetty.
     * @param[in] urmaJfrInfo Remote Jetty metadata used for reconnect and logging.
     */
    UrmaConnection(std::unique_ptr<UrmaTargetJetty> tjetty, const UrmaJfrInfo &urmaJfrInfo);

    ~UrmaConnection();

    URMA_DISABLE_COPY_AND_MOVE(UrmaConnection);

    /**
     * @brief Get remote JFR metadata associated with this connection.
     * @return Reference to remote JFR info.
     */
    const UrmaJfrInfo &GetUrmaJfrInfo() const;

    uint32_t Inflight() const
    {
        std::lock_guard<std::mutex> lock(peerState_->mutex);
        return peerState_->inflight;
    }

    /**
     * @brief Get the imported remote target Jetty handle.
     * @return Raw target Jetty handle, or nullptr if not yet imported.
     */
    urma_target_jetty_t *GetTargetJetty() const
    {
        return targetJetty_ == nullptr ? nullptr : targetJetty_->Raw();
    }

    /**
     * @brief Look up an imported remote segment by its base address.
     * @param[in] segVa Remote segment base address.
     * @param[out] accessor Accessor bound to the segment entry on success.
     * @return Status of the call.
     */
    Status GetRemoteSeg(uint64_t segVa, UrmaRemoteSegmentMap::const_accessor &accessor) const;

    /**
     * @brief Import and cache a remote segment for this connection.
     * @param[in] importSegmentInfo Remote segment metadata.
     * @param[in] context Local Urma context.
     * @param[in] urmaToken Token used to import the segment.
     * @param[in] importSegmentFlag Import flags.
     * @return Status of the call.
     */
    Status ImportRemoteSeg(const UrmaImportSegmentPb &importSegmentInfo, urma_context_t *context,
                           urma_token_t urmaToken, urma_import_seg_flag_t importSegmentFlag);

    /**
     * @brief Remove an imported remote segment from the cache.
     * @param[in] segmentAddress Base address of the remote segment.
     * @return Status of the call.
     */
    Status UnimportRemoteSeg(uint64_t segmentAddress);

    /**
     * @brief Release all resources owned by this connection.
     *        Does not touch local send Jetties (those belong to the UrmaResource pool).
     */
    void Clear();

    /**
     * @brief Reserve one in-flight Jetty slot for this peer. Blocks when the peer already holds
     *        the configured number of concurrent slots until one is released or the deadline elapses.
     *        A peer can occupy at most its effective per-peer limit, leaving the rest of the pool available
     *        to other peers.
     * @param[in] remainingUs API deadline remaining, in microseconds. <= 0 returns K_RPC_DEADLINE_EXCEEDED.
     * @return Status::OK on success, K_RPC_DEADLINE_EXCEEDED on timeout.
     */
    Status AcquireInflightSlot(int64_t remainingUs);

    /**
     * @brief Release one in-flight Jetty slot and wake one blocked waiter.
     */
    void ReleaseInflightSlot();

    /**
     * @brief Record that serving this peer retired a Jetty (fatal-CQE form of issue #93: the
     *        peer's write drove the Jetty into URMA_JETTY_STATE_ERROR). Once MAX_RETIRED_JETTIES
     *        Jetties died for this peer, AcquireInflightSlot circuit-breaks the peer: the cap
     *        alone only bounds CONCURRENT holding. Same-instance replacements retain this budget
     *        and admit one cooled-down probe; only a successful probe resets the budget.
     */
    void OnJettyRetired();

    /**
     * @brief Whether this peer is circuit-broken (too many of its Jetties retired).
     */
    bool IsCircuitBroken() const;

    bool CanReconnect() const;
    Status PrepareReplacement(const UrmaConnection &previous);
    void OnTransferFinished(bool success);
    void RequireReconnect();

private:
    friend class UrmaConnectionTestAccess;
    friend class UrmaManager;

    /**
     * @brief Shared cooldown predicate; peerState_ mutex must be held. True when the breaker is not
     *        OPEN or its reconnect cooldown has elapsed (i.e. a replacement may be attempted).
     */
    bool CooldownElapsedOrNotOpenLocked() const;

    /**
     * @brief Circuit-broken acquire verdict; peerState_ mutex must be held. Reports
     *        K_URMA_NEED_CONNECT once the cooldown elapsed so data-plane owners rebuild and the
     *        replacement half-open probe closes the breaker, and keeps K_URMA_TRY_AGAIN while the
     *        cooldown is still running so requests do not rebuild in a storm.
     */
    Status CircuitBrokenAcquireStatusLocked() const;

    // Connection identity is protected by the map; shared-accessor reuse can acquire owners concurrently.
    std::atomic<size_t> clientOwners_{ 0 };
    std::atomic<bool> workerOwned_{ false };
    std::unique_ptr<UrmaTargetJetty> targetJetty_;
    UrmaJfrInfo urmaJfrInfo_;
    UrmaRemoteSegmentMap tsegs_;
    const uint32_t maxInflightJetties_;
    static constexpr uint32_t MAX_RETIRED_JETTIES = 8;
    static constexpr std::chrono::milliseconds BASE_RECONNECT_BACKOFF{ 1000 };
    static constexpr std::chrono::milliseconds MAX_RECONNECT_BACKOFF{ 30000 };
    enum class BreakerPhase { CLOSED, OPEN, HALF_OPEN };
    struct PeerState {
        PeerState() = default;
        ~PeerState() = default;
        mutable std::mutex mutex;
        std::condition_variable cv;
        uint32_t inflight = 0;
        uint32_t retired = 0;
        std::atomic<BreakerPhase> phase{ BreakerPhase::CLOSED };
        std::atomic<uint64_t> generation{ 0 };
        std::chrono::steady_clock::time_point retryAfter;
        std::chrono::milliseconds backoff{ BASE_RECONNECT_BACKOFF };
    };
    // Same-incarnation replacements share the budget and in-flight cap. Old generations cannot admit new work
    // or close a half-open breaker with a delayed completion; the map retains OPEN state until replacement.
    std::shared_ptr<PeerState> peerState_ = std::make_shared<PeerState>();
    uint64_t generation_ = 0;
    std::atomic<uint64_t> lastActiveMs_{ 0 };
    std::atomic<bool> transportUnusable_{ false };
};

/**
 * @brief Process-level URMA resource manager.
 *
 * Owns the URMA context, JFC/JFCE, Jetty registry, async-event delete thread,
 * and a process-level pool of local send Jetties shared across all connections.
 */
class UrmaResource {
public:
    UrmaResource() = default;
    ~UrmaResource();

    /**
     * @brief Initialize core Urma resources for the local device.
     * @param[in] device Local Urma device.
     * @param[in] eidIndex EID index used to create the context.
     * @param[in] isBondingDevice Whether local device name indicates bonding mode.
     * @return Status of the call.
     */
    Status Init(urma_device_t *device, uint32_t eidIndex, bool isBondingDevice = false);

    /**
     * @brief Release all owned Urma resources.
     */
    void Clear(const std::function<void(bool)> &releaseSegments = nullptr);

    /**
     * @brief Get the local Urma context handle.
     * @return Raw Urma context handle.
     */
    urma_context_t *GetContext() const;

    /**
     * @brief Get the JFC event channel handle.
     * @return Raw JFCE handle.
     */
    urma_jfce_t *GetJfce() const;

    bool IsEventModeEnabled() const
    {
        return eventModeEnabled_;
    }

    /**
     * @brief Get the shared JFC handle.
     * @return Raw JFC handle.
     */
    urma_jfc_t *GetJfc() const;

    /**
     * @brief Get the resource token used for segment and JFR protection.
     * @return Reference to the Urma token.
     */
    const urma_token_t &GetUrmaToken() const
    {
        return urmaToken_;
    }

    /**
     * @brief Get the Jetty priority used when creating new Jetty instances.
     * @return Jetty priority value.
     */
    uint8_t GetJettyPriority() const
    {
        return jettyPriority_;
    }

    /**
     * @brief Gets the priority and sl for CTP (for Jetty).
     * @param[out] priority The priority index for current tp_type
     * @param[out] sl The sl for current tp_type
     * @return Whether the priority/sl is fetched from device capability.
     */
    bool GetJettyPriorityInfoForCTP(uint8_t &priority, uint32_t &sl) const;

    /**
     * @brief Get the maximum supported Urma write size.
     * @return Maximum write size in bytes.
     */
    uint64_t GetMaxWriteSize() const;

    /**
     * @brief Get the maximum supported Urma read size.
     * @return Maximum read size in bytes.
     */
    uint64_t GetMaxReadSize() const
    {
        return urmaDeviceAttribute_.dev_cap.max_read_size;
    }

    /**
     * @brief Create a new Jetty (not added to pool; caller decides placement).
     * @param[out] jetty Created Jetty wrapper.
     * @param[in] jettyType SEND or RECV.
     * @return Status of the call.
     */
    Status CreateJetty(std::shared_ptr<UrmaJetty> &jetty, JettyType jettyType = JettyType::SEND);

    /**
     * @brief Get or lazily create the process-level receive Jetty published for remote import.
     * @param[out] jetty Shared receive Jetty used by all handshake responses in this process.
     * @return Status of the call.
     */
    Status GetOrCreateSharedRecvJetty(std::shared_ptr<UrmaJetty> &jetty);

    /**
     * @brief Import a remote Jetty as a target Jetty.
     * @param[in] remoteInfo Remote Jetty metadata containing the Jetty ID to import.
     * @param[out] targetJetty Imported target Jetty handle.
     * @param[in] localJetty Local send Jetty (may be nullptr; binding happens at WR post time).
     * @return Status of the call.
     */
    Status ImportTargetJetty(const UrmaJfrInfo &remoteInfo, std::unique_ptr<UrmaTargetJetty> &targetJetty,
                             urma_jetty_t *localJetty);

    // ---- Process-level send Jetty pool ----

    /**
     * @brief Acquire an idle local send Jetty from the process-level pool.
     *        The pool is pre-filled to capacity at Init time and refilled in the background
     *        after failures, so the hot path only pops from the idle list.
     * @param[out] jetty Acquired send Jetty (in-use until ReleaseJetty is called).
     * @return Status: OK on success, K_URMA_TRY_AGAIN when all pool Jetties are in use. This
     *         resource-pressure status is not replayed as generic K_TRY_AGAIN by request retry layers.
     */
    Status AcquireJetty(std::shared_ptr<UrmaJetty> &jetty);

    /**
     * @brief Return a local send Jetty to the process-level pool.
     *        If the Jetty has been marked invalid by RetireJetty, it has
     *        already been removed from the pool; the call is a no-op.
     * @param[in] jetty Jetty to release.
     */
    void ReleaseJetty(const std::shared_ptr<UrmaJetty> &jetty);

    /**
     * @brief Retire a Jetty: atomically close post admission, remove it from the pool, install its
     *        retire record, trigger background refill for a send Jetty, and asynchronously move it
     *        to error state after admitted provider posts have drained.
     *        Only the caller that wins BeginRetire proceeds.
     *        `FLUSH_ERR_DONE` permits provider delete directly; it does not carry a usable WR user_ctx.
     * @param[in] jetty The Jetty to retire.
     * @return Status of the call.
     */
    Status RetireJetty(const std::shared_ptr<UrmaJetty> &jetty);

    // ---- Async cleanup helpers ----

    /**
     * @brief Asynchronously move a Jetty to error state for later cleanup.
     * @param[in] jetty Jetty to retire.
     * @return Status of the call.
     */
    Status AsyncModifyJettyToError(std::shared_ptr<UrmaJetty> jetty);

    // Called by the final PostPermit release. The finalizer bit was already atomically claimed by
    // the Jetty, so this method only hands work to the control-plane thread.
    void ScheduleRetireFinalizer(std::shared_ptr<UrmaJetty> jetty);

    // Shutdown closes admission before poll is stopped. Provider delete is fail-closed when a
    // flush cannot be observed; this is deliberate until the provider shutdown contract is known.
    void BeginShutdown();
    void WaitForPostPermitsDrained();
    void NotifyPostPermitReleased();

    /**
     * @brief Whether provider dependencies were intentionally retained until process exit.
     * @return True when non-converged Jetty resources made JFC/JFCE/context deletion unsafe.
     */
    bool IsProviderCleanupDeferred() const
    {
        return providerCleanupDeferred_.load(std::memory_order_acquire);
    }

    // `FLUSH_ERR_DONE` is a Jetty-level notification with fake user_ctx. It only advances a
    // pending delete record; normal WR accounting is completed from ordinary CQEs.
    Status HandleFlushErrDone(uint32_t jettyId);

    // ---- Active send lane registry ----
    // One in-use SEND Jetty has exactly one strong lane owner. The map keeps the lane alive after
    // its business Events are deleted on timeout.
    Status RegisterActiveSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease);
    Status CompleteActiveSendLane(uint32_t jettyId, uint64_t requestId, int cqeStatus);
    Status CancelActiveSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease);
    Status SealActiveSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease);
    Status RequestRetireActiveSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease);
    Status RetireActiveSendLane(uint32_t jettyId);
    void ScheduleTimedOutSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease, uint64_t requestId,
                                  const std::string &remoteAddress, const std::string &remoteInstanceId);
    bool IsStaleSendCompletion(uint32_t jettyId, uint64_t requestId, uint64_t &requestIdFloor);

    /**
     * @brief Register a Jetty in the resource-level registry for AE lookup.
     * @param[in] jetty Jetty to register.
     * @return Status of the call.
     */
    Status RegisterJetty(const std::shared_ptr<UrmaJetty> &jetty);

    /**
     * @brief Remove a Jetty from the registry.
     * @param[in] jettyId Urma-assigned Jetty id.
     * @param[in] expected Optional pointer; only unregister if the registered Jetty matches.
     */
    void UnregisterJetty(uint32_t jettyId, const UrmaJetty *expected = nullptr);

    /**
     * @brief Look up a Jetty by its Urma-assigned id.
     * @param[in] jettyId Jetty id to look up.
     * @param[out] jetty Locked shared pointer to the Jetty.
     * @return Status of the call.
     */
    Status GetJettyById(uint32_t jettyId, std::shared_ptr<UrmaJetty> &jetty);

    SendJettyPool::Stats GetSendJettyPoolStats();

    size_t GetActiveSendJettyCount() const
    {
        return activeSendJettyCount_.load(std::memory_order_relaxed);
    }

    size_t GetRetiringOrPendingJettyCount();

    /**
     * @brief Get or lazily create the context-level shared JFR for send-only Jetty.
     * @param[out] jfr Shared JFR used by all Jetty under one urma context.
     * @return Status of the call.
     */
    Status GetOrCreateSharedJettyJfr(std::shared_ptr<UrmaJfr> &jfr);

private:
    struct PendingDeleteJetty {
        std::shared_ptr<UrmaJetty> jetty;
    };

    /**
     * @brief Retire a Jetty to error state and store it for later deletion.
     * @param[in] jetty Failed Jetty instance.
     * @return Status of the call.
     */
    Status RetireJettyToError(const std::shared_ptr<UrmaJetty> &jetty);
    Status RetireJettyInternal(const std::shared_ptr<UrmaJetty> &jetty);
    void ScheduleDeleteJetty(const std::shared_ptr<UrmaJetty> &jetty);
    void QuarantineJetty(const std::shared_ptr<UrmaJetty> &jetty);
    Status ApplyActiveSendLaneAction(const std::shared_ptr<UrmaSendLaneLease> &laneLease,
                                     UrmaSendLaneLease::SettleAction action);
    void TryForceReleaseTimedOutSendLane(const std::shared_ptr<UrmaSendLaneLease> &laneLease);

    /**
     * @brief Pre-fill the send Jetty pool to RuntimeConfig().urma_send_jetty_lane_pool_size at Init time.
     *        All Jetties are created outside the pool lock; on any failure the whole call fails
     *        (fail-fast) and already-created Jetties are dropped by shared_ptr destruction.
     * @return Status of the call.
     */
    Status PreFillSendJettyPool();

    /**
     * @brief Background loop that refills the pool to capacity after failures.
     *        Creates Jetties outside the pool lock and pushes them back in.
     */
    void RefillLoop();

    size_t GetSendJettyPoolRefillDeficit(SendJettyPool::Stats &poolStats);

    // @return true when at least one Jetty creation failed and the next attempt must wait for a retry tick.
    bool RefillSendJettyPool(size_t deficit);

    // Keep refill-only fault injection out of startup pre-fill and foreground creation paths.
    Status CreateSendJettyForRefill(std::shared_ptr<UrmaJetty> &jetty);

    /**
     * @brief Wake the refill thread to top up the pool.
     */
    void MaybeTriggerRefill();

    /**
     * @brief Remove a Jetty from sendJettyPool_ (swap-with-last) and fix up idle indices.
     *        Must be called while holding jettyPoolMutex_.
     * @param[in] jetty Jetty to remove (matched by raw pointer).
     */
    void RemoveFromPoolLocked(const std::shared_ptr<UrmaJetty> &jetty);

    const urma_token_t urmaToken_ = { 0xACFE };  // default token
    uint8_t jettyPriority_ = 0;
    urma_device_attr_t urmaDeviceAttribute_ = {};
    std::unique_ptr<UrmaContext> context_;
    std::unique_ptr<UrmaJfce> jfce_;
    bool eventModeEnabled_ = false;
    std::unique_ptr<UrmaJfc> jfc_;
    std::unique_ptr<ThreadPool> deleteJettyThread_;
    std::mutex pendingDeleteMutex_;
    // jetty id to pending delete jetty object with trace context
    std::unordered_map<uint32_t, PendingDeleteJetty> pendingDeleteJettys_;
    // Modify failure is not known to permit delete in the provider ABI. Keep a strong reference
    // and intentionally do not let the destructor issue an unsafe delete.
    std::unordered_map<uint32_t, std::shared_ptr<UrmaJetty>> quarantinedJettys_;
    std::shared_timed_mutex deleteJettyThreadMutex_;
    std::mutex jettyRegistryMutex_;
    std::unordered_map<uint32_t, std::weak_ptr<UrmaJetty>> jettyRegistry_;
    std::mutex activeSendLaneMutex_;
    std::unordered_map<uint32_t, std::shared_ptr<UrmaSendLaneLease>> activeSendLanes_;
    std::mutex sharedJettyJfrMutex_;
    std::shared_ptr<UrmaJfr> sharedJettyJfr_;
    std::mutex sharedRecvJettyMutex_;
    std::shared_ptr<UrmaJetty> sharedRecvJetty_;

    // ---- Process-level send Jetty pool ----
    std::mutex jettyPoolMutex_;
    // All send Jetties managed by the pool (both idle and in-use). Only valid Jetties live here.
    SendJettyPool sendJettyPool_;
    std::atomic<size_t> activeSendJettyCount_{ 0 };

    // ---- Background refill thread ----
    std::unique_ptr<std::thread> refillThread_;
    std::mutex refillMutex_;
    std::condition_variable refillCV_;
    std::atomic<bool> refillStop_{ true };
    std::atomic<bool> refillNeeded_{ false };
    std::atomic<bool> shuttingDown_{ false };
    // Once set, this remains latched for the UrmaResource lifetime. UrmaManager must not unload
    // liburma while retained provider handles still depend on its userspace objects.
    std::atomic<bool> providerCleanupDeferred_{ false };
    std::mutex postDrainMutex_;
    std::condition_variable postDrainCV_;
};

}  // namespace mooncake::fast_ub_transport

#endif
