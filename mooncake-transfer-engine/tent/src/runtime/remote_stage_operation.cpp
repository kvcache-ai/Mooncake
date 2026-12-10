#include "remote_stage_operation.h"

#include <exception>
#include <utility>

#include <glog/logging.h>

namespace mooncake {
namespace tent {
namespace internal {
namespace {

void runDeferredCleanup(RemoteStageOperation::DeferredCleanup cleanup) {
    if (!cleanup) return;
    try {
        cleanup();
    } catch (const std::exception& ex) {
        LOG(WARNING) << "Failed to start deferred remote buffer cleanup: "
                     << ex.what();
    } catch (...) {
        LOG(WARNING)
            << "Failed to start deferred remote buffer cleanup: unknown error";
    }
}

}  // namespace

RemoteStageOperation::RemoteStageOperation(std::string server_addr,
                                           uint64_t remote_buffer,
                                           DeferredCleanup deferred_cleanup)
    : server_addr_(std::move(server_addr)),
      remote_buffer_(remote_buffer),
      deferred_cleanup_(std::move(deferred_cleanup)) {}

void RemoteStageOperation::complete(Status status, bool confirmed) {
    DeferredCleanup cleanup;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (state_ != State::kPending) return;
        state_ = confirmed ? State::kConfirmed : State::kUnconfirmed;
        result_ = RemoteStageResult{std::move(status), confirmed};
        cleanup = takeCleanupIfReadyLocked();
    }
    runDeferredCleanup(std::move(cleanup));
}

std::optional<RemoteStageResult> RemoteStageOperation::tryTakeResult(
    bool* is_pending) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (is_pending) *is_pending = (state_ == State::kPending);
    if (abandoned_ || !result_) return std::nullopt;
    auto result = std::move(result_);
    result_.reset();
    return result;
}

void RemoteStageOperation::abandonForCleanup() {
    DeferredCleanup cleanup;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        abandoned_ = true;
        cleanup = takeCleanupIfReadyLocked();
    }
    runDeferredCleanup(std::move(cleanup));
}

bool RemoteStageOperation::ownsRemoteBuffer(const std::string& server_addr,
                                            uint64_t remote_buffer) const {
    return server_addr_ == server_addr && remote_buffer_ == remote_buffer;
}

RemoteStageOperation::DeferredCleanup
RemoteStageOperation::takeCleanupIfReadyLocked() {
    if (!abandoned_ || state_ != State::kConfirmed || !result_ ||
        !result_->confirmed || cleanup_started_ || !deferred_cleanup_) {
        return {};
    }
    cleanup_started_ = true;
    return deferred_cleanup_;
}

bool pollRemoteOperations(
    std::vector<RemoteStageOperationPtr>& remote_operations,
    bool* has_pending) {
    bool pending = false;
    for (auto it = remote_operations.begin(); it != remote_operations.end();) {
        if (!*it) {
            it = remote_operations.erase(it);
            continue;
        }
        bool op_pending = false;
        auto result = (*it)->tryTakeResult(&op_pending);
        if (!result) {
            if (op_pending) pending = true;
            ++it;
            continue;
        }
        if (!result->confirmed) {
            LOG(WARNING) << "Remote staging completion is unconfirmed: "
                         << result->status;
            ++it;
            continue;
        }
        if (!result->status.ok()) {
            LOG(WARNING) << "Failed to drain remote staging request: "
                         << result->status;
        }
        it = remote_operations.erase(it);
    }
    if (has_pending) *has_pending = pending;
    return remote_operations.empty();
}

}  // namespace internal
}  // namespace tent
}  // namespace mooncake
