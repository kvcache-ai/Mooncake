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
 * Description: URMA async event handler for Jetty/JFC error events.
 */
#include "urma/urma_async_event_handler.h"

#include <sys/epoll.h>
#include <unistd.h>

#include <cerrno>

#include "urma/urma_dlopen_util.h"

namespace mooncake::fast_ub_transport {
namespace {
constexpr uint32_t K_URMA_ERROR_LOG_EVERY_N = 100;
constexpr int K_URMA_ASYNC_EVENT_EPOLL_TIMEOUT_MS = 100;
}  // namespace

void UrmaAsyncEventHandler::Init(UrmaResource *resource)
{
    urmaResource_ = resource;
}

void UrmaAsyncEventHandler::Start(const std::atomic<bool> &stopFlag)
{
    serverAsyncEventThread_ = std::make_unique<std::thread>(&UrmaAsyncEventHandler::Run, this, std::ref(stopFlag));
}

void UrmaAsyncEventHandler::Stop()
{
    if (serverAsyncEventThread_ && serverAsyncEventThread_->joinable()) {
        LOG(INFO) << "Waiting for Async Event thread to exit";
        serverAsyncEventThread_->join();
        serverAsyncEventThread_.reset();
    }
}

Status UrmaAsyncEventHandler::GetAsyncEvent(urma_async_event_t &event)
{
    event = {};
    CHECK_FAIL_RETURN_STATUS(urmaResource_ != nullptr, K_RUNTIME_ERROR, "URMA resource is null");
    urma_status_t rc = ds_urma_get_async_event(urmaResource_->GetContext(), &event);
    if (rc != URMA_SUCCESS) {
        return Status(K_URMA_ERROR, FormatString("urma_get_async_event failed: %d", rc));
    }
    return Status::OK();
}

Status UrmaAsyncEventHandler::Run(const std::atomic<bool> &stopFlag)
{
    LOG(INFO) << "[URMA_AE] Async event thread started";
    CHECK_FAIL_RETURN_STATUS(urmaResource_ != nullptr, K_RUNTIME_ERROR, "URMA resource is null");
    auto *context = urmaResource_->GetContext();
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(context != nullptr, K_RUNTIME_ERROR, "[URMA_AE] URMA context is null");
    int asyncFd = context->async_fd;
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(asyncFd > 0, K_RUNTIME_ERROR,
                                         FormatString("[URMA_AE] Invalid URMA async fd: %d", asyncFd));
    int epollFd = epoll_create(1);
    CHECK_FAIL_RETURN_STATUS_PRINT_ERROR(epollFd > 0, K_RUNTIME_ERROR,
                                         FormatString("[URMA_AE] epoll_create failed: %d", errno));
    Raii closeEpollFd([epollFd]() { (void)close(epollFd); });
    epoll_event asyncEvent{};
    asyncEvent.events = EPOLLIN;
    asyncEvent.data.fd = asyncFd;
    if (epoll_ctl(epollFd, EPOLL_CTL_ADD, asyncFd, &asyncEvent) != 0) {
        RETURN_STATUS_LOG_ERROR(K_RUNTIME_ERROR,
                                FormatString("[URMA_AE] epoll_ctl add async fd %d failed: %d", asyncFd, errno));
    }

    while (!stopFlag.load()) {
        epoll_event epollEvent;
        int nevent = epoll_wait(epollFd, &epollEvent, 1, K_URMA_ASYNC_EVENT_EPOLL_TIMEOUT_MS);

        if (nevent == 0 || (nevent < 0 && errno == EINTR) || stopFlag) {
            continue;
        }
        if (nevent < 0) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N) << "[URMA_AE] epoll_wait failed: " << errno;
            continue;
        }
        if ((epollEvent.events & (EPOLLERR | EPOLLHUP | EPOLLRDBAND)) != 0) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_AE] async fd epoll event invalid: " << epollEvent.events;
            continue;
        }

        urma_async_event_t event;

        auto rc = GetAsyncEvent(event);
        if (rc.IsError()) {
            LOG_EVERY_N(ERROR, K_URMA_ERROR_LOG_EVERY_N)
                << "[URMA_AE] GetAsyncEvent failed: " << rc.ToString();
            continue;
        }
        LOG(WARNING) << "[URMA_AE] Received async event, type=" << static_cast<int>(event.event_type);
        auto handleRc = HandleUrmaAsyncEvent(event);
        if (handleRc.IsError()) {
            LOG(ERROR) << "[URMA_AE] HandleUrmaAsyncEvent failed: " << handleRc.ToString();
        }
        ds_urma_ack_async_event(&event);
    }
    LOG(INFO) << "[URMA_AE] Async event thread exiting";
    return Status::OK();
}

Status UrmaAsyncEventHandler::HandleUrmaAsyncEvent(const urma_async_event_t &event)
{
    switch (event.event_type) {
        case URMA_EVENT_JETTY_ERR:
            return HandleJettyErrAsyncEvent(event.element.jetty);
        case URMA_EVENT_JFC_ERR:
            return HandleJfcErrAsyncEvent(event.element.jfc);
        default:
            LOG(WARNING) << "[URMA_AE] Unhandled async event type=" << static_cast<int>(event.event_type);
            return Status::OK();
    }
}

Status UrmaAsyncEventHandler::HandleJettyErrAsyncEvent(urma_jetty_t *rawJetty)
{
    CHECK_FAIL_RETURN_STATUS(urmaResource_ != nullptr, K_RUNTIME_ERROR, "URMA resource is null");
    if (rawJetty == nullptr) {
        LOG(ERROR) << "[URMA_AE_JETTY_ERR] rawJetty is null in async event";
        return Status::OK();
    }
    const uint32_t jettyId = rawJetty->jetty_id.id;
    LOG(WARNING) << "[URMA_AE_JETTY_ERR] jettyId=" << jettyId;

    auto retireRc = urmaResource_->RetireActiveSendLane(jettyId);
    if (retireRc.GetCode() == K_NOT_FOUND) {
        // Idle and receive Jettys have no active lane. Preserve their existing registry path.
        std::shared_ptr<UrmaJetty> failedJetty;
        auto lookupRc = urmaResource_->GetJettyById(jettyId, failedJetty);
        if (lookupRc.IsError() || failedJetty == nullptr) {
            LOG(WARNING) << "[URMA_AE_JETTY_ERR] Jetty " << jettyId
                         << " not found in active lane or registry, may have already been cleaned up";
            return Status::OK();
        }
        retireRc = urmaResource_->RetireJetty(failedJetty);
    }
    if (retireRc.IsError()) {
        LOG(ERROR) << "[URMA_AE_JETTY_ERR] RetireJetty failed for jettyId=" << jettyId << ": "
                   << retireRc.ToString();
    } else {
        LOG(INFO) << "[URMA_AE_JETTY_ERR] RetireJetty succeeded for jettyId=" << jettyId;
    }

    return Status::OK();
}

Status UrmaAsyncEventHandler::HandleJfcErrAsyncEvent(urma_jfc_t *rawJfc)
{
    if (rawJfc == nullptr) {
        LOG(ERROR) << "[URMA_AE_JFC_ERR] rawJfc is null in async event";
        return Status::OK();
    }
    LOG(WARNING) << "[URMA_AE_JFC_ERR] jfc_id=" << rawJfc->jfc_id.id << ", no recovery action taken at this stage";
    return Status::OK();
}

}  // namespace mooncake::fast_ub_transport
