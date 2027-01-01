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

#include "transport/fast_ub_transport/event.h"

#include <utility>

namespace mooncake::fast_ub_transport {

void EventWaiter::Notify(std::shared_ptr<Event> event)
{
    {
        std::lock_guard lock(mutex_);
        ready_.push(std::move(event));
    }
    cv_.notify_one();
}

Status EventWaiter::WaitAny(std::chrono::milliseconds timeout, std::shared_ptr<Event> &event)
{
    std::unique_lock lock(mutex_);
    if (!cv_.wait_for(lock, timeout, [this] { return !ready_.empty(); })) {
        return {K_RPC_DEADLINE_EXCEEDED, "Timed out waiting for any URMA event"};
    }
    event = std::move(ready_.front());
    ready_.pop();
    return Status::OK();
}

Event::Event(uint64_t requestId, std::shared_ptr<EventWaiter> waiter)
    : requestId_(requestId), waiter_(std::move(waiter))
{
}

Status Event::WaitUntilReadyLocked(std::unique_lock<std::mutex> &lock, std::chrono::milliseconds timeout,
                                   bool &gotNotification)
{
    gotNotification = cv_.wait_for(lock, timeout, [this] { return ready_; });
    return Status::OK();
}

Status Event::WaitFor(std::chrono::milliseconds timeout)
{
    std::unique_lock lock(eventMutex_);
    bool gotNotification = false;
    WaitUntilReadyLocked(lock, timeout, gotNotification);
    return gotNotification ? Status::OK() : Status(K_RPC_DEADLINE_EXCEEDED, "Timed out waiting for URMA event");
}

void Event::NotifyAll()
{
    {
        std::lock_guard lock(eventMutex_);
        ready_ = true;
    }
    if (auto waiter = waiter_.lock()) waiter->Notify(shared_from_this());
    cv_.notify_all();
}

}  // namespace mooncake::fast_ub_transport
