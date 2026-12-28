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

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>

#include "transport/fast_ub_transport/status.h"

namespace mooncake::fast_ub_transport {

class Event;

// Notification queue for async submissions. Consume request keys through WaitFastUbTransportEvent.
class EventWaiter {
public:
    void Notify(std::shared_ptr<Event> event);
    Status WaitAny(std::chrono::milliseconds timeout, std::shared_ptr<Event> &event);

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    std::queue<std::shared_ptr<Event>> ready_;
};

class Event : public std::enable_shared_from_this<Event> {
public:
    explicit Event(uint64_t requestId, std::shared_ptr<EventWaiter> waiter = nullptr);
    virtual ~Event() = default;

    virtual Status WaitFor(std::chrono::milliseconds timeout);
    virtual void NotifyAll();
    void SetFailed() { failed_ = true; }
    bool IsFailed() const { return failed_; }
    uint64_t GetRequestId() const { return requestId_; }

protected:
    Status WaitUntilReadyLocked(std::unique_lock<std::mutex> &lock, std::chrono::milliseconds timeout,
                                bool &gotNotification);

    std::condition_variable cv_;
    mutable std::mutex eventMutex_;
    uint64_t requestId_;
    bool ready_ = false;
    std::atomic<bool> failed_{false};
    std::weak_ptr<EventWaiter> waiter_;
};

}  // namespace mooncake::fast_ub_transport
