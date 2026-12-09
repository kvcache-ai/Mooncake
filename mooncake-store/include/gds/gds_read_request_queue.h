#pragma once

#include <condition_variable>
#include <list>
#include <mutex>

namespace mooncake {

// Orders whole staged reads. The owning stager's lifecycle lock keeps this
// queue alive until every request, including queued requests, has drained.
class GdsReadRequestQueue {
 public:
    class Request {
     public:
        explicit Request(GdsReadRequestQueue& owner) : owner_(owner) {
            std::lock_guard lock(owner_.mutex_);
            position_ = owner_.requests_.insert(owner_.requests_.end(), this);
        }

        ~Request() {
            {
                std::lock_guard lock(owner_.mutex_);
                owner_.requests_.erase(position_);
            }
            owner_.ready_.notify_all();
        }

        Request(const Request&) = delete;
        Request& operator=(const Request&) = delete;

        void Wait() {
            std::unique_lock lock(owner_.mutex_);
            owner_.ready_.wait(lock, [this] {
                return owner_.requests_.front() == this;
            });
        }

     private:
        GdsReadRequestQueue& owner_;
        std::list<Request*>::iterator position_;
    };

 private:
    std::mutex mutex_;
    std::condition_variable ready_;
    std::list<Request*> requests_;
};

}  // namespace mooncake
