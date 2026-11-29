// Copyright 2026 KVCache.AI

#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <map>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

namespace mooncake {

// Local registration routing for Ascend's multi-engine standalone transport.
// No ACL calls: a background submitter need not have a current context.
class AscendLocalMemoryRouting {
   public:
    static bool ValidRange(uintptr_t address, size_t length) {
        return length != 0 &&
               length <= std::numeric_limits<uintptr_t>::max() - address;
    }

    void Add(uintptr_t address, size_t length, std::vector<int32_t> engines,
             int32_t default_engine) {
        std::unique_lock lock(mutex_);
        registrations_[address] = {length, std::move(engines), default_engine};
    }

    // A partial deregistration must never leave a selectable registration.
    void Disable(uintptr_t address) {
        std::unique_lock lock(mutex_);
        auto it = registrations_.find(address);
        if (it != registrations_.end()) it->second.engines.clear();
    }

    void Remove(uintptr_t address) {
        std::unique_lock lock(mutex_);
        registrations_.erase(address);
    }

    // get_current is lazy: single-engine registrations never query ACL.
    // Unknown buffers preserve the transport's legacy caller-context contract.
    template <typename GetCurrent>
    int32_t Resolve(uintptr_t address, size_t length,
                    GetCurrent&& get_current) const {
        if (!ValidRange(address, length)) return -1;
        std::shared_lock lock(mutex_);
        auto it = registrations_.upper_bound(address);
        bool overlaps =
            it != registrations_.end() && it->first - address < length;
        while (it != registrations_.begin()) {
            --it;
            const auto& registration = it->second;
            const auto offset = address - it->first;
            if (offset >= registration.length) continue;
            overlaps = true;
            if (length > registration.length - offset) continue;
            const auto& engines = registration.engines;
            if (engines.empty()) return -1;
            if (engines.size() == 1) return engines.front();
            const int32_t current = get_current();
            if (std::find(engines.begin(), engines.end(), current) !=
                engines.end()) {
                return current;
            }
            return registration.default_engine;
        }
        lock.unlock();
        return overlaps ? -1 : get_current();
    }

   private:
    struct Registration {
        size_t length;
        std::vector<int32_t> engines;
        int32_t default_engine;
    };
    mutable std::shared_mutex mutex_;
    std::map<uintptr_t, Registration> registrations_;
};

}  // namespace mooncake
