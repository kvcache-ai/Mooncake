// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef TENT_IDLE_YIELD_H
#define TENT_IDLE_YIELD_H

#include <cstdint>
#include <thread>

#include "tent/common/utils/os.h"

namespace mooncake {
namespace tent {

// Gives up the core when a polling thread finds nothing to do.
//
// Without this, an idle worker keeps a core it shares until it falls asleep,
// grace_period_ns after its last slice, even if the thread it shares the core
// with is another worker with slices to post. Threads that all yield when idle
// pass the core on within microseconds.
//
// A thread that never yields keeps the core for a whole time slice each time.
// So after a long absence the worker yields only once it has been idle for
// kPatienceNs, which lets it see its in-flight slices through.
class IdleYield {
   public:
    static constexpr uint64_t kLongAbsenceNs = 1000000;  // 1 ms
    static constexpr uint64_t kPatienceNs = 50000;       // 50 us

    // The pass that started at now_ns found something to do.
    void onProgress(uint64_t now_ns) { idle_since_ns_ = now_ns; }

    // The pass that started at now_ns found nothing to do.
    void onIdle(uint64_t now_ns) {
        if (!shouldYield(now_ns)) return;
        std::this_thread::yield();
        onReturn(now_ns, getCurrentTimeInNano());
    }

    bool shouldYield(uint64_t now_ns) const {
        return now_ns - idle_since_ns_ >= patience_ns_;
    }

    // The core was given up at left_ns and is back at back_ns.
    void onReturn(uint64_t left_ns, uint64_t back_ns) {
        patience_ns_ = back_ns - left_ns < kLongAbsenceNs ? 0 : kPatienceNs;
        idle_since_ns_ = back_ns;
    }

   private:
    uint64_t idle_since_ns_ = 0;
    uint64_t patience_ns_ = 0;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_IDLE_YIELD_H
