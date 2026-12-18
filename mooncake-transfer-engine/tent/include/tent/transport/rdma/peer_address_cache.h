// Copyright 2024 KVCache.AI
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

#ifndef TENT_PEER_ADDRESS_CACHE_H
#define TENT_PEER_ADDRESS_CACHE_H

#include <array>
#include <cstddef>
#include <memory>
#include <string>
#include <utility>

#include "tent/runtime/segment.h"

namespace mooncake {
namespace tent {

// Connection strings Workers::getEndpoint() derives from a segment snapshot
// for one remote NIC.
struct PeerAddress {
    std::string peer_name;  // MakeNicPath(nicPathServerName(), dev name)
    std::string target_seg_name;
    std::string target_dev_name;
    std::string rpc_server_addr;  // empty for LOCAL_SEGMENT_ID
};

// Small direct-mapped cache of PeerAddress, one per worker thread.
//
// An entry is valid only for the exact snapshot it was built from. It keeps
// a weak_ptr and compares owners, so a refreshed snapshot always misses, even
// one allocated at the same address, and the cache never extends a
// snapshot's lifetime. Callers still go through the endpoint store on every
// lookup, so eviction, removal and reconnects behave as before.
class PeerAddressCache {
   public:
    static constexpr size_t kSlots = 16;

    const PeerAddress* find(SegmentID segment_id, int device_id,
                            const SegmentDescRef& snapshot) const {
        const Slot& slot = slots_[index(segment_id, device_id)];
        if (!snapshot || slot.device_id != device_id ||
            slot.segment_id != segment_id ||
            !sameOwner(slot.snapshot, snapshot)) {
            return nullptr;
        }
        return &slot.address;
    }

    // The returned reference stays valid until the next store() that maps
    // to the same slot.
    const PeerAddress& store(SegmentID segment_id, int device_id,
                             const SegmentDescRef& snapshot,
                             PeerAddress address) {
        Slot& slot = slots_[index(segment_id, device_id)];
        slot.segment_id = segment_id;
        slot.device_id = device_id;
        slot.snapshot = snapshot;
        slot.address = std::move(address);
        return slot.address;
    }

   private:
    struct Slot {
        SegmentID segment_id = 0;
        int device_id = -1;
        std::weak_ptr<SegmentDesc> snapshot;
        PeerAddress address;
    };

    static size_t index(SegmentID segment_id, int device_id) {
        return static_cast<size_t>(segment_id * 31u +
                                   static_cast<unsigned>(device_id)) %
               kSlots;
    }

    static bool sameOwner(const std::weak_ptr<SegmentDesc>& cached,
                          const SegmentDescRef& current) {
        return !cached.owner_before(current) && !current.owner_before(cached);
    }

    std::array<Slot, kSlots> slots_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_PEER_ADDRESS_CACHE_H
