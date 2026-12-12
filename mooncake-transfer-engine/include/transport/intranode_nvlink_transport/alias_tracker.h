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

#ifndef INTRANODE_NVLINK_ALIAS_TRACKER_H_
#define INTRANODE_NVLINK_ALIAS_TRACKER_H_

#include <cstddef>
#include <cstdint>
#include <unordered_map>

namespace mooncake {

// Tracks sub-allocation aliases mapped onto a shared cudaMalloc base address.
// Callers must serialize all operations under register_mutex_.
class SubAllocationAliasTracker {
   public:
    enum class RegisterAction {
        kDuplicateAlias,
        kReuseBase,
        kExportBase,
    };

    enum class UnregisterAction {
        kNotRegistered,
        kKeepBase,
        kRemoveBase,
    };

    RegisterAction beginRegister(uint64_t alias_addr, uint64_t base_addr) {
        if (!alias_to_base_.emplace(alias_addr, base_addr).second) {
            return RegisterAction::kDuplicateAlias;
        }
        auto it = base_refs_.find(base_addr);
        if (it != base_refs_.end()) {
            ++it->second;
            return RegisterAction::kReuseBase;
        }
        return RegisterAction::kExportBase;
    }

    void commitExport(uint64_t base_addr) { base_refs_[base_addr] = 1; }

    void rollbackExport(uint64_t alias_addr) {
        alias_to_base_.erase(alias_addr);
    }

    UnregisterAction unregister(uint64_t alias_addr, uint64_t& base_out) {
        auto alias_it = alias_to_base_.find(alias_addr);
        if (alias_it == alias_to_base_.end()) {
            return UnregisterAction::kNotRegistered;
        }
        uint64_t base = alias_it->second;
        alias_to_base_.erase(alias_it);
        base_out = base;
        auto ref_it = base_refs_.find(base);
        if (ref_it != base_refs_.end() && --ref_it->second > 0) {
            return UnregisterAction::kKeepBase;
        }
        if (ref_it != base_refs_.end()) {
            base_refs_.erase(ref_it);
        }
        return UnregisterAction::kRemoveBase;
    }

    size_t aliasCount() const { return alias_to_base_.size(); }
    size_t baseCount() const { return base_refs_.size(); }

   private:
    std::unordered_map<uint64_t, uint64_t> alias_to_base_;
    std::unordered_map<uint64_t, size_t> base_refs_;
};

}  // namespace mooncake

#endif  // INTRANODE_NVLINK_ALIAS_TRACKER_H_
