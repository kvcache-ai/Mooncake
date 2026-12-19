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

#ifndef TEBENCH_COLD_PATH_H
#define TEBENCH_COLD_PATH_H

#include <cstdint>
#include <cstdio>
#include <string>
#include <utility>
#include <vector>

namespace mooncake {
namespace tent {

class ColdPhases {
   public:
    void add(const std::string& name, double value) {
        values_.emplace_back(name, value);
    }

    void addNs(const std::string& name, uint64_t ns) {
        add(name, static_cast<double>(ns) / 1000.0);
    }

    std::string line(const std::string& role) const {
        std::string out = "[cold] role=" + role;
        char value[64];
        for (const auto& [name, v] : values_) {
            std::snprintf(value, sizeof(value), "%.1f", v);
            out += " " + name + "=" + value;
        }
        return out;
    }

    void clear() { values_.clear(); }

   private:
    std::vector<std::pair<std::string, double>> values_;
};

inline ColdPhases& coldPhases() {
    static ColdPhases phases;
    return phases;
}

}  // namespace tent
}  // namespace mooncake

#endif  // TEBENCH_COLD_PATH_H
