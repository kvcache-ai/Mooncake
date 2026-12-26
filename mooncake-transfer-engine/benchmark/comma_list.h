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

#ifndef TEBENCH_COMMA_LIST_H
#define TEBENCH_COMMA_LIST_H

#include <sstream>
#include <string>
#include <vector>

#include "char_util.h"

namespace mooncake::tent {
namespace detail {

inline std::vector<std::string> splitCommaList(const std::string& value,
                                               const char* whitespace) {
    std::vector<std::string> result;
    std::istringstream input(value);
    std::string token;
    while (std::getline(input, token, ',')) {
        const auto begin = token.find_first_not_of(whitespace);
        if (begin == std::string::npos) continue;
        const auto end = token.find_last_not_of(whitespace);
        result.emplace_back(token, begin, end - begin + 1);
    }
    return result;
}

}  // namespace detail

inline std::vector<std::string> splitCommaSeparated(const std::string& value) {
    return detail::splitCommaList(value, " \t\r\n");
}

// Segment types are case-insensitive and trim only spaces and tabs.
static inline std::vector<std::string> parseSegTypeMix(const std::string& mix) {
    auto types = detail::splitCommaList(mix, " \t");
    for (auto& type : types) {
        for (auto& c : type) c = to_lower(c);
    }
    return types;
}

}  // namespace mooncake::tent

#endif  // TEBENCH_COMMA_LIST_H
