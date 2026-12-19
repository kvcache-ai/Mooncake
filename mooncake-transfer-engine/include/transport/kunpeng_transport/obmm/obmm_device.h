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

// OBMM device helpers shared by ObmmContext and ub_allocator, which are built
// into separate objects; everything here is inline for that reason.

#ifndef OBMM_DEVICE_H
#define OBMM_DEVICE_H

#include <fcntl.h>
#include <glog/logging.h>
#include <unistd.h>

#include <cctype>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <limits>
#include <optional>
#include <string>

namespace mooncake {
namespace obmm {

// MC_UB_BACKEND=obmm selects the OBMM backend of UbTransport.
inline bool backendSelected() {
    const char* backend = std::getenv("MC_UB_BACKEND");
    return backend != nullptr && std::strcmp(backend, "obmm") == 0;
}

// The local exported device, from MC_UB_OBMM_DEV_PATH; empty when unset.
inline std::string exportedDevicePath() {
    const char* path = std::getenv("MC_UB_OBMM_DEV_PATH");
    return path ? std::string(path) : std::string();
}

inline std::optional<uint64_t> parseUnsigned(const std::string& text,
                                             int base) {
    if (text.empty()) return std::nullopt;
    const char* begin = text.c_str();
    while (std::isspace(static_cast<unsigned char>(*begin))) ++begin;
    // strtoull() accepts a leading minus sign and wraps it into a huge
    // unsigned value. Configuration sizes and thread counts must not do that.
    if (*begin == '-') return std::nullopt;
    errno = 0;
    char* end = nullptr;
    unsigned long long value = std::strtoull(begin, &end, base);
    if (errno || end == begin) return std::nullopt;
    while (*end == ' ' || *end == '\n') ++end;
    if (*end != '\0') return std::nullopt;
    return static_cast<uint64_t>(value);
}

inline size_t envSize(const char* name, size_t fallback) {
    const char* value = std::getenv(name);
    if (!value || !*value) return fallback;
    auto parsed = parseUnsigned(value, 10);
    if (!parsed || *parsed > std::numeric_limits<size_t>::max()) {
        LOG(WARNING) << "OBMM: ignoring invalid " << name << "=" << value;
        return fallback;
    }
    return static_cast<size_t>(*parsed);
}

// Size of the open OBMM device: the hex `size` sysfs attribute, else the end
// offset of the node (also what a regular file used as a stand-in device
// reports). A size that cannot be probed must come from the deployment, and
// only for the exported device; a mirror is never sized by that override.
inline uint64_t probeDeviceSize(const std::string& path, int fd,
                                uint64_t override) {
    const auto slash = path.rfind('/');
    const std::string node =
        slash == std::string::npos ? path : path.substr(slash + 1);
    std::ifstream sysfs("/sys/devices/obmm/" + node + "/size");
    std::string text;
    if (sysfs && std::getline(sysfs, text)) {
        if (auto size = parseUnsigned(text, 16)) {
            return override && override < *size ? override : *size;
        }
    }
    off_t end = lseek(fd, 0, SEEK_END);
    if (end > 0) {
        const auto size = static_cast<uint64_t>(end);
        return override && override < size ? override : size;
    }
    return override;
}

// Every device is opened for a noncacheable (O_SYNC) mapping: peers reach it
// through noncacheable mirrors and OBMM keeps no cache coherence across
// nodes, so a cacheable mapping would need obmm_set_ownership() around every
// access.
inline int openDevice(const std::string& path) {
    return open(path.c_str(), O_RDWR | O_CLOEXEC | O_SYNC);
}

}  // namespace obmm
}  // namespace mooncake

#endif  // OBMM_DEVICE_H
