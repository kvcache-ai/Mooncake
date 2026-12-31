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

#ifndef SUNRISE_H
#define SUNRISE_H

#include "tent/common/config.h"
#include "tent/runtime/platform.h"

namespace mooncake {
namespace tent {

struct SegmentDesc;
struct BufferDesc;

class SunrisePlatform : public Platform {
   public:
    SunrisePlatform(std::shared_ptr<Config> config)
        : Platform(std::move(config)) {}

    virtual ~SunrisePlatform() {}

    virtual Status probe(std::vector<Topology::NicEntry>& nic_list,
                         std::vector<Topology::MemEntry>& mem_list);

    virtual Status allocate(void** pptr, size_t size, MemoryOptions& options);

    virtual Status free(void* ptr, size_t size);
    static Status freeDevice(void* ptr, int device);

    virtual Status copy(void* dst, void* src, size_t length);

    virtual MemoryType getMemoryType(void* addr);

    static bool isActive() {
        static const bool active = Platform::getLoader().type() == "sunrise";
        return active;
    }
    static bool supportsDmabuf();
    static Status resolveRegistration(BufferDesc& desc,
                                      const std::string& requested,
                                      const SegmentDesc& local);
    static MemoryType sourceMemoryType(SegmentDesc* local, const Request& req);
    static Status exportDeviceDmabuf(void* addr, size_t length, int device,
                                     DmabufExport& out);
    Status exportDmabuf(void* addr, size_t length, DmabufExport& out) override;

    virtual const std::vector<RangeLocation> getLocation(
        void* start, size_t len, bool skip_prefault = false);

    virtual const std::string type() const { return "sunrise"; }
};

}  // namespace tent
}  // namespace mooncake

#endif  // SUNRISE_H
