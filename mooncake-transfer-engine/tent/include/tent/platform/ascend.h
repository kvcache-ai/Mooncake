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

#ifndef CANN_H
#define CANN_H

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
#include <acl/acl.h>
#endif

#include "tent/runtime/platform.h"
#include "tent/common/config.h"

namespace mooncake {
namespace tent {

class AscendPlatform : public Platform {
   public:
    AscendPlatform(std::shared_ptr<Config> config)
        : Platform(std::move(config)) {}

    virtual ~AscendPlatform() {}

    virtual Status probe(std::vector<Topology::NicEntry> &nic_list,
                         std::vector<Topology::MemEntry> &mem_list);

    virtual Status allocate(void **pptr, size_t size, MemoryOptions &options);

    virtual Status free(void *ptr, size_t size);

    virtual Status copy(void *dst, void *src, size_t length);

    virtual MemoryType getMemoryType(void *addr) { return MTYPE_CUDA; }

    virtual const std::vector<RangeLocation> getLocation(
        void *start, size_t len, bool skip_prefault = false);

    std::vector<RangeLocation> getLocation(void *start, size_t len,
                                           bool skip_prefault,
                                           const std::string &location);

    virtual const std::string type() const { return "ascend"; }
};

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT)
// Validate an ACL stream without enqueueing device work.
Status validateAclStreamForWait(aclrtStream stream);

// Enqueue device-side waits on the caller's non-capturing stream.
Status enqueueStreamWaitOnEvents(aclrtStream stream, const aclrtEvent *events,
                                 size_t count);
#endif

}  // namespace tent
}  // namespace mooncake

#endif  // CANN_H
