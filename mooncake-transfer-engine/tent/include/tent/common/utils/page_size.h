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

#ifndef TENT_PAGE_SIZE_H
#define TENT_PAGE_SIZE_H

#include <cstdint>

namespace mooncake {
namespace tent {

// Returns the size of the pages behind addr, for example 2 MiB for a hugetlb
// mapping. Returns the base page size if addr is not mapped or the size cannot
// be found out. Transparent huge pages count as base pages.
uint64_t detectPageSize(uint64_t addr);

// Whether a kernel release, as uname reports it ("6.11.0-rc3"), is new enough
// for the PROCMAP_QUERY ioctl, which Linux 6.11 added. detectPageSize() tries
// that ioctl only if the release of the running kernel is. Declared here for
// the test.
bool kernelReleaseHasProcmapQuery(const char *release);

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_PAGE_SIZE_H
