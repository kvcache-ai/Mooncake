#pragma once

namespace mooncake {

// Memory that peers access, such as a Store segment. It comes from the local
// exported device under the OBMM backend and from local DRAM otherwise.
void* ub_allocate_memory(size_t alignment, size_t total_size);

// Memory that only this process accesses, such as Store's local buffer. It is
// local DRAM under every backend. Release it with ub_free_memory().
void* ub_allocate_local_memory(size_t alignment, size_t total_size);

void ub_free_memory(void* ptr);

bool ub_is_store_memory(void* addr, size_t length);

}  // namespace mooncake
