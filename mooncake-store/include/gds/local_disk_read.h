#pragma once

#include <fstream>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {

// Metadata only. The owner retains the backing extents until completion.
struct LocalDiskReadRecord {
    std::string key;
    uint64_t offset = 0;
    uint32_t size = 0;
};
YLT_REFL(LocalDiskReadRecord, key, offset, size);

struct LocalDiskReadLease {
    UUID id{};
    std::string host_boot_id;
    uint64_t device = 0;
    uint64_t inode = 0;
    std::vector<LocalDiskReadRecord> records;
};
YLT_REFL(LocalDiskReadLease, id, host_boot_id, device, inode, records);

// A boot identity plus fstat identity is required: dev/inode numbers alone
// can coincide on unrelated hosts. An unavailable identity disables the path.
inline const std::string& LocalHostBootId() {
    static const std::string id = [] {
        std::ifstream input("/proc/sys/kernel/random/boot_id");
        std::string result;
        input >> result;
        return result;
    }();
    return id;
}

}  // namespace mooncake
