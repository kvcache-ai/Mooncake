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

#ifndef TEBENCH_PCI_NUMA_H
#define TEBENCH_PCI_NUMA_H

#include <fstream>
#include <string>

namespace mooncake {
namespace tent {

// A different root lets tests exercise the same lookup without PCI hardware.
inline int getNumaNodeFromPciDevice(
    const std::string& pci_bdf,
    const std::string& sysfs_root = "/sys/bus/pci/devices") {
    std::ifstream numa_file(sysfs_root + "/" + pci_bdf + "/numa_node");
    if (!numa_file.is_open()) return -1;
    int numa_node = -1;
    numa_file >> numa_node;
    if (numa_file.fail()) return -1;
    return numa_node;
}

}  // namespace tent
}  // namespace mooncake

#endif  // TEBENCH_PCI_NUMA_H
