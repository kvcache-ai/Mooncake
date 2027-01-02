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

#include "tent/transport/rdma/worker_placement.h"

#include <numa.h>

#include <algorithm>
#include <fstream>
#include <mutex>
#include <string>
#include <utility>

#include "tent/common/utils/os.h"

namespace mooncake {
namespace tent {

namespace {

struct Socket {
    int id;
    std::vector<int> nodes;
};

std::vector<Socket> groupNodesBySocket(const std::vector<NumaNode>& nodes) {
    std::vector<Socket> sockets;
    for (const auto& node : nodes) {
        auto socket = std::find_if(
            sockets.begin(), sockets.end(),
            [&](const Socket& known) { return known.id == node.socket; });
        if (socket == sockets.end())
            socket = sockets.insert(sockets.end(), {node.socket, {}});
        socket->nodes.push_back(node.id);
    }
    return sockets;
}

int readSocketOfCpu(int cpu) {
    std::ifstream file("/sys/devices/system/cpu/cpu" + std::to_string(cpu) +
                       "/topology/physical_package_id");
    int socket = kUnknownSocket;
    return file >> socket ? socket : kUnknownSocket;
}

}  // namespace

CpuTopology readCpuTopology() {
    CpuTopology topology;
    if (numa_available() < 0) return topology;

    const int num_cpus = numa_num_possible_cpus();
    topology.socket_of_cpu.assign(num_cpus, kUnknownSocket);
    bitmask* node_cpus = numa_allocate_cpumask();
    for (int node = 0; node < numa_num_configured_nodes(); ++node) {
        {
            std::lock_guard<std::mutex> guard(numaNodeCpuCacheMutex());
            if (numa_node_to_cpus(node, node_cpus) != 0) continue;
        }
        int node_socket = kUnknownSocket;
        bool has_allowed_cpu = false;
        for (int cpu = 0; cpu < num_cpus; ++cpu) {
            if (!numa_bitmask_isbitset(node_cpus, cpu)) continue;
            if (node_socket == kUnknownSocket)
                node_socket = readSocketOfCpu(cpu);
            topology.socket_of_cpu[cpu] = node_socket;
            has_allowed_cpu |= numa_bitmask_isbitset(numa_all_cpus_ptr, cpu);
        }
        if (has_allowed_cpu)
            topology.nodes_with_allowed_cpus.push_back({node, node_socket});
    }
    numa_free_cpumask(node_cpus);
    return topology;
}

WorkerPlacement::WorkerPlacement(int num_workers, CpuTopology topology)
    : socket_of_cpu_(std::move(topology.socket_of_cpu)) {
    auto sockets = groupNodesBySocket(topology.nodes_with_allowed_cpus);
    if (sockets.empty()) sockets.push_back({kUnknownSocket, {0}});

    for (int worker = 0; worker < num_workers; ++worker) {
        const size_t turn = worker / sockets.size();
        const auto& socket = sockets[worker % sockets.size()];
        node_of_worker_.push_back(socket.nodes[turn % socket.nodes.size()]);
        all_workers_.push_back(worker);
        workers_on_socket_[socket.id].push_back(worker);
    }
}

int WorkerPlacement::socketOfCpu(int cpu) const {
    if (cpu < 0 || cpu >= static_cast<int>(socket_of_cpu_.size()))
        return kUnknownSocket;
    return socket_of_cpu_[cpu];
}

const std::vector<int>& WorkerPlacement::workersForSocket(int socket) const {
    if (socket == kUnknownSocket) return all_workers_;
    const auto workers = workers_on_socket_.find(socket);
    return workers == workers_on_socket_.end() ? all_workers_ : workers->second;
}

}  // namespace tent
}  // namespace mooncake
