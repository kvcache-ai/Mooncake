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

#ifndef TENT_WORKER_PLACEMENT_H
#define TENT_WORKER_PLACEMENT_H

#include <unordered_map>
#include <vector>

namespace mooncake {
namespace tent {

constexpr int kUnknownSocket = -1;

struct NumaNode {
    int id;
    int socket;
};

struct CpuTopology {
    std::vector<NumaNode> nodes_with_allowed_cpus;
    std::vector<int> socket_of_cpu;
};

CpuTopology readCpuTopology();

class WorkerPlacement {
   public:
    WorkerPlacement(int num_workers, CpuTopology topology);

    int nodeOfWorker(int worker) const { return node_of_worker_[worker]; }

    int socketOfCpu(int cpu) const;

    const std::vector<int>& workersForSocket(int socket) const;

   private:
    std::vector<int> socket_of_cpu_;
    std::vector<int> node_of_worker_;
    std::vector<int> all_workers_;
    std::unordered_map<int, std::vector<int>> workers_on_socket_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_WORKER_PLACEMENT_H
