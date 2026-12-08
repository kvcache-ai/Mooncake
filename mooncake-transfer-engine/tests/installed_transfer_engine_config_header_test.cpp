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

// Compiled by installed_transfer_engine_config_header_test against the
// installed headers only: transfer_engine_config.h must compile on its own and
// must not bring in config.h or <infiniband/verbs.h> (#6048).
#include "transfer_engine_config.h"

#ifdef CONFIG_H
#error "transfer_engine_config.h includes config.h"
#endif
#ifdef INFINIBAND_VERBS_H
#error "transfer_engine_config.h includes <infiniband/verbs.h>"
#endif

int main() {
    mooncake::TransferEngineConfig config;
    config.auto_discover.enabled = true;
    config.whitelist_filters.push_back("mlx5_0");
    config.rdma_notify_enabled = false;
    return config.rdma_notify_recv_count == 64 ? 0 : 1;
}
