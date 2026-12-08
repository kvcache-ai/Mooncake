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

// Per-engine configuration (#6048). None of these tests needs an RDMA device.

#include <gtest/gtest.h>

#include "config.h"
#include "transfer_engine.h"
#include "transfer_engine_config.h"

using namespace mooncake;

namespace {

// Restores the whole process-wide configuration when the test ends, so that
// later tests in this binary see the values they would have seen otherwise.
class ScopedGlobalConfig {
   public:
    ScopedGlobalConfig() : saved_(globalConfig()) {}
    ~ScopedGlobalConfig() { globalConfig() = saved_; }

   private:
    GlobalConfig saved_;
};

}  // namespace

// A default-constructed TransferEngineConfig has the built-in defaults of the
// process-wide configuration, whatever the environment says.
TEST(TransferEngineConfigTest, DefaultsMatchGlobalConfig) {
    const TransferEngineConfig config;
    const GlobalConfig defaults;
    EXPECT_EQ(config.rdma_notify_enabled, defaults.rdma_notify_enabled);
    EXPECT_EQ(config.rdma_notify_recv_count, defaults.rdma_notify_recv_count);
    EXPECT_EQ(config.rdma_notify_buffer_size, defaults.rdma_notify_buffer_size);
    EXPECT_EQ(config.rdma_notify_max_pending_sends,
              defaults.rdma_notify_max_pending_sends);
    EXPECT_EQ(config.rdma_notify_oob_fallback,
              defaults.rdma_notify_oob_fallback);
    EXPECT_EQ(config.rdma_notify_connect_timeout_ms,
              defaults.rdma_notify_connect_timeout_ms);
    EXPECT_FALSE(config.auto_discover.enabled);
    EXPECT_TRUE(config.auto_discover.protocol.empty());
    EXPECT_TRUE(config.whitelist_filters.empty());
}

TEST(TransferEngineConfigTest, FromEnvironmentCopiesGlobal) {
    ScopedGlobalConfig restore;
    auto& global = globalConfig();
    // Values that differ from the defaults, so that a default-constructed
    // TransferEngineConfig would not pass.
    global.rdma_notify_enabled = !GlobalConfig().rdma_notify_enabled;
    global.rdma_notify_recv_count = 7;
    global.rdma_notify_buffer_size = 8192;
    global.rdma_notify_max_pending_sends = 5;
    global.rdma_notify_oob_fallback = !GlobalConfig().rdma_notify_oob_fallback;
    global.rdma_notify_connect_timeout_ms = 1234;

    const TransferEngineConfig config = TransferEngineConfig::FromEnvironment();

    EXPECT_EQ(config.rdma_notify_enabled, global.rdma_notify_enabled);
    EXPECT_EQ(config.rdma_notify_recv_count, 7u);
    EXPECT_EQ(config.rdma_notify_buffer_size, 8192u);
    EXPECT_EQ(config.rdma_notify_max_pending_sends, 5u);
    EXPECT_EQ(config.rdma_notify_oob_fallback, global.rdma_notify_oob_fallback);
    EXPECT_EQ(config.rdma_notify_connect_timeout_ms, 1234u);
    // Auto-discovery and the whitelist are not part of globalConfig().
    EXPECT_FALSE(config.auto_discover.enabled);
    EXPECT_TRUE(config.auto_discover.protocol.empty());
    EXPECT_TRUE(config.whitelist_filters.empty());
}
