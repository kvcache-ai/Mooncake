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

// Per-engine configuration (#6048). None of these tests needs an RDMA device:
// the engines use P2PHANDSHAKE and the TCP transport.

#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "config.h"
#include "error.h"
#include "multi_transport.h"
#include "topology.h"
#include "transfer_engine.h"
#include "transfer_engine_config.h"
#include "transfer_metadata.h"
#include "transport/transport.h"
#ifdef USE_TENT
#include "tent/common/config.h"
#endif

using namespace mooncake;

namespace mooncake {
class TransferEngineImplTestPeer {
   public:
#ifdef USE_TENT
    static std::shared_ptr<tent::Config> buildTentConfig(
        const TransferEngine& engine) {
        return engine.buildTentConfig(P2PHANDSHAKE, "config-test");
    }
#endif
};
}  // namespace mooncake

namespace {

using Peer = TransferEngineImplTestPeer;

// Restores the whole process-wide configuration when the test ends, so that
// later tests in this binary see the values they would have seen otherwise.
class ScopedGlobalConfig {
   public:
    ScopedGlobalConfig() : saved_(globalConfig()) {}
    ~ScopedGlobalConfig() { globalConfig() = saved_; }

   private:
    GlobalConfig saved_;
};

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* old_value = std::getenv(name);
        if (old_value) old_value_ = old_value;
        if (value)
            setenv(name, value, 1);
        else
            unsetenv(name);
    }
    ~ScopedEnvVar() {
        if (old_value_)
            setenv(name_.c_str(), old_value_->c_str(), 1);
        else
            unsetenv(name_.c_str());
    }

   private:
    std::string name_;
    std::optional<std::string> old_value_;
};

// init() with only the TCP transport, which needs no device. The engines
// here keep auto-discovery off, so init() installs nothing by itself.
int initTcp(TransferEngine& engine) {
    int rc = engine.init(P2PHANDSHAKE, "127.0.0.1:0");
    if (rc) return rc;
    return engine.installTransport("tcp", nullptr) ? 0 : -1;
}

std::shared_ptr<const TransferEngineConfig> tcpConfig(TransferEngine& engine) {
    return engine.getTransport("tcp")->engineConfig();
}

// The six notification settings of `config` are those of `global`.
void expectNotifySettingsOf(const GlobalConfig& global,
                            const TransferEngineConfig& config) {
    EXPECT_EQ(config.rdma_notify_enabled, global.rdma_notify_enabled);
    EXPECT_EQ(config.rdma_notify_recv_count, global.rdma_notify_recv_count);
    EXPECT_EQ(config.rdma_notify_buffer_size, global.rdma_notify_buffer_size);
    EXPECT_EQ(config.rdma_notify_max_pending_sends,
              global.rdma_notify_max_pending_sends);
    EXPECT_EQ(config.rdma_notify_oob_fallback, global.rdma_notify_oob_fallback);
    EXPECT_EQ(config.rdma_notify_connect_timeout_ms,
              global.rdma_notify_connect_timeout_ms);
}

// Gives every notification setting of globalConfig() a value other than the
// one it has, so that a check against it cannot pass on defaults.
void changeNotifySettings(GlobalConfig& global) {
    global.rdma_notify_enabled = !global.rdma_notify_enabled;
    global.rdma_notify_recv_count += 3;
    global.rdma_notify_buffer_size *= 2;
    global.rdma_notify_max_pending_sends += 5;
    global.rdma_notify_oob_fallback = !global.rdma_notify_oob_fallback;
    global.rdma_notify_connect_timeout_ms += 7;
}

// A transport outside any engine, as transport tests build them. Only
// setEngineConfig() and engineConfig() are used.
class StandaloneTransport : public Transport {
   public:
    Status submitTransfer(BatchID,
                          const std::vector<TransferRequest>&) override {
        return Status::OK();
    }

    Status submitTransferTask(const std::vector<TransferTask*>&) override {
        return Status::OK();
    }

    Status getTransferStatus(BatchID, size_t, TransferStatus&) override {
        return Status::OK();
    }

   private:
    int registerLocalMemory(void*, size_t, const std::string&, bool,
                            bool) override {
        return 0;
    }
    int unregisterLocalMemory(void*, bool) override { return 0; }
    int registerLocalMemoryBatch(const std::vector<BufferEntry>&,
                                 const std::string&) override {
        return 0;
    }
    int unregisterLocalMemoryBatch(const std::vector<void*>&) override {
        return 0;
    }
    const char* getName() const override { return "standalone"; }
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

TEST(TransferEngineConfigTest, ExplicitConfigIgnoresLaterGlobalChanges) {
    ScopedGlobalConfig restore;
    auto config = TransferEngineConfig::FromEnvironment();
    // Every notification setting differs from globalConfig(), so a setting
    // that does not travel from the engine's configuration to the transports
    // shows up below.
    config.rdma_notify_enabled = !globalConfig().rdma_notify_enabled;
    config.rdma_notify_recv_count = globalConfig().rdma_notify_recv_count + 3;
    config.rdma_notify_buffer_size = globalConfig().rdma_notify_buffer_size * 2;
    config.rdma_notify_max_pending_sends =
        globalConfig().rdma_notify_max_pending_sends + 5;
    config.rdma_notify_oob_fallback = false;
    config.rdma_notify_connect_timeout_ms = 4321;
    TransferEngine engine(config);

    globalConfig().rdma_notify_oob_fallback = true;
    globalConfig().rdma_notify_connect_timeout_ms = 1;
    EXPECT_FALSE(engine.config().rdma_notify_oob_fallback);
    EXPECT_EQ(engine.config().rdma_notify_connect_timeout_ms, 4321u);

    ASSERT_EQ(initTcp(engine), 0);
    globalConfig().rdma_notify_connect_timeout_ms = 2;
    EXPECT_FALSE(engine.config().rdma_notify_oob_fallback);
    EXPECT_EQ(engine.config().rdma_notify_connect_timeout_ms, 4321u);
    // The transports get the engine's configuration, not globalConfig():
    // all six notification settings.
    const auto seen = tcpConfig(engine);
    EXPECT_EQ(seen->rdma_notify_enabled, config.rdma_notify_enabled);
    EXPECT_EQ(seen->rdma_notify_recv_count, config.rdma_notify_recv_count);
    EXPECT_EQ(seen->rdma_notify_buffer_size, config.rdma_notify_buffer_size);
    EXPECT_EQ(seen->rdma_notify_max_pending_sends,
              config.rdma_notify_max_pending_sends);
    EXPECT_FALSE(seen->rdma_notify_oob_fallback);
    EXPECT_EQ(seen->rdma_notify_connect_timeout_ms, 4321u);
}

// The behavior change of #6048: after init() an engine built with the existing
// constructors no longer follows globalConfig().
TEST(TransferEngineConfigTest, GlobalChangeAfterInitDoesNotReachEngine) {
    ScopedGlobalConfig restore;
    globalConfig().rdma_notify_oob_fallback = true;
    TransferEngine engine(/*auto_discover=*/false);
    ASSERT_EQ(initTcp(engine), 0);
    const TransferEngineConfig frozen = engine.config();

    globalConfig().rdma_notify_oob_fallback = false;
    globalConfig().rdma_notify_enabled = !globalConfig().rdma_notify_enabled;
    EXPECT_TRUE(engine.config().rdma_notify_oob_fallback);
    EXPECT_EQ(engine.config().rdma_notify_enabled, frozen.rdma_notify_enabled);
    EXPECT_TRUE(tcpConfig(engine)->rdma_notify_oob_fallback);
    EXPECT_EQ(tcpConfig(engine)->rdma_notify_enabled,
              frozen.rdma_notify_enabled);
}

TEST(TransferEngineConfigTest, SettersBeforeInitApply) {
    TransferEngine engine(/*auto_discover=*/false);
    engine.setAutoDiscover(
        AutoDiscoverConfig{.enabled = false, .protocol = "tcp"});
    engine.setWhitelistFilters({"mlx5_config_test"});

    const TransferEngineConfig pending = engine.config();
    EXPECT_FALSE(pending.auto_discover.enabled);
    EXPECT_EQ(pending.auto_discover.protocol, "tcp");
    EXPECT_EQ(pending.whitelist_filters,
              std::vector<std::string>{"mlx5_config_test"});

    ASSERT_EQ(initTcp(engine), 0);
    EXPECT_EQ(engine.config().auto_discover.protocol, "tcp");
    EXPECT_EQ(engine.config().whitelist_filters,
              std::vector<std::string>{"mlx5_config_test"});
}

// After a successful init(), setAutoDiscover() and setWhitelistFilters()
// change nothing the engine uses: config() stays the configuration init()
// fixed.
TEST(TransferEngineConfigTest, SettersAfterInit) {
    TransferEngine engine(/*auto_discover=*/false);
    ASSERT_EQ(initTcp(engine), 0);
    const TransferEngineConfig frozen = engine.config();

    engine.setAutoDiscover(
        AutoDiscoverConfig{.enabled = true, .protocol = "rdma"});
    engine.setWhitelistFilters({"mlx5_after_init"});

    EXPECT_EQ(engine.config().auto_discover.enabled,
              frozen.auto_discover.enabled);
    EXPECT_EQ(engine.config().auto_discover.protocol,
              frozen.auto_discover.protocol);
    EXPECT_EQ(engine.config().whitelist_filters, frozen.whitelist_filters);
}

// Before init(), an engine built with an existing constructor reports the
// current globalConfig() every time, with the setters applied. init() takes
// globalConfig() as it is when init() starts, hands that to the transports,
// and fixes it.
TEST(TransferEngineConfigTest, ConfigBeforeInitOnLegacyCtor) {
    ScopedGlobalConfig restore;
    TransferEngine engine(/*auto_discover=*/false);
    globalConfig().rdma_notify_oob_fallback = false;
    EXPECT_FALSE(engine.config().rdma_notify_oob_fallback);
    globalConfig().rdma_notify_oob_fallback = true;
    EXPECT_TRUE(engine.config().rdma_notify_oob_fallback);
    engine.setAutoDiscover(
        AutoDiscoverConfig{.enabled = false, .protocol = "tcp"});
    EXPECT_EQ(engine.config().auto_discover.protocol, "tcp");

    globalConfig().rdma_notify_connect_timeout_ms = 2468;
    ASSERT_EQ(initTcp(engine), 0);
    EXPECT_EQ(engine.config().rdma_notify_connect_timeout_ms, 2468u);
    EXPECT_TRUE(tcpConfig(engine)->rdma_notify_oob_fallback);
    EXPECT_EQ(tcpConfig(engine)->rdma_notify_connect_timeout_ms, 2468u);

    globalConfig().rdma_notify_oob_fallback = false;
    engine.setAutoDiscover(
        AutoDiscoverConfig{.enabled = false, .protocol = "rdma"});
    EXPECT_TRUE(engine.config().rdma_notify_oob_fallback);
    EXPECT_EQ(engine.config().auto_discover.protocol, "tcp");
}

#if !defined(USE_UBSHMEM) && !defined(USE_ASCEND) && !defined(USE_ASCEND_DIRECT)
// An init() that fails after it fixed the configuration does not leave
// config() on that attempt: setters called afterwards show up, and the next
// init() uses them. init() fails here, as in transport_uint_test, because the
// whitelist matches no HCA of a custom topology.
TEST(TransferEngineConfigTest, FailedInitDoesNotFreezeTheConfig) {
    char path[] = "/tmp/mc_config_test_topo_XXXXXX";
    int fd = mkstemp(path);
    ASSERT_NE(fd, -1);
    const std::string json = R"({"cpu:0": [["mc_fake_0"], ["mc_fake_1"]]})";
    const ssize_t written = write(fd, json.data(), json.size());
    close(fd);
    ASSERT_EQ(written, static_cast<ssize_t>(json.size()));

    {
        ScopedEnvVar custom_topology("MC_CUSTOM_TOPO_JSON", path);
        ScopedEnvVar force_tcp("MC_FORCE_TCP", nullptr);
        ScopedEnvVar force_shm("MC_FORCE_SHM", nullptr);
        ScopedEnvVar force_hca("MC_FORCE_HCA", nullptr);
        auto config = TransferEngineConfig::FromEnvironment();
        config.auto_discover.enabled = true;
        config.whitelist_filters = {"mlx5_absent"};
        TransferEngine engine(config);
        EXPECT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"),
                  ERR_DEVICE_NOT_FOUND);

        engine.setAutoDiscover(false);
        engine.setWhitelistFilters({"mlx5_retry"});
        EXPECT_FALSE(engine.config().auto_discover.enabled);
        EXPECT_EQ(engine.config().whitelist_filters,
                  std::vector<std::string>{"mlx5_retry"});

        // The retry discovers nothing, so the whitelist no longer fails it.
        EXPECT_EQ(initTcp(engine), 0);
        EXPECT_FALSE(engine.config().auto_discover.enabled);
        EXPECT_EQ(engine.config().whitelist_filters,
                  std::vector<std::string>{"mlx5_retry"});
    }
    unlink(path);
}
#endif

// init() checks the four notification sizes against the ranges in
// TransferEngineConfig, those of the MC_RDMA_NOTIFY_* environment variables,
// before it fixes the configuration. A value outside fails init() with
// ERR_INVALID_ARGUMENT and fixes nothing: config() still shows the value and
// a setter still applies. A value on a bound is accepted. An engine built
// from a TransferEngineConfig has no setter for these sizes; the retry with a
// corrected value is in InvalidGlobalNotifySettingsFailLegacyInit.
TEST(TransferEngineConfigTest, InvalidNotifySettingsFailInit) {
    using C = TransferEngineConfig;
    struct Field {
        const char* name;
        void (*set)(C&, std::uint64_t);
        std::uint64_t (*get)(const C&);
        std::uint64_t min_value;
        std::uint64_t max_value;
    };
    const Field fields[] = {
        {"rdma_notify_recv_count",
         [](C& c, std::uint64_t v) { c.rdma_notify_recv_count = v; },
         [](const C& c) -> std::uint64_t { return c.rdma_notify_recv_count; },
         C::kMinRdmaNotifyRecvCount, C::kMaxRdmaNotifyRecvCount},
        {"rdma_notify_buffer_size",
         [](C& c, std::uint64_t v) { c.rdma_notify_buffer_size = v; },
         [](const C& c) -> std::uint64_t { return c.rdma_notify_buffer_size; },
         C::kMinRdmaNotifyBufferSize, C::kMaxRdmaNotifyBufferSize},
        {"rdma_notify_max_pending_sends",
         [](C& c, std::uint64_t v) { c.rdma_notify_max_pending_sends = v; },
         [](const C& c) -> std::uint64_t {
             return c.rdma_notify_max_pending_sends;
         },
         C::kMinRdmaNotifyMaxPendingSends, C::kMaxRdmaNotifyMaxPendingSends},
        {"rdma_notify_connect_timeout_ms",
         [](C& c, std::uint64_t v) {
             c.rdma_notify_connect_timeout_ms = static_cast<std::uint32_t>(v);
         },
         [](const C& c) -> std::uint64_t {
             return c.rdma_notify_connect_timeout_ms;
         },
         C::kMinRdmaNotifyConnectTimeoutMs, C::kMaxRdmaNotifyConnectTimeoutMs},
    };
    for (const Field& field : fields) {
        // Below the range (0 included) and above it.
        std::vector<std::uint64_t> invalid = {0, field.max_value + 1};
        if (field.min_value > 1) invalid.push_back(field.min_value - 1);
        for (const std::uint64_t value : invalid) {
            SCOPED_TRACE(std::string(field.name) + " = " +
                         std::to_string(value));
            auto config = C::FromEnvironment();
            field.set(config, value);
            TransferEngine engine(config);
            EXPECT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"),
                      ERR_INVALID_ARGUMENT);
            EXPECT_EQ(field.get(engine.config()), value);
            engine.setWhitelistFilters({"mlx5_after_failure"});
            EXPECT_EQ(engine.config().whitelist_filters,
                      std::vector<std::string>{"mlx5_after_failure"});
        }
        // Both bounds are allowed.
        for (const std::uint64_t value : {field.min_value, field.max_value}) {
            SCOPED_TRACE(std::string(field.name) + " = " +
                         std::to_string(value));
            auto config = C::FromEnvironment();
            field.set(config, value);
            TransferEngine engine(config);
            EXPECT_EQ(initTcp(engine), 0);
            EXPECT_EQ(field.get(engine.config()), value);
        }
    }
}

// An engine from a constructor without TransferEngineConfig takes the
// notification sizes from globalConfig() when init() starts, and init()
// checks them there. Only code that writes globalConfig() can put a value
// outside its range (the environment variables cannot). Once the value is
// corrected, the next init() of the same engine succeeds.
TEST(TransferEngineConfigTest, InvalidGlobalNotifySettingsFailLegacyInit) {
    ScopedGlobalConfig restore;
    using C = TransferEngineConfig;
    TransferEngine engine(/*auto_discover=*/false);
    const auto recv_count = globalConfig().rdma_notify_recv_count;
    globalConfig().rdma_notify_recv_count = 0;
    EXPECT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), ERR_INVALID_ARGUMENT);
    EXPECT_EQ(engine.config().rdma_notify_recv_count, 0u);

    globalConfig().rdma_notify_recv_count = recv_count;
    globalConfig().rdma_notify_connect_timeout_ms =
        C::kMaxRdmaNotifyConnectTimeoutMs + 1;
    EXPECT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0"), ERR_INVALID_ARGUMENT);

    globalConfig().rdma_notify_connect_timeout_ms =
        C::kMaxRdmaNotifyConnectTimeoutMs;
    ASSERT_EQ(initTcp(engine), 0);
    EXPECT_EQ(engine.config().rdma_notify_recv_count, recv_count);
    EXPECT_EQ(engine.config().rdma_notify_connect_timeout_ms,
              C::kMaxRdmaNotifyConnectTimeoutMs);
}

TEST(TransferEngineConfigTest, TwoEnginesKeepTheirOwnConfig) {
    auto first_config = TransferEngineConfig::FromEnvironment();
    first_config.whitelist_filters = {"mlx5_first"};
    first_config.auto_discover = {.enabled = false, .protocol = "tcp"};
    first_config.rdma_notify_oob_fallback = true;
    first_config.rdma_notify_connect_timeout_ms = 111;
    auto second_config = TransferEngineConfig::FromEnvironment();
    second_config.whitelist_filters = {"mlx5_second"};
    second_config.auto_discover = {.enabled = false, .protocol = "rdma"};
    second_config.rdma_notify_oob_fallback = false;
    second_config.rdma_notify_connect_timeout_ms = 222;

    TransferEngine first(first_config);
    TransferEngine second(second_config);
    ASSERT_EQ(initTcp(first), 0);
    ASSERT_EQ(initTcp(second), 0);

    EXPECT_EQ(first.config().whitelist_filters,
              std::vector<std::string>{"mlx5_first"});
    EXPECT_EQ(second.config().whitelist_filters,
              std::vector<std::string>{"mlx5_second"});
    EXPECT_EQ(first.config().auto_discover.protocol, "tcp");
    EXPECT_EQ(second.config().auto_discover.protocol, "rdma");
    EXPECT_TRUE(first.config().rdma_notify_oob_fallback);
    EXPECT_FALSE(second.config().rdma_notify_oob_fallback);
    EXPECT_EQ(tcpConfig(first)->rdma_notify_connect_timeout_ms, 111u);
    EXPECT_EQ(tcpConfig(second)->rdma_notify_connect_timeout_ms, 222u);
}

// Two engines with different configurations run init() at the same time.
// Meant for the ThreadSanitizer build as well. It does not cover a writer of
// globalConfig() on another thread; InitDoesNotReadDeviceLimits does.
TEST(TransferEngineConfigTest, ConcurrentInitWithDifferentConfigs) {
    constexpr int kEngines = 2;
    std::vector<std::unique_ptr<TransferEngine>> engines;
    for (int i = 0; i < kEngines; ++i) {
        auto config = TransferEngineConfig::FromEnvironment();
        config.rdma_notify_oob_fallback = (i == 0);
        config.rdma_notify_connect_timeout_ms = 1000 + i;
        config.whitelist_filters = {"mlx5_concurrent_" + std::to_string(i)};
        engines.push_back(std::make_unique<TransferEngine>(config));
    }
    std::atomic<int> ready{0};
    std::vector<int> rc(kEngines, -1);
    std::vector<std::thread> threads;
    for (int i = 0; i < kEngines; ++i)
        threads.emplace_back([&, i] {
            ready.fetch_add(1);
            while (ready.load() < kEngines) std::this_thread::yield();
            rc[i] = initTcp(*engines[i]);
        });
    for (auto& thread : threads) thread.join();

    for (int i = 0; i < kEngines; ++i) {
        ASSERT_EQ(rc[i], 0) << "engine " << i;
        EXPECT_EQ(engines[i]->config().rdma_notify_oob_fallback, i == 0);
        EXPECT_EQ(engines[i]->config().rdma_notify_connect_timeout_ms,
                  static_cast<uint32_t>(1000 + i));
        EXPECT_EQ(tcpConfig(*engines[i])->rdma_notify_connect_timeout_ms,
                  static_cast<uint32_t>(1000 + i));
        EXPECT_EQ(
            engines[i]->config().whitelist_filters,
            std::vector<std::string>{"mlx5_concurrent_" + std::to_string(i)});
    }
}

// Another engine opening an RDMA device lowers seven device limits in
// globalConfig() (updateGlobalConfig()). init() of a TCP-only engine must not
// read them, whichever constructor built the engine. Only meaningful under
// ThreadSanitizer: elsewhere this passes either way.
TEST(TransferEngineConfigTest, InitDoesNotReadDeviceLimits) {
    ScopedGlobalConfig restore;  // restored after the writer has stopped
    {
        // updateGlobalConfig() only lowers the limits, so start above every
        // value the writer reports; this happens before the writer starts.
        GlobalConfig& g = globalConfig();
        g.max_ep_per_ctx = g.num_cq_per_ctx = g.max_wr = g.max_recv_wr =
            g.max_sge = g.max_cqe = size_t{1} << 30;
        g.max_mr_size = uint64_t{1} << 50;
    }
    const size_t qp_per_ep = globalConfig().num_qp_per_ep;
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> rounds{0};
    std::thread writer([&] {
        for (uint64_t i = 1; !stop.load(std::memory_order_relaxed); ++i) {
            // A smaller device every round, so every round writes all seven
            // limits, as RdmaContext::openRdmaDevice() does.
            const int v = (1 << 29) - static_cast<int>(i % (1 << 28));
            ibv_device_attr attr{};
            attr.max_qp = static_cast<int>(v * qp_per_ep);
            attr.max_cq = attr.max_qp_wr = attr.max_sge = attr.max_cqe = v;
            attr.max_mr_size = (uint64_t{1} << 40) - i;
            updateGlobalConfig(attr);
            // A release the test thread never acquires, so it orders nothing
            // between the two threads; without it ThreadSanitizer missed the
            // race in some runs.
            rounds.fetch_add(1, std::memory_order_release);
        }
    });
    // Stops and joins the writer however the test leaves, before `restore`.
    struct StopWriter {
        std::atomic<bool>& stop;
        std::thread& writer;
        ~StopWriter() {
            stop.store(true, std::memory_order_relaxed);
            writer.join();
        }
    } stop_writer{stop, writer};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (rounds.load(std::memory_order_relaxed) == 0 &&
           std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_GT(rounds.load(std::memory_order_relaxed), 0u)
        << "the writer did not start";
    {
        TransferEngine legacy(/*auto_discover=*/false);
        TransferEngine configured{TransferEngineConfig{}};
        EXPECT_EQ(initTcp(legacy), 0);
        EXPECT_EQ(initTcp(configured), 0);
    }
}

// A transport without an engine, as transport tests build them, follows
// globalConfig() through TransferEngineConfig::FromEnvironment(); one given
// an engine's configuration returns exactly that object.
TEST(TransferEngineConfigTest, TransportOutsideAnEngineFollowsGlobalConfig) {
    ScopedGlobalConfig restore;
    StandaloneTransport transport;
    {
        SCOPED_TRACE("globalConfig() as loaded");
        const auto cfg = transport.engineConfig();
        ASSERT_NE(cfg, nullptr);
        expectNotifySettingsOf(globalConfig(), *cfg);
    }

    changeNotifySettings(globalConfig());
    {
        SCOPED_TRACE("globalConfig() changed afterwards");
        const auto cfg = transport.engineConfig();
        ASSERT_NE(cfg, nullptr);
        expectNotifySettingsOf(globalConfig(), *cfg);
    }

    const auto engine_config = std::make_shared<const TransferEngineConfig>();
    transport.setEngineConfig(engine_config);
    const auto cfg = transport.engineConfig();
    EXPECT_EQ(cfg.get(), engine_config.get());
}

// A MultiTransport built without a configuration, as transport tests build
// it, leaves the transports it installs on globalConfig().
TEST(TransferEngineConfigTest, MultiTransportWithoutConfigLeavesGlobalConfig) {
    ScopedGlobalConfig restore;
    changeNotifySettings(globalConfig());
    auto metadata = std::make_shared<TransferMetadata>(P2PHANDSHAKE);
    std::string local_name = "127.0.0.1:19000";
    MultiTransport transports(metadata, local_name);
    Transport* shm =
        transports.installTransport("shm", std::make_shared<Topology>());
    ASSERT_NE(shm, nullptr);
    const auto cfg = shm->engineConfig();
    ASSERT_NE(cfg, nullptr);
    expectNotifySettingsOf(globalConfig(), *cfg);
}

#ifdef USE_UBSHMEM
// A USE_UBSHMEM build installs the ubshmem transport instead of discovering
// devices, so config() reports auto-discovery off, before init() as well, for
// either kind of constructor.
TEST(TransferEngineConfigTest, UbshmemBuildReportsNoAutoDiscovery) {
    TransferEngineConfig config;
    config.auto_discover.enabled = true;
    TransferEngine configured(config);
    EXPECT_FALSE(configured.config().auto_discover.enabled);
    TransferEngine legacy(/*auto_discover=*/true);
    EXPECT_FALSE(legacy.config().auto_discover.enabled);
}
#endif

#ifdef USE_TENT
// TENT has its own configuration: the constructor keeps only the whitelist
// and notifications turned off, config() reports those two, and the TENT
// configuration gets both. Notifications on leave TENT's own setting.
TEST(TransferEngineConfigTest, TentKeepsWhitelistAndNotifySwitch) {
    ScopedEnvVar use_tent("MC_USE_TENT", "1");
    const char* notify_key = "transports/rdma/endpoint/enable_notifications";
    auto config = TransferEngineConfig::FromEnvironment();
    config.whitelist_filters = {"mlx5_tent"};
    config.rdma_notify_enabled = false;
    config.rdma_notify_oob_fallback =
        !TransferEngineConfig().rdma_notify_oob_fallback;
    TransferEngine engine(config);
    ASSERT_TRUE(engine.isUsingTent());
    EXPECT_EQ(engine.config().whitelist_filters,
              std::vector<std::string>{"mlx5_tent"});
    EXPECT_FALSE(engine.config().rdma_notify_enabled);
    EXPECT_EQ(engine.config().rdma_notify_oob_fallback,
              TransferEngineConfig().rdma_notify_oob_fallback);
    auto tent_config = Peer::buildTentConfig(engine);
    EXPECT_EQ(tent_config->getArray<std::string>("topology/rdma_whitelist"),
              std::vector<std::string>{"mlx5_tent"});
    EXPECT_FALSE(tent_config->get(notify_key, true));

    config.rdma_notify_enabled = true;
    TransferEngine notify_on(config);
    ASSERT_TRUE(notify_on.isUsingTent());
    EXPECT_TRUE(notify_on.config().rdma_notify_enabled);
    auto untouched = Peer::buildTentConfig(notify_on);
    EXPECT_FALSE(untouched->contains(notify_key));
}

// Under TENT, init() keeps the TENT instance only once it is up: after a
// failed init() setWhitelistFilters() still applies and the retry uses the
// new whitelist; after a successful init() it is refused. The first init()
// fails at once: MC_TENT_CONF sets rpc_server_threads to 0, outside the range
// TENT accepts, so the TENT instance does not come up.
TEST(TransferEngineConfigTest, TentFailedInitKeepsWhitelistSettable) {
    ScopedEnvVar use_tent("MC_USE_TENT", "1");
    auto config = TransferEngineConfig::FromEnvironment();
    config.whitelist_filters = {"mlx5_a"};
    TransferEngine engine(config);
    ASSERT_TRUE(engine.isUsingTent());
    {
        ScopedEnvVar bad_conf("MC_TENT_CONF", R"({"rpc_server_threads": 0})");
        EXPECT_NE(
            engine.init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0, "tcp"), 0);
    }

    engine.setWhitelistFilters({"mlx5_b"});
    EXPECT_EQ(engine.config().whitelist_filters,
              std::vector<std::string>{"mlx5_b"});

    ASSERT_EQ(engine.init(P2PHANDSHAKE, "127.0.0.1:0", "127.0.0.1", 0, "tcp"),
              0);
    EXPECT_EQ(engine.config().whitelist_filters,
              std::vector<std::string>{"mlx5_b"});
    engine.setWhitelistFilters({"mlx5_c"});
    EXPECT_EQ(engine.config().whitelist_filters,
              std::vector<std::string>{"mlx5_b"});
}
#endif
