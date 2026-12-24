#include <gtest/gtest.h>
#include <infiniband/verbs.h>

#include <chrono>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "client/p2p_client_config.h"
#include "config.h"
#include "error.h"
#include "topology.h"
#include "transfer_engine.h"

#define private public
#include "client/p2p_client_service.h"
#undef private

namespace mooncake {
namespace {

// MC_TEST_DEVICE_NAME, or the first RDMA device the engine would accept: an
// active port with GID table entries.
std::string PickRdmaDevice() {
    const char* override_name = std::getenv("MC_TEST_DEVICE_NAME");
    if (override_name && *override_name) return override_name;
    int count = 0;
    ibv_device** list = ibv_get_device_list(&count);
    std::string name;
    for (int i = 0; list && i < count && name.empty(); ++i) {
        ibv_context* context = ibv_open_device(list[i]);
        if (!context) continue;
        ibv_device_attr attr{};
        if (ibv_query_device(context, &attr) == 0) {
            for (uint8_t port = 1; port <= attr.phys_port_cnt; ++port) {
                ibv_port_attr port_attr{};
                if (ibv_query_port(context, port, &port_attr) == 0 &&
                    port_attr.gid_tbl_len > 0 &&
                    port_attr.state == IBV_PORT_ACTIVE) {
                    name = ibv_get_device_name(list[i]);
                    break;
                }
            }
        }
        ibv_close_device(context);
    }
    if (list) ibv_free_device_list(list);
    return name;
}

// Sets a variable, or unsets it when value is null, and puts the previous
// state back on destruction.
class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* old_value = std::getenv(name)) old_value_ = old_value;
        if (value) {
            setenv(name, value, 1);
        } else {
            unsetenv(name);
        }
    }

    ~ScopedEnvVar() {
        if (old_value_) {
            setenv(name_.c_str(), old_value_->c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> old_value_;
};

// Every case runs with MC_RDMA_NOTIFY_ENABLED=1 and the TCP fallback off, so
// a notification reaches an engine only through its RDMA notification channel.
class ClientRdmaNotifyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        device_ = PickRdmaDevice();
        if (device_.empty()) GTEST_SKIP() << "no usable RDMA device";
    }

    void TearDown() override { globalConfig() = original_config_; }

    // Installs ordinary rdma on the test device. The engine follows
    // MC_RDMA_NOTIFY_ENABLED, so it has the notification channel.
    void start_rdma_engine_(TransferEngine& engine) {
        ASSERT_EQ(engine.getLocalTopology()->discover({device_},
                                                      /*exclude_efa=*/true),
                  0);
        ASSERT_EQ(engine.init("P2PHANDSHAKE", "127.0.0.1:0"), 0);
        ASSERT_NE(engine.installTransport("rdma", nullptr), nullptr);
    }

    // Creates a Store client and sends it a notification from an engine that
    // has the channel. The send succeeds only if the client's engine has the
    // channel too.
    void expect_client_has_no_notify_channel_(
        const std::string& protocol,
        const std::optional<std::string>& device_names) {
        loadGlobalConfig(globalConfig());
        TransferEngine sender(/*auto_discover=*/false);
        if (sender.isUsingTent()) GTEST_SKIP() << "requires classic RDMA";
        ASSERT_NO_FATAL_FAILURE(start_rdma_engine_(sender));

        P2PClientConfig config;
        config.local_hostname = "127.0.0.1:0";
        config.protocol = protocol;
        config.rdma_devices = device_names;
        P2PClientService client("P2PHANDSHAKE", 0, false, {}, false);
        ASSERT_EQ(client.init_transfer_engine_(config), ErrorCode::OK);
        ASSERT_NE(client.transfer_engine_, nullptr);
        ASSERT_FALSE(client.transfer_engine_->isUsingTent());
        ASSERT_NE(client.transfer_engine_->getTransport("rdma"), nullptr);
        EXPECT_EQ(
            sender.sendNotifyByName(client.te_endpoint_, {"probe", "message"}),
            ERR_NOT_IMPLEMENTED);
    }

    GlobalConfig original_config_ = globalConfig();
    ScopedEnvVar notify_enabled_{"MC_RDMA_NOTIFY_ENABLED", "1"};
    ScopedEnvVar notify_fallback_{"MC_RDMA_NOTIFY_OOB_FALLBACK", "0"};
    std::string device_;
};

// The two-sided flag is set, but a client given device names installs
// ordinary rdma.
TEST_F(ClientRdmaNotifyTest, DeviceNamesWithTwosidedFlag) {
    ScopedEnvVar twosided("MC_USE_RDMA_TWOSIDED", "1");
    ScopedEnvVar auto_discovery("MC_MS_AUTO_DISC", nullptr);
    expect_client_has_no_notify_channel_("rdma", device_);
}

// Auto-discovery installs ordinary rdma on a host with an RDMA device,
// whatever protocol the client was created with.
TEST_F(ClientRdmaNotifyTest, AutoDiscoveryWithAnotherProtocol) {
    ScopedEnvVar twosided("MC_USE_RDMA_TWOSIDED", "0");
    ScopedEnvVar auto_discovery("MC_MS_AUTO_DISC", "1");
    ScopedEnvVar filters("MC_MS_FILTERS", device_.c_str());
    expect_client_has_no_notify_channel_("tcp", std::nullopt);
}

// The Store does not configure an engine the caller passes in, so that
// engine keeps its channel.
TEST_F(ClientRdmaNotifyTest, PassedEngineKeepsNotifyChannel) {
    ScopedEnvVar twosided("MC_USE_RDMA_TWOSIDED", "0");
    loadGlobalConfig(globalConfig());
    TransferEngine sender(/*auto_discover=*/false);
    if (sender.isUsingTent()) GTEST_SKIP() << "requires classic RDMA";
    ASSERT_NO_FATAL_FAILURE(start_rdma_engine_(sender));
    auto engine = std::make_shared<TransferEngine>(/*auto_discover=*/false);
    ASSERT_NO_FATAL_FAILURE(start_rdma_engine_(*engine));

    const std::string endpoint = engine->getLocalIpAndPort();
    P2PClientConfig config;
    config.local_hostname = endpoint;
    config.protocol = "rdma";
    config.transfer_engine = engine;
    P2PClientService client("P2PHANDSHAKE", 0, false, {}, false);
    ASSERT_EQ(client.init_transfer_engine_(config), ErrorCode::OK);
    ASSERT_EQ(client.transfer_engine_, engine);
    ASSERT_EQ(sender.sendNotifyByName(endpoint, {"probe", "message"}), 0);

    std::vector<TransferMetadata::NotifyDesc> received;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (received.empty() && std::chrono::steady_clock::now() < deadline) {
        engine->getNotifies(received);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_EQ(received.size(), 1u);
    EXPECT_EQ(received[0].name, "probe");
}

}  // namespace
}  // namespace mooncake
