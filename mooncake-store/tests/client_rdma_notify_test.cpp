#include <gtest/gtest.h>
#include <infiniband/verbs.h>

#include <cstdlib>
#include <optional>
#include <string>

#include "client_service.h"
#include "config.h"
#include "embedded_master.h"
#include "error.h"
#include "topology.h"
#include "transfer_engine.h"

namespace mooncake {
namespace {

// MC_TEST_DEVICE_NAME, or the first RDMA device the engine would accept: an
// active port with GID table entries.
std::string pickRdmaDevice() {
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

// The environment set here applies to this test executable's process.
class ClientRdmaNotifyTest : public ::testing::Test {
   protected:
    void SetUp() override {
        device_ = pickRdmaDevice();
        if (device_.empty()) GTEST_SKIP() << "no usable RDMA device";
        setenv("MC_RDMA_NOTIFY_OOB_FALLBACK", "0", 1);
        unsetenv("MC_RDMA_NOTIFY_ENABLED");
    }

    // Creates a Store client and sends it a notification from an engine whose
    // ordinary rdma transport has the notification channel. The TCP fallback
    // is off, so the send succeeds only if the client's engine has the
    // channel too.
    void expectClientHasNoNotifyChannel(
        const std::string& protocol,
        const std::optional<std::string>& device_names) {
        loadGlobalConfig(globalConfig());
        TransferEngine sender(/*auto_discover=*/false);
        if (sender.isUsingTent()) GTEST_SKIP() << "requires classic RDMA";
        ASSERT_EQ(sender.getLocalTopology()->discover({device_},
                                                      /*exclude_efa=*/true),
                  0);
        ASSERT_EQ(sender.init("P2PHANDSHAKE", "127.0.0.1:0"), 0);
        ASSERT_NE(sender.installTransport("rdma", nullptr), nullptr);

        EmbeddedMaster master;
        ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
        auto client = Client::Create("127.0.0.1:0", "P2PHANDSHAKE", protocol,
                                     device_names, master.master_address());
        ASSERT_TRUE(client.has_value());
        ASSERT_TRUE((*client)->HasClassicTransport("rdma"));
        EXPECT_EQ(sender.sendNotifyByName((*client)->GetTransportEndpoint(),
                                          {"probe", "message"}),
                  ERR_NOT_IMPLEMENTED);
    }

    std::string device_;
};

// The two-sided flag is set, but a client given device names installs
// ordinary rdma.
TEST_F(ClientRdmaNotifyTest, DeviceNamesWithTwosidedFlag) {
    setenv("MC_USE_RDMA_TWOSIDED", "1", 1);
    unsetenv("MC_MS_AUTO_DISC");
    expectClientHasNoNotifyChannel("rdma", device_);
}

// Auto-discovery installs ordinary rdma on a host with an RDMA device,
// whatever protocol the client was created with.
TEST_F(ClientRdmaNotifyTest, AutoDiscoveryWithAnotherProtocol) {
    setenv("MC_USE_RDMA_TWOSIDED", "0", 1);
    setenv("MC_MS_AUTO_DISC", "1", 1);
    setenv("MC_MS_FILTERS", device_.c_str(), 1);
    expectClientHasNoNotifyChannel("tcp", std::nullopt);
}

}  // namespace
}  // namespace mooncake
