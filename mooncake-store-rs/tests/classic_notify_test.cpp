#include <gtest/gtest.h>
#include <memory>

#include "transfer_engine.h"
#include "transfer_engine_c.h"
#include "transfer_engine_impl.h"

extern "C" transfer_engine_t mooncake_classic_create_engine(
    const char *metadata_conn_string, const char *local_server_name,
    const char *ip_or_host_name, uint64_t rpc_port, int auto_discover);

namespace mooncake {
class TransferEngineImplTestPeer {
   public:
    static bool notifyEnabled(TransferEngine &engine) {
        return engine.impl_->rdmaNotifyEnabled();
    }
};

TEST(StoreRsClassic, DisablesNotifyOnlyForStoreEngine) {
    // Disable discovery to exercise initialization without an RDMA device.
    std::unique_ptr<void, decltype(&destroyTransferEngine)> store(
        mooncake_classic_create_engine("P2PHANDSHAKE", "127.0.0.1:0",
                                       "127.0.0.1", 0, 0),
        destroyTransferEngine);
    ASSERT_NE(store, nullptr);
    auto &engine = *static_cast<TransferEngine *>(store.get());
    ASSERT_FALSE(engine.isUsingTent());
    EXPECT_FALSE(TransferEngineImplTestPeer::notifyEnabled(engine));
    TransferEngine other(false);
    EXPECT_TRUE(TransferEngineImplTestPeer::notifyEnabled(other));
}
}  // namespace mooncake
