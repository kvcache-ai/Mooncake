#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
#include <string>
#include <vector>

#include "common/network.h"
#include "dummy_client.h"
#include "master_client.h"
#include "real_client.h"
#include "rpc_service.h"
#include "storage/distributed/distributed_storage_backend.h"

namespace mooncake {
namespace {

class PrefixMetadataAdapter final : public ObjectStorageAdapter {
   public:
    tl::expected<void, ErrorCode> Put(const std::string&,
                                      std::span<const char>) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<void, ErrorCode> PutV(const std::string&, const iovec*,
                                       int) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<size_t, ErrorCode> Get(const std::string&, void*,
                                        size_t) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<bool, ErrorCode> Exists(const std::string&) override {
        return false;
    }
    tl::expected<void, ErrorCode> Delete(const std::string&) override {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    tl::expected<std::vector<KeyInfo>, ErrorCode> ListKeys() override {
        return std::vector<KeyInfo>{};
    }
    tl::expected<void, ErrorCode> Init() override { return {}; }
    const char* GetName() const override { return "prefix-metadata-test"; }
    std::string PhysicalProbeBackendId() const override {
        return "prefix-control-test-backend";
    }
};

class KvcsPrefixControlTest : public ::testing::Test {
   protected:
    void SetUp() override {
        WrappedMasterServiceConfig config;
        config.default_kv_lease_ttl = 1000;
        config.enable_metric_reporting = false;
        config.enable_offload = false;
        master_ = std::make_unique<WrappedMasterService>(config);
        const auto master_port = getFreeTcpPort();
        master_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            2, master_port, "127.0.0.1");
        RegisterRpcService(*master_server_, *master_);
        auto started = master_server_->async_start();
        ASSERT_FALSE(started.hasResult());
        const auto address = "127.0.0.1:" + std::to_string(master_port);
        metadata_ =
            std::make_unique<MasterClient>(generate_uuid(), nullptr, "default");
        ASSERT_EQ(metadata_->Connect(address), ErrorCode::OK);
        owner_ = std::make_unique<RealClient>();
        ASSERT_EQ(owner_->setup_real("127.0.0.1:0", "P2PHANDSHAKE", 0, 0, "tcp",
                                     "", address),
                  0);
        FileStorageConfig file_config;
        DistributedStorageConfig distributed;
        distributed.fs_adapter_type = "kvcs-lowlevel";
        auto backend = std::make_shared<DistributedStorageBackend>(
            file_config, distributed, nullptr,
            std::make_unique<PrefixMetadataAdapter>());
        ASSERT_TRUE(backend->Init());
        ASSERT_TRUE(backend->UsesKvcs());
        ASSERT_EQ(backend->PhysicalProbeBackendId(),
                  "prefix-control-test-backend");
        ASSERT_NE(owner_->client_, nullptr);
        owner_->client_->SetDfsStorageBackend(std::move(backend));
        const auto owner_port = getFreeTcpPort();
        owner_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            2, owner_port, "127.0.0.1");
        owner_server_->register_handler<
            &RealClient::register_key_prefixes,
            &RealClient::service_ready_internal, &RealClient::ping,
            &RealClient::unmap_shm_internal,
            &RealClient::unregister_shm_buffer_internal>(owner_.get());
        auto owner_started = owner_server_->async_start();
        ASSERT_FALSE(owner_started.hasResult());
        owner_address_ = "127.0.0.1:" + std::to_string(owner_port);
        dummy_ = std::make_unique<DummyClient>();
        ASSERT_EQ(dummy_->setup_dummy(0, 0, owner_address_, ""), 0);
    }

    void TearDown() override {
        dummy_.reset();
        if (owner_server_) owner_server_->stop();
        owner_.reset();
        metadata_.reset();
        if (master_server_) master_server_->stop();
        master_.reset();
    }

    std::unique_ptr<WrappedMasterService> master_;
    std::unique_ptr<coro_rpc::coro_rpc_server> master_server_;
    std::unique_ptr<RealClient> owner_;
    std::unique_ptr<coro_rpc::coro_rpc_server> owner_server_;
    std::unique_ptr<MasterClient> metadata_;
    std::unique_ptr<DummyClient> dummy_;
    std::string owner_address_;
};

TEST_F(KvcsPrefixControlTest, DummyOwnerMasterRegistrationUsesFullKeys) {
    const std::vector<std::string> prefixes{"model-a@tp_rank:0@group:0@",
                                            "model-a@tp_rank:1@group:0@"};
    ASSERT_EQ(dummy_->register_key_prefixes(prefixes), 0);
    ASSERT_EQ(dummy_->register_key_prefixes(prefixes), 0);
    const std::vector<KvcsIndexWrite> objects{
        {prefixes[0] + "hash-a", 128, 128}, {prefixes[1] + "hash-b", 256, 64}};
    const auto registered =
        metadata_->RegisterKvcsObjects("prefix-control-test-backend", objects);
    ASSERT_TRUE(registered);
    ASSERT_EQ(registered->size(), objects.size());
    EXPECT_EQ(master_->GetKvcsIndexSize(), 2);
    for (size_t i = 0; i < objects.size(); ++i) {
        const auto result = metadata_->GetReplicaListWithKvcsIndex(
            objects[i].key, "prefix-control-test-backend");
        ASSERT_TRUE(result);
        ASSERT_TRUE(result->kvcs_index.has_value());
        EXPECT_EQ(result->kvcs_index->object_size, objects[i].object_size);
        EXPECT_EQ(result->kvcs_index->token.registration_seq,
                  (*registered)[i].token.registration_seq);
    }
    EXPECT_EQ(dummy_->register_key_prefixes({prefixes[0] + "nested@"}),
              toInt(ErrorCode::INVALID_PARAMS));
    const auto removed = metadata_->RemoveKvcsObjects(
        "prefix-control-test-backend", {objects[0].key, objects[1].key});
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 2);
    EXPECT_EQ(master_->GetKvcsIndexSize(), 0);
}

TEST_F(KvcsPrefixControlTest, InvalidControlBatchDoesNotBreakTheSession) {
    EXPECT_EQ(dummy_->register_key_prefixes({""}),
              toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(
        dummy_->register_key_prefixes({std::string(1024 * 1024 + 1, 'x')}),
        toInt(ErrorCode::INVALID_PARAMS));
    EXPECT_EQ(dummy_->register_key_prefixes({"valid-model@group:0@"}), 0);
    ASSERT_EQ(dummy_->tearDownAll(), 0);
    EXPECT_EQ(dummy_->register_key_prefixes({"valid-model@group:0@"}),
              toInt(ErrorCode::RPC_FAIL));
}

TEST_F(KvcsPrefixControlTest, InstalledPythonDummyTargetsOwnerRpc) {
    const char* python = std::getenv("MOONCAKE_PREFIX_QA_PYTHON");
    if (!python) GTEST_SKIP() << "Requires an installed native QA wheel";
    const char* code = R"PY(
import sys
from mooncake.store import MooncakeDistributedStore
store = MooncakeDistributedStore()
assert store.setup_dummy(0, 0, sys.argv[1]) == 0
try:
    assert store.register_key_prefixes(['installed@tp_rank:0@group:0@']) == 0
    assert store.register_key_prefixes(['installed@tp_rank:0@group:0@']) == 0
    assert store.register_key_prefixes(['']) != 0
finally:
    assert store.close() == 0
print('Installed Python/native Dummy -> Real -> Master control RPC passed')
)PY";
    char* args[] = {const_cast<char*>(python), const_cast<char*>("-c"),
                    const_cast<char*>(code), owner_address_.data(), nullptr};
    pid_t pid;
    ASSERT_EQ(posix_spawn(&pid, python, nullptr, nullptr, args, ::environ), 0);
    int status = 0;
    ASSERT_EQ(waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    EXPECT_EQ(WEXITSTATUS(status), 0);
}

}  // namespace
}  // namespace mooncake
