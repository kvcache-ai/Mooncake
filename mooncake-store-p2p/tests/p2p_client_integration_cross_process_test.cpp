// The test parent runs the clients. A child process runs the P2P master.

#include "p2p_client_integration_helper.h"

#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "client/p2p_client_metric.h"
#include "common/network.h"
#include "common/types.h"
#include "test_p2p_server_helpers.h"
#include "test_subprocess_lifecycle.h"

namespace mooncake::testing {
namespace {

constexpr char P2P_MASTER_CHILD_MODE[] = "--mooncake-child-mode=p2p-master";

int RunP2PMasterTestChild() {
    if (!SetUpTestChild()) return 1;

    InProcP2PMaster master;
    if (!master.start()) return 1;
    return SignalReadyAndWaitForParent(
               {.port = static_cast<uint64_t>(master.rpc_port())})
               ? 0
               : 1;
}

class ScopedP2PMasterProcess {
   public:
    bool start() {
        const auto ready = process_.start(P2P_MASTER_CHILD_MODE);
        if (!ready) return false;
        rpc_port_ = static_cast<uint16_t>(ready->port);
        return true;
    }

    bool stop() { return process_.stop(); }

    std::string master_address() const {
        return "127.0.0.1:" + std::to_string(rpc_port_);
    }

   private:
    ScopedTestProcess process_;
    uint16_t rpc_port_ = 0;
};

}  // namespace

class P2PClientCrossProcessTest : public P2PClientIntegrationTestBase {
   protected:
    static void SetUpTestSuite() {
        ASSERT_TRUE(master_process_.start())
            << "Failed to start P2P master child";
        master_address_ = master_process_.master_address();
        LOG(INFO) << "P2P master child started at " << master_address_;

        client_ = create_p2p_client_("localhost");
        ASSERT_NE(client_, nullptr);
        client2_ = create_p2p_client_("localhost");
        ASSERT_NE(client2_, nullptr);
    }

    static void TearDownTestSuite() {
        client2_.reset();
        client_.reset();
        EXPECT_TRUE(master_process_.stop());
    }

    inline static std::shared_ptr<P2PClientService> client2_;

   private:
    inline static ScopedP2PMasterProcess master_process_;
};

TEST_F(P2PClientCrossProcessTest, ForceLocalWriteBypass) {
    const auto data = make_buffer_(client_, "force_local_payload");

    // remote_weight=0: client_ writes locally instead of asking the master
    // for a remote route.
    {
        const std::string key = "force_local_key";
        P2PWriteRouteConfig cfg;
        cfg.remote_weight = 0.0;

        std::vector<Slice> slices;
        slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
        auto put = client_->put(key, slices, cfg);
        ASSERT_TRUE(put.has_value())
            << "Force-local Put failed: " << static_cast<int>(put.error());

        // Readable on local client.
        auto buf = make_buffer_(client_, data.size());
        auto get = client_->get(key, {(void*)buf.data()}, {buf.size()});
        ASSERT_TRUE(get.has_value());
        ASSERT_EQ(buf.size(), data.size());
        EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

        // Verify via master that the replica is on client_ (local).
        auto resp = client_->get_master_client().get_read_route(
            key, P2PReadRouteConfig{});
        ASSERT_TRUE(resp.has_value());
        ASSERT_FALSE(resp.value().empty());
        EXPECT_EQ(resp.value()[0].client_id, client_->get_client_id());
    }

    // remote_weight=1: client_ writes to client2_ via master routing.
    // The replica should be on client2_ (remote), not on client_.
    {
        const std::string key = "force_remote_key";
        P2PWriteRouteConfig cfg;
        cfg.remote_weight = 1.0;
        cfg.local_write_waterline = 0.0;  // disable waterline for force-remote

        std::vector<Slice> slices;
        slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
        auto put = client_->put(key, slices, cfg);
        ASSERT_TRUE(put.has_value())
            << "Force-remote Put failed: " << static_cast<int>(put.error());

        // Readable on remote client.
        auto buf = make_buffer_(client2_, data.size());
        auto get = client2_->get(key, {(void*)buf.data()}, {buf.size()});
        ASSERT_TRUE(get.has_value())
            << "Force-remote data should be on client2_";
        ASSERT_EQ(buf.size(), data.size());
        EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

        // Verify via master that the replica is on client2_ (remote).
        auto resp = client_->get_master_client().get_read_route(
            key, P2PReadRouteConfig{});
        ASSERT_TRUE(resp.has_value());
        ASSERT_FALSE(resp.value().empty());
        EXPECT_EQ(resp.value()[0].client_id, client2_->get_client_id());
    }
}

// When local utilization is below the waterline, the client writes locally

TEST_F(P2PClientCrossProcessTest, WaterlineBypassWritesLocal) {
    const auto data = make_buffer_(client_, "waterline_payload");

    // Local client is nearly empty (64MB DRAM, ~0% utilization).
    // With waterline=0.5 and remote_weight=0.5 (balanced), the waterline
    // triggers a local write: data stays on client_.
    const std::string key = "waterline_bypass_key";
    P2PWriteRouteConfig cfg;
    cfg.remote_weight = 0.5;          // balanced
    cfg.local_write_waterline = 0.5;  // local is < 50% full -> local write

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put = client_->put(key, slices, cfg);
    ASSERT_TRUE(put.has_value())
        << "Waterline-bypass Put failed: " << static_cast<int>(put.error());

    // Readable on local client.
    auto buf = make_buffer_(client_, data.size());
    auto get = client_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get.has_value());
    ASSERT_EQ(buf.size(), data.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

    // Verify via master that the replica is on client_ (local).
    auto resp =
        client_->get_master_client().get_read_route(key, P2PReadRouteConfig{});
    ASSERT_TRUE(resp.has_value());
    ASSERT_FALSE(resp.value().empty());
    EXPECT_EQ(resp.value()[0].client_id, client_->get_client_id());
}

TEST_F(P2PClientCrossProcessTest, NativeQueriesPreserveRoutesAndBatchOrder) {
    const std::string key = "native_query_route_fields";
    const std::string missing = "native_query_missing_key";
    const auto data = make_buffer_(client_, "native_route_payload");
    P2PWriteRouteConfig config;
    config.remote_weight = 0.0;
    std::vector<Slice> slices{{const_cast<char*>(data.data()), data.size()}};
    auto put = client_->put(key, slices, config);
    ASSERT_TRUE(put.has_value()) << put.error();

    auto local = client_->query(key);
    ASSERT_TRUE(local.has_value()) << local.error();
    ASSERT_EQ(local->size(), 1u);
    const auto& route = local->front();
    EXPECT_EQ(route.client_id, client_->get_client_id());
    EXPECT_NE(route.segment_id, (UUID{0, 0}));
    EXPECT_FALSE(route.ip_address.empty());
    EXPECT_NE(route.rpc_port, 0);
    EXPECT_EQ(route.rpc_port, client_->get_rpc_port());
    EXPECT_EQ(route.object_size, data.size());

    const auto expect_same_route = [&](const P2PRouteDescriptor& actual) {
        EXPECT_EQ(actual.client_id, route.client_id);
        EXPECT_EQ(actual.segment_id, route.segment_id);
        EXPECT_EQ(actual.ip_address, route.ip_address);
        EXPECT_EQ(actual.rpc_port, route.rpc_port);
        EXPECT_EQ(actual.object_size, route.object_size);
    };
    auto remote = client2_->query(key);
    ASSERT_TRUE(remote.has_value()) << remote.error();
    ASSERT_EQ(remote->size(), 1u);
    expect_same_route(remote->front());

    auto batch = client2_->batch_query({key, missing, key});
    ASSERT_EQ(batch.size(), 3u);
    for (size_t index : {0u, 2u}) {
        ASSERT_TRUE(batch[index].has_value()) << batch[index].error();
        ASSERT_EQ(batch[index]->size(), 1u);
        expect_same_route(batch[index]->front());
    }
    ASSERT_FALSE(batch[1].has_value());
    EXPECT_EQ(batch[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(client2_->batch_query({}).empty());

    auto regex = client2_->query_by_regex("^native_query_route_fields$");
    ASSERT_TRUE(regex.has_value()) << regex.error();
    ASSERT_EQ(regex->count(key), 1u);
    ASSERT_EQ(regex->at(key).size(), 1u);
    expect_same_route(regex->at(key).front());
}

TEST_F(P2PClientCrossProcessTest, BatchQueryKeepsLocalHitsAfterUnregister) {
    auto isolated = create_p2p_client_("localhost", 0, "memcpy");
    ASSERT_NE(isolated, nullptr);
    const std::string key = "local-only-batch-query";
    auto value = make_buffer_(isolated, "retained");
    std::vector<Slice> slices{{value.data(), value.size()}};
    P2PWriteRouteConfig config;
    config.remote_weight = 0.0;
    ASSERT_TRUE(isolated->put(key, slices, config).has_value());
    P2PReadRouteConfig filtered;
    filtered.priority_limit = 1000;
    auto master_result =
        isolated->get_master_client().get_read_route(key, filtered);
    ASSERT_FALSE(master_result.has_value());
    auto healthy = isolated->batch_query({key}, filtered);
    ASSERT_EQ(healthy.size(), 1u);
    ASSERT_FALSE(healthy[0].has_value());
    EXPECT_EQ(healthy[0].error(), master_result.error());
    ASSERT_TRUE(isolated->unregister_client().has_value());
    EXPECT_EQ(isolated->get_health_status(), "LOCAL_ONLY");
    auto single = isolated->query(key);
    ASSERT_TRUE(single.has_value());
    auto batch = isolated->batch_query({key, "missing-local-only-key", key});
    ASSERT_EQ(batch.size(), 3u);
    for (size_t i : {0u, 2u}) {
        ASSERT_TRUE(batch[i].has_value());
        ASSERT_EQ(batch[i]->size(), 1u);
        EXPECT_EQ(batch[i]->front().client_id, isolated->get_client_id());
        EXPECT_EQ(batch[i]->front().segment_id, single->front().segment_id);
        EXPECT_EQ(batch[i]->front().object_size, value.size());
    }
    ASSERT_FALSE(batch[1].has_value());
    EXPECT_EQ(batch[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(isolated->batch_query({}).empty());
}

TEST_F(P2PClientCrossProcessTest, BatchQueryIpUsesNativeMaster) {
    const auto first = client_->get_client_id();
    const auto second = client2_->get_client_id();
    const auto missing = GenerateUuid();
    auto result = client_->batch_query_ip({first, second, missing, first});
    ASSERT_TRUE(result.has_value()) << result.error();
    ASSERT_EQ(result->size(), 2u);
    ASSERT_EQ(result->count(first), 1u);
    ASSERT_EQ(result->count(second), 1u);
    EXPECT_FALSE(result->at(first).empty());
    EXPECT_FALSE(result->at(second).empty());
    EXPECT_EQ(result->count(missing), 0u);
}

TEST_F(P2PClientCrossProcessTest, RemoteBatchPutAndBatchGet) {
    // Test both local transfer modes: te and memcpy.
    const std::vector<std::string> transfer_modes = {"te", "memcpy"};

    for (const auto& mode : transfer_modes) {
        SCOPED_TRACE("local_transfer_mode=" + mode);

        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        const std::string host = "localhost:" + std::to_string(port);
        auto remote_writer = create_p2p_client_(host, /*rpc_port=*/0, mode);
        ASSERT_NE(remote_writer, nullptr);

        const int batch_size = 6;
        std::vector<std::string> keys;
        std::vector<std::span<char>> payloads;
        std::vector<std::vector<Slice>> batched_slices;

        keys.reserve(batch_size);
        payloads.reserve(batch_size);
        batched_slices.reserve(batch_size);
        for (int i = 0; i < batch_size; ++i) {
            std::string key_prefix = "p2p_remote_batch_" + mode + "_";
            keys.push_back(key_prefix + "key_" + std::to_string(i));
            payloads.push_back(make_buffer_(
                remote_writer, key_prefix + "payload_" + std::to_string(i)));
        }
        for (int i = 0; i < batch_size; ++i) {
            std::vector<Slice> slices;
            slices.emplace_back(Slice{const_cast<char*>(payloads[i].data()),
                                      payloads[i].size()});
            batched_slices.push_back(std::move(slices));
        }

        // Force write route to exclude local candidate so the writer must
        // execute remote Put RPCs.
        P2PWriteRouteConfig remote_put_config;
        remote_put_config.remote_weight = 1.0;  // force remote
        remote_put_config.local_write_waterline = 0.0;
        remote_put_config.max_candidates =
            P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
        auto put_results =
            remote_writer->batch_put(keys, batched_slices, remote_put_config);
        ASSERT_EQ(put_results.size(), static_cast<size_t>(batch_size));
        for (const auto& r : put_results) {
            ASSERT_TRUE(r.has_value())
                << "Remote BatchPut failed: " << static_cast<int>(r.error());
        }

        // Validate remote batch_get(raw buffers) path.
        std::vector<std::span<char>> read_payloads(batch_size);
        std::vector<std::vector<void*>> all_buffers(batch_size);
        std::vector<std::vector<size_t>> all_sizes(batch_size);
        for (int i = 0; i < batch_size; ++i) {
            read_payloads[i] = make_buffer_(remote_writer, payloads[i].size());
            all_buffers[i].push_back(read_payloads[i].data());
            all_sizes[i].push_back(read_payloads[i].size());
        }

        auto batch_get_results = remote_writer->batch_get(
            keys, all_buffers, all_sizes, P2PReadRouteConfig{});
        ASSERT_EQ(batch_get_results.size(), static_cast<size_t>(batch_size));
        for (int i = 0; i < batch_size; ++i) {
            ASSERT_TRUE(batch_get_results[i].has_value())
                << "Remote BatchGet(raw) failed for key " << keys[i]
                << ", error: "
                << static_cast<int>(batch_get_results[i].error());
            EXPECT_EQ(static_cast<size_t>(batch_get_results[i].value()),
                      payloads[i].size());
            ASSERT_EQ(read_payloads[i].size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(read_payloads[i].data(),
                                     payloads[i].data(), payloads[i].size()));
        }

        // Validate remote batch_get(allocator) path.
        auto batch_get_handles =
            remote_writer->batch_get(keys, P2PReadRouteConfig{});
        ASSERT_EQ(batch_get_handles.size(), static_cast<size_t>(batch_size));
        for (int i = 0; i < batch_size; ++i) {
            ASSERT_TRUE(batch_get_handles[i].has_value())
                << "Remote BatchGet(allocator) failed for key " << keys[i]
                << ", error: "
                << static_cast<int>(batch_get_handles[i].error());
            auto buffer_handle = batch_get_handles[i].value();
            ASSERT_NE(buffer_handle, nullptr);
            ASSERT_EQ(buffer_handle->size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(buffer_handle->ptr(), payloads[i].data(),
                                     payloads[i].size()));
        }
    }
}

// ============================================================================
// Put overwrite: writing same key twice should succeed
// ============================================================================

TEST_F(P2PClientCrossProcessTest, PutOverwrite) {
    const std::string key = "p2p_overwrite";
    const auto data1 = make_buffer_(client_, "version_1");
    const auto data2 = make_buffer_(client_, "version_2_longer");

    P2PReadRouteConfig config;
    config.max_candidates = P2PReadRouteConfig::RETURN_ALL_CANDIDATES;

    // First put
    {
        std::vector<Slice> s;
        s.emplace_back(Slice{const_cast<char*>(data1.data()), data1.size()});
        auto r = client_->put(key, s, P2PWriteRouteConfig{});
        ASSERT_TRUE(r.has_value());

        // Verify the master-side metadata over RPC (the master runs in a
        // child process, so get_master_client().get_read_route() is used
        // instead of the in-process master_.GetWrapped() access).
        auto routes = client_->get_master_client().get_read_route(key, config);
        ASSERT_TRUE(routes.has_value());
        ASSERT_EQ(routes.value().size(), 1);
        ASSERT_EQ(routes.value()[0].client_id, client_->get_client_id());
        ASSERT_EQ(routes.value()[0].object_size, data1.size());
    }

    // Overwrite
    {
        // Overwriting is not allowed, but the error should be ignored
        std::vector<Slice> s;
        s.emplace_back(Slice{const_cast<char*>(data2.data()), data2.size()});
        auto r = client_->put(key, s, P2PWriteRouteConfig{});
        ASSERT_TRUE(r.has_value());

        // due to the write operation is canceled,
        // the object size of read route must not be changed
        auto routes = client_->get_master_client().get_read_route(key, config);
        ASSERT_TRUE(routes.has_value());
        ASSERT_EQ(routes.value().size(), 1);
        ASSERT_EQ(routes.value()[0].client_id, client_->get_client_id());
        ASSERT_EQ(routes.value()[0].object_size, data1.size());
    }

    // Read back – should see data1 (first version)
    auto buf = make_buffer_(client_, data1.size());
    std::vector<Slice> get_slices;
    get_slices.emplace_back(Slice{buf.data(), buf.size()});
    auto query = client_->query(key);
    ASSERT_TRUE(query.has_value());

    auto get = client_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get.has_value());
    ASSERT_EQ(buf.size(), data1.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data1.data(), data1.size()));
}

TEST_F(P2PClientCrossProcessTest, RemoveRemoteObject) {
    const std::string key = "p2p_remove_remote_object";
    const std::string data = "remote-remove-data";
    auto source = make_buffer_(client2_, data);
    std::vector<Slice> slices{{source.data(), source.size()}};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    for (bool force : {false, true}) {
        // B owns the only replica; A initiates the global deletion.
        ASSERT_TRUE(client2_->put(key, slices, local).has_value());
        auto read = client2_->get(key);
        ASSERT_TRUE(read.has_value()) << read.error();
        EXPECT_EQ(std::string(static_cast<const char*>((*read)->ptr()),
                              (*read)->size()),
                  data);

        auto removed = client_->remove(key, force);
        EXPECT_TRUE(removed.has_value()) << removed.error();
        auto missing = client2_->get(key);
        ASSERT_FALSE(missing.has_value());
        EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST_F(P2PClientCrossProcessTest, RemoveAllReplicasOfOneKey) {
    const std::string key = "p2p_remove_replicated_object";
    const std::string data = "replicated-remove-data";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    for (const auto& client : {client_, client2_}) {
        auto source = make_buffer_(client, data);
        std::vector<Slice> slices{{source.data(), source.size()}};
        ASSERT_TRUE(client->put(key, slices, local).has_value());
        auto read = client->get(key);
        ASSERT_TRUE(read.has_value()) << read.error();
        EXPECT_EQ(std::string(static_cast<const char*>((*read)->ptr()),
                              (*read)->size()),
                  data);
    }

    auto owners = client_->get_master_client().get_key_clients(key);
    ASSERT_TRUE(owners.has_value());
    ASSERT_EQ(owners->size(), 2u);
    ASSERT_NE(client_->get_metrics(), nullptr);
    ASSERT_NE(client2_->get_metrics(), nullptr);
    const auto before = client_->get_metrics()->remove.snapshot();
    const auto peer_before = client2_->get_metrics()->remove.snapshot();
    ASSERT_TRUE(client_->remove(key).has_value());
    const auto after = client_->get_metrics()->remove.snapshot();
    EXPECT_EQ(after.requests, before.requests + 1);
    EXPECT_EQ(after.failures, before.failures);
    EXPECT_EQ(client2_->get_metrics()->remove.snapshot().requests,
              peer_before.requests);
    for (const auto& client : {client_, client2_}) {
        auto missing = client->get(key);
        ASSERT_FALSE(missing.has_value());
        EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST_F(P2PClientCrossProcessTest, RegexDeleteCountsEachOwnerAndSkipsOtherKeys) {
    ASSERT_NE(client_->get_metrics(), nullptr);
    ASSERT_NE(client2_->get_metrics(), nullptr);
    const auto& metric = client_->get_metrics()->remove_by_regex;
    const auto& peer_metric = client2_->get_metrics()->remove_by_regex;
    const std::string shared = "p2p_regex_drop_1";
    const std::string remote = "p2p_regex_drop_2";
    const std::string keep = "p2p_regex_keep";
    const std::string pattern = "regex_drop_[0-9]$";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    auto& master = client_->get_master_client();
    for (bool force : {false, true}) {
        const auto before = metric.snapshot();
        const auto peer_before = peer_metric.snapshot();
        for (const auto& owner : {client_, client2_}) {
            auto data = make_buffer_(owner, "regex payload");
            std::vector<Slice> slices{{data.data(), data.size()}};
            ASSERT_TRUE(owner->put(shared, slices, local).has_value());
            if (owner == client2_) {
                ASSERT_TRUE(owner->put(remote, slices, local).has_value());
                ASSERT_TRUE(owner->put(keep, slices, local).has_value());
            }
        }
        // A route-only scan would miss this remote key.
        auto route = master.get_read_route(remote, P2PReadRouteConfig{});
        ASSERT_TRUE(route.has_value());
        ASSERT_EQ(route->size(), 1u);
        P2PWithdrawRouteRequest hide{remote, client2_->get_client_id(),
                                     route->front().segment_id};
        ASSERT_TRUE(master.withdraw_route(hide).has_value());
        auto hidden = master.exist_key(remote);
        ASSERT_TRUE(hidden.has_value());
        ASSERT_FALSE(*hidden);

        auto invalid = client_->remove_by_regex("[", force);
        ASSERT_FALSE(invalid.has_value());
        EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
        const auto rejected = metric.snapshot();
        EXPECT_EQ(rejected.requests, before.requests + 1);
        EXPECT_EQ(rejected.failures, before.failures + 1);
        ASSERT_TRUE(client_->data_manager_->exist(shared));
        ASSERT_TRUE(client2_->data_manager_->exist(shared));
        ASSERT_TRUE(client2_->data_manager_->exist(remote));

        auto removed = client_->remove_by_regex(pattern, force);
        ASSERT_TRUE(removed.has_value()) << removed.error();
        EXPECT_EQ(*removed, 3);
        const auto completed = metric.snapshot();
        EXPECT_EQ(completed.requests, rejected.requests + 1);
        EXPECT_EQ(completed.failures, rejected.failures);
        EXPECT_FALSE(client_->data_manager_->exist(shared));
        EXPECT_FALSE(client2_->data_manager_->exist(shared));
        EXPECT_FALSE(client2_->data_manager_->exist(remote));
        auto published = master.exist_key(shared);
        ASSERT_TRUE(published.has_value());
        EXPECT_FALSE(*published);
        auto retry = client_->remove_by_regex(pattern, force);
        ASSERT_TRUE(retry.has_value());
        EXPECT_EQ(*retry, 0);
        ASSERT_TRUE(client2_->remove_local(keep).has_value());

        const auto after = metric.snapshot();
        EXPECT_EQ(after.requests, completed.requests + 1);
        EXPECT_EQ(after.failures, completed.failures);
        EXPECT_EQ(peer_metric.snapshot().requests, peer_before.requests);
    }
}

TEST_F(P2PClientCrossProcessTest, RegexDeleteReportsStalePeer) {
    ASSERT_NE(client_->get_metrics(), nullptr);
    const auto& metric = client_->get_metrics()->remove_by_regex;
    const std::string key = "p2p_regex_partial";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    for (const auto& owner : {client_, client2_}) {
        auto data = make_buffer_(owner, "partial");
        std::vector<Slice> slices{{data.data(), data.size()}};
        ASSERT_TRUE(owner->put(key, slices, local).has_value());
    }
    // The endpoint now belongs to a different client.
    auto& master = client_->get_master_client();
    P2PRegisterClientRequest stale;
    stale.client_id = GenerateUuid();
    stale.ip_address = client2_->local_ip_;
    stale.rpc_port = client2_->get_rpc_port();
    ASSERT_TRUE(master.register_client(stale).has_value());
    const auto before = metric.snapshot();
    auto result = client_->remove_by_regex(key);
    ASSERT_TRUE(master.unregister_client(stale.client_id).has_value());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::CLIENT_NOT_FOUND);
    EXPECT_FALSE(client_->data_manager_->exist(key));
    EXPECT_FALSE(client2_->data_manager_->exist(key));
    const auto partial = metric.snapshot();
    EXPECT_EQ(partial.requests, before.requests + 1);
    EXPECT_EQ(partial.failures, before.failures + 1);
    auto retry = client_->remove_by_regex(key);
    ASSERT_TRUE(retry.has_value());
    EXPECT_EQ(*retry, 0);
    const auto after = metric.snapshot();
    EXPECT_EQ(after.requests, before.requests + 2);
    EXPECT_EQ(after.failures, partial.failures);
}

TEST_F(P2PClientCrossProcessTest, RemoveAllCountsKeysOnBothClients) {
    // The existing fixture shares clients between cases.
    ASSERT_NE(client_->get_metrics(), nullptr);
    ASSERT_NE(client2_->get_metrics(), nullptr);
    const auto before = client_->get_metrics()->remove_all.snapshot();
    const auto peer_before = client2_->get_metrics()->remove_all.snapshot();
    ASSERT_TRUE(client_->remove_all_local().has_value());
    ASSERT_TRUE(client2_->remove_all_local().has_value());
    const std::string shared_key = "p2p_remove_all_shared";
    const std::string a_key = "p2p_remove_all_only_a";
    const std::string b_key = "p2p_remove_all_only_b";
    const std::string data = "remove-all-data";
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    for (bool force : {false, true}) {
        for (const auto& client : {client_, client2_}) {
            auto source = make_buffer_(client, data);
            std::vector<Slice> slices{{source.data(), source.size()}};
            const auto& own_key = client == client_ ? a_key : b_key;
            for (const auto& key : {shared_key, own_key}) {
                ASSERT_TRUE(client->put(key, slices, local).has_value());
                auto read = client->get(key);
                ASSERT_TRUE(read.has_value()) << read.error();
                EXPECT_EQ(std::string(static_cast<const char*>((*read)->ptr()),
                                      (*read)->size()),
                          data);
            }
        }

        auto removed = client_->remove_all(force);
        ASSERT_TRUE(removed.has_value()) << removed.error();
        // The shared key counts once on each client: 2 + 1 + 1.
        EXPECT_EQ(*removed, 4);
        for (const auto& client : {client_, client2_}) {
            for (const auto& key : {shared_key, a_key, b_key}) {
                auto missing = client->get(key);
                ASSERT_FALSE(missing.has_value());
                EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
            }
        }
        auto empty = client_->remove_all(force);
        ASSERT_TRUE(empty.has_value());
        EXPECT_EQ(*empty, 0);
    }
    // Both empty calls count. Explicit local cleanup and peer work do not.
    const auto after = client_->get_metrics()->remove_all.snapshot();
    EXPECT_EQ(after.requests, before.requests + 4);
    EXPECT_EQ(after.failures, before.failures);
    EXPECT_EQ(client2_->get_metrics()->remove_all.snapshot().requests,
              peer_before.requests);
}

TEST_F(P2PClientCrossProcessTest, RemoveAllCountsPartialFailureOnce) {
    ASSERT_NE(client_->get_metrics(), nullptr);
    const std::string key = "remove_all_partial";
    auto data = make_buffer_(client_, "partial");
    std::vector<Slice> slices{{data.data(), data.size()}};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    ASSERT_TRUE(client_->put(key, slices, local).has_value());

    auto& master = client_->get_master_client();
    P2PRegisterClientRequest stale;
    stale.client_id = GenerateUuid();
    stale.ip_address = client2_->local_ip_;
    stale.rpc_port = client2_->get_rpc_port();
    ASSERT_TRUE(master.register_client(stale).has_value());
    const auto before = client_->get_metrics()->remove_all.snapshot();
    const auto result = client_->remove_all();
    ASSERT_TRUE(master.unregister_client(stale.client_id).has_value());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::CLIENT_NOT_FOUND);
    EXPECT_FALSE(client_->data_manager_->exist(key));
    ASSERT_TRUE(client_->remove_all().has_value());
    const auto after = client_->get_metrics()->remove_all.snapshot();
    EXPECT_EQ(after.requests, before.requests + 2);
    EXPECT_EQ(after.failures, before.failures + 1);
}

TEST_F(P2PClientCrossProcessTest, ForwardRemotePutAndGet) {
    const std::vector<std::string> transfer_modes = {"te", "memcpy"};
    for (const auto& mode : transfer_modes) {
        SCOPED_TRACE("local_transfer_mode=" + mode);

        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        const std::string host = "localhost:" + std::to_string(port);
        auto remote_writer = create_p2p_client_(host, /*rpc_port=*/0, mode,
                                                TransferDirectionMode::FORWARD);
        ASSERT_NE(remote_writer, nullptr);

        const std::string key = "p2p_fwd_put_get_" + mode + "_" + host;
        const auto payload =
            make_buffer_(remote_writer, "forward_payload_" + mode + "_data");

        P2PWriteRouteConfig route;
        route.remote_weight = 1.0;  // force remote
        route.local_write_waterline = 0.0;
        route.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;

        std::vector<Slice> slices;
        slices.emplace_back(
            Slice{const_cast<char*>(payload.data()), payload.size()});
        auto put_res = remote_writer->put(key, slices, route);
        ASSERT_TRUE(put_res.has_value())
            << "Forward Put failed mode=" << mode
            << " err=" << static_cast<int>(put_res.error());

        // confirm the object is visible on the owner peer (suite client_).
        auto exist_on_owner = client_->is_exist(key);
        ASSERT_TRUE(exist_on_owner.has_value())
            << "Owner IsExist failed mode=" << mode
            << " err=" << static_cast<int>(exist_on_owner.error());
        EXPECT_TRUE(exist_on_owner.value())
            << "Forward Put should leave key on owner peer, mode=" << mode;

        P2PReadRouteConfig rcfg;
        rcfg.max_candidates = P2PReadRouteConfig::RETURN_ALL_CANDIDATES;

        auto* metrics = remote_writer->get_metrics();
        ASSERT_NE(metrics, nullptr);
        const auto remote_hits = metrics->remote_request.get_hits.value();
        auto buf = make_buffer_(remote_writer, payload.size());
        auto get_res =
            remote_writer->get(key, {(void*)buf.data()}, {buf.size()}, rcfg);
        ASSERT_TRUE(get_res.has_value())
            << "Forward Get failed mode=" << mode
            << " err=" << static_cast<int>(get_res.error());
        EXPECT_EQ(static_cast<size_t>(get_res.value()), payload.size());
        ASSERT_EQ(buf.size(), payload.size());
        EXPECT_EQ(0, std::memcmp(buf.data(), payload.data(), payload.size()));
        EXPECT_EQ(metrics->remote_request.get_hits.value(), remote_hits + 1);
    }
}

// FORWARD remote BatchPut + batch_get (raw buffers and allocator paths).

TEST_F(P2PClientCrossProcessTest, ForwardRemoteBatchPutAndBatchGet) {
    const std::vector<std::string> transfer_modes = {"te", "memcpy"};
    for (const auto& mode : transfer_modes) {
        SCOPED_TRACE("local_transfer_mode=" + mode);

        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        const std::string host = "localhost:" + std::to_string(port);
        auto remote_writer = create_p2p_client_(host, /*rpc_port=*/0, mode,
                                                TransferDirectionMode::FORWARD);
        ASSERT_NE(remote_writer, nullptr);

        const int batch_size = 6;
        std::vector<std::string> keys;
        std::vector<std::span<char>> payloads;
        std::vector<std::vector<Slice>> batched_slices;

        keys.reserve(batch_size);
        payloads.reserve(batch_size);
        batched_slices.reserve(batch_size);
        for (int i = 0; i < batch_size; ++i) {
            std::string key_prefix = "p2p_fwd_remote_batch_" + mode + "_";
            keys.push_back(key_prefix + "key_" + std::to_string(i));
            payloads.push_back(make_buffer_(
                remote_writer, key_prefix + "payload_" + std::to_string(i)));
        }
        for (int i = 0; i < batch_size; ++i) {
            std::vector<Slice> slices;
            slices.emplace_back(Slice{const_cast<char*>(payloads[i].data()),
                                      payloads[i].size()});
            batched_slices.push_back(std::move(slices));
        }

        P2PWriteRouteConfig remote_put_config;
        remote_put_config.remote_weight = 1.0;  // force remote
        remote_put_config.local_write_waterline = 0.0;
        remote_put_config.max_candidates =
            P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;

        auto put_results =
            remote_writer->batch_put(keys, batched_slices, remote_put_config);
        ASSERT_EQ(put_results.size(), static_cast<size_t>(batch_size));
        for (size_t i = 0; i < put_results.size(); ++i) {
            ASSERT_TRUE(put_results[i].has_value())
                << "Forward BatchPut failed mode=" << mode << " key=" << keys[i]
                << " err=" << static_cast<int>(put_results[i].error());
        }

        for (const auto& key : keys) {
            auto exist_on_owner = client_->is_exist(key);
            ASSERT_TRUE(exist_on_owner.has_value())
                << "Owner IsExist failed mode=" << mode << " key=" << key
                << " err=" << static_cast<int>(exist_on_owner.error());
            EXPECT_TRUE(exist_on_owner.value())
                << "Forward BatchPut should leave key on owner peer, key="
                << key << " mode=" << mode;
        }

        P2PReadRouteConfig read_config;
        read_config.max_candidates = P2PReadRouteConfig::RETURN_ALL_CANDIDATES;

        std::vector<std::span<char>> read_payloads(batch_size);
        std::vector<std::vector<void*>> all_buffers(batch_size);
        std::vector<std::vector<size_t>> all_sizes(batch_size);
        for (int i = 0; i < batch_size; ++i) {
            read_payloads[i] = make_buffer_(remote_writer, payloads[i].size());
            all_buffers[i].push_back(read_payloads[i].data());
            all_sizes[i].push_back(read_payloads[i].size());
        }

        auto batch_get_results =
            remote_writer->batch_get(keys, all_buffers, all_sizes, read_config);
        ASSERT_EQ(batch_get_results.size(), static_cast<size_t>(batch_size));
        for (int i = 0; i < batch_size; ++i) {
            ASSERT_TRUE(batch_get_results[i].has_value())
                << "Forward BatchGet(raw) failed mode=" << mode
                << " key=" << keys[i]
                << " err=" << static_cast<int>(batch_get_results[i].error());
            EXPECT_EQ(static_cast<size_t>(batch_get_results[i].value()),
                      payloads[i].size());
            ASSERT_EQ(read_payloads[i].size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(read_payloads[i].data(),
                                     payloads[i].data(), payloads[i].size()));
        }

        auto batch_get_handles = remote_writer->batch_get(keys, read_config);
        ASSERT_EQ(batch_get_handles.size(), static_cast<size_t>(batch_size));
        for (int i = 0; i < batch_size; ++i) {
            ASSERT_TRUE(batch_get_handles[i].has_value())
                << "Forward BatchGet(allocator) failed mode=" << mode
                << " key=" << keys[i]
                << " err=" << static_cast<int>(batch_get_handles[i].error());
            auto buffer_handle = batch_get_handles[i].value();
            ASSERT_NE(buffer_handle, nullptr);
            ASSERT_EQ(buffer_handle->size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(buffer_handle->ptr(), payloads[i].data(),
                                     payloads[i].size()));
        }
    }
}

// ============================================================================
// TE async poll offload: functional correctness (0 = sync wait, >0 = poll pool)
// Multi-key batch covers concurrent per-key chains; single-key would be
// redundant.
// ============================================================================

TEST_F(P2PClientCrossProcessTest, TeAsyncPollForwardRemoteBatchPutAndGet) {
    const std::vector<size_t> te_async_poll_workers = {0, 4};
    constexpr int BATCH_SIZE = 6;
    for (size_t te_async : te_async_poll_workers) {
        SCOPED_TRACE("te_async_poll_worker_num=" + std::to_string(te_async));

        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        const std::string host = "localhost:" + std::to_string(port);
        auto remote_writer =
            create_p2p_client_(host, /*rpc_port=*/0, "te",
                               TransferDirectionMode::FORWARD, te_async);
        ASSERT_NE(remote_writer, nullptr);

        std::vector<std::string> keys;
        std::vector<std::span<char>> payloads;
        std::vector<std::vector<Slice>> batched_slices;
        keys.reserve(BATCH_SIZE);
        payloads.reserve(BATCH_SIZE);
        batched_slices.reserve(BATCH_SIZE);
        for (int i = 0; i < BATCH_SIZE; ++i) {
            keys.push_back("p2p_te_async_fwd_batch_" +
                           std::to_string(te_async) + "_key_" +
                           std::to_string(i));
            payloads.push_back(make_buffer_(
                remote_writer, "payload_" + std::to_string(te_async) + "_" +
                                   std::to_string(i)));
        }
        for (int i = 0; i < BATCH_SIZE; ++i) {
            std::vector<Slice> slices;
            slices.emplace_back(Slice{const_cast<char*>(payloads[i].data()),
                                      payloads[i].size()});
            batched_slices.push_back(std::move(slices));
        }

        P2PWriteRouteConfig remote_put_config;
        remote_put_config.remote_weight = 1.0;
        remote_put_config.local_write_waterline = 0.0;
        remote_put_config.max_candidates =
            P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
        auto put_results =
            remote_writer->batch_put(keys, batched_slices, remote_put_config);
        ASSERT_EQ(put_results.size(), static_cast<size_t>(BATCH_SIZE));
        for (size_t i = 0; i < put_results.size(); ++i) {
            ASSERT_TRUE(put_results[i].has_value())
                << "Forward BatchPut failed te_async=" << te_async
                << " key=" << keys[i]
                << " err=" << static_cast<int>(put_results[i].error());
        }

        P2PReadRouteConfig read_config;
        read_config.max_candidates = P2PReadRouteConfig::RETURN_ALL_CANDIDATES;
        std::vector<std::span<char>> read_payloads(BATCH_SIZE);
        std::vector<std::vector<void*>> all_buffers(BATCH_SIZE);
        std::vector<std::vector<size_t>> all_sizes(BATCH_SIZE);
        for (int i = 0; i < BATCH_SIZE; ++i) {
            read_payloads[i] = make_buffer_(remote_writer, payloads[i].size());
            all_buffers[i].push_back(read_payloads[i].data());
            all_sizes[i].push_back(read_payloads[i].size());
        }

        auto batch_get_results =
            remote_writer->batch_get(keys, all_buffers, all_sizes, read_config);
        ASSERT_EQ(batch_get_results.size(), static_cast<size_t>(BATCH_SIZE));
        for (int i = 0; i < BATCH_SIZE; ++i) {
            ASSERT_TRUE(batch_get_results[i].has_value())
                << "Forward BatchGet failed te_async=" << te_async
                << " key=" << keys[i]
                << " err=" << static_cast<int>(batch_get_results[i].error());
            EXPECT_EQ(static_cast<size_t>(batch_get_results[i].value()),
                      payloads[i].size());
            ASSERT_EQ(read_payloads[i].size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(read_payloads[i].data(),
                                     payloads[i].data(), payloads[i].size()));
        }
    }
}

TEST_F(P2PClientCrossProcessTest, TeAsyncPollReverseRemoteBatchPutAndGet) {
    const std::vector<size_t> te_async_poll_workers = {0, 4};
    constexpr int BATCH_SIZE = 6;
    for (size_t te_async : te_async_poll_workers) {
        SCOPED_TRACE("te_async_poll_worker_num=" + std::to_string(te_async));

        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        const std::string host = "localhost:" + std::to_string(port);
        auto remote_writer =
            create_p2p_client_(host, /*rpc_port=*/0, "te",
                               TransferDirectionMode::REVERSE, te_async);
        ASSERT_NE(remote_writer, nullptr);

        std::vector<std::string> keys;
        std::vector<std::span<char>> payloads;
        std::vector<std::vector<Slice>> batched_slices;
        keys.reserve(BATCH_SIZE);
        payloads.reserve(BATCH_SIZE);
        batched_slices.reserve(BATCH_SIZE);
        for (int i = 0; i < BATCH_SIZE; ++i) {
            keys.push_back("p2p_te_async_rev_batch_" +
                           std::to_string(te_async) + "_key_" +
                           std::to_string(i));
            payloads.push_back(make_buffer_(
                remote_writer, "rev_payload_" + std::to_string(te_async) + "_" +
                                   std::to_string(i)));
        }
        for (int i = 0; i < BATCH_SIZE; ++i) {
            std::vector<Slice> slices;
            slices.emplace_back(Slice{const_cast<char*>(payloads[i].data()),
                                      payloads[i].size()});
            batched_slices.push_back(std::move(slices));
        }

        P2PWriteRouteConfig remote_put_config;
        remote_put_config.remote_weight = 1.0;
        remote_put_config.local_write_waterline = 0.0;
        remote_put_config.max_candidates =
            P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;
        auto put_results =
            remote_writer->batch_put(keys, batched_slices, remote_put_config);
        ASSERT_EQ(put_results.size(), static_cast<size_t>(BATCH_SIZE));
        for (size_t i = 0; i < put_results.size(); ++i) {
            ASSERT_TRUE(put_results[i].has_value())
                << "Reverse BatchPut failed te_async=" << te_async
                << " key=" << keys[i]
                << " err=" << static_cast<int>(put_results[i].error());
        }

        P2PReadRouteConfig read_config;
        read_config.max_candidates = P2PReadRouteConfig::RETURN_ALL_CANDIDATES;
        std::vector<std::span<char>> read_payloads(BATCH_SIZE);
        std::vector<std::vector<void*>> all_buffers(BATCH_SIZE);
        std::vector<std::vector<size_t>> all_sizes(BATCH_SIZE);
        for (int i = 0; i < BATCH_SIZE; ++i) {
            read_payloads[i] = make_buffer_(remote_writer, payloads[i].size());
            all_buffers[i].push_back(read_payloads[i].data());
            all_sizes[i].push_back(read_payloads[i].size());
        }

        auto batch_get_results =
            remote_writer->batch_get(keys, all_buffers, all_sizes, read_config);
        ASSERT_EQ(batch_get_results.size(), static_cast<size_t>(BATCH_SIZE));
        for (int i = 0; i < BATCH_SIZE; ++i) {
            ASSERT_TRUE(batch_get_results[i].has_value())
                << "Reverse BatchGet failed te_async=" << te_async
                << " key=" << keys[i]
                << " err=" << static_cast<int>(batch_get_results[i].error());
            EXPECT_EQ(static_cast<size_t>(batch_get_results[i].value()),
                      payloads[i].size());
            ASSERT_EQ(read_payloads[i].size(), payloads[i].size());
            EXPECT_EQ(0, std::memcmp(read_payloads[i].data(),
                                     payloads[i].data(), payloads[i].size()));
        }
    }
}

// ============================================================================
// UnregisterClient / re-register / graceful Stop
// ============================================================================

TEST_F(P2PClientCrossProcessTest, UnregisterSwitchesToLocalOnly) {
    auto c = create_p2p_client_("localhost:18821");
    ASSERT_NE(c, nullptr);
    EXPECT_EQ(c->get_health_status(), "ONLINE");

    // Unregister -> stable LOCAL_ONLY (heartbeat stopped, no auto re-register).
    auto un = c->unregister_client();
    ASSERT_TRUE(un.has_value()) << static_cast<int>(un.error());
    EXPECT_EQ(c->get_health_status(), "LOCAL_ONLY");

    // Local read/write still works in local-only mode.
    const std::string key = "p2p_local_only_rw";
    const std::string data = "local-only-data";
    auto source = make_buffer_(c, data);
    std::vector<Slice> put_slices{{source.data(), source.size()}};
    ASSERT_TRUE(c->put(key, put_slices, P2PWriteRouteConfig{}).has_value());

    auto get_res = c->get(key);
    ASSERT_TRUE(get_res.has_value()) << get_res.error();
    EXPECT_EQ(std::string(static_cast<const char*>((*get_res)->ptr()),
                          (*get_res)->size()),
              data);

    ASSERT_TRUE(c->remove(key).has_value());
    auto missing = c->get(key);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto again = c->remove(key);
    ASSERT_FALSE(again.has_value());
    EXPECT_EQ(again.error(), ErrorCode::OBJECT_NOT_FOUND);

    ASSERT_TRUE(c->put(key, put_slices, P2PWriteRouteConfig{}).has_value());
    auto removed_all = c->remove_all();
    ASSERT_TRUE(removed_all.has_value());
    EXPECT_EQ(*removed_all, 1);
    missing = c->get(key);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto empty = c->remove_all();
    ASSERT_TRUE(empty.has_value());
    EXPECT_EQ(*empty, 0);
    ASSERT_NE(c->get_metrics(), nullptr);
    const auto counts = c->get_metrics()->build_sync_snapshot().removals;
    EXPECT_EQ(counts.remove.requests, 2);
    EXPECT_EQ(counts.remove.failures, 1);
    EXPECT_EQ(counts.remove_all.requests, 2);
    EXPECT_EQ(counts.remove_all.failures, 0);

    // (Re-registration back to FULL is driven via the public HTTP /register
    // endpoint and is covered by
    // P2PClientHttpEndpointsTest.HttpUnregisterThenRegister.)

    c->stop();
    c.reset();
}

TEST_F(P2PClientCrossProcessTest, MetricRemotePut) {
    auto* m_writer = GetP2PMetrics(client_.get());
    auto* m_owner = GetP2PMetrics(client2_.get());
    ASSERT_NE(m_writer, nullptr);
    ASSERT_NE(m_owner, nullptr);

    const std::string key = "metric_remote_put_key";
    const auto data = make_buffer_(client_, "metric_remote_put_payload");

    // Snapshot writer metrics
    auto before_total_put = m_writer->total_request.put_requests.value();
    auto before_remote_put = m_writer->remote_request.put_requests.value();
    auto before_remote_put_bytes = m_writer->remote_request.put_bytes.value();
    auto before_local_put = m_writer->local_request.put_requests.value();
    // Snapshot owner peer metrics
    auto before_peer_write =
        m_owner->peer_request_metrics.write_remote_data.requests.value();

    // Force remote write
    P2PWriteRouteConfig cfg;
    cfg.remote_weight = 1.0;
    cfg.local_write_waterline = 0.0;
    cfg.max_candidates = P2PWriteRouteConfig::RETURN_ALL_CANDIDATES;

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = client_->put(key, slices, cfg);
    ASSERT_TRUE(put_result.has_value())
        << "Remote Put failed: " << static_cast<int>(put_result.error());

    // Verify writer metrics: should go through remote path
    EXPECT_EQ(m_writer->total_request.put_requests.value(),
              before_total_put + 1);
    EXPECT_EQ(m_writer->remote_request.put_requests.value(),
              before_remote_put + 1);
    EXPECT_EQ(m_writer->remote_request.put_bytes.value(),
              before_remote_put_bytes + static_cast<int64_t>(data.size()));
    EXPECT_EQ(m_writer->local_request.put_requests.value(), before_local_put);

    // Verify owner received the write via peer RPC
    EXPECT_EQ(m_owner->peer_request_metrics.write_remote_data.requests.value(),
              before_peer_write + 1);
}

TEST_F(P2PClientCrossProcessTest, MetricRemoteGet) {
    auto* m_reader = GetP2PMetrics(client2_.get());
    ASSERT_NE(m_reader, nullptr);
    auto* m_owner = GetP2PMetrics(client_.get());
    ASSERT_NE(m_owner, nullptr);

    const std::string key = "metric_remote_get_key";
    const auto data = make_buffer_(client_, "metric_remote_get_payload");

    // First: client_ puts locally
    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = client_->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value());

    // Snapshot reader (client2_) metrics
    auto before_total_get = m_reader->total_request.get_requests.value();
    auto before_total_hits = m_reader->total_request.get_hits.value();
    auto before_local_get = m_reader->local_request.get_requests.value();
    auto before_local_misses = m_reader->local_request.get_misses.value();
    auto before_remote_get = m_reader->remote_request.get_requests.value();
    auto before_remote_hits = m_reader->remote_request.get_hits.value();
    auto before_remote_bytes = m_reader->remote_request.get_bytes.value();
    // Snapshot owner peer metrics (reverse mode: owner serves ReadRemoteData)
    auto before_peer_read_req =
        m_owner->peer_request_metrics.read_remote_data.requests.value();
    auto before_peer_read_hits =
        m_owner->peer_request_metrics.read_remote_data.hits.value();

    // client2_ reads -> local miss -> remote read from client_
    auto buf = make_buffer_(client2_, data.size());
    auto get_result = client2_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get_result.has_value())
        << "Remote Get failed: " << static_cast<int>(get_result.error());
    ASSERT_EQ(buf.size(), data.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

    // Verify reader metrics
    EXPECT_EQ(m_reader->total_request.get_requests.value(),
              before_total_get + 1);
    EXPECT_EQ(m_reader->total_request.get_hits.value(), before_total_hits + 1);
    // Local attempt: miss
    EXPECT_EQ(m_reader->local_request.get_requests.value(),
              before_local_get + 1);
    EXPECT_EQ(m_reader->local_request.get_misses.value(),
              before_local_misses + 1);
    // Remote attempt: hit
    EXPECT_EQ(m_reader->remote_request.get_requests.value(),
              before_remote_get + 1);
    EXPECT_EQ(m_reader->remote_request.get_hits.value(),
              before_remote_hits + 1);
    EXPECT_EQ(m_reader->remote_request.get_bytes.value(),
              before_remote_bytes + static_cast<int64_t>(data.size()));

    // Verify owner served the read via peer RPC
    EXPECT_EQ(m_owner->peer_request_metrics.read_remote_data.requests.value(),
              before_peer_read_req + 1);
    EXPECT_EQ(m_owner->peer_request_metrics.read_remote_data.hits.value(),
              before_peer_read_hits + 1);
}

}  // namespace mooncake::testing

namespace {

int RunMasterChildProcess() {
    google::InitGoogleLogging("P2PMasterChild");
    FLAGS_logtostderr = 1;
    const int result = mooncake::testing::RunP2PMasterTestChild();
    google::ShutdownGoogleLogging();
    return result;
}

int RunParentTests(int argc, char** argv) {
    google::InitGoogleLogging("P2PClientCrossProcessTest");
    FLAGS_logtostderr = 1;
    ::testing::InitGoogleTest(&argc, argv);
    const int result = RUN_ALL_TESTS();
    google::ShutdownGoogleLogging();
    return result;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 &&
        std::string_view(argv[1]) == mooncake::testing::P2P_MASTER_CHILD_MODE) {
        return RunMasterChildProcess();
    }
    return RunParentTests(argc, argv);
}
