// Client integration tests using an in-process P2P master over loopback RPC.

#include "p2p_client_integration_helper.h"

#include <chrono>
#include <cstdint>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "client/p2p_client_metric.h"
#include "common/network.h"
#include "common/types.h"

namespace mooncake::testing {

class P2PClientIntegrationTest : public P2PClientIntegrationTestBase {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("P2PClientIntegrationTest");
        FLAGS_logtostderr = 1;

        ASSERT_TRUE(master_.start()) << "Failed to start in-process P2P master";
        master_address_ = master_.master_address();
        client_ = create_p2p_client_("localhost");
        ASSERT_NE(client_, nullptr);
    }

    static void TearDownTestSuite() {
        client_.reset();
        master_.stop();
        google::ShutdownGoogleLogging();
    }

   private:
    inline static InProcP2PMaster master_;
};

// ============================================================================
// Put / get (local WRITE_LOCAL mode)
// ============================================================================

TEST_F(P2PClientIntegrationTest, PutAndGetLocal) {
    const std::string key = "p2p_local_put_get";
    const auto data = make_buffer_(client_, "Hello P2P world!");

    // Get metrics baseline before operations
    auto metrics_before = client_->serialize_metrics();
    ASSERT_TRUE(metrics_before.has_value());

    // Put
    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = client_->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value())
        << "Put failed: " << static_cast<int>(put_result.error());

    // Verify Put metrics: should have 1 local put request with correct bytes
    auto metrics_after_put = client_->serialize_metrics();
    ASSERT_TRUE(metrics_after_put.has_value());
    EXPECT_TRUE(metrics_after_put.value().find(
                    "mooncake_p2p_local_put_requests_total 1") !=
                std::string::npos);
    EXPECT_TRUE(metrics_after_put.value().find(
                    "mooncake_p2p_local_put_bytes_total " +
                    std::to_string(data.size())) != std::string::npos);

    // get (local mode reads from DataManager directly)
    auto buf = make_buffer_(client_, data.size());
    std::vector<Slice> get_slices;
    get_slices.emplace_back(Slice{buf.data(), buf.size()});

    auto query = client_->query(key);
    ASSERT_TRUE(query.has_value())
        << "Query failed: " << static_cast<int>(query.error());

    auto get_result = client_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get_result.has_value())
        << "Get failed: " << static_cast<int>(get_result.error());

    ASSERT_EQ(buf.size(), data.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

    // Verify Get metrics: should have 1 local get request with 1 hit
    auto metrics_after_get = client_->serialize_metrics();
    ASSERT_TRUE(metrics_after_get.has_value());
    EXPECT_TRUE(metrics_after_get.value().find(
                    "mooncake_p2p_local_get_requests_total 1") !=
                std::string::npos);
    EXPECT_TRUE(
        metrics_after_get.value().find("mooncake_p2p_local_get_hits_total 1") !=
        std::string::npos);
    EXPECT_TRUE(metrics_after_get.value().find(
                    "mooncake_p2p_local_get_bytes_total " +
                    std::to_string(data.size())) != std::string::npos);
}

// Contradictory config (waterline=0 + remote_weight=0, a dead-end combo)
// is rejected by BatchPut at the client side.

TEST_F(P2PClientIntegrationTest, ContradictoryConfigRejected) {
    const auto data = make_buffer_(client_, "contradictory_payload");
    P2PWriteRouteConfig cfg;
    cfg.remote_weight = 0.0;
    cfg.local_write_waterline =
        0.0;  // dead end: forbid local write + forbid remote route

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put = client_->put("contradictory_key", slices, cfg);
    ASSERT_FALSE(put.has_value());
    EXPECT_EQ(put.error(), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// IsExist
// ============================================================================

TEST_F(P2PClientIntegrationTest, IsExist) {
    const std::string key = "p2p_exist_test";
    const auto data = make_buffer_(client_, "exist_data");

    // Before put: key should be reported by master as non-existent
    auto exist_before = client_->is_exist(key);
    ASSERT_TRUE(exist_before.has_value());
    EXPECT_FALSE(exist_before.value());

    // Put data
    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = client_->put(key, slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value());

    // After put: should exist (via master, since AddReplica callback fired)
    auto exist_after = client_->is_exist(key);
    ASSERT_TRUE(exist_after.has_value());
    EXPECT_TRUE(exist_after.value());
}

// ============================================================================
// Get miss metrics
// ============================================================================

TEST_F(P2PClientIntegrationTest, GetMissMetrics) {
    const std::string key = "p2p_nonexistent_key_for_miss_test";

    // Get metrics baseline
    auto metrics_before = client_->serialize_metrics();
    ASSERT_TRUE(metrics_before.has_value());

    // Try to get a non-existent key (should be a miss)
    auto buf = make_buffer_(client_, 100);
    auto get_result = client_->get(key, {(void*)buf.data()}, {buf.size()});
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(get_result.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Verify Get miss metrics
    auto metrics_after = client_->serialize_metrics();
    ASSERT_TRUE(metrics_after.has_value());
    // The miss count should have increased
    EXPECT_TRUE(
        metrics_after.value().find("mooncake_p2p_total_get_misses_total") !=
        std::string::npos);
}

// ============================================================================
// Client initialization failure
// ============================================================================

TEST_F(P2PClientIntegrationTest, MissingTransferEngineFailsBeforePublication) {
    P2PClientService pending("P2PHANDSHAKE", 0, false, {}, false);
    EXPECT_EQ(pending.get_health_status(), "INITIALIZING");
    EXPECT_EQ(pending.get_rpc_port(), 0);
    P2PClientConfig config;
    config.local_hostname = "localhost";
    config.protocol = "rpc_only";
    EXPECT_EQ(pending.init(config), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(pending.get_rpc_port(), 0);
    auto read = pending.get("uninitialized");
    ASSERT_FALSE(read);
    EXPECT_EQ(read.error(), ErrorCode::INVALID_PARAMS);
    // The caller must stop the client after a failed direct Init.
    pending.stop();
    EXPECT_EQ(pending.get_health_status(), "STOPPED");
    pending.destroy();
}

TEST_F(P2PClientIntegrationTest, RejectsInvalidProtocolBeforeBorrowingEngine) {
    P2PClientConfig config;
    config.local_hostname = "localhost";
    config.transfer_engine = client_->transfer_engine_;
    ASSERT_NE(config.transfer_engine, nullptr);
    for (const auto* protocol : {"rpc_only", "unknown"}) {
        SCOPED_TRACE(protocol);
        config.protocol = protocol;
        P2PClientService pending("P2PHANDSHAKE", 0, false, {}, false);
        EXPECT_EQ(pending.init(config), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(pending.transfer_engine_, nullptr);
        EXPECT_EQ(pending.get_rpc_port(), 0);
        pending.stop();
        pending.destroy();
    }
}

TEST_F(P2PClientIntegrationTest, QueryReturnsReplicas) {
    const std::string key = "p2p_query_replica";
    const auto data = make_buffer_(client_, "replica_data");

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put = client_->put(key, slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put.has_value());

    auto query = client_->query(key);
    ASSERT_TRUE(query.has_value())
        << "Query failed: " << static_cast<int>(query.error());

    // P2P mode: replicas come from master's AddReplica record
    auto& replicas = query.value();
    EXPECT_GE(replicas.size(), 1u)
        << "Expected at least one replica descriptor";
}

// ============================================================================
// BatchIsExist
// ============================================================================

TEST_F(P2PClientIntegrationTest, BatchIsExist) {
    // Put a few keys
    std::vector<std::string> existing_keys;
    for (int i = 0; i < 3; ++i) {
        std::string key = "p2p_batch_exist_" + std::to_string(i);
        existing_keys.push_back(key);
        auto data = make_buffer_(client_, "data_" + std::to_string(i));
        std::vector<Slice> slices;
        slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
        auto put = client_->put(key, slices, P2PWriteRouteConfig{});
        ASSERT_TRUE(put.has_value());
    }

    // Mix existing and non-existing keys
    std::vector<std::string> query_keys = existing_keys;
    query_keys.push_back("p2p_batch_exist_NOT_1");
    query_keys.push_back("p2p_batch_exist_NOT_2");

    auto results = client_->batch_is_exist(query_keys);
    ASSERT_EQ(results.size(), query_keys.size());

    for (size_t i = 0; i < existing_keys.size(); ++i) {
        EXPECT_TRUE(results[i].has_value());
        EXPECT_TRUE(results[i].value())
            << "Key " << query_keys[i] << " should exist";
    }
    for (size_t i = existing_keys.size(); i < query_keys.size(); ++i) {
        EXPECT_TRUE(results[i].has_value());
        EXPECT_FALSE(results[i].value())
            << "Key " << query_keys[i] << " should not exist";
    }
}

// ============================================================================
// BatchPut + BatchQuery
// ============================================================================

TEST_F(P2PClientIntegrationTest, BatchPutAndBatchQuery) {
    const int batch_size = 5;
    std::vector<std::string> keys;
    std::vector<std::span<char>> payloads;
    std::vector<std::vector<Slice>> batched_slices;

    for (int i = 0; i < batch_size; ++i) {
        keys.push_back("p2p_batch_pq_" + std::to_string(i));
        payloads.push_back(
            make_buffer_(client_, "payload_" + std::to_string(i)));
    }
    for (int i = 0; i < batch_size; ++i) {
        std::vector<Slice> s;
        s.emplace_back(
            Slice{const_cast<char*>(payloads[i].data()), payloads[i].size()});
        batched_slices.push_back(std::move(s));
    }

    // BatchPut
    auto put_results =
        client_->batch_put(keys, batched_slices, P2PWriteRouteConfig{});
    ASSERT_EQ(put_results.size(), static_cast<size_t>(batch_size));
    for (auto& r : put_results) {
        EXPECT_TRUE(r.has_value())
            << "BatchPut element failed: " << static_cast<int>(r.error());
    }

    // BatchQuery
    auto query_results = client_->batch_query(keys);
    ASSERT_EQ(query_results.size(), static_cast<size_t>(batch_size));
    for (size_t i = 0; i < query_results.size(); ++i) {
        EXPECT_TRUE(query_results[i].has_value())
            << "BatchQuery failed for key: " << keys[i]
            << ", error: " << static_cast<int>(query_results[i].error());
    }
}

// ============================================================================
// RemoveAllLocal
// ============================================================================

TEST_F(P2PClientIntegrationTest, RemoveAllLocalEmpty) {
    // Establish a clean baseline first.
    auto baseline = client_->remove_all_local();
    ASSERT_TRUE(baseline.has_value()) << "Baseline RemoveAllLocal failed: "
                                      << static_cast<int>(baseline.error());

    // On a clean local cache, RemoveAllLocal should succeed and return 0.
    auto result = client_->remove_all_local();
    ASSERT_TRUE(result.has_value())
        << "RemoveAllLocal failed: " << static_cast<int>(result.error());
    EXPECT_EQ(result.value(), 0);
}

TEST_F(P2PClientIntegrationTest, RemoveAllLocalRemovesPutKeys) {
    // Clean baseline.
    auto baseline = client_->remove_all_local();
    ASSERT_TRUE(baseline.has_value()) << "Baseline RemoveAllLocal failed: "
                                      << static_cast<int>(baseline.error());

    const int NUM_KEYS = 3;
    std::vector<std::string> keys;
    std::vector<std::span<char>> payloads;
    keys.reserve(NUM_KEYS);
    payloads.reserve(NUM_KEYS);
    for (int i = 0; i < NUM_KEYS; ++i) {
        keys.push_back("p2p_remove_all_local_basic_" + std::to_string(i));
        payloads.push_back(
            make_buffer_(client_, "payload_basic_" + std::to_string(i)));
    }

    // Put several keys to populate local tiered cache.
    for (int i = 0; i < NUM_KEYS; ++i) {
        std::vector<Slice> slices;
        slices.emplace_back(
            Slice{const_cast<char*>(payloads[i].data()), payloads[i].size()});
        auto put = client_->put(keys[i], slices, P2PWriteRouteConfig{});
        ASSERT_TRUE(put.has_value()) << "Put failed for " << keys[i] << ": "
                                     << static_cast<int>(put.error());
    }

    // RemoveAllLocal should remove at least the NUM_KEYS we just put.
    auto removed = client_->remove_all_local();
    ASSERT_TRUE(removed.has_value())
        << "RemoveAllLocal failed: " << static_cast<int>(removed.error());
    EXPECT_EQ(removed.value(), static_cast<long>(NUM_KEYS));

    // After RemoveAllLocal, local Get for each key must return
    // OBJECT_NOT_FOUND, confirming local tiered cache has been cleared.
    for (int i = 0; i < NUM_KEYS; ++i) {
        auto buf = make_buffer_(client_, payloads[i].size());
        auto get = client_->get(keys[i], {(void*)buf.data()}, {buf.size()});
        ASSERT_FALSE(get.has_value())
            << "Get unexpectedly succeeded after RemoveAllLocal for "
            << keys[i];
        EXPECT_EQ(get.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST_F(P2PClientIntegrationTest, RemoveAllLocalIdempotent) {
    // Clean baseline.
    auto baseline = client_->remove_all_local();
    ASSERT_TRUE(baseline.has_value()) << "Baseline RemoveAllLocal failed: "
                                      << static_cast<int>(baseline.error());

    const int NUM_KEYS = 4;
    for (int i = 0; i < NUM_KEYS; ++i) {
        std::string key = "p2p_remove_all_local_idem_" + std::to_string(i);
        auto data = make_buffer_(client_, "idem_payload_" + std::to_string(i));
        std::vector<Slice> slices;
        slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
        auto put = client_->put(key, slices, P2PWriteRouteConfig{});
        ASSERT_TRUE(put.has_value()) << "Put failed for " << key << ": "
                                     << static_cast<int>(put.error());
    }

    // First call should report N > 0 keys removed.
    auto first = client_->remove_all_local();
    ASSERT_TRUE(first.has_value())
        << "First RemoveAllLocal failed: " << static_cast<int>(first.error());
    EXPECT_EQ(first.value(), 4);

    // Second consecutive call should succeed and report 0 (idempotent path,
    // also exercises the empty-collection branch).
    auto second = client_->remove_all_local();
    ASSERT_TRUE(second.has_value())
        << "Second RemoveAllLocal failed: " << static_cast<int>(second.error());
    EXPECT_EQ(second.value(), 0);
}

// ============================================================================
// remove_local (single-key)
// ============================================================================

TEST_F(P2PClientIntegrationTest, RemoveLocalAfterPut) {
    const std::string key = "p2p_remove_local_after_put";
    const auto data = make_buffer_(client_, "to_be_removed");

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put = client_->put(key, slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put.has_value())
        << "Put failed: " << static_cast<int>(put.error());

    auto removed = client_->remove_local(key);
    ASSERT_TRUE(removed.has_value())
        << "RemoveLocal failed: " << static_cast<int>(removed.error());

    auto buf = make_buffer_(client_, data.size());
    auto get = client_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_FALSE(get.has_value())
        << "Get unexpectedly succeeded after RemoveLocal";
    EXPECT_EQ(get.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(P2PClientIntegrationTest, RemoveLocalNonExistent) {
    const std::string key = "p2p_remove_local_never_put_xyz";
    auto removed = client_->remove_local(key);
    ASSERT_FALSE(removed.has_value())
        << "RemoveLocal unexpectedly succeeded for non-existent key";
    EXPECT_EQ(removed.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// ============================================================================
// Remove / RemoveAll
// ============================================================================

TEST_F(P2PClientIntegrationTest, RemoveLocalObject) {
    const std::string key = "p2p_remove_local_object";
    const std::string data = "local-remove-data";
    auto source = make_buffer_(client_, data);
    std::vector<Slice> slices{{source.data(), source.size()}};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;

    for (bool force : {false, true}) {
        ASSERT_TRUE(client_->put(key, slices, local).has_value());
        auto read = client_->get(key);
        ASSERT_TRUE(read.has_value()) << read.error();
        EXPECT_EQ(std::string(static_cast<const char*>((*read)->ptr()),
                              (*read)->size()),
                  data);

        auto removed = client_->remove(key, force);
        ASSERT_TRUE(removed.has_value()) << removed.error();
        auto missing = client_->get(key);
        ASSERT_FALSE(missing.has_value());
        EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
        auto again = client_->remove(key, force);
        ASSERT_FALSE(again.has_value());
        EXPECT_EQ(again.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

TEST_F(P2PClientIntegrationTest, RemoveMissingAndInvalidKeys) {
    auto missing = client_->remove("p2p_remove_never_written_key");
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto invalid = client_->remove("");
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(P2PClientIntegrationTest, RemoveByRegexIncludesUnpublishedKeys) {
    const std::string published = "local_regex_drop_1";
    const std::string unpublished = "local_regex_drop_2";
    const std::string keep = "local_regex_keep";
    const std::string pattern = "regex_drop_[0-9]";
    auto data = make_buffer_(client_, "regex_payload");
    std::vector<Slice> slices{{data.data(), data.size()}};
    P2PWriteRouteConfig local;
    local.remote_weight = 0.0;
    for (const auto& key : {published, unpublished, keep}) {
        ASSERT_TRUE(client_->put(key, slices, local).has_value());
    }

    // Hide one route without deleting its replica.
    auto& master = client_->get_master_client();
    auto routes = master.get_read_route(unpublished, P2PReadRouteConfig{});
    ASSERT_TRUE(routes.has_value());
    ASSERT_EQ(routes->size(), 1u);
    P2PWithdrawRouteRequest request{unpublished, client_->get_client_id(),
                                    routes->front().segment_id};
    ASSERT_TRUE(master.withdraw_route(request).has_value());
    auto hidden = master.exist_key(unpublished);
    ASSERT_TRUE(hidden.has_value());
    ASSERT_FALSE(*hidden);
    ASSERT_TRUE(master.get_key_clients(published).has_value());

    auto invalid = client_->remove_by_regex("[");
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(client_->data_manager_->exist(published));
    ASSERT_TRUE(client_->data_manager_->exist(unpublished));
    auto removed = client_->remove_by_regex(pattern);
    ASSERT_TRUE(removed.has_value()) << removed.error();
    EXPECT_EQ(*removed, 2);
    EXPECT_FALSE(client_->data_manager_->exist(published));
    EXPECT_FALSE(client_->data_manager_->exist(unpublished));
    auto withdrawn = master.exist_key(published);
    ASSERT_TRUE(withdrawn.has_value());
    EXPECT_FALSE(*withdrawn);
    EXPECT_TRUE(master.get_key_clients(keep).has_value());
    EXPECT_TRUE(client_->remove_local(keep).has_value());
}

TEST_F(P2PClientIntegrationTest, RemoveByRegexChecksLifetime) {
    P2PClientService pending("P2PHANDSHAKE", 0, false, {}, false);
    auto uninitialized = pending.remove_by_regex(".*");
    ASSERT_FALSE(uninitialized.has_value());
    EXPECT_EQ(uninitialized.error(), ErrorCode::INTERNAL_ERROR);

    pending.stop();
    auto stopped = pending.remove_by_regex(".*");
    ASSERT_FALSE(stopped.has_value());
    EXPECT_EQ(stopped.error(), ErrorCode::SHUTTING_DOWN);
}

// ============================================================================
// Query non-existent key should fail
// ============================================================================

TEST_F(P2PClientIntegrationTest, QueryNonExistentKey) {
    auto q = client_->query("totally_nonexistent_key_xyz");
    ASSERT_FALSE(q.has_value()) << "Query should fail for non-existent key";
    EXPECT_EQ(q.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// ============================================================================
// Large Put + Get round-trip
// ============================================================================

TEST_F(P2PClientIntegrationTest, LargePutGet) {
    const std::string key = "p2p_large_data";
    const size_t size = 4 * 1024 * 1024;  // 4 MB
    auto payload = make_buffer_(client_, size, 'X');

    // Put
    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{payload.data(), payload.size()});
    auto put = client_->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put.has_value())
        << "Large Put failed: " << static_cast<int>(put.error());

    // Get
    auto read_buf = make_buffer_(client_, size);
    std::vector<Slice> get_slices;
    get_slices.emplace_back(Slice{read_buf.data(), read_buf.size()});

    auto query = client_->query(key);
    ASSERT_TRUE(query.has_value());

    auto get = client_->get(key, {(void*)read_buf.data()}, {read_buf.size()});
    ASSERT_TRUE(get.has_value())
        << "Large Get failed: " << static_cast<int>(get.error());

    ASSERT_EQ(read_buf.size(), payload.size());
    EXPECT_EQ(0, std::memcmp(read_buf.data(), payload.data(), payload.size()));
}

TEST_F(P2PClientIntegrationTest, LocalPutGetWithTeTransferMode) {
    const int port = GetFreeTcpPort();
    ASSERT_GT(port, 0);
    auto te_client = create_p2p_client_("localhost:" + std::to_string(port),
                                        /*rpc_port=*/0, "te");
    ASSERT_NE(te_client, nullptr);

    const std::string key = "p2p_local_te_put_get";
    const size_t HALF = 1024;
    std::vector<char> part1(HALF, 'A');
    std::vector<char> part2(HALF, 'B');
    std::vector<char> read_buf(HALF * 2, 0);

    // TE local transfer path needs registered source/destination buffers.
    auto reg1 = te_client->register_local_memory(part1.data(), part1.size(),
                                                 "*", false, false);
    auto reg2 = te_client->register_local_memory(part2.data(), part2.size(),
                                                 "*", false, false);
    auto reg3 = te_client->register_transfer_buffer(read_buf.data(),
                                                    read_buf.size(), "*");
    ASSERT_TRUE(reg1.has_value());
    ASSERT_TRUE(reg2.has_value());
    ASSERT_TRUE(reg3.has_value());

    std::vector<Slice> put_slices = {Slice{part1.data(), part1.size()},
                                     Slice{part2.data(), part2.size()}};
    auto put_result = te_client->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value())
        << "Put failed: " << static_cast<int>(put_result.error());

    auto get_result =
        te_client->get(key, {(void*)read_buf.data()}, {read_buf.size()});
    ASSERT_TRUE(get_result.has_value())
        << "Get failed: " << static_cast<int>(get_result.error());
    ASSERT_EQ(static_cast<size_t>(get_result.value()), read_buf.size());

    EXPECT_EQ(0, std::memcmp(read_buf.data(), part1.data(), part1.size()));
    EXPECT_EQ(0, std::memcmp(read_buf.data() + part1.size(), part2.data(),
                             part2.size()));

    auto unreg1 = te_client->unregister_local_memory(part1.data(), false);
    auto unreg2 = te_client->unregister_local_memory(part2.data(), false);
    auto unreg3 = te_client->unregister_local_memory(read_buf.data());
    EXPECT_TRUE(unreg1.has_value());
    EXPECT_TRUE(unreg2.has_value());
    EXPECT_TRUE(unreg3.has_value());
}

TEST_F(P2PClientIntegrationTest, LocalGetBufferHandleWithTeTransferMode) {
    const int port = GetFreeTcpPort();
    ASSERT_GT(port, 0);
    auto te_client = create_p2p_client_("localhost:" + std::to_string(port),
                                        /*rpc_port=*/0, "te");
    ASSERT_NE(te_client, nullptr);

    const std::string key = "p2p_local_te_get_buffer";
    std::vector<char> payload(2048, 'R');

    auto reg_src = te_client->register_local_memory(
        payload.data(), payload.size(), "*", false, false);
    ASSERT_TRUE(reg_src.has_value());

    std::vector<Slice> put_slices = {{payload.data(), payload.size()}};
    auto put_result = te_client->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value())
        << "Put failed: " << static_cast<int>(put_result.error());

    auto allocator = ClientBufferAllocator::create(payload.size());
    ASSERT_NE(allocator, nullptr);
    auto reg_dst = te_client->register_transfer_buffer(allocator->get_base(),
                                                       allocator->size(), "*");
    ASSERT_TRUE(reg_dst.has_value());

    auto get_result = te_client->get(key, P2PReadRouteConfig{}, allocator);
    ASSERT_TRUE(get_result.has_value())
        << "Get(buffer) failed: " << static_cast<int>(get_result.error());

    auto buffer_handle = get_result.value();
    ASSERT_NE(buffer_handle, nullptr);
    ASSERT_EQ(buffer_handle->size(), payload.size());
    EXPECT_EQ(
        0, std::memcmp(buffer_handle->ptr(), payload.data(), payload.size()));

    auto unreg_dst = te_client->unregister_local_memory(allocator->get_base());
    auto unreg_src = te_client->unregister_local_memory(payload.data(), false);
    EXPECT_TRUE(unreg_dst.has_value());
    EXPECT_TRUE(unreg_src.has_value());
}

// ============================================================================
// Metric integration tests (delta-based, direct counter assertions)
// ============================================================================

TEST_F(P2PClientIntegrationTest, MetricLocalPutGet_TE) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);

    const std::string key = "metric_local_te_key";
    const auto data = make_buffer_(client_, "metric_te_payload_data");

    // Snapshot before
    auto before_total_put_req = m->total_request.put_requests.value();
    auto before_total_put_bytes = m->total_request.put_bytes.value();
    auto before_local_put_req = m->local_request.put_requests.value();
    auto before_local_put_bytes = m->local_request.put_bytes.value();
    auto before_remote_put_req = m->remote_request.put_requests.value();

    // put (default config -> local write)
    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = client_->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value())
        << "Put failed: " << static_cast<int>(put_result.error());

    // Verify put metrics
    EXPECT_EQ(m->total_request.put_requests.value(), before_total_put_req + 1);
    EXPECT_EQ(m->total_request.put_bytes.value(),
              before_total_put_bytes + static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->local_request.put_requests.value(), before_local_put_req + 1);
    EXPECT_EQ(m->local_request.put_bytes.value(),
              before_local_put_bytes + static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->remote_request.put_requests.value(), before_remote_put_req);

    // Snapshot before get
    auto before_total_get_req = m->total_request.get_requests.value();
    auto before_total_get_hits = m->total_request.get_hits.value();
    auto before_total_get_bytes = m->total_request.get_bytes.value();
    auto before_local_get_req = m->local_request.get_requests.value();
    auto before_local_get_hits = m->local_request.get_hits.value();
    auto before_remote_get_req = m->remote_request.get_requests.value();

    // get (local hit)
    auto buf = make_buffer_(client_, data.size());
    auto get_result = client_->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get_result.has_value())
        << "Get failed: " << static_cast<int>(get_result.error());
    ASSERT_EQ(buf.size(), data.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

    // Verify get metrics
    EXPECT_EQ(m->total_request.get_requests.value(), before_total_get_req + 1);
    EXPECT_EQ(m->total_request.get_hits.value(), before_total_get_hits + 1);
    EXPECT_EQ(m->total_request.get_bytes.value(),
              before_total_get_bytes + static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->local_request.get_requests.value(), before_local_get_req + 1);
    EXPECT_EQ(m->local_request.get_hits.value(), before_local_get_hits + 1);
    EXPECT_EQ(m->remote_request.get_requests.value(), before_remote_get_req);
}

TEST_F(P2PClientIntegrationTest, MetricLocalPutGet_Memcpy) {
    auto c = create_p2p_client_("localhost:18830", 0, "memcpy");
    ASSERT_NE(c, nullptr);

    auto* m = GetP2PMetrics(c.get());
    ASSERT_NE(m, nullptr);

    const std::string key = "metric_local_memcpy_key";
    const auto data = make_buffer_(c, "metric_memcpy_payload");

    // Put
    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto put_result = c->put(key, put_slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(put_result.has_value())
        << "Memcpy Put failed: " << static_cast<int>(put_result.error());

    EXPECT_EQ(m->total_request.put_requests.value(), 1);
    EXPECT_EQ(m->total_request.put_bytes.value(),
              static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->local_request.put_requests.value(), 1);
    EXPECT_EQ(m->local_request.put_bytes.value(),
              static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->remote_request.put_requests.value(), 0);

    // Get
    auto buf = make_buffer_(c, data.size());
    auto get_result = c->get(key, {(void*)buf.data()}, {buf.size()});
    ASSERT_TRUE(get_result.has_value())
        << "Memcpy Get failed: " << static_cast<int>(get_result.error());
    ASSERT_EQ(buf.size(), data.size());
    EXPECT_EQ(0, std::memcmp(buf.data(), data.data(), data.size()));

    EXPECT_EQ(m->total_request.get_requests.value(), 1);
    EXPECT_EQ(m->total_request.get_hits.value(), 1);
    EXPECT_EQ(m->total_request.get_bytes.value(),
              static_cast<int64_t>(data.size()));
    EXPECT_EQ(m->local_request.get_requests.value(), 1);
    EXPECT_EQ(m->local_request.get_hits.value(), 1);
    EXPECT_EQ(m->remote_request.get_requests.value(), 0);

    c->stop();
    c.reset();
}

TEST_F(P2PClientIntegrationTest, MetricGetMiss) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);

    const std::string key =
        "metric_nonexistent_key_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());

    auto before_total_get = m->total_request.get_requests.value();
    auto before_total_misses = m->total_request.get_misses.value();
    auto before_total_hits = m->total_request.get_hits.value();
    auto before_local_get = m->local_request.get_requests.value();
    auto before_local_misses = m->local_request.get_misses.value();

    auto buf = make_buffer_(client_, 64);
    auto get_result = client_->get(key, {(void*)buf.data()}, {buf.size()});
    EXPECT_FALSE(get_result.has_value());
    EXPECT_EQ(get_result.error(), ErrorCode::OBJECT_NOT_FOUND);

    EXPECT_EQ(m->total_request.get_requests.value(), before_total_get + 1);
    EXPECT_EQ(m->total_request.get_misses.value(), before_total_misses + 1);
    EXPECT_EQ(m->total_request.get_hits.value(), before_total_hits);
    EXPECT_EQ(m->local_request.get_requests.value(), before_local_get + 1);
    EXPECT_EQ(m->local_request.get_misses.value(), before_local_misses + 1);
}

TEST_F(P2PClientIntegrationTest, MetricBatchPutGet) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);

    const int batch_size = 3;
    std::vector<std::string> keys;
    std::vector<std::span<char>> payloads;
    std::vector<std::vector<Slice>> batched_slices;
    int64_t total_bytes = 0;

    for (int i = 0; i < batch_size; ++i) {
        keys.push_back("metric_batch_key_" + std::to_string(i));
        payloads.push_back(
            make_buffer_(client_, "metric_batch_payload_" + std::to_string(i)));
        total_bytes += static_cast<int64_t>(payloads[i].size());
    }
    for (int i = 0; i < batch_size; ++i) {
        std::vector<Slice> s;
        s.emplace_back(
            Slice{const_cast<char*>(payloads[i].data()), payloads[i].size()});
        batched_slices.push_back(std::move(s));
    }

    // Snapshot before batch put
    auto before_total_put_req = m->total_request.put_requests.value();
    auto before_total_put_bytes = m->total_request.put_bytes.value();
    auto before_local_put_req = m->local_request.put_requests.value();

    auto put_results =
        client_->batch_put(keys, batched_slices, P2PWriteRouteConfig{});
    ASSERT_EQ(put_results.size(), static_cast<size_t>(batch_size));
    for (auto& r : put_results) {
        ASSERT_TRUE(r.has_value())
            << "BatchPut failed: " << static_cast<int>(r.error());
    }

    EXPECT_EQ(m->total_request.put_requests.value(),
              before_total_put_req + batch_size);
    EXPECT_EQ(m->total_request.put_bytes.value(),
              before_total_put_bytes + total_bytes);
    EXPECT_EQ(m->local_request.put_requests.value(),
              before_local_put_req + batch_size);

    // Snapshot before batch get
    auto before_total_get_req = m->total_request.get_requests.value();
    auto before_total_get_hits = m->total_request.get_hits.value();
    auto before_local_get_req = m->local_request.get_requests.value();
    auto before_local_get_hits = m->local_request.get_hits.value();

    std::vector<std::span<char>> bufs(batch_size);
    std::vector<std::vector<void*>> all_buffers(batch_size);
    std::vector<std::vector<size_t>> all_sizes(batch_size);
    for (int i = 0; i < batch_size; ++i) {
        bufs[i] = make_buffer_(client_, payloads[i].size());
        all_buffers[i].push_back(bufs[i].data());
        all_sizes[i].push_back(bufs[i].size());
    }

    auto get_results =
        client_->batch_get(keys, all_buffers, all_sizes, P2PReadRouteConfig{});
    ASSERT_EQ(get_results.size(), static_cast<size_t>(batch_size));
    for (int i = 0; i < batch_size; ++i) {
        ASSERT_TRUE(get_results[i].has_value())
            << "BatchGet failed: " << static_cast<int>(get_results[i].error());
    }

    EXPECT_EQ(m->total_request.get_requests.value(),
              before_total_get_req + batch_size);
    EXPECT_EQ(m->total_request.get_hits.value(),
              before_total_get_hits + batch_size);
    EXPECT_EQ(m->local_request.get_requests.value(),
              before_local_get_req + batch_size);
    EXPECT_EQ(m->local_request.get_hits.value(),
              before_local_get_hits + batch_size);
}

TEST_F(P2PClientIntegrationTest, MetricPutAlreadyExists) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);

    const std::string key = "metric_already_exists_key";
    const auto data = make_buffer_(client_, "metric_already_exists_payload");

    std::vector<Slice> slices;
    slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    auto first_put = client_->put(key, slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(first_put.has_value());

    // Snapshot before the duplicate put
    auto before_total_put_req = m->total_request.put_requests.value();
    auto before_total_put_bytes = m->total_request.put_bytes.value();
    auto before_local_put_req = m->local_request.put_requests.value();
    auto before_local_put_bytes = m->local_request.put_bytes.value();
    auto before_remote_put_req = m->remote_request.put_requests.value();

    // Duplicate put is surfaced as success (idempotent rewrite).
    auto second_put = client_->put(key, slices, P2PWriteRouteConfig{});
    ASSERT_TRUE(second_put.has_value());

    // The already-exists write is ignored in every metric layer.
    EXPECT_EQ(m->total_request.put_requests.value(), before_total_put_req);
    EXPECT_EQ(m->total_request.put_bytes.value(), before_total_put_bytes);
    EXPECT_EQ(m->local_request.put_requests.value(), before_local_put_req);
    EXPECT_EQ(m->local_request.put_bytes.value(), before_local_put_bytes);
    EXPECT_EQ(m->remote_request.put_requests.value(), before_remote_put_req);
}

TEST_F(P2PClientIntegrationTest, MetricPutFailure) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);

    // Snapshot before
    auto before_total_put_req = m->total_request.put_requests.value();
    auto before_total_put_fail = m->total_request.put_failures.value();
    auto before_local_put_req = m->local_request.put_requests.value();

    // Mismatched keys/slices sizes fail validation with INVALID_PARAMS for
    // every key.
    std::vector<std::string> keys = {"metric_fail_key_0", "metric_fail_key_1"};
    auto payload = make_buffer_(client_, "metric_fail_payload");
    std::vector<std::vector<Slice>> slices;
    slices.emplace_back(std::vector<Slice>{
        Slice{const_cast<char*>(payload.data()), payload.size()}});

    auto results = client_->batch_put(keys, slices, P2PWriteRouteConfig{});
    ASSERT_EQ(results.size(), keys.size());
    for (auto& r : results) {
        EXPECT_FALSE(r.has_value());
        EXPECT_EQ(r.error(), ErrorCode::INVALID_PARAMS);
    }

    EXPECT_EQ(m->total_request.put_requests.value(),
              before_total_put_req + static_cast<int64_t>(keys.size()));
    EXPECT_EQ(m->total_request.put_failures.value(),
              before_total_put_fail + static_cast<int64_t>(keys.size()));
    // Validation failed before any local write was attempted.
    EXPECT_EQ(m->local_request.put_requests.value(), before_local_put_req);
}

TEST_F(P2PClientIntegrationTest, KeyRetentionMetricsLifecycle) {
    auto* m = GetP2PMetrics(client_.get());
    ASSERT_NE(m, nullptr);
    ASSERT_NE(m->key_retention, nullptr);

    const std::string key = "p2p_key_retention_metric";
    const auto data = make_buffer_(client_, "retention payload");
    const auto before = m->key_retention->snapshot();

    std::vector<Slice> put_slices;
    put_slices.emplace_back(Slice{const_cast<char*>(data.data()), data.size()});
    ASSERT_TRUE(
        client_->put(key, put_slices, P2PWriteRouteConfig{}).has_value());

    // Let the key age into a non-zero bucket.
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));

    const auto mid = m->key_retention->snapshot();
    EXPECT_EQ(mid.live_count, before.live_count + 1);
    EXPECT_EQ(mid.removed_total, before.removed_total);

    ASSERT_TRUE(client_->remove_local(key).has_value());

    // RemoveLocal ends the key's lifetime and records it in the removed
    // lifetime distribution.
    const auto after = m->key_retention->snapshot();
    EXPECT_EQ(after.live_count, before.live_count);
    EXPECT_EQ(after.removed_total, before.removed_total + 1);

    auto serialized = client_->serialize_metrics();
    ASSERT_TRUE(serialized.has_value());
    const std::string& text = serialized.value();
    EXPECT_NE(text.find("mooncake_p2p_key_retention_live_count"),
              std::string::npos);
    EXPECT_NE(text.find("mooncake_p2p_key_retention_removed_total"),
              std::string::npos);
    // The RemoveLocal above fed the histogram, so buckets are serialized.
    EXPECT_NE(text.find("mooncake_p2p_key_retention_removed_age_"
                        "seconds_bucket"),
              std::string::npos);
    // Export scrape-time histograms; live-age samples require live keys.
    EXPECT_EQ(text.find("mooncake_p2p_key_retention_live_age_p"),
              std::string::npos);
    EXPECT_EQ(text.find("mooncake_p2p_key_retention_removed_age_p"),
              std::string::npos);
    EXPECT_EQ(text.find("mooncake_p2p_key_retention_all_lifetime_p"),
              std::string::npos);
    // The RemoveLocal above guarantees at least one removed sample, so
    // the all-lifetime histogram is present.
    EXPECT_NE(text.find("mooncake_p2p_key_retention_all_lifetime_seconds_"
                        "bucket"),
              std::string::npos);
    EXPECT_EQ(text.find("mooncake_p2p_key_retention_live_age_seconds_"
                        "bucket") != std::string::npos,
              after.live_count > 0);
}

}  // namespace mooncake::testing
