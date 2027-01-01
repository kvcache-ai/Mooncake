// Tests for mapping coro_rpc compatibility/protocol errors to Mooncake Store
// ErrorCodes across MasterClient and DummyClient (single and batch RPCs).

#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/utils.hpp>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "dummy_client.h"
#include "master_client.h"
#include "master_rpc_contract.h"
#include "real_client.h"
#include "rpc_helper.h"
#include "types.h"
#include "version.h"

namespace mooncake {
DECLARE_uint32(store_batch_get_fanout);
namespace {

struct IncompatibleWirePayload {
    uint64_t legacy_a = 0;
    uint64_t legacy_b = 0;
};
YLT_REFL(IncompatibleWirePayload, legacy_a, legacy_b);

// Minimal stub server handlers registered under explicit MasterRpcContract
// and RealClient route keys to exercise real coro_rpc wire framing and
// struct_pack deserialization without a full Master/TransferEngine stack.
tl::expected<std::string, ErrorCode> StubServiceReady() {
    return GetMooncakeStoreVersion();
}

// Wrong argument types relative to MasterRpcContract::ExistKey /
// BatchExistKey so the server rejects deserialization with
// coro_rpc::errc::invalid_rpc_arguments.
tl::expected<bool, ErrorCode> StubWrongArgSingle(uint64_t, uint64_t) {
    return true;
}

std::vector<tl::expected<bool, ErrorCode>> StubWrongArgBatch(uint64_t,
                                                             uint64_t) {
    return {};
}

// Matching argument types for MasterRpcContract::GetReplicaList /
// BatchGetReplicaList, but an incompatible return layout so the client fails
// response deserialization with coro_rpc::errc::invalid_rpc_result.
IncompatibleWirePayload StubWrongResultSingle(const std::string&,
                                              const std::string&) {
    return IncompatibleWirePayload{1, 2};
}

IncompatibleWirePayload StubWrongResultBatch(const std::vector<std::string>&,
                                             const std::string&) {
    return IncompatibleWirePayload{3, 4};
}

tl::expected<GetReplicaListResponse, ErrorCode> StubValidGetReplicaList(
    const std::string& key, const std::string& tenant) {
    if (key == "missing") {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    Replica::Descriptor desc;
    desc.id = 0x1000;
    desc.status = ReplicaStatus::COMPLETE;
    MemoryDescriptor mem;
    mem.buffer_descriptor.size_ = 4096;
    mem.buffer_descriptor.buffer_address_ = 0x1000;
    mem.buffer_descriptor.protocol_ = "tcp";
    mem.buffer_descriptor.transport_endpoint_ =
        "long_transport_endpoint_exceeding_sso_" + key;
    desc.descriptor_variant = std::move(mem);
    std::vector<Replica::Descriptor> replicas;
    replicas.push_back(std::move(desc));
    GetReplicaListResponse resp(std::move(replicas), /*lease_ttl_ms=*/5000,
                                /*object_checksum=*/0xCAFEBABE);
    resp.resolved_tenant_id = tenant;
    return resp;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
StubValidBatchGetReplicaList(const std::vector<std::string>& keys,
                             const std::string& tenant) {
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> out;
    out.reserve(keys.size());
    for (const auto& key : keys) {
        out.emplace_back(StubValidGetReplicaList(key, tenant));
    }
    return out;
}

tl::expected<BatchGetOffloadObjectResponse, ErrorCode>
StubValidBatchGetOffloadObject(const std::vector<std::string>& keys,
                               const std::vector<int64_t>&) {
    std::vector<uint64_t> ptrs(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) ptrs[i] = 0x2000 + i;
    return BatchGetOffloadObjectResponse(
        42, std::move(ptrs),
        "long_offload_transfer_engine_addr_exceeding_sso_" + keys.front(),
        5000);
}

// Minimal RealClient stubs for zero-buffer DummyClient startup.
tl::expected<void, ErrorCode> StubDummyServiceReady() { return {}; }

tl::expected<PingResponse, ErrorCode> StubDummyPing(const UUID&) {
    return PingResponse(0, ClientStatus::OK);
}

tl::expected<void, ErrorCode> StubDummyUnmapShm(const UUID&) { return {}; }

tl::expected<bool, ErrorCode> StubDummyIsExist(const std::string& key) {
    return key == "present";
}

std::vector<tl::expected<bool, ErrorCode>> StubDummyBatchIsExist(
    const std::vector<std::string>& keys) {
    std::vector<tl::expected<bool, ErrorCode>> out;
    out.reserve(keys.size());
    for (const auto& k : keys) {
        out.emplace_back(k == "present");
    }
    return out;
}

// Wrong argument/result layouts for DummyClient compatibility checks.
tl::expected<int64_t, ErrorCode> StubDummyWrongArgGetSize(uint64_t, uint64_t) {
    return 0;
}

IncompatibleWirePayload StubDummyWrongResultGetSize(const std::string&) {
    return IncompatibleWirePayload{5, 6};
}

class TcpRpcEnvTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (const char* value = std::getenv("MC_RPC_PROTOCOL")) {
            original_protocol_ = value;
        }
        ASSERT_EQ(::unsetenv("MC_RPC_PROTOCOL"), 0);
    }

    void TearDown() override {
        if (original_protocol_.has_value()) {
            EXPECT_EQ(::setenv("MC_RPC_PROTOCOL", original_protocol_->c_str(),
                               /*overwrite=*/1),
                      0);
        } else {
            EXPECT_EQ(::unsetenv("MC_RPC_PROTOCOL"), 0);
        }
    }

   private:
    std::optional<std::string> original_protocol_;
};

TEST(RpcErrorMappingTest, ErrorCodeValuesAndStrings) {
    EXPECT_EQ(static_cast<int32_t>(ErrorCode::RPC_NOT_SUPPORTED), -902);
    EXPECT_EQ(toString(ErrorCode::RPC_NOT_SUPPORTED), "RPC_NOT_SUPPORTED");

    EXPECT_EQ(static_cast<int32_t>(ErrorCode::RPC_INCOMPATIBLE), -903);
    EXPECT_EQ(toString(ErrorCode::RPC_INCOMPATIBLE), "RPC_INCOMPATIBLE");

    EXPECT_NE(ErrorCode::RPC_NOT_SUPPORTED, ErrorCode::RPC_FAIL);
    EXPECT_NE(ErrorCode::RPC_INCOMPATIBLE, ErrorCode::RPC_FAIL);
    EXPECT_NE(ErrorCode::RPC_NOT_SUPPORTED, ErrorCode::RPC_INCOMPATIBLE);
}

TEST(RpcErrorMappingTest, MapsCoroRpcErrorCodes) {
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::timed_out),
              ErrorCode::RPC_TIMEOUT);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::function_not_registered),
              ErrorCode::RPC_NOT_SUPPORTED);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::invalid_rpc_arguments),
              ErrorCode::RPC_INCOMPATIBLE);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::invalid_rpc_result),
              ErrorCode::RPC_INCOMPATIBLE);

    // Transient / generic transport failures remain RPC_FAIL.
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::io_error),
              ErrorCode::RPC_FAIL);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::not_connected),
              ErrorCode::RPC_FAIL);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::operation_canceled),
              ErrorCode::RPC_FAIL);
    EXPECT_EQ(map_coro_rpc_error(coro_rpc::errc::rpc_throw_exception),
              ErrorCode::RPC_FAIL);
}

class ScopedStubServer {
   public:
    ScopedStubServer() : server_(/*thread_num=*/1, /*port=*/0) {}
    ~ScopedStubServer() { server_.stop(); }

    coro_rpc::coro_rpc_server& server() { return server_; }

    std::string Start() {
        server_.async_start();
        EXPECT_FALSE(server_.get_errc())
            << "failed to start stub coro_rpc_server";
        return "127.0.0.1:" + std::to_string(server_.port());
    }

   private:
    coro_rpc::coro_rpc_server server_;
};

struct BatchLookupStub {
    std::atomic<size_t> calls{0};
    std::atomic<size_t> duplicate_batches{0};
    std::promise<void> entered;
    std::promise<void> release;
    ScopedStubServer server;

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> Lookup(
        const std::vector<std::string>& keys, const std::string& tenant) {
        ++calls;
        auto contains = [&](const char* key) {
            return std::find(keys.begin(), keys.end(), key) != keys.end();
        };
        if (contains("duplicate")) ++duplicate_batches;
        if (contains("block")) {
            entered.set_value();
            EXPECT_EQ(release.get_future().wait_for(std::chrono::seconds(10)),
                      std::future_status::ready);
        }
        auto result = StubValidBatchGetReplicaList(keys, tenant);
        if (contains("truncate")) result.pop_back();
        return result;
    }

    std::string Start() {
        server.server().register_handler<StubServiceReady>(
            coro_rpc::func_id<&MasterRpcContract::ServiceReady>());
        server.server().register_handler<&BatchLookupStub::Lookup>(
            this, coro_rpc::func_id<&MasterRpcContract::BatchGetReplicaList>());
        return server.Start();
    }
};

std::vector<std::string> LookupKeys(size_t count) {
    std::vector<std::string> keys;
    for (size_t i = 0; i < count; ++i) keys.push_back(std::to_string(i));
    return keys;
}

TEST_F(TcpRpcEnvTest, BatchLookupPreservesPositionsAndRejectsShortShards) {
    gflags::FlagSaver flags;
    FLAGS_store_batch_get_fanout = 4;
    BatchLookupStub stub;
    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(stub.Start()), ErrorCode::OK);
    auto keys = LookupKeys(2048);
    keys.front() = keys.back() = "duplicate";
    keys[12] = "missing";
    keys[33] = "truncate";
    auto failed = client.BatchGetReplicaList(keys);
    ASSERT_EQ(failed.size(), keys.size());
    for (const auto& item : failed) {
        ASSERT_FALSE(item.has_value());
        EXPECT_EQ(item.error(), ErrorCode::RPC_FAIL);
    }
    EXPECT_EQ(stub.calls.exchange(0), 4u);
    EXPECT_EQ(stub.duplicate_batches.exchange(0), 1u);

    keys[33] = "ok";
    auto items = client.BatchGetReplicaList(keys, "tenant-a");
    EXPECT_EQ(stub.calls.load(), 4u);
    EXPECT_EQ(stub.duplicate_batches.load(), 1u);
    ASSERT_EQ(items.size(), keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto& item = items[i];
        if (keys[i] == "missing") {
            ASSERT_FALSE(item.has_value());
            EXPECT_EQ(item.error(), ErrorCode::OBJECT_NOT_FOUND);
            continue;
        }
        ASSERT_TRUE(item.has_value());
        EXPECT_EQ(item->resolved_tenant_id, "tenant-a");
        EXPECT_EQ(item->lease_ttl_ms, 5000u);
        EXPECT_EQ(item->object_checksum, 0xCAFEBABEULL);
        ASSERT_EQ(item->replicas.size(), 1u);
        EXPECT_EQ(item->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  "long_transport_endpoint_exceeding_sso_" + keys[i]);
    }
}

TEST_F(TcpRpcEnvTest, BatchLookupLimitsFanoutAndSkipsHa) {
    gflags::FlagSaver flags;
    BatchLookupStub stub;
    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(stub.Start()), ErrorCode::OK);
    auto check = [&](size_t count, size_t calls) {
        auto items = client.BatchGetReplicaList(LookupKeys(count));
        ASSERT_EQ(items.size(), count);
        EXPECT_EQ(stub.calls.exchange(0), calls);
    };
    FLAGS_store_batch_get_fanout = 1;
    check(2048, 1);
    FLAGS_store_batch_get_fanout = 4;
    check(1023, 1);
    check(1024, 2);
    client.EnableHaConnectionPolicy();
    check(2048, 1);
}

TEST_F(TcpRpcEnvTest, ConcurrentBatchLookupUsesOneRpcWithoutWaiting) {
    gflags::FlagSaver flags;
    FLAGS_store_batch_get_fanout = 4;
    BatchLookupStub first, second;
    MasterClient a(generate_uuid()), b(generate_uuid());
    ASSERT_EQ(a.Connect(first.Start()), ErrorCode::OK);
    ASSERT_EQ(b.Connect(second.Start()), ErrorCode::OK);
    auto keys = LookupKeys(2048);
    keys.front() = "block";
    auto pending = std::async(std::launch::async,
                              [&] { return a.BatchGetReplicaList(keys); });
    EXPECT_EQ(first.entered.get_future().wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto result = b.BatchGetReplicaList(LookupKeys(2048));
    first.release.set_value();
    EXPECT_EQ(second.calls.load(), 1u);
    ASSERT_EQ(result.size(), keys.size());
    EXPECT_TRUE(result.front().has_value());
    auto completed = pending.get();
    EXPECT_EQ(first.calls.load(), 4u);
    ASSERT_EQ(completed.size(), keys.size());
    EXPECT_TRUE(completed.front().has_value());
}

TEST_F(TcpRpcEnvTest, MasterClientSurfacesNotSupportedAndIncompatibleErrors) {
    ScopedStubServer stub;
    auto& server = stub.server();

    // Handshake passes with the same store version (2.0.0), matching mixed
    // deployments where older/newer builds report the same version string.
    server.register_handler<StubServiceReady>(
        coro_rpc::func_id<&MasterRpcContract::ServiceReady>());

    // ProbeKey / BatchProbeKey are intentionally left unregistered to mimic an
    // older master -> RPC_NOT_SUPPORTED.

    // ExistKey / BatchExistKey reject request arguments -> RPC_INCOMPATIBLE.
    server.register_handler<StubWrongArgSingle>(
        coro_rpc::func_id<&MasterRpcContract::ExistKey>());
    server.register_handler<StubWrongArgBatch>(
        coro_rpc::func_id<&MasterRpcContract::BatchExistKey>());

    // GetReplicaList / BatchGetReplicaList accept arguments but return an
    // incompatible payload -> RPC_INCOMPATIBLE.
    server.register_handler<StubWrongResultSingle>(
        coro_rpc::func_id<&MasterRpcContract::GetReplicaList>());
    server.register_handler<StubWrongResultBatch>(
        coro_rpc::func_id<&MasterRpcContract::BatchGetReplicaList>());

    const std::string addr = stub.Start();
    ASSERT_FALSE(server.get_errc());

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(addr), ErrorCode::OK);

    // Unregistered single & batch RPCs.
    auto probe = client.ProbeKey("k1");
    ASSERT_FALSE(probe.has_value());
    EXPECT_EQ(probe.error(), ErrorCode::RPC_NOT_SUPPORTED);

    auto batch_probe = client.BatchProbeKey({"k1", "k2"});
    ASSERT_EQ(batch_probe.size(), 2u);
    for (const auto& entry : batch_probe) {
        ASSERT_FALSE(entry.has_value());
        EXPECT_EQ(entry.error(), ErrorCode::RPC_NOT_SUPPORTED);
    }

    // Argument layout mismatch on single & batch RPCs.
    auto exist = client.ExistKey("k1");
    ASSERT_FALSE(exist.has_value());
    EXPECT_EQ(exist.error(), ErrorCode::RPC_INCOMPATIBLE);

    auto batch_exist = client.BatchExistKey({"k1", "k2"});
    ASSERT_EQ(batch_exist.size(), 2u);
    for (const auto& entry : batch_exist) {
        ASSERT_FALSE(entry.has_value());
        EXPECT_EQ(entry.error(), ErrorCode::RPC_INCOMPATIBLE);
    }

    // Result layout mismatch on single & batch RPCs.
    auto replicas = client.GetReplicaList("k1");
    ASSERT_FALSE(replicas.has_value());
    EXPECT_EQ(replicas.error(), ErrorCode::RPC_INCOMPATIBLE);

    auto batch_replicas = client.BatchGetReplicaList({"k1", "k2"});
    ASSERT_EQ(batch_replicas.size(), 2u);
    for (const auto& entry : batch_replicas) {
        ASSERT_FALSE(entry.has_value());
        EXPECT_EQ(entry.error(), ErrorCode::RPC_INCOMPATIBLE);
    }

    gflags::FlagSaver flags;
    FLAGS_store_batch_get_fanout = 2;
    auto split = client.BatchGetReplicaList(LookupKeys(1024));
    ASSERT_EQ(split.size(), 1024u);
    for (const auto& entry : split) {
        ASSERT_FALSE(entry.has_value());
        EXPECT_EQ(entry.error(), ErrorCode::RPC_INCOMPATIBLE);
    }
}

TEST_F(TcpRpcEnvTest, MasterClientMovesDecodedSingleAndBatchResponses) {
    ScopedStubServer stub;
    auto& server = stub.server();
    server.register_handler<StubServiceReady>(
        coro_rpc::func_id<&MasterRpcContract::ServiceReady>());
    server.register_handler<StubValidGetReplicaList>(
        coro_rpc::func_id<&MasterRpcContract::GetReplicaList>());
    server.register_handler<StubValidBatchGetReplicaList>(
        coro_rpc::func_id<&MasterRpcContract::BatchGetReplicaList>());

    const std::string addr = stub.Start();
    ASSERT_FALSE(server.get_errc());

    MasterClient client(generate_uuid());
    ASSERT_EQ(client.Connect(addr), ErrorCode::OK);

    auto single = client.GetReplicaList("alpha");
    auto batch = client.BatchGetReplicaList({"first", "missing", "third"});
    // Issue another RPC to ensure prior responses own all buffers independently
    // of coro_rpc receive frames.
    auto follow_up = client.GetReplicaList("beta");

    auto check_resp =
        [](const tl::expected<GetReplicaListResponse, ErrorCode>& r,
           const std::string& suffix) {
            ASSERT_TRUE(r.has_value());
            ASSERT_EQ(r->replicas.size(), 1u);
            EXPECT_EQ(r->replicas[0]
                          .get_memory_descriptor()
                          .buffer_descriptor.transport_endpoint_,
                      "long_transport_endpoint_exceeding_sso_" + suffix);
            EXPECT_EQ(r->object_checksum, 0xCAFEBABEULL);
        };
    check_resp(single, "alpha");
    EXPECT_EQ(single->resolved_tenant_id,
              std::optional<std::string>("default"));
    ASSERT_EQ(batch.size(), 3u);
    check_resp(batch[0], "first");
    ASSERT_FALSE(batch[1].has_value());
    EXPECT_EQ(batch[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    check_resp(batch[2], "third");
    check_resp(follow_up, "beta");
}

TEST_F(TcpRpcEnvTest, DummyClientPreservesCompatibilityErrorsAndFallback) {
    ScopedStubServer stub;
    auto& server = stub.server();
    server.register_handler<StubDummyServiceReady>(
        coro_rpc::func_id<&RealClient::service_ready_internal>());
    server.register_handler<StubDummyPing>(
        coro_rpc::func_id<&RealClient::ping>());
    server.register_handler<StubDummyUnmapShm>(
        coro_rpc::func_id<&RealClient::unmap_shm_internal>());
    server.register_handler<StubDummyIsExist>(
        coro_rpc::func_id<&RealClient::isExist_internal>());
    server.register_handler<StubDummyBatchIsExist>(
        coro_rpc::func_id<&RealClient::batchIsExist_internal>());
    // Leave probeKey_internal, batchProbeKey_internal, and
    // *WithOptions_internal unregistered.
    server.register_handler<StubDummyWrongArgGetSize>(
        coro_rpc::func_id<&RealClient::getSize_internal>());

    const std::string addr = stub.Start();
    ASSERT_FALSE(server.get_errc());

    DummyClient dummy;
    ASSERT_EQ(dummy.setup_dummy(/*mem_pool_size=*/0, /*local_buffer_size=*/0,
                                addr, /*ipc_socket_path=*/""),
              0);

    // Unregistered probe RPCs preserve RPC_NOT_SUPPORTED across both single
    // and batch APIs (rather than collapsing to -1 or RPC_FAIL).
    EXPECT_EQ(dummy.probeKey("present"), toInt(ErrorCode::RPC_NOT_SUPPORTED));
    EXPECT_EQ(dummy.batchProbeKey({"present", "missing"}),
              (std::vector<int>{toInt(ErrorCode::RPC_NOT_SUPPORTED),
                                toInt(ErrorCode::RPC_NOT_SUPPORTED)}));

    // Argument mismatch surfaces RPC_INCOMPATIBLE.
    EXPECT_EQ(dummy.getSize("present"), toInt(ErrorCode::RPC_INCOMPATIBLE));

    // Best-effort prefetch options still fall back to legacy exist RPCs when
    // the server does not register the additive options RPCs.
    ExistOptions options;
    options.prefetch_to_memory = true;
    EXPECT_EQ(dummy.isExist("present", options), 1);
    EXPECT_EQ(dummy.isExist("missing", options), 0);
    EXPECT_EQ(dummy.batchIsExist({"present", "missing"}, options),
              (std::vector<int>{1, 0}));

    EXPECT_EQ(dummy.tearDownAll(), 0);
}

TEST_F(TcpRpcEnvTest, DummyClientSurfacesResultDeserializationMismatch) {
    ScopedStubServer stub;
    auto& server = stub.server();
    server.register_handler<StubDummyServiceReady>(
        coro_rpc::func_id<&RealClient::service_ready_internal>());
    server.register_handler<StubDummyPing>(
        coro_rpc::func_id<&RealClient::ping>());
    server.register_handler<StubDummyUnmapShm>(
        coro_rpc::func_id<&RealClient::unmap_shm_internal>());
    server.register_handler<StubDummyWrongResultGetSize>(
        coro_rpc::func_id<&RealClient::getSize_internal>());

    const std::string addr = stub.Start();
    ASSERT_FALSE(server.get_errc());

    DummyClient dummy;
    ASSERT_EQ(dummy.setup_dummy(/*mem_pool_size=*/0, /*local_buffer_size=*/0,
                                addr, /*ipc_socket_path=*/""),
              0);

    EXPECT_EQ(dummy.getSize("present"), toInt(ErrorCode::RPC_INCOMPATIBLE));

    EXPECT_EQ(dummy.tearDownAll(), 0);
}

TEST_F(TcpRpcEnvTest, ClientRequesterMovesDecodedResponse) {
    ScopedStubServer stub;
    auto& server = stub.server();
    server.register_handler<StubValidBatchGetOffloadObject>(
        coro_rpc::func_id<&RealClient::batch_get_offload_object>());

    const std::string addr = stub.Start();
    ASSERT_FALSE(server.get_errc());

    ClientRequester requester;
    auto first = requester.batch_get_offload_object(addr, {"k1", "k2"}, {8, 8});
    auto second = requester.batch_get_offload_object(addr, {"k3"}, {8});

    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->batch_id, 42u);
    EXPECT_EQ(first->pointers, (std::vector<uint64_t>{0x2000, 0x2001}));
    EXPECT_EQ(first->transfer_engine_addr,
              "long_offload_transfer_engine_addr_exceeding_sso_k1");
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->transfer_engine_addr,
              "long_offload_transfer_engine_addr_exceeding_sso_k3");
}

}  // namespace
}  // namespace mooncake
