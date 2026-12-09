#include <gtest/gtest.h>

#include <string>
#include <utility>
#include <vector>

#include "master_proto_convert.h"
#include "master_rpc_fast_views.h"

namespace mooncake::master_rpc {
namespace {

template <typename ViewT, typename PbT>
void ExpectWireIdentical(const ViewT& view, const PbT& pb_msg) {
    ::butil::IOBuf view_buf;
    ASSERT_TRUE(EncodeViewToIOBuf(view, &view_buf));

    ::butil::IOBuf pb_buf;
    ASSERT_TRUE(pb_msg.EncodeTo(&pb_buf));

    EXPECT_EQ(view_buf.to_string(), pb_buf.to_string());

    PbT decoded;
    ASSERT_TRUE(decoded.DecodeFrom(view_buf));
    EXPECT_EQ(decoded, pb_msg);
}

std::vector<Replica::Descriptor> MakeAllBackendReplicas() {
    std::vector<Replica::Descriptor> reps;

    {
        Replica::Descriptor d;
        d.id = 101;
        d.status = ReplicaStatus::COMPLETE;
        MemoryDescriptor m;
        m.buffer_descriptor = AllocatedBuffer::Descriptor{
            .size_ = 4096,
            .buffer_address_ = 0x123456789abcULL,
            .protocol_ = "rdma",
            .transport_endpoint_ = "tracebench-seg-00000:50051",
        };
        m.locality =
            SegmentLocality{.numa_node = 1, .hca_names = {"mlx5_0", "mlx5_1"}};
        d.descriptor_variant = std::move(m);
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 102;
        d.status = ReplicaStatus::PROCESSING;
        MemoryDescriptor m;
        m.buffer_descriptor = AllocatedBuffer::Descriptor{
            .size_ = 8192,
            .buffer_address_ = 0xdeadbeefULL,
            .protocol_ = "tcp",
            .transport_endpoint_ = "10.0.0.1:12345",
        };
        d.descriptor_variant = std::move(m);
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 103;
        d.status = ReplicaStatus::COMPLETE;
        NoFDescriptor n;
        n.buffer_descriptor = AllocatedBuffer::Descriptor{
            .size_ = 16384,
            .buffer_address_ = 0xfeedfaceULL,
            .protocol_ = "nof",
            .transport_endpoint_ = "nof-target-01:4420",
        };
        d.descriptor_variant = std::move(n);
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 104;
        d.status = ReplicaStatus::COMPLETE;
        d.descriptor_variant = DiskDescriptor{
            .file_path = "/mnt/nvme/obj_104.bin",
            .object_size = 65536,
        };
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 105;
        d.status = ReplicaStatus::INITIALIZED;
        d.descriptor_variant = LocalDiskDescriptor{
            .client_id = UUID{0x1111222233334444ULL, 0x5555666677778888ULL},
            .object_size = 32768,
            .transport_endpoint = "local-ssd-node-02:9000",
        };
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 106;
        d.status = ReplicaStatus::COMPLETE;
        d.descriptor_variant = DistributedFSDescriptor{
            .file_path = "/dfs/shard_0/block_106",
            .offset = 4096,
            .object_size = 12288,
            .aligned_size = 16384,
            .shard_idx = 7,
        };
        reps.push_back(std::move(d));
    }
    {
        Replica::Descriptor d;
        d.id = 107;
        d.status = ReplicaStatus::COMPLETE;
        d.descriptor_variant = SharedKvDescriptor{
            .object_size = 24576,
            .allocation_id = 987654321ULL,
        };
        reps.push_back(std::move(d));
    }

    return reps;
}

TEST(MasterRpcFastViewsTest, ClientRequestViewsMatchGeneratedProtoWire) {
    const std::string tenant = "tenant-alpha";
    const std::string empty_tenant;
    const UUID cid{0xabcdef0123456789ULL, 0x1020304050607080ULL};
    const std::vector<std::string> keys = {
        std::string(64, 'a'),
        std::string(64, 'b'),
        "",
    };

    // BatchExistKeyRequest
    {
        const GrantLeasePolicy lp{ProbeLeaseMode::LastHitOnly, 4};
        pb::BatchExistKeyRequest pb_req;
        pb_req.tenant_id = tenant;
        pb_req.lease_policy = ToProto(lp);
        pb_req.keys = keys;

        BatchExistKeyRequestView view{tenant, ToProto(lp), keys};
        ExpectWireIdentical(view, pb_req);
    }

    // BatchGetReplicaListRequest (including empty tenant & empty keys)
    {
        pb::BatchGetReplicaListRequest pb_req;
        pb_req.tenant_id = tenant;
        pb_req.read_only = true;
        pb_req.keys = keys;

        BatchGetReplicaListRequestView view{tenant, true, keys};
        ExpectWireIdentical(view, pb_req);

        const std::vector<std::string> empty_keys;
        pb::BatchGetReplicaListRequest empty_pb;
        BatchGetReplicaListRequestView empty_view{empty_tenant, false,
                                                  empty_keys};
        ExpectWireIdentical(empty_view, empty_pb);
    }

    // BatchPutStartRequest (with and without KeyHints, including empty HCA vec)
    {
        ReplicateConfig cfg;
        cfg.replica_num = 2;
        cfg.with_hard_pin = true;
        cfg.preferred_segments = {"seg-a", "seg-b"};

        PutStartItem plain_item{std::string(64, 'k'), 24576, KeyHints{}};
        PutStartItem hinted_item{
            std::string(64, 'h'),
            49152,
            KeyHints{
                .group_id = "grp-1",
                .session_id = "",
                .residency_affinity_id = "aff-9",
                .kv_cache_kind = KVCacheKind::MLA,
                .preferred_hca_names = std::vector<std::string>{"mlx5_0"},
            },
        };
        PutStartItem empty_hca_item{
            "short-key",
            1024,
            KeyHints{
                .preferred_hca_names = std::vector<std::string>{},
            },
        };
        const std::vector<PutStartItem> items = {plain_item, hinted_item,
                                                 empty_hca_item};

        pb::BatchPutStartRequest pb_req;
        pb_req.client_id = ToProto(cid);
        pb_req.tenant_id = tenant;
        pb_req.upsert = true;
        pb_req.policy = ToProtoPolicy(cfg);
        for (const auto& item : items) {
            pb_req.items.push_back(ToProto(item));
        }

        BatchPutStartRequestView view{ToProto(cid), tenant, true,
                                      ToProtoPolicy(cfg), items};
        ExpectWireIdentical(view, pb_req);
    }

    // BatchPutFinishRequest (COMMIT & REVOKE)
    {
        const std::vector<ObjectMeta> metas = {
            ObjectMeta{std::string(64, 'm'), 0x12345678ULL, 42},
            ObjectMeta{"plain-key", std::nullopt, 0},
        };
        pb::BatchPutFinishRequest pb_req;
        pb_req.client_id = ToProto(cid);
        pb_req.tenant_id = tenant;
        pb_req.replica_type = ToProto(ReplicaType::MEMORY);
        pb_req.upsert = true;
        pb_req.action = pb::PutFinishAction::PUT_COMMIT;
        for (const auto& meta : metas) {
            pb_req.items.push_back(ToProto(meta));
        }

        BatchPutFinishEndRequestView view{ToProto(cid),
                                          tenant,
                                          ToProto(ReplicaType::MEMORY),
                                          true,
                                          pb::PutFinishAction::PUT_COMMIT,
                                          metas};
        ExpectWireIdentical(view, pb_req);
    }
    {
        const std::vector<PutRevokeItem> items = {
            PutRevokeItem{std::string(64, 'r'), 99},
            PutRevokeItem{"zero-alloc", 0},
        };
        pb::BatchPutFinishRequest pb_req;
        pb_req.client_id = ToProto(cid);
        pb_req.tenant_id = tenant;
        pb_req.replica_type = ToProto(ReplicaType::SHARED_NVME_KV);
        pb_req.upsert = false;
        pb_req.action = pb::PutFinishAction::PUT_REVOKE;
        for (const auto& item : items) {
            pb_req.items.push_back(ToProto(item));
        }

        BatchPutFinishRevokeRequestView view{
            ToProto(cid),
            tenant,
            ToProto(ReplicaType::SHARED_NVME_KV),
            false,
            pb::PutFinishAction::PUT_REVOKE,
            items};
        ExpectWireIdentical(view, pb_req);
    }

    // BatchRemoveRequest / BatchUpdateSoftPinRequest / BatchReplicaClearRequest
    {
        pb::BatchRemoveRequest pb_req;
        pb_req.tenant_id = tenant;
        pb_req.force = true;
        pb_req.keys = keys;
        ExpectWireIdentical(BatchRemoveRequestView{tenant, true, keys}, pb_req);
    }
    {
        pb::BatchUpdateSoftPinRequest pb_req;
        pb_req.tenant_id = tenant;
        pb_req.ttl_ms = 60000;
        pb_req.keys = keys;
        ExpectWireIdentical(BatchUpdateSoftPinRequestView{tenant, 60000, keys},
                            pb_req);
    }
    {
        const std::string seg = "seg-node-01";
        pb::BatchReplicaClearRequest pb_req;
        pb_req.client_id = ToProto(cid);
        pb_req.tenant_id = tenant;
        pb_req.segment_name = seg;
        pb_req.object_keys = keys;
        ExpectWireIdentical(
            BatchReplicaClearRequestView{ToProto(cid), tenant, seg, keys},
            pb_req);
    }
}

TEST(MasterRpcFastViewsTest, ServerResponseViewsMatchGeneratedProtoWire) {
    const auto all_reps = MakeAllBackendReplicas();

    // BatchGetReplicaListResponseView
    {
        const std::string resolved_tenant_id = "tenant-resolved";
        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
        results.emplace_back(GetReplicaListResponse(MakeAllBackendReplicas(),
                                                    10000, 0xfeedfaceULL));
        results.emplace_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
        results.emplace_back(GetReplicaListResponse({}, 0, std::nullopt));

        pb::BatchGetReplicaListResponse pb_resp;
        pb_resp.resolved_tenant_id = resolved_tenant_id;
        for (const auto& r : results) {
            pb::KeyReplicaResult item;
            if (r.has_value()) {
                item.error_code = ToProtoError(ErrorCode::OK);
                item.lease_ttl_ms = r->lease_ttl_ms;
                item.object_checksum = r->object_checksum;
                for (const auto& rep : r->replicas) {
                    item.replicas.push_back(ToProto(rep));
                }
            } else {
                item.error_code = ToProtoError(r.error());
            }
            pb_resp.results.push_back(std::move(item));
        }

        ExpectWireIdentical(
            BatchGetReplicaListResponseView{resolved_tenant_id, results},
            pb_resp);
    }

    // BatchPutStartResponseView
    {
        std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
            results;
        results.emplace_back(all_reps);
        results.emplace_back(
            tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
        results.emplace_back(std::vector<Replica::Descriptor>{});

        pb::BatchPutStartResponse pb_resp;
        for (const auto& r : results) {
            pb::PutStartResult item;
            if (r.has_value()) {
                item.error_code = ToProtoError(ErrorCode::OK);
                for (const auto& rep : *r) {
                    item.replicas.push_back(ToProto(rep));
                }
            } else {
                item.error_code = ToProtoError(r.error());
            }
            pb_resp.results.push_back(std::move(item));
        }

        ExpectWireIdentical(BatchPutStartResponseView{results}, pb_resp);
    }
}

TEST(MasterRpcFastViewsTest, MoveProtoConversionsPreserveAllFields) {
    const auto original = MakeAllBackendReplicas();
    for (const auto& rep : original) {
        Replica::Descriptor copy = rep;
        pb::ReplicaDescriptor pb_moved = ToProto(std::move(copy));
        EXPECT_EQ(pb_moved, ToProto(rep));

        Replica::Descriptor roundtrip = FromProto(std::move(pb_moved));
        EXPECT_EQ(ToProto(roundtrip), ToProto(rep));
    }
}

TEST(MasterRpcFastViewsTest, LargeBatchUsesSlabPoolAndMatchesProtoWire) {
    constexpr size_t kLargeCount = 256;
    const std::string tenant = "tenant-slab";
    const UUID cid{0x1122334455667788ULL, 0x8877665544332211ULL};

    ReplicateConfig cfg;
    cfg.replica_num = 2;
    cfg.preferred_segments = {"seg-0", "seg-1"};

    std::vector<PutStartItem> items;
    items.reserve(kLargeCount);
    pb::BatchPutStartRequest pb_req;
    pb_req.client_id = ToProto(cid);
    pb_req.tenant_id = tenant;
    pb_req.upsert = false;
    pb_req.policy = ToProtoPolicy(cfg);
    for (size_t i = 0; i < kLargeCount; ++i) {
        PutStartItem item;
        item.key =
            "large-batch-key-" + std::to_string(i) + "-" + std::string(48, 'k');
        item.size = 4096 + i;
        item.hints.group_id = "grp-" + std::to_string(i % 8);
        item.hints.session_id = "sess-" + std::to_string(i % 4);
        item.hints.kv_cache_kind =
            (i % 2 == 0) ? KVCacheKind::MLA : KVCacheKind::FULL;
        pb_req.items.push_back(ToProto(item));
        items.push_back(std::move(item));
    }

    BatchPutStartRequestView req_view{ToProto(cid), tenant, false,
                                      ToProtoPolicy(cfg), items};
    ::butil::IOBuf req_buf;
    ASSERT_TRUE(EncodeViewToIOBuf(req_view, &req_buf));
    EXPECT_GT(req_buf.size(), 4096u);
    ExpectWireIdentical(req_view, pb_req);

    // Large server response (> 4096 bytes) exercising slab allocation on reply.
    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    results.reserve(kLargeCount);
    pb::BatchGetReplicaListResponse pb_resp;
    pb_resp.resolved_tenant_id = tenant;
    for (size_t i = 0; i < kLargeCount; ++i) {
        if (i % 5 == 0) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            pb::KeyReplicaResult item;
            item.error_code = ToProtoError(ErrorCode::OBJECT_NOT_FOUND);
            pb_resp.results.push_back(std::move(item));
        } else {
            auto reps = MakeAllBackendReplicas();
            results.emplace_back(
                GetReplicaListResponse(std::move(reps), 1000 + i, i));
            pb::KeyReplicaResult item;
            item.error_code = ToProtoError(ErrorCode::OK);
            item.lease_ttl_ms = 1000 + i;
            item.object_checksum = i;
            for (const auto& rep : results.back()->replicas) {
                item.replicas.push_back(ToProto(rep));
            }
            pb_resp.results.push_back(std::move(item));
        }
    }
    BatchGetReplicaListResponseView resp_view{tenant, results};
    ::butil::IOBuf resp_buf;
    ASSERT_TRUE(EncodeViewToIOBuf(resp_view, &resp_buf));
    EXPECT_GT(resp_buf.size(), 4096u);
    ExpectWireIdentical(resp_view, pb_resp);
}

TEST(MasterRpcFastViewsTest, EmptyAndExplicitZeroOptionalsMatchProtoWire) {
    // Empty views (total == 0 path)
    {
        std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
            empty_put_results;
        pb::BatchPutStartResponse pb_empty_put;
        ::butil::IOBuf buf;
        ASSERT_TRUE(EncodeViewToIOBuf(
            BatchPutStartResponseView{empty_put_results}, &buf));
        EXPECT_EQ(buf.size(), 0u);
        ExpectWireIdentical(BatchPutStartResponseView{empty_put_results},
                            pb_empty_put);

        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
            empty_get_results;
        const std::string empty_tenant;
        pb::BatchGetReplicaListResponse pb_empty_get;
        ExpectWireIdentical(
            BatchGetReplicaListResponseView{empty_tenant, empty_get_results},
            pb_empty_get);
    }

    // Explicit zero/default optional fields must still match generated proto.
    {
        const std::string empty_tenant;
        const UUID zero_cid{0, 0};
        ReplicateConfig cfg;
        PutStartItem zero_hint_item{
            "zero-hints-key",
            0,
            KeyHints{
                .group_id = "",
                .session_id = "",
                .residency_affinity_id = "",
                .kv_cache_kind = KVCacheKind::UNSPECIFIED,
                .preferred_hca_names = std::vector<std::string>{},
            },
        };
        const std::vector<PutStartItem> items = {zero_hint_item};
        pb::BatchPutStartRequest pb_req;
        pb_req.client_id = ToProto(zero_cid);
        pb_req.policy = ToProtoPolicy(cfg);
        pb_req.items.push_back(ToProto(zero_hint_item));
        ExpectWireIdentical(
            BatchPutStartRequestView{ToProto(zero_cid), empty_tenant, false,
                                     ToProtoPolicy(cfg), items},
            pb_req);

        const std::vector<ObjectMeta> zero_metas = {ObjectMeta{"k", 0ULL, 0}};
        pb::BatchPutFinishRequest pb_finish;
        pb_finish.client_id = ToProto(zero_cid);
        pb_finish.replica_type = ToProto(ReplicaType::MEMORY);
        pb_finish.action = pb::PutFinishAction::PUT_COMMIT;
        pb_finish.items.push_back(ToProto(zero_metas.front()));
        ExpectWireIdentical(
            BatchPutFinishEndRequestView{
                ToProto(zero_cid), empty_tenant, ToProto(ReplicaType::MEMORY),
                false, pb::PutFinishAction::PUT_COMMIT, zero_metas},
            pb_finish);

        // Replica descriptors with zero/negative shard_idx, zero UUID, and
        // SegmentLocality{.numa_node = 0, .hca_names = {}}.
        std::vector<Replica::Descriptor> reps;
        {
            Replica::Descriptor d;
            d.id = 0;
            d.status = ReplicaStatus::UNDEFINED;
            MemoryDescriptor m;
            m.locality = SegmentLocality{.numa_node = 0, .hca_names = {}};
            d.descriptor_variant = std::move(m);
            reps.push_back(std::move(d));
        }
        {
            Replica::Descriptor d;
            d.id = 1;
            d.status = ReplicaStatus::COMPLETE;
            d.descriptor_variant = DistributedFSDescriptor{
                .file_path = "",
                .offset = 0,
                .object_size = 0,
                .aligned_size = 0,
                .shard_idx = -1,
            };
            reps.push_back(std::move(d));
        }
        {
            Replica::Descriptor d;
            d.id = 2;
            d.status = ReplicaStatus::COMPLETE;
            d.descriptor_variant = DistributedFSDescriptor{
                .file_path = "/dfs/zero",
                .offset = 0,
                .object_size = 0,
                .aligned_size = 0,
                .shard_idx = 0,
            };
            reps.push_back(std::move(d));
        }
        {
            Replica::Descriptor d;
            d.id = 3;
            d.status = ReplicaStatus::COMPLETE;
            d.descriptor_variant = LocalDiskDescriptor{
                .client_id = UUID{0, 0},
                .object_size = 0,
                .transport_endpoint = "",
            };
            reps.push_back(std::move(d));
        }

        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
        results.emplace_back(GetReplicaListResponse(std::move(reps), 0, 0ULL));
        pb::BatchGetReplicaListResponse pb_resp;
        pb::KeyReplicaResult item;
        item.error_code = ToProtoError(ErrorCode::OK);
        item.lease_ttl_ms = 0;
        item.object_checksum = 0ULL;
        for (const auto& rep : results.front()->replicas) {
            item.replicas.push_back(ToProto(rep));
        }
        pb_resp.results.push_back(std::move(item));
        ExpectWireIdentical(
            BatchGetReplicaListResponseView{empty_tenant, results}, pb_resp);
    }
}

TEST(MasterRpcFastViewsTest, FromProtoOmittedSubmessagesZeroInitialize) {
    {
        pb::ReplicaDescriptor pb_mem;
        pb_mem.id = 1;
        pb_mem.status = pb::ReplicaStatus::REPLICA_STATUS_COMPLETE;
        pb_mem.mutable_memory();  // buffer omitted
        auto rep = FromProto(pb_mem);
        const auto& mem = rep.get_memory_descriptor();
        EXPECT_EQ(mem.buffer_descriptor.size_, 0u);
        EXPECT_EQ(mem.buffer_descriptor.buffer_address_, 0u);
        EXPECT_FALSE(mem.locality.has_value());
    }
    {
        pb::ReplicaDescriptor pb_nof;
        pb_nof.id = 2;
        pb_nof.status = pb::ReplicaStatus::REPLICA_STATUS_COMPLETE;
        pb_nof.mutable_nof();  // buffer omitted
        auto rep = FromProto(pb_nof);
        const auto& nof = rep.get_nof_descriptor();
        EXPECT_EQ(nof.buffer_descriptor.size_, 0u);
        EXPECT_EQ(nof.buffer_descriptor.buffer_address_, 0u);
    }
    {
        pb::OffloadSuccessItem pb_item;  // both task and metadata omitted
        auto item = FromProto(pb_item);
        EXPECT_EQ(item.task.size, 0);
        EXPECT_EQ(item.metadata.bucket_id, 0);
        EXPECT_EQ(item.metadata.offset, 0);
        EXPECT_EQ(item.metadata.key_size, 0);
        EXPECT_EQ(item.metadata.data_size, 0);
    }
    {
        pb::TaskInfo pb_task;
        auto task = FromProto(pb_task);
        EXPECT_EQ(task.id, (UUID{0, 0}));
        EXPECT_EQ(task.assigned_client, (UUID{0, 0}));
        EXPECT_EQ(task.created_at_ms_epoch, 0);
        EXPECT_EQ(task.last_updated_at_ms_epoch, 0);
    }
    {
        pb::DrainJobInfo pb_job;
        auto job = FromProto(pb_job);
        EXPECT_EQ(job.id, (UUID{0, 0}));
        EXPECT_EQ(job.created_at_ms_epoch, 0);
        EXPECT_EQ(job.last_updated_at_ms_epoch, 0);
        EXPECT_EQ(job.succeeded_units, 0u);
        EXPECT_EQ(job.failed_units, 0u);
        EXPECT_EQ(job.blocked_units, 0u);
        EXPECT_EQ(job.active_units, 0u);
        EXPECT_EQ(job.migrated_bytes, 0u);
    }
}

TEST(MasterRpcFastViewsTest, FromProtoOutOfRangeUint8EnumsDoNotWrap) {
    for (int32_t bad_val : {256, 257, -1, 100000}) {
        pb::PutStartItem pb_item;
        pb_item.key = "bad-kind";
        pb_item.size = 1024;
        pb_item.hints = pb::KeyHints{};
        pb_item.hints->kv_cache_kind = static_cast<pb::KVCacheKind>(bad_val);
        PutStartItem item = FromProto(pb_item);
        ASSERT_TRUE(item.hints.kv_cache_kind.has_value());
        EXPECT_FALSE(item.hints.ValidKVCacheKind())
            << "bad enum value " << bad_val << " wrapped into a valid kind";
        EXPECT_FALSE(item.hints.Valid());
    }

    pb::ReplicaDescriptor pb_rep;
    pb_rep.status = static_cast<pb::ReplicaStatus>(257);
    pb_rep.mutable_disk();
    Replica::Descriptor rep = FromProto(pb_rep);
    EXPECT_NE(rep.status, ReplicaStatus::PROCESSING);
    EXPECT_NE(rep.status, ReplicaStatus::COMPLETE);
}

}  // namespace
}  // namespace mooncake::master_rpc
