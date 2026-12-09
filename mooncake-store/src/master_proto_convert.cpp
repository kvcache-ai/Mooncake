#include "master_proto_convert.h"

namespace mooncake::master_rpc {

pb::GrantLeasePolicy ToProto(const GrantLeasePolicy& p) {
    pb::GrantLeasePolicy out;
    out.lease_mode = ToProto(p.lease_mode);
    out.candidate_size = p.candidate_size;
    return out;
}

GrantLeasePolicy FromProto(const pb::GrantLeasePolicy& p) {
    return GrantLeasePolicy{.lease_mode = FromProto(p.lease_mode),
                            .candidate_size = p.candidate_size};
}

pb::SegmentLocality ToProto(const SegmentLocality& l) {
    pb::SegmentLocality out;
    out.numa_node = l.numa_node;
    out.hca_names = l.hca_names;
    return out;
}

pb::SegmentLocality ToProto(SegmentLocality&& l) {
    pb::SegmentLocality out;
    out.numa_node = l.numa_node;
    out.hca_names = std::move(l.hca_names);
    return out;
}

SegmentLocality FromProto(const pb::SegmentLocality& l) {
    return SegmentLocality{.numa_node = l.numa_node, .hca_names = l.hca_names};
}

SegmentLocality FromProto(pb::SegmentLocality&& l) {
    return SegmentLocality{.numa_node = l.numa_node,
                           .hca_names = std::move(l.hca_names)};
}

pb::PhysicalPlacement ToProto(const PhysicalPlacement& p) {
    pb::PhysicalPlacement out;
    out.fabric_domain = p.fabric_domain;
    out.rack = p.rack;
    out.tray = p.tray;
    out.physical_gpu = p.physical_gpu;
    out.numa_node = p.numa_node;
    return out;
}

PhysicalPlacement FromProto(const pb::PhysicalPlacement& p) {
    return PhysicalPlacement{.fabric_domain = p.fabric_domain,
                             .rack = p.rack,
                             .tray = p.tray,
                             .physical_gpu = p.physical_gpu,
                             .numa_node = p.numa_node};
}

pb::Segment ToProto(const Segment& s) {
    pb::Segment out;
    pb::SegmentRegion region;
    region.id = ToProto(s.id);
    region.name = s.name;
    region.base = static_cast<uint64_t>(s.base);
    region.size = static_cast<uint64_t>(s.size);
    region.te_endpoint = s.te_endpoint;
    out.region = std::move(region);
    out.protocol = s.protocol;
    out.host_id = s.host_id;
    if (s.locality || s.physical_placement) {
        pb::SegmentTopology topology;
        if (s.locality) {
            topology.locality = ToProto(*s.locality);
        }
        if (s.physical_placement) {
            topology.physical_placement = ToProto(*s.physical_placement);
        }
        out.topology = std::move(topology);
    }
    return out;
}

Segment FromProto(const pb::Segment& s) {
    Segment out;
    if (s.region) {
        out.id = FromProtoOpt(s.region->id);
        out.name = s.region->name;
        out.base = static_cast<uintptr_t>(s.region->base);
        out.size = static_cast<size_t>(s.region->size);
        out.te_endpoint = s.region->te_endpoint;
    }
    out.protocol = s.protocol;
    out.host_id = s.host_id;
    if (s.topology) {
        if (s.topology->locality) {
            out.locality = FromProto(*s.topology->locality);
        }
        if (s.topology->physical_placement) {
            out.physical_placement = FromProto(*s.topology->physical_placement);
        }
    }
    return out;
}

pb::SegmentRegion ToProto(const NoFSegment& s) {
    pb::SegmentRegion out;
    out.id = ToProto(s.id);
    out.name = s.name;
    out.base = static_cast<uint64_t>(s.base);
    out.size = static_cast<uint64_t>(s.size);
    out.te_endpoint = s.te_endpoint;
    return out;
}

NoFSegment FromProtoNoF(const pb::SegmentRegion& s) {
    NoFSegment out;
    out.id = FromProtoOpt(s.id);
    out.name = s.name;
    out.base = static_cast<uintptr_t>(s.base);
    out.size = static_cast<size_t>(s.size);
    out.te_endpoint = s.te_endpoint;
    return out;
}

pb::NoFSegmentOwnerInfo ToProto(const NoFSegmentOwnerInfo& info) {
    pb::NoFSegmentOwnerInfo out;
    out.segment_id = ToProto(info.segment_id);
    out.client_id = ToProto(info.client_id);
    return out;
}

NoFSegmentOwnerInfo FromProto(const pb::NoFSegmentOwnerInfo& info) {
    return NoFSegmentOwnerInfo(FromProtoOpt(info.segment_id),
                               FromProtoOpt(info.client_id));
}

namespace {

template <typename BufferDescT>
pb::BufferDescriptor ToProtoBufferImpl(BufferDescT&& b) {
    pb::BufferDescriptor out;
    out.size = b.size_;
    out.buffer_address = static_cast<uint64_t>(b.buffer_address_);
    out.protocol = std::forward<BufferDescT>(b).protocol_;
    out.transport_endpoint = std::forward<BufferDescT>(b).transport_endpoint_;
    return out;
}

template <typename ProtoBufferDescT>
AllocatedBuffer::Descriptor FromProtoBufferImpl(ProtoBufferDescT&& b) {
    return AllocatedBuffer::Descriptor{
        .size_ = b.size,
        .buffer_address_ = static_cast<uintptr_t>(b.buffer_address),
        .protocol_ = std::forward<ProtoBufferDescT>(b).protocol,
        .transport_endpoint_ =
            std::forward<ProtoBufferDescT>(b).transport_endpoint,
    };
}

template <typename ReplicaDescT>
pb::ReplicaDescriptor ToProtoReplicaImpl(ReplicaDescT&& d) {
    constexpr bool kMove = !std::is_lvalue_reference_v<ReplicaDescT>;
    pb::ReplicaDescriptor out;
    out.id = d.id;
    out.status = ToProto(d.status);
    if (d.is_memory_replica()) {
        auto& m = std::get<MemoryDescriptor>(d.descriptor_variant);
        auto& pm = out.mutable_memory();
        if constexpr (kMove) {
            pm.buffer = ToProtoBufferImpl(std::move(m.buffer_descriptor));
            if (m.locality) {
                pm.locality = ToProto(std::move(*m.locality));
            }
        } else {
            pm.buffer = ToProtoBufferImpl(m.buffer_descriptor);
            if (m.locality) {
                pm.locality = ToProto(*m.locality);
            }
        }
    } else if (d.is_nof_replica()) {
        auto& n = std::get<NoFDescriptor>(d.descriptor_variant);
        auto& pn = out.mutable_nof();
        if constexpr (kMove) {
            pn.buffer = ToProtoBufferImpl(std::move(n.buffer_descriptor));
        } else {
            pn.buffer = ToProtoBufferImpl(n.buffer_descriptor);
        }
    } else if (d.is_disk_replica()) {
        auto& dk = std::get<DiskDescriptor>(d.descriptor_variant);
        auto& pdk = out.mutable_disk();
        if constexpr (kMove) {
            pdk.file_path = std::move(dk.file_path);
        } else {
            pdk.file_path = dk.file_path;
        }
        pdk.object_size = dk.object_size;
    } else if (d.is_local_disk_replica()) {
        auto& ld = std::get<LocalDiskDescriptor>(d.descriptor_variant);
        auto& pld = out.mutable_local_disk();
        pld.client_id = ToProto(ld.client_id);
        pld.object_size = ld.object_size;
        if constexpr (kMove) {
            pld.transport_endpoint = std::move(ld.transport_endpoint);
        } else {
            pld.transport_endpoint = ld.transport_endpoint;
        }
    } else if (d.is_dfs_replica()) {
        auto& dfs = std::get<DistributedFSDescriptor>(d.descriptor_variant);
        auto& pdfs = out.mutable_dfs();
        if constexpr (kMove) {
            pdfs.file_path = std::move(dfs.file_path);
        } else {
            pdfs.file_path = dfs.file_path;
        }
        pdfs.offset = dfs.offset;
        pdfs.object_size = dfs.object_size;
        pdfs.aligned_size = dfs.aligned_size;
        pdfs.shard_idx = dfs.shard_idx;
    } else if (d.is_shared_kv_replica()) {
        const auto& skv = d.get_shared_kv_descriptor();
        auto& pskv = out.mutable_shared_kv();
        pskv.object_size = skv.object_size;
        pskv.allocation_id = skv.allocation_id;
    }
    return out;
}

template <typename ProtoReplicaDescT>
Replica::Descriptor FromProtoReplicaImpl(ProtoReplicaDescT&& d) {
    constexpr bool kMove = !std::is_lvalue_reference_v<ProtoReplicaDescT>;
    Replica::Descriptor out{};
    out.id = d.id;
    out.status = FromProto(d.status);
    switch (d.backend_case()) {
        case pb::ReplicaDescriptor::BackendCase::kMemory: {
            MemoryDescriptor m{};
            if constexpr (kMove) {
                auto& pm = d.mutable_memory();
                if (pm.buffer) {
                    m.buffer_descriptor =
                        FromProtoBufferImpl(std::move(*pm.buffer));
                }
                if (pm.locality) {
                    m.locality = FromProto(std::move(*pm.locality));
                }
            } else {
                const auto& pm = d.memory();
                if (pm.buffer) {
                    m.buffer_descriptor = FromProtoBufferImpl(*pm.buffer);
                }
                if (pm.locality) {
                    m.locality = FromProto(*pm.locality);
                }
            }
            out.descriptor_variant = std::move(m);
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kNof: {
            NoFDescriptor n{};
            if constexpr (kMove) {
                auto& pn = d.mutable_nof();
                if (pn.buffer) {
                    n.buffer_descriptor =
                        FromProtoBufferImpl(std::move(*pn.buffer));
                }
            } else {
                const auto& pn = d.nof();
                if (pn.buffer) {
                    n.buffer_descriptor = FromProtoBufferImpl(*pn.buffer);
                }
            }
            out.descriptor_variant = std::move(n);
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kDisk: {
            if constexpr (kMove) {
                auto& pdk = d.mutable_disk();
                out.descriptor_variant =
                    DiskDescriptor{.file_path = std::move(pdk.file_path),
                                   .object_size = pdk.object_size};
            } else {
                const auto& pdk = d.disk();
                out.descriptor_variant = DiskDescriptor{
                    .file_path = pdk.file_path, .object_size = pdk.object_size};
            }
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kLocalDisk: {
            if constexpr (kMove) {
                auto& pld = d.mutable_local_disk();
                out.descriptor_variant = LocalDiskDescriptor{
                    .client_id = FromProtoOpt(pld.client_id),
                    .object_size = pld.object_size,
                    .transport_endpoint = std::move(pld.transport_endpoint)};
            } else {
                const auto& pld = d.local_disk();
                out.descriptor_variant = LocalDiskDescriptor{
                    .client_id = FromProtoOpt(pld.client_id),
                    .object_size = pld.object_size,
                    .transport_endpoint = pld.transport_endpoint};
            }
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kDfs: {
            if constexpr (kMove) {
                auto& pdfs = d.mutable_dfs();
                out.descriptor_variant = DistributedFSDescriptor{
                    .file_path = std::move(pdfs.file_path),
                    .offset = pdfs.offset,
                    .object_size = pdfs.object_size,
                    .aligned_size = pdfs.aligned_size,
                    .shard_idx = pdfs.shard_idx};
            } else {
                const auto& pdfs = d.dfs();
                out.descriptor_variant =
                    DistributedFSDescriptor{.file_path = pdfs.file_path,
                                            .offset = pdfs.offset,
                                            .object_size = pdfs.object_size,
                                            .aligned_size = pdfs.aligned_size,
                                            .shard_idx = pdfs.shard_idx};
            }
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kSharedKv: {
            const auto& pskv = d.shared_kv();
            out.descriptor_variant =
                SharedKvDescriptor{.object_size = pskv.object_size,
                                   .allocation_id = pskv.allocation_id};
            break;
        }
        case pb::ReplicaDescriptor::BackendCase::kNotSet:
            break;
    }
    return out;
}

}  // namespace

pb::ReplicaDescriptor ToProto(const Replica::Descriptor& d) {
    return ToProtoReplicaImpl(d);
}

pb::ReplicaDescriptor ToProto(Replica::Descriptor&& d) {
    return ToProtoReplicaImpl(std::move(d));
}

Replica::Descriptor FromProto(const pb::ReplicaDescriptor& d) {
    return FromProtoReplicaImpl(d);
}

Replica::Descriptor FromProto(pb::ReplicaDescriptor&& d) {
    return FromProtoReplicaImpl(std::move(d));
}

pb::PlacementPolicy ToProtoPolicy(const ReplicateConfig& cfg) {
    pb::PlacementPolicy out;
    out.data_type = ToProto(cfg.data_type);

    pb::ReplicaTargets replicas;
    replicas.memory = cfg.replica_num;
    replicas.nof = cfg.nof_replica_num;
    replicas.dfs = cfg.dfs_replica_num;
    replicas.shared_nvme_kv = cfg.shared_nvme_kv_replica_num;
    out.replicas = std::move(replicas);

    if (cfg.soft_pin_action != SoftPinAction::PRESERVE ||
        cfg.soft_pin_ttl_ms.has_value() || cfg.with_hard_pin) {
        pb::PinPolicy pin;
        pin.soft_pin_action = ToProto(cfg.soft_pin_action);
        pin.soft_pin_ttl_ms = cfg.soft_pin_ttl_ms;
        pin.hard_pin = cfg.with_hard_pin;
        out.pin = std::move(pin);
    }

    if (!cfg.preferred_segments.empty() || !cfg.preferred_segment.empty() ||
        !cfg.preferred_nof_segments.empty() || cfg.prefer_alloc_in_same_node ||
        cfg.preferred_hca_names.has_value()) {
        pb::SegmentPreference pref;
        pref.preferred_segments = cfg.preferred_segments;
        pref.preferred_segment = cfg.preferred_segment;
        pref.preferred_nof_segments = cfg.preferred_nof_segments;
        pref.prefer_same_node = cfg.prefer_alloc_in_same_node;
        if (cfg.preferred_hca_names) {
            pb::HcaPreference hca;
            hca.hca_names = *cfg.preferred_hca_names;
            pref.preferred_hca = std::move(hca);
        }
        out.preference = std::move(pref);
    }

    if (!cfg.host_id.empty() || cfg.requester_self_id.has_value() ||
        cfg.fabric_domain.has_value() || cfg.requester_placement.has_value()) {
        pb::RequesterContext req_ctx;
        req_ctx.host_id = cfg.host_id;
        req_ctx.self_id = cfg.requester_self_id;
        req_ctx.fabric_domain = cfg.fabric_domain;
        if (cfg.requester_placement) {
            req_ctx.placement = ToProto(*cfg.requester_placement);
        }
        out.requester = std::move(req_ctx);
    }
    return out;
}

ReplicateConfig FromProtoPolicy(const pb::PlacementPolicy& policy) {
    ReplicateConfig out;
    out.data_type = FromProto(policy.data_type);
    if (policy.replicas) {
        out.replica_num = static_cast<size_t>(policy.replicas->memory);
        out.nof_replica_num = static_cast<size_t>(policy.replicas->nof);
        out.dfs_replica_num = static_cast<size_t>(policy.replicas->dfs);
        out.shared_nvme_kv_replica_num =
            static_cast<size_t>(policy.replicas->shared_nvme_kv);
    }
    if (policy.pin) {
        out.soft_pin_action = FromProto(policy.pin->soft_pin_action);
        out.soft_pin_ttl_ms = policy.pin->soft_pin_ttl_ms;
        out.with_hard_pin = policy.pin->hard_pin;
    }
    if (policy.preference) {
        out.preferred_segments = policy.preference->preferred_segments;
        out.preferred_segment = policy.preference->preferred_segment;
        out.preferred_nof_segments = policy.preference->preferred_nof_segments;
        out.prefer_alloc_in_same_node = policy.preference->prefer_same_node;
        if (policy.preference->preferred_hca) {
            out.preferred_hca_names =
                policy.preference->preferred_hca->hca_names;
        }
    }
    if (policy.requester) {
        out.host_id = policy.requester->host_id;
        out.requester_self_id = policy.requester->self_id;
        out.fabric_domain = policy.requester->fabric_domain;
        if (policy.requester->placement) {
            out.requester_placement = FromProto(*policy.requester->placement);
        }
    }
    return out;
}

pb::PutStartItem ToProto(const PutStartItem& item) {
    pb::PutStartItem out;
    out.key = item.key;
    out.size = item.size;
    if (!item.hints.empty()) {
        pb::KeyHints hints;
        hints.group_id = item.hints.group_id;
        hints.session_id = item.hints.session_id;
        hints.residency_affinity_id = item.hints.residency_affinity_id;
        if (item.hints.kv_cache_kind) {
            hints.kv_cache_kind = ToProto(*item.hints.kv_cache_kind);
        }
        if (item.hints.preferred_hca_names) {
            pb::HcaPreference hca;
            hca.hca_names = *item.hints.preferred_hca_names;
            hints.preferred_hca = std::move(hca);
        }
        out.hints = std::move(hints);
    }
    return out;
}

PutStartItem FromProto(const pb::PutStartItem& item) {
    PutStartItem out;
    out.key = item.key;
    out.size = item.size;
    if (item.hints) {
        out.hints.group_id = item.hints->group_id;
        out.hints.session_id = item.hints->session_id;
        out.hints.residency_affinity_id = item.hints->residency_affinity_id;
        if (item.hints->kv_cache_kind) {
            out.hints.kv_cache_kind = FromProto(*item.hints->kv_cache_kind);
        }
        if (item.hints->preferred_hca) {
            out.hints.preferred_hca_names =
                item.hints->preferred_hca->hca_names;
        }
    }
    return out;
}

PutStartItem FromProto(pb::PutStartItem&& item) {
    PutStartItem out;
    out.key = std::move(item.key);
    out.size = item.size;
    if (item.hints) {
        out.hints.group_id = std::move(item.hints->group_id);
        out.hints.session_id = std::move(item.hints->session_id);
        out.hints.residency_affinity_id =
            std::move(item.hints->residency_affinity_id);
        if (item.hints->kv_cache_kind) {
            out.hints.kv_cache_kind = FromProto(*item.hints->kv_cache_kind);
        }
        if (item.hints->preferred_hca) {
            out.hints.preferred_hca_names =
                std::move(item.hints->preferred_hca->hca_names);
        }
    }
    return out;
}

pb::PutFinishItem ToProto(const ObjectMeta& meta) {
    pb::PutFinishItem out;
    out.key = meta.key;
    out.object_checksum = meta.object_checksum;
    out.shared_kv_allocation_id = meta.shared_kv_allocation_id;
    return out;
}

ObjectMeta FromProtoEnd(const pb::PutFinishItem& item) {
    return ObjectMeta{.key = item.key,
                      .object_checksum = item.object_checksum,
                      .shared_kv_allocation_id = item.shared_kv_allocation_id};
}

ObjectMeta FromProtoEnd(pb::PutFinishItem&& item) {
    return ObjectMeta{.key = std::move(item.key),
                      .object_checksum = item.object_checksum,
                      .shared_kv_allocation_id = item.shared_kv_allocation_id};
}

pb::PutFinishItem ToProto(const PutRevokeItem& item) {
    pb::PutFinishItem out;
    out.key = item.key;
    out.shared_kv_allocation_id = item.shared_allocation_id;
    return out;
}

PutRevokeItem FromProtoRevoke(const pb::PutFinishItem& item) {
    return PutRevokeItem{.key = item.key,
                         .shared_allocation_id = item.shared_kv_allocation_id};
}

PutRevokeItem FromProtoRevoke(pb::PutFinishItem&& item) {
    return PutRevokeItem{.key = std::move(item.key),
                         .shared_allocation_id = item.shared_kv_allocation_id};
}

pb::EvictDiskItem ToProto(const EvictDiskReplicaItem& item) {
    pb::EvictDiskItem out;
    out.key = item.key;
    out.expected_replica_id = item.expected_replica_id;
    return out;
}

EvictDiskReplicaItem FromProto(const pb::EvictDiskItem& item) {
    return EvictDiskReplicaItem{
        .key = item.key, .expected_replica_id = item.expected_replica_id};
}

pb::InvalidateSharedKvItem ToProto(const InvalidateSharedKvItem& item) {
    pb::InvalidateSharedKvItem out;
    out.key = item.key;
    out.expected_allocation_id = item.expected_allocation_id;
    return out;
}

InvalidateSharedKvItem FromProto(const pb::InvalidateSharedKvItem& item) {
    return InvalidateSharedKvItem{
        .key = item.key, .expected_allocation_id = item.expected_allocation_id};
}

pb::StorageTaskItem ToProto(const OffloadTaskItem& item) {
    pb::StorageTaskItem out;
    out.tenant_id = item.tenant_id;
    out.key = item.key;
    out.size = item.size;
    return out;
}

OffloadTaskItem FromProtoOffloadTask(const pb::StorageTaskItem& item) {
    return OffloadTaskItem{
        .tenant_id = item.tenant_id, .key = item.key, .size = item.size};
}

pb::StorageTaskItem ToProto(const PromotionTaskItem& item) {
    pb::StorageTaskItem out;
    out.tenant_id = item.tenant_id;
    out.key = item.key;
    out.size = item.size;
    return out;
}

PromotionTaskItem FromProtoPromotionTask(const pb::StorageTaskItem& item) {
    return PromotionTaskItem{
        .tenant_id = item.tenant_id, .key = item.key, .size = item.size};
}

pb::StorageObjectMetadata ToProto(const StorageObjectMetadata& meta) {
    pb::StorageObjectMetadata out;
    out.bucket_id = meta.bucket_id;
    out.offset = meta.offset;
    out.key_size = meta.key_size;
    out.data_size = meta.data_size;
    out.transport_endpoint = meta.transport_endpoint;
    return out;
}

StorageObjectMetadata FromProto(const pb::StorageObjectMetadata& meta) {
    return StorageObjectMetadata{.bucket_id = meta.bucket_id,
                                 .offset = meta.offset,
                                 .key_size = meta.key_size,
                                 .data_size = meta.data_size,
                                 .transport_endpoint = meta.transport_endpoint};
}

pb::OffloadSuccessItem ToProto(const OffloadSuccessItem& item) {
    pb::OffloadSuccessItem out;
    out.task = ToProto(item.task);
    out.metadata = ToProto(item.metadata);
    return out;
}

OffloadSuccessItem FromProto(const pb::OffloadSuccessItem& item) {
    OffloadSuccessItem out{};
    if (item.task) {
        out.task = FromProtoOffloadTask(*item.task);
    }
    if (item.metadata) {
        out.metadata = FromProto(*item.metadata);
    }
    return out;
}

pb::EngramControlRequest ToProto(const EngramControlRequest& req) {
    pb::EngramControlRequest out;
    out.action = req.action;
    pb::EngramMemberIdentity member;
    member.pool = req.pool;
    member.node = req.node;
    member.incarnation = req.incarnation;
    out.member = std::move(member);
    out.mode = req.mode;
    out.num_callers = req.num_callers;
    if (!req.group.empty() || req.shard != -1 || req.group_size != 0 ||
        !req.boot.empty() || req.generation != 0) {
        pb::EngramGroupPlacement placement;
        placement.group = req.group;
        placement.shard = req.shard;
        placement.group_size = req.group_size;
        placement.boot = req.boot;
        placement.generation = req.generation;
        out.placement = std::move(placement);
    }
    if (!req.key.empty() || !req.value.empty()) {
        pb::EngramRecord record;
        record.key = req.key;
        record.value = req.value;
        out.record = std::move(record);
    }
    return out;
}

EngramControlRequest FromProto(const pb::EngramControlRequest& req) {
    EngramControlRequest out;
    out.action = req.action;
    if (req.member) {
        out.pool = req.member->pool;
        out.node = req.member->node;
        out.incarnation = req.member->incarnation;
    }
    out.mode = req.mode;
    out.num_callers = req.num_callers;
    if (req.placement) {
        out.group = req.placement->group;
        out.shard = req.placement->shard;
        out.group_size = req.placement->group_size;
        out.boot = req.placement->boot;
        out.generation = req.placement->generation;
    }
    if (req.record) {
        out.key = req.record->key;
        out.value = req.record->value;
    }
    return out;
}

pb::EngramControlResponse ToProto(const EngramControlResponse& resp) {
    pb::EngramControlResponse out;
    out.error = resp.error;
    out.retry = resp.retry;
    out.full = resp.full;
    out.found = resp.found;
    if (!resp.group.empty() || resp.shard != -1 || resp.group_size != 0 ||
        !resp.boot.empty() || resp.generation != 0) {
        pb::EngramGroupPlacement placement;
        placement.group = resp.group;
        placement.shard = resp.shard;
        placement.group_size = resp.group_size;
        placement.boot = resp.boot;
        placement.generation = resp.generation;
        out.placement = std::move(placement);
    }
    out.value = resp.value;
    return out;
}

EngramControlResponse FromProto(const pb::EngramControlResponse& resp) {
    EngramControlResponse out;
    out.error = resp.error;
    out.retry = resp.retry;
    out.full = resp.full;
    out.found = resp.found;
    if (resp.placement) {
        out.group = resp.placement->group;
        out.shard = resp.placement->shard;
        out.group_size = resp.placement->group_size;
        out.boot = resp.placement->boot;
        out.generation = resp.placement->generation;
    }
    out.value = resp.value;
    return out;
}

pb::TaskInfo ToProto(const QueryTaskResponse& t) {
    pb::TaskInfo out;
    out.id = ToProto(t.id);
    out.type = ToProto(t.type);
    out.status = ToProto(t.status);
    pb::TimestampPair ts;
    ts.created_at_ms = t.created_at_ms_epoch;
    ts.updated_at_ms = t.last_updated_at_ms_epoch;
    out.timestamps = ts;
    out.assigned_client = ToProto(t.assigned_client);
    out.message = t.message;
    return out;
}

QueryTaskResponse FromProto(const pb::TaskInfo& t) {
    QueryTaskResponse out{};
    out.id = FromProtoOpt(t.id);
    out.type = FromProto(t.type);
    out.status = FromProto(t.status);
    if (t.timestamps) {
        out.created_at_ms_epoch = t.timestamps->created_at_ms;
        out.last_updated_at_ms_epoch = t.timestamps->updated_at_ms;
    }
    out.assigned_client = FromProtoOpt(t.assigned_client);
    out.message = t.message;
    return out;
}

pb::ListTasksRequest ToProto(const TaskListRequest& req) {
    pb::ListTasksRequest out;
    out.tenant_id = req.tenant_id;
    if (req.status) out.status = ToProto(*req.status);
    if (req.type) out.type = ToProto(*req.type);
    if (req.assigned_client)
        out.assigned_client = ToProto(*req.assigned_client);
    out.key = req.key;
    pb::PageRequest page;
    page.page_token = req.page_token;
    page.limit = req.limit;
    out.page = std::move(page);
    return out;
}

TaskListRequest FromProto(const pb::ListTasksRequest& req) {
    TaskListRequest out;
    out.tenant_id = req.tenant_id;
    if (req.status) out.status = FromProto(*req.status);
    if (req.type) out.type = FromProto(*req.type);
    if (req.assigned_client)
        out.assigned_client = FromProto(*req.assigned_client);
    out.key = req.key;
    if (req.page) {
        out.page_token = req.page->page_token;
        out.limit = req.page->limit;
    }
    return out;
}

pb::TaskAssignment ToProto(const TaskAssignment& a) {
    pb::TaskAssignment out;
    out.id = ToProto(a.id);
    out.type = ToProto(a.type);
    out.payload = a.payload;
    out.created_at_ms_epoch = a.created_at_ms_epoch;
    out.max_retry_attempts = a.max_retry_attempts;
    out.retry_capacity_on_master = a.retry_capacity_on_master.value_or(false);
    return out;
}

TaskAssignment FromProto(const pb::TaskAssignment& a) {
    TaskAssignment out;
    out.id = FromProtoOpt(a.id);
    out.type = FromProto(a.type);
    out.payload = a.payload;
    out.created_at_ms_epoch = a.created_at_ms_epoch;
    out.max_retry_attempts = a.max_retry_attempts;
    if (a.retry_capacity_on_master) {
        out.retry_capacity_on_master = true;
    }
    return out;
}

pb::DrainJobInfo ToProto(const QueryJobResponse& job) {
    pb::DrainJobInfo out;
    out.id = ToProto(job.id);
    out.type = ToProto(job.type);
    out.status = ToProto(job.status);
    pb::TimestampPair ts;
    ts.created_at_ms = job.created_at_ms_epoch;
    ts.updated_at_ms = job.last_updated_at_ms_epoch;
    out.timestamps = ts;
    out.segments = job.segments;
    pb::DrainJobProgress progress;
    progress.succeeded_units = job.succeeded_units;
    progress.failed_units = job.failed_units;
    progress.blocked_units = job.blocked_units;
    progress.active_units = job.active_units;
    progress.migrated_bytes = job.migrated_bytes;
    out.progress = progress;
    out.message = job.message;
    return out;
}

QueryJobResponse FromProto(const pb::DrainJobInfo& job) {
    QueryJobResponse out{};
    out.id = FromProtoOpt(job.id);
    out.type = FromProto(job.type);
    out.status = FromProto(job.status);
    if (job.timestamps) {
        out.created_at_ms_epoch = job.timestamps->created_at_ms;
        out.last_updated_at_ms_epoch = job.timestamps->updated_at_ms;
    }
    out.segments = job.segments;
    if (job.progress) {
        out.succeeded_units = job.progress->succeeded_units;
        out.failed_units = job.progress->failed_units;
        out.blocked_units = job.progress->blocked_units;
        out.active_units = job.progress->active_units;
        out.migrated_bytes = job.progress->migrated_bytes;
    }
    out.message = job.message;
    return out;
}

pb::ListDrainJobsRequest ToProto(const DrainJobListRequest& req) {
    pb::ListDrainJobsRequest out;
    if (req.status) out.status = ToProto(*req.status);
    out.segment = req.segment;
    pb::PageRequest page;
    page.page_token = req.page_token;
    page.limit = req.limit;
    out.page = std::move(page);
    return out;
}

DrainJobListRequest FromProto(const pb::ListDrainJobsRequest& req) {
    DrainJobListRequest out;
    if (req.status) out.status = FromProto(*req.status);
    out.segment = req.segment;
    if (req.page) {
        out.page_token = req.page->page_token;
        out.limit = req.page->limit;
    }
    return out;
}

// ---- Weight management DTO conversions ----

pb::WeightRevisionIdentity ToProto(const WeightRevisionIdentity& id) {
    pb::WeightRevisionIdentity out;
    out.tenant_id = id.tenant_id;
    out.name_space = id.name_space;
    out.resource_id = id.resource_id;
    out.revision = id.revision;
    out.weight_generation = id.weight_generation;
    return out;
}

WeightRevisionIdentity FromProto(const pb::WeightRevisionIdentity& id) {
    return WeightRevisionIdentity{.tenant_id = id.tenant_id,
                                  .name_space = id.name_space,
                                  .resource_id = id.resource_id,
                                  .revision = id.revision,
                                  .weight_generation = id.weight_generation};
}

pb::WeightManifestReference ToProto(const WeightManifestReference& ref) {
    pb::WeightManifestReference out;
    out.manifest_key = ref.manifest_key;
    out.manifest_sha256 = ref.manifest_sha256;
    out.payload_group_id = ref.payload_group_id;
    out.payload_keys_sha256 = ref.payload_keys_sha256;
    out.payload_count = ref.payload_count;
    out.logical_bytes = ref.logical_bytes;
    return out;
}

WeightManifestReference FromProto(const pb::WeightManifestReference& ref) {
    return WeightManifestReference{
        .manifest_key = ref.manifest_key,
        .manifest_sha256 = ref.manifest_sha256,
        .payload_group_id = ref.payload_group_id,
        .payload_keys_sha256 = ref.payload_keys_sha256,
        .payload_count = ref.payload_count,
        .logical_bytes = ref.logical_bytes};
}

pb::WeightStoragePolicy ToProto(const WeightStoragePolicy& policy) {
    pb::WeightStoragePolicy out;
    out.preferred_residency = ToProto(policy.preferred_residency);
    out.mixed_hot_ratio = policy.mixed_hot_ratio;
    out.migration_mode = ToProto(policy.migration_mode);
    return out;
}

WeightStoragePolicy FromProto(const pb::WeightStoragePolicy& policy) {
    return WeightStoragePolicy{
        .preferred_residency = FromProto(policy.preferred_residency),
        .mixed_hot_ratio = policy.mixed_hot_ratio,
        .migration_mode = FromProto(policy.migration_mode)};
}

pb::WeightAffinityMappingEntry ToProto(
    const WeightAffinityMappingEntry& entry) {
    pb::WeightAffinityMappingEntry out;
    out.key = entry.key;
    out.size = entry.size;
    out.affinity_id = entry.affinity_id;
    return out;
}

WeightAffinityMappingEntry FromProto(
    const pb::WeightAffinityMappingEntry& entry) {
    return WeightAffinityMappingEntry{
        .key = entry.key, .size = entry.size, .affinity_id = entry.affinity_id};
}

pb::WeightAffinitySummary ToProto(const WeightAffinitySummary& summary) {
    pb::WeightAffinitySummary out;
    out.affinity_count = summary.affinity_count;
    out.affinity_digest = summary.affinity_digest;
    return out;
}

WeightAffinitySummary FromProto(const pb::WeightAffinitySummary& summary) {
    return WeightAffinitySummary{.affinity_count = summary.affinity_count,
                                 .affinity_digest = summary.affinity_digest};
}

pb::WeightRevisionMetadata ToProto(const WeightRevisionMetadata& meta) {
    pb::WeightRevisionMetadata out;
    out.identity = ToProto(meta.identity);
    out.manifest = ToProto(meta.manifest);
    out.policy = ToProto(meta.policy);
    pb::WeightRevisionStatus status;
    status.availability = ToProto(meta.availability);
    status.residency = ToProto(meta.residency);
    status.operation_id = meta.operation_id;
    status.observed_hot_ratio = meta.observed_hot_ratio;
    out.status = status;
    pb::WeightAffinitySummary affinity;
    affinity.affinity_count = meta.affinity_count;
    affinity.affinity_digest = meta.affinity_digest;
    out.affinity_summary = std::move(affinity);
    out.metadata_generation = meta.metadata_generation;
    pb::TimestampPair ts;
    ts.created_at_ms = static_cast<int64_t>(meta.created_at_ms);
    ts.updated_at_ms = static_cast<int64_t>(meta.updated_at_ms);
    out.timestamps = ts;
    out.import_layout.reserve(meta.import_layout.size());
    for (const auto& entry : meta.import_layout) {
        out.import_layout.push_back(ToProto(entry));
    }
    return out;
}

WeightRevisionMetadata FromProto(const pb::WeightRevisionMetadata& meta) {
    WeightRevisionMetadata out;
    if (meta.identity) out.identity = FromProto(*meta.identity);
    if (meta.manifest) out.manifest = FromProto(*meta.manifest);
    if (meta.policy) out.policy = FromProto(*meta.policy);
    if (meta.status) {
        out.availability = FromProto(meta.status->availability);
        out.residency = FromProto(meta.status->residency);
        out.operation_id = meta.status->operation_id;
        out.observed_hot_ratio = meta.status->observed_hot_ratio;
    }
    if (meta.affinity_summary) {
        out.affinity_count = meta.affinity_summary->affinity_count;
        out.affinity_digest = meta.affinity_summary->affinity_digest;
    }
    out.metadata_generation = meta.metadata_generation;
    if (meta.timestamps) {
        out.created_at_ms =
            static_cast<uint64_t>(meta.timestamps->created_at_ms);
        out.updated_at_ms =
            static_cast<uint64_t>(meta.timestamps->updated_at_ms);
    }
    out.import_layout.reserve(meta.import_layout.size());
    for (const auto& entry : meta.import_layout) {
        out.import_layout.push_back(FromProto(entry));
    }
    return out;
}

pb::WeightRevisionLease ToProto(const WeightRevisionLease& lease) {
    pb::WeightRevisionLease out;
    out.lease_id = lease.lease_id;
    out.identity = ToProto(lease.identity);
    out.holder = lease.holder;
    out.expires_at_ms = lease.expires_at_ms;
    out.fenced_metadata_generation = lease.fenced_metadata_generation;
    return out;
}

WeightRevisionLease FromProto(const pb::WeightRevisionLease& lease) {
    WeightRevisionLease out;
    out.lease_id = lease.lease_id;
    if (lease.identity) out.identity = FromProto(*lease.identity);
    out.holder = lease.holder;
    out.expires_at_ms = lease.expires_at_ms;
    out.fenced_metadata_generation = lease.fenced_metadata_generation;
    return out;
}

pb::WeightResidencyOperation ToProto(const WeightResidencyOperation& op) {
    pb::WeightResidencyOperation out;
    out.operation_id = op.operation_id;
    out.identity = ToProto(op.identity);
    out.kind = ToProto(op.kind);
    pb::WeightResidencyTarget target;
    target.residency = ToProto(op.target_residency);
    target.hot_ratio = op.target_hot_ratio;
    out.target = target;
    out.fenced_metadata_generation = op.fenced_metadata_generation;
    pb::TimestampPair ts;
    ts.created_at_ms = static_cast<int64_t>(op.started_at_ms);
    ts.updated_at_ms = static_cast<int64_t>(op.updated_at_ms);
    out.timestamps = ts;
    pb::WeightOperationProgress progress;
    progress.processed_units = op.processed_units;
    progress.total_units = op.total_units;
    progress.processed_bytes = op.processed_bytes;
    progress.total_bytes = op.total_bytes;
    progress.cursor = op.cursor;
    out.progress = std::move(progress);
    out.message = op.message;
    return out;
}

WeightResidencyOperation FromProto(const pb::WeightResidencyOperation& op) {
    WeightResidencyOperation out;
    out.operation_id = op.operation_id;
    if (op.identity) out.identity = FromProto(*op.identity);
    out.kind = FromProto(op.kind);
    if (op.target) {
        out.target_residency = FromProto(op.target->residency);
        out.target_hot_ratio = op.target->hot_ratio;
    }
    out.fenced_metadata_generation = op.fenced_metadata_generation;
    if (op.timestamps) {
        out.started_at_ms = static_cast<uint64_t>(op.timestamps->created_at_ms);
        out.updated_at_ms = static_cast<uint64_t>(op.timestamps->updated_at_ms);
    }
    if (op.progress) {
        out.processed_units = op.progress->processed_units;
        out.total_units = op.progress->total_units;
        out.processed_bytes = op.progress->processed_bytes;
        out.total_bytes = op.progress->total_bytes;
        out.cursor = op.progress->cursor;
    }
    out.message = op.message;
    return out;
}

pb::WeightRevisionView ToProto(const WeightRevisionView& view) {
    pb::WeightRevisionView out;
    out.metadata = ToProto(view.metadata);
    out.active_lease_count = view.active_lease_count;
    out.nearest_lease_expiry_ms = view.nearest_lease_expiry_ms;
    return out;
}

WeightRevisionView FromProto(const pb::WeightRevisionView& view) {
    WeightRevisionView out;
    if (view.metadata) out.metadata = FromProto(*view.metadata);
    out.active_lease_count = view.active_lease_count;
    out.nearest_lease_expiry_ms = view.nearest_lease_expiry_ms;
    return out;
}

pb::BeginWeightImportRequest ToProto(const BeginWeightImportRequest& req,
                                     const std::string& tenant_id) {
    pb::BeginWeightImportRequest out;
    out.tenant_id = tenant_id;
    out.identity = ToProto(req.identity);
    out.payload_group_id = req.payload_group_id;
    out.expected_payload_count = req.expected_payload_count;
    out.expected_logical_bytes = req.expected_logical_bytes;
    if (req.policy) out.policy = ToProto(*req.policy);
    out.affinity_summary = ToProto(req.affinity_summary);
    out.payload_layout.reserve(req.payload_layout.size());
    for (const auto& entry : req.payload_layout) {
        out.payload_layout.push_back(ToProto(entry));
    }
    return out;
}

BeginWeightImportRequest FromProto(const pb::BeginWeightImportRequest& req) {
    BeginWeightImportRequest out;
    if (req.identity) out.identity = FromProto(*req.identity);
    out.payload_group_id = req.payload_group_id;
    out.expected_payload_count = req.expected_payload_count;
    out.expected_logical_bytes = req.expected_logical_bytes;
    if (req.policy) out.policy = FromProto(*req.policy);
    if (req.affinity_summary) {
        out.affinity_summary = FromProto(*req.affinity_summary);
    }
    out.payload_layout.reserve(req.payload_layout.size());
    for (const auto& entry : req.payload_layout) {
        out.payload_layout.push_back(FromProto(entry));
    }
    return out;
}

pb::FinishWeightImportRequest ToProto(const CommitWeightImportRequest& req,
                                      const std::string& tenant_id) {
    pb::FinishWeightImportRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    out.abort = false;
    out.manifest = ToProto(req.manifest);
    return out;
}

CommitWeightImportRequest FromProtoCommit(
    const pb::FinishWeightImportRequest& req) {
    CommitWeightImportRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    if (req.manifest) out.manifest = FromProto(*req.manifest);
    return out;
}

pb::FinishWeightImportRequest ToProto(const AbortWeightImportRequest& req,
                                      const std::string& tenant_id) {
    pb::FinishWeightImportRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    out.abort = true;
    return out;
}

AbortWeightImportRequest FromProtoAbort(
    const pb::FinishWeightImportRequest& req) {
    AbortWeightImportRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    return out;
}

pb::GetWeightRevisionRequest ToProto(const GetWeightRevisionRequest& req,
                                     const std::string& tenant_id) {
    pb::GetWeightRevisionRequest out;
    out.tenant_id = tenant_id;
    out.identity = ToProto(req.identity);
    return out;
}

GetWeightRevisionRequest FromProto(const pb::GetWeightRevisionRequest& req) {
    GetWeightRevisionRequest out;
    if (req.identity) out.identity = FromProto(*req.identity);
    return out;
}

pb::ListWeightRevisionsRequest ToProto(const ListWeightRevisionsRequest& req,
                                       const std::string& tenant_id) {
    pb::ListWeightRevisionsRequest out;
    out.tenant_id = tenant_id;
    out.name_space = req.name_space;
    out.resource_id = req.resource_id;
    pb::PageRequest page;
    page.page_token = req.page_token;
    page.limit = req.limit;
    out.page = std::move(page);
    return out;
}

ListWeightRevisionsRequest FromProto(
    const pb::ListWeightRevisionsRequest& req) {
    ListWeightRevisionsRequest out;
    out.tenant_id = req.tenant_id;
    out.name_space = req.name_space;
    out.resource_id = req.resource_id;
    if (req.page) {
        out.page_token = req.page->page_token;
        out.limit = req.page->limit;
    }
    return out;
}

pb::UpdateWeightPolicyRequest ToProto(const UpdateWeightPolicyRequest& req,
                                      const std::string& tenant_id) {
    pb::UpdateWeightPolicyRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    out.policy = ToProto(req.policy);
    return out;
}

UpdateWeightPolicyRequest FromProto(const pb::UpdateWeightPolicyRequest& req) {
    UpdateWeightPolicyRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    if (req.policy) out.policy = FromProto(*req.policy);
    return out;
}

pb::AcquireWeightRevisionLeaseRequest ToProto(
    const AcquireWeightRevisionLeaseRequest& req,
    const std::string& tenant_id) {
    pb::AcquireWeightRevisionLeaseRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    out.holder = req.holder;
    out.ttl_ms = req.ttl_ms;
    return out;
}

AcquireWeightRevisionLeaseRequest FromProto(
    const pb::AcquireWeightRevisionLeaseRequest& req) {
    AcquireWeightRevisionLeaseRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    out.holder = req.holder;
    out.ttl_ms = req.ttl_ms;
    return out;
}

pb::UpdateWeightRevisionLeaseRequest ToProto(
    const RenewWeightRevisionLeaseRequest& req, const std::string& tenant_id) {
    pb::UpdateWeightRevisionLeaseRequest out;
    out.tenant_id = tenant_id;
    out.lease_id = req.lease_id;
    out.release = false;
    out.ttl_ms = req.ttl_ms;
    return out;
}

RenewWeightRevisionLeaseRequest FromProtoRenew(
    const pb::UpdateWeightRevisionLeaseRequest& req) {
    RenewWeightRevisionLeaseRequest out;
    out.tenant_id = req.tenant_id;
    out.lease_id = req.lease_id;
    out.ttl_ms = req.ttl_ms;
    return out;
}

pb::UpdateWeightRevisionLeaseRequest ToProto(
    const ReleaseWeightRevisionLeaseRequest& req,
    const std::string& tenant_id) {
    pb::UpdateWeightRevisionLeaseRequest out;
    out.tenant_id = tenant_id;
    out.lease_id = req.lease_id;
    out.release = true;
    out.ttl_ms = 0;
    return out;
}

ReleaseWeightRevisionLeaseRequest FromProtoRelease(
    const pb::UpdateWeightRevisionLeaseRequest& req) {
    ReleaseWeightRevisionLeaseRequest out;
    out.tenant_id = req.tenant_id;
    out.lease_id = req.lease_id;
    return out;
}

pb::StartWeightResidencyOperationRequest ToProto(
    const StartWeightResidencyOperationRequest& req,
    const std::string& tenant_id) {
    pb::StartWeightResidencyOperationRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    pb::WeightResidencyTarget desired;
    desired.residency = ToProto(req.target_residency);
    desired.hot_ratio = req.mixed_hot_ratio;
    out.desired = desired;
    return out;
}

StartWeightResidencyOperationRequest FromProto(
    const pb::StartWeightResidencyOperationRequest& req) {
    StartWeightResidencyOperationRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    if (req.desired) {
        out.target_residency = FromProto(req.desired->residency);
        out.mixed_hot_ratio = req.desired->hot_ratio;
    }
    return out;
}

pb::QueryWeightOperationRequest ToProto(const QueryWeightOperationRequest& req,
                                        const std::string& tenant_id) {
    pb::QueryWeightOperationRequest out;
    out.tenant_id = tenant_id;
    out.operation_id = req.operation_id;
    return out;
}

QueryWeightOperationRequest FromProto(
    const pb::QueryWeightOperationRequest& req) {
    QueryWeightOperationRequest out;
    out.tenant_id = req.tenant_id;
    out.operation_id = req.operation_id;
    return out;
}

pb::DeleteWeightRevisionRequest ToProto(const DeleteWeightRevisionRequest& req,
                                        const std::string& tenant_id) {
    pb::DeleteWeightRevisionRequest out;
    out.tenant_id = tenant_id;
    pb::WeightRevisionFence target;
    target.identity = ToProto(req.identity);
    target.expected_metadata_generation = req.expected_metadata_generation;
    out.target = std::move(target);
    return out;
}

DeleteWeightRevisionRequest FromProto(
    const pb::DeleteWeightRevisionRequest& req) {
    DeleteWeightRevisionRequest out;
    if (req.target) {
        if (req.target->identity)
            out.identity = FromProto(*req.target->identity);
        out.expected_metadata_generation =
            req.target->expected_metadata_generation;
    }
    return out;
}

}  // namespace mooncake::master_rpc
