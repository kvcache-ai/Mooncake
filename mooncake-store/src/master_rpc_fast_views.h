#pragma once

#include <brpc_fast/codec.h>
#include <butil/iobuf.h>
#include <glog/logging.h>

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "common.fast.h"
#include "kv_service.fast.h"
#include "master_proto_convert.h"
#include "replica.h"
#include "rpc_types.h"
#include "types.h"

namespace mooncake::master_rpc {

// Zero-copy encode-only borrow views mirroring hot-path KvService protobuf
// messages. They borrow caller-owned strings and vectors for the duration of a
// single synchronous encode pass, eliminating per-key heap allocations while
// producing byte-for-byte identical wire output to the generated pb:: structs.
// Wire equivalence is verified against pb::*::EncodeTo in unit tests.

namespace fast_view_detail {

using ::brpc_fast::detail::EncodeFieldUnchecked;
using ::brpc_fast::detail::SeqHeaderSize;
using ::brpc_fast::detail::SeqKind;
using ::brpc_fast::detail::SizeField;
using ::brpc_fast::detail::SizeTape;
using ::brpc_fast::detail::SizeTapeGuard;
using ::brpc_fast::detail::TagSize;
using ::brpc_fast::detail::Varint32Size;
using ::brpc_fast::detail::WireType;
using ::brpc_fast::detail::WriteConstSeqHeader;
using ::brpc_fast::detail::WriteConstTag;
using ::brpc_fast::detail::WriteVarint32Raw;

template <uint32_t FieldNumber, typename SizeBodyFn>
inline size_t SizeSubmessageField(SizeTape& tape, SizeBodyFn&& size_body) {
    const size_t slot = tape.Reserve();
    const size_t body_len = size_body(tape);
    tape.Set(slot, static_cast<uint32_t>(body_len));
    return TagSize(FieldNumber, WireType::kBytes) +
           Varint32Size(static_cast<uint32_t>(body_len)) + body_len;
}

template <uint32_t FieldNumber, typename EncodeBodyFn>
inline uint8_t* EncodeSubmessageField(uint8_t* dst, const uint32_t*& tape,
                                      EncodeBodyFn&& encode_body) noexcept {
    dst = WriteConstTag<FieldNumber, WireType::kBytes>(dst);
    const uint32_t body_len = *tape++;
    dst = WriteVarint32Raw(dst, body_len);
    return encode_body(dst, tape);
}

template <uint32_t FieldNumber, typename Container, typename SizeElemFn>
inline size_t SizeRepeatedSubmessages(const Container& items, SizeTape& tape,
                                      SizeElemFn&& size_elem) {
    if (items.empty()) {
        return 0;
    }
    const size_t list_slot = tape.Reserve();
    size_t body_len = Varint32Size(static_cast<uint32_t>(items.size()));
    for (const auto& item : items) {
        const size_t elem_slot = tape.Reserve();
        const size_t elem_len = size_elem(item, tape);
        tape.Set(elem_slot, static_cast<uint32_t>(elem_len));
        body_len += Varint32Size(static_cast<uint32_t>(elem_len)) + elem_len;
    }
    tape.Set(list_slot, static_cast<uint32_t>(body_len));
    return SeqHeaderSize(FieldNumber) +
           Varint32Size(static_cast<uint32_t>(body_len)) + body_len;
}

template <uint32_t FieldNumber, typename Container, typename EncodeElemFn>
inline uint8_t* EncodeRepeatedSubmessages(uint8_t* dst, const Container& items,
                                          const uint32_t*& tape,
                                          EncodeElemFn&& encode_elem) noexcept {
    if (items.empty()) {
        return dst;
    }
    dst = WriteConstSeqHeader<FieldNumber, SeqKind::kBytesList>(dst);
    const uint32_t body_len = *tape++;
    dst = WriteVarint32Raw(dst, body_len);
    dst = WriteVarint32Raw(dst, static_cast<uint32_t>(items.size()));
    for (const auto& item : items) {
        const uint32_t elem_len = *tape++;
        dst = WriteVarint32Raw(dst, elem_len);
        dst = encode_elem(dst, item, tape);
    }
    return dst;
}

inline size_t SizeBufferDescriptorBody(const AllocatedBuffer::Descriptor& b,
                                       SizeTape& tape) {
    return SizeField<1u, true>(b.size_, tape) +
           SizeField<2u, true>(static_cast<uint64_t>(b.buffer_address_), tape) +
           SizeField<3u, true>(b.protocol_, tape) +
           SizeField<4u, true>(b.transport_endpoint_, tape);
}

inline uint8_t* EncodeBufferDescriptorBody(uint8_t* dst,
                                           const AllocatedBuffer::Descriptor& b,
                                           const uint32_t*& tape) noexcept {
    dst = EncodeFieldUnchecked<1u, true>(dst, b.size_, tape);
    dst = EncodeFieldUnchecked<2u, true>(
        dst, static_cast<uint64_t>(b.buffer_address_), tape);
    dst = EncodeFieldUnchecked<3u, true>(dst, b.protocol_, tape);
    dst = EncodeFieldUnchecked<4u, true>(dst, b.transport_endpoint_, tape);
    return dst;
}

inline size_t SizeSegmentLocalityBody(const SegmentLocality& loc,
                                      SizeTape& tape) {
    return SizeField<1u, true>(loc.numa_node, tape) +
           SizeField<2u, false>(loc.hca_names, tape);
}

inline uint8_t* EncodeSegmentLocalityBody(uint8_t* dst,
                                          const SegmentLocality& loc,
                                          const uint32_t*& tape) noexcept {
    dst = EncodeFieldUnchecked<1u, true>(dst, loc.numa_node, tape);
    dst = EncodeFieldUnchecked<2u, false>(dst, loc.hca_names, tape);
    return dst;
}

inline size_t SizeReplicaDescriptorBody(const Replica::Descriptor& d,
                                        SizeTape& tape) {
    size_t sz = SizeField<1u, true>(d.id, tape) +
                SizeField<2u, true>(ToProto(d.status), tape);
    if (d.is_memory_replica()) {
        const auto& m = d.get_memory_descriptor();
        sz += SizeSubmessageField<3u>(tape, [&](SizeTape& t) {
            size_t msz = SizeSubmessageField<1u>(t, [&](SizeTape& bt) {
                return SizeBufferDescriptorBody(m.buffer_descriptor, bt);
            });
            if (m.locality) {
                msz += SizeSubmessageField<2u>(t, [&](SizeTape& lt) {
                    return SizeSegmentLocalityBody(*m.locality, lt);
                });
            }
            return msz;
        });
    } else if (d.is_nof_replica()) {
        const auto& n = d.get_nof_descriptor();
        sz += SizeSubmessageField<4u>(tape, [&](SizeTape& t) {
            return SizeSubmessageField<1u>(t, [&](SizeTape& bt) {
                return SizeBufferDescriptorBody(n.buffer_descriptor, bt);
            });
        });
    } else if (d.is_disk_replica()) {
        const auto& dk = d.get_disk_descriptor();
        sz += SizeSubmessageField<5u>(tape, [&](SizeTape& t) {
            return SizeField<1u, true>(dk.file_path, t) +
                   SizeField<2u, true>(dk.object_size, t);
        });
    } else if (d.is_local_disk_replica()) {
        const auto& ld = d.get_local_disk_descriptor();
        sz += SizeSubmessageField<6u>(tape, [&](SizeTape& t) {
            const std::optional<pb::UUID> cid = ToProto(ld.client_id);
            return SizeField<1u, false>(cid, t) +
                   SizeField<2u, true>(ld.object_size, t) +
                   SizeField<3u, true>(ld.transport_endpoint, t);
        });
    } else if (d.is_dfs_replica()) {
        const auto& dfs = d.get_dfs_descriptor();
        sz += SizeSubmessageField<7u>(tape, [&](SizeTape& t) {
            return SizeField<1u, true>(dfs.file_path, t) +
                   SizeField<2u, true>(dfs.offset, t) +
                   SizeField<3u, true>(dfs.object_size, t) +
                   SizeField<4u, true>(dfs.aligned_size, t) +
                   SizeField<5u, true>(static_cast<int32_t>(dfs.shard_idx), t);
        });
    } else if (d.is_shared_kv_replica()) {
        const auto& skv = d.get_shared_kv_descriptor();
        sz += SizeSubmessageField<8u>(tape, [&](SizeTape& t) {
            return SizeField<1u, true>(skv.object_size, t) +
                   SizeField<2u, true>(skv.allocation_id, t);
        });
    }
    return sz;
}

inline uint8_t* EncodeReplicaDescriptorBody(uint8_t* dst,
                                            const Replica::Descriptor& d,
                                            const uint32_t*& tape) noexcept {
    dst = EncodeFieldUnchecked<1u, true>(dst, d.id, tape);
    dst = EncodeFieldUnchecked<2u, true>(dst, ToProto(d.status), tape);
    if (d.is_memory_replica()) {
        const auto& m = d.get_memory_descriptor();
        dst = EncodeSubmessageField<3u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                p = EncodeSubmessageField<1u>(
                    p, tp, [&](uint8_t* bp, const uint32_t*& btp) noexcept {
                        return EncodeBufferDescriptorBody(
                            bp, m.buffer_descriptor, btp);
                    });
                if (m.locality) {
                    p = EncodeSubmessageField<2u>(
                        p, tp, [&](uint8_t* lp, const uint32_t*& ltp) noexcept {
                            return EncodeSegmentLocalityBody(lp, *m.locality,
                                                             ltp);
                        });
                }
                return p;
            });
    } else if (d.is_nof_replica()) {
        const auto& n = d.get_nof_descriptor();
        dst = EncodeSubmessageField<4u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                return EncodeSubmessageField<1u>(
                    p, tp, [&](uint8_t* bp, const uint32_t*& btp) noexcept {
                        return EncodeBufferDescriptorBody(
                            bp, n.buffer_descriptor, btp);
                    });
            });
    } else if (d.is_disk_replica()) {
        const auto& dk = d.get_disk_descriptor();
        dst = EncodeSubmessageField<5u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                p = EncodeFieldUnchecked<1u, true>(p, dk.file_path, tp);
                p = EncodeFieldUnchecked<2u, true>(p, dk.object_size, tp);
                return p;
            });
    } else if (d.is_local_disk_replica()) {
        const auto& ld = d.get_local_disk_descriptor();
        dst = EncodeSubmessageField<6u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                const std::optional<pb::UUID> cid = ToProto(ld.client_id);
                p = EncodeFieldUnchecked<1u, false>(p, cid, tp);
                p = EncodeFieldUnchecked<2u, true>(p, ld.object_size, tp);
                p = EncodeFieldUnchecked<3u, true>(p, ld.transport_endpoint,
                                                   tp);
                return p;
            });
    } else if (d.is_dfs_replica()) {
        const auto& dfs = d.get_dfs_descriptor();
        dst = EncodeSubmessageField<7u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                p = EncodeFieldUnchecked<1u, true>(p, dfs.file_path, tp);
                p = EncodeFieldUnchecked<2u, true>(p, dfs.offset, tp);
                p = EncodeFieldUnchecked<3u, true>(p, dfs.object_size, tp);
                p = EncodeFieldUnchecked<4u, true>(p, dfs.aligned_size, tp);
                p = EncodeFieldUnchecked<5u, true>(
                    p, static_cast<int32_t>(dfs.shard_idx), tp);
                return p;
            });
    } else if (d.is_shared_kv_replica()) {
        const auto& skv = d.get_shared_kv_descriptor();
        dst = EncodeSubmessageField<8u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                p = EncodeFieldUnchecked<1u, true>(p, skv.object_size, tp);
                p = EncodeFieldUnchecked<2u, true>(p, skv.allocation_id, tp);
                return p;
            });
    }
    return dst;
}

inline size_t SizeKeyHintsBody(const KeyHints& h, SizeTape& tape) {
    size_t sz = 0;
    sz += SizeField<1u, false>(h.group_id, tape);
    sz += SizeField<2u, false>(h.session_id, tape);
    sz += SizeField<3u, false>(h.residency_affinity_id, tape);
    if (h.kv_cache_kind) {
        const std::optional<pb::KVCacheKind> kind = ToProto(*h.kv_cache_kind);
        sz += SizeField<4u, false>(kind, tape);
    }
    if (h.preferred_hca_names) {
        sz += SizeSubmessageField<5u>(tape, [&](SizeTape& t) {
            return SizeField<1u, false>(*h.preferred_hca_names, t);
        });
    }
    return sz;
}

inline uint8_t* EncodeKeyHintsBody(uint8_t* dst, const KeyHints& h,
                                   const uint32_t*& tape) noexcept {
    dst = EncodeFieldUnchecked<1u, false>(dst, h.group_id, tape);
    dst = EncodeFieldUnchecked<2u, false>(dst, h.session_id, tape);
    dst = EncodeFieldUnchecked<3u, false>(dst, h.residency_affinity_id, tape);
    if (h.kv_cache_kind) {
        const std::optional<pb::KVCacheKind> kind = ToProto(*h.kv_cache_kind);
        dst = EncodeFieldUnchecked<4u, false>(dst, kind, tape);
    }
    if (h.preferred_hca_names) {
        dst = EncodeSubmessageField<5u>(
            dst, tape, [&](uint8_t* p, const uint32_t*& tp) noexcept {
                return EncodeFieldUnchecked<1u, false>(
                    p, *h.preferred_hca_names, tp);
            });
    }
    return dst;
}

}  // namespace fast_view_detail

template <typename ViewT>
inline bool EncodeViewToIOBuf(const ViewT& view, ::butil::IOBuf* out) {
    ::brpc_fast::detail::SizeTapeGuard tape_guard;
    ::brpc_fast::detail::SizeTape& tape = tape_guard.Tape();
    const size_t total = view.ComputeSize(tape);
    if (total == 0) {
        return true;
    }
    if (total > ::brpc_fast::kMaxEncodedMessageBytes) [[unlikely]] {
        return false;
    }
    const uint32_t* tape_ptr = tape.Data();
    if (total <= ::brpc_fast::detail::kInlineEncodeCapacity) {
        uint8_t stack_buf[::brpc_fast::detail::kInlineEncodeCapacity];
        uint8_t* end = view.EncodeUnchecked(stack_buf, tape_ptr);
        DCHECK_EQ(static_cast<size_t>(end - stack_buf), total);
        return out->append(stack_buf, total) == 0;
    }
    uint8_t* slab =
        ::brpc_fast::detail::WriteSlabPool::Instance().Acquire(total);
    uint8_t* end = view.EncodeUnchecked(slab, tape_ptr);
    DCHECK_EQ(static_cast<size_t>(end - slab), total);
    if (out->append_user_data(
            slab, total, &::brpc_fast::detail::WriteSlabPool::Release) != 0)
        [[unlikely]] {
        ::brpc_fast::detail::WriteSlabPool::Release(slab);
        return false;
    }
    return true;
}

// ---- Client zero-copy request views ----

struct BatchExistKeyRequestView {
    const std::string& tenant_id;
    std::optional<pb::GrantLeasePolicy> lease_policy;
    const std::vector<std::string>& keys;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeField<1u, true>(tenant_id, tape) +
               fast_view_detail::SizeField<2u, false>(lease_policy, tape) +
               fast_view_detail::SizeField<3u, false>(keys, tape);
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, true>(dst, tenant_id,
                                                               tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, false>(
            dst, lease_policy, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<3u, false>(dst, keys, tape);
        return dst;
    }
};

struct BatchGetReplicaListRequestView {
    const std::string& tenant_id;
    bool read_only;
    const std::vector<std::string>& keys;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeField<1u, true>(tenant_id, tape) +
               fast_view_detail::SizeField<2u, true>(read_only, tape) +
               fast_view_detail::SizeField<3u, false>(keys, tape);
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, true>(dst, tenant_id,
                                                               tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, read_only,
                                                               tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<3u, false>(dst, keys, tape);
        return dst;
    }
};

struct BatchPutStartRequestView {
    std::optional<pb::UUID> client_id;
    const std::string& tenant_id;
    bool upsert;
    std::optional<pb::PlacementPolicy> policy;
    const std::vector<PutStartItem>& items;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        size_t sz = 0;
        sz += fast_view_detail::SizeField<1u, false>(client_id, tape);
        sz += fast_view_detail::SizeField<2u, true>(tenant_id, tape);
        sz += fast_view_detail::SizeField<3u, true>(upsert, tape);
        sz += fast_view_detail::SizeField<4u, false>(policy, tape);
        sz += fast_view_detail::SizeRepeatedSubmessages<5u>(
            items, tape,
            [](const PutStartItem& item, fast_view_detail::SizeTape& t) {
                size_t isz =
                    fast_view_detail::SizeField<1u, true>(item.key, t) +
                    fast_view_detail::SizeField<2u, true>(item.size, t);
                if (!item.hints.empty()) {
                    isz += fast_view_detail::SizeSubmessageField<3u>(
                        t, [&](fast_view_detail::SizeTape& ht) {
                            return fast_view_detail::SizeKeyHintsBody(
                                item.hints, ht);
                        });
                }
                return isz;
            });
        return sz;
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, false>(dst, client_id,
                                                                tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, tenant_id,
                                                               tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<3u, true>(dst, upsert, tape);
        dst = fast_view_detail::EncodeFieldUnchecked<4u, false>(dst, policy,
                                                                tape);
        dst = fast_view_detail::EncodeRepeatedSubmessages<5u>(
            dst, items, tape,
            [](uint8_t* p, const PutStartItem& item,
               const uint32_t*& tp) noexcept {
                p = fast_view_detail::EncodeFieldUnchecked<1u, true>(
                    p, item.key, tp);
                p = fast_view_detail::EncodeFieldUnchecked<2u, true>(
                    p, item.size, tp);
                if (!item.hints.empty()) {
                    p = fast_view_detail::EncodeSubmessageField<3u>(
                        p, tp, [&](uint8_t* hp, const uint32_t*& htp) noexcept {
                            return fast_view_detail::EncodeKeyHintsBody(
                                hp, item.hints, htp);
                        });
                }
                return p;
            });
        return dst;
    }
};

struct BatchPutFinishEndRequestView {
    std::optional<pb::UUID> client_id;
    const std::string& tenant_id;
    pb::ReplicaType replica_type;
    bool upsert;
    pb::PutFinishAction action;
    const std::vector<ObjectMeta>& items;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        size_t sz = 0;
        sz += fast_view_detail::SizeField<1u, false>(client_id, tape);
        sz += fast_view_detail::SizeField<2u, true>(tenant_id, tape);
        sz += fast_view_detail::SizeField<3u, true>(replica_type, tape);
        sz += fast_view_detail::SizeField<4u, true>(upsert, tape);
        sz += fast_view_detail::SizeField<5u, true>(action, tape);
        sz += fast_view_detail::SizeRepeatedSubmessages<6u>(
            items, tape,
            [](const ObjectMeta& meta, fast_view_detail::SizeTape& t) {
                return fast_view_detail::SizeField<1u, true>(meta.key, t) +
                       fast_view_detail::SizeField<2u, false>(
                           meta.object_checksum, t) +
                       fast_view_detail::SizeField<3u, true>(
                           meta.shared_kv_allocation_id, t);
            });
        return sz;
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, false>(dst, client_id,
                                                                tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, tenant_id,
                                                               tape);
        dst = fast_view_detail::EncodeFieldUnchecked<3u, true>(
            dst, replica_type, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<4u, true>(dst, upsert, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<5u, true>(dst, action, tape);
        dst = fast_view_detail::EncodeRepeatedSubmessages<6u>(
            dst, items, tape,
            [](uint8_t* p, const ObjectMeta& meta,
               const uint32_t*& tp) noexcept {
                p = fast_view_detail::EncodeFieldUnchecked<1u, true>(
                    p, meta.key, tp);
                p = fast_view_detail::EncodeFieldUnchecked<2u, false>(
                    p, meta.object_checksum, tp);
                p = fast_view_detail::EncodeFieldUnchecked<3u, true>(
                    p, meta.shared_kv_allocation_id, tp);
                return p;
            });
        return dst;
    }
};

struct BatchPutFinishRevokeRequestView {
    std::optional<pb::UUID> client_id;
    const std::string& tenant_id;
    pb::ReplicaType replica_type;
    bool upsert;
    pb::PutFinishAction action;
    const std::vector<PutRevokeItem>& items;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        size_t sz = 0;
        sz += fast_view_detail::SizeField<1u, false>(client_id, tape);
        sz += fast_view_detail::SizeField<2u, true>(tenant_id, tape);
        sz += fast_view_detail::SizeField<3u, true>(replica_type, tape);
        sz += fast_view_detail::SizeField<4u, true>(upsert, tape);
        sz += fast_view_detail::SizeField<5u, true>(action, tape);
        sz += fast_view_detail::SizeRepeatedSubmessages<6u>(
            items, tape,
            [](const PutRevokeItem& item, fast_view_detail::SizeTape& t) {
                return fast_view_detail::SizeField<1u, true>(item.key, t) +
                       fast_view_detail::SizeField<3u, true>(
                           item.shared_allocation_id, t);
            });
        return sz;
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, false>(dst, client_id,
                                                                tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, tenant_id,
                                                               tape);
        dst = fast_view_detail::EncodeFieldUnchecked<3u, true>(
            dst, replica_type, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<4u, true>(dst, upsert, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<5u, true>(dst, action, tape);
        dst = fast_view_detail::EncodeRepeatedSubmessages<6u>(
            dst, items, tape,
            [](uint8_t* p, const PutRevokeItem& item,
               const uint32_t*& tp) noexcept {
                p = fast_view_detail::EncodeFieldUnchecked<1u, true>(
                    p, item.key, tp);
                p = fast_view_detail::EncodeFieldUnchecked<3u, true>(
                    p, item.shared_allocation_id, tp);
                return p;
            });
        return dst;
    }
};

struct BatchRemoveRequestView {
    const std::string& tenant_id;
    bool force;
    const std::vector<std::string>& keys;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeField<1u, true>(tenant_id, tape) +
               fast_view_detail::SizeField<2u, true>(force, tape) +
               fast_view_detail::SizeField<3u, false>(keys, tape);
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, true>(dst, tenant_id,
                                                               tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, force, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<3u, false>(dst, keys, tape);
        return dst;
    }
};

struct BatchUpdateSoftPinRequestView {
    const std::string& tenant_id;
    uint64_t ttl_ms;
    const std::vector<std::string>& keys;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeField<1u, true>(tenant_id, tape) +
               fast_view_detail::SizeField<2u, true>(ttl_ms, tape) +
               fast_view_detail::SizeField<3u, false>(keys, tape);
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, true>(dst, tenant_id,
                                                               tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, ttl_ms, tape);
        dst =
            fast_view_detail::EncodeFieldUnchecked<3u, false>(dst, keys, tape);
        return dst;
    }
};

struct BatchReplicaClearRequestView {
    std::optional<pb::UUID> client_id;
    const std::string& tenant_id;
    const std::string& segment_name;
    const std::vector<std::string>& object_keys;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeField<1u, false>(client_id, tape) +
               fast_view_detail::SizeField<2u, true>(tenant_id, tape) +
               fast_view_detail::SizeField<3u, true>(segment_name, tape) +
               fast_view_detail::SizeField<4u, false>(object_keys, tape);
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, false>(dst, client_id,
                                                                tape);
        dst = fast_view_detail::EncodeFieldUnchecked<2u, true>(dst, tenant_id,
                                                               tape);
        dst = fast_view_detail::EncodeFieldUnchecked<3u, true>(
            dst, segment_name, tape);
        dst = fast_view_detail::EncodeFieldUnchecked<4u, false>(
            dst, object_keys, tape);
        return dst;
    }
};

// ---- Server zero-copy response views ----

struct BatchGetReplicaListResponseView {
    const std::string& resolved_tenant_id;
    const std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>& results;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        size_t sz =
            fast_view_detail::SizeField<1u, true>(resolved_tenant_id, tape);
        sz += fast_view_detail::SizeRepeatedSubmessages<2u>(
            results, tape,
            [](const tl::expected<GetReplicaListResponse, ErrorCode>& r,
               fast_view_detail::SizeTape& t) {
                if (!r.has_value()) {
                    return fast_view_detail::SizeField<1u, true>(
                        ToProtoError(r.error()), t);
                }
                size_t isz =
                    fast_view_detail::SizeField<1u, true>(
                        ToProtoError(ErrorCode::OK), t) +
                    fast_view_detail::SizeField<2u, true>(r->lease_ttl_ms, t) +
                    fast_view_detail::SizeField<3u, false>(r->object_checksum,
                                                           t);
                isz += fast_view_detail::SizeRepeatedSubmessages<4u>(
                    r->replicas, t,
                    [](const Replica::Descriptor& rep,
                       fast_view_detail::SizeTape& rt) {
                        return fast_view_detail::SizeReplicaDescriptorBody(rep,
                                                                           rt);
                    });
                return isz;
            });
        return sz;
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        dst = fast_view_detail::EncodeFieldUnchecked<1u, true>(
            dst, resolved_tenant_id, tape);
        dst = fast_view_detail::EncodeRepeatedSubmessages<2u>(
            dst, results, tape,
            [](uint8_t* p,
               const tl::expected<GetReplicaListResponse, ErrorCode>& r,
               const uint32_t*& tp) noexcept {
                if (!r.has_value()) {
                    return fast_view_detail::EncodeFieldUnchecked<1u, true>(
                        p, ToProtoError(r.error()), tp);
                }
                p = fast_view_detail::EncodeFieldUnchecked<1u, true>(
                    p, ToProtoError(ErrorCode::OK), tp);
                p = fast_view_detail::EncodeFieldUnchecked<2u, true>(
                    p, r->lease_ttl_ms, tp);
                p = fast_view_detail::EncodeFieldUnchecked<3u, false>(
                    p, r->object_checksum, tp);
                p = fast_view_detail::EncodeRepeatedSubmessages<4u>(
                    p, r->replicas, tp,
                    [](uint8_t* rp, const Replica::Descriptor& rep,
                       const uint32_t*& rtp) noexcept {
                        return fast_view_detail::EncodeReplicaDescriptorBody(
                            rp, rep, rtp);
                    });
                return p;
            });
        return dst;
    }
};

struct BatchPutStartResponseView {
    const std::vector<
        tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>& results;

    size_t ComputeSize(::brpc_fast::detail::SizeTape& tape) const {
        return fast_view_detail::SizeRepeatedSubmessages<1u>(
            results, tape,
            [](const tl::expected<std::vector<Replica::Descriptor>, ErrorCode>&
                   r,
               fast_view_detail::SizeTape& t) {
                if (!r.has_value()) {
                    return fast_view_detail::SizeField<1u, true>(
                        ToProtoError(r.error()), t);
                }
                size_t isz = fast_view_detail::SizeField<1u, true>(
                    ToProtoError(ErrorCode::OK), t);
                isz += fast_view_detail::SizeRepeatedSubmessages<2u>(
                    *r, t,
                    [](const Replica::Descriptor& rep,
                       fast_view_detail::SizeTape& rt) {
                        return fast_view_detail::SizeReplicaDescriptorBody(rep,
                                                                           rt);
                    });
                return isz;
            });
    }

    uint8_t* EncodeUnchecked(uint8_t* dst,
                             const uint32_t*& tape) const noexcept {
        return fast_view_detail::EncodeRepeatedSubmessages<1u>(
            dst, results, tape,
            [](uint8_t* p,
               const tl::expected<std::vector<Replica::Descriptor>, ErrorCode>&
                   r,
               const uint32_t*& tp) noexcept {
                if (!r.has_value()) {
                    return fast_view_detail::EncodeFieldUnchecked<1u, true>(
                        p, ToProtoError(r.error()), tp);
                }
                p = fast_view_detail::EncodeFieldUnchecked<1u, true>(
                    p, ToProtoError(ErrorCode::OK), tp);
                p = fast_view_detail::EncodeRepeatedSubmessages<2u>(
                    p, *r, tp,
                    [](uint8_t* rp, const Replica::Descriptor& rep,
                       const uint32_t*& rtp) noexcept {
                        return fast_view_detail::EncodeReplicaDescriptorBody(
                            rp, rep, rtp);
                    });
                return p;
            });
    }
};

}  // namespace mooncake::master_rpc
