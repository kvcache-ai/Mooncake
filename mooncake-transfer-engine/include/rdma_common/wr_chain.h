// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <infiniband/verbs.h>

#include <cstddef>
#include <cstring>
#include <type_traits>
#include <utility>
#include <vector>

namespace mooncake::rdma {

enum class PostAcceptance { None, Prefix, All, Unknown };

struct PostChainResult {
    int rc = 0;
    size_t attempted = 0;
    // Meaningful only when acceptanceKnown() is true. Unknown must never be
    // interpreted as permission to release or replay the entire chain.
    size_t accepted_prefix = 0;
    bool bad_wr_in_chain = true;
    PostAcceptance acceptance = PostAcceptance::None;

    bool acceptanceKnown() const {
        return acceptance != PostAcceptance::Unknown;
    }
};

// Owned by one submission lane. prepare() may grow the arrays: populate all
// next/sg_list pointers afterwards and retain the storage until post returns.
// Completion ownership and the lifetime of payload memory stay in the caller.
class WrChainScratch {
   public:
    void reserve(size_t wr_count, size_t sge_count) {
        if (wr_count > wrs_.capacity() || sge_count > sges_.capacity())
            ++growth_count_;
        wrs_.reserve(wr_count);
        sges_.reserve(sge_count);
    }

    void prepare(size_t wr_count, size_t sge_count) {
        reserve(wr_count, sge_count);
        wrs_.resize(wr_count);
        sges_.resize(sge_count);
        if (wr_count) std::memset(wrs_.data(), 0, wr_count * sizeof(ibv_send_wr));
        if (sge_count) std::memset(sges_.data(), 0, sge_count * sizeof(ibv_sge));
    }

    ibv_send_wr* wrs() { return wrs_.data(); }
    ibv_sge* sges() { return sges_.data(); }
    const ibv_send_wr* wrs() const { return wrs_.data(); }
    const ibv_sge* sges() const { return sges_.data(); }
    size_t wrCount() const { return wrs_.size(); }
    size_t sgeCount() const { return sges_.size(); }
    size_t growthCount() const { return growth_count_; }

   private:
    static_assert(std::is_trivially_copyable_v<ibv_send_wr>);
    static_assert(std::is_trivially_copyable_v<ibv_sge>);
    std::vector<ibv_send_wr> wrs_;
    std::vector<ibv_sge> sges_;
    size_t growth_count_ = 0;
};

template <typename PostFn>
PostChainResult postLinkedChain(ibv_qp* qp, ibv_send_wr* wrs, size_t count,
                                PostFn&& post_fn) {
    PostChainResult result;
    result.attempted = count;
    if (!count) return result;
    for (size_t i = 0; i < count; ++i)
        wrs[i].next = i + 1 < count ? &wrs[i + 1] : nullptr;

    ibv_send_wr* bad_wr = nullptr;
    result.rc = std::forward<PostFn>(post_fn)(qp, wrs, &bad_wr);
    if (!result.rc) {
        result.accepted_prefix = count;
        result.acceptance = PostAcceptance::All;
        return result;
    }
    // Equality is defined even for a foreign pointer; pointer subtraction is
    // not. A missing/foreign boundary conveys no knowledge of accepted work.
    result.bad_wr_in_chain = false;
    result.acceptance = PostAcceptance::Unknown;
    for (size_t i = 0; i < count; ++i) {
        if (bad_wr != &wrs[i]) continue;
        result.accepted_prefix = i;
        result.bad_wr_in_chain = true;
        result.acceptance = i ? PostAcceptance::Prefix : PostAcceptance::None;
        break;
    }
    return result;
}

inline PostChainResult postLinkedChain(ibv_qp* qp, ibv_send_wr* wrs,
                                       size_t count) {
    return postLinkedChain(qp, wrs, count,
                           [](ibv_qp* q, ibv_send_wr* first, ibv_send_wr** bad) {
                               return ibv_post_send(q, first, bad);
                           });
}

}  // namespace mooncake::rdma
