#include "rdma_common/wr_chain.h"

#include <gtest/gtest.h>

#include <cerrno>
#include <cstdint>

namespace mooncake::rdma {
namespace {

TEST(RdmaWrChainTest, SuccessLinksOneChainAndAcceptsAll) {
    WrChainScratch scratch;
    scratch.prepare(4, 4);
    for (size_t i = 0; i < 4; ++i) scratch.wrs()[i].wr_id = i + 1;

    size_t seen = 0;
    auto result = postLinkedChain(
        reinterpret_cast<ibv_qp*>(uintptr_t{1}), scratch.wrs(), 4,
        [&](ibv_qp*, ibv_send_wr* first, ibv_send_wr** bad) {
            EXPECT_EQ(bad != nullptr, true);
            for (auto* wr = first; wr != nullptr; wr = wr->next) {
                EXPECT_EQ(wr->wr_id, seen + 1);
                ++seen;
            }
            return 0;
        });

    EXPECT_EQ(seen, 4u);
    EXPECT_EQ(result.rc, 0);
    EXPECT_EQ(result.attempted, 4u);
    EXPECT_EQ(result.accepted_prefix, 4u);
    EXPECT_TRUE(result.bad_wr_in_chain);
    EXPECT_EQ(result.acceptance, PostAcceptance::All);
    EXPECT_TRUE(result.acceptanceKnown());
    EXPECT_EQ(scratch.wrs()[3].next, nullptr);
}

TEST(RdmaWrChainTest, EveryBadWrPositionMapsToAcceptedPrefix) {
    for (size_t failed = 0; failed < 5; ++failed) {
        WrChainScratch scratch;
        scratch.prepare(5, 5);
        auto result = postLinkedChain(
            reinterpret_cast<ibv_qp*>(uintptr_t{1}), scratch.wrs(), 5,
            [&](ibv_qp*, ibv_send_wr*, ibv_send_wr** bad) {
                *bad = &scratch.wrs()[failed];
                return EAGAIN;
            });
        EXPECT_EQ(result.rc, EAGAIN) << "failed=" << failed;
        EXPECT_EQ(result.accepted_prefix, failed) << "failed=" << failed;
        EXPECT_TRUE(result.bad_wr_in_chain) << "failed=" << failed;
        EXPECT_TRUE(result.acceptanceKnown());
        EXPECT_EQ(result.acceptance,
                  failed == 0 ? PostAcceptance::None : PostAcceptance::Prefix);
    }
}

TEST(RdmaWrChainTest, ForeignOrMissingBadWrHasUnknownAcceptance) {
    WrChainScratch scratch;
    scratch.prepare(3, 3);
    ibv_send_wr foreign{};

    for (ibv_send_wr* injected :
         {static_cast<ibv_send_wr*>(nullptr), &foreign, scratch.wrs() + 3}) {
        auto result = postLinkedChain(
            reinterpret_cast<ibv_qp*>(uintptr_t{1}), scratch.wrs(), 3,
            [&](ibv_qp*, ibv_send_wr*, ibv_send_wr** bad) {
                *bad = injected;
                return EIO;
            });
        EXPECT_EQ(result.accepted_prefix, 0u);
        EXPECT_FALSE(result.bad_wr_in_chain);
        EXPECT_FALSE(result.acceptanceKnown());
        EXPECT_EQ(result.acceptance, PostAcceptance::Unknown);
    }
}

TEST(RdmaWrChainTest, ScratchReusesCapacityAndClearsDescriptors) {
    WrChainScratch scratch;
    scratch.prepare(8, 8);
    const size_t first_growths = scratch.growthCount();
    scratch.wrs()[0].wr_id = 123;
    scratch.sges()[0].length = 456;

    scratch.prepare(4, 4);

    EXPECT_EQ(scratch.growthCount(), first_growths);
    EXPECT_EQ(scratch.wrs()[0].wr_id, 0u);
    EXPECT_EQ(scratch.sges()[0].length, 0u);
}

TEST(RdmaWrChainTest, EmptyChainDoesNotCallProvider) {
    bool called = false;
    auto result = postLinkedChain(nullptr, nullptr, 0,
                                  [&](ibv_qp*, ibv_send_wr*, ibv_send_wr**) {
                                      called = true;
                                      return EIO;
                                  });
    EXPECT_FALSE(called);
    EXPECT_TRUE(result.acceptanceKnown());
    EXPECT_EQ(result.acceptance, PostAcceptance::None);
    EXPECT_EQ(result.attempted, 0u);
}

TEST(RdmaWrChainTest, ReservedScratchDoesNotGrowDuringPostingWindows) {
    WrChainScratch scratch;
    scratch.reserve(128, 128);
    const auto growths = scratch.growthCount();
    for (size_t count : {size_t{1}, size_t{128}, size_t{17}}) {
        scratch.prepare(count, count);
        EXPECT_EQ(scratch.growthCount(), growths);
        EXPECT_EQ(scratch.wrCount(), count);
        EXPECT_EQ(scratch.sgeCount(), count);
    }
}

}  // namespace
}  // namespace mooncake::rdma
