#include <gtest/gtest.h>

#include <barrier>
#include <chrono>
#include <future>
#include <vector>

#include "master_service_test_fixture.h"
#include "object_runtime_state.h"
#include "rpc_service.h"

namespace mooncake::test {
namespace {

PiecePutStartItem MakePieceItem(std::string key, uint64_t offset,
                                uint64_t length = 4096,
                                uint64_t total_size = 12288,
                                std::string write_id = "run-42-attempt-1") {
    return {std::move(key), length, {offset, total_size, std::move(write_id)}};
}

template <typename T>
void ExpectErr(const tl::expected<T, ErrorCode>& res, ErrorCode expected) {
    ASSERT_FALSE(res);
    EXPECT_EQ(res.error(), expected);
}

const AllocatedBuffer::Descriptor& BufOf(const Replica::Descriptor& rep) {
    return rep.get_memory_descriptor().buffer_descriptor;
}

class PiecePutMasterTest : public MasterServiceTest {
   protected:
    tl::expected<PiecePutStartResponse, ErrorCode> StartOne(
        MasterService& svc, const UUID& cid, const PiecePutStartItem& item,
        const ReplicateConfig& cfg = {}) {
        return svc.BatchPiecePutStart(cid, TenantId::Default(), {item}, cfg)
            .front();
    }

    tl::expected<void, ErrorCode> FinishOne(MasterService& svc, const UUID& cid,
                                            const PiecePutFinishRequest& req) {
        return svc.BatchPiecePutFinish(cid, TenantId::Default(), {req}).front();
    }

    auto ReadObj(MasterService& svc, const std::string& key) {
        return MasterServiceTestPeer::ReadObject(
            svc,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
    }

    template <typename Fn>
    void MutatePieceWrite(MasterService& svc, const std::string& key, Fn&& fn) {
        auto hold = MasterServiceTestPeer::WriteObject(
            svc,
            MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
        ASSERT_TRUE(hold.has_value());
        ASSERT_NE(hold->state().piece_write(), nullptr);
        fn(hold->metadata(), *hold->state().piece_write());
    }

    void BackdatePieceWrite(MasterService& svc, const std::string& key,
                            std::chrono::seconds delta) {
        MutatePieceWrite(svc, key,
                         [delta](ObjectMetadata& meta, PieceWriteState& pw) {
                             meta.put_start_time -= delta;
                             pw.last_progress -= delta;
                             for (auto& span : pw.spans) {
                                 span.start_time -= delta;
                             }
                         });
    }

    void ExpectProbe(MasterService& svc, const std::string& key, bool expect) {
        auto res = svc.BatchProbeKey({ProbeLeaseMode::None, 1}, {key},
                                     TenantId::Default());
        ASSERT_EQ(res.size(), 1u);
        ASSERT_TRUE(res[0]);
        EXPECT_EQ(*res[0], expect);
    }
};

TEST_F(PiecePutMasterTest,
       OutOfOrderPiecesStayHiddenUntilFullCoverageAndReturnSlicedDescriptors) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    const UUID other = generate_uuid();

    auto mid = StartOne(service, target.client_id, MakePieceItem("kv", 4096));
    auto last = StartOne(service, other, MakePieceItem("kv", 8192));
    auto first = StartOne(service, target.client_id, MakePieceItem("kv", 0));
    ASSERT_TRUE(mid && last && first);
    ASSERT_TRUE(first->replicas.size() == 1u && mid->replicas.size() == 1u &&
                last->replicas.size() == 1u);

    EXPECT_EQ(first->replicas[0].id, mid->replicas[0].id);
    EXPECT_EQ(first->replicas[0].id, last->replicas[0].id);
    const auto& fbuf = BufOf(first->replicas[0]);
    EXPECT_EQ(fbuf.size_, 4096u);
    EXPECT_EQ(BufOf(mid->replicas[0]).size_, 4096u);
    EXPECT_EQ(BufOf(last->replicas[0]).size_, 4096u);
    EXPECT_EQ(BufOf(mid->replicas[0]).buffer_address_,
              fbuf.buffer_address_ + 4096u);
    EXPECT_EQ(BufOf(last->replicas[0]).buffer_address_,
              fbuf.buffer_address_ + 8192u);

    ExpectKeyHiddenFromReadApis(service, "kv");
    ExpectProbe(service, "kv", false);
    if (auto hold = ReadObj(service, "kv"); true) {
        ASSERT_TRUE(hold);
        EXPECT_TRUE(hold->state().piece_write() && hold->state().is_processing);
    }

    ASSERT_TRUE(FinishOne(service, other, {last->token, true}));
    ExpectKeyHiddenFromReadApis(service, "kv");
    ASSERT_TRUE(FinishOne(service, target.client_id, {first->token, true}));
    ExpectKeyHiddenFromReadApis(service, "kv");
    ASSERT_TRUE(FinishOne(service, target.client_id, {mid->token, true}));

    if (auto hold = ReadObj(service, "kv"); true) {
        ASSERT_TRUE(hold);
        EXPECT_FALSE(hold->state().piece_write() ||
                     hold->state().HasWorkInFlight());
        EXPECT_FALSE(hold->state().HasTaskFields());
    }
    auto got = service.GetReplicaList("kv", TenantId::Default());
    ASSERT_TRUE(got && got->replicas.size() == 1u);
    EXPECT_EQ(BufOf(got->replicas[0]).buffer_address_, fbuf.buffer_address_);
    EXPECT_EQ(BufOf(got->replicas[0]).size_, 12288u);
    ExpectProbe(service, "kv", true);
}

TEST_F(PiecePutMasterTest, ConflictsSpecMismatchesAndWrongClientAreRejected) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    const UUID other = generate_uuid();

    auto first = StartOne(service, target.client_id, MakePieceItem("kv", 0));
    ASSERT_TRUE(first);

    // Overlapping span in the same round returns INVALID_WRITE; a competing
    // active round with a different write_id returns
    // UNAVAILABLE_IN_CURRENT_STATUS (retryable).
    ExpectErr(StartOne(service, other, MakePieceItem("kv", 2048)),
              ErrorCode::INVALID_WRITE);
    ExpectErr(StartOne(service, other,
                       MakePieceItem("kv", 4096, 4096, 12288, "run-99")),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Competing in-flight ordinary PutStart also returns
    // UNAVAILABLE_IN_CURRENT_STATUS (distinct from published
    // OBJECT_ALREADY_EXISTS).
    ASSERT_TRUE(service.PutStart(target.client_id, "kv-inflight",
                                 TenantId::Default(), 4096, {}));
    ExpectErr(StartOne(service, other,
                       MakePieceItem("kv-inflight", 0, 4096, 4096, "run-1")),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Already-published COMPLETE object returns OBJECT_ALREADY_EXISTS.
    ASSERT_TRUE(service.PutEnd(target.client_id, "kv-inflight",
                               TenantId::Default(), ReplicaType::MEMORY));
    ExpectErr(StartOne(service, other,
                       MakePieceItem("kv-inflight", 0, 4096, 4096, "run-1")),
              ErrorCode::OBJECT_ALREADY_EXISTS);

    ReplicateConfig two_rep;
    two_rep.replica_num = 2;
    ExpectErr(StartOne(service, other, MakePieceItem("kv", 4096), two_rep),
              ErrorCode::INVALID_PARAMS);
    ExpectErr(StartOne(service, other, MakePieceItem("kv", 4096, 4096, 16384)),
              ErrorCode::INVALID_PARAMS);

    ExpectErr(FinishOne(service, other, {first->token, true}),
              ErrorCode::ILLEGAL_CLIENT);
    ExpectErr(service.PutEnd(target.client_id, "kv", TenantId::Default(),
                             ReplicaType::MEMORY),
              ErrorCode::INVALID_WRITE);
    ExpectErr(service.PutRevoke(target.client_id, "kv", TenantId::Default(),
                                ReplicaType::MEMORY),
              ErrorCode::INVALID_WRITE);

    // Exceeding kMaxSpans returns INVALID_PARAMS (not NO_AVAILABLE_HANDLE).
    constexpr size_t kMaxSpans = PieceWriteState::kMaxSpans;
    constexpr uint64_t kPiece = 1024, kTotal = (kMaxSpans + 1) * kPiece;
    for (size_t i = 0; i < kMaxSpans; ++i) {
        ASSERT_TRUE(StartOne(service, target.client_id,
                             MakePieceItem("kv-s", i * kPiece, kPiece, kTotal)))
            << "span=" << i;
    }
    ExpectErr(
        StartOne(service, target.client_id,
                 MakePieceItem("kv-s", kMaxSpans * kPiece, kPiece, kTotal)),
        ErrorCode::INVALID_PARAMS);
}

TEST_F(PiecePutMasterTest,
       DuplicateSpanAndPostPublishRejectionAcrossProducers) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    const UUID p0_id = target.client_id, p1_id = generate_uuid();

    auto p0 = StartOne(service, p0_id, MakePieceItem("kv", 0, 4096, 8192));
    ASSERT_TRUE(p0 && p0->replicas.size() == 1u);

    ExpectErr(StartOne(service, p0_id, MakePieceItem("kv", 0, 4096, 8192)),
              ErrorCode::INVALID_WRITE);
    ExpectErr(StartOne(service, p1_id, MakePieceItem("kv", 0, 4096, 8192)),
              ErrorCode::INVALID_WRITE);
    ExpectErr(StartOne(service, p0_id, MakePieceItem("kv", 0, 2048, 8192)),
              ErrorCode::INVALID_WRITE);

    auto p1 = StartOne(service, p1_id, MakePieceItem("kv", 4096, 4096, 8192));
    ASSERT_TRUE(p1);
    ExpectErr(StartOne(service, p1_id, MakePieceItem("kv", 4096, 4096, 8192)),
              ErrorCode::INVALID_WRITE);

    ASSERT_TRUE(FinishOne(service, p0_id, {p0->token, true}));
    ExpectErr(FinishOne(service, p0_id, {p0->token, true}),
              ErrorCode::INVALID_WRITE);
    ASSERT_TRUE(FinishOne(service, p1_id, {p1->token, true}));
    ExpectErr(FinishOne(service, p1_id, {p1->token, true}),
              ErrorCode::INVALID_WRITE);
    ExpectErr(FinishOne(service, p1_id, {p1->token, false}),
              ErrorCode::INVALID_WRITE);
    // Once published, any new PiecePutStart returns OBJECT_ALREADY_EXISTS.
    ExpectErr(StartOne(service, p0_id, MakePieceItem("kv", 0, 4096, 8192)),
              ErrorCode::OBJECT_ALREADY_EXISTS);
}

TEST_F(PiecePutMasterTest,
       SingleSpanRollbackPreservesPeersAndEmptyRoundDiscards) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    const UUID other = generate_uuid();
    const UUID replacement = generate_uuid();

    // Confirmed span rejects late failure without aborting; peer can still
    // publish.
    auto a = StartOne(service, target.client_id,
                      MakePieceItem("kv1", 0, 4096, 8192));
    auto b = StartOne(service, other, MakePieceItem("kv1", 4096, 4096, 8192));
    ASSERT_TRUE(a && b);
    ASSERT_TRUE(FinishOne(service, target.client_id, {a->token, true}));
    ExpectErr(FinishOne(service, target.client_id, {a->token, false}),
              ErrorCode::INVALID_WRITE);
    ASSERT_TRUE(FinishOne(service, other, {b->token, true}));
    EXPECT_TRUE(service.GetReplicaList("kv1", TenantId::Default()).has_value());

    // Rolling back one uncompleted span removes only that span: A's committed
    // span survives, the key stays hidden, and another producer (or B retrying)
    // can fill the rolled-back range and publish the object.
    auto c = StartOne(service, target.client_id,
                      MakePieceItem("kv2", 0, 4096, 8192));
    auto d = StartOne(service, other, MakePieceItem("kv2", 4096, 4096, 8192));
    ASSERT_TRUE(c && d);
    ASSERT_TRUE(FinishOne(service, target.client_id, {c->token, true}));
    ASSERT_TRUE(FinishOne(service, other, {d->token, false}));
    ExpectProbe(service, "kv2", false);
    ExpectErr(FinishOne(service, other, {d->token, true}),
              ErrorCode::INVALID_PARAMS);

    auto d_refill =
        StartOne(service, replacement, MakePieceItem("kv2", 4096, 4096, 8192));
    ASSERT_TRUE(d_refill);
    EXPECT_EQ(d_refill->replicas[0].id, c->replicas[0].id);
    ASSERT_TRUE(FinishOne(service, replacement, {d_refill->token, true}));
    EXPECT_TRUE(service.GetReplicaList("kv2", TenantId::Default()).has_value());

    // Rolling back the only remaining span discards the whole round; a fresh
    // write_id can immediately reuse the key.
    auto solo = StartOne(service, target.client_id,
                         MakePieceItem("kv3", 0, 4096, 8192));
    ASSERT_TRUE(solo);
    ASSERT_TRUE(FinishOne(service, target.client_id, {solo->token, false}));
    EXPECT_FALSE(ReadObj(service, "kv3").has_value());

    auto fresh = StartOne(service, target.client_id,
                          MakePieceItem("kv3", 0, 8192, 8192, "attempt-2"));
    ASSERT_TRUE(fresh &&
                FinishOne(service, target.client_id, {fresh->token, true}));
    EXPECT_TRUE(service.GetReplicaList("kv3", TenantId::Default()).has_value());
}

TEST_F(PiecePutMasterTest,
       UpsertPreemptionAndInPlaceUpsertRejectOldPieceTokens) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    auto upsert_full = [&](const std::string& key) {
        ASSERT_TRUE(service.UpsertStart(target.client_id, key,
                                        TenantId::Default(), 8192, {}));
        ASSERT_TRUE(service.UpsertEnd(
            target.client_id, key, TenantId::Default(), ReplicaType::MEMORY));
    };

    auto p1 = StartOne(service, target.client_id,
                       MakePieceItem("kv1", 0, 4096, 8192));
    ASSERT_TRUE(p1);
    ASSERT_NO_FATAL_FAILURE(upsert_full("kv1"));
    ExpectErr(FinishOne(service, target.client_id, {p1->token, true}),
              ErrorCode::INVALID_VERSION);

    auto p2 = StartOne(service, target.client_id,
                       MakePieceItem("kv2", 0, 8192, 8192));
    ASSERT_TRUE(p2 && FinishOne(service, target.client_id, {p2->token, true}));
    ASSERT_NO_FATAL_FAILURE(upsert_full("kv2"));
    ExpectErr(FinishOne(service, target.client_id, {p2->token, true}),
              ErrorCode::INVALID_WRITE);

    // Preempting an active PiecePut with UpsertStart fences the aborted
    // write_id both while the preempting upsert is in flight and after it is
    // revoked, so late finishes report INVALID_VERSION and late peers cannot
    // silently open a fresh incomplete round.
    auto p3 = StartOne(service, target.client_id,
                       MakePieceItem("kv3", 0, 4096, 8192, "preempt-w1"));
    ASSERT_TRUE(p3);
    ASSERT_TRUE(service.UpsertStart(target.client_id, "kv3",
                                    TenantId::Default(), 8192, {}));
    ExpectErr(FinishOne(service, target.client_id, {p3->token, true}),
              ErrorCode::INVALID_VERSION);
    ASSERT_TRUE(service.PutRevoke(target.client_id, "kv3", TenantId::Default(),
                                  ReplicaType::MEMORY));
    ExpectErr(StartOne(service, generate_uuid(),
                       MakePieceItem("kv3", 4096, 4096, 8192, "preempt-w1")),
              ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv3").has_value());

    auto fresh = StartOne(service, target.client_id,
                          MakePieceItem("kv3", 0, 8192, 8192, "preempt-w2"));
    ASSERT_TRUE(fresh &&
                FinishOne(service, target.client_id, {fresh->token, true}));
}

TEST_F(PiecePutMasterTest, TargetUnmountAbortsOnFinishAndJoinWithoutRestart) {
    MasterService service;
    ASSERT_EQ(ErrorCode::OK, service.Start());
    const auto seg0 = PrepareSimpleSegment(service, "seg0", 0x300000000ULL);
    const auto seg1 = PrepareSimpleSegment(service, "seg1", 0x400000000ULL);
    const UUID joiner = generate_uuid();

    ReplicateConfig cfg;
    cfg.replica_num = 2;
    auto p_fin = StartOne(service, seg0.client_id,
                          MakePieceItem("kv-fin", 0, 4096, 8192, "r-fin"), cfg);
    auto p_join =
        StartOne(service, seg0.client_id,
                 MakePieceItem("kv-join", 0, 4096, 8192, "r-join"), cfg);
    auto p_orphan =
        StartOne(service, seg0.client_id,
                 MakePieceItem("kv-orphan", 0, 4096, 8192, "r-orphan"), cfg);
    ASSERT_TRUE(p_fin && p_join && p_orphan);
    ASSERT_EQ(p_fin->replicas.size(), 2u);
    ASSERT_EQ(p_join->replicas.size(), 2u);
    ASSERT_EQ(p_orphan->replicas.size(), 2u);

    ASSERT_TRUE(service.UnmountSegment(seg1.segment_id, seg1.client_id));

    // ClearStaleHandles proactively aborts and fences invalidated
    // multi-replica PiecePut rounds even when no peer touches the key again.
    WaitUntil([&] { return !ReadObj(service, "kv-orphan").has_value(); },
              std::chrono::seconds(5), std::chrono::milliseconds(50));
    ASSERT_FALSE(ReadObj(service, "kv-orphan").has_value());
    ExpectErr(
        StartOne(service, joiner,
                 MakePieceItem("kv-orphan", 4096, 4096, 8192, "r-orphan")),
        ErrorCode::INVALID_VERSION);

    ExpectErr(FinishOne(service, seg0.client_id, {p_fin->token, true}),
              ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv-fin").has_value());

    // Joining producers get INVALID_VERSION without restarting the round,
    // even across multiple late peers after the object has been erased.
    ExpectErr(
        StartOne(service, joiner,
                 MakePieceItem("kv-join", 4096, 4096, 8192, "r-join"), cfg),
        ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv-join").has_value());
    ExpectErr(StartOne(service, generate_uuid(),
                       MakePieceItem("kv-join", 4096, 4096, 8192, "r-join")),
              ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv-join").has_value());
    ExpectErr(FinishOne(service, seg0.client_id, {p_join->token, true}),
              ErrorCode::INVALID_VERSION);

    // Default replica_num=1 unmount: ClearStaleHandles aborts and fences the
    // write_id so a joining peer on a surviving segment gets INVALID_VERSION
    // rather than silently opening a fresh incomplete round.
    const auto seg2 = PrepareSimpleSegment(service, "seg2", 0x500000000ULL);
    ReplicateConfig pin_seg0;
    pin_seg0.preferred_segment = "seg0";
    auto solo_committed =
        StartOne(service, seg0.client_id,
                 MakePieceItem("kv-r1-c", 0, 4096, 8192, "r1-lost"), pin_seg0);
    auto solo_inflight =
        StartOne(service, seg0.client_id,
                 MakePieceItem("kv-r1-f", 0, 4096, 8192, "r1-fly"), pin_seg0);
    ASSERT_TRUE(solo_committed && solo_inflight);
    ASSERT_TRUE(
        FinishOne(service, seg0.client_id, {solo_committed->token, true}));

    ASSERT_TRUE(service.UnmountSegment(seg0.segment_id, seg0.client_id));

    ExpectErr(StartOne(service, joiner,
                       MakePieceItem("kv-r1-c", 4096, 4096, 8192, "r1-lost")),
              ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv-r1-c").has_value());
    ExpectErr(FinishOne(service, seg0.client_id, {solo_inflight->token, true}),
              ErrorCode::INVALID_VERSION);
    // A fresh write_id can immediately use the surviving segment seg2.
    auto fresh = StartOne(service, seg2.client_id,
                          MakePieceItem("kv-r1-c", 0, 8192, 8192, "r1-fresh"));
    ASSERT_TRUE(fresh &&
                FinishOne(service, seg2.client_id, {fresh->token, true}));
    EXPECT_TRUE(
        service.GetReplicaList("kv-r1-c", TenantId::Default()).has_value());
}

TEST_F(PiecePutMasterTest, MissingProducerExpiresViaInFlightSweep) {
    MasterServiceConfig cfg;
    cfg.put_start_discard_timeout_sec = 1;
    cfg.put_start_release_timeout_sec = 2;
    MasterService service(cfg);
    ASSERT_EQ(ErrorCode::OK, service.Start());
    const auto target = PrepareSimpleSegment(service);

    ASSERT_TRUE(StartOne(service, target.client_id,
                         MakePieceItem("kv-expire", 0, 4096, 8192, "exp-1")));
    WaitUntil([&] { return !ReadObj(service, "kv-expire").has_value(); },
              std::chrono::seconds(6), std::chrono::milliseconds(100));
    ASSERT_FALSE(ReadObj(service, "kv-expire").has_value());

    // Late peer with the expired write_id is rejected instead of opening a
    // partial round, while a fresh write_id succeeds.
    ExpectErr(StartOne(service, target.client_id,
                       MakePieceItem("kv-expire", 4096, 4096, 8192, "exp-1")),
              ErrorCode::LEASE_EXPIRED);
    EXPECT_FALSE(ReadObj(service, "kv-expire").has_value());

    auto retry = StartOne(service, target.client_id,
                          MakePieceItem("kv-expire", 0, 8192, 8192, "fresh"));
    ASSERT_TRUE(retry &&
                FinishOne(service, target.client_id, {retry->token, true}));
}

TEST_F(PiecePutMasterTest,
       ExpiredRoundRejectsSameWriteIdAndStaleTokensWhileAllowingReclaim) {
    MasterServiceConfig cfg;
    cfg.put_start_discard_timeout_sec = 1;
    cfg.put_start_release_timeout_sec = 30;
    MasterService service(cfg);
    const auto target = PrepareSimpleSegment(service);

    ASSERT_TRUE(StartOne(service, target.client_id,
                         MakePieceItem("kv-same", 0, 4096, 8192, "run-1")));
    ASSERT_NO_FATAL_FAILURE(
        BackdatePieceWrite(service, "kv-same", std::chrono::seconds(2)));
    ExpectErr(StartOne(service, target.client_id,
                       MakePieceItem("kv-same", 4096, 4096, 8192, "run-1")),
              ErrorCode::LEASE_EXPIRED);

    auto own = StartOne(service, target.client_id,
                        MakePieceItem("kv-own", 0, 4096, 8192, "run-1"));
    ASSERT_TRUE(own);
    ASSERT_NO_FATAL_FAILURE(
        BackdatePieceWrite(service, "kv-own", std::chrono::seconds(2)));
    ExpectErr(FinishOne(service, target.client_id, {own->token, true}),
              ErrorCode::LEASE_EXPIRED);

    // Different write_id reclaims; stale round-1 token hitting expired round 2
    // returns INVALID_VERSION (not LEASE_EXPIRED).
    auto r1 = StartOne(service, target.client_id,
                       MakePieceItem("kv-reclaim", 0, 4096, 8192, "run-1"));
    ASSERT_TRUE(r1);
    ASSERT_NO_FATAL_FAILURE(
        BackdatePieceWrite(service, "kv-reclaim", std::chrono::seconds(2)));
    auto r2 = StartOne(service, target.client_id,
                       MakePieceItem("kv-reclaim", 0, 4096, 8192, "run-2"));
    ASSERT_TRUE(r2);
    ASSERT_NO_FATAL_FAILURE(
        BackdatePieceWrite(service, "kv-reclaim", std::chrono::seconds(2)));
    ExpectErr(FinishOne(service, target.client_id, {r1->token, true}),
              ErrorCode::INVALID_VERSION);

    auto r3 = StartOne(service, target.client_id,
                       MakePieceItem("kv-reclaim", 0, 8192, 8192, "run-3"));
    ASSERT_TRUE(r3 && FinishOne(service, target.client_id, {r3->token, true}));
}

TEST_F(PiecePutMasterTest,
       PerSpanTimeoutAdvancesWithProgressAndExpiresStalledSpan) {
    MasterServiceConfig cfg;
    cfg.put_start_discard_timeout_sec = 2;
    cfg.put_start_release_timeout_sec = 30;
    MasterService service(cfg);
    const auto target = PrepareSimpleSegment(service);
    const UUID p1_id = generate_uuid(), p2_id = generate_uuid();

    // 1) Progressing round outlives initial put_start_time: A commits at t=0,
    // B joins and commits at t=1s, C joins at t=2s (past original
    // put_start_time + 2s, within 2s of B's progress) -> publishes cleanly.
    auto a = StartOne(service, target.client_id,
                      MakePieceItem("kv-prog", 0, 4096, 12288, "prog-1"));
    ASSERT_TRUE(a && FinishOne(service, target.client_id, {a->token, true}));
    ASSERT_NO_FATAL_FAILURE(
        BackdatePieceWrite(service, "kv-prog", std::chrono::seconds(1)));

    auto b = StartOne(service, p1_id,
                      MakePieceItem("kv-prog", 4096, 4096, 12288, "prog-1"));
    ASSERT_TRUE(b && FinishOne(service, p1_id, {b->token, true}));
    // Shift original put_start_time past 2s while keeping B's progress at 1s.
    ASSERT_NO_FATAL_FAILURE(MutatePieceWrite(
        service, "kv-prog", [](ObjectMetadata& meta, PieceWriteState& pw) {
            meta.put_start_time -= std::chrono::seconds(2);
            pw.last_progress -= std::chrono::seconds(1);
        }));

    auto c = StartOne(service, p2_id,
                      MakePieceItem("kv-prog", 8192, 4096, 12288, "prog-1"));
    ASSERT_TRUE(c && FinishOne(service, p2_id, {c->token, true}));
    EXPECT_TRUE(
        service.GetReplicaList("kv-prog", TenantId::Default()).has_value());

    // 2) An individual uncompleted span expires on its own start_time even
    // when another producer recently committed.
    auto stalled = StartOne(service, target.client_id,
                            MakePieceItem("kv-stall", 0, 4096, 12288, "st-1"));
    ASSERT_TRUE(stalled);
    auto peer = StartOne(service, p1_id,
                         MakePieceItem("kv-stall", 4096, 4096, 12288, "st-1"));
    ASSERT_TRUE(peer && FinishOne(service, p1_id, {peer->token, true}));
    // Age only the uncompleted span A past discard_timeout; last_progress
    // remains fresh from peer B.
    ASSERT_NO_FATAL_FAILURE(MutatePieceWrite(
        service, "kv-stall", [](ObjectMetadata&, PieceWriteState& pw) {
            pw.spans[0].start_time -= std::chrono::seconds(3);
        }));
    ExpectErr(StartOne(service, p2_id,
                       MakePieceItem("kv-stall", 8192, 4096, 12288, "st-1")),
              ErrorCode::LEASE_EXPIRED);
    EXPECT_FALSE(ReadObj(service, "kv-stall").has_value());
}

TEST_F(PiecePutMasterTest,
       MalformedRequestsAndUnsupportedConfigsAreRejectedWithoutLeaks) {
    WrappedMasterServiceConfig cfg;
    cfg.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    cfg.enable_metric_reporting = false;
    WrappedMasterService wrapped(cfg);
    const UUID cid = generate_uuid();
    Segment seg;
    seg.id = generate_uuid();
    seg.name = "rpc_seg";
    seg.base = 0x600000000ULL;
    seg.size = 64 * 1024 * 1024;
    seg.te_endpoint = "127.0.0.1:18061";
    seg.protocol = "tcp";
    ASSERT_TRUE(wrapped.MountSegment(seg, cid).has_value());

    // Mismatched per-key hints rejected upfront without leaking item 0.
    ReplicateConfig bad_hints;
    bad_hints.group_ids = std::vector<std::string>{"only-one"};
    auto hint_res = wrapped.BatchPiecePutStart(
        cid, "default",
        {
            MakePieceItem("leak-check-0", 0, 4096, 4096, "w1"),
            MakePieceItem("leak-check-1", 0, 4096, 4096, "w1"),
        },
        bad_hints);
    ASSERT_EQ(hint_res.size(), 2u);
    ExpectErr(hint_res[0], ErrorCode::INVALID_PARAMS);
    ExpectErr(hint_res[1], ErrorCode::INVALID_PARAMS);
    auto retry_res = wrapped.BatchPiecePutStart(
        cid, "default", {MakePieceItem("leak-check-0", 0, 4096, 4096, "w2")},
        {});
    ASSERT_EQ(retry_res.size(), 1u);
    ASSERT_TRUE(retry_res[0].has_value());
    ASSERT_TRUE(
        wrapped
            .BatchPiecePutFinish(cid, "default", {{retry_res[0]->token, false}})
            .front()
            .has_value());

    // Unsupported configs and malformed requests are rejected cleanly on both
    // WrappedMasterService and direct MasterService calls (no DCHECK abort).
    ReplicateConfig shared_kv_rep;
    shared_kv_rep.shared_nvme_kv_replica_num = 1;
    ExpectErr(
        wrapped
            .BatchPiecePutStart(cid, "default",
                                {MakePieceItem("cfg-skv", 0, 4096, 4096, "w1")},
                                shared_kv_rep)
            .front(),
        ErrorCode::NOT_SUPPORTED);

    MasterService direct_empty;
    ExpectErr(direct_empty
                  .BatchPiecePutStart(
                      cid, TenantId::Default(),
                      {MakePieceItem("direct-skv", 0, 4096, 4096, "w1")},
                      shared_kv_rep)
                  .front(),
              ErrorCode::NOT_SUPPORTED);
    ExpectErr(direct_empty
                  .BatchPiecePutStart(
                      cid, TenantId::Default(),
                      {MakePieceItem("direct-oob", 8192, 4096, 4096, "w1")}, {})
                  .front(),
              ErrorCode::INVALID_PARAMS);
    ExpectErr(direct_empty
                  .BatchPiecePutFinish(
                      cid, TenantId::Default(),
                      {{WriteToken{"", {0, 4096, "w1"}, {1}, 0}, true}})
                  .front(),
              ErrorCode::INVALID_PARAMS);

    // Mixed valid + invalid batch isolates bad start/finish items cleanly.
    auto mixed = wrapped.BatchPiecePutStart(
        cid, "default",
        {
            MakePieceItem("mixed-good", 0, 4096, 4096, "w1"),
            MakePieceItem("mixed-bad", 2048, 4096, 4096, "w1"),
        },
        {});
    ASSERT_EQ(mixed.size(), 2u);
    ASSERT_TRUE(mixed[0].has_value());
    ExpectErr(mixed[1], ErrorCode::INVALID_PARAMS);

    auto fin = wrapped.BatchPiecePutFinish(
        cid, "default",
        {
            {WriteToken{"", {0, 4096, "w1"}, {1}, 0}, true},
            {mixed[0]->token, true},
        });
    ASSERT_EQ(fin.size(), 2u);
    ExpectErr(fin[0], ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(fin[1].has_value());
    EXPECT_TRUE(wrapped.ExistKey("mixed-good").value_or(false));
}

TEST_F(PiecePutMasterTest, ConcurrentProducersAssembleOneObject) {
    MasterService service;
    const auto target = PrepareSimpleSegment(service);
    constexpr size_t kProducers = 8;
    constexpr uint64_t kPieceSize = 4096, kTotalSize = kProducers * kPieceSize;

    std::barrier sync_point(kProducers);
    std::vector<std::future<ErrorCode>> futures;
    futures.reserve(kProducers);
    for (size_t rank = 0; rank < kProducers; ++rank) {
        futures.push_back(std::async(std::launch::async, [&, rank] {
            const UUID cid = rank == 0 ? target.client_id : generate_uuid();
            sync_point.arrive_and_wait();
            auto s = StartOne(service, cid,
                              MakePieceItem("concurrent-kv", rank * kPieceSize,
                                            kPieceSize, kTotalSize, "c-run"));
            if (!s) return s.error();
            auto f = FinishOne(service, cid, {s->token, true});
            return f ? ErrorCode::OK : f.error();
        }));
    }
    for (auto& f : futures) EXPECT_EQ(f.get(), ErrorCode::OK);

    auto got = service.GetReplicaList("concurrent-kv", TenantId::Default());
    ASSERT_TRUE(got && got->replicas.size() == 1u);
    EXPECT_EQ(BufOf(got->replicas[0]).size_, kTotalSize);
}

TEST_F(PiecePutMasterTest, ColdHaViewEpochOplogRejectionAndOffboarding) {
    MasterServiceConfig cfg;
    cfg.enable_ha = true;
    cfg.enable_oplog = false;
    cfg.view_version = 3;
    MasterService service(cfg);
    const auto seg =
        PrepareSimpleSegment(service, "ha_seg_offboard", 0x500000000ULL);
    const UUID producer2 = generate_uuid();

    auto p0 = StartOne(service, seg.client_id,
                       MakePieceItem("kv-ha", 0, 4096, 8192, "cold-1"));
    auto p1 = StartOne(service, producer2,
                       MakePieceItem("kv-ha", 4096, 4096, 8192, "cold-1"));
    ASSERT_TRUE(p0 && p1);
    EXPECT_EQ(p0->token.view_version, 3);
    WriteToken stale = p0->token;
    stale.view_version = 2;
    ExpectErr(FinishOne(service, seg.client_id, {stale, true}),
              ErrorCode::INVALID_VERSION);
    ASSERT_TRUE(FinishOne(service, seg.client_id, {p0->token, true}));
    ASSERT_TRUE(FinishOne(service, producer2, {p1->token, true}));
    auto ha_exists = service.ExistKey("kv-ha", TenantId::Default());
    ASSERT_TRUE(ha_exists && *ha_exists);

    // Client offboarding aborts affiliated active piece writes and fences
    // the write_id so late peers on surviving segments cannot silently restart.
    const auto surviving_seg =
        PrepareSimpleSegment(service, "ha_seg_surviving", 0x600000000ULL);
    ReplicateConfig seg_cfg;
    seg_cfg.preferred_segment = "ha_seg_offboard";
    auto off_p0 =
        StartOne(service, seg.client_id,
                 MakePieceItem("kv-offboard", 0, 4096, 8192, "off-1"), seg_cfg);
    ASSERT_TRUE(off_p0);
    ASSERT_TRUE(FinishOne(service, seg.client_id, {off_p0->token, true}));
    const auto liveness = FindClientLivenessForTest(service, seg.client_id);
    ASSERT_TRUE(liveness);
    StopClientSessionsForTest(service);
    const auto now = ClientLivenessRecord::Clock::now();
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_OFFLINE);
    ClientOffboardingJob job;
    job.client_id = seg.client_id;
    job.retired_session = liveness;
    ASSERT_TRUE(ProcessClientOffboardingForTest(service, job));
    EXPECT_TRUE(job.metadata_cleanup_accepted && job.prepared_segments.empty());
    EXPECT_FALSE(ReadObj(service, "kv-offboard").has_value());
    EXPECT_FALSE(service.QuerySegmentStatusById(seg.segment_id).has_value());

    ExpectErr(StartOne(service, producer2,
                       MakePieceItem("kv-offboard", 4096, 4096, 8192, "off-1")),
              ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(ReadObj(service, "kv-offboard").has_value());
    auto off_retry =
        StartOne(service, surviving_seg.client_id,
                 MakePieceItem("kv-offboard", 0, 8192, 8192, "off-2"));
    ASSERT_TRUE(off_retry && FinishOne(service, surviving_seg.client_id,
                                       {off_retry->token, true}));
    EXPECT_TRUE(
        service.GetReplicaList("kv-offboard", TenantId::Default()).has_value());

    MasterServiceConfig oplog_cfg;
    oplog_cfg.enable_ha = true;
    oplog_cfg.enable_oplog = true;
    MasterService oplog_service(oplog_cfg);
    ExpectErr(StartOne(oplog_service, seg.client_id,
                       MakePieceItem("kv-oplog", 0, 4096, 8192, "oplog-1")),
              ErrorCode::NOT_SUPPORTED);
}

TEST_F(PiecePutMasterTest, StrictPlacementCannotStartOrJoinPieceWrite) {
    MasterService service;
    const auto writer = PrepareSimpleSegment(service, "home").client_id;
    const auto joiner = generate_uuid();
    const auto first = MakePieceItem("kv", 0, 4096, 8192);
    const auto second = MakePieceItem("kv", 4096, 4096, 8192);
    ReplicateConfig strict;
    strict.allowed_memory_segments = std::vector<std::string>{"home"};
    ExpectErr(StartOne(service, writer, MakePieceItem("strict", 0), strict),
              ErrorCode::NOT_SUPPORTED);
    EXPECT_FALSE(ReadObj(service, "strict"));

    auto opened = StartOne(service, writer, first);
    ASSERT_TRUE(opened);
    strict.allowed_memory_segments = std::vector<std::string>{"other"};
    ExpectErr(StartOne(service, joiner, second, strict),
              ErrorCode::NOT_SUPPORTED);
    auto joined = StartOne(service, joiner, second);
    ASSERT_TRUE(joined);
    ASSERT_TRUE(FinishOne(service, writer, {opened->token, true}));
    ASSERT_TRUE(FinishOne(service, joiner, {joined->token, true}));
}

TEST_F(PiecePutMasterTest, FabricDomainMismatchOnJoinReturnsInvalidParams) {
    MasterServiceConfig sc;
    sc.memory_allocator = BufferAllocatorType::OFFSET;
    MasterService service(sc);
    const UUID opener = generate_uuid(), joiner = generate_uuid();

    auto mount_mnnvl = [&](const std::string& name, const std::string& domain,
                           size_t base) {
        Segment s;
        s.id = generate_uuid();
        s.name = name;
        s.base = base;
        s.size = 64 * 1024 * 1024;
        s.te_endpoint = "10.0.0.1:18060";
        s.protocol = "mnnvl";
        s.physical_placement = PhysicalPlacement{domain, "rack1", name, 3, 0};
        ASSERT_TRUE(service.MountSegment(s, opener));
    };
    ASSERT_NO_FATAL_FAILURE(mount_mnnvl("seg-a", "fabric-a", 0x300000000ULL));
    ASSERT_NO_FATAL_FAILURE(mount_mnnvl("seg-b", "fabric-b", 0x400000000ULL));

    auto fabric_cfg = [](const std::string& domain, const std::string& seg) {
        ReplicateConfig c;
        c.fabric_domain = domain;
        c.requester_self_id = "rack1." + seg + "#g3";
        c.preferred_segments = {seg};
        return c;
    };
    const auto cfg_a = fabric_cfg("fabric-a", "seg-a");
    auto p0 = StartOne(service, opener,
                       MakePieceItem("kv-f", 0, 4096, 8192, "f-run"), cfg_a);
    ASSERT_TRUE(p0);
    ExpectErr(StartOne(service, joiner,
                       MakePieceItem("kv-f", 4096, 4096, 8192, "f-run"),
                       fabric_cfg("fabric-b", "seg-b")),
              ErrorCode::INVALID_PARAMS);
    ExpectErr(StartOne(service, joiner,
                       MakePieceItem("kv-f", 4096, 4096, 8192, "f-run")),
              ErrorCode::INVALID_PARAMS);

    auto p1 = StartOne(service, joiner,
                       MakePieceItem("kv-f", 4096, 4096, 8192, "f-run"), cfg_a);
    ASSERT_TRUE(p1 && FinishOne(service, opener, {p0->token, true}) &&
                FinishOne(service, joiner, {p1->token, true}));
}

TEST_F(PiecePutMasterTest, MultiReplicaShortAllocationArmsMemoryEviction) {
    MasterServiceConfig sc;
    sc.memory_allocator = BufferAllocatorType::OFFSET;
    sc.eviction_ratio = 0;
    sc.eviction_high_watermark_ratio = 1;
    MasterService service(sc);
    constexpr size_t kSegSize = 64 * 1024 * 1024;
    const auto full =
        PrepareSimpleSegment(service, "full_seg", 0x300000000ULL, kSegSize);
    PrepareSimpleSegment(service, "avail_seg", 0x400000000ULL, kSegSize);

    ReplicateConfig fill;
    fill.preferred_segment = "full_seg";
    ASSERT_TRUE(service.PutStart(full.client_id, "fill", TenantId::Default(),
                                 kSegSize, fill));
    ASSERT_TRUE(service.PutEnd(full.client_id, "fill", TenantId::Default(),
                               ReplicaType::MEMORY));
    ASSERT_FALSE(MasterServiceTestPeer::NeedMemEviction(service));

    ReplicateConfig two_replicas;
    two_replicas.replica_num = 2;
    ExpectErr(StartOne(service, full.client_id,
                       MakePieceItem("kv-2rep", 0, 4096, 8192, "evict-1"),
                       two_replicas),
              ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(MasterServiceTestPeer::NeedMemEviction(service));
}

}  // namespace
}  // namespace mooncake::test
