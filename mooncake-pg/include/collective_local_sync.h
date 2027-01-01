#ifndef MOONCAKE_PG_COLLECTIVE_LOCAL_SYNC_H
#define MOONCAKE_PG_COLLECTIVE_LOCAL_SYNC_H

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "common_types.h"
#include "control_plane/control_types.h"

namespace mooncake {

// A SyncFlag carries the sender's read counts (see
// TransferGroupMeta::halfReads) as they were when the flag was posted, one word
// per half. A word holds the count in its low 32 bits and the sender's tag (see
// syncFlagTag) in its high 32 bits. The flag word is the word of the flag's own
// half. Both Transfer Engine and the founding inbox match the run number even
// across a same-process view update; runs started before a peer is replaced
// retain that founding peer's inbox receipt via a per-run replacement mask,
// while runs started after replacement ignore the founding inbox for that slot.
//
// A reader reads each word with one aligned 8-byte load and trusts a count
// only next to the tag it expects: its run's number and the process now in the
// peer's slot. The words of one flag may land in either order, but each word
// must land whole, as an aligned 8-byte store does on the transports in use. A
// count that a reader sees late is lower, which only costs a READ. Between
// admissions a word left by an earlier run has another number, so a flag that
// lands after its reader has given up on it neither ends nor feeds a later run
// (see TransferGroupMeta::bufferHalfRuns for what is left).
struct alignas(16) SyncFlag {
    uint64_t words[2];
};
static_assert(sizeof(SyncFlag) == 16, "a flag is two 8-byte words");

// The bits of a run's number on its half that a tag holds.
static constexpr uint32_t kSyncFlagRunMask = (1u << 23) - 1;

// The tag a rank puts into the flag words of a run. Bit 0 is always set, so a
// tag is never zero. Bits 1-23 hold the run's number on its half (see
// TransferGroupMeta::bufferHalfRuns), which every rank counts alike. Bits 24-31
// hold the low 8 bits of the sender's rank epoch, which differ between
// successive processes of a slot and repeat only after 256 of them.
inline uint32_t syncFlagTag(uint64_t rank_epoch, uint32_t run) {
    return static_cast<uint32_t>(rank_epoch) << 24 |
           (run & kSyncFlagRunMask) << 1 | 1u;
}

// True when a tag was put there for the given run, by any process.
inline bool syncFlagTagIsRun(uint32_t tag, uint32_t run) {
    return (tag & 1u) != 0 &&
           ((tag >> 1) & kSyncFlagRunMask) == (run & kSyncFlagRunMask);
}

inline uint64_t syncFlagWord(uint32_t tag, uint32_t count) {
    return static_cast<uint64_t>(tag) << 32 | count;
}

inline uint32_t syncFlagWordTag(uint64_t word) {
    return static_cast<uint32_t>(word >> 32);
}

inline uint32_t syncFlagWordCount(uint64_t word) {
    return static_cast<uint32_t>(word);
}

// Packs a buffer half's 32-bit run counter with a high-bit retirement flag so
// claiming a run and observing local-sync retirement linearize on one atomic.
struct ClaimedHalfRun {
    uint32_t run = 0;
    bool local_sync_retired = false;
};

inline constexpr uint64_t kHalfRunLocalSyncRetiredBit = uint64_t{1} << 63;

inline ClaimedHalfRun claimBufferHalfRun(std::atomic<uint64_t>& half_runs) {
    const uint64_t raw = half_runs.fetch_add(1, std::memory_order_acquire);
    return ClaimedHalfRun{
        .run = static_cast<uint32_t>(raw),
        .local_sync_retired = (raw & kHalfRunLocalSyncRetiredBit) != 0,
    };
}

inline uint32_t resetBufferHalfRun(std::atomic<uint64_t>& half_runs,
                                   bool retire_local_sync) {
    const uint64_t next =
        retire_local_sync ? kHalfRunLocalSyncRetiredBit : uint64_t{0};
    return static_cast<uint32_t>(
        half_runs.exchange(next, std::memory_order_release));
}

// A missing reciprocal flag can signal failure even when neither write used
// Transfer Engine. A local store alone cannot establish link recovery.
inline LinkEvent::EventType reportLink(bool failed, bool used_te) {
    if (failed) return LinkEvent::EventType::Failure;
    return used_te ? LinkEvent::EventType::Success : LinkEvent::EventType::None;
}

struct alignas(64) LocalFlagSlot {
    SyncFlag flag{};
};

struct LocalFlagInbox {
    uint64_t magic;
    uint32_t version;
    uint32_t reserved;
    uint64_t instance_id;
    // [buffer half][run parity][sender's in-group rank]
    LocalFlagSlot flags[2][2][kMaxNumRanks];
};

// One inbox per communicator. The control plane pins each founding route
// once. Revocation stops new selections but never unmaps a selected route.
class CollectiveLocalSync {
   public:
    CollectiveLocalSync();
    ~CollectiveLocalSync();

    CollectiveLocalSync(const CollectiveLocalSync&) = delete;
    CollectiveLocalSync& operator=(const CollectiveLocalSync&) = delete;

    void initialize(InGroupRank self);
    std::optional<CollectiveLocalSyncEndpoint> localEndpoint() const {
        return endpoint_;
    }

    // Called by the Agent before publishing the view's membership.
    void updatePeers(const GroupView& view,
                     const std::vector<uint64_t>& rank_epochs);
    bool bindPeer(InGroupRank peer, uint64_t endpoint_epoch,
                  uint64_t rank_epoch,
                  const CollectiveLocalSyncEndpoint& endpoint);
    void invalidatePeer(InGroupRank peer) {
        peers_[peer].active.store(false, std::memory_order_release);
    }
    void retireAll() { retired_.store(true, std::memory_order_release); }
    bool isRetired() const { return retired_.load(std::memory_order_acquire); }
    bool hasLocalInbox() const { return inbox_ && !isRetired(); }

    // The Agent checks both epochs on each view before publishing membership.
    // The worker only needs the resulting eligibility bit.
    bool canPublish(InGroupRank peer) const {
        return !isRetired() &&
               peers_[peer].active.load(std::memory_order_acquire);
    }
    bool canPublish(InGroupRank peer, uint64_t endpoint_epoch,
                    uint64_t rank_epoch) const {
        return canPublish(peer) &&
               peers_[peer].endpoint_epoch == endpoint_epoch &&
               peers_[peer].rank_epoch == rank_epoch;
    }

    // A CPU flag could overtake a relaxed-order RDMA write. Keep the flag
    // on the transport that sent the data unless it acknowledges visibility.
    bool canPublishFlag(InGroupRank peer, uint64_t te_data_sent,
                        bool allows_te_data) const {
        const auto bit = uint64_t{1} << peer;
        return (!(te_data_sent & bit) || allows_te_data) && canPublish(peer);
    }

    // A route selected by canPublish() survives concurrent invalidation,
    // including during a residual Transfer Engine submission.
    void publishFlag(InGroupRank peer, int half, int flag_set,
                     const SyncFlag& source) {
        auto& dest = peers_[peer].inbox->flags[half][flag_set][self_].flag;
        std::atomic_ref<uint64_t>(dest.words[1 - half])
            .store(source.words[1 - half], std::memory_order_relaxed);
        std::atomic_ref<uint64_t>(dest.words[half])
            .store(source.words[half], std::memory_order_release);
    }

    // Runs that started with a local inbox may finish reading it even
    // after an admission retired it for new runs.
    uint64_t loadFlagWord(int half, int flag_set, InGroupRank sender,
                          int word) const {
        auto& flag = inbox_->flags[half][flag_set][sender].flag;
        return std::atomic_ref<uint64_t>(flag.words[word])
            .load(std::memory_order_acquire);
    }
    // Receiving is independent of whether we could import the reverse route.
    // Read a founding peer's flag for a run whose replacement mask was
    // snapshotted before that peer was replaced.
    uint64_t loadPendingRunFlag(int half, int flag_set, InGroupRank sender,
                                uint32_t run) const {
        const auto word = loadFlagWord(half, flag_set, sender, half);
        return syncFlagTagIsRun(syncFlagWordTag(word), run) ? word : 0;
    }
    // Ignore the founding inbox once a different communicator replaces
    // `sender`.
    uint64_t loadRunFlag(int half, int flag_set, InGroupRank sender,
                         uint32_t run) const {
        if (peerReplaced(sender)) return 0;
        return loadPendingRunFlag(half, flag_set, sender, run);
    }
    uint64_t replacedPeersMask() const {
        return replaced_mask_.load(std::memory_order_acquire);
    }
    bool peerReplaced(InGroupRank sender) const {
        return (replacedPeersMask() & (uint64_t{1} << sender)) != 0;
    }
    void clearFlagWord(int half, int flag_set, InGroupRank sender) {
        auto& flag = inbox_->flags[half][flag_set][sender].flag;
        std::atomic_ref<uint64_t>(flag.words[half])
            .store(0, std::memory_order_relaxed);
    }

    struct Counters {
        std::atomic<uint64_t> local_flags_sent{0};
        std::atomic<uint64_t> te_flags_sent{0};
        std::atomic<uint64_t> local_flags_received{0};
        std::atomic<uint64_t> te_flags_received{0};
    };
    const Counters& counters() const { return counters_; }
    void recordSent(uint64_t local, uint64_t te);
    void recordReceived(uint64_t local, uint64_t te);

   private:
    struct Mapping;
    struct Peer {
        std::unique_ptr<Mapping> imported;
        LocalFlagInbox* inbox = nullptr;
        uint64_t endpoint_epoch = 0;
        uint64_t rank_epoch = 0;
        // Founding communicator identity (Agent thread only).
        bool founding_seen = false;
        uint64_t founding_instance_id = 0;
        uint64_t founding_recv_sync = 0;
        // Publishes the immutable fields above to the worker.
        std::atomic<bool> active{false};
    };

    static_assert(kMaxNumRanks <= 64);
    InGroupRank self_ = kInvalidInGroupRank;
    std::optional<CollectiveLocalSyncEndpoint> endpoint_;
    std::unique_ptr<Mapping> owner_;
    LocalFlagInbox* inbox_ = nullptr;
    std::array<Peer, kMaxNumRanks> peers_;
    bool bound_ = false;  // Agent thread only.
    std::atomic<bool> retired_{false};
    // Bit j is set once a different communicator publishes in slot j.
    std::atomic<uint64_t> replaced_mask_{0};
    Counters counters_;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_COLLECTIVE_LOCAL_SYNC_H
