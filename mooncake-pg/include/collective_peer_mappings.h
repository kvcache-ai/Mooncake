#ifndef MOONCAKE_PG_COLLECTIVE_PEER_MAPPINGS_H
#define MOONCAKE_PG_COLLECTIVE_PEER_MAPPINGS_H

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

#include "common_types.h"
#include "control_plane/control_types.h"

namespace mooncake {

namespace device {
class P2pMapping;
}  // namespace device

// Device pointers through which the issuing GPU stores collective chunks
// directly into receive buffers, resolved once per collective.
struct CollectivePeerTable {
    // Number of retirements when this table was resolved.
    uint64_t version = 0;
    // Device-visible replacedAt array of CollectivePeerMappings; null when
    // peer copies are disabled.
    const uint64_t* replacedAt = nullptr;
    // recvBuffers[j][b] is in-group rank j's receive buffer b as seen by this
    // GPU, or null when chunks for rank j go through Transfer Engine. The
    // local rank's entry holds its own receive buffers.
    void* recvBuffers[kMaxNumRanks][2] = {};
};

// Mappings of the collective receive buffers of same-host peers whose GPUs this
// one can access, by default only those connected to it by NVLink, exported
// and imported through Transfer Engine's device P2P API.
//
// A communicator exports both receive buffers in its endpoint. Applying a
// GroupView records the peers' exports and retires the mapping of a peer whose
// endpoint no longer carries the mapped buffers, without any CUDA call: a view
// can be applied while the host worker waits on it (syncAfterFailure). Opening
// a mapping is left to the thread that issues collectives, so the host worker
// never calls CUDA for a peer copy.
//
// Retiring rank j's mapping sets replacedAt[j] to a new version. A copy to
// rank j resolved from an older table that starts afterwards skips rank j, and
// the host worker resends that piece through Transfer Engine. A copy that
// passed the check before may still store through the old mapping; the worker
// checks the version again after the copy and resends that piece too. A peer
// that only stops and resumes exporting the same buffers keeps its mapping and
// version. So does a peer that freed those buffers and left without a new
// view: this rank's stores still go through the mapping, until a later
// endpoint retires it.
//
// No mapping is closed before release(). Nothing tracks when the copies that
// passed the check finish, and cudaIpcCloseMemHandle() waits for every running
// kernel of the context and stalls launches from other threads meanwhile,
// while an enqueue kernel spins until its peers issue the collective: closing
// a mapping while collectives are in flight could deadlock. So retired
// mappings are kept, and so are imports that cannot be used: one opened after
// the peer moved on, or one buffer of a peer whose other buffer failed to
// import. A kept import holds the exporter's receive buffers allocated on its
// GPU, so once kMaxKeptImportsPerPeer imports of a rank slot are kept, the
// slot is not mapped again and its chunks use Transfer Engine.
class CollectivePeerMappings {
   public:
    CollectivePeerMappings();
    // Mappings that release() did not close are deliberately leaked: GPU work
    // may still use them.
    ~CollectivePeerMappings();

    CollectivePeerMappings(const CollectivePeerMappings&) = delete;
    CollectivePeerMappings& operator=(const CollectivePeerMappings&) = delete;

    // Exports both receive buffers of a GPU communicator, each buffer_size
    // bytes. Of the peers' exports, only those of GPUs this one can access are
    // mapped, and with `nvlink_only` only those of GPUs it reaches over NVLink.
    // When the buffers cannot be exported, logs why and leaves peer copies
    // disabled, so every chunk keeps going through Transfer Engine writes.
    void initialize(int device_index, InGroupRank self_rank, void* recv_buffer0,
                    void* recv_buffer1, size_t buffer_size, bool nvlink_only);

    bool enabled() const { return enabled_.load(std::memory_order_acquire); }

    std::optional<CollectivePeerEndpoint> localEndpoint() const {
        if (!enabled()) return std::nullopt;
        return local_endpoint_;
    }

    uint64_t* replacedAtHostPointer() const { return replaced_at_host_; }

    // Records the exports of the same-host peers in a GroupView. Call before
    // the view's membership is published. Makes no CUDA call.
    void updatePeers(const GroupView& view);

    // Called by the thread issuing a collective. Opens mappings for recorded
    // exports unless a stream capture is active, then fills `table`.
    void resolve(bool capturing, CollectivePeerTable& table);

    // Opens mappings for recorded exports outside of a collective.
    void refresh();

    // Closes every mapping. Call only after all GPU work that may store
    // through them has completed.
    void release() noexcept;

   private:
    using Handles = std::vector<std::vector<int32_t>>;
    using Mapping = std::unique_ptr<device::P2pMapping>;

    struct PeerSlot {
        // Latest export recorded from a GroupView; empty when there is none.
        Handles exported;
        // Export that the open mapping belongs to; empty when none is open.
        Handles mapped;
        Mapping mappings[2];
        // Last export that could not be mapped; it is not retried.
        Handles failed;
        // Number of imports of this slot kept open until release().
        uint32_t kept = 0;
        // The latest GroupView carries an endpoint for this rank.
        bool has_endpoint = false;
        // Chunks may be stored through the mapping: mapped == exported.
        bool usable = false;
    };

    static constexpr uint32_t kMaxKeptImportsPerPeer = 2;

    void openRecordedPeers();
    // On failure, `mappings` keeps the buffer that was mapped, if any.
    bool openPeer(InGroupRank peer, const Handles& handles,
                  Mapping (&mappings)[2]);
    // Keeps an import of `peer` open until release(), and logs once the slot
    // reaches kMaxKeptImportsPerPeer.
    void keepLocked(InGroupRank peer, Mapping (&mappings)[2]);
    void retireLocked(InGroupRank peer);

    std::atomic<bool> enabled_{false};
    int device_index_ = -1;
    InGroupRank self_rank_ = kInvalidInGroupRank;
    void* local_recv_buffers_[2] = {};
    CollectivePeerEndpoint local_endpoint_;
    // Visible GPUs this GPU stores into (see initialize()); only their exports
    // are mapped.
    std::vector<DeviceUUID> copy_peers_;
    // replacedAt[j]: version at which rank j's last mapping was retired.
    uint64_t* replaced_at_host_ = nullptr;
    const uint64_t* replaced_at_device_ = nullptr;

    // Serializes the threads that open or close mappings.
    std::mutex open_mutex_;
    std::atomic<bool> open_pending_{false};

    // Guards the members below. Never held across a CUDA call, because the
    // AgentHost executor takes it while the host worker may be waiting.
    std::mutex state_mutex_;
    std::array<PeerSlot, kMaxNumRanks> slots_;
    std::vector<Mapping> retired_;
    uint64_t version_ = 0;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_COLLECTIVE_PEER_MAPPINGS_H
