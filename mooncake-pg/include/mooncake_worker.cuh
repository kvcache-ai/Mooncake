#ifndef MOONCAKE_WORKER_CUH
#define MOONCAKE_WORKER_CUH

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <functional>
#include <future>
#include <utility>

#include "collective_local_sync.h"
#include "common_types.h"
#include "control_plane/control_types.h"
#include "gpu_runtime.h"

#include <transfer_engine.h>
#include <mooncake_worker_kernels.cuh>

#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

namespace mooncake {

static constexpr size_t kBufferSize = 1u << 24;

// Sync regions of a buffer half. Peers address them by offset, so their layout
// is part of what ranks agree on.
//
// The bytes of a flag that are sent. tests/transfer_fault_preload.cpp
// recognizes flag writes by this length.
static constexpr size_t kSyncFlagBytes = sizeof(SyncFlag);

// A rank's read counts, which peers read from its send_sync[0].
struct ReadCounts {
    // Reads of each half so far (see TransferGroupMeta::halfReads).
    uint32_t halfReads[2];
    // For each half, the runs that the rank had started when it applied the
    // view that last admitted a rank, as syncFlagWord(tag, count): halfReads
    // reaches the count once the rank has read them all. The tag is the low
    // 32 bits of the view's epoch, and tags are compared by their signed
    // difference. A rank admitted at that view reads the words with halfReads.
    uint64_t admissionHalfRuns[2];
};
// The host worker reads a peer's halfReads alone from the head of its
// ReadCounts, or the whole ReadCounts, and tests/transfer_fault_preload.cpp
// knows the two READs by their lengths.
static_assert(offsetof(ReadCounts, halfReads) == 0);
static_assert(sizeof(ReadCounts::halfReads) == 8 && sizeof(ReadCounts) == 24);

// What a rank receives for a half.
struct HalfRecvSync {
    // Two sets of flags, used by the half's consecutive runs in turn (see
    // TransferGroupMeta::bufferHalfRuns). A set has one flag per sending rank.
    SyncFlag flags[2][kMaxNumRanks];
    // Where the host worker reads a peer's counts into, one per peer.
    ReadCounts readCountsIn[kMaxNumRanks];
};
// The region is allocated as an int32_t array.
static_assert(alignof(HalfRecvSync) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);

// What a rank sends from for a half.
struct HalfSendSync {
    // The flag of a run, one per flag set.
    SyncFlag flags[2];
    // This rank's read counts for both halves. Only half 0's copy is used:
    // peers read it at send_sync[0].
    ReadCounts readCounts;
};
// A CPU communicator allocates the region as an int32_t array.
static_assert(alignof(HalfSendSync) <= __STDCPP_DEFAULT_NEW_ALIGNMENT__);

class CollectivePeerMappings;
class MooncakeCommunicator;

// Data routing of one collective chunk: which peers receive this rank's
// piece, and where the piece lives in the send and receive buffers.

// True when this rank contributes no chunk data and only exchanges
// synchronization flags.
inline bool collectiveSkipsData(OpType op, InGroupRank rank, int64_t root) {
    return ((op == OpType::Broadcast || op == OpType::Scatter) &&
            rank != root) ||
           op == OpType::Barrier;
}

// True when a rank that contributes chunk data sends it to `peer`.
inline bool collectiveSendsTo(OpType op, InGroupRank peer, int64_t root) {
    return (op != OpType::Gather && op != OpType::Reduce) || peer == root;
}

// Offset of the piece for `peer` within this rank's staged send chunk.
inline uint64_t collectiveSourceOffset(OpType op, InGroupRank peer,
                                       size_t chunk_bytes) {
    switch (op) {
        case OpType::AllToAll:
        case OpType::ReduceScatter:
        case OpType::Scatter:
            return static_cast<uint64_t>(peer) * chunk_bytes;
        default:
            return 0;
    }
}

// Offset of this rank's piece within a peer's receive chunk.
inline uint64_t collectiveTargetOffset(OpType op, InGroupRank rank,
                                       size_t chunk_bytes) {
    switch (op) {
        case OpType::AllReduce:
        case OpType::AllGather:
        case OpType::AllToAll:
        case OpType::ReduceScatter:
        case OpType::Reduce:
        case OpType::Gather:
            return static_cast<uint64_t>(rank) * chunk_bytes;
        default:
            return 0;
    }
}

class WorkCompletion {
   public:
    explicit WorkCompletion(std::shared_future<void> completion)
        : completion_(std::move(completion)) {}

    bool isCompleted() const {
        if (completion_.wait_for(std::chrono::microseconds(0)) !=
            std::future_status::ready) {
            return false;
        }
        completion_.get();
        return true;
    }

    bool wait(std::chrono::microseconds timeout) const {
        if (timeout.count() < 0) {
            completion_.wait();
        } else if (completion_.wait_for(timeout) != std::future_status::ready) {
            return false;
        }
        completion_.get();
        return true;
    }

   private:
    std::shared_future<void> completion_;
};

// Local collective extension state. Every communicator starts in Isolated.
//
// Founding member:
//   Isolated --(Active view)--> Normal
//
// Joining member:
//   Isolated ---------(joinGroup: drain operations)--------> Quiescing
//            -----------------(Active view)----------------> Normal
//
// In-place rejoining member:
//   Normal + inactive --(joinGroup: drain operations)------> Quiescing
//                     ---------(Active view)---------------> Normal
//
// Isolated admits local-only collectives with an {self} active ranks mask.
// Quiescing rejects new collectives while waiting for activation. Normal uses
// the Coordinator's committed membership as active ranks. These are local
// extension phases, not membership states: an auto-deactivated communicator
// remains Normal and fails its next collective through the inactive self bit.
enum class CollectiveExtensionState : uint8_t {
    Isolated = 0,   // Local-only collectives
    Quiescing = 1,  // awaiting activation; no collectives may be issued.
    Normal = 2,  // Collectives use the membership committed by the coordinator.
};

struct TransferGroupMeta {
    InGroupRank rank;
    GlobalRank globalRank;
    // rank_order maps InGroupRank (0 .. maxGroupSize-1) to GlobalRank.
    GlobalRank rank_order[kMaxNumRanks];

    int maxGroupSize;
    // Highest active InGroupRank plus one.
    std::atomic<int> activeSize{0};
    int taskCount;
    // Runs of each buffer half so far, counted by the host worker. A half has
    // two sets of sync flags and a run uses the set of its count's parity; its
    // flags carry the count as the run's number (see syncFlagTag), so ranks
    // must count a half's runs alike: each rank must apply every view that
    // admits a rank, where all of them restart the counts (see
    // applyGroupState). A flag that landed late in a run whose 23-bit number is
    // 0 or 1, as the first two runs of a half after an admission are, can still
    // match a run after the next admission. The end of a run clears its flag
    // set whatever run a word is of; a flag that a rank admitted at a later
    // view posts before this rank has finished its earlier runs is lost, which
    // the quiescence required at an admission rules out.
    // High bit records post-bootstrap local-sync retirement so a run claimed
    // before reset keeps its receive inbox while every post-reset run uses TE.
    std::atomic<uint64_t> bufferHalfRuns[2]{};
    // Reads of each buffer half so far. A run is read when its copy-out is
    // done, and whoever issues the copy-out counts it right behind it: a kernel
    // on the same stream for a GPU collective, the host worker for a CPU one.
    // The counts live in registered memory (see HalfSendSync), so a peer can
    // read them. A run flag says that a rank's data landed, not that the
    // receiver read it. So before a rank stores into a peer's half again, that
    // peer's count for the half must have passed the count that its flag of the
    // half's last run carried. A rank admitted since took no part in the runs
    // before, so it waits instead for the count to reach the runs the peer
    // had started when it applied the admission (see ReadCounts).
    // halfReadsDevice is the device's view of the counts.
    uint32_t* halfReads = nullptr;
    uint32_t* halfReadsDevice = nullptr;
    // The tag (see ReadCounts) of the view that last admitted this rank into
    // an existing group, or 0: the founding members of a group are not
    // admitted (see PeerReads::admissionAwaited).
    std::atomic<uint32_t> admissionTag{0};
    // The admission that the host worker has taken note of. Only the worker
    // uses it.
    uint32_t admissionTagSeen = 0;
    // What the host worker knows about a peer's reads. Only the worker uses it.
    // The knowledge belongs to one process: the worker forgets it when a new
    // process takes the peer's slot, which has a new rank epoch and counts
    // from zero. A peer that stays, or rejoins in place, keeps counting.
    struct PeerReads {
        // The rank epoch of the process this entry describes.
        uint64_t rankEpoch;
        // The peer's latest counts that this rank has seen.
        uint32_t known[2];
        bool knownValid[2];
        // The count the peer must reach before this rank stores into its half
        // again: one more than its flag of the half's last run carried, or
        // the runs it had started when this rank was admitted.
        uint32_t needed[2];
        bool awaited[2];
        // This rank has been admitted and has not yet read how many runs the
        // peer had started then: no flag told it of the runs it missed.
        bool admissionAwaited[2];
    };
    PeerReads peerReads[kMaxNumRanks]{};

    GroupId group_id;
    std::atomic<uint64_t> epoch{0};
    std::atomic<CollectiveExtensionState> extensionMode{
        CollectiveExtensionState::Isolated};

    bool* activeRanks;
    bool* activeRanksDevice;
    int32_t* activeRanksMirrorDevice = nullptr;
    bool* maybeActivatable;
    RankState rankStates[kMaxNumRanks];  // per GlobalRank
    uint64_t rankEpochs[kMaxNumRanks];
    TransferEngine* engine;
    TransferMetadata::SegmentID segmentIDs[kMaxNumRanks];
    GroupEndpointInfo segmentInfos[kMaxNumRanks];
    const size_t* collectiveTimeoutUs = nullptr;
    MooncakeCommunicator* communicator = nullptr;
    bool autoSyncOnFailure = true;

    // Peer copies of collective chunks. Both are null when every chunk goes
    // through Transfer Engine. peerReplacedAt (mapped host memory, indexed by
    // in-group rank) tells the worker whether a peer's mapping was retired
    // after a task's copies were resolved.
    CollectivePeerMappings* peerMappings = nullptr;
    uint64_t* peerReplacedAt = nullptr;

    // Borrowed from the communicator until its collective tasks drain.
    CollectiveLocalSync* localSync = nullptr;
    bool localSyncAllowsTeData = false;
};

void launchReduceKernel(void* dst, DataType datatype, size_t pos,
                        size_t realSize, void* src, size_t numRanks,
                        ReduceOp op, bool* activeRanks, cudaStream_t stream);

void launchReduceCpu(void* dst, DataType datatype, size_t pos, size_t realSize,
                     void* src, size_t numRanks, ReduceOp op,
                     bool* activeRanks);

class MooncakeWorker {
   public:
    explicit MooncakeWorker(int cuda_device_index = -1);
    ~MooncakeWorker();

    std::unique_ptr<WorkCompletion> putTaskCpu(
        OpType opType, size_t dataSize, int64_t broadcastRoot,
        const std::shared_ptr<TransferGroupMeta>& meta,
        int32_t* failedRanksHint,
        const std::function<void(void* dst, size_t pos, size_t realSize)>&
            copyToSendBuffer,
        const std::function<void(void* src, size_t pos, size_t realSize)>&
            copyFromRecvBuffer);

    void putTaskCuda(
        OpType opType, size_t dataSize, int64_t broadcastRoot,
        const std::shared_ptr<TransferGroupMeta>& meta,
        cudaStream_t issueStream, int32_t* failedRanksHint,
        const std::function<void(void* dst, size_t pos, size_t realSize,
                                 cudaStream_t)>& copyToSendBuffer,
        const std::function<void(void* src, size_t pos, size_t realSize,
                                 cudaStream_t)>& copyFromRecvBuffer,
        char* allGatherOutput = nullptr);

    void Start();

    bool hasPendingActiveRanksMirrorUpdate(const TransferGroupMeta* meta) const;

    /**
     * @brief Waits for all active collective tasks for the given communicator
     * to complete.
     *
     * Used during graceful shutdown to ensure no pending collective operations
     * are active before releasing resources. Blocks until all tasks complete
     * or the timeout expires.
     *
     * @param meta The transfer group metadata identifying the communicator.
     * @return True if all tasks completed within the timeout; false if timed
     * out.
     */
    bool drainTasks(const TransferGroupMeta* meta) const;

   private:
    friend class MooncakeWorkerTestAccess;

    void startWorker();
    // Waits until the host worker has submitted task_id's chunk with the given
    // sequence, and with it every earlier chunk of that task slot.
    void waitUntilTasksSubmitted(size_t task_id, uint64_t sequence) const;

    static constexpr size_t kNumCpuTasks_ = 2;
    static constexpr size_t kNumCudaTasks_ = 2;
    static constexpr size_t kCudaTaskOffset_ = kNumCpuTasks_;
    static constexpr size_t kNumTasks_ = kNumCpuTasks_ + kNumCudaTasks_;

    static constexpr size_t kDrainTasksTimeoutMs = 5000;  // 5s

    std::atomic<bool> running_{false};
    std::atomic<bool> started_{false};
    int cuda_device_index_;
    std::array<std::optional<GpuStream>, kNumCudaTasks_> enqueue_streams_;
    // Per-slot entry and return events, reused by eager collectives. Each
    // stream wait captures the event's current recording, so re-recording a
    // slot's event for the next collective does not affect earlier waits.
    // Captured collectives create their own events instead.
    std::array<std::optional<GpuEvent>, kNumCudaTasks_> entry_events_;
    std::array<std::optional<GpuEvent>, kNumCudaTasks_> return_events_;

    Task *tasks_, *tasks_device_;
    bool hasCallback_[kNumTasks_]{};
    std::function<void()> callbacks_[kNumTasks_]{};

    int cpuTaskCount = 0;
    size_t cudaOpCount = 0;
    std::atomic<uint64_t> next_cuda_task_sequence_{1};
    std::atomic<uint64_t> next_active_ranks_mirror_generation_{1};
    std::atomic<uint64_t> submitted_task_sequence_[kNumTasks_]{};

    std::thread worker_thread_;
};

class MooncakeWorkerManager {
   public:
    MooncakeWorkerManager() = default;

    std::shared_ptr<MooncakeWorker> GetCPUWorker();
    std::shared_ptr<MooncakeWorker> GetCUDAWorker(int cuda_device_index);

   private:
    std::shared_ptr<MooncakeWorker> GetWorker(int worker_id);
    static constexpr int CPUWorkerID = -1;
    std::mutex manager_mutex_;
    // Keep workers alive for the entire process lifetime because their
    // detached threads must not outlive the MooncakeWorker object.
    std::unordered_map<int, std::shared_ptr<MooncakeWorker>> workers_;
};

}  // namespace mooncake

#endif  // MOONCAKE_WORKER_CUH
