#pragma once

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <unordered_map>
#include <unordered_set>

#include "client_service.h"
#include "common/read_singleflight.h"
#include "cold_write_journal.h"
#include "timer_scheduler.h"
#include "client_buffer.h"
#include "storage_backend.h"
#include "pinned_buffer_pool.h"

namespace mooncake {

struct SsdMetric;

// Keeps fast offload polling separate from the regular maintenance deadline.
// The heartbeat timer records a regular tick only after that tick has run.
class FileStorageHeartbeatSchedule {
   public:
    using Clock = std::chrono::steady_clock;

    bool ShouldRunMaintenance(Clock::time_point now) const;
    void RecordMaintenance(Clock::time_point now,
                           Clock::duration regular_interval);
    void RecordFailure();
    Clock::time_point NextPoll(Clock::time_point now, bool productive,
                               Clock::duration regular_interval,
                               Clock::duration busy_interval);

   private:
    Clock::time_point next_maintenance_{};
    Clock::time_point busy_until_{};
};

class FileStorage {
   public:
    FileStorage(const FileStorageConfig& config, std::shared_ptr<Client> client,
                const std::string& local_rpc_addr,
                SsdMetric* ssd_metric = nullptr);
    ~FileStorage();

    // The owner must stop external I/O first. Keep registered arenas alive
    // until Client/TransferEngine teardown has completed.
    tl::expected<void, ErrorCode> Shutdown();

    tl::expected<void, ErrorCode> Init(
        std::function<void()> on_ready_for_rpc = nullptr);

    void RemoveAll();
    tl::expected<std::shared_ptr<ColdWriteBuffer>, ErrorCode>
    CreateColdWriteBuffer(uint64_t size);
    tl::expected<void, ErrorCode> PrepareColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> CancelUnpublishedColdWrite(
        const ColdWriteRequest& request);
    tl::expected<void, ErrorCode> RecoverOffloadedObjects(
        const std::vector<std::string>& keys,
        std::vector<StorageObjectMetadata>& metadatas);

    tl::expected<int64_t, ErrorCode> OffloadStream(
        const std::string& key, uint64_t size,
        const StorageBackendInterface::StreamWriter& writer,
        std::function<ErrorCode(const std::vector<std::string>&,
                                std::vector<StorageObjectMetadata>&)>
            complete);

    /**
     * @brief Deregisters this store's disk tier from the master, then waits out
     * a grace period so offload reads already in flight can finish.
     *
     * Meant for a shutdown hook that runs before the process is signalled. Once
     * this returns, the master no longer names this store as the owner of any
     * offloaded key, so a reader gets a clean miss instead of a peer that is
     * about to disappear. Unlike a memory replica, which the NIC serves without
     * the process, a disk replica is read and pushed by this process -- hence
     * the grace period rather than an immediate exit.
     *
     * Latches offloading off first: the heartbeat re-mounts the segment
     * whenever the master answers SEGMENT_NOT_FOUND, which would otherwise
     * undo this within one heartbeat interval. The latch and the
     * deregistration happen under offloading_mutex_, the lock the heartbeat
     * holds across its master RPCs, so a tick that read the latch before it
     * was set cannot resume after the deregistration and re-mount: it either
     * finished before the drain latched, or it re-checks the latch when it
     * acquires the lock. The latch is never reversed; the process is
     * expected to exit. If the unmount RPC fails, the latch stays and every
     * heartbeat tick retries the unmount until the master acknowledges it.
     *
     * An offload pass in progress stops at its next bucket (the rest are
     * NACKed) and the deregistration waits for it to end: the master ends
     * this store's copies with it and may free their source buffers, which
     * the pass reads without a lease.
     */
    tl::expected<void, ErrorCode> DrainLocalDiskSegment(
        uint64_t grace_period_ms);

    /**
     * @brief Result of BatchGet operation containing batch_id and buffer
     * pointers.
     */
    struct BatchGetResult {
        uint64_t batch_id;
        std::vector<uint64_t> pointers;
    };

    struct LocalBatchResult {
        std::vector<uint64_t> pointers;
        bool from_pinned_arena = false;

       private:
        friend class FileStorage;
        std::shared_ptr<void> owner;
    };

    /**
     * @brief Reads multiple key-value (KV) entries from local storage and
     * forwards them to a remote node.
     * @param keys                 List of keys to read from the local KV store
     * @param sizes                Expected size in bytes for each value
     * @return tl::expected<BatchGetResult, ErrorCode> containing batch_id and
     * buffer pointers.
     */
    tl::expected<BatchGetResult, ErrorCode> BatchGet(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);

    // Reads [offset, offset + length) of each value. Returned pointers address
    // the first requested byte, not the start of the object.
    tl::expected<BatchGetResult, ErrorCode> BatchGetRanges(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& offsets,
        const std::vector<int64_t>& lengths,
        const std::vector<int64_t>& object_sizes);

    tl::expected<LocalBatchResult, ErrorCode> BatchGetLocal(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        bool prefer_pinned = true);

    tl::expected<LocalBatchResult, ErrorCode> BatchGetLocalRanges(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& offsets,
        const std::vector<int64_t>& lengths,
        const std::vector<int64_t>& object_sizes, bool prefer_pinned = true);

    [[nodiscard]] bool HasPinnedRestoreArena() const {
        return pinned_restore_arena_allocator_ != nullptr;
    }

    // Allocate request-scoped staging from the fixed-capacity accelerator-
    // pinned restore arena. The returned handle releases its sub-allocation
    // back to the arena; FileStorage retains ownership of the backing memory.
    [[nodiscard]] std::optional<BufferHandle> AllocatePinnedStagingBuffer(
        size_t size) {
        if (!pinned_restore_arena_allocator_) return std::nullopt;
        return pinned_restore_arena_allocator_->allocate(size);
    }

    /**
     * @brief Reports whether the backend still holds an entry for the key.
     *
     * Answers existence only, without allocating read buffers. After a
     * physical wipe the per-key backend's filesystem lookup and the bucket
     * backend's in-memory index both report false, which is exactly the
     * divergence a dangling-replica probe needs to detect.
     */
    tl::expected<bool, ErrorCode> Exists(const std::string& key);

    // What one failed disk syscall's errno means for the disk tier.
    enum class DiskErrorAction { kIgnore, kCheckFilesystem, kFence };
    static DiskErrorAction ClassifyDiskErrno(int err);

    FileStorageConfig config_;

    /**
     * @brief Promote a set of keys from local SSD to DRAM (SSD prefetch).
     *
     * Each key must already have a promotion task registered on the master
     * (Client::RegisterPrefetchTask) with this client as holder; this method
     * runs the promotion execution chain (PromotionAllocStart -> staging
     * AllocateBatch -> BatchLoad -> PromotionWrite -> NotifyPromotionSuccess).
     * Failures are reported per-key via on_key_done and do not propagate;
     * this is best-effort.
     *
     * @param keys  Keys to promote
     * @param sizes Corresponding object sizes in bytes
     * @param dram_pressure Optional out-flag, set to true if any key failed
     *        because the master is out of DRAM (PromotionAllocStart returned
     *        NO_AVAILABLE_HANDLE), so the caller can back off prefetch and let
     *        eviction/offload reclaim memory. Never reset to false here;
     *        the caller initializes it.
     * @param on_key_done Optional per-key completion callback.
     * @return void on success, ErrorCode on critical (pre-loop) failure
     */
    using PrefetchKeyCallback =
        std::function<void(const std::string& key, bool success)>;

    tl::expected<void, ErrorCode> PrefetchKeys(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        bool* dram_pressure = nullptr,
        PrefetchKeyCallback on_key_done = nullptr,
        const std::string& tenant_id = "");

    void RecordPrefetchFailure();

    /**
     * @brief Local SSD object size from the storage backend's authoritative
     * metadata (with tenant-scoped key fallback). Remote callers' size hints
     * must not be trusted for allocation sizing.
     */
    std::optional<int64_t> LookupLocalObjectSize(
        const std::string& key, const std::string& tenant_id = "") const;

    /**
     * @brief Releases buffer associated with a specific batch_id.
     * Called by remote client after transfer completion.
     * @param batch_id The unique identifier of the batch to release
     * @return true if batch was found and released, false otherwise
     */
    bool ReleaseBuffer(uint64_t batch_id);

    // Unmounts the local disk segment on Master (clearing any partially
    // published ScanMeta() replicas) if MountLocalDiskSegment() already
    // succeeded during a setup attempt that subsequently failed.
    void UnmountLocalDiskForRollback();

    // Waits until all currently granted remote staging buffer leases are
    // explicitly released via ReleaseBuffer() or reach their lease_timeout.
    void WaitForActiveBufferLeases();

    /**
     * @brief Whether the configured offload backend will submit O_DIRECT or
     * io_uring fixed-buffer I/O against Store segments and the staging buffer
     * (so Ascend must avoid VM_PFNMAP aclrtMallocHost pages).
     *
     * Gated on USE_URING and uring_supported (defaulting to
     * UringFile::is_supported) so builds or kernels without io_uring stay on
     * the default POSIX allocator.
     */
    static bool NeedsDirectIOMemory(const FileStorageConfig& config,
                                    bool (*uring_supported)() = nullptr);

   private:
    friend class FileStorageTest;
#ifdef USE_URING
    // Inject the capability probe without changing process-global state.
    FileStorage(const FileStorageConfig& config, std::shared_ptr<Client> client,
                const std::string& local_rpc_addr, SsdMetric* ssd_metric,
                bool (*uring_supported)());
#endif
    friend class FileStorageShutdownTestPeer;
    std::mutex shutdown_mutex_;
    bool staging_registered_ = false;
    ErrorCode shutdown_error_ = ErrorCode::OK;
    friend class FileStoragePromotionTest;
    // TEST_F bodies are generated subclasses and do not inherit the fixture's
    // friendship, so the dangling-replica tests are friended by their
    // generated class names (plain friend, no gtest include in a production
    // header).
    friend class
        FileStorageTest_PutAfterPhysicalWipeHealsDanglingLocalDiskReplica_Test;
    friend class
        FileStorageTest_PutAfterPhysicalWipeHealsDanglingLocalDiskReplicaOnBucket_Test;

    struct AllocatedBatch;
    struct ColdReadInvalidation;

    tl::expected<BatchGetResult, ErrorCode> BatchGetOnce(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);
    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> LoadBatchShared(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        bool prefer_pinned, std::string flight_key);
    static tl::expected<std::vector<uint64_t>, ErrorCode>
    StagingPointersInOrder(const AllocatedBatch& batch,
                           const std::vector<std::string>& keys,
                           const std::vector<int64_t>& sizes);

    /**
     * @brief Hands a singleflight waiter its own batch id and pointer order for
     * the staging buffer its leader has already filled.
     *
     * The new id aliases the leader's AllocatedBatch, and the caller holds a
     * strong reference to it, so the waiter can register its id even if the
     * leader has already released its own. Every reader releases its own id
     * and the staging memory goes back to the pool when the last id is gone.
     * The alias gets its own lease because the waiter starts its own read
     * window now; without that it could outlive the leader's lease and read
     * freed memory. Keeping the deadline in the alias's table entry also lets
     * different shards update and collect their leases independently.
     */
    BatchGetResult ShareStagingBuffer(
        const std::shared_ptr<AllocatedBatch>& staging,
        std::vector<uint64_t> pointers);

    struct AllocatedBatch {
        uint64_t batch_id;
        std::vector<BufferHandle> handles;
        std::unordered_map<std::string, Slice> slices;
        std::vector<uint64_t> pointers;
        uint64_t total_size;
        bool from_pinned_arena = false;

        AllocatedBatch() : batch_id(0), total_size(0) {}
        AllocatedBatch(AllocatedBatch&&) = default;
        AllocatedBatch& operator=(AllocatedBatch&&) = default;

        AllocatedBatch(const AllocatedBatch&) = delete;
        AllocatedBatch& operator=(const AllocatedBatch&) = delete;

        ~AllocatedBatch() = default;
    };

    // Shared staging stays alive independently of each remote alias lease or
    // local reader's RAII owner. The flight itself retains no completed value.
    using ColdReadOutcome =
        tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode>;

    /**
     * @brief Offload object data and metadata.
     * @param productive On successful return, set to true when this cycle
     *        stored at least one object. Deferred-only work keeps the current
     *        polling cadence.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> OffloadObjects(
        const std::vector<OffloadTaskItem>& offloading_objects,
        bool* productive = nullptr);

    /**
     * @brief Classifies a BatchOffload error as affecting only the current
     * bucket rather than the whole offload cycle.
     *
     * Such an error means the bucket's keys simply cannot be persisted this
     * round; OffloadObjects reports them back to the master as failed (so their
     * offloading tasks and source-replica refcounts are released) and continues
     * with the remaining buckets, instead of aborting the entire cycle.
     *
     *   - INVALID_READ: source data for these keys could not be read/staged.
     *   - OBJECT_ALREADY_EXISTS: the key(s) were already offloaded, or are
     *     being offloaded concurrently. The bucket backend rejects the whole
     *     bucket atomically by design (see BucketStorageBackend::BatchOffload
     *     and its PrepareEviction duplicate guard). Treating this as fatal
     *     aborted the cycle, leaked offloading tasks, and left master/SSD
     *     metadata inconsistent, which surfaced as spurious INVALID_KEY on the
     *     read path (issue #2827).
     */
    static bool IsPerBucketSoftOffloadError(ErrorCode error);

    /**
     * @brief Performs a heartbeat operation for the FileStorage component.
     * 1. Sends object status (e.g., access frequency, size) to the master via
     * client.
     * 2. Receives feedback on which objects should be offloaded.
     * 3. Triggers asynchronous offloading of pending objects.
     * 4. On regular ticks, pulls and processes pending L2->L1 promotion tasks.
     * 5. On regular ticks, runs proactive local-disk watermark eviction.
     * @param run_maintenance Whether promotion and watermark maintenance are
     *        due on this tick. Defaults to the legacy full heartbeat behavior.
     * @param productive Set to true only when offload work was stored,
     *        allowing the caller to schedule a fast re-poll.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> Heartbeat(bool run_maintenance = true,
                                            bool* productive = nullptr);

    /**
     * @brief Drives the L2->L1 promotion pipeline for one heartbeat tick.
     * Pulls promotion work from the master, stages a MEMORY replica for each
     * key, copies the bytes from local SSD into that replica, and notifies the
     * master on success. A failure on any single key is logged and skipped;
     * the master-side reaper decrements the source replica's refcnt and
     * erases the task entry on TTL expiry, and any orphaned PROCESSING
     * MEMORY replica is reaped via the standard discarded-replicas path.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> ProcessPromotionTasks();

    /**
     * @brief Execute the promotion chain for one key whose LOCAL_DISK replica
     * lives on this node: PromotionAllocStart -> staging AllocateBatch ->
     * BatchLoad -> PromotionWrite -> NotifyPromotionSuccess, with eager
     * NotifyPromotionFailure on every failure path (RAII guard).
     *
     * Shared by the heartbeat-driven promotion-on-hit path
     * (ProcessPromotionTasks) and the prefetch path (PrefetchKeys).
     * @param dram_pressure Optional out-flag set when PromotionAllocStart
     *        failed with NO_AVAILABLE_HANDLE (master out of DRAM).
     */
    tl::expected<void, ErrorCode> PromoteOneKeyFromLocalDisk(
        const std::string& key, const std::string& tenant_id, int64_t size,
        bool* dram_pressure);

    tl::expected<bool, ErrorCode> IsEnableOffloading();

    tl::expected<void, ErrorCode> RunDiskWatermarkEviction();

    // failed_keys, if given, receives the keys the master may still list.
    tl::expected<void, ErrorCode> NotifyEvictedDiskReplicas(
        const std::vector<std::string>& evicted_keys,
        std::vector<std::string>* failed_keys = nullptr);

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batch_object,
        BucketStorageBackend* bucket = nullptr,
        const BucketStorageBackend::ReserveReadStaging& reserve = {});

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> LoadCoalescedBatch(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        BucketStorageBackend& bucket, bool& gc_triggered);

    tl::expected<void, ErrorCode> BatchLoadSpans(
        std::unordered_map<std::string, StorageValueSpan>& spans);

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> LoadRanges(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& offsets,
        const std::vector<int64_t>& lengths,
        const std::vector<int64_t>& object_sizes, bool prefer_pinned);

    tl::expected<void, ErrorCode> BatchQuerySegmentSlices(
        const std::vector<std::string>& keys, const std::string& tenant_id,
        std::unordered_map<std::string, std::vector<Slice>>& batched_slices);

    tl::expected<void, ErrorCode> RegisterLocalMemory();

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> AllocateBatch(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        ClientBufferAllocator& allocator, bool gc_triggered = false);

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> LoadBatch(
        const std::vector<std::string>& keys, const std::vector<int64_t>& sizes,
        bool prefer_pinned);

    void RunClientBufferGC();

    /**
     * @brief Re-registers all offloaded objects with the master.
     * Called after master restart recovery to sync SSD object metadata.
     * This is the same logic as the ScanMeta step in Init().
     */
    tl::expected<void, ErrorCode> ReRegisterOffloadedObjects();

    // Each pass records stored keys the master no longer has; the next tick
    // deletes buckets whose keys are all dead. Heartbeat thread only.
    void ReclaimRemovedObjects();

    // True unless a metadata rescan is running or still owed to a master
    // that lost our LOCAL_DISK segment.
    bool MasterKnowsOurObjects() const;

    // Adds the keys the master no longer has (or, for offload_targets, has
    // without our LOCAL_DISK replica). False if any key went unanswered.
    bool FindDeadKeys(
        const std::vector<std::pair<int64_t, std::string>>& bucket_keys,
        bool offload_targets,
        std::unordered_map<int64_t, std::vector<std::string>>& dead_keys);

    // Unmaps stale local copies of offload targets, so a removed key that
    // was put again is offloaded afresh instead of skipped (#4487).
    void DropStaleCopiesOfOffloadTargets(
        BucketStorageBackend& backend,
        const std::unordered_map<std::string, int64_t>& storage_object_sizes);

    // Backend disk-error observer. Runs inline on the failing I/O thread, so
    // it makes no RPC and takes no lock that I/O or the heartbeat holds.
    // disk_index is the failed root's position in disk_roots_.
    void OnDiskError(int err, const char* op, int disk_index);
    struct DiskFailure {
        int err;
        const char* op;  // string literal naming the failed syscall
    };
    // Checks the root's filesystem for this failure, then for the failures
    // other threads queued on that root while a check ran. Returns the failure
    // whose check found the filesystem down, with that check's errno in
    // check_err.
    std::optional<DiskFailure> RunFilesystemChecks(DiskFailure failure,
                                                   int disk_index,
                                                   int& check_err);
    // errno if the root's filesystem is down, 0 if it is up; sync_first runs
    // syncfs before fstat.
    int CheckFilesystem(int disk_index, bool sync_first) const;
    // Heartbeat: once every root is fenced, latch the drain and hand pending
    // offload work back.
    void ApplyDiskFence();
    // Heartbeat, while some roots are still healthy: withdraw the fenced
    // roots' replicas from the master and report the remaining capacity.
    void ApplyPartialDiskFence();
    void ReportHealthyCapacity();
    // Heartbeat, while draining_: unmount until the master acknowledges it
    // (the master treats an already-unmounted segment as success).
    void UnmountLocalDiskIfPending();
    void WakeHeartbeat();

    std::shared_ptr<Client> client_;
    SsdMetric* ssd_metric_{nullptr};
    std::string local_rpc_addr_;
    // Pinned memory for GPU staging and SSD-to-GPU restores.
    std::unique_ptr<PinnedBufferPool> pinned_buffer_pool_;
    PinnedBufferPool::Buffer pinned_restore_arena_;
    std::shared_ptr<ClientBufferAllocator> pinned_restore_arena_allocator_;
    std::shared_ptr<StorageBackendInterface> storage_backend_;
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator_;
    std::mutex bucket_uring_staging_mutex_;
    // Whether client_buffer_allocator_'s buffer is the io_uring fixed buffer,
    // which the destructor must unregister before the buffer is freed.
    bool uring_buffer_registered_ = false;
    // A singleflight burst gives every waiter of one batch its own batch id at
    // the same instant, and all of them then register and release that id
    // here. Striping the table by id keeps the resulting convoy off a single
    // mutex; ids are handed out sequentially, so this spreads them evenly.
    static constexpr size_t kClientBufferShards = 16;
    struct ClientBufferEntry {
        std::shared_ptr<AllocatedBatch> batch;
        std::chrono::steady_clock::time_point lease_timeout;
    };
    struct ClientBufferShard {
        Mutex mutex;
        std::unordered_map<uint64_t, ClientBufferEntry> GUARDED_BY(
            mutex) batches;
    };
    std::array<ClientBufferShard, kClientBufferShards> client_buffer_shards_;

    ClientBufferShard& ShardFor(uint64_t batch_id) {
        return client_buffer_shards_[batch_id % kClientBufferShards];
    }

    std::atomic<uint64_t> next_batch_id_{1};

    /**
     * @brief Partition drained-but-unbucketed offload tasks into NACKs vs
     * carries (pure function; extracted for direct unit testing).
     *
     * A key absent from all_bucket_keys was either deliberately skipped by
     * the backend (size over bucket limit / already on disk) — those must be
     * NACKed so the master releases the task and source-replica refcount — or
     * DEFERRED to the backend's ungrouped pool. FileStorage replays carried
     * keys next cycle and may flush a partial bucket. Deferred keys must NOT
     * be NACKed: the backend carries only key+size across the deferral, so
     * their tasks must be
     * carried here or the re-emitted keys arrive task-less and are silently
     * dropped (upstream #3006 — measured as ~12% of pool entries never
     * reaching the SSD tier).
     *
     * Previously carried keys must also be RETAINED while un-emitted: the
     * backend's pool only moves on a call with non-empty input, so a cycle
     * can pass without the pooled keys being either emitted or re-reported
     * (empty effective input after the carry merge). Rebuilding the carry
     * from deferred_keys alone would NACK such keys while the pool still
     * holds them — re-introducing the task-less drop.
     *
     * Retention is void for a key re-drained this cycle (redrained_carried_
     * keys): the collision handling in OffloadObjects dropped its pooled copy,
     * so it is no longer waiting and the stale carried task must not be
     * retained. Without the exclusion, a re-drained key the backend then
     * skipped (e.g. re-PUT at a size over the bucket limit) is neither
     * bucketed nor deferred, so the stale task would be retained forever as a
     * zombie AND its presence in carried_tasks would suppress the NACK for the
     * fresh task — losing the fresh task and leaking its source refcount.
     * Note the exclusion cannot be expressed as "absent from
     * task_by_storage_key": the carry merge inserts every non-collision
     * carried task into that map, so such a test would void retention
     * entirely.
     *
     * @param task_by_storage_key All tasks known this cycle (drained +
     * carried).
     * @param all_bucket_keys Storage keys emitted in a bucket this cycle.
     * @param deferred_keys Storage keys the backend deferred this cycle.
     * @param previously_carried Carry map from the previous cycle; entries
     * not emitted this cycle are retained in carried_tasks.
     * @param redrained_carried_keys Carried keys re-drained this cycle, whose
     * pooled copies the caller already removed; excluded from retention.
     * @param failed_tasks Output: tasks to NACK (appended).
     * @param carried_tasks Output: tasks to carry to the next cycle.
     */
    static void PartitionUnbucketedTasks(
        const std::unordered_map<std::string, OffloadTaskItem>&
            task_by_storage_key,
        const std::unordered_set<std::string>& all_bucket_keys,
        const std::vector<std::string>& deferred_keys,
        const std::unordered_map<std::string, OffloadTaskItem>&
            previously_carried,
        const std::unordered_set<std::string>& redrained_carried_keys,
        std::vector<OffloadTaskItem>& failed_tasks,
        std::unordered_map<std::string, OffloadTaskItem>& carried_tasks);

    // Tasks for keys the bucket backend deferred to its ungrouped pool, keyed
    // by tenant-scoped storage key. Consumed (merged into task_by_storage_key)
    // on the next OffloadObjects call, when the backend re-emits those keys in
    // a bucket. Only touched by the coordinator under offload_cycle_mutex_;
    // lost on restart together with the backend's in-memory ungrouped pool,
    // in which case the master's TTL reaper reclaims the orphaned tasks.
    std::unordered_map<std::string, OffloadTaskItem>
        deferred_task_by_storage_key_;

    // The coordinator joins every worker before releasing the cycle lock.
    std::mutex offload_cycle_mutex_;
    void NotifyFailedOffloads(const std::vector<OffloadTaskItem>& tasks);
    void CancelDeferredOffloads();  // Caller holds offload_cycle_mutex_.

    // Singleflight for cold reads. The first reader of an exact batch becomes
    // the leader and does the SSD I/O; readers that request the same key/size
    // pairs, in any order, share the staging owner. Remote readers take an
    // independent alias lease; local readers retain a request-scoped owner.
    // Waiting on a future wakes only that batch's waiters, and if the leader
    // unwinds, the destroyed promise reports a broken promise instead of
    // parking the waiters forever.
    ReadSingleFlight<std::string, ColdReadOutcome> inflight_cold_reads_;
    // Tests that assert coalescing set this to the number of followers that
    // must join before the leader reads. Production leaves it at zero, so a
    // fast read is never delayed.
    std::atomic<int> cold_read_waiters_required_for_test_{0};

    std::unique_ptr<ColdWriteJournal> cold_write_journal_;
    std::shared_ptr<std::atomic<uint64_t>> cold_staging_bytes_{
        std::make_shared<std::atomic<uint64_t>>(0)};
    // Bucket writers share this lock. Stream writes and RemoveAll need it
    // exclusively. Acquire after offload_cycle_mutex_ when both are needed.
    std::shared_mutex disk_write_mutex_;
    mutable Mutex offloading_mutex_;
    bool GUARDED_BY(offloading_mutex_) enable_offloading_;
    // Held by Heartbeat from before it takes offload tasks until its offload
    // pass is over: the time the pass may read the tasks' source buffers,
    // which BatchQuerySegmentSlices hands it without a lease.
    // DrainLocalDiskSegment takes it before it deregisters the disk tier, as
    // the master then ends this store's copies and may free their sources
    // (async offload-on-evict). Taken before offloading_mutex_.
    mutable Mutex offload_pass_mutex_ ACQUIRED_BEFORE(offloading_mutex_);
    std::optional<TimerScheduler> background_scheduler_;
    std::mutex heartbeat_wake_mutex_;
    TimerScheduler::TimerPtr heartbeat_timer_;
    FileStorageHeartbeatSchedule heartbeat_schedule_;
    TimerScheduler::TimerPtr client_buffer_gc_timer_;
    std::future<void> rescan_future_;
    std::atomic<bool> metadata_resync_pending_{false};
    // Set by DrainLocalDiskSegment (again under offloading_mutex_). Stops
    // the heartbeat -- which would otherwise re-mount the segment the drain
    // just deregistered -- and aborts an in-flight metadata rescan. Checked at
    // Heartbeat entry (fast path, also guards the rescan-retry block) and
    // again under offloading_mutex_ before the heartbeat RPC, because a tick
    // parked on that lock passed the entry check before the drain latched.
    // An offload pass checks it before each bucket, and stops there.
    std::atomic<bool> draining_{false};
    bool GUARDED_BY(offloading_mutex_) local_disk_mounted_{false};
    bool GUARDED_BY(offloading_mutex_) local_disk_unmounted_{false};
    std::mutex lease_drain_mutex_;
    std::condition_variable lease_drain_cv_;

    // Set once a disk failure retry cannot fix has fenced every offload root;
    // cleared only by a store restart. Reads and offload stop as soon as it is
    // set. The storage backend keeps the per-root fences.
    std::atomic<bool> disk_fenced_{false};
    std::atomic<size_t> fenced_roots_{0};
    // A root was fenced, the last withdrawal ran out of time, or a bucket on a
    // fenced root finished being registered: the next heartbeat runs at once
    // and withdraws.
    std::atomic<bool> disk_withdrawal_pending_{false};
    // Value of fenced_roots_ in the last capacity the master accepted. Only
    // touched by the heartbeat.
    size_t reported_fenced_roots_ = 0;
    // The offload roots (storage_filepath may list several disks), each held
    // open for CheckFilesystem; fd is -1 where the open failed.
    struct DiskRoot {
        std::string path;
        int fd;
    };
    std::vector<DiskRoot> disk_roots_;
    // One filesystem check runs at a time on each root; a failure that arrives
    // during it is queued for the running thread to check next. Indexed in
    // lockstep with disk_roots_.
    struct FilesystemCheckState {
        bool running = false;
        std::optional<DiskFailure> queued;
    };
    Mutex filesystem_check_mutex_;
    std::vector<FilesystemCheckState> GUARDED_BY(filesystem_check_mutex_)
        filesystem_checks_;
    // Test-only replacement for CheckFilesystem; returns errno.
    std::function<int(bool sync_first)> test_filesystem_check_;

    // Reclaim state, touched by the heartbeat thread only.
    std::unordered_map<int64_t, std::vector<std::string>> reclaim_dead_keys_;
    int64_t reclaim_cursor_ = -1;
    // Bumped each time the master reports our segment lost; a rescan that
    // started at epoch E and succeeded publishes E. Reclaim needs them equal.
    std::atomic<uint64_t> segment_lost_epoch_{0};
    std::atomic<uint64_t> rescanned_epoch_{0};
    bool reclaim_disabled_ = false;
    uint32_t reclaim_passes_left_ = 0;
    size_t reclaim_keys_per_pass_ = 0;
    std::chrono::steady_clock::time_point next_reclaim_at_{};
};

}  // namespace mooncake
