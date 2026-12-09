#pragma once

#include "client_service.h"
#include "client_buffer.h"
#include "storage_backend.h"

namespace mooncake {
struct BatchReserveOffloadSpaceResponse;
class GdsReadStager;
}
#include "pinned_buffer_pool.h"

namespace mooncake {

struct SsdMetric;

class FileStorage {
   public:
    FileStorage(const FileStorageConfig& config, std::shared_ptr<Client> client,
                const std::string& local_rpc_addr,
                SsdMetric* ssd_metric = nullptr);
    ~FileStorage();

    tl::expected<void, ErrorCode> Init();

    void RemoveAll();

    /**
     * @brief Result of BatchGet operation containing batch_id and buffer
     * pointers.
     */
    struct BatchGetResult {
        uint64_t batch_id;
        std::vector<uint64_t> pointers;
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

    FileStorageConfig config_;

    /**
     * @brief Releases buffer associated with a specific batch_id.
     * Called by remote client after transfer completion.
     * @param batch_id The unique identifier of the batch to release
     * @return true if batch was found and released, false otherwise
     */
    bool ReleaseBuffer(uint64_t batch_id);

    tl::expected<LocalDiskReadLease, ErrorCode> AcquireDiskRead(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);
    bool CompleteDiskRead(const UUID& id);
    tl::expected<void, ErrorCode> ReadDiskLease(
        const LocalDiskReadLease& lease,
        const std::vector<std::vector<Slice>>& destinations);
    void UnregisterGdsBuffer(void* buffer, size_t size);
    uint64_t GetGdsStagedReadCount() const;

    // ── GDS two-phase commit (Part B: normal-mode + GDS) ──

    // store_service side: allocate offsets for vLLM DMA writes.
    tl::expected<BatchReserveOffloadSpaceResponse, ErrorCode>
    BatchReserveOffloadSpace(const std::vector<std::string>& keys,
                             const std::vector<uint64_t>& value_sizes);

    // store_service side: clear dirty_ flags after vLLM DMA completes.
    tl::expected<void, ErrorCode> BatchCompleteOffloadSpace(
        const std::vector<std::string>& keys);

    // Return the absolute path to the data file, for vLLM to open()
    // and register for cuFile DMA.
    std::string GetDataFilePath() const;

    // Write raw record data at a pre-allocated offset (from
    // store_service s BatchReserveOffloadSpace RPC). Used by vLLM
    // in normal-mode + GDS to DMA-write into the shared file.
    tl::expected<void, ErrorCode> WriteAtOffset(
        const std::string& key, const std::vector<Slice>& slices,
        uint64_t offset);

    // ── Direct GPU offload (standalone-mode GDS) ──

    tl::expected<size_t, ErrorCode> DirectGdsOffload(
        const std::vector<std::string>& keys,
        const std::vector<std::vector<Slice>>& slices_per_key,
        const std::string& tenant_id,
        std::shared_ptr<std::promise<bool>> notify_barrier = nullptr);

    bool IsGdsEnabled() const {
        return storage_backend_->SupportsGds() &&
               storage_backend_->IsGdsEnabled();
    }

    tl::expected<void, ErrorCode> DirectGdsBatchLoad(
        std::unordered_map<std::string, Slice>& batch_object);

    // Multi-fragment variant: each key's value is read into the given
    // slices consecutively (per-layer GPU buffers).  Requires the
    // OffsetAllocator backend.
    tl::expected<void, ErrorCode> DirectGdsBatchLoadMulti(
        std::unordered_map<std::string, std::vector<Slice>>& batch_object);

   private:
    bool gds_read_staging_ = false;
    mutable std::mutex gds_stager_mutex_;
    std::unique_ptr<GdsReadStager> gds_stager_;
    std::mutex disk_read_mutex_;
    std::map<UUID, OffsetAllocatorStorageBackend::PinnedDiskRead> disk_reads_;
    uint64_t disk_read_bytes_ = 0;

    friend class FileStorageTest;
    friend class LocalDiskReadTest;
    friend class FileStoragePromotionTest;
    struct AllocatedBatch {
        uint64_t batch_id;
        std::vector<BufferHandle> handles;
        std::unordered_map<std::string, Slice> slices;
        std::chrono::steady_clock::time_point lease_timeout;
        std::vector<uint64_t> pointers;
        uint64_t total_size;

        AllocatedBatch() : batch_id(0), total_size(0) {}
        AllocatedBatch(AllocatedBatch&&) = default;
        AllocatedBatch& operator=(AllocatedBatch&&) = default;

        AllocatedBatch(const AllocatedBatch&) = delete;
        AllocatedBatch& operator=(const AllocatedBatch&) = delete;

        ~AllocatedBatch() = default;
    };

    /**
     * @brief Offload object data and metadata.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> OffloadObjects(
        const std::vector<OffloadTaskItem>& offloading_objects);

    /**
     * @brief Performs a heartbeat operation for the FileStorage component.
     * 1. Sends object status (e.g., access frequency, size) to the master via
     * client.
     * 2. Receives feedback on which objects should be offloaded.
     * 3. Triggers asynchronous offloading of pending objects.
     * 4. If offload work was returned, pulls and processes any pending L2->L1
     *    promotion tasks queued by the master (mirror of step 1+2 in the
     *    reverse direction).
     * 5. Runs proactive local-disk watermark eviction.
     * @return tl::expected<void, ErrorCode> indicating operation status.
     */
    tl::expected<void, ErrorCode> Heartbeat();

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

    tl::expected<bool, ErrorCode> IsEnableOffloading();

    tl::expected<void, ErrorCode> RunDiskWatermarkEviction();

    tl::expected<void, ErrorCode> NotifyEvictedDiskReplicas(
        const std::vector<std::string>& evicted_keys);

    tl::expected<void, ErrorCode> BatchLoad(
        std::unordered_map<std::string, Slice>& batch_object);

    tl::expected<void, ErrorCode> BatchQuerySegmentSlices(
        const std::vector<std::string>& keys, const std::string& tenant_id,
        std::unordered_map<std::string, std::vector<Slice>>& batched_slices);

    tl::expected<void, ErrorCode> RegisterLocalMemory();

    tl::expected<std::shared_ptr<AllocatedBatch>, ErrorCode> AllocateBatch(
        const std::vector<std::string>& keys,
        const std::vector<int64_t>& sizes);

    void ClientBufferGCThreadFunc();

    /**
     * @brief Re-registers all offloaded objects with the master.
     * Called after master restart recovery to sync SSD object metadata.
     * This is the same logic as the ScanMeta step in Init().
     */
    tl::expected<void, ErrorCode> ReRegisterOffloadedObjects();

    std::shared_ptr<Client> client_;
    SsdMetric* ssd_metric_{nullptr};

    // Serialises DirectGdsOffload -> BatchOffload: the backend assumes
    // single-threaded access (see storage_backend.cpp SINGLE-WRITER).
    std::mutex gds_offload_mutex_;
    std::string local_rpc_addr_;
    // Pinned host memory pool for GPU D2H staging in OffloadObjects
    std::unique_ptr<PinnedBufferPool> pinned_buffer_pool_;
    std::shared_ptr<StorageBackendInterface> storage_backend_;
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator_;
    mutable Mutex client_buffer_mutex_;
    std::unordered_map<uint64_t, std::shared_ptr<AllocatedBatch>> GUARDED_BY(
        client_buffer_mutex_) client_buffer_allocated_batches_;
    std::atomic<uint64_t> next_batch_id_{1};

    mutable Mutex offloading_mutex_;
    bool GUARDED_BY(offloading_mutex_) enable_offloading_;
    std::atomic<bool> heartbeat_running_;
    std::thread heartbeat_thread_;
    std::atomic<bool> client_buffer_gc_running_;
    std::thread client_buffer_gc_thread_;
    std::future<void> rescan_future_;
    std::atomic<bool> metadata_resync_pending_{false};
};

}  // namespace mooncake
