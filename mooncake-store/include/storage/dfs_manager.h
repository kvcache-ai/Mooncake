#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <thread>

#include <ylt/util/tl/expected.hpp>

#include "replica.h"
#include "segment/usage.h"
#include "storage/storage_eviction_host.h"
#include "types.h"

namespace mooncake {

struct DistributedStorageConfig;
class DfsAllocatorInterface;
class ImmutableBucketAllocator;
class ShardAllocator;

// Owns filesystem DFS allocators (shard / immutable-bucket), closed-loop
// periodic eviction, and single-flight bucket exhaustion recovery. Holds zero
// KVCS state and stops its maintenance thread on Stop().
class DfsManager final {
   public:
    DfsManager();
    ~DfsManager();

    // The view follows the manager across allocator resets. Only these two
    // operations are available to the shard admin RPCs.
    class ShardView {
       public:
        ShardView(const ShardView&) = delete;
        ShardView& operator=(const ShardView&) = delete;
        [[nodiscard]] tl::expected<int, ErrorCode> GetShardCount() const;
        [[nodiscard]] tl::expected<int, ErrorCode> ExpandShards(
            int target_count);

       private:
        friend class DfsManager;
        ShardView() = default;
        ShardAllocator* allocator_ = nullptr;  // Owned by DfsManager.
    };
    ShardView shards;

    DfsManager(const DfsManager&) = delete;
    DfsManager& operator=(const DfsManager&) = delete;

    // Lifetime: `host` references must stay alive until Stop() / Reset()
    // completes.
    [[nodiscard]] tl::expected<void, ErrorCode> Init(
        const DistributedStorageConfig& config, StorageEvictionHost host);

    void Start();
    void RequestStop();
    void Stop();

    [[nodiscard]] bool IsEnabled() const noexcept {
        return allocator_ != nullptr;
    }
    [[nodiscard]] bool UsesImmutableBuckets() const noexcept {
        return bucket_allocator_ != nullptr;
    }

    struct AllocateError {
        ErrorCode code{ErrorCode::OK};
        // Set when immutable-bucket allocation fails with NO_AVAILABLE_HANDLE
        // so the caller can release key locks and invoke
        // TryReclaimOnExhaustion().
        std::optional<uint64_t> exhaustion_epoch;

        constexpr AllocateError(
            ErrorCode c, std::optional<uint64_t> epoch = std::nullopt) noexcept
            : code(c), exhaustion_epoch(epoch) {}
    };

    // Mode-agnostic allocation/lifecycle primitives. In bucket mode, populates
    // AllocateError::exhaustion_epoch on NO_AVAILABLE_HANDLE so the caller can
    // release key locks and invoke TryReclaimOnExhaustion().
    [[nodiscard]] tl::expected<DistributedFSDescriptor, AllocateError> Allocate(
        const std::string& key, uint64_t size);
    [[nodiscard]] tl::expected<void, ErrorCode> CommitPendingReplicas(
        const std::string& key, std::span<const Replica> replicas);
    void FreeReplicas(const std::string& key,
                      std::span<const Replica> replicas);
    void TouchReplicas(const std::string& key,
                       std::span<const Replica::Descriptor> replicas);
    void Touch(const std::string& key, const DistributedFSDescriptor& desc);
    [[nodiscard]] DfsUsageSnapshot Usage() const;

    // Called ONLY after releasing key locks on bucket NO_AVAILABLE_HANDLE.
    // Uses recovery_mutex_ + reclaim_epoch_ single-flight so concurrent writers
    // share one evicted bucket without serializing Allocate retries under
    // recovery_mutex_.
    [[nodiscard]] bool TryReclaimOnExhaustion(uint64_t observed_epoch);

    // Test-only helpers.
    void RunEvictionForTesting();
    [[nodiscard]] size_t BucketRecoveryWaitersForTesting() const noexcept {
        return bucket_recovery_waiters_.load(std::memory_order_relaxed);
    }

   private:
    void Reset() noexcept;
    void RunEviction();
    void RunShardEviction();
    bool ReclaimBuckets(std::optional<uint64_t> observed_epoch);
    bool RunBucketEvictionInternal(bool force_one);
    void ThreadFunc();

    StorageEvictionHost host_;
    std::unique_ptr<DfsAllocatorInterface> allocator_;
    ImmutableBucketAllocator* bucket_allocator_{nullptr};

    // Serializes whole-bucket exhaustion recovery across concurrent writers.
    std::mutex recovery_mutex_;
    std::condition_variable recovery_done_;
    bool recovering_{false};  // protected by recovery_mutex_
    std::atomic<uint64_t> reclaim_epoch_{0};
    std::atomic<size_t> bucket_recovery_waiters_{0};

    std::mutex thread_mutex_;
    std::condition_variable thread_cv_;
    std::thread maintenance_thread_;
    bool running_{false};
};

}  // namespace mooncake
