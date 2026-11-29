#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "offset_allocator/offset_allocator.h"
#include "replica.h"
#include "transfer_engine.h"
#include "types.h"

namespace mooncake {

class GdsStorageManager {
    using PendingQueue = std::list<std::string>;

   public:
    static constexpr size_t kAlignment = 4096;

    struct Pending {
        std::string key;
        GdsDescriptor descriptor;
        bool data_ready;
    };

    struct Stats {
        uint64_t pending_count{};
        uint64_t pending_bytes{};
        uint64_t oldest_pending_age_ms{};
        // Includes active writes, pending reconciliation, and retired read
        // leases.
        uint64_t charged_bytes{};
        uint64_t pending_limit_bytes{};
        uint64_t quota_rejections{};
        uint64_t allocation_failures{};
        uint64_t reconciled_committed{};
        uint64_t reconciled_released{};
    };

    class ReadLease {
       public:
        ReadLease() = default;

        ReadLease(const ReadLease&) = delete;
        ReadLease& operator=(const ReadLease&) = delete;
        ReadLease(ReadLease&&) noexcept = default;
        ReadLease& operator=(ReadLease&&) noexcept = default;

        bool valid() const { return allocation_ != nullptr; }

       private:
        friend class GdsStorageManager;
        explicit ReadLease(
            std::shared_ptr<offset_allocator::OffsetAllocationHandle>
                allocation)
            : allocation_(std::move(allocation)) {}

        std::shared_ptr<offset_allocator::OffsetAllocationHandle> allocation_;
    };

    class Reservation {
       public:
        Reservation() = default;
        ~Reservation();

        Reservation(const Reservation&) = delete;
        Reservation& operator=(const Reservation&) = delete;
        Reservation(Reservation&& other) noexcept;
        Reservation& operator=(Reservation&& other) noexcept;

        const GdsDescriptor& descriptor() const { return descriptor_; }
        bool valid() const { return manager_ != nullptr; }

       private:
        friend class GdsStorageManager;
        Reservation(GdsStorageManager* manager, PendingQueue queue_node,
                    GdsDescriptor descriptor);

        void Reset();

        GdsStorageManager* manager_{nullptr};
        // Preallocate the queue node before any RPC. Losing a reply must not
        // require allocating memory from a reservation destructor.
        PendingQueue queue_node_;
        GdsDescriptor descriptor_{};
    };

    GdsStorageManager(TransferEngine& engine, UUID owner_client_id);
    ~GdsStorageManager();

    GdsStorageManager(const GdsStorageManager&) = delete;
    GdsStorageManager& operator=(const GdsStorageManager&) = delete;

    tl::expected<void, ErrorCode> Init(const std::string& file_path,
                                       uint64_t capacity,
                                       const std::string& transport = "gds",
                                       uint64_t pending_limit_bytes = 0);
    void SetWriteEpoch(std::optional<UUID> epoch);
    // All first Start requests through this allocation ID have either
    // completed locally or entered reconciliation. Only valid for this epoch.
    std::pair<UUID, uint64_t> GetStartFloor() const;
    tl::expected<Reservation, ErrorCode> Reserve(const std::string& key,
                                                 uint64_t value_size);
    // Call before sending a descriptor to the master. From this point an
    // abandoned reservation must survive until the master proves its fate.
    void Expose(Reservation& reservation);
    // Written bytes can be read as soon as the master starts publishing them,
    // even if its End reply has not arrived at the client yet.
    tl::expected<void, ErrorCode> Commit(Reservation& reservation);
    void Confirm(Reservation& reservation);
    void Release(Reservation& reservation);
    void Preserve(Reservation& reservation);
    std::vector<Pending> SnapshotPending(size_t limit);
    bool ResolvePending(const std::string& key, const GdsDescriptor& descriptor,
                        bool committed);
    Stats GetStats() const;
    tl::expected<ReadLease, ErrorCode> AcquireRead(
        const std::string& key, const GdsDescriptor& expected_descriptor);

    bool MatchesStorage(const GdsDescriptor& descriptor) const;

    SegmentHandle segment_handle() const { return segment_handle_; }
    const std::string& storage_id() const { return storage_id_; }
    uint64_t generation() const { return generation_; }
    const std::string& file_path() const { return file_path_; }

   private:
    friend class GdsStorageTest;
    enum class State { Reserved, Exposed, Pending, Confirmed };
    struct Entry {
        GdsDescriptor descriptor;
        std::shared_ptr<offset_allocator::OffsetAllocationHandle> allocation;
        State state{State::Reserved};
        bool data_ready{false};
        std::chrono::steady_clock::time_point pending_since{};
        PendingQueue::iterator queue_position{};
    };

    static tl::expected<uint64_t, ErrorCode> AlignSize(uint64_t size);
    tl::expected<void, ErrorCode> InitFile(
        const std::string& file_path, uint64_t capacity,
        uint64_t pending_limit_bytes, uint64_t (*new_generation)(),
        SegmentHandle (*open_segment)(TransferEngine&, const std::string&));
    Entry* FindReservation(const Reservation& reservation);
    uint64_t StartFloor(const UUID& epoch) const;
    void FinishStart(const GdsDescriptor& descriptor);
    uint64_t ChargedBytes() const;

    TransferEngine& engine_;
    UUID owner_client_id_;
    std::string file_path_;
    std::string storage_id_;
    uint64_t generation_{0};
    uint64_t capacity_{0};
    SegmentHandle segment_handle_{static_cast<SegmentHandle>(-1)};
    std::shared_ptr<offset_allocator::OffsetAllocator> allocator_;

    mutable std::mutex mutex_;
    std::optional<UUID> write_epoch_;
    uint64_t next_allocation_id_{1};
    std::set<std::pair<UUID, uint64_t>> active_starts_;
    uint64_t confirmed_bytes_{0};
    Stats stats_;
    std::unordered_map<std::string, Entry> entries_;
    PendingQueue pending_;
    PendingQueue::iterator next_pending_{pending_.end()};
};

}  // namespace mooncake
