#include "gds_storage.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <limits>

#include <glog/logging.h>

#include "random.h"

namespace mooncake {

GdsStorageManager::Reservation::Reservation(GdsStorageManager* manager,
                                            PendingQueue queue_node,
                                            GdsDescriptor descriptor)
    : manager_(manager),
      queue_node_(std::move(queue_node)),
      descriptor_(std::move(descriptor)) {}

GdsStorageManager::Reservation::~Reservation() { Reset(); }

GdsStorageManager::Reservation::Reservation(Reservation&& other) noexcept
    : manager_(other.manager_),
      queue_node_(std::move(other.queue_node_)),
      descriptor_(std::move(other.descriptor_)) {
    other.manager_ = nullptr;
}

GdsStorageManager::Reservation& GdsStorageManager::Reservation::operator=(
    Reservation&& other) noexcept {
    if (this == &other) {
        return *this;
    }
    Reset();
    manager_ = other.manager_;
    queue_node_ = std::move(other.queue_node_);
    descriptor_ = std::move(other.descriptor_);
    other.manager_ = nullptr;
    return *this;
}

void GdsStorageManager::Reservation::Reset() {
    if (manager_) {
        manager_->Preserve(*this);
    }
}

GdsStorageManager::GdsStorageManager(TransferEngine& engine,
                                     UUID owner_client_id)
    : engine_(engine), owner_client_id_(owner_client_id) {}

GdsStorageManager::~GdsStorageManager() {
    if (segment_handle_ != static_cast<SegmentHandle>(-1)) {
        const int rc = engine_.closeSegment(segment_handle_);
        if (rc != 0) {
            LOG(WARNING) << "Failed to close file offload segment, rc=" << rc;
        }
    }
}

tl::expected<uint64_t, ErrorCode> GdsStorageManager::AlignSize(uint64_t size) {
    if (size == 0 ||
        size > std::numeric_limits<uint64_t>::max() - (kAlignment - 1)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return (size + kAlignment - 1) & ~(uint64_t{kAlignment} - 1);
}

tl::expected<void, ErrorCode> GdsStorageManager::Init(
    const std::string& file_path, uint64_t capacity,
    const std::string& transport, uint64_t pending_limit_bytes) {
    if (transport != "gds") {
        LOG(ERROR) << "Unsupported file offload transport: " << transport;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const bool has_gds = engine_.isUsingTent() && engine_.hasTransport("gds");
    if (!has_gds) {
        LOG(ERROR) << "GDS offload requires an active Tent GDS transport";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (engine_.hasTransport("io_uring")) {
        LOG(ERROR)
            << "GDS offload requires Tent file fallback transports to be "
               "disabled";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return InitFile(file_path, capacity, pending_limit_bytes,
                    freshRandomNonzeroUint64,
                    [](TransferEngine& engine, const std::string& segment) {
                        return engine.openSegment(segment);
                    });
}

tl::expected<void, ErrorCode> GdsStorageManager::InitFile(
    const std::string& file_path, uint64_t capacity,
    uint64_t pending_limit_bytes, uint64_t (*new_generation)(),
    SegmentHandle (*open_segment)(TransferEngine&, const std::string&)) {
    namespace fs = std::filesystem;
    if (segment_handle_ != static_cast<SegmentHandle>(-1)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const fs::path path(file_path);
    if (file_path.empty() || !path.is_absolute() || capacity == 0) {
        LOG(ERROR) << "File offload requires an absolute file path and a "
                      "non-zero capacity";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const fs::path parent = path.parent_path();
    if (parent.empty() || !fs::exists(parent) || !fs::is_directory(parent)) {
        LOG(ERROR) << "File offload parent directory does not exist: "
                   << parent.string();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    uint64_t generation;
    try {
        generation = new_generation();
    } catch (const std::exception& error) {
        LOG(ERROR) << "Cannot generate a GDS file generation: " << error.what();
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const int fd =
        ::open(file_path.c_str(), O_CLOEXEC | O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) {
        LOG(ERROR) << "Failed to create file offload backing file " << file_path
                   << ": " << std::strerror(errno);
        return tl::unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    int preallocate_rc = ::fallocate(fd, 0, 0, capacity);
    if (preallocate_rc != 0) {
        preallocate_rc = ::ftruncate(fd, capacity);
    }
    const int saved_errno = errno;
    ::close(fd);
    if (preallocate_rc != 0) {
        LOG(ERROR) << "Failed to preallocate file offload backing file "
                   << file_path << ": " << std::strerror(saved_errno);
        return tl::unexpected(ErrorCode::FILE_WRITE_FAIL);
    }

    allocator_ = offset_allocator::OffsetAllocator::create(0, capacity);
    if (!allocator_) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const std::string segment_name = "file://" + file_path;
    const SegmentHandle segment = open_segment(engine_, segment_name);
    if (segment == static_cast<SegmentHandle>(-1)) {
        LOG(ERROR) << "Failed to open Tent file offload segment "
                   << segment_name;
        allocator_.reset();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    generation_ = generation;
    storage_id_ = std::to_string(owner_client_id_.first) + "-" +
                  std::to_string(owner_client_id_.second);
    file_path_ = file_path;
    capacity_ = capacity;
    stats_.pending_limit_bytes = pending_limit_bytes == 0
                                     ? capacity
                                     : std::min(capacity, pending_limit_bytes);
    segment_handle_ = segment;
    LOG(INFO) << "Initialized GDS file offload, path=" << file_path_
              << ", capacity=" << capacity_;
    return {};
}

void GdsStorageManager::SetWriteEpoch(std::optional<UUID> epoch) {
    std::lock_guard<std::mutex> lock(mutex_);
    write_epoch_ = std::move(epoch);
}

uint64_t GdsStorageManager::StartFloor(const UUID& epoch) const {
    const auto first = active_starts_.lower_bound({epoch, 0});
    if (first != active_starts_.end() && first->first == epoch) {
        return first->second - 1;
    }
    return next_allocation_id_ - 1;
}

std::pair<UUID, uint64_t> GdsStorageManager::GetStartFloor() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!write_epoch_) return {};
    return {*write_epoch_, StartFloor(*write_epoch_)};
}

void GdsStorageManager::FinishStart(const GdsDescriptor& descriptor) {
    if (const auto& token = descriptor.write_token) {
        active_starts_.erase({token->epoch, token->allocation_id});
    }
}

uint64_t GdsStorageManager::ChargedBytes() const {
    // The allocator accounts for the handle until its last read lease drops.
    return allocator_
               ? allocator_->get_metrics().allocated_size_ - confirmed_bytes_
               : 0;
}

tl::expected<GdsStorageManager::Reservation, ErrorCode>
GdsStorageManager::Reserve(const std::string& key, uint64_t value_size) {
    auto aligned = AlignSize(value_size);
    if (!aligned) return tl::unexpected(aligned.error());

    std::lock_guard<std::mutex> lock(mutex_);
    if (!allocator_) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (auto it = entries_.find(key); it != entries_.end()) {
        return tl::unexpected(it->second.state == State::Confirmed
                                  ? ErrorCode::OBJECT_ALREADY_EXISTS
                                  : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // The allocator rounds aligned requests up to a size bin. Charge exactly
    // what the physical allocation consumes, including this rounding.
    const auto bytes = allocator_->normalizedAllocationSize(*aligned);
    if (bytes == 0 || bytes > capacity_) {
        ++stats_.allocation_failures;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    if (bytes > stats_.pending_limit_bytes - ChargedBytes()) {
        ++stats_.quota_rejections;
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (write_epoch_ && next_allocation_id_ == 0) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto allocation = allocator_->allocate(bytes);
    if (!allocation) {
        ++stats_.allocation_failures;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    if (allocation->address() % kAlignment != 0) {
        LOG(ERROR) << "GDS allocator returned an unaligned extent";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    GdsDescriptor descriptor{owner_client_id_,      storage_id_, generation_,
                             allocation->address(), value_size,  bytes};
    if (write_epoch_) {
        const auto floor = StartFloor(*write_epoch_);
        descriptor.write_token =
            GdsWriteToken{*write_epoch_, next_allocation_id_++, floor};
    }
    auto handle = std::make_shared<offset_allocator::OffsetAllocationHandle>(
        std::move(*allocation));
    PendingQueue queue_node{key};
    entries_.emplace(key, Entry{descriptor, std::move(handle)});
    if (const auto& token = descriptor.write_token) {
        try {
            active_starts_.emplace(token->epoch, token->allocation_id);
        } catch (...) {
            entries_.erase(key);
            throw;
        }
    }
    return Reservation(this, std::move(queue_node), std::move(descriptor));
}

GdsStorageManager::Entry* GdsStorageManager::FindReservation(
    const Reservation& reservation) {
    if (reservation.manager_ != this) return nullptr;
    const auto it = entries_.find(reservation.queue_node_.front());
    if (it == entries_.end() ||
        it->second.descriptor != reservation.descriptor_)
        return nullptr;
    return &it->second;
}

void GdsStorageManager::Expose(Reservation& reservation) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (auto* entry = FindReservation(reservation);
        entry && entry->state == State::Reserved) {
        entry->state = State::Exposed;
    }
}

tl::expected<void, ErrorCode> GdsStorageManager::Commit(
    Reservation& reservation) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto* entry = FindReservation(reservation);
    if (!entry || entry->state != State::Exposed) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    entry->data_ready = true;
    return {};
}

void GdsStorageManager::Confirm(Reservation& reservation) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto* entry = FindReservation(reservation);
    if (entry && entry->state == State::Exposed && entry->data_ready) {
        FinishStart(entry->descriptor);
        entry->state = State::Confirmed;
        confirmed_bytes_ += entry->descriptor.allocated_size;
        reservation.manager_ = nullptr;
    }
}

void GdsStorageManager::Release(Reservation& reservation) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (FindReservation(reservation)) {
        FinishStart(reservation.descriptor_);
        entries_.erase(reservation.queue_node_.front());
        reservation.manager_ = nullptr;
    }
}

void GdsStorageManager::Preserve(Reservation& reservation) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto* entry = FindReservation(reservation);
    if (!entry) return;
    FinishStart(entry->descriptor);
    if (entry->state == State::Exposed) {
        entry->queue_position = reservation.queue_node_.begin();
        pending_.splice(pending_.end(), reservation.queue_node_);
        entry->pending_since = std::chrono::steady_clock::now();
        entry->state = State::Pending;
        stats_.pending_bytes += entry->descriptor.allocated_size;
    } else if (entry->state == State::Reserved) {
        entries_.erase(reservation.queue_node_.front());
    }
    reservation.manager_ = nullptr;
}

std::vector<GdsStorageManager::Pending> GdsStorageManager::SnapshotPending(
    size_t limit) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto count = std::min(limit, pending_.size());
    std::vector<Pending> snapshot;
    snapshot.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        if (next_pending_ == pending_.end()) next_pending_ = pending_.begin();
        const auto& key = *next_pending_++;
        const auto& entry = entries_.at(key);
        // Legacy descriptors can alias a later allocation at the same offset.
        if (entry.descriptor.write_token) {
            snapshot.push_back({key, entry.descriptor, entry.data_ready});
        }
    }
    return snapshot;
}

bool GdsStorageManager::ResolvePending(const std::string& key,
                                       const GdsDescriptor& descriptor,
                                       bool committed) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = entries_.find(key);
    if (!descriptor.write_token || it == entries_.end()) return false;
    auto& entry = it->second;
    if (entry.state != State::Pending || entry.descriptor != descriptor ||
        (committed && !entry.data_ready)) {
        return false;
    }
    if (next_pending_ == entry.queue_position) ++next_pending_;
    pending_.erase(entry.queue_position);
    stats_.pending_bytes -= descriptor.allocated_size;
    if (committed) {
        entry.state = State::Confirmed;
        confirmed_bytes_ += descriptor.allocated_size;
        ++stats_.reconciled_committed;
    } else {
        entries_.erase(it);
        ++stats_.reconciled_released;
    }
    return true;
}

GdsStorageManager::Stats GdsStorageManager::GetStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    Stats snapshot = stats_;
    snapshot.charged_bytes = ChargedBytes();
    snapshot.pending_count = pending_.size();
    if (!pending_.empty()) {
        const auto age = std::chrono::steady_clock::now() -
                         entries_.at(pending_.front()).pending_since;
        snapshot.oldest_pending_age_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(age).count();
    }
    return snapshot;
}

bool GdsStorageManager::MatchesStorage(const GdsDescriptor& descriptor) const {
    return descriptor.owner_client_id == owner_client_id_ &&
           descriptor.storage_id == storage_id_ &&
           descriptor.storage_generation == generation_;
}

tl::expected<GdsStorageManager::ReadLease, ErrorCode>
GdsStorageManager::AcquireRead(const std::string& key,
                               const GdsDescriptor& expected_descriptor) {
    if (!MatchesStorage(expected_descriptor)) {
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = entries_.find(key);
    if (it == entries_.end() || !it->second.data_ready ||
        it->second.descriptor != expected_descriptor) {
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    return ReadLease(it->second.allocation);
}

}  // namespace mooncake
