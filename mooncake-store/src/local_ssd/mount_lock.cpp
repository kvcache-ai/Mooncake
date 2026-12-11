#include "local_ssd/mount_lock.h"

#include <utility>

namespace mooncake {

LocalSsdMountLock::SharedGuard::SharedGuard(const LocalSsdMountLock* owner,
                                            const UUID& client_id,
                                            std::shared_ptr<Entry> entry)
    : owner_(owner),
      client_id_(client_id),
      entry_(std::move(entry)),
      lock_(entry_->mutex) {}

LocalSsdMountLock::SharedGuard& LocalSsdMountLock::SharedGuard::operator=(
    SharedGuard&& other) noexcept {
    if (this != &other) {
        if (lock_.owns_lock()) {
            lock_.unlock();
        }
        if (owner_ && entry_) {
            owner_->ReleaseEntry(client_id_, std::move(entry_));
        }
        owner_ = std::exchange(other.owner_, nullptr);
        client_id_ = other.client_id_;
        entry_ = std::move(other.entry_);
        lock_ = std::move(other.lock_);
    }
    return *this;
}

LocalSsdMountLock::SharedGuard::~SharedGuard() {
    // Release the per-client lock before acquiring map_mutex_ to reclaim.
    if (lock_.owns_lock()) {
        lock_.unlock();
    }
    if (owner_ && entry_) {
        owner_->ReleaseEntry(client_id_, std::move(entry_));
    }
}

LocalSsdMountLock::ExclusiveGuard::ExclusiveGuard(
    const LocalSsdMountLock* owner, const UUID& client_id,
    std::shared_ptr<Entry> entry)
    : owner_(owner),
      client_id_(client_id),
      entry_(std::move(entry)),
      lock_(entry_->mutex) {}

LocalSsdMountLock::ExclusiveGuard& LocalSsdMountLock::ExclusiveGuard::operator=(
    ExclusiveGuard&& other) noexcept {
    if (this != &other) {
        if (lock_.owns_lock()) {
            lock_.unlock();
        }
        if (owner_ && entry_) {
            owner_->ReleaseEntry(client_id_, std::move(entry_));
        }
        owner_ = std::exchange(other.owner_, nullptr);
        client_id_ = other.client_id_;
        entry_ = std::move(other.entry_);
        lock_ = std::move(other.lock_);
    }
    return *this;
}

LocalSsdMountLock::ExclusiveGuard::~ExclusiveGuard() {
    if (lock_.owns_lock()) {
        lock_.unlock();
    }
    if (owner_ && entry_) {
        owner_->ReleaseEntry(client_id_, std::move(entry_));
    }
}

LocalSsdMountLock::SharedGuard LocalSsdMountLock::LockShared(
    const UUID& client_id) const {
    return SharedGuard(this, client_id, AcquireEntry(client_id));
}

LocalSsdMountLock::ExclusiveGuard LocalSsdMountLock::LockExclusive(
    const UUID& client_id) const {
    return ExclusiveGuard(this, client_id, AcquireEntry(client_id));
}

size_t LocalSsdMountLock::EntryCountForTesting() const {
    std::lock_guard<std::mutex> lock(map_mutex_);
    return entries_.size();
}

std::shared_ptr<LocalSsdMountLock::Entry> LocalSsdMountLock::AcquireEntry(
    const UUID& client_id) const {
    std::lock_guard<std::mutex> lock(map_mutex_);
    auto& entry = entries_[client_id];
    if (!entry) {
        entry = std::make_shared<Entry>();
    }
    return entry;
}

void LocalSsdMountLock::ReleaseEntry(const UUID& client_id,
                                     std::shared_ptr<Entry> entry) const {
    std::lock_guard<std::mutex> lock(map_mutex_);
    auto it = entries_.find(client_id);
    if (it != entries_.end() && it->second == entry &&
        it->second.use_count() == 2) {
        // Erase while `entry` keeps the mutex alive until after map_mutex_
        // drops.
        entries_.erase(it);
    }
    entry.reset();
}

}  // namespace mooncake
