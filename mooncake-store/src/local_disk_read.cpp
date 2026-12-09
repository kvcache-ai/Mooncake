#include "file_storage.h"
#include "gds/gds_read_stager.h"
#include "utils.h"

#include <sys/stat.h>

namespace mooncake {

tl::expected<OffsetAllocatorStorageBackend::PinnedDiskRead, ErrorCode>
OffsetAllocatorStorageBackend::PinDiskRead(const std::vector<std::string>& keys,
                                           const std::vector<int64_t>& sizes) {
    SharedMutexLocker lifecycle(&read_lifecycle_mutex_, shared_lock);
    if (!initialized_ || !data_file_ || file_storage_config_.gds_client_only ||
        LocalHostBootId().empty()) {
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    if (keys.empty() || keys.size() != sizes.size() || keys.size() > 4096) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    struct Pins {
        std::shared_ptr<StorageFile> file;
        std::vector<AllocationPtr> allocations;
    };
    auto pins = std::make_shared<Pins>();
    pins->file = data_file_;
    struct stat st{};
    if (::fstat(pins->file->descriptor(), &st) != 0 || !S_ISREG(st.st_mode)) {
        return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
    }
    PinnedDiskRead result;
    result.generation = read_generation_.load(std::memory_order_acquire);
    result.descriptor.host_boot_id = LocalHostBootId();
    result.descriptor.device = st.st_dev;
    result.descriptor.inode = st.st_ino;
    result.descriptor.records.reserve(keys.size());
    pins->allocations.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        auto& shard = shards_[ShardForKey(keys[i])];
        SharedMutexLocker lock(&shard.mutex, shared_lock);
        auto entry = shard.map.find(keys[i]);
        if (entry == shard.map.end()) {
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        const auto& value = entry->second;
        if (value.dirty_ || !value.allocation) {
            return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
        }
        if (sizes[i] < 0 ||
            static_cast<uint64_t>(sizes[i]) != value.value_size) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        pins->allocations.push_back(value.allocation);
        result.bytes += value.total_size;
        result.descriptor.records.push_back(
            {keys[i], value.offset, value.value_size});
    }
    result.retention = std::move(pins);
    return result;
}

tl::expected<void, ErrorCode> OffsetAllocatorStorageBackend::ReadDiskLease(
    const LocalDiskReadLease& lease,
    const std::vector<std::vector<Slice>>& destinations) {
    if (!file_storage_config_.enable_gds_read || !gds_ctx_ ||
        !gds_ctx_->enabled_ || lease.host_boot_id.empty() ||
        lease.host_boot_id != LocalHostBootId()) {
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    if (lease.records.size() != destinations.size() || lease.inode == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (GetEnvOr<bool>("MOONCAKE_GDS_READ_BATCH", false))
        return gds_ctx_->ReadRecordsBatch(lease, destinations);
    for (size_t i = 0; i < lease.records.size(); ++i) {
        const auto& record = lease.records[i];
        auto result =
            gds_ctx_->ReadRecord(record.key, destinations[i], record.offset,
                                 record.size, lease.device, lease.inode);
        if (!result) return result;
    }
    return {};
}

tl::expected<LocalDiskReadLease, ErrorCode> FileStorage::AcquireDiskRead(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    auto* backend =
        dynamic_cast<OffsetAllocatorStorageBackend*>(storage_backend_.get());
    if (!backend) return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    std::lock_guard lock(disk_read_mutex_);
    if (disk_reads_.size() >= config_.gds_read_max_leases) {
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    auto pinned = backend->PinDiskRead(keys, sizes);
    if (!pinned) return tl::make_unexpected(pinned.error());
    if (pinned->bytes > config_.gds_read_max_pinned_bytes ||
        disk_read_bytes_ > config_.gds_read_max_pinned_bytes - pinned->bytes) {
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    do {
        pinned->descriptor.id = generate_uuid();
    } while (disk_reads_.contains(pinned->descriptor.id));
    auto response = pinned->descriptor;
    disk_read_bytes_ += pinned->bytes;
    disk_reads_.emplace(response.id, std::move(*pinned));
    return response;
}

bool FileStorage::CompleteDiskRead(const UUID& id) {
    std::lock_guard lock(disk_read_mutex_);
    auto found = disk_reads_.find(id);
    if (found == disk_reads_.end()) return false;
    auto* backend =
        dynamic_cast<OffsetAllocatorStorageBackend*>(storage_backend_.get());
    const bool valid =
        backend && backend->IsReadGenerationCurrent(found->second.generation);
    disk_read_bytes_ -= found->second.bytes;
    disk_reads_.erase(found);
    return valid;
}

tl::expected<void, ErrorCode> FileStorage::ReadDiskLease(
    const LocalDiskReadLease& lease,
    const std::vector<std::vector<Slice>>& destinations) {
    auto* backend =
        dynamic_cast<OffsetAllocatorStorageBackend*>(storage_backend_.get());
    if (!backend) return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    if (gds_read_staging_) {
        if (!config_.enable_gds_read || !IsGdsEnabled())
            return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
        try {
            GdsReadStager* stager;
            {
                std::lock_guard lock(gds_stager_mutex_);
                if (!gds_stager_)
                    gds_stager_ = std::make_unique<GdsReadStager>(GetDataFilePath());
                stager = gds_stager_.get();
            }
            return stager->Read(lease, destinations);
        } catch (const std::exception& error) {
            LOG(ERROR) << "GDS staging unavailable: " << error.what();
            return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
        }
    }
    return backend->ReadDiskLease(lease, destinations);
}

uint64_t FileStorage::GetGdsStagedReadCount() const {
    std::lock_guard lock(gds_stager_mutex_);
    return gds_stager_ ? gds_stager_->completed_records() : 0;
}

void FileStorage::UnregisterGdsBuffer(void* buffer, size_t size) {
    auto* backend =
        dynamic_cast<OffsetAllocatorStorageBackend*>(storage_backend_.get());
    if (backend) backend->UnregisterGdsBuffer(buffer, size);
}

}  // namespace mooncake
