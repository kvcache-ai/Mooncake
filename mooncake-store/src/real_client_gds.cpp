#include "real_client.h"

#include "device/accelerator_registry.h"

namespace mooncake {

tl::expected<LocalDiskReadLease, ErrorCode> RealClient::acquire_local_disk_read(
    const std::vector<std::string>& keys, const std::vector<int64_t>& sizes) {
    if (!file_storage_)
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    return file_storage_->AcquireDiskRead(keys, sizes);
}

bool RealClient::complete_local_disk_read(const UUID& id) {
    return file_storage_ && file_storage_->CompleteDiskRead(id);
}

bool RealClient::try_local_disk_read(
    const std::string& owner, const std::vector<std::string>& keys,
    const std::vector<int64_t>& sizes,
    const std::vector<std::vector<Slice>>& destinations) {
    if (!file_storage_ || !file_storage_->config_.enable_gds_read ||
        !file_storage_->IsGdsEnabled() || keys.empty()) {
        return false;
    }
    // Host destinations retain the normal offload RPC path. Check every
    // fragment so a mixed batch cannot accidentally become a CPU file read.
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    for (const auto& slices : destinations) {
        for (const auto& slice : slices) {
            if (slice.size &&
                (!slice.ptr || !runtime.FindDeviceForPointer(slice.ptr))) {
                return false;
            }
        }
    }
    const bool local_owner = owner == local_rpc_addr;
    auto lease = local_owner ? file_storage_->AcquireDiskRead(keys, sizes)
                             : client_requester_->acquire_local_disk_read(
                                   owner, keys, sizes);
    if (!lease) {
        gds_read_fallback_count_.fetch_add(1, std::memory_order_relaxed);
        VLOG(1) << "GDS read fallback: owner could not pin records: "
                << lease.error();
        return false;
    }

    bool matches = lease->records.size() == keys.size();
    for (size_t i = 0; matches && i < keys.size(); ++i) {
        matches = lease->records[i].key == keys[i] && sizes[i] >= 0 &&
                  lease->records[i].size == static_cast<uint64_t>(sizes[i]);
    }
    auto read = matches ? file_storage_->ReadDiskLease(*lease, destinations)
                        : tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    // cuFileRead is synchronous. Release only after every submitted operation
    // has drained, including on short reads. A reset/restart or lost completion
    // acknowledgment invalidates the result; the caller must reload via RAM.
    auto completed =
        local_owner
            ? tl::expected<bool, ErrorCode>(
                  file_storage_->CompleteDiskRead(lease->id))
            : client_requester_->complete_local_disk_read(owner, lease->id);
    if (!read || !completed || !*completed) {
        gds_read_fallback_count_.fetch_add(1, std::memory_order_relaxed);
        VLOG(1) << "GDS read fallback: read_ok=" << read.has_value()
                << " owner_confirmed=" << (completed && *completed);
        return false;
    }
    int64_t bytes = 0;
    for (auto size : sizes) bytes += size;
    gds_read_count_.fetch_add(1, std::memory_order_relaxed);
    gds_read_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    return true;
}

}  // namespace mooncake
