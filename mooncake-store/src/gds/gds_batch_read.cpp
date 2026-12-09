// Local experimental direct cuFile batch reader. No application payload staging.
#include "gds/gds_context.h"
#include "gds/local_disk_read.h"
#include "utils.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <stdexcept>
#include <thread>
#include <unistd.h>

#ifdef USE_GDS_NVIDIA
#include <cufile.h>
#include "device/accelerator_registry.h"
#endif

namespace mooncake {
#ifdef USE_GDS_NVIDIA
struct GdsBatchState {
    struct Slot {
        CUfileBatchHandle_t handle = nullptr;
        std::vector<CUfileIOParams_t> params;
        std::vector<CUfileIOEvents_t> events;
        std::vector<bool> seen;
        unsigned submitted = 0, completed = 0;
    };
    unsigned entries;
    std::vector<Slot> slots;

    GdsBatchState(unsigned count, unsigned window) : entries(count), slots(window) {
        try {
            for (auto& slot : slots) {
                slot.params.resize(count);
                slot.events.resize(count);
                slot.seen.resize(count);
                auto status = cuFileBatchIOSetUp(&slot.handle, count);
                if (status.err != CU_FILE_SUCCESS)
                    throw std::runtime_error("cuFileBatchIOSetUp: " + std::to_string(status.err));
            }
        } catch (...) {
            for (auto& slot : slots)
                if (slot.handle) cuFileBatchIODestroy(slot.handle);
            throw;
        }
    }
    ~GdsBatchState() {
        // ReadRecordsBatch holds the lifecycle lock and drains every entry
        // before returning. Teardown cannot deregister active destinations.
        for (auto& slot : slots) {
            if (slot.submitted != slot.completed) std::abort();
            if (slot.handle) cuFileBatchIODestroy(slot.handle);
        }
    }
};
#endif

tl::expected<void, ErrorCode> GdsContext::ReadRecordsBatch(
    const LocalDiskReadLease& lease,
    const std::vector<std::vector<Slice>>& destinations) {
#ifdef USE_GDS_NVIDIA
    // Match the existing whole-GET FIFO staging baseline. Context/registration
    // lifetime stays protected until every batch has returned terminal events.
    GdsReadRequestQueue::Request turn(batch_read_queue_);
    turn.Wait();
    SharedMutexLocker io_lock(&io_mutex_);
    if (!enabled_ || !ops_ || !cu_file_handle_ || lease.records.empty() ||
        lease.records.size() != destinations.size() || lease.inode == 0 ||
        lease.host_boot_id.empty() || lease.host_boot_id != LocalHostBootId())
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    struct stat st{};
    if (fstat(gds_fd_, &st) || !S_ISREG(st.st_mode) ||
        static_cast<uint64_t>(st.st_dev) != lease.device ||
        static_cast<uint64_t>(st.st_ino) != lease.inode)
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);

    const unsigned entries = GetEnvOr<unsigned>("MOONCAKE_GDS_BATCH_ENTRIES", 64);
    // On this SDK, batch I/O at interior offsets of a whole-allocation
    // registration uses internal GPU bounce buffers. This opt-in experiment
    // reuses exact destination registrations and submits zero device offsets.
    // Registration/eviction stays under the I/O lifecycle lock. The final plan
    // validation below rejects any range invalidated while constructing it.
    const bool exact_registration =
        GetEnvOr<bool>("MOONCAKE_GDS_BATCH_EXACT_REGISTRATION", false);
    const unsigned window = GetEnvOr<unsigned>("MOONCAKE_GDS_BATCH_WINDOW", 2);
    if (!entries || entries > 1024 || !window || window > 32)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators(true);
    std::vector<CUfileIOParams_t> plan;
    std::vector<std::pair<uintptr_t, uintptr_t>> ranges;
    int device = -1;
    for (size_t i = 0; i < lease.records.size(); ++i) {
        const auto& record = lease.records[i];
        if (record.offset > static_cast<uint64_t>(std::numeric_limits<off_t>::max()))
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        char bytes[RecordHeader::SIZE];
        if (pread(gds_fd_, bytes, sizeof(bytes), record.offset) != sizeof(bytes))
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        const auto header = RecordHeader::ReadFrom(bytes);
        if ((header.flags & ~RecordHeader::kKnownFlags) ||
            header.value_len != record.size || header.key_len > 65536)
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        std::string key(header.key_len, '\0');
        if (pread(gds_fd_, key.data(), key.size(), record.offset + sizeof(bytes)) !=
                static_cast<ssize_t>(key.size()) || key != record.key)
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        const uint64_t payload = record.offset + RecordHeader::ValueOffsetInRecord(header.key_len);
        if (payload < record.offset || payload > static_cast<uint64_t>(st.st_size) ||
            record.size > static_cast<uint64_t>(st.st_size) - payload)
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        size_t offset = 0;
        for (const auto& slice : destinations[i]) {
            if (slice.size > record.size - offset || (slice.size && !slice.ptr))
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            if (!slice.size) continue;
            device::PointerInfo info;
            const auto* accelerator = runtime.FindDeviceForPointer(slice.ptr, &info);
            if (!accelerator || (device >= 0 && device != info.device_id))
                return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
            device = info.device_id;
            accelerator->SetContext(device);
            // Explicit registration is required for this experiment. A failed
            // registration takes the ordinary fallback before any submission.
            if (!EnsureBufferRegisteredLocked(slice.ptr, slice.size,
                                               exact_registration))
                return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
            auto extent = registered_buffers_.upper_bound(slice.ptr);
            if (extent == registered_buffers_.begin())
                return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
            --extent;
            uintptr_t address = reinterpret_cast<uintptr_t>(slice.ptr);
            uintptr_t base = reinterpret_cast<uintptr_t>(extent->first);
            if (address < base || address - base > extent->second.size ||
                slice.size > extent->second.size - (address - base) ||
                slice.size > std::numeric_limits<uintptr_t>::max() - address)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            CUfileIOParams_t entry{};
            entry.mode = CUFILE_BATCH;
            entry.opcode = CUFILE_READ;
            entry.fh = static_cast<CUfileHandle_t>(cu_file_handle_);
            entry.u.batch.devPtr_base = extent->first;
            entry.u.batch.devPtr_offset = address - base;
            entry.u.batch.file_offset = payload + offset;
            entry.u.batch.size = slice.size;
            // Only coalesce ranges contiguous in BOTH file and GPU address.
            if (!plan.empty() && plan.back().u.batch.devPtr_base == entry.u.batch.devPtr_base &&
                plan.back().u.batch.file_offset + static_cast<off_t>(plan.back().u.batch.size) == entry.u.batch.file_offset &&
                plan.back().u.batch.devPtr_offset + static_cast<off_t>(plan.back().u.batch.size) == entry.u.batch.devPtr_offset) {
                plan.back().u.batch.size += slice.size;
            } else {
                plan.push_back(entry);
            }
            ranges.emplace_back(address, address + slice.size);
            offset += slice.size;
            if (plan.size() > 1048576)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (offset != record.size)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::sort(ranges.begin(), ranges.end());
    for (size_t i = 1; i < ranges.size(); ++i)
        if (ranges[i].first < ranges[i - 1].second)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    if (plan.empty()) return {};
    // Cache eviction while building an exceptionally fragmented plan may
    // remove an earlier registration. Never submit a stale registered base.
    for (const auto& entry : plan) {
        auto it = registered_buffers_.find(entry.u.batch.devPtr_base);
        if (it == registered_buffers_.end() ||
            static_cast<uint64_t>(entry.u.batch.devPtr_offset) > it->second.size ||
            entry.u.batch.size > it->second.size - entry.u.batch.devPtr_offset)
            return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    try {
        if (!batch_state_ || batch_state_->entries != entries || batch_state_->slots.size() != window)
            batch_state_ = std::make_shared<GdsBatchState>(entries, window);
    } catch (const std::exception& error) {
        LOG(ERROR) << "GDS batch setup failed: " << error.what();
        return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
    }
    auto& slots = batch_state_->slots;
    size_t next = 0;
    bool failed = false;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
    for (;;) {
        bool active = false, progress = false;
        for (auto& slot : slots) {
            if (slot.completed == slot.submitted && next < plan.size() && !failed) {
                slot.submitted = std::min<size_t>(entries, plan.size() - next);
                slot.completed = 0;
                std::fill(slot.seen.begin(), slot.seen.end(), false);
                for (unsigned j = 0; j < slot.submitted; ++j) {
                    slot.params[j] = plan[next++];
                    slot.params[j].cookie = reinterpret_cast<void*>(static_cast<uintptr_t>(j + 1));
                }
                const auto status = cuFileBatchIOSubmit(slot.handle, slot.submitted, slot.params.data(), 0);
                if (status.err != CU_FILE_SUCCESS) {
                    // The API does not specify partial-submission quiescence.
                    // Do not return/fallback or release owner pins when DMA may
                    // remain active. Fail closed in this opt-in experiment.
                    LOG(FATAL) << "cuFileBatchIOSubmit failed; unsafe to release pins: " << status.err;
                }
                progress = true;
            }
        }
        // Fill the complete configured window before collecting completions.
        for (auto& slot : slots) {
            if (slot.completed == slot.submitted) continue;
            unsigned count = slot.submitted - slot.completed;
            timespec timeout{};
            const auto status = cuFileBatchIOGetStatus(slot.handle, 0, &count, slot.events.data(), &timeout);
            if (status.err != CU_FILE_SUCCESS)
                LOG(FATAL) << "cuFile batch status unknown; retaining pins: " << status.err;
            for (unsigned j = 0; j < count; ++j) {
                const auto& event = slot.events[j];
                const uintptr_t cookie = reinterpret_cast<uintptr_t>(event.cookie);
                if (!cookie || cookie > slot.submitted || slot.seen[cookie - 1])
                    LOG(FATAL) << "Malformed/duplicate cuFile completion";
                if (event.status != CUFILE_COMPLETE && event.status != CUFILE_FAILED &&
                    event.status != CUFILE_CANCELED && event.status != CUFILE_INVALID &&
                    event.status != CUFILE_TIMEOUT)
                    LOG(FATAL) << "Nonterminal cuFile completion";
                slot.seen[cookie - 1] = true;
                ++slot.completed;
                if (event.status != CUFILE_COMPLETE || event.ret != slot.params[cookie - 1].u.batch.size)
                    failed = true;
            }
            progress |= count != 0;
            active |= slot.completed != slot.submitted;
        }
        if (!active && (next == plan.size() || failed)) break;
        if (std::chrono::steady_clock::now() > deadline)
            LOG(FATAL) << "cuFile batch drain timeout; retaining pins";
        if (!progress) std::this_thread::sleep_for(std::chrono::microseconds(20));
    }
    return failed ? tl::expected<void, ErrorCode>(tl::make_unexpected(ErrorCode::GDS_IO_FAIL))
                  : tl::expected<void, ErrorCode>();
#else
    (void)lease;
    (void)destinations;
    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
#endif
}
}  // namespace mooncake
