#ifdef STORE_USE_GDS

#include "gds_file.h"

#include <cuda_runtime.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <map>
#include <numeric>
#include <shared_mutex>
#include <unordered_map>

namespace mooncake {

namespace {

std::mutex g_cufile_driver_mutex;
bool g_cufile_driver_opened = false;

bool IsAligned(uint64_t val) { return (val % GdsFile::kAlignment) == 0; }

bool IsAlignedPtr(const void* ptr) {
    return (reinterpret_cast<uintptr_t>(ptr) % GdsFile::kAlignment) == 0;
}

class ScopedCudaDevice {
   public:
    explicit ScopedCudaDevice(int target_device) {
        if (target_device < 0) {
            return;
        }
        int current = -1;
        // The device could not be restored, so leave the caller's device alone.
        if (cudaGetDevice(&current) != cudaSuccess) {
            (void)cudaGetLastError();
            ok_ = false;
            return;
        }
        if (current == target_device) {
            return;
        }
        if (cudaSetDevice(target_device) == cudaSuccess) {
            prev_device_ = current;
        } else {
            ok_ = false;
        }
    }

    ~ScopedCudaDevice() {
        if (prev_device_ >= 0) {
            (void)cudaSetDevice(prev_device_);
        }
    }

    ScopedCudaDevice(const ScopedCudaDevice&) = delete;
    ScopedCudaDevice& operator=(const ScopedCudaDevice&) = delete;

    bool ok() const { return ok_; }

   private:
    int prev_device_ = -1;
    bool ok_ = true;
};

// Process-wide refcounted cuFile buffer registry. Register/Deregister hold
// io_mutex_ exclusively so mappings never change under in-flight I/O, and
// writer_gate_ keeps batches from starving them. Lock order: op_mutex_,
// writer_gate_, io_mutex_, map_mutex_.
class GdsBufferRegistry {
   public:
    struct Entry {
        size_t total_size = 0;
        int device_id = 0;
        size_t ref_count = 0;
        std::vector<GdsFile::RegisteredRegion> regions;
        // Some regions are still registered; only Deregister() may retry.
        bool partially_deregistered = false;
    };

    static GdsBufferRegistry& Instance() {
        static GdsBufferRegistry instance;
        return instance;
    }

    std::shared_lock<std::shared_mutex> LockForIo() {
        {
            std::lock_guard<std::mutex> gate(writer_gate_);
        }
        return std::shared_lock<std::shared_mutex>(io_mutex_);
    }

    std::vector<GdsFile::RegisteredRegion> SnapshotRegionsLocked() const {
        std::lock_guard<std::mutex> lock(map_mutex_);
        std::vector<GdsFile::RegisteredRegion> snapshot;
        for (const auto& [base, entry] : entries_) {
            (void)base;
            snapshot.insert(snapshot.end(), entry.regions.begin(),
                            entry.regions.end());
        }
        std::sort(snapshot.begin(), snapshot.end(),
                  [](const GdsFile::RegisteredRegion& a,
                     const GdsFile::RegisteredRegion& b) {
                      return reinterpret_cast<uintptr_t>(a.base_ptr) <
                             reinterpret_cast<uintptr_t>(b.base_ptr);
                  });
        return snapshot;
    }

    tl::expected<void, ErrorCode> Register(void* dev_ptr, size_t size,
                                           int device_id) {
        std::lock_guard<std::mutex> op_lock(op_mutex_);
        {
            std::lock_guard<std::mutex> map_lock(map_mutex_);
            auto it = entries_.find(dev_ptr);
            if (it != entries_.end()) {
                if (it->second.partially_deregistered) {
                    LOG(ERROR) << "RegisterGpuBuffer: ptr=" << dev_ptr
                               << " has an incomplete deregistration; retry "
                                  "DeregisterGpuBuffer first";
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
                if (it->second.total_size != size) {
                    LOG(ERROR)
                        << "RegisterGpuBuffer size mismatch for already-"
                           "registered ptr="
                        << dev_ptr << " (existing=" << it->second.total_size
                        << ", requested=" << size << ")";
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                ++it->second.ref_count;
                return {};
            }
        }

        auto io_drain = LockExclusive();
        ScopedCudaDevice dev_guard(device_id);
        if (!dev_guard.ok()) {
            LOG(ERROR) << "cudaSetDevice(" << device_id
                       << ") failed during RegisterGpuBuffer";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        std::vector<GdsFile::RegisteredRegion> regions;
        auto* base = static_cast<uint8_t*>(dev_ptr);
        size_t remaining = size;
        while (remaining > 0) {
            const size_t chunk = std::min(remaining, GdsFile::kMaxRegionBytes);
            CUfileError_t status = cuFileBufRegister(base, chunk, 0);
            if (status.err != CU_FILE_SUCCESS) {
                LOG(ERROR) << "cuFileBufRegister failed for ptr="
                           << static_cast<void*>(base) << ", size=" << chunk
                           << ": cuFile_err=" << status.err
                           << ", cuda_err=" << status.cu_err;
                std::vector<GdsFile::RegisteredRegion> leaked;
                for (const auto& r : regions) {
                    CUfileError_t rb = cuFileBufDeregister(r.base_ptr);
                    if (rb.err != CU_FILE_SUCCESS) {
                        LOG(ERROR) << "cuFileBufDeregister rollback failed "
                                      "for ptr="
                                   << r.base_ptr << ": cuFile_err=" << rb.err
                                   << ", cuda_err=" << rb.cu_err;
                        leaked.push_back(r);
                    }
                }
                if (!leaked.empty()) {
                    // Keep the leftovers so DeregisterGpuBuffer can retry them.
                    LOG(ERROR) << "RegisterGpuBuffer rollback incomplete for "
                                  "ptr="
                               << dev_ptr << "; retry DeregisterGpuBuffer";
                    Entry entry{size, device_id, 1, std::move(leaked)};
                    entry.partially_deregistered = true;
                    std::lock_guard<std::mutex> map_lock(map_mutex_);
                    entries_.emplace(dev_ptr, std::move(entry));
                }
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            regions.push_back(GdsFile::RegisteredRegion{base, chunk});
            base += chunk;
            remaining -= chunk;
        }

        std::lock_guard<std::mutex> map_lock(map_mutex_);
        entries_.emplace(dev_ptr,
                         Entry{size, device_id, 1, std::move(regions)});
        return {};
    }

    tl::expected<void, ErrorCode> Deregister(void* dev_ptr) {
        std::lock_guard<std::mutex> op_lock(op_mutex_);
        int device_id = 0;
        std::vector<GdsFile::RegisteredRegion> regions;
        {
            std::lock_guard<std::mutex> map_lock(map_mutex_);
            auto it = entries_.find(dev_ptr);
            if (it == entries_.end()) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (it->second.ref_count > 1) {
                --it->second.ref_count;
                return {};
            }
            device_id = it->second.device_id;
            regions = it->second.regions;
        }

        auto io_drain = LockExclusive();
        ScopedCudaDevice dev_guard(device_id);
        if (!dev_guard.ok()) {
            LOG(ERROR) << "cudaSetDevice(" << device_id
                       << ") failed during DeregisterGpuBuffer";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        std::vector<GdsFile::RegisteredRegion> failed_regions;
        for (const auto& r : regions) {
            CUfileError_t status = cuFileBufDeregister(r.base_ptr);
            if (status.err != CU_FILE_SUCCESS) {
                LOG(ERROR) << "cuFileBufDeregister failed for ptr="
                           << r.base_ptr << ": cuFile_err=" << status.err
                           << ", cuda_err=" << status.cu_err;
                failed_regions.push_back(r);
            }
        }

        const bool has_failures = !failed_regions.empty();
        std::lock_guard<std::mutex> map_lock(map_mutex_);
        auto it = entries_.find(dev_ptr);
        if (it != entries_.end()) {
            if (!has_failures) {
                entries_.erase(it);
            } else {
                it->second.regions = std::move(failed_regions);
                it->second.partially_deregistered = true;
            }
        }
        if (has_failures) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return {};
    }

   private:
    std::unique_lock<std::shared_mutex> LockExclusive() {
        std::lock_guard<std::mutex> gate(writer_gate_);
        return std::unique_lock<std::shared_mutex>(io_mutex_);
    }

    std::mutex op_mutex_;
    std::mutex writer_gate_;
    mutable std::shared_mutex io_mutex_;
    mutable std::mutex map_mutex_;
    std::unordered_map<void*, Entry> entries_;
};

}  // namespace

tl::expected<void, ErrorCode> GdsFile::EnsureDriverOpen() {
    // Open cuFile driver once; avoid cuFileDriverClose() on ~GdsFile() so
    // other transports sharing the process-wide driver are not disrupted.
    std::lock_guard<std::mutex> lock(g_cufile_driver_mutex);
    if (!g_cufile_driver_opened) {
        CUfileError_t status = cuFileDriverOpen();
        if (status.err != CU_FILE_SUCCESS) {
            LOG(ERROR) << "cuFileDriverOpen failed: cuFile_err=" << status.err
                       << ", cuda_err=" << status.cu_err;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        g_cufile_driver_opened = true;
    }
    return {};
}

GdsFile::PointerKind GdsFile::ClassifyPointer(const void* ptr, int* device_id) {
    if (ptr == nullptr) {
        return PointerKind::kHost;
    }
    cudaPointerAttributes attrs{};
    cudaError_t err = cudaPointerGetAttributes(&attrs, ptr);
    if (err != cudaSuccess) {
        // Unregistered host pointers and processes without a usable driver
        // (no GPU, stub libcuda, driver/runtime mismatch) cannot hold CUDA
        // device pointers; clear the sticky error.
        if (err == cudaErrorInvalidValue || err == cudaErrorNoDevice ||
            err == cudaErrorInsufficientDriver ||
            err == cudaErrorInitializationError ||
            err == cudaErrorStubLibrary ||
            err == cudaErrorSystemDriverMismatch) {
            (void)cudaGetLastError();
            return PointerKind::kHost;
        }
        // Do not leave the error for an unrelated caller's error check.
        (void)cudaGetLastError();
        LOG_EVERY_N(ERROR, 1000)
            << "cudaPointerGetAttributes failed for ptr=" << ptr << ": "
            << cudaGetErrorString(err) << " (" << google::COUNTER
            << " occurrence(s))";
        return PointerKind::kError;
    }
    if (attrs.type == cudaMemoryTypeDevice) {
        if (device_id != nullptr) {
            *device_id = attrs.device;
        }
        return PointerKind::kDevice;
    }
    return PointerKind::kHost;
}

bool GdsFile::IsDevicePointer(const void* ptr) {
    return ClassifyPointer(ptr) == PointerKind::kDevice;
}

tl::expected<void, ErrorCode> GdsFile::CopyDeviceToHost(void* host_dst,
                                                        const void* dev_src,
                                                        size_t size) {
    if (size == 0) {
        return {};
    }
    int dev_id = -1;
    if (ClassifyPointer(dev_src, &dev_id) != PointerKind::kDevice) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    ScopedCudaDevice dev_guard(dev_id);
    if (!dev_guard.ok()) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    cudaError_t err =
        cudaMemcpy(host_dst, dev_src, size, cudaMemcpyDeviceToHost);
    if (err != cudaSuccess) {
        LOG(ERROR) << "cudaMemcpy(D2H) fallback failed: "
                   << cudaGetErrorString(err);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<void, ErrorCode> GdsFile::CopyHostToDevice(void* dev_dst,
                                                        const void* host_src,
                                                        size_t size) {
    if (size == 0) {
        return {};
    }
    int dev_id = -1;
    if (ClassifyPointer(dev_dst, &dev_id) != PointerKind::kDevice) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    ScopedCudaDevice dev_guard(dev_id);
    if (!dev_guard.ok()) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    cudaError_t err =
        cudaMemcpy(dev_dst, host_src, size, cudaMemcpyHostToDevice);
    if (err != cudaSuccess) {
        LOG(ERROR) << "cudaMemcpy(H2D) fallback failed: "
                   << cudaGetErrorString(err);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<std::shared_ptr<GdsFile>, ErrorCode> GdsFile::Open(
    const std::string& filename, int fd) {
    if (fd < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto drv = EnsureDriverOpen();
    if (!drv) {
        ::close(fd);
        return tl::make_unexpected(drv.error());
    }

    CUfileDescr_t descr{};
    descr.handle.fd = fd;
    descr.type = CU_FILE_HANDLE_TYPE_OPAQUE_FD;

    CUfileHandle_t handle = nullptr;
    CUfileError_t status = cuFileHandleRegister(&handle, &descr);
    if (status.err != CU_FILE_SUCCESS) {
        LOG(ERROR) << "cuFileHandleRegister failed for " << filename
                   << ": cuFile_err=" << status.err
                   << ", cuda_err=" << status.cu_err;
        ::close(fd);
        return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
    }

    return std::make_shared<GdsFile>(PrivateTag{}, filename, fd, handle);
}

GdsFile::GdsFile(PrivateTag, std::string filename, int fd,
                 CUfileHandle_t handle)
    : filename_(std::move(filename)), fd_(fd), handle_(handle) {}

GdsFile::~GdsFile() {
    {
        std::lock_guard<std::mutex> lock(batch_pool_mutex_);
        for (auto& [dev_id, handles] : batch_handle_pools_) {
            ScopedCudaDevice dev_guard(dev_id);
            for (CUfileBatchHandle_t bh : handles) {
                if (bh != nullptr) {
                    cuFileBatchIODestroy(bh);
                }
            }
        }
        batch_handle_pools_.clear();
    }
    if (handle_ != nullptr) {
        cuFileHandleDeregister(handle_);
        handle_ = nullptr;
    }
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

tl::expected<void, ErrorCode> GdsFile::RegisterGpuBuffer(void* dev_ptr,
                                                         size_t size) {
    int dev_id = -1;
    if (dev_ptr == nullptr || size == 0 || !IsAlignedPtr(dev_ptr) ||
        !IsAligned(size) ||
        ClassifyPointer(dev_ptr, &dev_id) != PointerKind::kDevice) {
        LOG(ERROR) << "RegisterGpuBuffer requires a 4 KiB-aligned non-empty "
                      "CUDA device buffer (ptr="
                   << dev_ptr << ", size=" << size << ")";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto drv = EnsureDriverOpen();
    if (!drv) {
        return drv;
    }
    return GdsBufferRegistry::Instance().Register(dev_ptr, size, dev_id);
}

tl::expected<void, ErrorCode> GdsFile::DeregisterGpuBuffer(void* dev_ptr) {
    if (dev_ptr == nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return GdsBufferRegistry::Instance().Deregister(dev_ptr);
}

tl::expected<void, ErrorCode> GdsFile::BatchRead(std::span<IoDesc> descs) {
    return ExecuteBatch(descs, /*is_write=*/false);
}

tl::expected<void, ErrorCode> GdsFile::BatchWrite(std::span<IoDesc> descs) {
    return ExecuteBatch(descs, /*is_write=*/true);
}

std::vector<GdsFile::ResolvedSegment> GdsFile::BuildSegments(
    std::span<IoDesc> descs, const std::vector<size_t>& order,
    const std::vector<RegisteredRegion>& regions) {
    std::vector<ResolvedSegment> segments;
    segments.reserve(order.size());

    for (size_t idx : order) {
        const IoDesc& d = descs[idx];
        auto* cur = static_cast<uint8_t*>(d.dev_ptr);
        off_t file_off = d.file_offset;
        size_t remaining = d.len;

        while (remaining > 0) {
            const uintptr_t cur_addr = reinterpret_cast<uintptr_t>(cur);
            auto it = std::upper_bound(
                regions.begin(), regions.end(), cur_addr,
                [](uintptr_t addr, const RegisteredRegion& r) {
                    return addr < reinterpret_cast<uintptr_t>(r.base_ptr);
                });

            void* dev_base = cur;
            off_t dev_off = 0;
            size_t chunk = std::min(remaining, kMaxRegionBytes);

            if (it != regions.begin()) {
                const auto& r = *std::prev(it);
                const uintptr_t r_base =
                    reinterpret_cast<uintptr_t>(r.base_ptr);
                const uintptr_t r_end = r_base + r.size;
                if (cur_addr >= r_base && cur_addr < r_end) {
                    dev_base = r.base_ptr;
                    dev_off = static_cast<off_t>(cur_addr - r_base);
                    chunk =
                        std::min(chunk, static_cast<size_t>(r_end - cur_addr));
                }
            }

            if (dev_base == cur && it != regions.end()) {
                const uintptr_t next_base =
                    reinterpret_cast<uintptr_t>(it->base_ptr);
                if (next_base > cur_addr) {
                    chunk = std::min(chunk,
                                     static_cast<size_t>(next_base - cur_addr));
                }
            }

            segments.push_back(ResolvedSegment{
                .dev_ptr_base = dev_base,
                .dev_ptr_offset = dev_off,
                .size = chunk,
                .file_offset = file_off,
                .desc_index = idx,
            });
            cur += chunk;
            file_off += static_cast<off_t>(chunk);
            remaining -= chunk;
        }
    }
    return segments;
}

tl::expected<void, ErrorCode> GdsFile::ExecuteBatch(std::span<IoDesc> descs,
                                                    bool is_write) {
    if (descs.empty()) {
        return {};
    }

    std::map<int, std::vector<size_t>> by_device;
    for (size_t i = 0; i < descs.size(); ++i) {
        auto& d = descs[i];
        d.bytes_done = 0;
        d.error = ErrorCode::OK;
        int dev_id = -1;
        const PointerKind kind = ClassifyPointer(d.dev_ptr, &dev_id);
        if (d.dev_ptr == nullptr || d.len == 0 || d.file_offset < 0 ||
            !IsAlignedPtr(d.dev_ptr) || !IsAligned(d.len) ||
            !IsAligned(static_cast<uint64_t>(d.file_offset)) ||
            kind != PointerKind::kDevice) {
            LOG(ERROR) << "GdsFile::" << (is_write ? "BatchWrite" : "BatchRead")
                       << " invalid descriptor: ptr=" << d.dev_ptr
                       << ", len=" << d.len << ", offset=" << d.file_offset;
            d.error = (kind == PointerKind::kError) ? ErrorCode::INTERNAL_ERROR
                                                    : ErrorCode::INVALID_PARAMS;
            return tl::make_unexpected(d.error);
        }
        by_device[dev_id].push_back(i);
    }

    // Held across the batch so registration waits for in-flight DMA.
    auto io_lock = GdsBufferRegistry::Instance().LockForIo();
    const auto regions = GdsBufferRegistry::Instance().SnapshotRegionsLocked();

    for (auto& [dev_id, indices] : by_device) {
        std::sort(indices.begin(), indices.end(), [&](size_t a, size_t b) {
            return descs[a].file_offset < descs[b].file_offset;
        });
        const auto segments = BuildSegments(descs, indices, regions);

        ScopedCudaDevice dev_guard(dev_id);
        if (!dev_guard.ok()) {
            LOG(ERROR) << "cudaSetDevice(" << dev_id
                       << ") failed before GDS batch";
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        auto batch_res =
            ExecuteBatchChunkCuFile(dev_id, descs, segments, is_write);
        if (!batch_res) {
            if (batch_res.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_MODE) {
                for (size_t idx : indices) {
                    descs[idx].bytes_done = 0;
                    descs[idx].error = ErrorCode::OK;
                }
                auto seq_res =
                    ExecuteSequentialFallback(descs, segments, is_write);
                if (!seq_res) {
                    return seq_res;
                }
            } else {
                return batch_res;
            }
        }
    }
    return {};
}

tl::expected<CUfileBatchHandle_t, ErrorCode> GdsFile::AcquireBatchHandle(
    int dev_id) {
    {
        std::lock_guard<std::mutex> lock(batch_pool_mutex_);
        auto it = batch_handle_pools_.find(dev_id);
        if (it != batch_handle_pools_.end() && !it->second.empty()) {
            CUfileBatchHandle_t bh = it->second.back();
            it->second.pop_back();
            return bh;
        }
    }
    CUfileBatchHandle_t bh = nullptr;
    CUfileError_t st = cuFileBatchIOSetUp(&bh, kMaxBatchSize);
    if (st.err != CU_FILE_SUCCESS) {
        if (st.err == CU_FILE_IO_NOT_SUPPORTED ||
            st.err == CU_FILE_DRIVER_NOT_INITIALIZED) {
            LOG_FIRST_N(WARNING, 1)
                << "cuFileBatchIOSetUp unsupported (cuFile_err=" << st.err
                << "), falling back to sequential cuFile I/O";
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
        }
        LOG(ERROR) << "cuFileBatchIOSetUp failed: cuFile_err=" << st.err
                   << ", cuda_err=" << st.cu_err;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return bh;
}

void GdsFile::ReleaseBatchHandle(int dev_id, CUfileBatchHandle_t batch_id) {
    if (batch_id == nullptr) {
        return;
    }
    std::lock_guard<std::mutex> lock(batch_pool_mutex_);
    batch_handle_pools_[dev_id].push_back(batch_id);
}

tl::expected<void, ErrorCode> GdsFile::ExecuteBatchChunkCuFile(
    int dev_id, std::span<IoDesc> descs,
    const std::vector<ResolvedSegment>& segments, bool is_write) {
    const ErrorCode io_err =
        is_write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;

    auto handle_res = AcquireBatchHandle(dev_id);
    if (!handle_res) {
        return tl::make_unexpected(handle_res.error());
    }

    struct BatchHandleGuard {
        GdsFile* owner = nullptr;
        int dev_id = 0;
        CUfileBatchHandle_t handle = nullptr;
        bool return_to_pool = false;

        ~BatchHandleGuard() {
            if (handle == nullptr) {
                return;
            }
            if (return_to_pool) {
                owner->ReleaseBatchHandle(dev_id, handle);
            } else {
                cuFileBatchIODestroy(handle);
            }
            handle = nullptr;
        }

        void MarkReusable() { return_to_pool = true; }
        void DestroyNow() {
            if (handle != nullptr) {
                cuFileBatchIODestroy(handle);
                handle = nullptr;
            }
        }
    };

    BatchHandleGuard batch_guard{this, dev_id, *handle_res, false};

    auto is_terminal_status = [](CUfileStatus_t st) {
        return st != CUFILE_WAITING && st != CUFILE_PENDING;
    };

    size_t pos = 0;
    while (pos < segments.size()) {
        const unsigned chunk_nr = static_cast<unsigned>(
            std::min<size_t>(kMaxBatchSize, segments.size() - pos));

        std::vector<CUfileIOParams_t> chunk_params(chunk_nr);
        for (unsigned i = 0; i < chunk_nr; ++i) {
            const auto& seg = segments[pos + i];
            CUfileIOParams_t& p = chunk_params[i];
            p.mode = CUFILE_BATCH;
            p.u.batch.devPtr_base = seg.dev_ptr_base;
            p.u.batch.file_offset = seg.file_offset;
            p.u.batch.devPtr_offset = seg.dev_ptr_offset;
            p.u.batch.size = seg.size;
            p.fh = handle_;
            p.opcode = is_write ? CUFILE_WRITE : CUFILE_READ;
            p.cookie = reinterpret_cast<void*>(static_cast<uintptr_t>(pos + i));
        }
        CUfileError_t st = cuFileBatchIOSubmit(batch_guard.handle, chunk_nr,
                                               chunk_params.data(), 0);
        if (st.err != CU_FILE_SUCCESS) {
            batch_guard.DestroyNow();
            // Some cuFile builds report an unsupported batch path as
            // BATCH_SUBMIT_FAILED; nothing was queued, so falling back is safe.
            if (pos == 0 && (st.err == CU_FILE_IO_NOT_SUPPORTED ||
                             st.err == CU_FILE_BATCH_SUBMIT_FAILED)) {
                LOG_EVERY_N(WARNING, 100)
                    << "cuFileBatchIOSubmit failed (cuFile_err=" << st.err
                    << ", cuda_err=" << st.cu_err
                    << "), falling back to sequential cuFile I/O";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
            }
            for (size_t k = pos; k < segments.size(); ++k) {
                auto& d = descs[segments[k].desc_index];
                if (d.error == ErrorCode::OK) {
                    d.error = io_err;
                }
            }
            LOG(ERROR) << "cuFileBatchIOSubmit failed: cuFile_err=" << st.err
                       << ", cuda_err=" << st.cu_err;
            return tl::make_unexpected(io_err);
        }

        std::vector<CUfileIOEvents_t> events(chunk_nr);
        std::vector<bool> done(chunk_nr, false);
        unsigned completed = 0;
        ErrorCode chunk_error = ErrorCode::OK;
        // An unattributable event may leave `completed` short; treat it as a
        // failed poll.
        bool bad_cookie = false;

        auto process_events = [&](unsigned count) {
            for (unsigned i = 0; i < count; ++i) {
                if (!is_terminal_status(events[i].status)) {
                    continue;
                }
                const size_t sub_idx = static_cast<size_t>(
                    reinterpret_cast<uintptr_t>(events[i].cookie));
                if (sub_idx < pos || sub_idx >= pos + chunk_nr) {
                    LOG(ERROR) << "cuFile batch returned out-of-range cookie: "
                               << sub_idx;
                    chunk_error = io_err;
                    bad_cookie = true;
                    continue;
                }
                const size_t local_idx = sub_idx - pos;
                if (done[local_idx]) {
                    continue;
                }
                done[local_idx] = true;
                ++completed;

                const size_t expected = segments[sub_idx].size;
                if (events[i].status != CUFILE_COMPLETE ||
                    static_cast<size_t>(events[i].ret) != expected) {
                    LOG(ERROR)
                        << "cuFile batch op failed: status=" << events[i].status
                        << ", ret=" << events[i].ret
                        << ", expected=" << expected;
                    descs[segments[sub_idx].desc_index].error = io_err;
                    chunk_error = io_err;
                } else {
                    descs[segments[sub_idx].desc_index].bytes_done +=
                        static_cast<size_t>(events[i].ret);
                }
            }
        };

        while (completed < chunk_nr) {
            unsigned nr = chunk_nr - completed;
            st = cuFileBatchIOGetStatus(batch_guard.handle, 1, &nr,
                                        events.data(), nullptr);
            if (st.err == CU_FILE_SUCCESS) {
                process_events(nr);
            }
            if (st.err != CU_FILE_SUCCESS || bad_cookie) {
                LOG(ERROR) << "cuFile batch status failed: cuFile_err="
                           << st.err << ", cuda_err=" << st.cu_err
                           << ", bad_cookie=" << bad_cookie
                           << "; cancelling and draining remaining ops";
                (void)cuFileBatchIOCancel(batch_guard.handle);
                constexpr int kMaxDrainAttempts = 30;
                for (int attempt = 0;
                     attempt < kMaxDrainAttempts && completed < chunk_nr;
                     ++attempt) {
                    unsigned drain_nr = chunk_nr - completed;
                    struct timespec timeout{.tv_sec = 1, .tv_nsec = 0};
                    CUfileError_t drain_st =
                        cuFileBatchIOGetStatus(batch_guard.handle, 1, &drain_nr,
                                               events.data(), &timeout);
                    if (drain_st.err != CU_FILE_SUCCESS) {
                        LOG(ERROR)
                            << "cuFileBatchIOGetStatus during cancel drain "
                               "failed: cuFile_err="
                            << drain_st.err << ", cuda_err=" << drain_st.cu_err;
                        break;
                    }
                    process_events(drain_nr);
                }
                for (size_t k = pos; k < segments.size(); ++k) {
                    if (k >= pos + chunk_nr || !done[k - pos]) {
                        auto& d = descs[segments[k].desc_index];
                        if (d.error == ErrorCode::OK) {
                            d.error = io_err;
                        }
                    }
                }
                // The caller may reuse the GPU buffers once we return, so I/O
                // that may still DMA cannot be reported as an error.
                if (completed != chunk_nr) {
                    LOG(FATAL)
                        << "cuFile batch cancel drain left "
                        << (chunk_nr - completed)
                        << " unconfirmed op(s); aborting to prevent DMA "
                           "corruption of caller buffers or disk extents";
                }
                batch_guard.DestroyNow();
                return tl::make_unexpected(io_err);
            }
        }

        if (chunk_error != ErrorCode::OK) {
            batch_guard.MarkReusable();
            return tl::make_unexpected(chunk_error);
        }
        pos += chunk_nr;
    }

    batch_guard.MarkReusable();
    return {};
}

tl::expected<void, ErrorCode> GdsFile::ExecuteSequentialFallback(
    std::span<IoDesc> descs, const std::vector<ResolvedSegment>& segments,
    bool is_write) {
    const ErrorCode io_err =
        is_write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;

    for (const auto& seg : segments) {
        ssize_t ret = is_write
                          ? cuFileWrite(handle_, seg.dev_ptr_base, seg.size,
                                        seg.file_offset, seg.dev_ptr_offset)
                          : cuFileRead(handle_, seg.dev_ptr_base, seg.size,
                                       seg.file_offset, seg.dev_ptr_offset);
        if (ret < 0 || static_cast<size_t>(ret) != seg.size) {
            LOG(ERROR) << "cuFile" << (is_write ? "Write" : "Read")
                       << " failed for " << filename_
                       << " at offset=" << seg.file_offset
                       << ", len=" << seg.size << ", ret=" << ret
                       << ", errno=" << errno;
            descs[seg.desc_index].error = io_err;
            return tl::make_unexpected(io_err);
        }
        descs[seg.desc_index].bytes_done += static_cast<size_t>(ret);
    }
    return {};
}

tl::expected<void, ErrorCode> GdsFile::DataSync() {
    if (fd_ < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    while (::fdatasync(fd_) != 0) {
        if (errno == EINTR) {
            continue;
        }
        LOG(ERROR) << "fdatasync failed for " << filename_ << ": "
                   << std::strerror(errno);
        return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
    }
    return {};
}

void GdsFile::InvalidatePageCache(off_t offset, size_t len) {
    if (fd_ < 0 || len == 0 || offset < 0) {
        return;
    }
    (void)::posix_fadvise(fd_, offset, static_cast<off_t>(len),
                          POSIX_FADV_DONTNEED);
}

}  // namespace mooncake

#endif  // STORE_USE_GDS
