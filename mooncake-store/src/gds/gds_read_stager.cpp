#include "gds/gds_read_stager.h"

#ifdef USE_GDS_NVIDIA
#include <cuda_runtime.h>
#include <cuda.h>
#include <map>
#include <cufile.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/syscall.h>
#include <cstdio>

#include <atomic>
#include <condition_variable>
#include <deque>
#include <future>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <stdexcept>
#include <thread>

#include "gds/gds_context.h"
#include "gds/gds_read_request_queue.h"
#include "gds/gds_read_scatter.h"
#include "utils.h"
#endif

namespace mooncake {
#ifdef USE_GDS_NVIDIA
namespace {
void CheckCuda(cudaError_t error) {
    if (error != cudaSuccess)
        throw std::runtime_error(cudaGetErrorString(error));
}
std::string StringEnv(const char* name, const char* fallback) {
    const char* value = std::getenv(name);
    return value ? value : fallback;
}

// Restore the caller's device even if pool creation or a read fails.
struct DeviceGuard {
    int previous = 0;
    explicit DeviceGuard(int device) {
        CheckCuda(cudaGetDevice(&previous));
        CheckCuda(cudaSetDevice(device));
    }
    ~DeviceGuard() { cudaSetDevice(previous); }
};
std::atomic<uint64_t> trace_sequence{0};
using ReadResult = tl::expected<void, ErrorCode>;
uint64_t NowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}
}  // namespace

struct GdsReadStager::Impl {
    struct Slot {
        int device;
        GdsContext context;
        void* buffer = nullptr;
        GdsScatterSlice* host_slices = nullptr;
        GdsScatterSlice* device_slices = nullptr;
        cudaStream_t stream = nullptr;
        cudaStream_t host_stream = nullptr;
        cudaEvent_t read_ready = nullptr;
        bool stream_registered = false;
        ssize_t* async_bytes = nullptr;
        std::vector<void*> copy_destinations;
        std::vector<const void*> copy_sources;
        std::vector<size_t> copy_sizes;
        explicit Slot(int id) : device(id) {}
        ~Slot() {
            int previous = 0;
            cudaGetDevice(&previous);
            cudaSetDevice(device);
            if (stream) cudaStreamSynchronize(stream);
            if (host_stream) {
                cudaStreamSynchronize(host_stream);
                cudaStreamDestroy(host_stream);
            }
            if (read_ready) cudaEventDestroy(read_ready);
            if (stream_registered) cuFileStreamDeregister(stream);
            if (async_bytes) cudaFreeHost(async_bytes);
            context.Shutdown();  // Deregister before freeing GPU memory.
            if (buffer) cudaFree(buffer);
            if (device_slices) cudaFree(device_slices);
            if (host_slices) cudaFreeHost(host_slices);
            if (stream) cudaStreamDestroy(stream);
            cudaSetDevice(previous);
        }
    };
    struct Job {
        LocalDiskReadRecord record;
        uint64_t device, inode;
        std::vector<Slice> destinations;
        std::function<bool(size_t, std::vector<Slice>&)> make_destinations;
        std::function<bool(size_t, const void*, void*, void*, size_t,
                           CUstream_st*)>
            compact_scatter;
        void* host_destination = nullptr;
        std::promise<ReadResult> completion;
        std::optional<std::promise<bool>> host_completion;
        std::shared_ptr<void> host_owner;
        uint64_t request_id = 0;
        size_t record_index = 0;
    };

    const std::string path;
    const size_t workers;
    const size_t slot_bytes;
    const size_t max_slices;
    const std::string scheduler;
    const std::string scatter;
    const bool stream_async;
    int trace_fd = -1;
    int summary_fd = -1;
    std::shared_mutex lifecycle;
    std::mutex init_mutex, queue_mutex;
    std::condition_variable ready, space;
    bool initialized = false, stop = false;
    int device = -1;
    std::vector<std::unique_ptr<Slot>> slots;
    std::vector<std::thread> threads;
    std::deque<std::unique_ptr<Job>> queue;
    GdsReadRequestQueue request_queue;
    // One deque per admitted GET. Workers rotate requests after taking one
    // block, with at most `workers` active payload buffers in either policy.
    std::deque<std::deque<std::unique_ptr<Job>>> round_robin;
    std::atomic<uint64_t> completed{0};

    explicit Impl(std::string file)
        : path(std::move(file)),
          workers(GetEnvOr<size_t>("MOONCAKE_GDS_READ_STAGE_WORKERS", 8)),
          slot_bytes(
              GetEnvOr<size_t>("MOONCAKE_GDS_READ_STAGE_BYTES", 8 << 20)),
          max_slices(GetEnvOr<size_t>("MOONCAKE_GDS_STAGE_MAX_SLICES", 4096)),
          scheduler(StringEnv("MOONCAKE_GDS_STAGE_SCHEDULER", "fifo")),
          scatter(StringEnv("MOONCAKE_GDS_STAGE_SCATTER", "kernel")),
          stream_async(
              GetEnvOr<bool>("MOONCAKE_GDS_STAGE_STREAM_ASYNC", false)) {
        if (workers == 0 || workers > 64 || slot_bytes < 4096 ||
            slot_bytes > (256ULL << 20) || slot_bytes % 4096 != 0 ||
            max_slices == 0 || max_slices > 65536)
            throw std::invalid_argument("Invalid GDS read staging limits");
        if (scheduler != "fifo" && scheduler != "round_robin")
            throw std::invalid_argument("Invalid GDS stage scheduler");
        if (scatter != "kernel" && scatter != "cuda_batch" &&
            scatter != "cuda_batch_overlap")
            throw std::invalid_argument("Invalid GDS stage scatter method");
        if (const char* trace = getenv("MOONCAKE_GDS_STAGE_TRACE")) {
            trace_fd =
                open(trace, O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC, 0600);
            if (trace_fd < 0)
                throw std::runtime_error("Cannot open stage diagnostic trace");
        }
        if (const char* summary = getenv("MOONCAKE_GDS_STAGE_SUMMARY")) {
            summary_fd =
                open(summary, O_CREAT | O_WRONLY | O_APPEND | O_CLOEXEC, 0600);
            if (summary_fd < 0)
                throw std::runtime_error("Cannot open stage summary");
        }
    }

    void Trace(const char* event, uint64_t request, size_t object) {
        if (trace_fd < 0) return;
        const auto now =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now().time_since_epoch())
                .count();
        char line[192];
        const int length = snprintf(
            line, sizeof(line), "%s,%d,%ld,%llu,%zu,%lld\n", event, getpid(),
            syscall(SYS_gettid), static_cast<unsigned long long>(request),
            object, static_cast<long long>(now));
        if (length > 0 && static_cast<size_t>(length) < sizeof(line)) {
            const auto written = write(trace_fd, line, length);
            (void)written;
        }
    }

    ~Impl() {
        std::unique_lock admission(lifecycle);
        Stop();
        if (trace_fd >= 0) close(trace_fd);
        if (summary_fd >= 0) close(summary_fd);
    }

    void Stop() {
        {
            std::lock_guard lock(queue_mutex);
            stop = true;
        }
        ready.notify_all();
        space.notify_all();
        for (auto& thread : threads)
            if (thread.joinable()) thread.join();
        threads.clear();
        slots.clear();
    }

    void Init(int id) {
        std::lock_guard lock(init_mutex);
        if (initialized) {
            if (device != id)
                throw std::runtime_error("Staging device mismatch");
            return;
        }
        DeviceGuard guard(id);
        slots.reserve(workers);
        threads.reserve(workers);
        try {
            for (size_t i = 0; i < workers; ++i) {
                auto slot = std::make_unique<Slot>(id);
                if (!slot->context.InitClientDma(path, true))
                    throw std::runtime_error(
                        "Staging cuFile handle initialization failed");
                CheckCuda(cudaMalloc(&slot->buffer, slot_bytes));
                if (!slot->context.EnsureBufferRegistered(slot->buffer,
                                                          slot_bytes))
                    throw std::runtime_error(
                        "Staging cuFile registration failed");
                CheckCuda(cudaMallocHost(&slot->host_slices,
                                         max_slices * sizeof(GdsScatterSlice)));
                CheckCuda(cudaMalloc(&slot->device_slices,
                                     max_slices * sizeof(GdsScatterSlice)));
                CheckCuda(cudaStreamCreateWithFlags(&slot->stream,
                                                    cudaStreamNonBlocking));
                if (stream_async) {
                    CheckCuda(
                        cudaMallocHost(&slot->async_bytes, sizeof(ssize_t)));
                    const auto status = cuFileStreamRegister(
                        slot->stream,
                        GetEnvOr<bool>("MOONCAKE_GDS_STAGE_ASYNC_ALIGNED", true)
                            ? 0xf
                            : 0x7);
                    if (status.err != CU_FILE_SUCCESS)
                        throw std::runtime_error("cuFileStreamRegister failed");
                    slot->stream_registered = true;
                }
                slot->copy_destinations.resize(max_slices);
                slot->copy_sources.resize(max_slices);
                slot->copy_sizes.resize(max_slices);
                slots.push_back(std::move(slot));
            }
            for (auto& slot : slots) {
                auto* pointer = slot.get();
                threads.emplace_back([this, pointer] { Worker(*pointer); });
            }
            device = id;
            initialized = true;
        } catch (...) {
            Stop();
            // Init is serialized; no jobs were submitted to a failed pool.
            stop = false;
            throw;
        }
    }

    void Scatter(Slot& slot, const Job& job) {
        if (job.host_destination) {
            auto stream = slot.stream;
            if (job.host_completion) {
                if (!slot.host_stream)
                    CheckCuda(cudaStreamCreateWithFlags(&slot.host_stream,
                                                        cudaStreamNonBlocking));
                if (!slot.read_ready)
                    CheckCuda(cudaEventCreateWithFlags(&slot.read_ready,
                                                       cudaEventDisableTiming));
                // For stream-ordered cuFile I/O, its write must finish before
                // either consumer reads the registered stage slot.
                if (stream_async) {
                    CheckCuda(cudaEventRecord(slot.read_ready, slot.stream));
                    CheckCuda(
                        cudaStreamWaitEvent(slot.host_stream, slot.read_ready));
                }
                stream = slot.host_stream;
            }
            CheckCuda(cudaMemcpyAsync(job.host_destination, slot.buffer,
                                      job.record.size, cudaMemcpyDeviceToHost,
                                      stream));
        }
        Trace("scatter_submit", job.request_id, job.record_index);
        if (job.compact_scatter) {
            if (!job.compact_scatter(job.record_index, slot.buffer,
                                     slot.host_slices, slot.device_slices,
                                     max_slices * sizeof(GdsScatterSlice),
                                     slot.stream))
                throw std::runtime_error("Compact GDS scatter failed");
            Trace("scatter_enqueued", job.request_id, job.record_index);
            return;
        }
        size_t offset = 0;
        for (size_t i = 0; i < job.destinations.size(); ++i) {
            const auto& s = job.destinations[i];
            slot.host_slices[i] = {s.ptr, offset, s.size};
            slot.copy_destinations[i] = s.ptr;
            slot.copy_sources[i] = static_cast<char*>(slot.buffer) + offset;
            slot.copy_sizes[i] = s.size;
            offset += s.size;
        }
        if (scatter == "kernel") {
            CheckCuda(cudaMemcpyAsync(
                slot.device_slices, slot.host_slices,
                job.destinations.size() * sizeof(GdsScatterSlice),
                cudaMemcpyHostToDevice, slot.stream));
            CheckCuda(LaunchGdsReadScatter(slot.buffer, slot.device_slices,
                                           job.destinations.size(),
                                           slot.stream));
        } else {
#if CUDART_VERSION >= 13000
            cudaMemcpyAttributes attributes{};
            attributes.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
            if (scatter == "cuda_batch_overlap")
                attributes.flags = cudaMemcpyFlagPreferOverlapWithCompute;
            size_t first = 0;
            CheckCuda(cudaMemcpyBatchAsync(
                slot.copy_destinations.data(), slot.copy_sources.data(),
                slot.copy_sizes.data(), job.destinations.size(), &attributes,
                &first, 1, slot.stream));
#else
            throw std::runtime_error(
                "CUDA batch scatter requires this experiment's CUDA 13 SDK");
#endif
        }
        Trace("scatter_enqueued", job.request_id, job.record_index);
    }

    ReadResult Execute(Slot& slot, const Job& job) {
        if (stream_async) {
            return slot.context.ReadRecordStream(
                job.record.key, {{slot.buffer, job.record.size}},
                job.record.offset, job.record.size, job.device, job.inode,
                slot.stream, slot.async_bytes, [&] { Scatter(slot, job); });
        }
        auto result = slot.context.ReadRecord(
            job.record.key, {{slot.buffer, job.record.size}}, job.record.offset,
            job.record.size, job.device, job.inode);
        if (!result) return result;
        Scatter(slot, job);
        return {};
    }

    void Worker(Slot& slot) {
        const auto context_status = cudaSetDevice(slot.device);
        for (;;) {
            std::unique_ptr<Job> job;
            {
                std::unique_lock lock(queue_mutex);
                ready.wait(lock, [this] {
                    return stop || !queue.empty() || !round_robin.empty();
                });
                if (scheduler == "round_robin") {
                    if (round_robin.empty()) return;
                    auto request = std::move(round_robin.front());
                    round_robin.pop_front();
                    job = std::move(request.front());
                    request.pop_front();
                    if (!request.empty())
                        round_robin.push_back(std::move(request));
                } else {
                    if (queue.empty()) return;
                    job = std::move(queue.front());
                    queue.pop_front();
                }
            }
            space.notify_all();
            Trace("job_start", job->request_id, job->record_index);
            ReadResult result = tl::make_unexpected(ErrorCode::GDS_IO_FAIL);
            try {
                CheckCuda(context_status);
                if (!job->compact_scatter &&
                    !job->make_destinations(job->record_index,
                                            job->destinations))
                    throw std::runtime_error("GDS destination plan changed");
                result = Execute(slot, *job);
            } catch (const std::exception& error) {
                LOG(ERROR) << "GDS staged read failed: " << error.what();
            } catch (...) {
                LOG(ERROR) << "GDS staged read failed with unknown exception";
            }
            // Drain even on failure, before completion/fallback releases pins.
            if (cudaStreamSynchronize(slot.stream) != cudaSuccess)
                result = tl::make_unexpected(ErrorCode::GDS_IO_FAIL);
            if (result) completed.fetch_add(1, std::memory_order_relaxed);
            Trace("job_done", job->request_id, job->record_index);
            job->completion.set_value(result);
            if (job->host_completion) {
                const bool copied =
                    slot.host_stream &&
                    cudaStreamSynchronize(slot.host_stream) == cudaSuccess;
                job->host_completion->set_value(copied && result.has_value());
                Trace("host_done", job->request_id, job->record_index);
            }
        }
    }

    ReadResult Read(
        const LocalDiskReadLease& lease,
        const std::function<bool(size_t, std::vector<Slice>&)>&
            make_destinations,
        const std::vector<void*>& host_destinations,
        const GdsCompactScatter* compact = nullptr,
        std::shared_ptr<void> host_owner = {},
        std::vector<std::shared_future<bool>>* host_ready = nullptr) {
        const auto begin_ns = NowNs();
        std::shared_lock admission(lifecycle);
        if (lease.host_boot_id.empty() ||
            lease.host_boot_id != LocalHostBootId() || lease.inode == 0 ||
            lease.records.empty() || (!make_destinations && !compact) ||
            (!host_destinations.empty() &&
             lease.records.size() != host_destinations.size()))
            return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
        if (host_ready) {
            host_ready->clear();
            if (!host_owner || host_destinations.size() != lease.records.size())
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            host_ready->reserve(lease.records.size());
        }
        int id = -1;
        if (compact) {
            if (!compact->enqueue || compact->destination_ranges.empty() ||
                compact->record_bytes == 0)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            // Validate bounding ranges once. The caller validates the compact
            // geometry/slot map and holds its registration lock through drain.
            for (const auto& range : compact->destination_ranges) {
                const auto address = reinterpret_cast<uintptr_t>(range.ptr);
                cudaPointerAttributes attr{};
                if (!address || !range.size ||
                    cudaPointerGetAttributes(&attr, range.ptr) != cudaSuccess ||
                    attr.type != cudaMemoryTypeDevice ||
                    (id >= 0 && id != attr.device)) {
                    cudaGetLastError();
                    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
                }
                CUdeviceptr base = 0;
                size_t length = 0;
                if (cuMemGetAddressRange(&base, &length, address) !=
                        CUDA_SUCCESS ||
                    address < base || address - base >= length ||
                    range.size > length - (address - base))
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                id = attr.device;
            }
        }
        // The caller retains destinations through completion. Cache only within
        // this Read; a later request revalidates potentially reused addresses.
        std::map<uintptr_t, size_t> allocations;
        std::vector<Slice> destinations;
        for (size_t i = 0; i < lease.records.size(); ++i) {
            if (!compact && !make_destinations(i, destinations))
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            if (!host_destinations.empty()) {
                cudaPointerAttributes attr{};
                if (!host_destinations[i] ||
                    cudaPointerGetAttributes(&attr, host_destinations[i]) !=
                        cudaSuccess ||
                    attr.type != cudaMemoryTypeHost) {
                    cudaGetLastError();
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
            }
            if (compact) {
                if (lease.records[i].size != compact->record_bytes ||
                    lease.records[i].size > slot_bytes)
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            size_t bytes = 0;
            if (lease.records[i].size > slot_bytes ||
                destinations.size() > max_slices)
                return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
            for (const auto& s : destinations) {
                if (s.size > lease.records[i].size - bytes)
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                bytes += s.size;
                if (s.size == 0) continue;
                const auto address = reinterpret_cast<uintptr_t>(s.ptr);
                auto range = allocations.upper_bound(address);
                bool covered = false;
                if (range != allocations.begin()) {
                    --range;
                    covered = address - range->first < range->second;
                }
                if (!covered) {
                    cudaPointerAttributes attr{};
                    if (cudaPointerGetAttributes(&attr, s.ptr) != cudaSuccess) {
                        cudaGetLastError();
                        return tl::make_unexpected(
                            ErrorCode::GDS_NOT_AVAILABLE);
                    }
                    if (attr.type != cudaMemoryTypeDevice ||
                        (id >= 0 && id != attr.device))
                        return tl::make_unexpected(
                            ErrorCode::GDS_NOT_AVAILABLE);
                    CUdeviceptr base = 0;
                    size_t length = 0;
                    if (cuMemGetAddressRange(&base, &length, address) !=
                            CUDA_SUCCESS ||
                        address < base || address - base >= length)
                        return tl::make_unexpected(
                            ErrorCode::GDS_NOT_AVAILABLE);
                    id = attr.device;
                    range = allocations.emplace(base, length).first;
                }
                // Validate the complete slice, including when it starts in a
                // previously checked allocation. No CUDA query per fragment.
                if (address < range->first ||
                    address - range->first >= range->second ||
                    s.size > range->second - (address - range->first))
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (bytes != lease.records[i].size)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (id < 0) return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);

        const auto validated_ns = NowNs();
        uint64_t initialized_ns = validated_ns, admitted_ns = validated_ns;
        const uint64_t request_id = trace_fd < 0 ? 0 : ++trace_sequence;
        Trace("request", request_id, lease.records.size());
        std::vector<std::future<ReadResult>> futures;
        futures.reserve(lease.records.size());
        // Keep the turn until every submitted I/O and scatter has drained,
        // including after partial submission or worker failure. FIFO applies
        // when a validated request joins this pool, not to owner RPC arrival.
        std::optional<GdsReadRequestQueue::Request> turn;
        ReadResult result;
        try {
            Init(id);
            initialized_ns = NowNs();
            if (scheduler == "fifo") {
                turn.emplace(request_queue);
                turn->Wait();
            }
            admitted_ns = NowNs();
            Trace("admitted", request_id, lease.records.size());
            std::deque<std::unique_ptr<Job>> request_jobs;
            for (size_t i = 0; i < lease.records.size(); ++i) {
                auto job = std::make_unique<Job>();
                job->record = lease.records[i];
                job->request_id = request_id;
                job->record_index = i;
                job->device = lease.device;
                job->inode = lease.inode;
                job->make_destinations = make_destinations;
                if (compact) job->compact_scatter = compact->enqueue;
                if (!host_destinations.empty())
                    job->host_destination = host_destinations[i];
                if (host_ready) {
                    job->host_owner = host_owner;
                    host_ready->push_back(
                        job->host_completion.emplace().get_future().share());
                }
                auto future = job->completion.get_future();
                Trace("job_ready", request_id, i);
                if (scheduler == "round_robin") {
                    request_jobs.push_back(std::move(job));
                } else {
                    std::unique_lock lock(queue_mutex);
                    space.wait(lock, [this] {
                        return stop || queue.size() < 2 * workers;
                    });
                    if (stop) throw std::runtime_error("Staging pool stopped");
                    queue.push_back(std::move(job));
                }
                futures.push_back(std::move(future));
                if (scheduler == "fifo") ready.notify_one();
            }
            if (scheduler == "round_robin") {
                std::lock_guard lock(queue_mutex);
                if (stop) throw std::runtime_error("Staging pool stopped");
                round_robin.push_back(std::move(request_jobs));
                ready.notify_all();
            }
        } catch (const std::exception& error) {
            LOG(ERROR) << "GDS staging submission failed: " << error.what();
            result = tl::make_unexpected(ErrorCode::GDS_IO_FAIL);
        }
        // A failed member never returns while another member still writes GPU
        // memory. The original owner completion check remains mandatory.
        for (auto& future : futures) {
            try {
                auto status = future.get();
                if (!status) result = status;
            } catch (...) {
                result = tl::make_unexpected(ErrorCode::GDS_IO_FAIL);
            }
        }
        Trace("request_done", request_id, lease.records.size());
        if (summary_fd >= 0) {
            size_t host_pending = 0;
            if (host_ready) {
                for (const auto& f : *host_ready)
                    if (f.wait_for(std::chrono::seconds(0)) !=
                        std::future_status::ready)
                        ++host_pending;
            }
            uint64_t host_bytes = 0;
            if (!host_destinations.empty() && result)
                for (const auto& r : lease.records) host_bytes += r.size;
            const char* refill = host_destinations.empty() ? "skip"
                                 : host_ready              ? "async"
                                                           : "serial";
            char line[640];
            const int n = snprintf(
                line, sizeof(line),
                "{\"pid\":%d,\"start_ns\":%llu,\"end_ns\":%llu,\"records\":%zu,"
                "\"validation_ns\":%llu,\"initialization_ns\":%llu,\"queue_"
                "ns\":%llu,\"compact\":%s,"
                "\"refill\":\"%s\",\"host_bytes\":%llu,\"pending_at_gpu_"
                "return\":%zu,"
                "\"service_ns\":%llu,\"success\":%s}\n",
                getpid(), (unsigned long long)begin_ns,
                (unsigned long long)NowNs(), lease.records.size(),
                (unsigned long long)(validated_ns - begin_ns),
                (unsigned long long)(initialized_ns - validated_ns),
                (unsigned long long)(admitted_ns - initialized_ns),
                compact ? "true" : "false", refill,
                (unsigned long long)host_bytes, host_pending,
                (unsigned long long)(NowNs() - admitted_ns),
                result ? "true" : "false");
            if (n > 0 && size_t(n) < sizeof(line))
                (void)write(summary_fd, line, n);
        }
        return result;
    }
};

GdsReadStager::GdsReadStager(std::string path)
    : impl_(std::make_unique<Impl>(std::move(path))) {}
GdsReadStager::~GdsReadStager() = default;
tl::expected<void, ErrorCode> GdsReadStager::Read(
    const LocalDiskReadLease& lease,
    const std::vector<std::vector<Slice>>& destinations) {
    if (destinations.size() != lease.records.size())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    return impl_->Read(lease,
                       [&](size_t i, std::vector<Slice>& out) {
                           out = destinations[i];
                           return true;
                       },
                       {});
}
tl::expected<void, ErrorCode> GdsReadStager::ReadPrepared(
    const LocalDiskReadLease& lease,
    const std::function<bool(size_t, std::vector<Slice>&)>& destinations,
    const std::vector<void*>& host_destinations) {
    return impl_->Read(lease, destinations, host_destinations);
}
tl::expected<void, ErrorCode> GdsReadStager::ReadCompact(
    const LocalDiskReadLease& lease, const GdsCompactScatter& scatter,
    const std::vector<void*>& host_destinations) {
    return impl_->Read(lease, {}, host_destinations, &scatter);
}
tl::expected<void, ErrorCode> GdsReadStager::ReadWithHostFutures(
    const LocalDiskReadLease& lease,
    const std::function<bool(size_t, std::vector<Slice>&)>& destinations,
    const GdsCompactScatter* scatter, const std::vector<void*>& hosts,
    std::shared_ptr<void> owner, std::vector<std::shared_future<bool>>& ready) {
    return impl_->Read(lease, destinations, hosts, scatter, std::move(owner),
                       &ready);
}
uint64_t GdsReadStager::completed_records() const {
    return impl_->completed.load();
}
#else
struct GdsReadStager::Impl {};
GdsReadStager::GdsReadStager(std::string) {}
GdsReadStager::~GdsReadStager() = default;
tl::expected<void, ErrorCode> GdsReadStager::Read(
    const LocalDiskReadLease&, const std::vector<std::vector<Slice>>&) {
    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
}
tl::expected<void, ErrorCode> GdsReadStager::ReadPrepared(
    const LocalDiskReadLease&,
    const std::function<bool(size_t, std::vector<Slice>&)>&,
    const std::vector<void*>&) {
    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
}
tl::expected<void, ErrorCode> GdsReadStager::ReadCompact(
    const LocalDiskReadLease&, const GdsCompactScatter&,
    const std::vector<void*>&) {
    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
}
tl::expected<void, ErrorCode> GdsReadStager::ReadWithHostFutures(
    const LocalDiskReadLease&,
    const std::function<bool(size_t, std::vector<Slice>&)>&,
    const GdsCompactScatter*, const std::vector<void*>&, std::shared_ptr<void>,
    std::vector<std::shared_future<bool>>&) {
    return tl::make_unexpected(ErrorCode::GDS_NOT_AVAILABLE);
}
uint64_t GdsReadStager::completed_records() const { return 0; }
#endif
}  // namespace mooncake
