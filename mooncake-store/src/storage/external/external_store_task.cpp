#include "storage/external/external_store_backend.h"

#include <algorithm>
#include <exception>
#include <limits>
#include <utility>

#include <glog/logging.h>

#include "pinned_buffer_pool.h"

namespace mooncake {

struct ExternalStoreTaskGuard::Staging {
    struct Transfer {
        size_t key, slice, offset;
        Slice target;
        const device::AcceleratorDevice* dev;
        int32_t device_id;
    };
    std::shared_ptr<PinnedBufferPool> pool;
    PinnedBufferPool::Buffer buffer;
    std::vector<Transfer> reads;

    static tl::expected<std::unique_ptr<Staging>, ErrorCode> Prepare(
        const std::shared_ptr<PinnedBufferPool>& pool,
        const std::vector<std::vector<Slice>>& slices, bool write,
        std::vector<std::vector<Slice>>& staged) {
        auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
        if (runtime.Devices().empty()) return nullptr;

        // Host slices count toward read offsets but need no staging space.
        std::vector<Transfer> transfers;
        size_t bytes = 0;
        for (size_t i = 0; i < slices.size(); ++i) {
            size_t offset = 0;
            for (size_t j = 0; j < slices[i].size(); ++j) {
                const auto& s = slices[i][j];
                if (!s.size) continue;
                device::PointerInfo info;
                if (auto* dev = runtime.FindDeviceForPointer(s.ptr, &info)) {
                    if (s.size > std::numeric_limits<size_t>::max() - bytes)
                        return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
                    transfers.push_back({i, j, offset, s, dev, info.device_id});
                    bytes += s.size;
                }
                if (!write) offset += s.size;
            }
        }
        if (transfers.empty()) return nullptr;
        if (!pool) return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);

        auto staging = std::make_unique<Staging>();
        staging->pool = pool;
        staging->buffer = pool->Acquire(bytes);

        staged = slices;
        auto* host = staging->buffer.data;
        for (const auto& t : transfers) {
            if (write) {
                t.dev->SetContext(t.device_id);
                if (!t.dev->Copy(host, t.target.ptr, t.target.size,
                                 device::CopyDirection::kDeviceToHost))
                    return tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
            staged[t.key][t.slice].ptr = host;
            host += t.target.size;
        }
        if (!write) staging->reads = std::move(transfers);
        return staging;
    }

    void CopyBack(const std::vector<size_t>& actual_sizes,
                  std::vector<tl::expected<void, ErrorCode>>& results) const {
        const auto* host = buffer.data;
        for (const auto& r : reads) {
            // Failed and short reads still occupy their full slots.
            const auto* src = host;
            host += r.target.size;
            if (r.key >= results.size() || !results[r.key]) continue;
            if (r.key >= actual_sizes.size()) {
                results[r.key] = tl::unexpected(ErrorCode::INVALID_READ);
                continue;
            }
            const auto actual = actual_sizes[r.key];
            if (r.offset >= actual) continue;
            r.dev->SetContext(r.device_id);
            if (!r.dev->Copy(r.target.ptr, src,
                             std::min(r.target.size, actual - r.offset),
                             device::CopyDirection::kHostToDevice))
                results[r.key] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
    }

    ~Staging() {
        if (!buffer.data) return;
        try {
            pool->Release(std::move(buffer));
        } catch (const std::bad_alloc&) {
            LOG_EVERY_N(WARNING, 100)
                << "Failed to cache external staging buffer";
        }
    }
};

ExternalStoreTaskGuard::ExternalStoreTaskGuard() = default;

ExternalStoreTaskGuard::ExternalStoreTaskGuard(
    std::shared_ptr<ExternalStoreBackend> backend,
    ExternalStoreBackend::TaskHandle task)
    : backend_(std::move(backend)), task_(task) {}

ExternalStoreTaskGuard::~ExternalStoreTaskGuard() { Drain(); }

void ExternalStoreTaskGuard::Drain() noexcept {
    auto task = std::exchange(task_, std::nullopt);
    auto backend = std::move(backend_);
    auto staging = std::move(staging_);
    if (!task) return;
    try {
        ExternalStoreBackend::TaskOutput output;
        (void)backend->Wait(*task, output);
    } catch (const std::exception& e) {
        LOG(ERROR) << "External store task threw during cleanup: " << e.what();
    } catch (...) {
        LOG(ERROR) << "External store task threw during cleanup";
    }
}

ExternalStoreTaskGuard::ExternalStoreTaskGuard(
    ExternalStoreTaskGuard&& other) noexcept
    : staging_(std::move(other.staging_)),
      backend_(std::move(other.backend_)),
      task_(std::exchange(other.task_, std::nullopt)) {}

ExternalStoreTaskGuard& ExternalStoreTaskGuard::operator=(
    ExternalStoreTaskGuard&& other) {
    if (this != &other) {
        Drain();
        staging_ = std::move(other.staging_);
        backend_ = std::move(other.backend_);
        task_ = std::exchange(other.task_, std::nullopt);
    }
    return *this;
}

tl::expected<ExternalStoreTaskGuard, ErrorCode> ExternalStoreTaskGuard::Submit(
    std::shared_ptr<ExternalStoreBackend> backend,
    const std::shared_ptr<PinnedBufferPool>& pool,
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices, bool write,
    const std::vector<std::vector<size_t>>* offsets) try {
    if (!backend || slices.size() != keys.size() ||
        (offsets && offsets->size() != keys.size()))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    const auto caps = backend->Capabilities();
    if (offsets &&
        !(write ? caps.supports_range_write : caps.supports_range_read))
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);

    std::unique_ptr<Staging> staging;
    std::vector<std::vector<Slice>> staged;
    if (!caps.supports_device_memory) {
        auto prepared = Staging::Prepare(pool, slices, write, staged);
        if (!prepared) return tl::unexpected(prepared.error());
        staging = std::move(*prepared);
    }

    const auto& active = staging ? staged : slices;
    auto submitted =
        write ? (offsets ? backend->BatchPutRangesAsync(keys, active, *offsets)
                         : backend->BatchPutAsync(keys, active))
              : (offsets ? backend->BatchGetRangesAsync(keys, active, *offsets)
                         : backend->BatchGetAsync(keys, active));
    if (!submitted) return tl::unexpected(submitted.error());
    ExternalStoreTaskGuard guard(std::move(backend), *submitted);
    guard.staging_ = std::move(staging);
    return guard;
} catch (const std::bad_alloc&) {
    return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
}

std::vector<tl::expected<void, ErrorCode>> ExternalStoreTaskGuard::Wait(
    ExternalStoreBackend::TaskOutput& output) {
    auto task = std::exchange(task_, std::nullopt);
    auto backend = std::move(backend_);
    auto staging = std::move(staging_);
    output = {};
    if (!task) return {};
    auto results = backend->Wait(*task, output);
    if (staging) staging->CopyBack(output.actual_sizes, results);
    return results;
}

}  // namespace mooncake
