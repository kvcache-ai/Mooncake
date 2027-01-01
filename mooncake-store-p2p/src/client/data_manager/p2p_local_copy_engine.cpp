#include "client/data_manager/p2p_local_copy_engine.h"

#include <algorithm>
#include <utility>

#include <glog/logging.h>

#include "client/data_manager/transfer_coordinator.h"

namespace mooncake {
namespace {

constexpr size_t DEFAULT_CHUNK_BYTES = 4ULL * 1024 * 1024;

}  // namespace

P2PLocalCopyEngine::P2PLocalCopyEngine(const LocalTransferConfig& config,
                                       TransferCoordinator* coordinator,
                                       const CopierConfig& copier_config,
                                       std::shared_ptr<Clock> clock)
    : config_(config),
      copier_config_(copier_config),
      clock_(clock != nullptr ? std::move(clock)
                              : std::make_shared<SteadyClock>()) {
    // Registration order is priority order.
    //
    // In TE mode the TransferEngine copier goes first because that is what the
    // deployment asked for; it only accepts pairs it can actually serve (a
    // host-addressable source and a registered destination), so everything
    // else still falls through to the paths below. A local DRAM-to-DRAM copy
    // is faster as a memcpy than as an engine round trip, and that ordering is
    // the price of honouring the configured mode rather than second-guessing
    // it.
    if (config.mode == LocalTransferMode::TE) {
        if (coordinator != nullptr && !config.te_endpoint.empty()) {
            (void)registry_.register_copier(
                CreateTransferEngineCopier(coordinator, config.te_endpoint));
        } else {
            LOG(WARNING)
                << "local_transfer_mode=TE but no "
                << (coordinator == nullptr ? "transfer coordinator"
                                           : "te_endpoint")
                << " is available; local copies will use the memory paths";
        }
    }
    (void)registry_.register_copier(CreateDramMemcpyCopier());
    // Last: it accepts everything, so anything registered after it would be
    // unreachable.
    (void)registry_.register_copier(
        CreateStagedReadWriteCopier(copier_config_.staging_buffer_bytes > 0
                                        ? copier_config_.staging_buffer_bytes
                                        : DEFAULT_CHUNK_BYTES));
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::register_copier(
    std::unique_ptr<Copier> copier) {
    return registry_.register_copier(std::move(copier));
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::run_(
    const CopyRequest& request) const {
    if (request.length == 0) return {};
    // The configured backstop, applied only when the caller has not set one of
    // its own: a migration that already carries a deadline must keep it, and a
    // request-path copy with no deadline should still not be able to hang on a
    // wedged device forever.
    CopyRequest bounded = request;
    if (!bounded.deadline.has_value() &&
        copier_config_.copy_timeout > std::chrono::milliseconds::zero()) {
        bounded.deadline = clock_->now() + copier_config_.copy_timeout;
    }
    const CopyRequest& effective = bounded;
    Copier* copier = registry_.route(effective.source, effective.destination);
    if (copier == nullptr) {
        // The staged copier accepts every pair, so reaching this means the
        // registry was built wrong rather than that the pair is exotic.
        unroutable_.fetch_add(1, std::memory_order_relaxed);
        LOG_EVERY_N(ERROR, 100)
            << "No copier accepted " << ToString(effective.source.domain)
            << " -> " << ToString(effective.destination.domain)
            << ", bytes=" << effective.length
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const CopyResult result = copier->copy(effective);
    copies_.fetch_add(1, std::memory_order_relaxed);
    bytes_.fetch_add(result.copied_bytes, std::memory_order_relaxed);
    if (!result.ok()) {
        failures_.fetch_add(1, std::memory_order_relaxed);
        LOG_EVERY_N(ERROR, 100)
            << "Local copy failed, source=" << ToString(effective.source.domain)
            << ", destination=" << ToString(effective.destination.domain)
            << ", requested=" << effective.length
            << ", copied=" << result.copied_bytes
            << ", error=" << result.status;
        return tl::make_unexpected(result.status);
    }
    return {};
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::copy(
    const ImmutableBlock& source, MutableBlock& destination) const {
    if (!source || !destination) {
        LOG_EVERY_N(ERROR, 100)
            << "Local copy requires valid source and destination blocks, error="
            << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const size_t total = source.size();
    if (destination.size() < total) {
        LOG(ERROR) << "Copy destination is too small, required=" << total
                   << ", provided=" << destination.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    BlockDataHandle* from = source.data_handle_for_copy();
    BlockDataHandle* into = destination.data_handle_for_copy();
    if (from == nullptr || into == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << "Local copy missing block handle, bytes=" << total
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    CopyRequest request;
    request.source = CopyEndpoint::from_handle(*from, 0, total, UUID{0, 0});
    request.destination =
        CopyEndpoint::from_handle(*into, 0, destination.size(), UUID{0, 0});
    request.length = total;
    return run_(request);
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::read_to_slices(
    const ImmutableBlock& source, const std::vector<Slice>& slices) const {
    if (!source) {
        LOG_EVERY_N(ERROR, 100)
            << __func__
            << ": empty source block, error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    BlockDataHandle* from = source.data_handle_for_copy();
    if (from == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": missing source handle, key=" << source.key()
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const size_t total = source.size();
    size_t offset = 0;
    for (const auto& slice : slices) {
        if (offset >= total) break;
        const size_t chunk = std::min(slice.size, total - offset);
        if (chunk == 0) continue;
        if (slice.ptr == nullptr) {
            LOG(ERROR) << "Read destination slice is null";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        CopyRequest request;
        request.source =
            CopyEndpoint::from_handle(*from, offset, chunk, UUID{0, 0});
        request.destination = CopyEndpoint::from_host(slice.ptr, chunk);
        if (config_.mode == LocalTransferMode::TE) {
            // The caller keeps the GET destination registered for TE writes.
            // Only the part of this slice covered by the object is transferred.
            request.destination.address =
                TransferAddress{reinterpret_cast<uintptr_t>(slice.ptr), chunk};
            request.destination.te_addressable = true;
        }
        request.length = chunk;
        auto copied = run_(request);
        if (!copied) return copied;
        offset += chunk;
    }
    if (offset != total) {
        LOG(ERROR) << "Read covered " << offset << " of " << total << " bytes";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::write_from_slices(
    const std::vector<Slice>& slices, MutableBlock& destination) const {
    if (!destination) {
        LOG_EVERY_N(ERROR, 100)
            << __func__
            << ": empty destination block, error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    BlockDataHandle* into = destination.data_handle_for_copy();
    if (into == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << __func__
            << ": missing destination handle, bytes=" << destination.size()
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    const size_t capacity = destination.size();
    size_t offset = 0;
    for (const auto& slice : slices) {
        if (slice.size == 0) continue;
        if (slice.ptr == nullptr) {
            LOG(ERROR) << "Write source slice is null";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (offset > capacity || slice.size > capacity - offset) {
            LOG(ERROR) << "Write of " << slice.size << " bytes at " << offset
                       << " does not fit a block of " << capacity;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        CopyRequest request;
        request.source = CopyEndpoint::from_host(slice.ptr, slice.size);
        request.destination =
            CopyEndpoint::from_handle(*into, offset, slice.size, UUID{0, 0});
        request.length = slice.size;
        auto copied = run_(request);
        if (!copied) return copied;
        offset += slice.size;
    }
    if (offset != capacity) {
        // Symmetric with ReadToSlices, and not merely tidy: a short slice set
        // used to return OK after writing a prefix, so the caller would
        // Complete() and commit a block whose tail is whatever the allocator
        // last left there. Put is safe today only because it happens to
        // allocate exactly the slice total.
        LOG(ERROR) << "Write covered " << offset << " of " << capacity
                   << " bytes";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> P2PLocalCopyEngine::read_to_buffer(
    const ImmutableBlock& source, void* destination, size_t size) const {
    if (!source || destination == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": empty source or null destination, bytes=" << size
            << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (size < source.size()) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": destination too small, required=" << source.size()
            << ", provided=" << size << ", error=" << ErrorCode::INVALID_PARAMS;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    BlockDataHandle* from = source.data_handle_for_copy();
    if (from == nullptr) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": missing source handle, key=" << source.key()
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    CopyRequest request;
    request.source =
        CopyEndpoint::from_handle(*from, 0, source.size(), UUID{0, 0});
    request.destination = CopyEndpoint::from_host(destination, size);
    request.length = source.size();
    return run_(request);
}

LocalCopyStats P2PLocalCopyEngine::stats() const {
    LocalCopyStats stats;
    stats.copies = copies_.load(std::memory_order_relaxed);
    stats.bytes = bytes_.load(std::memory_order_relaxed);
    stats.failures = failures_.load(std::memory_order_relaxed);
    stats.unroutable = unroutable_.load(std::memory_order_relaxed);
    for (const auto& capabilities : registry_.describe()) {
        stats.copier_names.push_back(capabilities.name);
    }
    stats.copier_uses = registry_.uses();
    return stats;
}

std::vector<CopierCapabilities> P2PLocalCopyEngine::describe() const {
    return registry_.describe();
}

}  // namespace mooncake
