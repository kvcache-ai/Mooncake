#include "storage/distributed/kvcs/kvcs_capi_driver.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstring>
#include <limits>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"
#include "storage/distributed/kvcs/kvcs_driver.h"

#ifdef MOONCAKE_HAVE_KVCS_SDK
#include <kvcs_capi.h>
#endif

namespace mooncake {
namespace {
#ifdef MOONCAKE_HAVE_KVCS_SDK

struct Config {
    std::string socket = "/var/run/kvcs/efc-grpc.sock";
    uint64_t max_value_size = 4ULL * 1024 * 1024;
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    int max_keys_per_batch = 8;
    // These size worker pools inside the KVCS low-level SDK client (EFC),
    // not Mooncake and not DFS: GET dispatches read ring I/O, SET dispatches
    // write ring I/O, and SIMPLE runs existence and layout queries. The SDK
    // itself defaults to 4/4/2; Mooncake overrides that, because the
    // generated config always carries a value and 1 would serialize a client
    // the SDK expects to run four reads on.
    //
    // GET defaults to 32. Cold 720 KiB reads from 16 processes measured
    // 3259/3558/3366/2996 MiB/s on the bare SDK at 16/32/64/128 ring Get
    // workers, and 3177/3212/3046/2886 MiB/s through this read path, so 32
    // is the knee and doubling it again loses throughput. SET stays at the
    // SDK default of 4. SIMPLE stays at 8, wider than the SDK default of 2,
    // because existence and layout queries fan out.
    int get_workers = 32;
    int set_workers = 4;
    int simple_workers = 8;
    // Sub-batches the Mooncake adapter keeps in flight over this client. The
    // window hides per-call latency and holds no shm, so it is sized apart
    // from the ring workers above. Zero keeps one sub-batch at a time.
    int read_window = 8;
    uint64_t operation_timeout_ms = 30000;
};

tl::expected<Config, ErrorCode> ReadConfig() {
    Config config;
    using Variables = KvcsEnvironmentVariables;
    config.socket = Environ::ReadOr(Variables::MOONCAKE_KVCS_EFC_SOCKET,
                                    std::move(config.socket));
    config.max_value_size = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_VALUE_SIZE, config.max_value_size);
    const int max_key_size =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_MAX_KEY_SIZE,
                        static_cast<int>(config.max_key_size));
    config.max_keys_per_batch = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_KEYS_PER_BATCH, config.max_keys_per_batch);
    config.get_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_GET_WORKERS,
                                         config.get_workers);
    config.set_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_SET_WORKERS,
                                         config.set_workers);
    config.simple_workers = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_SIMPLE_WORKERS, config.simple_workers);
    config.read_window = Environ::ReadOr(Variables::MOONCAKE_KVCS_READ_WINDOW,
                                         config.read_window);
    config.operation_timeout_ms =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_OPERATION_TIMEOUT_MS,
                        config.operation_timeout_ms);

    const uint64_t timeout_limit =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000000);
    if (config.socket.empty() || config.max_value_size == 0 ||
        config.max_value_size >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        max_key_size <= 0 || max_key_size > static_cast<int>(kKvcsMaxKeySize) ||
        config.max_keys_per_batch <= 0 || config.get_workers < 0 ||
        config.set_workers < 0 || config.simple_workers < 0 ||
        config.read_window < 0 || config.operation_timeout_ms == 0 ||
        config.operation_timeout_ms > timeout_limit) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_key_size = static_cast<uint32_t>(max_key_size);
    // Every ring worker reserves IOV shm sized by the batch depth and the
    // value ceiling, so state the footprint: a registration that overruns
    // the shm budget surfaces only as a failed driver creation.
    const auto workers = static_cast<int64_t>(config.get_workers) +
                         config.set_workers + config.simple_workers;
    LOG(INFO) << "KVCS low-level IOV shm estimate: "
              << (workers * config.max_keys_per_batch *
                  static_cast<int64_t>(config.max_value_size)) /
                     (1024 * 1024)
              << " MiB (" << config.get_workers << " get + "
              << config.set_workers << " set + " << config.simple_workers
              << " simple workers x " << config.max_keys_per_batch << " keys x "
              << config.max_value_size / (1024 * 1024)
              << " MiB values), read window " << config.read_window;
    return config;
}

ErrorCode CallError(int status) {
    const auto code = status < 0 ? -static_cast<int64_t>(status) : status;
    switch (code) {
        case KVCS_NOT_FOUND:
        case KVCS_NAMESPACE_NOT_FOUND:
            return ErrorCode::OBJECT_NOT_FOUND;
        case KVCS_INCOMPLETE:
        case KVCS_UNAVAILABLE:
        case KVCS_INVALID_MOUNT_POINT:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case KVCS_RESOURCE_EXHAUSTED:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case KVCS_BUFFER_TOO_SMALL:
            return ErrorCode::FILE_READ_FAIL;
        case KVCS_INVALID_ARGUMENT:
            return ErrorCode::INVALID_PARAMS;
        case KVCS_ALREADY_EXISTS:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode ItemError(int status) {
    const auto code = status < 0 ? -static_cast<int64_t>(status) : status;
    switch (code) {
        case ENOENT:
            return ErrorCode::OBJECT_NOT_FOUND;
        case EEXIST:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case ENOSPC:
        case ENOMEM:
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case EAGAIN:
            // Deferred-delete tombstone window: retryable pressure, not a
            // permanent failure.
            return ErrorCode::NO_AVAILABLE_HANDLE;
        case ENODEV:
            return ErrorCode::DFS_SERVICE_UNAVAILABLE;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        case EINVAL:
        case E2BIG:
        case ENAMETOOLONG:
            return ErrorCode::INVALID_PARAMS;
        default:
            return ErrorCode::INTERNAL_ERROR;
    }
}

// A delete of a key the provider does not hold is idempotent success. The SDK
// reports the miss with the status-code convention ("0 = OK, NotFound counts
// as OK") while other per-item results use errno values, so accept the miss
// in either spelling instead of turning it into an internal error.
bool IsMissingDeleteStatus(int status) {
    return status == -KVCS_NOT_FOUND ||
           ItemError(status) == ErrorCode::OBJECT_NOT_FOUND;
}

int64_t DeadlineNs(uint64_t timeout_ms) {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    const int64_t ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
    const uint64_t increment = timeout_ms * 1000000;
    return increment >= static_cast<uint64_t>(INT64_MAX - ns)
               ? INT64_MAX
               : ns + static_cast<int64_t>(increment);
}

template <typename Results>
Results Errors(size_t count, ErrorCode error) {
    Results results;
    results.reserve(count);
    for (size_t i = 0; i < count; ++i)
        results.emplace_back(tl::make_unexpected(error));
    return results;
}

template <typename T, typename IsValid>
std::vector<size_t> CollectValidIndices(std::span<const T> items,
                                        IsValid&& is_valid,
                                        KvcsIoResults& results) {
    std::vector<size_t> indices;
    indices.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        if (is_valid(items[i]))
            indices.push_back(i);
        else
            results[i] = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return indices;
}

void SetBatchError(KvcsIoResults& results, const std::vector<size_t>& indices,
                   size_t begin, size_t count, ErrorCode error) {
    for (size_t i = 0; i < count; ++i)
        results[indices[begin + i]] = tl::make_unexpected(error);
}

// Shared by both drivers: a request is well formed when its key is encodable,
// its declared size is non-zero and inside the provider value limit, and its
// slices cover exactly that size.
template <typename Request>
bool ValidIoRequest(const Request& request, uint32_t max_key_size,
                    uint64_t max_value_size) {
    if (!IsKvcsKeyStringSafe(request.logical_key, max_key_size) ||
        request.size == 0 || request.size > max_value_size ||
        request.slices.empty() || request.slices.size() > INT_MAX)
        return false;
    uint64_t size = 0;
    for (const auto& slice : request.slices) {
        if (!slice.ptr || !slice.size || slice.size > request.size - size)
            return false;
        size += slice.size;
    }
    return size == request.size;
}

class KvcsLowLevelDriver final : public KvcsDriver {
   public:
    KvcsLowLevelDriver(Config config, uint32_t index)
        : config_(std::move(config)), options_{.mountpoint_index = index} {}
    ~KvcsLowLevelDriver() override {
        if (client_) kvcs_ll_client_destroy(client_);
    }

    tl::expected<void, ErrorCode> Init() override {
        if (client_) return {};
        kvcs_ll_config_t config{};
        config.efc_socket = config_.socket.c_str();
        config.max_key_size = static_cast<int>(config_.max_key_size);
        config.max_value_size = static_cast<int64_t>(config_.max_value_size);
        config.max_keys_per_batch = config_.max_keys_per_batch;
        config.get_workers = config_.get_workers;
        config.set_workers = config_.set_workers;
        config.simple_workers = config_.simple_workers;
        client_ = kvcs_ll_create(&config);
        if (!client_)
            return tl::make_unexpected(
                errno == EINVAL ? ErrorCode::INVALID_PARAMS
                                : ErrorCode::DFS_SERVICE_UNAVAILABLE);
        return {};
    }
    uint64_t MaxValueSize() const override { return config_.max_value_size; }
    uint32_t MaxKeySize() const override { return config_.max_key_size; }
    size_t MaxBatchKeys() const override { return config_.max_keys_per_batch; }
    size_t ReadConcurrency() const override { return config_.get_workers; }
    size_t ReadWindow() const override {
        if (config_.get_workers == 0) return 0;
        return std::max<size_t>(1, static_cast<size_t>(config_.read_window));
    }

    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        if (!client_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::vector<kvcs_mountpoint_stat_t> native(KVCS_MOUNTPOINT_MAX);
        int count = 0;
        const int call = kvcs_ll_mp_stat(
            client_, native.data(), static_cast<int>(native.size()), &count,
            DeadlineNs(config_.operation_timeout_ms));
        if (call < 0) return tl::make_unexpected(CallError(call));
        if (count < 0 || static_cast<size_t>(count) > native.size())
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);

        std::vector<KvcsMountpointStat> stats;
        stats.reserve(static_cast<size_t>(count));
        for (int i = 0; i < count; ++i) {
            const auto& stat = native[static_cast<size_t>(i)];
            const auto* end = static_cast<const char*>(
                std::memchr(stat.id, '\0', KVCS_MOUNTPOINT_ID_MAX));
            const size_t id_size = end ? static_cast<size_t>(end - stat.id)
                                       : KVCS_MOUNTPOINT_ID_MAX;
            stats.push_back({.index = stat.index,
                             .id = std::string(stat.id, id_size),
                             .total_bytes = stat.total_bytes,
                             .used_bytes = stat.used_bytes});
        }
        return stats;
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests, [this](const auto& request) { return Valid(request); },
            results);
        if (valid_indices.empty()) return results;

        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<std::vector<const void*>> pointers(count);
            std::vector<std::vector<size_t>> sizes(count);
            std::vector<kvcs_ll_put_item_t> items(count);
            std::vector<kvcs_put_result_t> native(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                pointers[i].reserve(request.slices.size());
                sizes[i].reserve(request.slices.size());
                for (const auto& slice : request.slices) {
                    pointers[i].push_back(slice.ptr);
                    sizes[i].push_back(slice.size);
                }
                items[i] = {.key = request.logical_key.c_str(),
                            .value_segs = pointers[i].data(),
                            .seg_lens = sizes[i].data(),
                            .seg_count = static_cast<int>(sizes[i].size())};
            }
            const int call = kvcs_ll_batch_put(
                client_, items.data(), static_cast<int>(count), native.data(),
                static_cast<int>(count),
                DeadlineNs(config_.operation_timeout_ms), &options_);
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    native[i].status != 0
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ItemError(native[i].status)))
                        : tl::expected<void, ErrorCode>();
            }
        }
        return results;
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        return BatchGetUntil(requests, ReadDeadlineNs());
    }

    int64_t ReadDeadlineNs() const override {
        return DeadlineNs(config_.operation_timeout_ms);
    }

    KvcsIoResults BatchGetUntil(std::span<const KvcsIoRequest> requests,
                                int64_t deadline_ns) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests,
            [this](const auto& request) {
                return request.slices.size() == 1 && Valid(request);
            },
            results);

        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<kvcs_ll_get_item_t> items(count);
            std::vector<void*> buffers(count);
            std::vector<size_t> capacities(count);
            std::vector<int> statuses(count);
            std::vector<size_t> lengths(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                items[i] = {.key = request.logical_key.c_str()};
                buffers[i] = request.slices.front().ptr;
                capacities[i] = static_cast<size_t>(request.size);
            }
            const auto now =
                std::chrono::steady_clock::now().time_since_epoch();
            if (std::chrono::duration_cast<std::chrono::nanoseconds>(now)
                    .count() >= deadline_ns) {
                SetBatchError(results, valid_indices, begin, count,
                              ErrorCode::RPC_TIMEOUT);
                continue;
            }
            const int call = kvcs_ll_batch_get_into(
                client_, items.data(), static_cast<int>(count), buffers.data(),
                capacities.data(), statuses.data(), lengths.data(), deadline_ns,
                &options_);
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                const auto& request = requests[result_index];
                if (statuses[i] == 0) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }
                if (statuses[i] < 0) {
                    results[result_index] =
                        tl::make_unexpected(ItemError(statuses[i]));
                    continue;
                }
                if (lengths[i] != request.size) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                    continue;
                }
                results[result_index] = {};
            }
        }
        return results;
    }

    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto valid_indices = CollectValidIndices(
            keys,
            [this](const ObjectKey& key) {
                return IsKvcsKeyStringSafe(key, config_.max_key_size);
            },
            results);

        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<const char*> pointers(count);
            std::vector<int> statuses(count);
            for (size_t i = 0; i < count; ++i)
                pointers[i] = keys[valid_indices[begin + i]].c_str();
            const int call = kvcs_ll_batch_delete(
                client_, pointers.data(), static_cast<int>(count),
                statuses.data(), static_cast<int>(count),
                DeadlineNs(config_.operation_timeout_ms), &options_);
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    statuses[i] != 0 && !IsMissingDeleteStatus(statuses[i])
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ItemError(statuses[i])))
                        : tl::expected<void, ErrorCode>();
            }
        }
        return results;
    }

    KvcsIoResults BatchQuery(std::span<const ObjectKey> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto valid_indices = CollectValidIndices(
            keys,
            [this](const ObjectKey& key) {
                return IsKvcsKeyStringSafe(key, config_.max_key_size);
            },
            results);
        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<const char*> probe_keys(count);
            for (size_t i = 0; i < count; ++i)
                probe_keys[i] = keys[valid_indices[begin + i]].c_str();
            std::vector<kvcs_query_result_t> probe(count);
            const int query_call = kvcs_ll_batch_query(
                client_, probe_keys.data(), static_cast<int>(count),
                probe.data(), static_cast<int>(count),
                DeadlineNs(config_.operation_timeout_ms), &options_);
            if (query_call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(query_call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    std::strcmp(probe[i].status, "ok") == 0
                        ? tl::expected<void, ErrorCode>()
                        : tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            kvcs_query_result_free(probe.data(),
                                   static_cast<int>(probe.size()));
        }
        return results;
    }

   private:
    template <typename Request>
    bool Valid(const Request& request) const {
        return ValidIoRequest(request, config_.max_key_size,
                              config_.max_value_size);
    }

    Config config_;
    kvcs_ll_batch_opts_t options_;
    kvcs_ll_client_t* client_ = nullptr;
};

// ---------------------------------------------------------------------------
// Standard (control-plane) driver
//
// Standard mode keeps replica placement in the provider control plane, so the
// same key is readable from any client that can reach a disk-pool node. That
// is what makes disk pools available on nodes that do not mount them. The
// driver never asks for a replica location: an unhinted request lets the SDK
// pick a healthy replica and fall back to a remote node on its own.
// ---------------------------------------------------------------------------
struct StandardConfig {
    std::string socket = "/var/run/kvcs/efc-grpc.sock";
    std::string name_space = "mooncake";
    std::vector<std::string> redis_endpoints;
    std::string redis_password;
    // 0 keeps the SDK default (16).
    int redis_pool_size = 0;
    uint64_t max_value_size = 4ULL * 1024 * 1024;
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    // 0 keeps the SDK defaults for the ring chunk and worker pools.
    int max_keys_per_batch = 0;
    int get_workers = 0;
    int set_workers = 0;
    int simple_workers = 0;
    uint64_t operation_timeout_ms = 30000;
};

tl::expected<StandardConfig, ErrorCode> ReadStandardConfig() {
    StandardConfig config;
    using Variables = KvcsEnvironmentVariables;
    config.socket = Environ::ReadOr(Variables::MOONCAKE_KVCS_EFC_SOCKET,
                                    std::move(config.socket));
    config.name_space = Environ::ReadOr(Variables::MOONCAKE_KVCS_NAMESPACE,
                                        std::move(config.name_space));
    config.redis_password =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_REDIS_PASSWORD,
                        std::move(config.redis_password));
    config.redis_pool_size = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_REDIS_POOL_SIZE, config.redis_pool_size);
    config.max_value_size = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_VALUE_SIZE, config.max_value_size);
    const int max_key_size =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_MAX_KEY_SIZE,
                        static_cast<int>(config.max_key_size));
    config.max_keys_per_batch = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_MAX_KEYS_PER_BATCH, config.max_keys_per_batch);
    config.get_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_GET_WORKERS,
                                         config.get_workers);
    config.set_workers = Environ::ReadOr(Variables::MOONCAKE_KVCS_SET_WORKERS,
                                         config.set_workers);
    config.simple_workers = Environ::ReadOr(
        Variables::MOONCAKE_KVCS_SIMPLE_WORKERS, config.simple_workers);
    config.operation_timeout_ms =
        Environ::ReadOr(Variables::MOONCAKE_KVCS_OPERATION_TIMEOUT_MS,
                        config.operation_timeout_ms);

    // Standard mode is unusable without the control plane: an EFC socket alone
    // only reaches the mountpoints of this host, which is exactly the
    // limitation it is meant to lift.
    const auto endpoints =
        Environ::Read(Variables::MOONCAKE_KVCS_REDIS_ENDPOINTS);
    if (endpoints && !endpoints->empty()) {
        for (const auto token : SplitAsciiList(*endpoints, ',')) {
            if (token.find('\0') != std::string_view::npos)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            config.redis_endpoints.emplace_back(token);
        }
    }
    const uint64_t timeout_limit =
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() / 1000000);
    // kvcs_namespace_info_t::name is a 128-byte array.
    if (config.redis_endpoints.empty() || config.socket.empty() ||
        config.name_space.empty() || config.name_space.size() >= 128 ||
        config.name_space.find('\0') != std::string::npos ||
        config.redis_password.find('\0') != std::string::npos ||
        config.max_value_size == 0 ||
        config.max_value_size >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max()) ||
        max_key_size <= 0 || max_key_size > static_cast<int>(kKvcsMaxKeySize) ||
        config.max_keys_per_batch < 0 || config.redis_pool_size < 0 ||
        config.get_workers < 0 || config.set_workers < 0 ||
        config.simple_workers < 0 || config.operation_timeout_ms == 0 ||
        config.operation_timeout_ms > timeout_limit) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_key_size = static_cast<uint32_t>(max_key_size);
    return config;
}

class KvcsStandardDriver final : public KvcsDriver {
   public:
    explicit KvcsStandardDriver(StandardConfig config)
        : config_(std::move(config)) {}
    ~KvcsStandardDriver() override {
        if (client_) kvcs_client_destroy(client_);
    }

    tl::expected<void, ErrorCode> Init() override {
        if (client_) return {};
        std::vector<const char*> endpoints;
        endpoints.reserve(config_.redis_endpoints.size());
        for (const auto& endpoint : config_.redis_endpoints)
            endpoints.push_back(endpoint.c_str());

        kvcs_client_config_t config{};
        config.efc_socket = config_.socket.c_str();
        config.redis_endpoints = endpoints.data();
        config.redis_count = static_cast<int>(endpoints.size());
        config.redis_password = config_.redis_password.empty()
                                    ? nullptr
                                    : config_.redis_password.c_str();
        config.redis_pool_size = config_.redis_pool_size;
        config.max_key_size = static_cast<int>(config_.max_key_size);
        config.max_value_size = static_cast<int64_t>(config_.max_value_size);
        config.max_keys_per_batch = config_.max_keys_per_batch;
        config.get_workers = config_.get_workers;
        config.set_workers = config_.set_workers;
        config.simple_workers = config_.simple_workers;
        client_ = kvcs_client_create(&config);
        if (!client_)
            return tl::make_unexpected(
                errno == EINVAL ? ErrorCode::INVALID_PARAMS
                                : ErrorCode::DFS_SERVICE_UNAVAILABLE);
        auto ready = EnsureNamespace();
        if (!ready) {
            kvcs_client_destroy(client_);
            client_ = nullptr;
            return ready;
        }
        return {};
    }

    uint64_t MaxValueSize() const override { return config_.max_value_size; }
    uint32_t MaxKeySize() const override { return config_.max_key_size; }

    tl::expected<KvcsNamespaceUsage, ErrorCode> GetNamespaceUsage() override {
        if (!client_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        kvcs_namespace_info_t info{};
        const int status =
            kvcs_get_namespace(client_, config_.name_space.c_str(), &info);
        if (status < 0) return tl::make_unexpected(CallError(status));
        if (info.space_limit > 0 && info.space_used >= 0)
            return KvcsNamespaceUsage{
                .capacity_bytes = static_cast<uint64_t>(info.space_limit),
                .used_bytes = static_cast<uint64_t>(info.space_used)};
        // A namespace without a space limit only accounts physical bytes, so
        // fall back to the disk pool it spans. Both numbers then describe the
        // same pool and remain comparable.
        return PoolUsage();
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests, [this](const auto& request) { return Valid(request); },
            results);

        const size_t limit = ChunkLimit(valid_indices.size());
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<std::vector<const void*>> pointers(count);
            std::vector<std::vector<size_t>> sizes(count);
            std::vector<kvcs_put_item_t> items(count);
            std::vector<kvcs_put_result_t> native(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                pointers[i].reserve(request.slices.size());
                sizes[i].reserve(request.slices.size());
                for (const auto& slice : request.slices) {
                    pointers[i].push_back(slice.ptr);
                    sizes[i].push_back(slice.size);
                }
                items[i] = {.key = request.logical_key.c_str(),
                            .value_segs = pointers[i].data(),
                            .seg_lens = sizes[i].data(),
                            .seg_count = static_cast<int>(sizes[i].size()),
                            .shard_id = 0,
                            .total_shard = 1,
                            .location = nullptr,
                            .meta = nullptr,
                            .meta_count = 0};
            }
            const int call = kvcs_batch_put(
                client_, config_.name_space.c_str(), items.data(),
                static_cast<int>(count), native.data(), static_cast<int>(count),
                DeadlineNs(config_.operation_timeout_ms));
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    native[i].status != 0
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ItemError(native[i].status)))
                        : tl::expected<void, ErrorCode>();
            }
        }
        return results;
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        if (!client_)
            return Errors<KvcsIoResults>(requests.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(requests.size());
        auto valid_indices = CollectValidIndices(
            requests,
            [this](const auto& request) {
                return request.slices.size() == 1 && Valid(request);
            },
            results);

        const size_t limit = ChunkLimit(valid_indices.size());
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<kvcs_get_item_t> items(count);
            std::vector<void*> buffers(count);
            std::vector<size_t> capacities(count);
            std::vector<int> statuses(count);
            std::vector<size_t> lengths(count);
            for (size_t i = 0; i < count; ++i) {
                const auto& request = requests[valid_indices[begin + i]];
                items[i] = {
                    .key = request.logical_key.c_str(),
                    .shard_id = 0,
                    .location = nullptr,
                    .expected_value_size = static_cast<size_t>(request.size),
                    .meta = nullptr,
                    .meta_count = 0};
                buffers[i] = request.slices.front().ptr;
                capacities[i] = static_cast<size_t>(request.size);
            }
            const int call = kvcs_batch_get_into(
                client_, config_.name_space.c_str(), items.data(),
                static_cast<int>(count), buffers.data(), capacities.data(),
                statuses.data(), lengths.data(),
                DeadlineNs(config_.operation_timeout_ms));
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                const auto& request = requests[result_index];
                if (statuses[i] == 0) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }
                if (statuses[i] < 0) {
                    // A short buffer is a read failure here; the caller already
                    // bounded the request by the Master-recorded size.
                    results[result_index] = tl::make_unexpected(
                        statuses[i] == -ENOSPC ? ErrorCode::FILE_READ_FAIL
                                               : ItemError(statuses[i]));
                    continue;
                }
                if (lengths[i] != request.size) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
                    continue;
                }
                results[result_index] = {};
            }
        }
        return results;
    }

    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto valid_indices = CollectValidIndices(
            keys,
            [this](const ObjectKey& key) {
                return IsKvcsKeyStringSafe(key, config_.max_key_size);
            },
            results);

        const size_t limit = ChunkLimit(valid_indices.size());
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<kvcs_delete_item_t> items(count);
            std::vector<kvcs_delete_result_t> native(count);
            for (size_t i = 0; i < count; ++i)
                items[i] = {.key = keys[valid_indices[begin + i]].c_str(),
                            .shard_id = 0,
                            .location = nullptr};
            const int call = kvcs_batch_delete_items(
                client_, config_.name_space.c_str(), items.data(),
                static_cast<int>(count), native.data(), static_cast<int>(count),
                DeadlineNs(config_.operation_timeout_ms));
            if (call < 0) {
                SetBatchError(results, valid_indices, begin, count,
                              CallError(call));
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                results[result_index] =
                    native[i].status != 0 &&
                            !IsMissingDeleteStatus(native[i].status)
                        ? tl::expected<void, ErrorCode>(
                              tl::make_unexpected(ItemError(native[i].status)))
                        : tl::expected<void, ErrorCode>();
            }
        }
        return results;
    }

    KvcsIoResults BatchQuery(std::span<const ObjectKey> keys) override {
        if (!client_)
            return Errors<KvcsIoResults>(keys.size(),
                                         ErrorCode::INTERNAL_ERROR);
        KvcsIoResults results(keys.size());
        auto valid_indices = CollectValidIndices(
            keys,
            [this](const ObjectKey& key) {
                return IsKvcsKeyStringSafe(key, config_.max_key_size);
            },
            results);

        kvcs_query_opts_t options{};
        // The location store can miss a G3.5 key. Follow the SDK read default
        // and query the kvstore fallback so an idempotent re-offload is not
        // misclassified as absent.
        options.kvstore_fallback = 1;
        const size_t limit = ChunkLimit(valid_indices.size());
        for (size_t begin = 0; begin < valid_indices.size(); begin += limit) {
            const size_t count = std::min(limit, valid_indices.size() - begin);
            std::vector<const char*> probe_keys(count);
            for (size_t i = 0; i < count; ++i)
                probe_keys[i] = keys[valid_indices[begin + i]].c_str();
            std::vector<kvcs_query_result_t> probe(count);
            const int query_call = kvcs_batch_query(
                client_, config_.name_space.c_str(), probe_keys.data(),
                static_cast<int>(count), &options, probe.data(),
                static_cast<int>(count));
            if (query_call < 0) {
                kvcs_query_result_free(probe.data(),
                                       static_cast<int>(probe.size()));
                SetBatchError(results, valid_indices, begin, count,
                              CallError(query_call));
                continue;
            }
            if (static_cast<size_t>(query_call) != count) {
                kvcs_query_result_free(probe.data(),
                                       static_cast<int>(probe.size()));
                SetBatchError(results, valid_indices, begin, count,
                              ErrorCode::INTERNAL_ERROR);
                continue;
            }
            for (size_t i = 0; i < count; ++i) {
                const size_t result_index = valid_indices[begin + i];
                if (std::strcmp(probe[i].status, "ok") == 0) {
                    results[result_index] = tl::expected<void, ErrorCode>();
                } else if (std::strcmp(probe[i].status, "not_found") == 0) {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                } else {
                    results[result_index] =
                        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
            }
            kvcs_query_result_free(probe.data(),
                                   static_cast<int>(probe.size()));
        }
        return results;
    }

   private:
    tl::expected<void, ErrorCode> EnsureNamespace() {
        kvcs_namespace_info_t info{};
        const int status =
            kvcs_get_namespace(client_, config_.name_space.c_str(), &info);
        if (status == 0) return {};
        if (status != -KVCS_NAMESPACE_NOT_FOUND)
            return tl::make_unexpected(CallError(status));
        // An unlimited namespace is the provider default; capacity then comes
        // from the disk pool (see GetNamespaceUsage).
        kvcs_create_ns_opts_t options{};
        const int created = kvcs_create_namespace(
            client_, config_.name_space.c_str(), &options);
        if (created == 0 || created == -KVCS_ALREADY_EXISTS) return {};
        return tl::make_unexpected(CallError(created));
    }

    tl::expected<KvcsNamespaceUsage, ErrorCode> PoolUsage() {
        constexpr size_t kMaxNodes = 1024;
        std::vector<kvcs_node_info_t> nodes(kMaxNodes);
        const int count = kvcs_get_nodes(client_, nullptr, nodes.data(),
                                         static_cast<int>(nodes.size()));
        if (count < 0) return tl::make_unexpected(CallError(count));
        if (static_cast<size_t>(count) > nodes.size())
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        if (static_cast<size_t>(count) == nodes.size()) {
            LOG(WARNING) << "KVCS Standard pool listing reached the "
                         << kMaxNodes
                         << " node cap; capacity may be underestimated";
        }
        uint64_t total = 0;
        uint64_t used = 0;
        for (int i = 0; i < count; ++i) {
            const auto& node = nodes[static_cast<size_t>(i)];
            if (node.total_bytes <= 0 || node.used_bytes < 0) continue;
            total += static_cast<uint64_t>(node.total_bytes);
            used += static_cast<uint64_t>(node.used_bytes);
        }
        return KvcsNamespaceUsage{.capacity_bytes = total, .used_bytes = used};
    }

    size_t ChunkLimit(size_t item_count) const {
        const size_t limit = static_cast<size_t>(config_.max_keys_per_batch);
        // 0 leaves chunking to the SDK, so send the batch in one call.
        return limit == 0 ? std::max<size_t>(item_count, 1) : limit;
    }

    template <typename Request>
    bool Valid(const Request& request) const {
        return ValidIoRequest(request, config_.max_key_size,
                              config_.max_value_size);
    }

    StandardConfig config_;
    kvcs_client_t* client_ = nullptr;
};

#endif  // MOONCAKE_HAVE_KVCS_SDK
}  // namespace

tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index) {
#ifdef MOONCAKE_HAVE_KVCS_SDK
    if (mountpoint_index == 0)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto config = ReadConfig();
    if (!config) return tl::make_unexpected(config.error());
    return std::unique_ptr<KvcsDriver>(
        std::make_unique<KvcsLowLevelDriver>(*config, mountpoint_index));
#else
    (void)mountpoint_index;
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode>
CreateKvcsStandardDriver() {
#ifdef MOONCAKE_HAVE_KVCS_SDK
    auto config = ReadStandardConfig();
    if (!config) return tl::make_unexpected(config.error());
    return std::unique_ptr<KvcsDriver>(
        std::make_unique<KvcsStandardDriver>(std::move(*config)));
#else
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace mooncake
