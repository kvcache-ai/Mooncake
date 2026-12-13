#include "storage/distributed/kvcs/kvcs_capi_driver.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <future>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstdint>
#include <condition_variable>
#include <deque>
#include <functional>
#include <thread>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <glog/logging.h>

#include "../object_storage_signing.h"
#include "ascii_string.h"
#include "integer_parser.h"
#include "storage/distributed/kvcs/kvcs_driver.h"

#ifdef MOONCAKE_HAVE_KVCS_SDK
#include <kvcs_capi.h>
#endif

namespace mooncake {
namespace {

#ifdef MOONCAKE_HAVE_KVCS_SDK

constexpr uint64_t kStandardDefaultMaxValueSize = 4ULL * 1024 * 1024;
constexpr uint64_t kDefaultOperationTimeoutMs = 30'000;
constexpr uint64_t kDefaultQueryOperationTimeoutMs = 50;
constexpr std::string_view kDefaultEfcSocket = "/var/run/kvcs/efc-grpc.sock";
constexpr std::string_view kLowLevelPartSuffixPrefix = ".part_";
constexpr std::string_view kLowLevelManifestSuffix = ".manifest";
constexpr uint32_t kMutationGateKeySize = 65;

bool IsReservedMutationKey(std::string_view key) {
    if (key.starts_with('!') || key.starts_with("mc2:") ||
        key.ends_with(kLowLevelManifestSuffix))
        return true;
    const size_t part = key.rfind(kLowLevelPartSuffixPrefix);
    if (part == std::string_view::npos) return false;
    const auto suffix = key.substr(part + kLowLevelPartSuffixPrefix.size());
    return !suffix.empty() &&
           std::all_of(suffix.begin(), suffix.end(),
                       [](char c) { return c >= '0' && c <= '9'; });
}

uint32_t DecimalDigits(uint32_t value) {
    uint32_t digits = 1;
    while (value >= 10) {
        value /= 10;
        ++digits;
    }
    return digits;
}

uint32_t LowLevelPhysicalKeySuffixSize(uint32_t total_shard) {
    if (total_shard <= 1) return 0;
    const uint32_t part_suffix_size =
        static_cast<uint32_t>(kLowLevelPartSuffixPrefix.size()) +
        DecimalDigits(total_shard - 1);
    return std::max(part_suffix_size,
                    static_cast<uint32_t>(kLowLevelManifestSuffix.size()));
}

uint32_t LowLevelLogicalKeyLimit(uint32_t physical_key_limit,
                                 uint32_t total_shard) {
    const uint32_t suffix_size = LowLevelPhysicalKeySuffixSize(total_shard);
    return physical_key_limit > suffix_size ? physical_key_limit - suffix_size
                                            : 0;
}

std::string LowLevelChunkKey(std::string_view logical_key, uint32_t shard_id,
                             uint32_t total_shard, UUID generation = {}) {
    if (total_shard <= 1) return std::string(logical_key);
    if (generation != UUID{}) {
        constexpr char kHexDigits[] = "0123456789abcdef";
        std::string key =
            "mc2:" + object_storage_signing::Sha256Hex(logical_key) + ".";
        for (const uint64_t word : {generation.first, generation.second}) {
            for (int shift = 60; shift >= 0; shift -= 4) {
                key.push_back(kHexDigits[(word >> shift) & 0xf]);
            }
        }
        return key + std::string(kLowLevelPartSuffixPrefix) +
               std::to_string(shard_id);
    }
    return std::string(logical_key) + std::string(kLowLevelPartSuffixPrefix) +
           std::to_string(shard_id);
}

std::string LowLevelManifestKey(std::string_view logical_key) {
    return std::string(logical_key) + std::string(kLowLevelManifestSuffix);
}

struct KvcsManifestPayload {
    uint32_t total_shard{1};
    uint64_t total_size{0};
    uint64_t chunk_size{0};
    UUID write_generation{};
};

constexpr std::array<uint8_t, 4> kManifestMagic{'M', 'C', 'M', 'F'};
constexpr uint16_t kManifestVersion = 1;
constexpr uint16_t kManifestHeaderSize = 32;
constexpr size_t kManifestPayloadSize = kManifestHeaderSize;

template <typename Integer>
void StoreLittleEndian(uint8_t* output, Integer value) {
    for (size_t i = 0; i < sizeof(value); ++i) {
        output[i] = static_cast<uint8_t>(value >> (i * 8));
    }
}

template <typename Integer>
Integer LoadLittleEndian(const uint8_t* input) {
    Integer value = 0;
    for (size_t i = 0; i < sizeof(value); ++i) {
        value |= static_cast<Integer>(input[i]) << (i * 8);
    }
    return value;
}

inline std::array<uint8_t, kManifestPayloadSize> EncodeManifest(
    uint64_t total_size, uint64_t chunk_size, UUID generation) {
    std::array<uint8_t, kManifestPayloadSize> bytes{'M', 'C', 2, 32};
    StoreLittleEndian(bytes.data() + 4, generation.first);
    StoreLittleEndian(bytes.data() + 12, generation.second);
    StoreLittleEndian(bytes.data() + 20, total_size);
    // The SDK's inclusive 4 GiB maximum is encoded as zero.
    StoreLittleEndian(bytes.data() + 28, static_cast<uint32_t>(chunk_size));
    return bytes;
}

inline std::optional<KvcsManifestPayload> DecodeManifest(
    std::span<const uint8_t> data) {
    if (data.size() != kManifestPayloadSize) return std::nullopt;
    if (data[0] == 'M' && data[1] == 'C' && data[2] == 2 && data[3] == 32) {
        KvcsManifestPayload payload;
        payload.write_generation = {
            LoadLittleEndian<uint64_t>(data.data() + 4),
            LoadLittleEndian<uint64_t>(data.data() + 12)};
        payload.total_size = LoadLittleEndian<uint64_t>(data.data() + 20);
        payload.chunk_size = LoadLittleEndian<uint32_t>(data.data() + 28);
        if (payload.chunk_size == 0) payload.chunk_size = uint64_t{1} << 32;
        if (payload.total_size == 0 || payload.write_generation == UUID{})
            return std::nullopt;
        const uint64_t count =
            1 + (payload.total_size - 1) / payload.chunk_size;
        if (count > kKvcsMaxMaterializedShards) return std::nullopt;
        payload.total_shard = static_cast<uint32_t>(count);
        return payload;
    }
    if (!std::equal(kManifestMagic.begin(), kManifestMagic.end(),
                    data.begin()) ||
        LoadLittleEndian<uint16_t>(data.data() + 4) != kManifestVersion ||
        LoadLittleEndian<uint16_t>(data.data() + 6) != kManifestHeaderSize ||
        LoadLittleEndian<uint32_t>(data.data() + 12) != 0) {
        return std::nullopt;
    }
    KvcsManifestPayload payload{
        .total_shard = LoadLittleEndian<uint32_t>(data.data() + 8),
        .total_size = LoadLittleEndian<uint64_t>(data.data() + 16),
        .chunk_size = LoadLittleEndian<uint64_t>(data.data() + 24),
    };
    if (payload.total_shard == 0) return std::nullopt;
    return payload;
}

struct LowLevelConfig {
    std::string efc_socket;
    uint32_t mountpoint_index = 0;
    uint64_t max_value_size = kStandardDefaultMaxValueSize;
    int max_keys_per_batch = 8;
    int query_keys_per_batch = 8;
    int query_workers = 8;
    int read_keys_per_batch = 0;
    int write_keys_per_batch = 8;
    int get_workers = 32;
    int set_workers = 4;
    int simple_workers = 8;
    int read_window = 8;
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    uint64_t operation_timeout_ms = kDefaultOperationTimeoutMs;
    uint64_t query_operation_timeout_ms = kDefaultQueryOperationTimeoutMs;
    bool single_part_only = false;
    // Single-part mode still probes "<key>.manifest" before a write so a
    // logical key that a previous multipart deployment wrote is not shadowed
    // by a single-chunk overwrite. Deployments that never ran a multipart
    // writer can drop that probe: a root-key miss then really means the
    // logical key is absent, which saves one physical Exists per written key.
    bool legacy_layout_probe = true;
    bool physical_probe = false;
};

struct StandardConfig {
    std::string efc_socket;
    std::vector<std::string> redis_endpoints;
    std::string redis_password;
    std::string name_space = "mooncake";
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    uint64_t max_value_size = kStandardDefaultMaxValueSize;
};

struct CommonConfig {
    std::string efc_socket;
    uint32_t max_key_size = kKvcsDefaultMaxKeySize;
    uint64_t max_value_size = 0;
};

tl::expected<CommonConfig, ErrorCode> ParseCommonConfig(
    std::optional<uint64_t> default_max_value_size) {
    CommonConfig config;
    if (const char* value = std::getenv("MOONCAKE_KVCS_EFC_SOCKET");
        value != nullptr && *value != '\0') {
        config.efc_socket = value;
    } else {
        config.efc_socket = kDefaultEfcSocket;
    }
    if (config.efc_socket.find('\0') != std::string::npos) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (const char* value = std::getenv("MOONCAKE_KVCS_MAX_KEY_SIZE");
        value != nullptr && *value != '\0') {
        auto parsed = TryParseInteger<uint64_t>(value);
        if (!parsed || *parsed == 0 || *parsed > kKvcsMaxKeySize) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.max_key_size = static_cast<uint32_t>(*parsed);
    }

    if (const char* value = std::getenv("MOONCAKE_KVCS_MAX_VALUE_SIZE");
        value != nullptr && *value != '\0') {
        auto parsed = TryParseInteger<uint64_t>(value);
        if (!parsed || *parsed == 0 ||
            *parsed >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.max_value_size = *parsed;
    } else if (default_max_value_size) {
        config.max_value_size = *default_max_value_size;
    } else {
        LOG(ERROR) << "KVCS Low Level mode requires "
                      "MOONCAKE_KVCS_MAX_VALUE_SIZE";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config;
}

tl::expected<int, ErrorCode> ParseNonnegativeIntEnvironment(const char* name,
                                                            int default_value) {
    const char* value = std::getenv(name);
    if (value == nullptr || *value == '\0') return default_value;
    auto parsed = TryParseInteger<uint64_t>(value);
    if (!parsed || *parsed > static_cast<uint64_t>(INT_MAX)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return static_cast<int>(*parsed);
}

tl::expected<LowLevelConfig, ErrorCode> ParseLowLevelConfig() {
    auto common = ParseCommonConfig(kStandardDefaultMaxValueSize);
    if (!common) {
        return tl::make_unexpected(common.error());
    }
    const char* key_limit = std::getenv("MOONCAKE_KVCS_MAX_KEY_SIZE");
    if (key_limit == nullptr || *key_limit == '\0')
        common->max_key_size = kKvcsMaxKeySize;

    LowLevelConfig config;
    config.efc_socket = std::move(common->efc_socket);
    config.max_key_size = common->max_key_size;
    config.max_value_size = common->max_value_size;
    if (const char* value = std::getenv("MOONCAKE_KVCS_SINGLE_PART_ONLY")) {
        const std::string_view flag(value);
        if (flag != "0" && flag != "1") {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.single_part_only = flag == "1";
    }
    if (const char* value = std::getenv("MOONCAKE_KVCS_LEGACY_LAYOUT_PROBE")) {
        const std::string_view flag(value);
        if (flag != "0" && flag != "1") {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.legacy_layout_probe = flag == "1";
    }
    if (config.max_value_size < kManifestPayloadSize) {
        LOG(ERROR) << "KVCS Low Level max value size must be >= "
                   << kManifestPayloadSize << " for its manifest";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto max_keys = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_MAX_KEYS_PER_BATCH", config.max_keys_per_batch);
    auto get_workers = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_GET_WORKERS", config.get_workers);
    auto set_workers = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_SET_WORKERS", config.set_workers);
    auto simple_workers = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_SIMPLE_WORKERS", config.simple_workers);
    auto read_window = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_READ_WINDOW", config.read_window);
    const char* timeout_value =
        std::getenv("MOONCAKE_KVCS_OPERATION_TIMEOUT_MS");
    if (timeout_value != nullptr && *timeout_value != '\0') {
        auto parsed = TryParseInteger<uint64_t>(timeout_value);
        if (!parsed || *parsed == 0 ||
            *parsed > static_cast<uint64_t>(
                          std::numeric_limits<int64_t>::max() / 1'000'000)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.operation_timeout_ms = *parsed;
    }
    const char* query_timeout_value =
        std::getenv("MOONCAKE_KVCS_QUERY_TIMEOUT_MS");
    if (query_timeout_value != nullptr && *query_timeout_value != '\0') {
        auto parsed = TryParseInteger<uint64_t>(query_timeout_value);
        if (!parsed || *parsed == 0 ||
            *parsed > static_cast<uint64_t>(
                          std::numeric_limits<int64_t>::max() / 1'000'000)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.query_operation_timeout_ms = *parsed;
    }
    if (!max_keys || !get_workers || !set_workers || !simple_workers ||
        !read_window) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.max_keys_per_batch = *max_keys;
    auto parse_batch = [&](const char* name,
                           int fallback) -> tl::expected<int, ErrorCode> {
        const char* value = std::getenv(name);
        if (value == nullptr) return fallback;
        auto parsed = TryParseInteger<uint64_t>(value);
        if (!parsed || *parsed == 0 || *max_keys <= 0 ||
            *parsed > static_cast<uint64_t>(*max_keys)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return static_cast<int>(*parsed);
    };
    auto query_keys =
        parse_batch("MOONCAKE_KVCS_QUERY_KEYS_PER_BATCH", *max_keys);
    auto read_keys = parse_batch("MOONCAKE_KVCS_READ_KEYS_PER_BATCH", 0);
    auto write_keys =
        parse_batch("MOONCAKE_KVCS_WRITE_KEYS_PER_BATCH", *max_keys);
    auto query_workers = ParseNonnegativeIntEnvironment(
        "MOONCAKE_KVCS_QUERY_WORKERS", config.query_workers);
    const char* query_workers_value =
        std::getenv("MOONCAKE_KVCS_QUERY_WORKERS");
    if (!query_keys || !read_keys || !write_keys || !query_workers ||
        *query_workers < 1 || *query_workers > 128 ||
        (query_workers_value != nullptr && *query_workers_value == '\0')) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    config.query_keys_per_batch = *query_keys;
    config.read_keys_per_batch = *read_keys;
    config.write_keys_per_batch = *write_keys;
    config.query_workers = *query_workers;
    config.get_workers = *get_workers;
    config.set_workers = *set_workers;
    config.simple_workers = *simple_workers;
    config.read_window = *read_window;

    // Objects up to max_value_size take the single-chunk path; anything larger
    // adds one "<key>.N" chunk per extra max_value_size slice plus a
    // "<key>.manifest" layout record, which costs an extra read per object and
    // an extra existence probe per missing key. State the threshold so a
    // deployment can check it against the real object size distribution.
    LOG(INFO) << "KVCS low level layout: max_value_size="
              << config.max_value_size << " bytes, objects above it are "
              << (config.single_part_only
                      ? "rejected (MOONCAKE_KVCS_SINGLE_PART_ONLY=1)"
                      : "split into manifest chunks")
              << (config.single_part_only && !config.legacy_layout_probe
                      ? "; legacy manifest probe disabled"
                      : "");
    return config;
}

tl::expected<StandardConfig, ErrorCode> ParseStandardConfig() {
    auto common = ParseCommonConfig(kStandardDefaultMaxValueSize);
    if (!common) {
        return tl::make_unexpected(common.error());
    }

    StandardConfig config;
    config.efc_socket = std::move(common->efc_socket);
    config.max_key_size = common->max_key_size;
    config.max_value_size = common->max_value_size;

    const char* endpoints = std::getenv("MOONCAKE_KVCS_REDIS_ENDPOINTS");
    if (endpoints == nullptr || *endpoints == '\0') {
        endpoints = std::getenv("KVCS_REDIS_ENDPOINTS");
    }
    if (endpoints == nullptr || *endpoints == '\0') {
        LOG(ERROR) << "KVCS Standard mode requires "
                      "MOONCAKE_KVCS_REDIS_ENDPOINTS";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string_view remaining(endpoints);
    while (!remaining.empty()) {
        const size_t delimiter = remaining.find(',');
        const auto endpoint =
            TrimAsciiWhitespace(remaining.substr(0, delimiter));
        if (endpoint.empty() || endpoint.find('\0') != std::string_view::npos) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.redis_endpoints.emplace_back(endpoint);
        if (delimiter == std::string_view::npos) break;
        remaining.remove_prefix(delimiter + 1);
    }
    if (config.redis_endpoints.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const char* password = std::getenv("MOONCAKE_KVCS_REDIS_PASSWORD");
    if (password == nullptr) {
        password = std::getenv("KVCS_REDIS_PASSWORD");
    }
    if (password != nullptr) {
        config.redis_password = password;
    }
    if (const char* name_space = std::getenv("MOONCAKE_KVCS_NAMESPACE");
        name_space != nullptr && *name_space != '\0') {
        config.name_space = name_space;
    }
    if (config.name_space.empty() || config.name_space.size() >= 128 ||
        config.name_space.find('\0') != std::string::npos) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config;
}

ErrorCode MapCallStatus(int status) {
    if (status >= 0) {
        return ErrorCode::OK;
    }
    switch (-status) {
        case KVCS_NOT_FOUND:
            return ErrorCode::OBJECT_NOT_FOUND;
        case KVCS_INCOMPLETE:
            return ErrorCode::KVCS_INCOMPLETE;
        case KVCS_UNAVAILABLE:
            return ErrorCode::KVCS_UNAVAILABLE;
        case KVCS_RESOURCE_EXHAUSTED:
        case KVCS_BUFFER_TOO_SMALL:
            return ErrorCode::KVCS_RESOURCE_EXHAUSTED;
        case KVCS_INVALID_ARGUMENT:
            return ErrorCode::INVALID_PARAMS;
        case KVCS_NAMESPACE_NOT_FOUND:
            return ErrorCode::OBJECT_NOT_FOUND;
        case KVCS_ALREADY_EXISTS:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case KVCS_INVALID_MOUNT_POINT:
            return ErrorCode::KVCS_UNAVAILABLE;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        default:
            LOG(WARNING) << "Unmapped KVCS call status: " << status;
            return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode MapItemStatus(int status) {
    if (status >= 0) {
        return ErrorCode::OK;
    }
    switch (-status) {
        case ENOENT:
            return ErrorCode::OBJECT_NOT_FOUND;
        case EEXIST:
            return ErrorCode::OBJECT_ALREADY_EXISTS;
        case ENOSPC:
        case ENOMEM:
            return ErrorCode::KVCS_RESOURCE_EXHAUSTED;
        case ENODEV:
            return ErrorCode::KVCS_UNAVAILABLE;
        case ETIMEDOUT:
            return ErrorCode::RPC_TIMEOUT;
        case EINVAL:
        case E2BIG:
        case ENAMETOOLONG:
            return ErrorCode::INVALID_PARAMS;
        default:
            LOG(WARNING) << "Unmapped KVCS item status: " << status;
            return ErrorCode::INTERNAL_ERROR;
    }
}

bool IsDefinitePerItemPutRejection(int status) {
    if (status >= 0) return false;
    switch (-status) {
        case EEXIST:
        case ENOSPC:
        case EINVAL:
        case E2BIG:
        case ENAMETOOLONG:
            return true;
        default:
            return false;
    }
}

bool IsDefinitePerItemDeleteRejection(int status) {
    if (status >= 0) return false;
    switch (-status) {
        case ENOENT:
        case EINVAL:
        case E2BIG:
        case ENAMETOOLONG:
            return true;
        default:
            return false;
    }
}

uint64_t RemainingTimeoutMs(std::chrono::steady_clock::time_point deadline,
                            uint64_t cap_ms) {
    if (deadline == std::chrono::steady_clock::time_point::max()) {
        return cap_ms;
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) return 0;
    const auto remaining_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(deadline - now)
            .count();
    constexpr int64_t kNanosPerMillisecond = 1'000'000;
    const uint64_t remaining_ms = static_cast<uint64_t>(
        (remaining_ns + kNanosPerMillisecond - 1) / kNanosPerMillisecond);
    return std::min(cap_ms, std::max<uint64_t>(1, remaining_ms));
}

int64_t DeadlineNs(std::chrono::steady_clock::time_point deadline) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               deadline.time_since_epoch())
        .count();
}

int64_t OperationDeadlineNs(uint64_t timeout_ms) {
    const auto now = std::chrono::steady_clock::now().time_since_epoch();
    const auto now_ns =
        std::chrono::duration_cast<std::chrono::nanoseconds>(now).count();
    constexpr int64_t kNanosPerMillisecond = 1'000'000;
    const uint64_t timeout_ns = timeout_ms * kNanosPerMillisecond;
    if (timeout_ns >=
        static_cast<uint64_t>(std::numeric_limits<int64_t>::max() - now_ns)) {
        return std::numeric_limits<int64_t>::max();
    }
    return now_ns + static_cast<int64_t>(timeout_ns);
}

std::chrono::steady_clock::time_point OperationDeadline(uint64_t timeout_ms) {
    return std::chrono::steady_clock::time_point(
        std::chrono::nanoseconds(OperationDeadlineNs(timeout_ms)));
}

template <typename Results>
Results MakeErrors(size_t count, ErrorCode error) {
    Results results;
    results.reserve(count);
    for (size_t index = 0; index < count; ++index) {
        results.emplace_back(tl::make_unexpected(error));
    }
    return results;
}

template <typename Request>
bool ValidateShardRequest(const Request& request, uint32_t max_key_size,
                          uint64_t max_value_size = 0) {
    if (!IsKvcsKeyStringSafe(request.logical_key, max_key_size) ||
        request.total_shard == 0 || request.shard_id >= request.total_shard ||
        request.size == 0 || request.slices.empty() ||
        request.slices.size() > static_cast<size_t>(INT_MAX) ||
        (max_value_size > 0 && request.size > max_value_size)) {
        return false;
    }
    uint64_t size = 0;
    for (const auto& slice : request.slices) {
        if (slice.ptr == nullptr || slice.size == 0 ||
            slice.size > std::numeric_limits<uint64_t>::max() - size) {
            return false;
        }
        size += slice.size;
    }
    return size == request.size;
}

tl::expected<std::vector<const char*>, ErrorCode> BuildKeyPointers(
    std::span<const ObjectKey> keys, uint32_t max_key_size) {
    if (keys.size() > static_cast<size_t>(INT_MAX)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<const char*> pointers;
    pointers.reserve(keys.size());
    for (const auto& key : keys) {
        if (!IsKvcsKeyStringSafe(key, max_key_size)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        pointers.push_back(key.c_str());
    }
    return pointers;
}

class BatchGetBuffers {
   public:
    explicit BatchGetBuffers(std::span<const KvcsShardGetRequest> requests)
        : staging_(requests.size()) {
        buffers_.reserve(requests.size());
        capacities_.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            if (requests[i].slices.size() == 1) {
                buffers_.push_back(requests[i].slices[0].ptr);
            } else {
                staging_[i].resize(static_cast<size_t>(requests[i].size));
                buffers_.push_back(staging_[i].data());
            }
            capacities_.push_back(static_cast<size_t>(requests[i].size));
        }
    }

    void** buffers() { return buffers_.data(); }
    size_t* capacities() { return capacities_.data(); }

    KvcsGetShardResults Finish(std::span<const KvcsShardGetRequest> requests,
                               std::span<const int> statuses,
                               std::span<const size_t> lengths) {
        KvcsGetShardResults results;
        results.reserve(requests.size());
        for (size_t i = 0; i < requests.size(); ++i) {
            if (statuses[i] > 0 && lengths[i] == requests[i].size) {
                size_t offset = 0;
                for (const auto& slice : requests[i].slices) {
                    if (!staging_[i].empty()) {
                        std::memcpy(slice.ptr, staging_[i].data() + offset,
                                    slice.size);
                    }
                    offset += slice.size;
                }
                results.emplace_back();
            } else {
                const ErrorCode error =
                    statuses[i] == 0
                        ? ErrorCode::OBJECT_NOT_FOUND
                        : (statuses[i] < 0 ? MapItemStatus(statuses[i])
                                           : ErrorCode::FILE_READ_FAIL);
                results.emplace_back(tl::make_unexpected(error));
            }
        }
        return results;
    }

   private:
    std::vector<std::vector<char>> staging_;
    std::vector<void*> buffers_;
    std::vector<size_t> capacities_;
};

// The SDK owns callback buffers only for the duration of the callback.
class DynamicGetBuffers {
   public:
    DynamicGetBuffers(std::span<const KvcsShardGetRequest> requests,
                      uint64_t max_value_size)
        : requests_(requests),
          max_value_size_(max_value_size),
          attempted_(requests.size(), false),
          results_(MakeErrors<KvcsGetShardResults>(
              requests.size(), ErrorCode::OBJECT_NOT_FOUND)) {}

    static void Copy(int count, const void* const* buffers,
                     const size_t* lengths, const int* statuses,
                     void* opaque) noexcept {
        if (count <= 0 || !buffers || !lengths || !statuses || !opaque) return;
        auto& state = *static_cast<DynamicGetBuffers*>(opaque);
        try {
            std::lock_guard lock(state.mutex_);
            const size_t limit =
                std::min(state.requests_.size(), static_cast<size_t>(count));
            for (size_t i = 0; i < limit; ++i) {
                // SDK chunk and fallback callbacks include inactive zero
                // entries.
                if (state.attempted_[i] || statuses[i] == 0) continue;
                if (statuses[i] < 0) {
                    state.results_[i] =
                        tl::unexpected(MapItemStatus(statuses[i]));
                    continue;
                }
                state.attempted_[i] = true;
                try {
                    const auto& request = state.requests_[i];
                    const size_t length = lengths[i];
                    if (!buffers[i] || length == 0 ||
                        length > state.max_value_size_) {
                        state.results_[i] =
                            tl::unexpected(ErrorCode::FILE_READ_FAIL);
                        continue;
                    }
                    auto slices =
                        request.prepare
                            ? request.prepare(length)
                            : tl::expected<std::vector<Slice>, ErrorCode>(
                                  request.slices);
                    if (!slices) {
                        state.results_[i] = tl::unexpected(slices.error());
                        continue;
                    }
                    size_t capacity = 0;
                    bool valid = true;
                    for (const auto& slice : *slices) {
                        if ((!slice.ptr && slice.size != 0) ||
                            slice.size >
                                std::numeric_limits<size_t>::max() - capacity) {
                            valid = false;
                            break;
                        }
                        capacity += slice.size;
                    }
                    if (!valid || length > capacity) {
                        state.results_[i] =
                            tl::unexpected(ErrorCode::INVALID_PARAMS);
                        continue;
                    }
                    size_t offset = 0;
                    for (const auto& slice : *slices) {
                        const size_t size =
                            std::min(slice.size, length - offset);
                        if (size != 0)
                            std::memcpy(
                                slice.ptr,
                                static_cast<const char*>(buffers[i]) + offset,
                                size);
                        offset += size;
                        if (offset == length) break;
                    }
                    if (request.actual_size) *request.actual_size = length;
                    state.results_[i] = {};
                } catch (...) {
                    state.results_[i] =
                        tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
            }
        } catch (...) {
            // No C++ exception may cross the SDK's C callback boundary.
        }
    }

    KvcsGetShardResults Finish(int call_status) {
        if (call_status < 0) {
            for (size_t i = 0; i < results_.size(); ++i) {
                if (!attempted_[i])
                    results_[i] = tl::unexpected(MapCallStatus(call_status));
            }
        }
        return std::move(results_);
    }

   private:
    std::span<const KvcsShardGetRequest> requests_;
    uint64_t max_value_size_;
    std::vector<bool> attempted_;
    KvcsGetShardResults results_;
    std::mutex mutex_;
};

class QueryResults {
   public:
    explicit QueryResults(size_t count) : values_(count) {}

    ~QueryResults() {
        if (initialized_ > 0) {
            kvcs_query_result_free(values_.data(), initialized_);
        }
    }

    kvcs_query_result_t* data() { return values_.data(); }
    const kvcs_query_result_t& operator[](size_t index) const {
        return values_[index];
    }

    tl::expected<void, ErrorCode> Complete(int returned) {
        if (returned < 0) {
            const auto error = MapCallStatus(returned);
            LOG(WARNING) << "KVCS query call failed, status=" << returned
                         << ", mapped_error=" << toString(error);
            return tl::make_unexpected(error);
        }
        const int requested = static_cast<int>(values_.size());
        initialized_ =
            returned == 0 ? requested : std::min(returned, requested);
        if (returned != 0 && returned != requested) {
            LOG(WARNING) << "KVCS query returned an unexpected result count, "
                         << "requested=" << requested
                         << ", returned=" << returned;
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return {};
    }

   private:
    std::vector<kvcs_query_result_t> values_;
    int initialized_ = 0;
};

std::string_view BoundedString(const char* value, size_t capacity) {
    return std::string_view(value, strnlen(value, capacity));
}

class KvcsStandardCapiDriver final : public KvcsDriver {
   public:
    explicit KvcsStandardCapiDriver(StandardConfig config)
        : efc_socket_(std::move(config.efc_socket)),
          redis_endpoints_(std::move(config.redis_endpoints)),
          redis_password_(std::move(config.redis_password)),
          namespace_(std::move(config.name_space)),
          max_key_size_(config.max_key_size),
          max_value_size_(config.max_value_size) {}

    ~KvcsStandardCapiDriver() override {
        if (client_ != nullptr) {
            kvcs_client_destroy(client_);
        }
    }

    tl::expected<void, ErrorCode> Init() override {
        if (client_ != nullptr) return {};

        std::vector<const char*> endpoint_pointers;
        endpoint_pointers.reserve(redis_endpoints_.size());
        for (const auto& endpoint : redis_endpoints_) {
            endpoint_pointers.push_back(endpoint.c_str());
        }

        kvcs_client_config_t config{};
        config.efc_socket = efc_socket_.c_str();
        config.redis_endpoints = endpoint_pointers.data();
        config.redis_count = static_cast<int>(endpoint_pointers.size());
        config.redis_password =
            redis_password_.empty() ? nullptr : redis_password_.c_str();
        config.max_key_size = static_cast<int>(max_key_size_);
        config.max_value_size = static_cast<int64_t>(max_value_size_);
        config.enable_metrics = 1;
        client_ = kvcs_client_create(&config);
        if (client_ == nullptr) {
            return tl::make_unexpected(errno == EINVAL
                                           ? ErrorCode::INVALID_PARAMS
                                           : ErrorCode::KVCS_UNAVAILABLE);
        }

        kvcs_namespace_info_t namespace_info{};
        const int get_status =
            kvcs_get_namespace(client_, namespace_.c_str(), &namespace_info);
        if (get_status == -KVCS_NAMESPACE_NOT_FOUND) {
            kvcs_create_ns_opts_t options{};
            const int create_status =
                kvcs_create_namespace(client_, namespace_.c_str(), &options);
            if (create_status < 0 && create_status != -KVCS_ALREADY_EXISTS) {
                const ErrorCode error = MapCallStatus(create_status);
                kvcs_client_destroy(client_);
                client_ = nullptr;
                return tl::make_unexpected(error);
            }
        } else if (get_status < 0) {
            const ErrorCode error = MapCallStatus(get_status);
            kvcs_client_destroy(client_);
            client_ = nullptr;
            return tl::make_unexpected(error);
        }
        return {};
    }

    uint64_t MaxValueSize() const override { return max_value_size_; }
    uint32_t MaxKeySize() const override { return max_key_size_; }

    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        if (client_ == nullptr) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::INTERNAL_ERROR);
        }
        if (requests.empty()) return {};
        if (requests.size() > static_cast<size_t>(INT_MAX)) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::INVALID_PARAMS);
        }

        std::vector<std::vector<const void*>> segment_pointers(requests.size());
        std::vector<std::vector<size_t>> segment_lengths(requests.size());
        std::vector<kvcs_put_item_t> items;
        items.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            const auto& request = requests[index];
            if (!ValidateRequest(request)) {
                return MakeErrors<KvcsPutShardResults>(
                    requests.size(), ErrorCode::INVALID_PARAMS);
            }
            auto& pointers = segment_pointers[index];
            auto& lengths = segment_lengths[index];
            pointers.reserve(request.slices.size());
            lengths.reserve(request.slices.size());
            for (const auto& slice : request.slices) {
                pointers.push_back(slice.ptr);
                lengths.push_back(slice.size);
            }
            items.push_back(kvcs_put_item_t{
                .key = request.logical_key.c_str(),
                .value_segs = pointers.data(),
                .seg_lens = lengths.data(),
                .seg_count = static_cast<int>(pointers.size()),
                .shard_id = static_cast<int32_t>(request.shard_id),
                .total_shard = static_cast<int32_t>(request.total_shard),
                .location = nullptr,
                .meta = nullptr,
                .meta_count = 0,
            });
        }

        std::vector<kvcs_put_result_t> native_results(requests.size());
        const int count = static_cast<int>(requests.size());
        const int call_status =
            kvcs_batch_put(client_, namespace_.c_str(), items.data(), count,
                           native_results.data(), count, 0);
        if (call_status < 0) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   MapCallStatus(call_status));
        }

        KvcsPutShardResults results;
        results.reserve(requests.size());
        for (const auto& native : native_results) {
            if (native.status >= 0) {
                results.emplace_back();
            } else {
                results.emplace_back(
                    tl::make_unexpected(MapItemStatus(native.status)));
            }
        }

        // Standard mode reports per-shard results, but a multi-shard object
        // must not be left partially published when one shard is rejected.
        // Roll back only accepted shards belonging to a failed logical key:
        // another object in the same SDK batch may still have completed
        // successfully.
        std::unordered_set<ObjectKey> failed_keys;
        for (size_t index = 0; index < results.size(); ++index) {
            if (!results[index]) {
                failed_keys.insert(requests[index].logical_key);
            }
        }
        std::vector<kvcs_delete_item_t> rollback_items;
        std::vector<size_t> rollback_request_indices;
        rollback_items.reserve(requests.size());
        rollback_request_indices.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            if (native_results[index].status >= 0 &&
                failed_keys.contains(requests[index].logical_key)) {
                rollback_items.push_back(kvcs_delete_item_t{
                    .key = requests[index].logical_key.c_str(),
                    .shard_id = static_cast<int32_t>(requests[index].shard_id),
                    .location = nullptr,
                });
                rollback_request_indices.push_back(index);
            }
        }
        if (!rollback_items.empty()) {
            std::vector<kvcs_delete_result_t> rollback_results(
                rollback_items.size());
            const int rollback_count = static_cast<int>(rollback_items.size());
            const int rollback_status = kvcs_batch_delete_items(
                client_, namespace_.c_str(), rollback_items.data(),
                rollback_count, rollback_results.data(), rollback_count, 0);
            if (rollback_status < 0) {
                LOG(WARNING) << "KVCS Standard rollback failed, status="
                             << rollback_status << ", mapped_error="
                             << toString(MapCallStatus(rollback_status));
            } else {
                for (size_t index = 0; index < rollback_results.size();
                     ++index) {
                    if (rollback_results[index].status < 0) {
                        const size_t request_index =
                            rollback_request_indices[index];
                        LOG(WARNING)
                            << "KVCS Standard rollback item failed, status="
                            << rollback_results[index].status
                            << ", key=" << requests[request_index].logical_key
                            << ", shard_id=" << requests[request_index].shard_id
                            << ", mapped_error="
                            << toString(MapItemStatus(
                                   rollback_results[index].status));
                    }
                }
            }
        }
        return results;
    }

    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> logical_keys) override {
        if (client_ == nullptr) {
            return MakeErrors<KvcsDriverQueryResults>(
                logical_keys.size(), ErrorCode::INTERNAL_ERROR);
        }
        if (logical_keys.empty()) return {};
        auto key_pointers = BuildKeyPointers(logical_keys, max_key_size_);
        if (!key_pointers)
            return MakeErrors<KvcsDriverQueryResults>(logical_keys.size(),
                                                      key_pointers.error());

        QueryResults native(logical_keys.size());
        kvcs_query_opts_t options{
            .renew = 1, .with_shards = 1, .kvstore_fallback = 1};
        const int count = static_cast<int>(logical_keys.size());
        const int returned =
            kvcs_batch_query(client_, namespace_.c_str(), key_pointers->data(),
                             count, &options, native.data(), count);
        auto completion = native.Complete(returned);
        if (!completion) {
            return MakeErrors<KvcsDriverQueryResults>(logical_keys.size(),
                                                      completion.error());
        }

        KvcsDriverQueryResults results;
        results.reserve(logical_keys.size());
        for (size_t index = 0; index < logical_keys.size(); ++index) {
            const auto& result = native[index];
            const auto status =
                BoundedString(result.status, sizeof(result.status));
            if (status == "not_found") {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            if (status == "incomplete") {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::KVCS_INCOMPLETE));
                continue;
            }
            if (status != "ok" || result.total_shard <= 0 ||
                result.total_size <= 0 || result.shard_count <= 0 ||
                result.shards == nullptr) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
                continue;
            }

            KvcsManifest manifest{
                .logical_key = logical_keys[index],
                .total_shard = static_cast<uint32_t>(result.total_shard),
                .total_size = static_cast<uint64_t>(result.total_size),
                .shards = {},
            };
            manifest.shards.reserve(static_cast<size_t>(result.shard_count));
            bool valid = result.shard_count == result.total_shard;
            for (int shard_index = 0; valid && shard_index < result.shard_count;
                 ++shard_index) {
                const auto& shard = result.shards[shard_index];
                if (shard.shard_id < 0 || shard.size <= 0) {
                    valid = false;
                    break;
                }
                manifest.shards.push_back(KvcsShardLocation{
                    .shard_id = static_cast<uint32_t>(shard.shard_id),
                    .size = static_cast<uint64_t>(shard.size),
                });
            }
            if (valid) {
                results.emplace_back(std::move(manifest));
            } else {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
            }
        }
        return results;
    }

    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        if (client_ == nullptr) {
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   ErrorCode::INTERNAL_ERROR);
        }
        if (requests.empty()) return {};
        if (requests.size() > static_cast<size_t>(INT_MAX)) {
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   ErrorCode::INVALID_PARAMS);
        }

        std::vector<kvcs_get_item_t> items;
        items.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            const auto& request = requests[index];
            if (!ValidateRequest(request)) {
                return MakeErrors<KvcsGetShardResults>(
                    requests.size(), ErrorCode::INVALID_PARAMS);
            }
            items.push_back(kvcs_get_item_t{
                .key = request.logical_key.c_str(),
                .shard_id = static_cast<int32_t>(request.shard_id),
                // Standard-mode replica metadata stays authoritative in
                // Redis. An unhinted read lets the SDK select a healthy
                // replica.
                .location = nullptr,
                .expected_value_size = static_cast<size_t>(request.size),
                .meta = nullptr,
                .meta_count = 0,
            });
        }

        BatchGetBuffers output(requests);
        std::vector<int> statuses(requests.size());
        std::vector<size_t> lengths(requests.size());
        const int count = static_cast<int>(requests.size());
        const int call_status = kvcs_batch_get_into(
            client_, namespace_.c_str(), items.data(), count, output.buffers(),
            output.capacities(), statuses.data(), lengths.data(), 0);
        if (call_status < 0) {
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   MapCallStatus(call_status));
        }
        return output.Finish(requests, statuses, lengths);
    }

    KvcsDeleteResults BatchDelete(
        std::span<const ObjectKey> logical_keys) override {
        if (client_ == nullptr) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INTERNAL_ERROR);
        }
        if (logical_keys.empty()) return {};

        auto queries = BatchQuery(logical_keys);
        if (queries.size() != logical_keys.size()) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INTERNAL_ERROR);
        }
        KvcsDeleteResults results(logical_keys.size());
        std::vector<kvcs_delete_item_t> items;
        std::vector<size_t> owners;
        for (size_t index = 0; index < queries.size(); ++index) {
            const auto& query = queries[index];
            if (!query) {
                if (query.error() != ErrorCode::OBJECT_NOT_FOUND) {
                    results[index] = tl::make_unexpected(query.error());
                }
                continue;
            }
            for (const auto& shard : query->shards) {
                items.push_back(kvcs_delete_item_t{
                    .key = logical_keys[index].c_str(),
                    .shard_id = static_cast<int32_t>(shard.shard_id),
                    // An unhinted Standard delete resolves and removes every
                    // replica recorded in Redis.
                    .location = nullptr,
                });
                owners.push_back(index);
            }
        }
        if (items.empty()) return results;
        if (items.size() > static_cast<size_t>(INT_MAX)) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INVALID_PARAMS);
        }

        std::vector<kvcs_delete_result_t> native_results(items.size());
        const int count = static_cast<int>(items.size());
        const int call_status =
            kvcs_batch_delete_items(client_, namespace_.c_str(), items.data(),
                                    count, native_results.data(), count, 0);
        if (call_status < 0) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 MapCallStatus(call_status));
        }
        for (size_t index = 0; index < native_results.size(); ++index) {
            if (native_results[index].status >= 0) continue;
            const ErrorCode error = MapItemStatus(native_results[index].status);
            if (error != ErrorCode::OBJECT_NOT_FOUND &&
                results[owners[index]]) {
                results[owners[index]] = tl::make_unexpected(error);
            }
        }
        return results;
    }

   private:
    template <typename Req>
    bool ValidateRequest(const Req& request) const {
        return ValidateShardRequest(request, max_key_size_);
    }

    std::string efc_socket_;
    std::vector<std::string> redis_endpoints_;
    std::string redis_password_;
    std::string namespace_;
    uint32_t max_key_size_ = kKvcsDefaultMaxKeySize;
    uint64_t max_value_size_ = kStandardDefaultMaxValueSize;
    kvcs_client_t* client_ = nullptr;
};

enum class SdkOperation { kQuery, kGet, kPut, kDelete, kCount };
enum class SdkStage {
    kRoot,
    kManifest,
    kPhysical,
    kPayload,
    kMetadata,
    kVerify,
    kRollback,
    kMutation,
    kCount
};
using PhysicalQueryResults = std::vector<tl::expected<std::string, ErrorCode>>;

class KvcsLowLevelClientState {
   public:
    explicit KvcsLowLevelClientState(const LowLevelConfig& config)
        : query_workers_(config.query_workers),
          query_batch_size_(config.query_keys_per_batch),
          efc_socket_(config.efc_socket),
          // Gate identity must not depend on a client's logical key budget.
          max_key_size_(std::max(config.max_key_size, kMutationGateKeySize)),
          max_value_size_(config.max_value_size),
          max_keys_per_batch_(config.max_keys_per_batch),
          get_workers_(config.get_workers),
          set_workers_(config.set_workers),
          simple_workers_(config.simple_workers),
          physical_probe_(config.physical_probe) {}

    size_t QueryBatchSize() const { return query_batch_size_; }

    // Called only on the independent probe state. A single rotating descriptor
    // feeds full native batches to its bounded workers; no part is queued.
    template <typename Process>
    std::vector<tl::expected<bool, ErrorCode>> ExecuteProbe(size_t count,
                                                            Process process) {
        using Results = std::vector<tl::expected<bool, ErrorCode>>;
        if (count == 0) return {};
        struct Completion {
            Results results;
            size_t remaining;
            std::mutex mutex;
            std::promise<Results> promise;
        };
        auto completion = std::make_shared<Completion>();
        completion->results =
            MakeErrors<Results>(count, ErrorCode::RPC_TIMEOUT);
        completion->remaining = 1 + (count - 1) / query_batch_size_;
        auto future = completion->promise.get_future();
        auto request = std::make_shared<QueryRequest>();
        request->count = count;
        request->batch = query_batch_size_;
        const auto queued = std::chrono::steady_clock::now();
        request->run = [this, completion, queued, process = std::move(process)](
                           size_t begin, size_t size) {
            {
                std::lock_guard lock(metrics_mutex_);
                ++probe_batches_;
                probe_queue_ns_ +=
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        std::chrono::steady_clock::now() - queued)
                        .count();
            }
            Results results;
            try {
                results = process(begin, size);
            } catch (...) {
                results = MakeErrors<Results>(size, ErrorCode::INTERNAL_ERROR);
            }
            if (results.size() != size)
                results = MakeErrors<Results>(size, ErrorCode::INTERNAL_ERROR);
            std::lock_guard lock(completion->mutex);
            for (size_t i = 0; i < size; ++i)
                completion->results[begin + i] = std::move(results[i]);
            if (--completion->remaining == 0)
                completion->promise.set_value(std::move(completion->results));
        };
        {
            std::lock_guard lock(queue_mutex_);
            queue_.push_back(std::move(request));
        }
        queue_cv_.notify_all();
        // The caller is never a query worker. Drain actual SDK completion even
        // after the absolute deadline; stack buffers cannot outlive this call.
        return future.get();
    }

    void SetForegroundState(std::weak_ptr<KvcsLowLevelClientState> state) {
        foreground_ = std::move(state);
    }

    bool WaitForProbeBudget(size_t items,
                            std::chrono::steady_clock::time_point deadline) {
        if (const auto foreground = foreground_.lock()) {
            std::unique_lock lock(foreground->metrics_mutex_);
            constexpr size_t payload =
                static_cast<size_t>(SdkOperation::kGet) *
                    static_cast<size_t>(SdkStage::kCount) +
                static_cast<size_t>(SdkStage::kPayload);
            if (!foreground->calls_changed_.wait_until(lock, deadline, [&] {
                    return foreground->stage_inflight_[payload] == 0;
                })) {
                return false;
            }
        }
        std::chrono::steady_clock::time_point ready;
        {
            std::lock_guard lock(rate_mutex_);
            ready = std::max(std::chrono::steady_clock::now(), next_probe_);
            if (ready >= deadline) return false;
            constexpr uint64_t kProbeItemsPerSecond = 10'000;
            next_probe_ =
                ready + std::chrono::nanoseconds(items * 1'000'000'000 /
                                                 kProbeItemsPerSecond);
        }
        std::this_thread::sleep_until(ready);
        return std::chrono::steady_clock::now() < deadline;
    }

    PhysicalQueryResults ProbeQuery(
        std::span<const ObjectKey> keys,
        std::chrono::steady_clock::time_point deadline,
        const kvcs_ll_batch_opts_t& options, SdkStage stage) {
        if (!WaitForProbeBudget(keys.size(), deadline))
            return MakeErrors<PhysicalQueryResults>(keys.size(),
                                                    ErrorCode::RPC_TIMEOUT);
        return QueryNative(keys, deadline, options, SdkOperation::kQuery,
                           stage);
    }

    ~KvcsLowLevelClientState() {
        {
            std::lock_guard lock(queue_mutex_);
            stopping_ = true;
        }
        queue_cv_.notify_all();
        for (auto& worker : workers_) worker.join();
        if (client_ != nullptr) kvcs_ll_client_destroy(client_);
    }

    template <typename F>
    int Call(SdkOperation operation, SdkStage stage, size_t items,
             F&& function) {
        const size_t base = (static_cast<size_t>(operation) *
                                 static_cast<size_t>(SdkStage::kCount) +
                             static_cast<size_t>(stage)) *
                            3;
        const auto start = std::chrono::steady_clock::now();
        {
            std::lock_guard lock(metrics_mutex_);
            ++inflight_;
            peak_inflight_ = std::max(peak_inflight_, inflight_);
            const size_t index = base / 3;
            ++stage_inflight_[index];
            stage_peak_[index] =
                std::max(stage_peak_[index], stage_inflight_[index]);
        }
        int status = -EIO;
        try {
            status = function();
        } catch (...) {
            FinishCall(base, items, start, status);
            throw;
        }
        FinishCall(base, items, start, status);
        return status;
    }

    void SerializeMetrics(std::string& output) const {
        const std::string prefix =
            physical_probe_ ? "mooncake_kvcs_probe_sdk_" : "mooncake_kvcs_sdk_";
        const std::array operations{physical_probe_ ? "exists" : "query", "get",
                                    "put", "delete"};
        constexpr std::array stages{"root",     "manifest", "physical",
                                    "payload",  "metadata", "verify",
                                    "rollback", "mutation"};
        constexpr std::array results{"ok", "timeout", "error"};
        std::lock_guard lock(metrics_mutex_);
        for (size_t op = 0; op < operations.size(); ++op) {
            for (size_t stage = 0; stage < stages.size(); ++stage) {
                const size_t index = op * stages.size() + stage;
                if (stage_peak_[index] != 0) {
                    const std::string labels =
                        "{operation=\"" + std::string(operations[op]) +
                        "\",stage=\"" + stages[stage] + "\"} ";
                    output += prefix + "stage_inflight" + labels +
                              std::to_string(stage_inflight_[index]) + "\n";
                    output += prefix + "stage_inflight_peak" + labels +
                              std::to_string(stage_peak_[index]) + "\n";
                }
                for (size_t result = 0; result < results.size(); ++result) {
                    const auto& metric =
                        metrics_[(op * stages.size() + stage) * 3 + result];
                    if (metric.calls == 0) continue;
                    const std::string labels =
                        "{operation=\"" + std::string(operations[op]) +
                        "\",stage=\"" + stages[stage] + "\",result=\"" +
                        results[result] + "\"} ";
                    output += prefix + "calls_total" + labels +
                              std::to_string(metric.calls) + "\n";
                    output += prefix + "items_total" + labels +
                              std::to_string(metric.items) + "\n";
                    output += prefix + "duration_seconds_sum" + labels +
                              std::to_string(metric.duration_ns / 1e9) + "\n";
                }
            }
        }
        output += prefix + "inflight " + std::to_string(inflight_) + "\n";
        output +=
            prefix + "inflight_peak " + std::to_string(peak_inflight_) + "\n";
        if (physical_probe_) {
            output += prefix + "native_batches_total " +
                      std::to_string(probe_batches_) + "\n";
            output += prefix + "queue_seconds_sum " +
                      std::to_string(probe_queue_ns_ / 1e9) + "\n";
        }
    }

    // One descriptor per request, not one queued task per native chunk. Workers
    // reserve a chunk and rotate the descriptor to the back of the shared
    // queue. Processing may enqueue a continuation, but must never wait on this
    // pool.
    template <typename Results, typename Process, typename Completed>
    void QueryAsync(std::vector<ObjectKey> keys,
                    std::chrono::steady_clock::time_point deadline,
                    kvcs_ll_batch_opts_t options, SdkOperation operation,
                    SdkStage stage, Process process, Completed completed) {
        if (keys.empty()) {
            completed(Results{});
            return;
        }
        struct Completion {
            std::vector<ObjectKey> keys;
            Results results;
            size_t remaining;
            std::mutex mutex;
            std::function<void(Results)> completed;
        };
        auto completion = std::make_shared<Completion>();
        completion->keys = std::move(keys);
        completion->results = MakeErrors<Results>(completion->keys.size(),
                                                  ErrorCode::INTERNAL_ERROR);
        const size_t batch = query_batch_size_ == 0 ? completion->keys.size()
                                                    : query_batch_size_;
        completion->remaining = 1 + (completion->keys.size() - 1) / batch;
        completion->completed = std::move(completed);
        auto request = std::make_shared<QueryRequest>();
        request->count = completion->keys.size();
        request->batch = batch;
        request->run = [this, completion, deadline, options, operation, stage,
                        process = std::move(process)](size_t begin,
                                                      size_t count) {
            auto done = std::make_shared<std::atomic<bool>>(false);
            auto finish = [completion, done, begin, count](Results results) {
                if (done->exchange(true)) return;
                bool last;
                {
                    std::lock_guard lock(completion->mutex);
                    if (results.size() != count)
                        results = MakeErrors<Results>(
                            count, ErrorCode::INTERNAL_ERROR);
                    for (size_t i = 0; i < count; ++i)
                        completion->results[begin + i] = std::move(results[i]);
                    last = --completion->remaining == 0;
                }
                if (last) {
                    try {
                        completion->completed(std::move(completion->results));
                    } catch (...) {
                        // Consumer exceptions must not terminate a worker.
                    }
                }
            };
            try {
                const auto chunk = std::span<const ObjectKey>(completion->keys)
                                       .subspan(begin, count);
                auto native =
                    QueryNative(chunk, deadline, options, operation, stage);
                process(std::vector<ObjectKey>(chunk.begin(), chunk.end()),
                        std::move(native), finish);
            } catch (...) {
                finish(MakeErrors<Results>(count, ErrorCode::INTERNAL_ERROR));
            }
        };
        {
            std::lock_guard lock(queue_mutex_);
            queue_.push_back(std::move(request));
        }
        queue_cv_.notify_all();
    }

    void QueryAsync(std::vector<ObjectKey> keys,
                    std::chrono::steady_clock::time_point deadline,
                    kvcs_ll_batch_opts_t options, SdkOperation operation,
                    SdkStage stage,
                    std::function<void(PhysicalQueryResults)> completed) {
        QueryAsync<PhysicalQueryResults>(
            std::move(keys), deadline, options, operation, stage,
            [](std::vector<ObjectKey>, PhysicalQueryResults results,
               auto finish) { finish(std::move(results)); },
            std::move(completed));
    }

    PhysicalQueryResults Query(std::span<const ObjectKey> keys,
                               std::chrono::steady_clock::time_point deadline,
                               kvcs_ll_batch_opts_t options,
                               SdkOperation operation, SdkStage stage) {
        auto promise = std::make_shared<std::promise<PhysicalQueryResults>>();
        auto future = promise->get_future();
        QueryAsync(std::vector<ObjectKey>(keys.begin(), keys.end()), deadline,
                   options, operation, stage,
                   [promise](PhysicalQueryResults results) {
                       promise->set_value(std::move(results));
                   });
        return future.get();
    }

    tl::expected<kvcs_ll_client_t*, ErrorCode> Init() {
        std::lock_guard lock(mutex_);
        if (client_ != nullptr) return client_;

        kvcs_ll_config_t config{};
        config.efc_socket = efc_socket_.c_str();
        config.max_key_size = static_cast<int>(max_key_size_);
        config.max_value_size = static_cast<int64_t>(max_value_size_);
        config.max_keys_per_batch = max_keys_per_batch_;
        config.get_workers = get_workers_;
        config.set_workers = set_workers_;
        config.simple_workers = simple_workers_;
        client_ = kvcs_ll_create(&config);
        if (client_ == nullptr) {
            return tl::make_unexpected(errno == EINVAL
                                           ? ErrorCode::INVALID_PARAMS
                                           : ErrorCode::KVCS_UNAVAILABLE);
        }
        try {
            for (int i = 0; i < query_workers_; ++i) {
                workers_.emplace_back([this] {
                    while (true) {
                        std::shared_ptr<QueryRequest> request;
                        size_t begin, count;
                        {
                            std::unique_lock lock(queue_mutex_);
                            queue_cv_.wait(lock, [this] {
                                return !queue_.empty() ||
                                       (stopping_ && active_workers_ == 0);
                            });
                            if (queue_.empty()) return;
                            request = std::move(queue_.front());
                            queue_.pop_front();
                            begin = request->next;
                            count = std::min(request->batch,
                                             request->count - begin);
                            request->next += count;
                            if (request->next < request->count)
                                queue_.push_back(request);
                            ++active_workers_;
                        }
                        request->run(begin, count);
                        request.reset();
                        {
                            std::lock_guard lock(queue_mutex_);
                            --active_workers_;
                        }
                        queue_cv_.notify_all();
                    }
                });
            }
        } catch (...) {
            {
                std::lock_guard lock(queue_mutex_);
                stopping_ = true;
            }
            queue_cv_.notify_all();
            for (auto& worker : workers_) worker.join();
            workers_.clear();
            stopping_ = false;
            kvcs_ll_client_destroy(client_);
            client_ = nullptr;
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return client_;
    }

   private:
    struct Metric {
        uint64_t calls = 0;
        uint64_t items = 0;
        uint64_t duration_ns = 0;
    };

    void FinishCall(size_t base, size_t items,
                    std::chrono::steady_clock::time_point start, int status) {
        const size_t result = status >= 0 ? 0 : status == -ETIMEDOUT ? 1 : 2;
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::nanoseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        std::lock_guard lock(metrics_mutex_);
        auto& metric = metrics_[base + result];
        ++metric.calls;
        metric.items += items;
        metric.duration_ns += static_cast<uint64_t>(elapsed);
        --inflight_;
        --stage_inflight_[base / 3];
        constexpr size_t payload = static_cast<size_t>(SdkOperation::kGet) *
                                       static_cast<size_t>(SdkStage::kCount) +
                                   static_cast<size_t>(SdkStage::kPayload);
        if (base / 3 == payload && stage_inflight_[payload] == 0)
            calls_changed_.notify_all();
    }

    struct QueryRequest {
        size_t count = 0;
        size_t batch = 0;
        size_t next = 0;
        std::function<void(size_t, size_t)> run;
    };

    PhysicalQueryResults QueryNative(
        std::span<const ObjectKey> keys,
        std::chrono::steady_clock::time_point deadline,
        const kvcs_ll_batch_opts_t& options, SdkOperation operation,
        SdkStage stage) {
        auto pointers = BuildKeyPointers(keys, max_key_size_);
        if (!pointers)
            return MakeErrors<PhysicalQueryResults>(keys.size(),
                                                    pointers.error());
        if (std::chrono::steady_clock::now() >= deadline)
            return MakeErrors<PhysicalQueryResults>(keys.size(),
                                                    ErrorCode::RPC_TIMEOUT);
        QueryResults native(keys.size());
        const int count = static_cast<int>(keys.size());
        const int returned = Call(operation, stage, keys.size(), [&] {
            return kvcs_ll_batch_query(client_, pointers->data(), count,
                                       native.data(), count,
                                       DeadlineNs(deadline), &options);
        });
        auto complete = native.Complete(returned);
        if (!complete)
            return MakeErrors<PhysicalQueryResults>(keys.size(),
                                                    complete.error());
        if (std::chrono::steady_clock::now() >= deadline)
            return MakeErrors<PhysicalQueryResults>(keys.size(),
                                                    ErrorCode::RPC_TIMEOUT);
        PhysicalQueryResults results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i)
            results.emplace_back(std::string(
                BoundedString(native[i].status, sizeof(native[i].status))));
        return results;
    }

    int query_workers_ = 8;
    size_t query_batch_size_ = 0;
    std::vector<std::thread> workers_;
    std::deque<std::shared_ptr<QueryRequest>> queue_;
    std::mutex queue_mutex_;
    std::condition_variable queue_cv_;
    size_t active_workers_ = 0;
    bool stopping_ = false;
    mutable std::mutex metrics_mutex_;
    std::condition_variable calls_changed_;
    std::weak_ptr<KvcsLowLevelClientState> foreground_;
    std::mutex rate_mutex_;
    std::chrono::steady_clock::time_point next_probe_{};
    std::array<Metric, static_cast<size_t>(SdkOperation::kCount) *
                           static_cast<size_t>(SdkStage::kCount) * 3>
        metrics_{};
    std::array<uint64_t, static_cast<size_t>(SdkOperation::kCount) *
                             static_cast<size_t>(SdkStage::kCount)>
        stage_inflight_{};
    std::array<uint64_t, static_cast<size_t>(SdkOperation::kCount) *
                             static_cast<size_t>(SdkStage::kCount)>
        stage_peak_{};
    uint64_t inflight_ = 0;
    uint64_t peak_inflight_ = 0;
    std::string efc_socket_;
    uint32_t max_key_size_ = kKvcsDefaultMaxKeySize;
    uint64_t max_value_size_ = 0;
    int max_keys_per_batch_ = 0;
    int get_workers_ = 0;
    int set_workers_ = 0;
    int simple_workers_ = 0;
    bool physical_probe_ = false;
    uint64_t probe_batches_ = 0;
    uint64_t probe_queue_ns_ = 0;
    std::mutex mutex_;
    kvcs_ll_client_t* client_ = nullptr;
};

// Shared by all target drivers from one business client, but it allocates no
// SDK resources or threads until the first physical probe. Source configuration
// is captured, not re-read from process/socket tuning when the sweep starts.
class KvcsProbeClientContext {
   public:
    KvcsProbeClientContext(LowLevelConfig source,
                           std::weak_ptr<KvcsLowLevelClientState> foreground)
        : config_(std::move(source)), foreground_(std::move(foreground)) {}

    bool Acquire(std::chrono::steady_clock::time_point deadline) {
        const auto start = std::chrono::steady_clock::now();
        std::unique_lock lock(mutex_);
        ++queued_;
        const bool ready =
            changed_.wait_until(lock, deadline, [this] { return !active_; });
        --queued_;
        queue_ns_ += std::chrono::duration_cast<std::chrono::nanoseconds>(
                         std::chrono::steady_clock::now() - start)
                         .count();
        if (!ready || std::chrono::steady_clock::now() >= deadline)
            return false;
        active_ = true;
        return true;
    }
    void Release(std::chrono::steady_clock::time_point start) {
        std::lock_guard lock(mutex_);
        ++batches_;
        latency_ns_ += std::chrono::duration_cast<std::chrono::nanoseconds>(
                           std::chrono::steady_clock::now() - start)
                           .count();
        active_ = false;
        changed_.notify_all();
    }
    tl::expected<std::shared_ptr<KvcsLowLevelClientState>, ErrorCode> Get() {
        std::lock_guard lock(mutex_);
        if (state_) return state_;
        auto setting = [](const char* name, int fallback,
                          int maximum) -> tl::expected<int, ErrorCode> {
            const char* value = std::getenv(name);
            if (!value) return fallback;
            const std::string_view text(value);
            if (text.empty() ||
                !std::all_of(text.begin(), text.end(),
                             [](char c) { return c >= '0' && c <= '9'; }))
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            auto parsed = TryParseInteger<uint64_t>(text);
            if (!parsed || *parsed < 1 ||
                *parsed > static_cast<uint64_t>(maximum))
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            return static_cast<int>(*parsed);
        };
        auto batch = setting("MOONCAKE_KVCS_PROBE_KEYS_PER_BATCH", 32, 4096);
        auto workers = setting("MOONCAKE_KVCS_PROBE_WORKERS", 16, 128);
        if (!batch || !workers)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        config_.max_value_size = kManifestPayloadSize;
        config_.max_keys_per_batch = config_.query_keys_per_batch = *batch;
        config_.read_keys_per_batch = config_.write_keys_per_batch = *batch;
        config_.query_workers = config_.simple_workers = *workers;
        // Zero means SDK defaults, not disabled workers.
        config_.get_workers = config_.set_workers = 1;
        config_.physical_probe = true;
        auto state = std::make_shared<KvcsLowLevelClientState>(config_);
        state->SetForegroundState(foreground_);
        auto init = state->Init();
        if (!init) return tl::unexpected(init.error());
        state_ = std::move(state);
        return state_;
    }
    LowLevelConfig Config() const {
        std::lock_guard lock(mutex_);
        return config_;
    }
    void SerializeMetrics(std::string& output) const {
        std::shared_ptr<KvcsLowLevelClientState> state;
        {
            std::lock_guard lock(mutex_);
            if (!state_) return;
            state = state_;
            const std::string labels = "{purpose=\"physical_probe\"} ";
            output += "mooncake_kvcs_probe_queued" + labels +
                      std::to_string(queued_) + "\n";
            output += "mooncake_kvcs_probe_inflight" + labels +
                      std::to_string(active_) + "\n";
            output += "mooncake_kvcs_probe_batches_total" + labels +
                      std::to_string(batches_) + "\n";
            output += "mooncake_kvcs_probe_queue_seconds_sum" + labels +
                      std::to_string(queue_ns_ / 1e9) + "\n";
            output += "mooncake_kvcs_probe_duration_seconds_sum" + labels +
                      std::to_string(latency_ns_ / 1e9) + "\n";
        }
        state->SerializeMetrics(output);
    }

   private:
    mutable std::mutex mutex_;
    std::condition_variable changed_;
    LowLevelConfig config_;
    std::weak_ptr<KvcsLowLevelClientState> foreground_;
    std::shared_ptr<KvcsLowLevelClientState> state_;
    bool active_ = false;
    uint64_t queued_ = 0, batches_ = 0, queue_ns_ = 0, latency_ns_ = 0;
};

class KvcsCapiDriver final : public KvcsDriver {
   public:
    KvcsCapiDriver(LowLevelConfig config,
                   std::shared_ptr<KvcsLowLevelClientState> client_state,
                   bool serialize_metrics,
                   std::shared_ptr<KvcsProbeClientContext> probe_context = {})
        : mountpoint_index_(config.mountpoint_index),
          max_key_size_(config.max_key_size),
          max_value_size_(config.max_value_size),
          ring_batch_size_(config.max_keys_per_batch),
          read_batch_size_(config.read_keys_per_batch),
          write_batch_size_(config.write_keys_per_batch),
          get_workers_(config.get_workers),
          read_window_(config.read_window),
          serialize_metrics_(serialize_metrics),
          single_part_only_(config.single_part_only),
          legacy_layout_probe_(config.legacy_layout_probe),
          operation_timeout_ms_(config.operation_timeout_ms),
          query_operation_timeout_ms_(config.query_operation_timeout_ms),
          client_state_(std::move(client_state)),
          probe_context_(std::move(probe_context)) {}

    ~KvcsCapiDriver() override {
        // Keep this target's configuration and quarantine state alive through
        // callbacks, including continuations submitted by those callbacks.
        std::unique_lock lock(query_mutex_);
        query_cv_.wait(lock, [this] { return pending_queries_ == 0; });
    }

    tl::expected<void, ErrorCode> Init() override {
        if (client_ != nullptr) {
            return {};
        }
        if (!client_state_)
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        auto client = client_state_->Init();
        if (!client) return tl::make_unexpected(client.error());
        client_ = client.value();
        return {};
    }

    uint64_t MaxValueSize() const override { return max_value_size_; }
    bool SinglePartOnly() const override { return single_part_only_; }
    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        if (!client_) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::vector<kvcs_mountpoint_stat_t> native(KVCS_MOUNTPOINT_MAX);
        int count = 0;
        const int status = kvcs_ll_mp_stat(
            client_, native.data(), static_cast<int>(native.size()), &count,
            OperationDeadlineNs(operation_timeout_ms_));
        if (status < 0) return tl::make_unexpected(MapCallStatus(status));
        if (count < 0 || static_cast<size_t>(count) > native.size())
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        std::vector<KvcsMountpointStat> result;
        result.reserve(count);
        for (int i = 0; i < count; ++i) {
            const auto& entry = native[i];
            result.push_back(
                {entry.index,
                 std::string(BoundedString(entry.id, sizeof(entry.id))),
                 entry.total_bytes, entry.used_bytes});
        }
        return result;
    }
    uint32_t MaxKeySize() const override { return max_key_size_; }
    uint32_t MaxKeySizeForShards(uint32_t total_shard) const override {
        if (total_shard > 1 &&
            (max_value_size_ > (uint64_t{1} << 32) ||
             !IsKvcsKeyStringSafe(
                 LowLevelChunkKey({}, total_shard - 1, total_shard, UUID{1, 1}),
                 max_key_size_)))
            return 0;
        return LowLevelLogicalKeyLimit(max_key_size_, total_shard);
    }
    size_t MaxBatchKeys() const override { return ring_batch_size_; }
    size_t MaxReadBatchKeys() const override { return read_batch_size_; }
    size_t MaxWriteBatchKeys() const override { return write_batch_size_; }
    size_t ReadConcurrency() const override { return get_workers_; }
    size_t ReadWindow() const override {
        return get_workers_ == 0 ? 0 : std::max<size_t>(1, read_window_);
    }
    int64_t ReadDeadlineNs() const override {
        return OperationDeadlineNs(operation_timeout_ms_);
    }
    std::chrono::milliseconds GetTimeout() const override {
        return std::chrono::milliseconds(operation_timeout_ms_);
    }
    void SerializeMetrics(std::string& output) const override {
        if (serialize_metrics_) {
            client_state_->SerializeMetrics(output);
            if (probe_context_) probe_context_->SerializeMetrics(output);
        }
    }

    KvcsPutShardResults BatchPut(
        std::span<const KvcsShardPutRequest> requests) override {
        return BatchPutUntil(requests,
                             std::chrono::steady_clock::time_point::max());
    }

    KvcsPutShardResults BatchPutUntil(
        std::span<const KvcsShardPutRequest> requests,
        std::chrono::steady_clock::time_point parent_deadline) override {
        if (single_part_only_ && std::any_of(requests.begin(), requests.end(),
                                             [](const auto& request) {
                                                 return request.total_shard > 1;
                                             })) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::INVALID_PARAMS);
        }
        const auto deadline =
            std::min(parent_deadline, OperationDeadline(operation_timeout_ms_));
        if (std::chrono::steady_clock::now() >= deadline)
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::RPC_TIMEOUT);
        if (client_ == nullptr) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::INTERNAL_ERROR);
        }
        if (requests.empty()) {
            return {};
        }

        std::vector<PutGroup> groups;
        if (!ValidatePutRequests(requests, groups)) {
            return MakeErrors<KvcsPutShardResults>(requests.size(),
                                                   ErrorCode::INVALID_PARAMS);
        }
        std::vector<RawPutRecord> records;
        std::vector<uint8_t> reuse_matching_existing;
        std::vector<uint8_t> eligible(requests.size(), 1);
        records.reserve(requests.size());
        reuse_matching_existing.reserve(requests.size());
        for (const auto& request : requests) {
            records.push_back(RawPutRecord{
                .logical_key = request.logical_key,
                .key = LowLevelChunkKey(request.logical_key, request.shard_id,
                                        request.total_shard),
                .slices = request.slices,
                .size = request.size,
            });
            reuse_matching_existing.push_back(request.total_shard > 1);
        }
        for (const auto& group : groups) {
            bool quarantined = IsLogicalKeyQuarantined(group.logical_key) ||
                               (group.total_shard > 1 &&
                                IsPhysicalRecordQuarantined(
                                    LowLevelManifestKey(group.logical_key)));
            for (const size_t request_index : group.request_indices) {
                quarantined = quarantined || IsPhysicalRecordQuarantined(
                                                 records[request_index].key);
            }
            if (!quarantined) continue;
            for (const size_t request_index : group.request_indices) {
                eligible[request_index] = 0;
            }
            LOG(ERROR)
                << "KVCS Low Level Put rejected because a physical key has "
                   "an indeterminate earlier operation, key="
                << group.logical_key
                << ", mountpoint_index=" << mountpoint_index_;
        }
        KvcsPutShardResults preflight(requests.size());
        std::vector<MutationLease> leases;
        std::unordered_map<std::string, size_t> lease_indices;
        std::vector<size_t> group_leases(groups.size());
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& group = groups[i];
            if (eligible[group.request_indices.front()] == 0) {
                for (size_t index : group.request_indices)
                    preflight[index] =
                        tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
                continue;
            }
            group_leases[i] =
                AddMutationGate(group.logical_key, group.request_indices,
                                leases, lease_indices);
        }
        AcquireMutationGates(leases, deadline, preflight);
        std::vector<ObjectKey> logical_keys;
        std::vector<size_t> query_groups;
        logical_keys.reserve(groups.size());
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto& group = groups[i];
            if (!preflight[group.request_indices.front()]) {
                for (size_t index : group.request_indices) eligible[index] = 0;
                continue;
            }
            logical_keys.push_back(group.logical_key);
            query_groups.push_back(i);
        }
        // A single-part deployment writes each logical key to exactly that
        // key, so the physical pre-Put check inside PutRecords already answers
        // the logical-identity question for a fresh write. Only the legacy
        // probe needs this extra root query.
        const bool logical_preflight_needed =
            !single_part_only_ || legacy_layout_probe_;
        KvcsDriverQueryResults existing;
        if (logical_preflight_needed) {
            existing = QueryUntil(logical_keys, deadline,
                                  ObjectStorageQueryMode::kRead,
                                  !single_part_only_ || legacy_layout_probe_);
            if (existing.size() != logical_keys.size()) {
                for (size_t i : query_groups)
                    for (size_t index : groups[i].request_indices)
                        preflight[index] =
                            tl::unexpected(ErrorCode::INTERNAL_ERROR);
                FinalizeMutationGates(leases, deadline, preflight);
                return preflight;
            }
        }
        for (size_t i = 0; i < existing.size(); ++i) {
            const auto& group = groups[query_groups[i]];
            if (!existing[i] &&
                existing[i].error() == ErrorCode::OBJECT_NOT_FOUND)
                continue;
            const auto error = existing[i] ? ErrorCode::OBJECT_ALREADY_EXISTS
                                           : existing[i].error();
            for (size_t index : group.request_indices) {
                eligible[index] = 0;
                preflight[index] = tl::make_unexpected(error);
            }
        }
        auto chunk_put =
            PutRecords(records, deadline, reuse_matching_existing, eligible);
        KvcsPutShardResults results = std::move(chunk_put.results);
        for (size_t i = 0; i < results.size(); ++i) {
            if (!preflight[i]) results[i] = std::move(preflight[i]);
        }

        // Low-Level batches are not atomic. If one chunk fails, remove only
        // sibling chunks this call definitely inserted. Deterministic
        // physical keys do not identify write ownership, so deleting failed or
        // ambiguous keys could destroy an existing or concurrent object.
        for (size_t group_index = 0; group_index < groups.size();
             ++group_index) {
            const auto& group = groups[group_index];
            if (eligible[group.request_indices.front()] == 0) continue;
            auto& lease = leases[group_leases[group_index]];
            lease.outcome_known =
                lease.outcome_known &&
                std::all_of(group.request_indices.begin(),
                            group.request_indices.end(),
                            [&chunk_put](size_t index) {
                                return chunk_put.outcome_known[index];
                            });
            const bool failed = std::any_of(
                group.request_indices.begin(), group.request_indices.end(),
                [&results](size_t index) { return !results[index]; });
            if (!failed) continue;

            std::optional<ErrorCode> group_error;
            const bool rollback_safe = std::all_of(
                group.request_indices.begin(), group.request_indices.end(),
                [&chunk_put](size_t index) {
                    return chunk_put.outcome_known[index];
                });
            for (size_t request_index : group.request_indices) {
                if (!results[request_index]) {
                    const ErrorCode error = results[request_index].error();
                    if (!group_error || (IsKvcsTransientError(*group_error) &&
                                         !IsKvcsTransientError(error))) {
                        group_error = error;
                    }
                }
            }

            ErrorCode put_error =
                rollback_safe ? group_error.value_or(ErrorCode::INTERNAL_ERROR)
                              : ErrorCode::KVCS_INCOMPLETE;
            if (rollback_safe) {
                std::vector<std::string> rollback_keys;
                rollback_keys.reserve(group.request_indices.size());
                for (size_t request_index : group.request_indices) {
                    if (chunk_put.inserted[request_index]) {
                        rollback_keys.push_back(records[request_index].key);
                    }
                }
                auto cleanup = DeletePhysicalRecords(
                    rollback_keys, group.logical_key, deadline);
                if (!cleanup) {
                    lease.retain = true;
                    put_error = ErrorCode::KVCS_INCOMPLETE;
                    LOG(WARNING)
                        << "KVCS Low Level chunk rollback failed, key="
                        << group.logical_key
                        << ", put_error=" << toString(put_error)
                        << ", cleanup_error=" << toString(cleanup.error())
                        << ", mountpoint_index=" << mountpoint_index_;
                }
            } else {
                const size_t inserted_chunks = std::count_if(
                    group.request_indices.begin(), group.request_indices.end(),
                    [&chunk_put](size_t index) {
                        return chunk_put.inserted[index];
                    });
                LOG(WARNING)
                    << "KVCS Low Level chunk rollback skipped because a Put "
                       "outcome is ambiguous, key="
                    << group.logical_key
                    << ", put_error=" << toString(put_error)
                    << ", inserted_chunks=" << inserted_chunks
                    << ", mountpoint_index=" << mountpoint_index_;
            }
            if (put_error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                put_error =
                    ResolveExistingPutConflict(group.logical_key, deadline);
            }
            for (size_t request_index : group.request_indices) {
                results[request_index] = tl::make_unexpected(put_error);
            }
        }

        std::vector<size_t> manifest_groups;
        for (size_t group_index = 0; group_index < groups.size();
             ++group_index) {
            const auto& group = groups[group_index];
            if (group.total_shard == 1) {
                continue;
            }
            const bool data_ok = std::all_of(
                group.request_indices.begin(), group.request_indices.end(),
                [&results](size_t index) {
                    return results[index].has_value();
                });
            if (data_ok) {
                manifest_groups.push_back(group_index);
            }
        }
        if (manifest_groups.empty()) {
            FinalizeMutationGates(leases, deadline, results);
            return results;
        }

        // Commit private copies; staging keys remain shared by retries.
        std::vector<UUID> generations(groups.size());
        std::vector<RawPutRecord> private_records;
        std::vector<size_t> private_indices(requests.size());
        private_records.reserve(requests.size());
        for (size_t group_index : manifest_groups) {
            const auto& group = groups[group_index];
            generations[group_index] = generate_uuid();
            for (size_t request_index : group.request_indices) {
                const auto& request = requests[request_index];
                private_indices[request_index] = private_records.size();
                private_records.push_back(RawPutRecord{
                    .logical_key = group.logical_key,
                    .key = LowLevelChunkKey(group.logical_key, request.shard_id,
                                            group.total_shard,
                                            generations[group_index]),
                    .slices = request.slices,
                    .size = request.size,
                });
            }
        }
        auto private_put = PutRecords(private_records, deadline);
        std::vector<size_t> publish_groups;
        for (size_t group_index : manifest_groups) {
            const auto& group = groups[group_index];
            auto& lease = leases[group_leases[group_index]];
            std::optional<ErrorCode> group_error;
            bool rollback_safe = true;
            for (size_t request_index : group.request_indices) {
                const size_t index = private_indices[request_index];
                rollback_safe =
                    rollback_safe && private_put.outcome_known[index];
                if (!private_put.results[index]) {
                    const ErrorCode error = private_put.results[index].error();
                    if (!group_error || (IsKvcsTransientError(*group_error) &&
                                         !IsKvcsTransientError(error)))
                        group_error = error;
                }
            }
            lease.outcome_known = lease.outcome_known && rollback_safe;
            if (!group_error) {
                publish_groups.push_back(group_index);
                continue;
            }
            ErrorCode put_error =
                rollback_safe ? *group_error : ErrorCode::KVCS_INCOMPLETE;
            if (rollback_safe) {
                std::vector<std::string> rollback_keys;
                for (size_t request_index : group.request_indices) {
                    const size_t index = private_indices[request_index];
                    if (private_put.inserted[index])
                        rollback_keys.push_back(private_records[index].key);
                    if (chunk_put.inserted[request_index])
                        rollback_keys.push_back(records[request_index].key);
                }
                auto cleanup = DeletePhysicalRecords(
                    rollback_keys, group.logical_key, deadline);
                if (!cleanup) {
                    lease.retain = true;
                    put_error = ErrorCode::KVCS_INCOMPLETE;
                    LOG(WARNING)
                        << "KVCS Low Level private-copy rollback failed, key="
                        << group.logical_key
                        << ", cleanup_error=" << toString(cleanup.error());
                }
            } else {
                LOG(WARNING) << "KVCS Low Level private-copy rollback skipped "
                                "because a Put outcome is ambiguous, key="
                             << group.logical_key;
            }
            for (size_t request_index : group.request_indices)
                results[request_index] = tl::make_unexpected(put_error);
        }
        manifest_groups = std::move(publish_groups);
        if (manifest_groups.empty()) {
            FinalizeMutationGates(leases, deadline, results);
            return results;
        }

        std::vector<std::array<uint8_t, kManifestPayloadSize>> manifest_values(
            manifest_groups.size());
        std::vector<Slice> manifest_slices(manifest_groups.size());
        std::vector<RawPutRecord> manifest_records;
        manifest_records.reserve(manifest_groups.size());
        for (size_t index = 0; index < manifest_groups.size(); ++index) {
            const auto& group = groups[manifest_groups[index]];
            manifest_values[index] =
                EncodeManifest(group.total_size, max_value_size_,
                               generations[manifest_groups[index]]);
            manifest_slices[index] = Slice{manifest_values[index].data(),
                                           manifest_values[index].size()};
            manifest_records.push_back(RawPutRecord{
                .logical_key = group.logical_key,
                .key = LowLevelManifestKey(group.logical_key),
                .slices = std::span<const Slice>(&manifest_slices[index], 1),
                .size = manifest_values[index].size(),
            });
        }

        auto manifest_put =
            PutRecords(manifest_records, deadline, {}, {}, SdkStage::kManifest);
        auto& manifest_results = manifest_put.results;
        for (size_t index = 0; index < manifest_results.size(); ++index) {
            const auto& group = groups[manifest_groups[index]];
            auto& lease = leases[group_leases[manifest_groups[index]]];
            lease.outcome_known =
                lease.outcome_known && manifest_put.outcome_known[index];
            if (manifest_results[index]) {
                std::vector<std::string> staging_keys;
                for (size_t request_index : group.request_indices) {
                    if (chunk_put.inserted[request_index])
                        staging_keys.push_back(records[request_index].key);
                }
                auto cleanup = DeletePhysicalRecords(
                    staging_keys, group.logical_key, deadline);
                if (!cleanup) {
                    lease.retain = true;
                    LOG(WARNING)
                        << "KVCS Low Level committed staging cleanup failed, "
                           "key="
                        << group.logical_key
                        << ", cleanup_error=" << toString(cleanup.error());
                    for (size_t request_index : group.request_indices)
                        results[request_index] =
                            tl::make_unexpected(ErrorCode::KVCS_INCOMPLETE);
                }
                continue;
            }
            ErrorCode put_error = manifest_results[index].error();
            if (manifest_put.outcome_known[index]) {
                std::vector<std::string> rollback_keys;
                rollback_keys.reserve(group.request_indices.size() * 2);
                for (size_t request_index : group.request_indices) {
                    const size_t private_index = private_indices[request_index];
                    if (private_put.inserted[private_index])
                        rollback_keys.push_back(
                            private_records[private_index].key);
                    if (chunk_put.inserted[request_index]) {
                        rollback_keys.push_back(records[request_index].key);
                    }
                }
                auto cleanup = DeletePhysicalRecords(
                    rollback_keys, group.logical_key, deadline);
                if (!cleanup) {
                    lease.retain = true;
                    put_error = ErrorCode::KVCS_INCOMPLETE;
                    LOG(WARNING)
                        << "KVCS Low Level manifest rollback failed, key="
                        << group.logical_key
                        << ", put_error=" << toString(put_error)
                        << ", cleanup_error=" << toString(cleanup.error())
                        << ", mountpoint_index=" << mountpoint_index_;
                }
            } else {
                put_error = ErrorCode::KVCS_INCOMPLETE;
                LOG(WARNING)
                    << "KVCS Low Level manifest rollback skipped because the "
                       "manifest Put outcome is ambiguous, key="
                    << group.logical_key
                    << ", put_error=" << toString(put_error)
                    << ", inserted_chunks="
                    << std::count_if(
                           group.request_indices.begin(),
                           group.request_indices.end(),
                           [&chunk_put](size_t request_index) {
                               return chunk_put.inserted[request_index];
                           })
                    << ", mountpoint_index=" << mountpoint_index_;
            }
            if (put_error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                put_error =
                    ResolveExistingPutConflict(group.logical_key, deadline);
            }
            for (size_t request_index : group.request_indices) {
                results[request_index] = tl::make_unexpected(put_error);
            }
        }
        FinalizeMutationGates(leases, deadline, results);
        return results;
    }

    std::string PhysicalProbeBackendId() const override {
        return client_
                   ? "kvcs-lowlevel:mount:" + std::to_string(mountpoint_index_)
                   : std::string{};
    }

    std::vector<tl::expected<bool, ErrorCode>> BatchProbePhysical(
        std::span<const KvcsProbeObject> objects,
        std::chrono::steady_clock::time_point deadline) override {
        using Results = std::vector<tl::expected<bool, ErrorCode>>;
        if (!client_ || !probe_context_)
            return MakeErrors<Results>(objects.size(),
                                       ErrorCode::KVCS_UNAVAILABLE);
        if (objects.empty()) return {};
        if (std::any_of(objects.begin(), objects.end(), [](const auto& object) {
                return object.key.starts_with('!');
            }))
            return MakeErrors<Results>(objects.size(),
                                       ErrorCode::INVALID_PARAMS);
        if (!probe_context_->Acquire(deadline))
            return MakeErrors<Results>(objects.size(), ErrorCode::RPC_TIMEOUT);
        struct Admission {
            KvcsProbeClientContext& context;
            std::chrono::steady_clock::time_point start;
            ~Admission() { context.Release(start); }
        } admission{*probe_context_, std::chrono::steady_clock::now()};
        try {
            auto state = probe_context_->Get();
            if (!state)
                return MakeErrors<Results>(objects.size(), state.error());
            auto config = probe_context_->Config();
            config.mountpoint_index = mountpoint_index_;
            KvcsCapiDriver probe(config, *state, false);
            auto initialized = probe.Init();
            if (!initialized)
                return MakeErrors<Results>(objects.size(), initialized.error());
            return (*state)->ExecuteProbe(
                objects.size(),
                [&probe, objects, deadline](size_t begin, size_t count) {
                    return probe.ProbeChunk(objects.subspan(begin, count),
                                            deadline);
                });
        } catch (...) {
            return MakeErrors<Results>(objects.size(),
                                       ErrorCode::INTERNAL_ERROR);
        }
    }

    // Runs on an isolated probe worker. Native calls are direct: never enqueue
    // and future.get on the same pool. Each worker holds at most one manifest
    // and one native part batch, independent of the object's part count.
    std::vector<tl::expected<bool, ErrorCode>> ProbeChunk(
        std::span<const KvcsProbeObject> objects,
        std::chrono::steady_clock::time_point deadline) {
        using Results = std::vector<tl::expected<bool, ErrorCode>>;
        Results results(objects.size(), tl::unexpected(ErrorCode::RPC_TIMEOUT));
        if (std::chrono::steady_clock::now() >= deadline) return results;
        std::vector<ObjectKey> keys;
        keys.reserve(objects.size());
        for (const auto& object : objects) keys.push_back(object.key);
        const size_t batch_size = client_state_->QueryBatchSize();
        auto exists = [](const tl::expected<std::string, ErrorCode>& value)
            -> tl::expected<bool, ErrorCode> {
            if (!value) return tl::unexpected(value.error());
            if (*value == "ok") return true;
            if (*value == "not_found") return false;
            return tl::unexpected(
                *value == "timeout"       ? ErrorCode::RPC_TIMEOUT
                : *value == "unavailable" ? ErrorCode::KVCS_UNAVAILABLE
                : *value == "incomplete"  ? ErrorCode::KVCS_INCOMPLETE
                                          : ErrorCode::INTERNAL_ERROR);
        };
        auto roots = client_state_->ProbeQuery(keys, deadline, batch_options_,
                                               SdkStage::kRoot);
        if (roots.size() != keys.size())
            return MakeErrors<Results>(keys.size(), ErrorCode::INTERNAL_ERROR);
        for (size_t i = 0; i < keys.size(); ++i) {
            auto root = exists(roots[i]);
            if (!root || *root) {
                results[i] = root;
                continue;
            }
            // Metadata zero is unknown. Only immutable same-key evidence of an
            // inline layout makes the definite root miss conclusive.
            if (objects[i].object_size > 0 &&
                objects[i].chunk_size == objects[i].object_size) {
                results[i] = false;
                continue;
            }
            auto key = std::span<const ObjectKey>(keys).subspan(i, 1);
            KvcsDriverQueryResults manifests(
                1, tl::unexpected(ErrorCode::INTERNAL_ERROR));
            ResolveChunkManifests(key, {0}, manifests, deadline, true);
            if (!manifests[0]) {
                results[i] = manifests[0].error() == ErrorCode::OBJECT_NOT_FOUND
                                 ? tl::expected<bool, ErrorCode>(false)
                                 : tl::unexpected(manifests[0].error());
                continue;
            }
            const auto& manifest = *manifests[0];
            bool all_present = true;
            std::optional<ErrorCode> error;
            for (size_t part = 0; part < manifest.total_shard;
                 part += batch_size) {
                if (std::chrono::steady_clock::now() >= deadline) {
                    error = ErrorCode::RPC_TIMEOUT;
                    break;
                }
                const size_t count =
                    std::min(batch_size,
                             static_cast<size_t>(manifest.total_shard) - part);
                std::vector<ObjectKey> physical;
                physical.reserve(count);
                for (size_t j = 0; j < count; ++j)
                    physical.push_back(LowLevelChunkKey(
                        key[0], static_cast<uint32_t>(part + j),
                        manifest.total_shard, manifest.write_generation));
                auto native = client_state_->ProbeQuery(
                    physical, deadline, batch_options_, SdkStage::kPhysical);
                if (native.size() != count) {
                    error = ErrorCode::INTERNAL_ERROR;
                    break;
                }
                for (const auto& item : native) {
                    auto present = exists(item);
                    if (!present) {
                        if (!error) error = present.error();
                    } else if (!*present) {
                        all_present = false;
                    }
                }
                // A definite miss cannot mask another part's error.
                if (error) break;
            }
            results[i] =
                error ? tl::expected<bool, ErrorCode>(tl::unexpected(*error))
                      : tl::expected<bool, ErrorCode>(all_present);
        }
        if (std::chrono::steady_clock::now() >= deadline)
            return MakeErrors<Results>(objects.size(), ErrorCode::RPC_TIMEOUT);
        return results;
    }

    KvcsDriverQueryResults BatchQuery(
        std::span<const ObjectKey> logical_keys) override {
        return QueryUntil(logical_keys,
                          OperationDeadline(operation_timeout_ms_),
                          ObjectStorageQueryMode::kMetadata, false);
    }

    KvcsDriverQueryResults BatchQueryUntil(
        std::span<const ObjectKey> logical_keys,
        std::chrono::steady_clock::time_point deadline) override {
        return QueryUntil(
            logical_keys,
            std::min(deadline, OperationDeadline(query_operation_timeout_ms_)),
            ObjectStorageQueryMode::kMetadata, false);
    }

    KvcsDriverQueryResults BatchQueryForRead(
        std::span<const ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline)
        override {
        return QueryUntil(
            logical_keys,
            deadline.value_or(OperationDeadline(operation_timeout_ms_)),
            ObjectStorageQueryMode::kRead, false);
    }

    KvcsDriverQueryResults BatchQueryForExistence(
        std::span<const ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline)
        override {
        return QueryUntil(
            logical_keys,
            deadline.value_or(OperationDeadline(operation_timeout_ms_)),
            ObjectStorageQueryMode::kExists, false);
    }

    void BatchQueryAsync(
        std::vector<ObjectKey> logical_keys,
        std::optional<std::chrono::steady_clock::time_point> deadline,
        ObjectStorageQueryMode mode, QueryCallback completed) override {
        auto until =
            deadline.value_or(OperationDeadline(operation_timeout_ms_));
        if (deadline && mode == ObjectStorageQueryMode::kMetadata)
            until =
                std::min(until, OperationDeadline(query_operation_timeout_ms_));
        QueryAsyncUntil(std::move(logical_keys), until, mode,
                        std::move(completed), false);
    }

    KvcsDriverQueryResults QueryUntil(
        std::span<const ObjectKey> logical_keys,
        std::chrono::steady_clock::time_point deadline,
        ObjectStorageQueryMode mode, bool allow_legacy_layout = true) {
        auto promise = std::make_shared<std::promise<KvcsDriverQueryResults>>();
        auto future = promise->get_future();
        QueryAsyncUntil(
            std::vector<ObjectKey>(logical_keys.begin(), logical_keys.end()),
            deadline, mode,
            [promise](KvcsDriverQueryResults results) {
                promise->set_value(std::move(results));
            },
            allow_legacy_layout);
        return future.get();
    }

    void QueryAsyncUntil(std::vector<ObjectKey> logical_keys,
                         std::chrono::steady_clock::time_point deadline,
                         ObjectStorageQueryMode mode, QueryCallback completed,
                         bool allow_legacy_layout) {
        const size_t count = logical_keys.size();
        auto done = std::make_shared<std::atomic<bool>>(false);
        {
            std::lock_guard lock(query_mutex_);
            ++pending_queries_;
        }
        auto finish = [this, done, completed = std::move(completed)](
                          KvcsDriverQueryResults results) {
            if (done->exchange(true)) return;
            if (completed) {
                try {
                    completed(std::move(results));
                } catch (...) {
                }
            }
            std::lock_guard lock(query_mutex_);
            --pending_queries_;
            query_cv_.notify_all();
        };
        try {
            if (client_ == nullptr) {
                finish(MakeErrors<KvcsDriverQueryResults>(
                    count, ErrorCode::INTERNAL_ERROR));
                return;
            }
            if (logical_keys.empty()) {
                finish({});
                return;
            }
            deadline =
                std::min(deadline, OperationDeadline(operation_timeout_ms_));
            auto results = MakeErrors<KvcsDriverQueryResults>(
                count, ErrorCode::INTERNAL_ERROR);
            std::vector<ObjectKey> active_keys;
            std::vector<size_t> active_indices;
            active_keys.reserve(count);
            active_indices.reserve(count);
            for (size_t index = 0; index < count; ++index) {
                if (logical_keys[index].starts_with('!')) {
                    results[index] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                } else if (IsLogicalKeyQuarantined(logical_keys[index])) {
                    results[index] = tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
                } else {
                    active_keys.push_back(std::move(logical_keys[index]));
                    active_indices.push_back(index);
                }
            }
            if (active_keys.empty()) {
                finish(std::move(results));
                return;
            }
            auto merge = [results = std::move(results),
                          indices = std::move(active_indices),
                          finish](KvcsDriverQueryResults active) mutable {
                if (active.size() != indices.size()) {
                    finish(MakeErrors<KvcsDriverQueryResults>(
                        results.size(), ErrorCode::INTERNAL_ERROR));
                    return;
                }
                for (size_t i = 0; i < indices.size(); ++i)
                    results[indices[i]] = std::move(active[i]);
                finish(std::move(results));
            };
            if (mode == ObjectStorageQueryMode::kExists) {
                // Aggregate root misses before submitting one manifest request
                // descriptor. Never expand a logical request into queued tasks
                // for every manifest chunk.
                auto roots = active_keys;
                client_state_->QueryAsync(
                    std::move(roots), deadline, batch_options_,
                    SdkOperation::kQuery, SdkStage::kRoot,
                    [this, keys = std::move(active_keys), deadline, mode,
                     allow_legacy_layout, merge = std::move(merge)](
                        PhysicalQueryResults native) mutable {
                        const size_t count = keys.size();
                        try {
                            QueryChunkAsync(std::move(keys), deadline, mode,
                                            std::move(native),
                                            allow_legacy_layout, merge);
                        } catch (...) {
                            merge(MakeErrors<KvcsDriverQueryResults>(
                                count, ErrorCode::INTERNAL_ERROR));
                        }
                    });
            } else {
                client_state_->QueryAsync<KvcsDriverQueryResults>(
                    std::move(active_keys), deadline, batch_options_,
                    SdkOperation::kQuery, SdkStage::kRoot,
                    [this, deadline, mode, allow_legacy_layout](
                        std::vector<ObjectKey> keys,
                        PhysicalQueryResults native,
                        QueryCallback chunk_completed) {
                        QueryChunkAsync(std::move(keys), deadline, mode,
                                        std::move(native), allow_legacy_layout,
                                        std::move(chunk_completed));
                    },
                    std::move(merge));
            }
        } catch (...) {
            finish(MakeErrors<KvcsDriverQueryResults>(
                count, ErrorCode::INTERNAL_ERROR));
        }
    }

    KvcsGetShardResults BatchGet(
        std::span<const KvcsShardGetRequest> requests) override {
        return GetUntil(requests, OperationDeadline(operation_timeout_ms_));
    }

    KvcsGetShardResults BatchGetUntil(
        std::span<const KvcsShardGetRequest> requests,
        std::chrono::steady_clock::time_point deadline) override {
        return GetUntil(
            requests,
            std::min(deadline, OperationDeadline(operation_timeout_ms_)));
    }

    KvcsGetShardResults GetUntil(std::span<const KvcsShardGetRequest> requests,
                                 std::chrono::steady_clock::time_point deadline,
                                 bool resolve_generation = true) {
        if (client_ == nullptr) {
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   ErrorCode::INTERNAL_ERROR);
        }
        if (requests.empty()) return {};
        if (std::chrono::steady_clock::now() >= deadline)
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   ErrorCode::RPC_TIMEOUT);
        if (resolve_generation) {
            std::vector<ObjectKey> keys;
            std::unordered_map<ObjectKey, size_t> key_indices;
            for (const auto& request : requests) {
                if (!ValidateGetRequest(request))
                    return MakeErrors<KvcsGetShardResults>(
                        requests.size(), ErrorCode::INVALID_PARAMS);
                if (request.total_shard <= 1 ||
                    request.write_generation != UUID{} ||
                    IsLogicalKeyQuarantined(request.logical_key))
                    continue;
                auto [entry, inserted] =
                    key_indices.emplace(request.logical_key, keys.size());
                if (inserted) keys.push_back(request.logical_key);
            }
            if (!keys.empty()) {
                std::vector<size_t> missing;
                missing.reserve(keys.size());
                for (size_t i = 0; i < keys.size(); ++i) missing.push_back(i);
                auto manifests = MakeErrors<KvcsDriverQueryResults>(
                    keys.size(), ErrorCode::INTERNAL_ERROR);
                ResolveChunkManifests(keys, missing, manifests, deadline);
                std::vector<bool> layout_matches(keys.size(), true);
                for (const auto& request : requests) {
                    if (request.total_shard <= 1 ||
                        request.write_generation != UUID{})
                        continue;
                    auto entry = key_indices.find(request.logical_key);
                    if (entry == key_indices.end()) continue;
                    const auto& manifest = manifests[entry->second];
                    if (!manifest) continue;
                    if (request.total_shard != manifest->total_shard ||
                        request.shard_id >= manifest->shards.size() ||
                        manifest->shards[request.shard_id].shard_id !=
                            request.shard_id ||
                        request.size != manifest->shards[request.shard_id].size)
                        layout_matches[entry->second] = false;
                }
                KvcsGetShardResults results(requests.size());
                std::vector<KvcsShardGetRequest> resolved;
                std::vector<size_t> owners;
                resolved.reserve(requests.size());
                owners.reserve(requests.size());
                for (size_t i = 0; i < requests.size(); ++i) {
                    auto request = requests[i];
                    auto entry = key_indices.find(request.logical_key);
                    if (request.total_shard > 1 &&
                        request.write_generation == UUID{} &&
                        entry != key_indices.end() &&
                        !layout_matches[entry->second]) {
                        results[i] = tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
                        continue;
                    }
                    if (request.total_shard > 1 &&
                        request.write_generation == UUID{} &&
                        entry != key_indices.end()) {
                        const auto& manifest = manifests[entry->second];
                        if (!manifest) {
                            results[i] = tl::unexpected(manifest.error());
                            continue;
                        }
                        request.write_generation = manifest->write_generation;
                    }
                    resolved.push_back(std::move(request));
                    owners.push_back(i);
                }
                auto read = GetUntil(resolved, deadline, false);
                for (size_t i = 0; i < owners.size(); ++i)
                    results[owners[i]] = std::move(read[i]);
                return results;
            }
        }
        if (read_batch_size_ != 0 && requests.size() > read_batch_size_) {
            for (const auto& request : requests) {
                if (!ValidateGetRequest(request))
                    return MakeErrors<KvcsGetShardResults>(
                        requests.size(), ErrorCode::INVALID_PARAMS);
            }
            KvcsGetShardResults combined;
            combined.reserve(requests.size());
            for (size_t begin = 0; begin < requests.size();
                 begin += read_batch_size_) {
                auto chunk = GetUntil(
                    requests.subspan(begin, std::min(read_batch_size_,
                                                     requests.size() - begin)),
                    deadline, false);
                for (auto& result : chunk)
                    combined.push_back(std::move(result));
            }
            return combined;
        }
        if (requests.size() > static_cast<size_t>(INT_MAX)) {
            return MakeErrors<KvcsGetShardResults>(requests.size(),
                                                   ErrorCode::INVALID_PARAMS);
        }

        KvcsGetShardResults results(
            requests.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<size_t> active_indices;
        std::vector<KvcsShardGetRequest> active_requests;
        std::vector<size_t> dynamic_indices;
        std::vector<KvcsShardGetRequest> dynamic_requests;
        active_indices.reserve(requests.size());
        active_requests.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            const auto& request = requests[index];
            if (IsLogicalKeyQuarantined(request.logical_key)) {
                results[index] =
                    tl::make_unexpected(ErrorCode::KVCS_INCOMPLETE);
                continue;
            }
            if (!ValidateGetRequest(request)) {
                return MakeErrors<KvcsGetShardResults>(
                    requests.size(), ErrorCode::INVALID_PARAMS);
            }
            if (request.size == 0) {
                dynamic_indices.push_back(index);
                dynamic_requests.push_back(request);
            } else {
                active_indices.push_back(index);
                active_requests.push_back(request);
            }
        }
        if (!dynamic_requests.empty()) {
            std::vector<kvcs_ll_get_item_t> items;
            items.reserve(dynamic_requests.size());
            for (const auto& request : dynamic_requests)
                items.push_back(
                    kvcs_ll_get_item_t{.key = request.logical_key.c_str()});
            DynamicGetBuffers output(dynamic_requests, max_value_size_);
            const int call_status =
                std::chrono::steady_clock::now() >= deadline
                    ? -ETIMEDOUT
                    : client_state_->Call(
                          SdkOperation::kGet, SdkStage::kPayload, items.size(),
                          [&] {
                              return kvcs_ll_batch_get(
                                  client_, items.data(),
                                  static_cast<int>(items.size()),
                                  DynamicGetBuffers::Copy, &output,
                                  DeadlineNs(deadline), &batch_options_);
                          });
            auto dynamic_results = output.Finish(call_status);
            for (size_t i = 0; i < dynamic_results.size(); ++i)
                results[dynamic_indices[i]] = std::move(dynamic_results[i]);
        }
        if (active_requests.empty()) return results;

        std::vector<std::string> keys;
        std::vector<kvcs_ll_get_item_t> items;
        keys.reserve(active_requests.size());
        items.reserve(active_requests.size());
        for (const auto& request : active_requests) {
            keys.push_back(LowLevelChunkKey(
                request.logical_key, request.shard_id, request.total_shard,
                request.write_generation));
            if (!IsKvcsKeyStringSafe(keys.back(), max_key_size_)) {
                return MakeErrors<KvcsGetShardResults>(
                    requests.size(), ErrorCode::INVALID_PARAMS);
            }
        }
        for (size_t index = 0; index < active_requests.size(); ++index) {
            items.push_back(kvcs_ll_get_item_t{.key = keys[index].c_str()});
        }

        BatchGetBuffers output(active_requests);
        std::vector<int> statuses(active_requests.size());
        std::vector<size_t> lengths(active_requests.size());
        const int count = static_cast<int>(active_requests.size());
        const int call_status =
            std::chrono::steady_clock::now() >= deadline
                ? -ETIMEDOUT
                : client_state_->Call(
                      SdkOperation::kGet, SdkStage::kPayload, count, [&] {
                          return kvcs_ll_batch_get_into(
                              client_, items.data(), count, output.buffers(),
                              output.capacities(), statuses.data(),
                              lengths.data(), DeadlineNs(deadline),
                              &batch_options_);
                      });
        auto active_results =
            call_status < 0
                ? MakeErrors<KvcsGetShardResults>(active_requests.size(),
                                                  MapCallStatus(call_status))
                : output.Finish(active_requests, statuses, lengths);
        for (size_t index = 0; index < active_results.size(); ++index) {
            results[active_indices[index]] = std::move(active_results[index]);
        }
        return results;
    }

    KvcsDeleteResults BatchDelete(
        std::span<const ObjectKey> logical_keys) override {
        if (client_ == nullptr) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INTERNAL_ERROR);
        }
        if (logical_keys.empty()) {
            return {};
        }
        if (logical_keys.size() > static_cast<size_t>(INT_MAX)) {
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INVALID_PARAMS);
        }

        const auto deadline = OperationDeadline(operation_timeout_ms_);
        if (std::any_of(logical_keys.begin(), logical_keys.end(),
                        [this](const auto& key) {
                            return !IsKvcsKeyStringSafe(key, max_key_size_) ||
                                   IsReservedMutationKey(key);
                        }))
            return MakeErrors<KvcsDeleteResults>(logical_keys.size(),
                                                 ErrorCode::INVALID_PARAMS);
        KvcsDeleteResults results(logical_keys.size());
        std::vector<MutationLease> leases;
        std::unordered_map<std::string, size_t> lease_indices;
        std::vector<size_t> owner_leases(logical_keys.size());
        for (size_t i = 0; i < logical_keys.size(); ++i) {
            if (IsLogicalKeyQuarantined(logical_keys[i])) {
                results[i] = tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
                continue;
            }
            const std::array<size_t, 1> owner{i};
            owner_leases[i] =
                AddMutationGate(logical_keys[i], owner, leases, lease_indices);
        }
        AcquireMutationGates(leases, deadline, results);
        std::vector<ObjectKey> active_keys;
        std::vector<size_t> active_owners;
        for (size_t i = 0; i < logical_keys.size(); ++i) {
            if (!results[i]) continue;
            active_keys.push_back(logical_keys[i]);
            active_owners.push_back(i);
        }
        auto active_query =
            QueryUntil(active_keys, deadline, ObjectStorageQueryMode::kRead);
        if (active_query.size() != active_keys.size()) {
            for (size_t owner : active_owners)
                results[owner] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            FinalizeMutationGates(leases, deadline, results);
            return results;
        }
        auto query_results = MakeErrors<KvcsDriverQueryResults>(
            logical_keys.size(), ErrorCode::INTERNAL_ERROR);
        for (size_t i = 0; i < active_owners.size(); ++i)
            query_results[active_owners[i]] = std::move(active_query[i]);
        std::vector<std::string> data_keys;
        std::vector<size_t> data_owners;
        std::vector<std::string> manifest_keys;
        std::vector<size_t> manifest_owners;
        for (size_t index = 0; index < query_results.size(); ++index) {
            if (!results[index]) continue;
            if (IsLogicalKeyQuarantined(logical_keys[index])) {
                results[index] =
                    tl::make_unexpected(ErrorCode::KVCS_INCOMPLETE);
                continue;
            }
            const auto& query = query_results[index];
            if (!query) {
                if (query.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    continue;
                }
                results[index] = tl::make_unexpected(query.error());
                continue;
            }

            const auto& manifest = *query;
            if (!manifest.layout_known || manifest.total_shard <= 1) {
                data_keys.push_back(logical_keys[index]);
                data_owners.push_back(index);
                continue;
            }
            auto validation = ValidateKvcsManifest(manifest);
            if (!validation) {
                results[index] = tl::make_unexpected(validation.error());
                continue;
            }
            for (uint32_t shard = 0; shard < manifest.total_shard; ++shard) {
                data_keys.push_back(LowLevelChunkKey(
                    logical_keys[index], shard, manifest.total_shard,
                    manifest.write_generation));
                data_owners.push_back(index);
            }
            manifest_keys.push_back(LowLevelManifestKey(logical_keys[index]));
            manifest_owners.push_back(index);
        }

        auto delete_physical = [&](std::span<const std::string> keys,
                                   std::span<const size_t> owners) {
            if (keys.empty()) return;
            if (keys.size() != owners.size() ||
                keys.size() > static_cast<size_t>(INT_MAX)) {
                for (size_t owner : owners) {
                    if (results[owner]) {
                        results[owner] =
                            tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                }
                return;
            }
            const bool invalid_key =
                std::any_of(keys.begin(), keys.end(), [this](const auto& key) {
                    return !IsKvcsKeyStringSafe(key, max_key_size_);
                });
            if (invalid_key) {
                for (const size_t owner : owners) {
                    if (results[owner]) {
                        results[owner] =
                            tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                }
                return;
            }

            std::vector<const char*> key_pointers;
            key_pointers.reserve(keys.size());
            for (const auto& key : keys) {
                key_pointers.push_back(key.c_str());
            }
            std::vector<int> statuses(keys.size());
            const int count = static_cast<int>(keys.size());
            if (std::chrono::steady_clock::now() >= deadline) {
                for (size_t owner : owners)
                    if (results[owner])
                        results[owner] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
                return;
            }
            const int call_status = client_state_->Call(
                SdkOperation::kDelete, SdkStage::kPhysical, count, [&] {
                    return kvcs_ll_batch_delete(
                        client_, key_pointers.data(), count, statuses.data(),
                        count, DeadlineNs(deadline), &batch_options_);
                });
            if (call_status < 0) {
                const ErrorCode error = MapCallStatus(call_status);
                QuarantinePhysicalRecords(keys, "delete-call", error);
                for (const size_t owner : owners) {
                    leases[owner_leases[owner]].outcome_known = false;
                    QuarantineLogicalKey(logical_keys[owner], "delete-call",
                                         error);
                }
                for (size_t owner : owners) {
                    if (results[owner]) {
                        results[owner] = tl::make_unexpected(error);
                    }
                }
                return;
            }

            for (size_t index = 0; index < statuses.size(); ++index) {
                if (statuses[index] >= 0) continue;
                const ErrorCode error = MapItemStatus(statuses[index]);
                if (error == ErrorCode::OBJECT_NOT_FOUND) continue;
                if (!IsDefinitePerItemDeleteRejection(statuses[index])) {
                    leases[owner_leases[owners[index]]].outcome_known = false;
                    const std::array<std::string, 1> ambiguous_key{keys[index]};
                    QuarantinePhysicalRecords(ambiguous_key, "delete-item",
                                              error);
                    QuarantineLogicalKey(logical_keys[owners[index]],
                                         "delete-item", error);
                }
                const size_t owner = owners[index];
                if (results[owner]) {
                    results[owner] = tl::make_unexpected(error);
                }
            }
        };

        // Keep the manifest until every chunk is gone. A failed delete can
        // then be retried without losing the metadata needed to locate the
        // remaining chunks.
        delete_physical(data_keys, data_owners);

        std::vector<std::string> ready_manifest_keys;
        std::vector<size_t> ready_manifest_owners;
        ready_manifest_keys.reserve(manifest_keys.size());
        ready_manifest_owners.reserve(manifest_owners.size());
        for (size_t index = 0; index < manifest_keys.size(); ++index) {
            if (results[manifest_owners[index]]) {
                ready_manifest_keys.push_back(std::move(manifest_keys[index]));
                ready_manifest_owners.push_back(manifest_owners[index]);
            }
        }
        delete_physical(ready_manifest_keys, ready_manifest_owners);
        FinalizeMutationGates(leases, deadline, results);
        return results;
    }

   private:
    struct PutGroup {
        ObjectKey logical_key;
        uint32_t total_shard = 0;
        uint64_t total_size = 0;
        std::vector<size_t> request_indices;
    };

    struct RawPutRecord {
        ObjectKey logical_key;
        std::string key;
        std::span<const Slice> slices;
        uint64_t size = 0;
    };

    struct RawPutResults {
        KvcsPutShardResults results;
        std::vector<bool> inserted;
        std::vector<bool> outcome_known;
    };

    struct MutationLease {
        std::string key;
        std::vector<size_t> owners;
        bool acquired = false;
        bool outcome_known = true;
        bool retain = false;
        bool release_attempted = false;
    };

    size_t AddMutationGate(
        std::string_view logical_key, std::span<const size_t> owners,
        std::vector<MutationLease>& leases,
        std::unordered_map<std::string, size_t>& lease_indices) const {
        std::string key = "!" + object_storage_signing::Sha256Hex(logical_key);
        auto [entry, inserted] = lease_indices.emplace(key, leases.size());
        if (inserted) leases.push_back(MutationLease{.key = std::move(key)});
        auto& lease = leases[entry->second];
        lease.owners.insert(lease.owners.end(), owners.begin(), owners.end());
        return entry->second;
    }

    void AcquireMutationGates(std::vector<MutationLease>& leases,
                              std::chrono::steady_clock::time_point deadline,
                              KvcsIoResults& results) const {
        uint8_t value = 1;
        const Slice slice{&value, 1};
        std::vector<RawPutRecord> records;
        records.reserve(leases.size());
        for (const auto& lease : leases)
            records.push_back(RawPutRecord{
                .logical_key = lease.key,
                .key = lease.key,
                .slices = std::span<const Slice>(&slice, 1),
                .size = 1,
            });
        auto put = PutRecords(records, deadline, {}, {}, SdkStage::kMutation);
        for (size_t i = 0; i < leases.size(); ++i) {
            auto& lease = leases[i];
            // Only an acknowledged insertion owns a gate, never matching bytes.
            lease.acquired = put.inserted[i];
            lease.outcome_known = put.outcome_known[i];
            lease.retain = !lease.outcome_known;
            if (lease.acquired) continue;
            const ErrorCode error = !lease.outcome_known || put.results[i] ||
                                            put.results[i].error() ==
                                                ErrorCode::OBJECT_ALREADY_EXISTS
                                        ? ErrorCode::KVCS_INCOMPLETE
                                        : put.results[i].error();
            for (size_t owner : lease.owners)
                results[owner] = tl::unexpected(error);
        }
    }

    void FinalizeMutationGates(std::vector<MutationLease>& leases,
                               std::chrono::steady_clock::time_point deadline,
                               KvcsIoResults& results) const {
        std::vector<size_t> release_indices;
        for (size_t i = 0; i < leases.size(); ++i) {
            auto& lease = leases[i];
            if (!lease.acquired) continue;
            if (!lease.outcome_known) lease.retain = true;
            if (lease.retain) {
                for (size_t owner : lease.owners)
                    if (results[owner])
                        results[owner] =
                            tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
            } else if (!lease.release_attempted) {
                release_indices.push_back(i);
            }
        }
        const size_t batch =
            ring_batch_size_ == 0 ? release_indices.size() : ring_batch_size_;
        for (size_t begin = 0; begin < release_indices.size(); begin += batch) {
            const int count = static_cast<int>(
                std::min(batch, release_indices.size() - begin));
            std::vector<const char*> keys;
            keys.reserve(count);
            for (size_t i = begin; i < begin + count; ++i) {
                auto& lease = leases[release_indices[i]];
                lease.release_attempted = true;
                keys.push_back(lease.key.c_str());
            }
            std::vector<int> statuses(count);
            const int call_status =
                std::chrono::steady_clock::now() >= deadline
                    ? -ETIMEDOUT
                    : client_state_->Call(
                          SdkOperation::kDelete, SdkStage::kMutation, count,
                          [&] {
                              return kvcs_ll_batch_delete(
                                  client_, keys.data(), count, statuses.data(),
                                  count, DeadlineNs(deadline), &batch_options_);
                          });
            for (size_t i = 0; i < static_cast<size_t>(count); ++i) {
                auto& lease = leases[release_indices[begin + i]];
                if (call_status >= 0 &&
                    MapItemStatus(statuses[i]) == ErrorCode::OK)
                    continue;
                lease.retain = true;
                for (size_t owner : lease.owners)
                    if (results[owner])
                        results[owner] =
                            tl::unexpected(ErrorCode::KVCS_INCOMPLETE);
            }
        }
    }

    bool IsPhysicalRecordQuarantined(std::string_view key) const {
        std::lock_guard lock(quarantine_mutex_);
        return quarantined_physical_keys_.contains(std::string(key));
    }

    bool IsLogicalKeyQuarantined(std::string_view key) const {
        std::lock_guard lock(quarantine_mutex_);
        return quarantined_logical_keys_.contains(std::string(key));
    }

    void QuarantineLogicalKey(std::string_view key, std::string_view operation,
                              ErrorCode error) const {
        if (key.empty()) return;
        bool inserted = false;
        {
            std::lock_guard lock(quarantine_mutex_);
            inserted =
                quarantined_logical_keys_.insert(std::string(key)).second;
        }
        if (inserted) {
            LOG(ERROR)
                << "KVCS Low Level quarantined logical key after an "
                   "indeterminate operation, operation="
                << operation << ", mapped_error=" << toString(error)
                << ", key=" << key << ", mountpoint_index=" << mountpoint_index_
                << "; all reads, writes, and deletes for this logical key "
                   "remain fail-closed until process restart";
        }
    }

    void QuarantinePhysicalRecords(std::span<const std::string> keys,
                                   std::string_view operation,
                                   ErrorCode error) const {
        if (keys.empty()) return;
        size_t inserted = 0;
        {
            std::lock_guard lock(quarantine_mutex_);
            for (const auto& key : keys) {
                inserted += quarantined_physical_keys_.insert(key).second;
            }
        }
        if (inserted != 0) {
            LOG(ERROR) << "KVCS Low Level quarantined physical keys after an "
                          "indeterminate operation, operation="
                       << operation << ", mapped_error=" << toString(error)
                       << ", new_keys=" << inserted
                       << ", mountpoint_index=" << mountpoint_index_
                       << "; writes using these keys remain fail-closed until "
                          "process restart";
        }
    }

    struct RecordMatchContext {
        const RawPutRecord* record = nullptr;
        bool matched = false;
        bool completed = false;
        ErrorCode error = ErrorCode::INTERNAL_ERROR;
    };

    static void MatchRecord(int count, const void* const* data,
                            const size_t* lengths, const int* statuses,
                            void* opaque) {
        auto* context = static_cast<RecordMatchContext*>(opaque);
        if (count != 1 || context == nullptr || context->record == nullptr) {
            return;
        }
        context->completed = true;
        if (statuses[0] <= 0) {
            context->error = statuses[0] == 0 ? ErrorCode::OBJECT_NOT_FOUND
                                              : MapItemStatus(statuses[0]);
            return;
        }
        context->error = ErrorCode::OK;
        if (data[0] == nullptr || lengths[0] != context->record->size) return;

        const auto* source = static_cast<const uint8_t*>(data[0]);
        size_t offset = 0;
        for (const auto& slice : context->record->slices) {
            if (slice.size != 0 &&
                std::memcmp(source + offset, slice.ptr, slice.size) != 0) {
                return;
            }
            offset += slice.size;
        }
        context->matched = true;
    }

    tl::expected<bool, ErrorCode> ExistingRecordMatches(
        const RawPutRecord& record,
        std::chrono::steady_clock::time_point deadline) const {
        const uint64_t timeout_ms =
            RemainingTimeoutMs(deadline, operation_timeout_ms_);
        if (timeout_ms == 0) {
            return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
        }
        kvcs_ll_get_item_t item{.key = record.key.c_str()};
        RecordMatchContext context{.record = &record};
        const int call_status =
            client_state_->Call(SdkOperation::kGet, SdkStage::kVerify, 1, [&] {
                return kvcs_ll_batch_get(client_, &item, 1, MatchRecord,
                                         &context, DeadlineNs(deadline),
                                         &batch_options_);
            });
        if (call_status < 0) {
            return tl::make_unexpected(MapCallStatus(call_status));
        }
        if (!context.completed ||
            context.error == ErrorCode::OBJECT_NOT_FOUND) {
            // The existence check and value read observed different states.
            // Do not classify a concurrent change as a reusable record.
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        if (context.error != ErrorCode::OK) {
            return tl::make_unexpected(context.error);
        }
        return context.matched;
    }

    bool ValidatePutRequests(std::span<const KvcsShardPutRequest> requests,
                             std::vector<PutGroup>& groups) const {
        if (requests.size() > static_cast<size_t>(INT_MAX)) return false;
        std::unordered_map<ObjectKey, size_t> group_by_key;
        group_by_key.reserve(requests.size());
        for (size_t index = 0; index < requests.size(); ++index) {
            const auto& request = requests[index];
            if (request.total_shard == 0 ||
                request.total_shard > kKvcsMaxMaterializedShards) {
                return false;
            }
            const uint32_t key_limit =
                LowLevelLogicalKeyLimit(max_key_size_, request.total_shard);
            if (IsReservedMutationKey(request.logical_key) ||
                !ValidateShardRequest(request, key_limit, max_value_size_) ||
                (request.total_shard > 1 &&
                 (max_value_size_ > (uint64_t{1} << 32) ||
                  !IsKvcsKeyStringSafe(
                      LowLevelChunkKey(request.logical_key, request.shard_id,
                                       request.total_shard, UUID{1, 1}),
                      max_key_size_)))) {
                return false;
            }
            auto [position, inserted] =
                group_by_key.emplace(request.logical_key, groups.size());
            if (inserted) {
                groups.push_back(PutGroup{
                    .logical_key = request.logical_key,
                    .total_shard = request.total_shard,
                    .total_size = 0,
                    .request_indices = {},
                });
            }
            auto& group = groups[position->second];
            if (group.total_shard != request.total_shard ||
                request.size >
                    std::numeric_limits<uint64_t>::max() - group.total_size) {
                return false;
            }
            group.total_size += request.size;
            group.request_indices.push_back(index);
        }

        for (const auto& group : groups) {
            if (group.request_indices.size() != group.total_shard) return false;
            std::vector<bool> seen(group.total_shard, false);
            for (size_t request_index : group.request_indices) {
                const auto& request = requests[request_index];
                if (seen[request.shard_id]) return false;
                seen[request.shard_id] = true;
                if (group.total_shard > 1 &&
                    ((request.shard_id + 1 < group.total_shard &&
                      request.size != max_value_size_) ||
                     (request.shard_id + 1 == group.total_shard &&
                      request.size > max_value_size_))) {
                    return false;
                }
            }
        }
        return true;
    }

    bool ValidateGetRequest(const KvcsShardGetRequest& request) const {
        if (request.logical_key.starts_with('!') || request.total_shard == 0 ||
            request.total_shard > kKvcsMaxMaterializedShards) {
            return false;
        }
        const uint32_t key_limit =
            LowLevelLogicalKeyLimit(max_key_size_, request.total_shard);
        if (request.size == 0) {
            if (request.total_shard != 1 || request.shard_id != 0 ||
                !IsKvcsKeyStringSafe(request.logical_key, key_limit))
                return false;
            size_t capacity = 0;
            for (const auto& slice : request.slices) {
                if ((!slice.ptr && slice.size != 0) ||
                    slice.size > std::numeric_limits<size_t>::max() - capacity)
                    return false;
                capacity += slice.size;
            }
            return request.prepare || capacity != 0;
        }
        return ValidateShardRequest(request, key_limit, max_value_size_) &&
               (request.total_shard != 1 || request.shard_id == 0);
    }

    ErrorCode ResolveExistingPutConflict(
        const ObjectKey& key, std::chrono::steady_clock::time_point deadline) {
        const std::array<ObjectKey, 1> keys{key};
        const auto existing =
            QueryUntil(keys, deadline, ObjectStorageQueryMode::kRead);
        if (existing.size() != 1) return ErrorCode::INTERNAL_ERROR;
        if (existing[0]) return ErrorCode::OBJECT_ALREADY_EXISTS;
        return existing[0].error() == ErrorCode::OBJECT_NOT_FOUND
                   ? ErrorCode::KVCS_INCOMPLETE
                   : existing[0].error();
    }

    RawPutResults PutRecords(
        std::span<const RawPutRecord> records,
        std::chrono::steady_clock::time_point deadline,
        std::span<const uint8_t> reuse_matching_existing = {},
        std::span<const uint8_t> eligible = {},
        SdkStage stage = SdkStage::kPayload) const {
        if (records.empty()) {
            return {
                .results = {},
                .inserted = {},
                .outcome_known = {},
            };
        }
        if (!reuse_matching_existing.empty() &&
            reuse_matching_existing.size() != records.size()) {
            return {
                .results = MakeErrors<KvcsPutShardResults>(
                    records.size(), ErrorCode::INVALID_PARAMS),
                .inserted = std::vector<bool>(records.size(), false),
                .outcome_known = std::vector<bool>(records.size(), true),
            };
        }
        if (!eligible.empty() && eligible.size() != records.size()) {
            return {
                .results = MakeErrors<KvcsPutShardResults>(
                    records.size(), ErrorCode::INVALID_PARAMS),
                .inserted = std::vector<bool>(records.size(), false),
                .outcome_known = std::vector<bool>(records.size(), true),
            };
        }

        std::vector<uint8_t> effective_eligible(records.size(), 1);
        if (!eligible.empty()) {
            std::copy(eligible.begin(), eligible.end(),
                      effective_eligible.begin());
        }
        for (size_t index = 0; index < records.size(); ++index) {
            if (IsPhysicalRecordQuarantined(records[index].key) ||
                IsLogicalKeyQuarantined(records[index].logical_key)) {
                effective_eligible[index] = 0;
            }
        }
        if (std::any_of(effective_eligible.begin(), effective_eligible.end(),
                        [](uint8_t value) { return value == 0; })) {
            RawPutResults combined{
                .results = MakeErrors<KvcsPutShardResults>(
                    records.size(), ErrorCode::KVCS_INCOMPLETE),
                .inserted = std::vector<bool>(records.size(), false),
                .outcome_known = std::vector<bool>(records.size(), true),
            };
            std::vector<RawPutRecord> active_records;
            std::vector<uint8_t> active_reuse;
            std::vector<size_t> active_indices;
            active_records.reserve(records.size());
            active_indices.reserve(records.size());
            if (!reuse_matching_existing.empty()) {
                active_reuse.reserve(records.size());
            }
            for (size_t index = 0; index < records.size(); ++index) {
                if (effective_eligible[index] == 0) continue;
                active_records.push_back(records[index]);
                active_indices.push_back(index);
                if (!reuse_matching_existing.empty()) {
                    active_reuse.push_back(reuse_matching_existing[index]);
                }
            }
            if (active_records.empty()) return combined;

            auto active_results =
                PutRecords(active_records, deadline, active_reuse, {}, stage);
            for (size_t index = 0; index < active_indices.size(); ++index) {
                const size_t output_index = active_indices[index];
                combined.results[output_index] =
                    std::move(active_results.results[index]);
                combined.inserted[output_index] =
                    active_results.inserted[index];
                combined.outcome_known[output_index] =
                    active_results.outcome_known[index];
            }
            return combined;
        }

        KvcsPutShardResults results(
            records.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<bool> inserted(records.size(), false);
        std::vector<bool> outcome_known(records.size(), true);
        const auto key_limit =
            stage == SdkStage::kMutation ? kMutationGateKeySize : max_key_size_;
        for (size_t index = 0; index < records.size(); ++index) {
            if (!IsKvcsKeyStringSafe(records[index].key, key_limit)) {
                return {
                    .results = MakeErrors<KvcsPutShardResults>(
                        records.size(), ErrorCode::INVALID_PARAMS),
                    .inserted = std::vector<bool>(records.size(), false),
                    .outcome_known = std::vector<bool>(records.size(), true),
                };
            }
        }

        std::vector<ObjectKey> physical_keys;
        physical_keys.reserve(records.size());
        for (const auto& record : records) physical_keys.push_back(record.key);
        auto existing = client_state_->Query(
            physical_keys, deadline, batch_options_, SdkOperation::kQuery,
            stage == SdkStage::kMutation ? SdkStage::kMutation
                                         : SdkStage::kPhysical);

        std::vector<size_t> put_indices;
        put_indices.reserve(records.size());
        for (size_t index = 0; index < records.size(); ++index) {
            if (!existing[index]) {
                results[index] = tl::unexpected(existing[index].error());
                continue;
            }
            const std::string_view status = *existing[index];
            if (status == "not_found") {
                put_indices.push_back(index);
                continue;
            }
            if (status == "ok") {
                const bool may_reuse = !reuse_matching_existing.empty() &&
                                       reuse_matching_existing[index] != 0;
                if (!may_reuse) {
                    results[index] =
                        tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                    continue;
                }
                auto matches = ExistingRecordMatches(records[index], deadline);
                if (!matches) {
                    LOG(WARNING)
                        << "KVCS Low Level existing-record verification failed"
                        << ", mapped_error=" << toString(matches.error())
                        << ", mountpoint_index=" << mountpoint_index_
                        << ", key=" << records[index].key;
                    results[index] = tl::make_unexpected(matches.error());
                } else if (*matches) {
                    // A previous partial Put may have left a physical record
                    // behind after rollback cleanup failed. Reuse it only when
                    // its bytes exactly match this Put; it is not owned by this
                    // call and must not be rolled back.
                    results[index] = {};
                } else {
                    results[index] =
                        tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
                }
                continue;
            }

            ErrorCode error = ErrorCode::INTERNAL_ERROR;
            if (status == "incomplete") {
                error = ErrorCode::KVCS_INCOMPLETE;
            } else if (status == "unavailable") {
                error = ErrorCode::KVCS_UNAVAILABLE;
            } else if (status == "timeout") {
                error = ErrorCode::RPC_TIMEOUT;
            }
            LOG(WARNING) << "KVCS Low Level pre-Put query failed, status="
                         << status << ", mapped_error=" << toString(error)
                         << ", mountpoint_index=" << mountpoint_index_
                         << ", key=" << records[index].key;
            results[index] = tl::make_unexpected(error);
        }

        if (put_indices.empty()) {
            return {
                .results = std::move(results),
                .inserted = std::move(inserted),
                .outcome_known = std::move(outcome_known),
            };
        }

        const uint64_t timeout_ms =
            RemainingTimeoutMs(deadline, operation_timeout_ms_);
        if (timeout_ms == 0) {
            for (size_t index : put_indices) {
                results[index] = tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            }
            return {
                .results = std::move(results),
                .inserted = std::move(inserted),
                // No Put was submitted after the preflight timed out.
                .outcome_known = std::move(outcome_known),
            };
        }

        std::vector<std::vector<const void*>> pointers(put_indices.size());
        std::vector<std::vector<size_t>> lengths(put_indices.size());
        std::vector<kvcs_ll_put_item_t> items;
        items.reserve(put_indices.size());
        for (size_t item_index = 0; item_index < put_indices.size();
             ++item_index) {
            const size_t record_index = put_indices[item_index];
            pointers[item_index].reserve(records[record_index].slices.size());
            lengths[item_index].reserve(records[record_index].slices.size());
            for (const auto& slice : records[record_index].slices) {
                pointers[item_index].push_back(slice.ptr);
                lengths[item_index].push_back(slice.size);
            }
            items.push_back(kvcs_ll_put_item_t{
                .key = records[record_index].key.c_str(),
                .value_segs = pointers[item_index].data(),
                .seg_lens = lengths[item_index].data(),
                .seg_count = static_cast<int>(pointers[item_index].size()),
            });
        }

        std::vector<kvcs_put_result_t> native_results(put_indices.size());
        const size_t batch =
            write_batch_size_ == 0 ? put_indices.size() : write_batch_size_;
        std::vector<uint8_t> submitted_ok(put_indices.size(), 0);
        for (size_t begin = 0; begin < put_indices.size(); begin += batch) {
            const int count =
                static_cast<int>(std::min(batch, put_indices.size() - begin));
            if (std::chrono::steady_clock::now() >= deadline) {
                for (size_t i = begin; i < put_indices.size(); ++i)
                    results[put_indices[i]] =
                        tl::unexpected(ErrorCode::RPC_TIMEOUT);
                break;
            }
            const int call_status =
                client_state_->Call(SdkOperation::kPut, stage, count, [&] {
                    return kvcs_ll_batch_put(
                        client_, items.data() + begin, count,
                        native_results.data() + begin, count,
                        DeadlineNs(deadline), &batch_options_);
                });
            if (call_status >= 0) {
                std::fill(submitted_ok.begin() + begin,
                          submitted_ok.begin() + begin + count, 1);
                continue;
            }
            const auto error = MapCallStatus(call_status);
            std::vector<std::string> ambiguous_keys;
            for (size_t i = begin; i < begin + count; ++i) {
                const size_t index = put_indices[i];
                ambiguous_keys.push_back(records[index].key);
                QuarantineLogicalKey(records[index].logical_key, "put-call",
                                     error);
                results[index] = tl::unexpected(error);
                outcome_known[index] = false;
            }
            QuarantinePhysicalRecords(ambiguous_keys, "put-call", error);
            for (size_t i = begin + count; i < put_indices.size(); ++i)
                results[put_indices[i]] = tl::unexpected(error);
            break;
        }

        for (size_t item_index = 0; item_index < put_indices.size();
             ++item_index) {
            if (!submitted_ok[item_index]) continue;
            const size_t index = put_indices[item_index];
            const int native_status = native_results[item_index].status;
            const ErrorCode error = MapItemStatus(native_status);
            if (error == ErrorCode::OK) {
                results[index] = {};
                inserted[index] = true;
            } else if (error == ErrorCode::OBJECT_ALREADY_EXISTS &&
                       !reuse_matching_existing.empty() &&
                       reuse_matching_existing[index] != 0) {
                auto matches = ExistingRecordMatches(records[index], deadline);
                if (!matches) {
                    LOG(WARNING)
                        << "KVCS Low Level existing-record verification failed"
                        << ", mapped_error=" << toString(matches.error())
                        << ", mountpoint_index=" << mountpoint_index_
                        << ", key=" << records[index].key;
                    results[index] = tl::make_unexpected(matches.error());
                } else if (*matches) {
                    results[index] = {};
                } else {
                    results[index] = tl::make_unexpected(error);
                }
            } else {
                if (error != ErrorCode::OBJECT_ALREADY_EXISTS) {
                    LOG(WARNING)
                        << "KVCS Low Level put item failed, status="
                        << native_status << ", mapped_error=" << toString(error)
                        << ", mountpoint_index=" << mountpoint_index_
                        << ", key=" << records[index].key;
                }
                results[index] = tl::make_unexpected(error);
            }
            if (!results[index]) {
                outcome_known[index] =
                    IsDefinitePerItemPutRejection(native_status);
                if (!outcome_known[index]) {
                    const std::array<std::string, 1> ambiguous_key{
                        records[index].key};
                    QuarantinePhysicalRecords(ambiguous_key, "put-item",
                                              results[index].error());
                    QuarantineLogicalKey(records[index].logical_key, "put-item",
                                         results[index].error());
                }
            }
        }
        return {
            .results = std::move(results),
            .inserted = std::move(inserted),
            .outcome_known = std::move(outcome_known),
        };
    }

    tl::expected<void, ErrorCode> DeletePhysicalRecords(
        std::span<const std::string> keys, std::string_view logical_key,
        std::chrono::steady_clock::time_point deadline) const {
        if (keys.empty()) return {};
        if (keys.size() > static_cast<size_t>(INT_MAX)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (std::any_of(keys.begin(), keys.end(), [this](const auto& key) {
                return !IsKvcsKeyStringSafe(key, max_key_size_);
            })) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        std::vector<const char*> key_pointers;
        key_pointers.reserve(keys.size());
        for (const auto& key : keys) key_pointers.push_back(key.c_str());
        std::vector<int> statuses(keys.size());
        const int count = static_cast<int>(keys.size());
        if (std::chrono::steady_clock::now() >= deadline) {
            QuarantinePhysicalRecords(keys, "rollback-deadline",
                                      ErrorCode::RPC_TIMEOUT);
            QuarantineLogicalKey(logical_key, "rollback-deadline",
                                 ErrorCode::RPC_TIMEOUT);
            return tl::unexpected(ErrorCode::RPC_TIMEOUT);
        }
        // KVCS does not guarantee that a timeout means the delete was not
        // applied. Retrying could delete data inserted by a concurrent writer.
        const int call_status = client_state_->Call(
            SdkOperation::kDelete, SdkStage::kRollback, count, [&] {
                return kvcs_ll_batch_delete(
                    client_, key_pointers.data(), count, statuses.data(), count,
                    DeadlineNs(deadline), &batch_options_);
            });
        if (call_status < 0) {
            const ErrorCode error = MapCallStatus(call_status);
            QuarantinePhysicalRecords(keys, "rollback-delete-call", error);
            QuarantineLogicalKey(logical_key, "rollback-delete-call", error);
            return tl::make_unexpected(error);
        }
        std::optional<ErrorCode> first_error;
        for (size_t index = 0; index < statuses.size(); ++index) {
            const int status = statuses[index];
            const ErrorCode error = MapItemStatus(status);
            if (error != ErrorCode::OK &&
                error != ErrorCode::OBJECT_NOT_FOUND) {
                if (!IsDefinitePerItemDeleteRejection(status)) {
                    const std::array<std::string, 1> ambiguous_key{keys[index]};
                    QuarantinePhysicalRecords(ambiguous_key,
                                              "rollback-delete-item", error);
                    QuarantineLogicalKey(logical_key, "rollback-delete-item",
                                         error);
                }
                if (!first_error) first_error = error;
            }
        }
        if (first_error) return tl::make_unexpected(*first_error);
        return {};
    }

    void QueryChunkAsync(std::vector<ObjectKey> logical_keys,
                         std::chrono::steady_clock::time_point deadline,
                         ObjectStorageQueryMode mode,
                         PhysicalQueryResults native, bool allow_legacy_layout,
                         QueryCallback completed) const {
        KvcsDriverQueryResults results(
            logical_keys.size(),
            tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        std::vector<size_t> missing;
        std::vector<size_t> inline_values;
        for (size_t index = 0; index < logical_keys.size(); ++index) {
            const auto& result = native[index];
            if (!result) {
                results[index] = tl::unexpected(result.error());
                continue;
            }
            const std::string_view status = *result;
            if (status == "ok") {
                inline_values.push_back(index);
                results[index] =
                    KvcsManifest{.logical_key = logical_keys[index],
                                 .total_shard = 1,
                                 .total_size = 0,
                                 .shards = {},
                                 .layout_known = false,
                                 .single_part_known = true};
            } else if (status == "not_found") {
                if (single_part_only_ && !allow_legacy_layout) {
                    results[index] =
                        tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                } else {
                    missing.push_back(index);
                }
            } else if (status == "incomplete") {
                results[index] =
                    tl::make_unexpected(ErrorCode::KVCS_INCOMPLETE);
            } else if (status == "unavailable") {
                results[index] =
                    tl::make_unexpected(ErrorCode::KVCS_UNAVAILABLE);
            } else if (status == "timeout") {
                results[index] = tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            } else {
                LOG(WARNING)
                    << "KVCS Low Level query returned unexpected status, key="
                    << logical_keys[index] << ", status=" << status
                    << ", mountpoint_index=" << mountpoint_index_;
            }
        }
        if (mode == ObjectStorageQueryMode::kExists && !missing.empty()) {
            std::vector<ObjectKey> manifest_keys;
            std::vector<size_t> manifest_indices;
            for (const size_t index : missing) {
                auto key = LowLevelManifestKey(logical_keys[index]);
                if (!IsKvcsKeyStringSafe(key, max_key_size_)) {
                    results[index] =
                        tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
                    continue;
                }
                manifest_keys.push_back(std::move(key));
                manifest_indices.push_back(index);
            }
            if (!manifest_keys.empty()) {
                client_state_->QueryAsync(
                    std::move(manifest_keys), deadline, batch_options_,
                    SdkOperation::kQuery, SdkStage::kManifest,
                    [keys = std::move(logical_keys),
                     indices = std::move(manifest_indices),
                     results = std::move(results),
                     completed = std::move(completed)](
                        PhysicalQueryResults manifests) mutable {
                        for (size_t i = 0; i < indices.size(); ++i) {
                            const size_t index = indices[i];
                            if (!manifests[i]) {
                                results[index] =
                                    tl::unexpected(manifests[i].error());
                                continue;
                            }
                            const std::string_view status = *manifests[i];
                            if (status == "ok") {
                                results[index] =
                                    KvcsManifest{.logical_key = keys[index],
                                                 .total_shard = 1,
                                                 .total_size = 0,
                                                 .shards = {},
                                                 .layout_known = false};
                            } else {
                                results[index] = tl::unexpected(
                                    status == "not_found"
                                        ? ErrorCode::OBJECT_NOT_FOUND
                                    : status == "incomplete"
                                        ? ErrorCode::KVCS_INCOMPLETE
                                    : status == "unavailable"
                                        ? ErrorCode::KVCS_UNAVAILABLE
                                    : status == "timeout"
                                        ? ErrorCode::RPC_TIMEOUT
                                        : ErrorCode::INTERNAL_ERROR);
                            }
                        }
                        completed(std::move(results));
                    });
                return;
            }
        } else if (mode != ObjectStorageQueryMode::kExists) {
            ResolveChunkManifests(logical_keys, missing, results, deadline);
        }
        if (mode == ObjectStorageQueryMode::kMetadata &&
            !inline_values.empty()) {
            // The query ABI has no inline lengths. Reuse the SDK's batched
            // memory-constructor API to inspect exact lengths in SHM without
            // copying values or allocating max-value-sized scratch buffers.
            struct InlineLengths {
                std::vector<size_t> lengths;
                std::vector<int> statuses;
                std::mutex mutex;
            } state{std::vector<size_t>(inline_values.size()),
                    std::vector<int>(inline_values.size())};
            std::vector<kvcs_ll_get_item_t> items;
            for (size_t index : inline_values) {
                items.push_back(
                    kvcs_ll_get_item_t{.key = logical_keys[index].c_str()});
            }
            auto collect = [](int count, const void* const*,
                              const size_t* lengths, const int* statuses,
                              void* opaque) {
                auto& state = *static_cast<InlineLengths*>(opaque);
                std::lock_guard lock(state.mutex);
                for (size_t i = 0;
                     i < state.lengths.size() && i < static_cast<size_t>(count);
                     ++i) {
                    if (statuses[i] == 0)
                        continue;  // Not part of this SDK chunk.
                    // A later remote-fallback callback must not erase a hit.
                    if (statuses[i] > 0 || state.statuses[i] <= 0) {
                        state.lengths[i] = lengths[i];
                        state.statuses[i] = statuses[i];
                    }
                }
            };
            const auto timeout =
                RemainingTimeoutMs(deadline, operation_timeout_ms_);
            const int call =
                timeout == 0
                    ? -ETIMEDOUT
                    : client_state_->Call(
                          SdkOperation::kGet, SdkStage::kMetadata, items.size(),
                          [&] {
                              return kvcs_ll_batch_get(
                                  client_, items.data(),
                                  static_cast<int>(items.size()), collect,
                                  &state, DeadlineNs(deadline),
                                  &batch_options_);
                          });
            for (size_t i = 0; i < inline_values.size(); ++i) {
                auto& result = results[inline_values[i]];
                if (call < 0 || state.statuses[i] <= 0) {
                    result =
                        tl::unexpected(call < 0 ? MapCallStatus(call)
                                       : state.statuses[i] < 0
                                           ? MapItemStatus(state.statuses[i])
                                           : ErrorCode::OBJECT_NOT_FOUND);
                } else if (state.lengths[i] == 0 ||
                           state.lengths[i] > max_value_size_) {
                    result = tl::unexpected(ErrorCode::FILE_READ_FAIL);
                } else {
                    result =
                        BuildKvcsManifest(logical_keys[inline_values[i]],
                                          state.lengths[i], max_value_size_);
                    if (result) result->single_part_known = true;
                }
            }
        }
        completed(std::move(results));
    }

    void ResolveChunkManifests(std::span<const ObjectKey> logical_keys,
                               const std::vector<size_t>& missing,
                               KvcsDriverQueryResults& results,
                               std::chrono::steady_clock::time_point deadline,
                               bool physical_probe = false) const {
        if (missing.empty()) {
            return;
        }
        std::vector<size_t> manifest_requests;
        std::vector<std::string> keys;
        std::vector<kvcs_ll_get_item_t> items;
        manifest_requests.reserve(missing.size());
        keys.reserve(missing.size());
        for (size_t request_index : missing) {
            auto key = LowLevelManifestKey(logical_keys[request_index]);
            if (!IsKvcsKeyStringSafe(key, max_key_size_)) {
                results[request_index] = tl::make_unexpected(
                    physical_probe ? ErrorCode::INVALID_PARAMS
                                   : ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            manifest_requests.push_back(request_index);
            keys.push_back(std::move(key));
        }
        if (manifest_requests.empty()) {
            return;
        }

        std::vector<std::array<uint8_t, kManifestPayloadSize>> manifests(
            manifest_requests.size());
        std::vector<void*> buffers;
        std::vector<size_t> capacities(manifest_requests.size(),
                                       kManifestPayloadSize);
        items.reserve(manifest_requests.size());
        buffers.reserve(manifest_requests.size());
        for (size_t index = 0; index < manifest_requests.size(); ++index) {
            items.push_back(kvcs_ll_get_item_t{.key = keys[index].c_str()});
            buffers.push_back(manifests[index].data());
        }

        const uint64_t timeout_ms =
            RemainingTimeoutMs(deadline, operation_timeout_ms_);
        if (timeout_ms == 0) {
            for (size_t request_index : manifest_requests) {
                results[request_index] =
                    tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            }
            return;
        }
        // Zero is an explicit SDK miss. A missing output slot is not a miss.
        constexpr int kUnwrittenStatus = std::numeric_limits<int>::min();
        std::vector<int> statuses(manifest_requests.size(),
                                  physical_probe ? kUnwrittenStatus : 0);
        std::vector<size_t> lengths(manifest_requests.size());
        const int count = static_cast<int>(manifest_requests.size());
        if (physical_probe && !client_state_->WaitForProbeBudget(
                                  manifest_requests.size(), deadline)) {
            for (size_t request_index : manifest_requests)
                results[request_index] = tl::unexpected(ErrorCode::RPC_TIMEOUT);
            return;
        }
        const int call_status = client_state_->Call(
            SdkOperation::kGet, SdkStage::kManifest, count, [&] {
                return kvcs_ll_batch_get_into(
                    client_, items.data(), count, buffers.data(),
                    capacities.data(), statuses.data(), lengths.data(),
                    DeadlineNs(deadline), &batch_options_);
            });
        if (call_status < 0) {
            LOG(WARNING) << "KVCS Low Level manifest read failed, status="
                         << call_status << ", mapped_error="
                         << toString(MapCallStatus(call_status))
                         << ", mountpoint_index=" << mountpoint_index_;
            const auto error = MapCallStatus(call_status);
            for (size_t request_index : manifest_requests) {
                results[request_index] = tl::make_unexpected(
                    physical_probe && error == ErrorCode::OBJECT_NOT_FOUND
                        ? ErrorCode::INTERNAL_ERROR
                        : error);
            }
            return;
        }

        if (physical_probe && (call_status != 0 ||
                               std::chrono::steady_clock::now() >= deadline)) {
            for (size_t request_index : manifest_requests)
                results[request_index] =
                    tl::unexpected(std::chrono::steady_clock::now() >= deadline
                                       ? ErrorCode::RPC_TIMEOUT
                                       : ErrorCode::INTERNAL_ERROR);
            return;
        }
        for (size_t index = 0; index < manifest_requests.size(); ++index) {
            const size_t request_index = manifest_requests[index];
            if (physical_probe && statuses[index] == kUnwrittenStatus) {
                results[request_index] =
                    tl::unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            if (statuses[index] == 0) {
                results[request_index] =
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            if (statuses[index] < 0) {
                const ErrorCode error = MapItemStatus(statuses[index]);
                if (error != ErrorCode::OBJECT_NOT_FOUND) {
                    LOG(WARNING)
                        << "KVCS Low Level manifest item failed, key="
                        << keys[index] << ", status=" << statuses[index]
                        << ", mapped_error=" << toString(error)
                        << ", mountpoint_index=" << mountpoint_index_;
                }
                results[request_index] = tl::make_unexpected(error);
                continue;
            }
            if (lengths[index] != kManifestPayloadSize) {
                LOG(WARNING)
                    << "KVCS Low Level manifest payload has unexpected length, "
                       "key="
                    << keys[index] << ", status=" << statuses[index]
                    << ", length=" << lengths[index]
                    << ", expected_length=" << kManifestPayloadSize
                    << ", mountpoint_index=" << mountpoint_index_;
                results[request_index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            auto payload = DecodeManifest(std::span<const uint8_t>(
                manifests[index].data(), kManifestPayloadSize));
            if (!payload) {
                LOG(WARNING)
                    << "KVCS Low Level manifest payload is invalid, key="
                    << keys[index] << ", status=" << statuses[index]
                    << ", length=" << lengths[index]
                    << ", expected_length=" << kManifestPayloadSize
                    << ", mountpoint_index=" << mountpoint_index_;
                results[request_index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }

            // EXISTS does not read parts, so an older writer's chunk size
            // need not fit this client's current payload buffer limit.
            if (payload->total_size == 0 || payload->chunk_size == 0 ||
                (!physical_probe && payload->chunk_size > max_value_size_) ||
                payload->total_shard < 2 ||
                payload->total_shard > kKvcsMaxMaterializedShards ||
                logical_keys[request_index].size() >
                    LowLevelLogicalKeyLimit(max_key_size_,
                                            payload->total_shard) ||
                !IsKvcsKeyStringSafe(
                    LowLevelChunkKey(
                        logical_keys[request_index], payload->total_shard - 1,
                        payload->total_shard, payload->write_generation),
                    max_key_size_)) {
                LOG(WARNING)
                    << "KVCS Low Level manifest metadata is invalid, key="
                    << keys[index] << ", total_size=" << payload->total_size
                    << ", chunk_size=" << payload->chunk_size
                    << ", total_shard=" << payload->total_shard
                    << ", max_value_size=" << max_value_size_
                    << ", mountpoint_index=" << mountpoint_index_;
                results[request_index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            if (physical_probe) {
                const uint64_t count =
                    1 + (payload->total_size - 1) / payload->chunk_size;
                if (count != payload->total_shard) {
                    results[request_index] =
                        tl::unexpected(ErrorCode::INTERNAL_ERROR);
                } else {
                    // Probes only need the validated part count, not a vector
                    // of a million shard descriptors or any payload buffers.
                    results[request_index] = KvcsManifest{
                        .logical_key = logical_keys[request_index],
                        .total_shard = payload->total_shard,
                        .total_size = payload->total_size,
                        .shards = {},
                        .layout_known = false,
                        .write_generation = payload->write_generation};
                }
                continue;
            }
            auto manifest =
                BuildKvcsManifest(logical_keys[request_index],
                                  payload->total_size, payload->chunk_size);
            if (!manifest || manifest->total_shard != payload->total_shard) {
                LOG(WARNING)
                    << "KVCS Low Level manifest layout is invalid, key="
                    << keys[index] << ", total_size=" << payload->total_size
                    << ", chunk_size=" << payload->chunk_size
                    << ", chunk_count=" << payload->total_shard
                    << ", mountpoint_index=" << mountpoint_index_;
                results[request_index] =
                    tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            manifest->write_generation = payload->write_generation;
            results[request_index] = std::move(*manifest);
        }
    }

    uint32_t mountpoint_index_ = 0;
    uint32_t max_key_size_ = kKvcsDefaultMaxKeySize;
    uint64_t max_value_size_ = 0;
    size_t ring_batch_size_ = 0;
    size_t read_batch_size_ = 0;
    size_t write_batch_size_ = 0;
    size_t get_workers_ = 0;
    size_t read_window_ = 8;
    bool serialize_metrics_ = false;
    bool single_part_only_ = false;
    bool legacy_layout_probe_ = true;
    uint64_t operation_timeout_ms_ = kDefaultOperationTimeoutMs;
    uint64_t query_operation_timeout_ms_ = kDefaultQueryOperationTimeoutMs;
    std::shared_ptr<KvcsLowLevelClientState> client_state_;
    std::shared_ptr<KvcsProbeClientContext> probe_context_;
    std::mutex query_mutex_;
    std::condition_variable query_cv_;
    size_t pending_queries_ = 0;
    kvcs_ll_client_t* client_ = nullptr;
    kvcs_ll_batch_opts_t batch_options_{.mountpoint_index = mountpoint_index_};
    mutable std::mutex quarantine_mutex_;
    mutable std::unordered_set<std::string> quarantined_physical_keys_;
    mutable std::unordered_set<std::string> quarantined_logical_keys_;
};

#endif  // MOONCAKE_HAVE_KVCS_SDK

}  // namespace

tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode>
CreateKvcsStandardDriver() {
#ifdef MOONCAKE_HAVE_KVCS_SDK
    auto parsed = ParseStandardConfig();
    if (!parsed) {
        return tl::make_unexpected(parsed.error());
    }
    std::unique_ptr<KvcsDriver> driver =
        std::make_unique<KvcsStandardCapiDriver>(std::move(parsed.value()));
    return driver;
#else
    LOG(ERROR) << "KVCS Standard mode requested, but the KVCS SDK was not "
                  "found at build time";
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index) {
    const std::array<uint32_t, 1> indices{mountpoint_index};
    auto drivers = CreateKvcsLowLevelDrivers(indices);
    if (!drivers) return tl::make_unexpected(drivers.error());
    return std::move(drivers->front());
}

tl::expected<std::vector<std::unique_ptr<KvcsDriver>>, ErrorCode>
CreateKvcsLowLevelDrivers(std::span<const uint32_t> mountpoint_indices,
                          std::span<const int> get_workers_hints) {
#ifdef MOONCAKE_HAVE_KVCS_SDK
    if (mountpoint_indices.empty())
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    auto parsed = ParseLowLevelConfig();
    if (!parsed) {
        return tl::make_unexpected(parsed.error());
    }
    // A route may ask for more ring Get workers than the built-in default;
    // an explicit MOONCAKE_KVCS_GET_WORKERS always wins. All targets share one
    // SDK client, so the strongest hint becomes the client-wide value.
    LowLevelConfig client_config = parsed.value();
    const char* get_workers_env = std::getenv("MOONCAKE_KVCS_GET_WORKERS");
    if (get_workers_env == nullptr || *get_workers_env == '\0') {
        for (const int hint : get_workers_hints) {
            if (hint > client_config.get_workers)
                client_config.get_workers = hint;
        }
        if (client_config.get_workers != parsed->get_workers) {
            LOG(INFO) << "KVCS low-level ring get workers set to "
                      << client_config.get_workers
                      << "; estimated IOV shm per client "
                      << ((static_cast<int64_t>(client_config.get_workers) +
                           static_cast<int64_t>(client_config.set_workers) +
                           static_cast<int64_t>(client_config.simple_workers)) *
                          client_config.max_keys_per_batch *
                          static_cast<int64_t>(client_config.max_value_size)) /
                             (1024 * 1024)
                      << " MiB (batch " << client_config.max_keys_per_batch
                      << " x value "
                      << client_config.max_value_size / (1024 * 1024)
                      << " MiB)";
        }
    }
    auto client_state =
        std::make_shared<KvcsLowLevelClientState>(client_config);
    auto probe_context =
        std::make_shared<KvcsProbeClientContext>(client_config, client_state);
    std::vector<std::unique_ptr<KvcsDriver>> drivers;
    drivers.reserve(mountpoint_indices.size());
    for (size_t i = 0; i < mountpoint_indices.size(); ++i) {
        auto driver_config = parsed.value();
        driver_config.mountpoint_index = mountpoint_indices[i];
        drivers.push_back(std::make_unique<KvcsCapiDriver>(
            std::move(driver_config), client_state, drivers.empty(),
            probe_context));
    }
    return drivers;
#else
    (void)mountpoint_indices;
    (void)get_workers_hints;
    LOG(ERROR) << "KVCS low-level mode requested, but the KVCS SDK was not "
                  "found when Mooncake was built";
    return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
#endif
}

}  // namespace mooncake
