#include "conductor/kvevent/event_manager.h"

#include "conductor/client/types.h"
#include "conductor/kvevent/conductor_service.h"
#include "conductor/kvevent/object_key_parser.h"
#include "conductor/kvevent/rpc_service.h"
#include "http_body_limit.h"
#include "integer_parser.h"

#include <glog/logging.h>
#include <msgpack.hpp>
#include <csignal>
#include <ylt/coro_http/coro_http_server.hpp>

#include <algorithm>
#include <bit>
#include <charconv>
#include <chrono>
#include <cstring>
#include <limits>
#include <optional>
#include <regex>
#include <set>
#include <utility>

#include "conductor/prefixindex/hash_strategy.h"

namespace mooncake::conductor::kvevent {

namespace {

using coro_http::coro_http_request;
using coro_http::coro_http_response;
using coro_http::status_type;

// Every endpoint speaks msgpack only: request bodies, success responses, and
// error envelopes are all msgpack maps. There is no JSON wire path.
constexpr const char* kApplicationMsgpack = "application/msgpack";

using MsgpackPacker = msgpack::packer<msgpack::sbuffer>;

bool MsgpackInt64(const msgpack::object& value, int64_t* out) {
    if (value.type == msgpack::type::POSITIVE_INTEGER) {
        if (value.via.u64 >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            return false;
        }
        *out = static_cast<int64_t>(value.via.u64);
        return true;
    }
    if (value.type == msgpack::type::NEGATIVE_INTEGER) {
        *out = value.via.i64;
        return true;
    }
    return false;
}

// ---------------------------------------------------------------------------
// Response writers
// ---------------------------------------------------------------------------

void HttpMsgpack(coro_http_response& resp, status_type status,
                 const msgpack::sbuffer& body) {
    resp.add_header("Content-Type", kApplicationMsgpack);
    resp.set_status_and_content(status, std::string(body.data(), body.size()));
}

// Writes an error response: msgpack map {"error": message}.
void HttpError(coro_http_response& resp, status_type status,
               const std::string& message) {
    msgpack::sbuffer body;
    MsgpackPacker packer(&body);
    packer.pack_map(1);
    packer.pack("error");
    packer.pack(message);
    HttpMsgpack(resp, status, body);
}

void HttpValidationError(coro_http_response& resp, const char* reason,
                         const std::string& message,
                         const char* field = nullptr,
                         std::optional<size_t> index = std::nullopt) {
    msgpack::sbuffer body;
    MsgpackPacker packer(&body);
    uint32_t size = 2;
    if (field != nullptr) {
        ++size;
    }
    if (index.has_value()) {
        ++size;
    }
    packer.pack_map(size);
    packer.pack("error");
    packer.pack(message);
    packer.pack("reason");
    packer.pack(reason);
    if (field != nullptr) {
        packer.pack("field");
        packer.pack(field);
    }
    if (index.has_value()) {
        packer.pack("index");
        packer.pack(static_cast<uint64_t>(*index));
    }
    HttpMsgpack(resp, status_type::bad_request, body);
}

// Maps a service-layer error code to the HTTP status the endpoint contracts
// have always used for the corresponding failure.
status_type ErrorToHttpStatus(ErrorCode code) {
    switch (code) {
        case ErrorCode::INVALID_PARAMS:
            return status_type::bad_request;
        case ErrorCode::SERVICE_NOT_FOUND:
            return status_type::not_found;
        case ErrorCode::CONDUCTOR_UNAVAILABLE:
            return status_type::service_unavailable;
        default:
            return status_type::internal_server_error;
    }
}

// ---------------------------------------------------------------------------
// Request helpers (msgpack-native)
// ---------------------------------------------------------------------------

std::string_view ObjectStr(const msgpack::object& object) {
    return std::string_view(object.via.str.ptr, object.via.str.size);
}

// Finds a string-keyed member in a msgpack map; nullptr when absent.
const msgpack::object* MapFind(const msgpack::object_map& map,
                               std::string_view key) {
    for (uint32_t i = 0; i < map.size; ++i) {
        const msgpack::object& k = map.ptr[i].key;
        if (k.type == msgpack::type::STR && ObjectStr(k) == key) {
            return &map.ptr[i].val;
        }
    }
    return nullptr;
}

// Parses the request body as a msgpack map. Returns false (and writes the
// error response) on a wrong content type, malformed payload, or non-map root.
// The returned object_map points into the handle's zone; keep handle alive.
bool ParseMsgpackBody(coro_http_request& req, coro_http_response& resp,
                      const char* what, msgpack::object_handle* handle,
                      msgpack::object_map* out) {
    const std::string_view content_type = req.get_header_value("content-type");
    if (content_type.find(kApplicationMsgpack) == std::string_view::npos) {
        HttpValidationError(resp, "unsupported_content_type",
                            "Content-Type must be application/msgpack");
        return false;
    }
    const auto body = req.get_body();
    try {
        *handle = msgpack::unpack(body.data(), body.size());
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to decode " << what
                   << " msgpack err=" << e.what();
        HttpValidationError(resp, "invalid_msgpack", "Invalid msgpack object");
        return false;
    }
    const msgpack::object root = handle->get();
    if (root.type != msgpack::type::MAP) {
        HttpValidationError(resp, "invalid_msgpack",
                            "request body must be a msgpack map");
        return false;
    }
    *out = root.via.map;
    return true;
}

bool RejectUnknownFields(const msgpack::object_map& body,
                         const std::set<std::string>& allowed,
                         coro_http_response& resp) {
    for (uint32_t i = 0; i < body.size; ++i) {
        const msgpack::object& key = body.ptr[i].key;
        if (key.type != msgpack::type::STR) {
            HttpValidationError(resp, "invalid_msgpack",
                                "map keys must be strings");
            return false;
        }
        const std::string name(ObjectStr(key));
        if (!allowed.contains(name)) {
            HttpValidationError(resp, "unknown_field",
                                "unsupported request field: " + name,
                                name.c_str());
            return false;
        }
    }
    return true;
}

bool RequiredString(const msgpack::object_map& body, const char* field,
                    coro_http_response& resp, std::string* out) {
    const msgpack::object* value = MapFind(body, field);
    if (value == nullptr) {
        HttpValidationError(resp, "missing",
                            std::string(field) + " is required", field);
        return false;
    }
    if (value->type != msgpack::type::STR) {
        HttpValidationError(resp, "invalid_type",
                            std::string(field) + " must be a string", field);
        return false;
    }
    *out = std::string(ObjectStr(*value));
    if (out->empty()) {
        HttpValidationError(resp, "invalid_value",
                            std::string(field) + " must not be empty", field);
        return false;
    }
    return true;
}

bool RequiredStringAllowEmpty(const msgpack::object_map& body,
                              const char* field, coro_http_response& resp,
                              std::string* out) {
    const msgpack::object* value = MapFind(body, field);
    if (value == nullptr) {
        HttpValidationError(resp, "missing",
                            std::string(field) + " is required", field);
        return false;
    }
    if (value->type != msgpack::type::STR) {
        HttpValidationError(resp, "invalid_type",
                            std::string(field) + " must be a string", field);
        return false;
    }
    *out = std::string(ObjectStr(*value));
    return true;
}

bool OptionalStringStrict(const msgpack::object_map& body, const char* field,
                          const std::string& fallback, coro_http_response& resp,
                          std::string* out) {
    const msgpack::object* value = MapFind(body, field);
    if (value == nullptr) {
        *out = fallback;
        return true;
    }
    if (value->type != msgpack::type::STR) {
        HttpValidationError(resp, "invalid_type",
                            std::string(field) + " must be a string", field);
        return false;
    }
    *out = std::string(ObjectStr(*value));
    return true;
}

bool RequiredPositiveInt64(const msgpack::object_map& body, const char* field,
                           coro_http_response& resp, int64_t* out) {
    const msgpack::object* value = MapFind(body, field);
    if (value == nullptr) {
        HttpValidationError(resp, "missing",
                            std::string(field) + " is required", field);
        return false;
    }
    if (!MsgpackInt64(*value, out)) {
        HttpValidationError(resp, "invalid_type",
                            std::string(field) + " must be an integer", field);
        return false;
    }
    if (*out <= 0) {
        HttpValidationError(resp, "out_of_range",
                            std::string(field) + " must be greater than zero",
                            field);
        return false;
    }
    return true;
}

bool ParseOptionalCacheGroup(const msgpack::object_map& body,
                             coro_http_response& resp,
                             std::optional<int64_t>* cache_group) {
    const msgpack::object* value = MapFind(body, "cache_group");
    if (value == nullptr || value->type == msgpack::type::NIL) {
        cache_group->reset();
        return true;
    }
    int64_t parsed = 0;
    if (!MsgpackInt64(*value, &parsed)) {
        HttpValidationError(resp, "invalid_type",
                            "cache_group must be an integer or null",
                            "cache_group");
        return false;
    }
    if (parsed != 0) {
        HttpValidationError(resp, "unsupported",
                            "only cache group zero is supported",
                            "cache_group");
        return false;
    }
    *cache_group = parsed;
    return true;
}

bool ParseHashProfileConfig(const msgpack::object_map& body,
                            coro_http_response& resp,
                            common::ResolvedHashProfile* profile) {
    const msgpack::object* value = MapFind(body, "hash_profile");
    if (value == nullptr) {
        HttpValidationError(resp, "missing", "hash_profile is required",
                            "hash_profile");
        return false;
    }
    if (value->type != msgpack::type::MAP) {
        HttpValidationError(resp, "invalid_type", "hash_profile must be a map",
                            "hash_profile");
        return false;
    }
    const msgpack::object_map& profile_map = value->via.map;
    static const std::set<std::string> kAllowedProfileFields = {
        "algorithm", "index_projection", "python_hash_seed", "strategy"};
    if (!RejectUnknownFields(profile_map, kAllowedProfileFields, resp)) {
        return false;
    }

    common::HashProfileConfig source;
    if (!RequiredString(profile_map, "strategy", resp, &source.strategy) ||
        !RequiredString(profile_map, "algorithm", resp, &source.algorithm) ||
        !RequiredString(profile_map, "index_projection", resp,
                        &source.index_projection)) {
        return false;
    }

    const bool sglang =
        source.strategy == "sglang" || source.strategy == "sglang_bigram";
    if ((!sglang || MapFind(profile_map, "python_hash_seed") != nullptr) &&
        !RequiredStringAllowEmpty(profile_map, "python_hash_seed", resp,
                                  &source.python_hash_seed)) {
        return false;
    }

    // Resolve the selected recipe before ParseServiceConfigRequest returns.
    // SubscribeToService (and thus prefix-index/ZMQ state mutation) is only
    // reached after this derived profile has been validated.
    std::string error_field;
    if (std::string error =
            prefixindex::ResolveHashProfile(source, profile, &error_field);
        !error.empty()) {
        HttpValidationError(
            resp, "invalid_value", error,
            error_field.empty() ? nullptr : error_field.c_str());
        return false;
    }
    return true;
}

// Decodes one little-endian int32 from a msgpack bin token_ids element.
int32_t DecodeLeInt32(const char* p) {
    const uint32_t v =
        static_cast<uint32_t>(static_cast<unsigned char>(p[0])) |
        (static_cast<uint32_t>(static_cast<unsigned char>(p[1])) << 8) |
        (static_cast<uint32_t>(static_cast<unsigned char>(p[2])) << 16) |
        (static_cast<uint32_t>(static_cast<unsigned char>(p[3])) << 24);
    return static_cast<int32_t>(v);
}

// Parses a /query request body encoded as msgpack (Content-Type:
// application/msgpack). token_ids may be a msgpack bin of little-endian int32
// (preferred: 4 bytes/token, no per-element parsing) or an array of integers.
// Errors are reported as MessagePack maps.
bool ParseQueryMsgpackRequest(coro_http_request& req, coro_http_response& resp,
                              QueryRequest* request) {
    const auto body = req.get_body();
    msgpack::object_handle handle;
    try {
        // Borrow STR/BIN views directly from `body` instead of copying up to
        // megabytes of token_ids into the msgpack zone; every field needed by
        // `request` is copied out before `body` and `handle` leave scope.
        handle = msgpack::unpack(body.data(), body.size(),
                                 [](msgpack::type::object_type, std::size_t,
                                    void*) { return true; });
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to decode query msgpack err=" << e.what();
        HttpValidationError(resp, "invalid_msgpack", "Invalid msgpack object");
        return false;
    }
    const msgpack::object root = handle.get();
    if (root.type != msgpack::type::MAP) {
        HttpValidationError(resp, "invalid_msgpack",
                            "request body must be a msgpack map");
        return false;
    }

    bool have_model = false;
    bool have_block_size = false;
    bool have_token_ids = false;
    request->cache_salt.reset();
    request->instance_filter.reset();

    const msgpack::object_map& map = root.via.map;
    for (uint32_t i = 0; i < map.size; ++i) {
        const msgpack::object_kv& kv = map.ptr[i];
        if (kv.key.type != msgpack::type::STR) {
            HttpValidationError(resp, "invalid_msgpack",
                                "map keys must be strings");
            return false;
        }
        const std::string_view key(kv.key.via.str.ptr, kv.key.via.str.size);
        const msgpack::object& value = kv.val;

        if (key == "model") {
            if (value.type != msgpack::type::STR) {
                HttpValidationError(resp, "invalid_type",
                                    "model must be a string", "model");
                return false;
            }
            request->context.model_name.assign(value.via.str.ptr,
                                               value.via.str.size);
            if (request->context.model_name.empty()) {
                HttpValidationError(resp, "invalid_value",
                                    "model must not be empty", "model");
                return false;
            }
            have_model = true;
        } else if (key == "block_size") {
            if (value.type == msgpack::type::POSITIVE_INTEGER) {
                if (value.via.u64 == 0 ||
                    value.via.u64 > static_cast<uint64_t>(
                                        std::numeric_limits<int64_t>::max())) {
                    HttpValidationError(resp, "out_of_range",
                                        "block_size must be a positive integer",
                                        "block_size");
                    return false;
                }
                request->context.block_size =
                    static_cast<int64_t>(value.via.u64);
                have_block_size = true;
            } else if (value.type == msgpack::type::NEGATIVE_INTEGER) {
                HttpValidationError(resp, "out_of_range",
                                    "block_size must be a positive integer",
                                    "block_size");
                return false;
            } else {
                HttpValidationError(resp, "invalid_type",
                                    "block_size must be an integer",
                                    "block_size");
                return false;
            }
        } else if (key == "token_ids") {
            request->token_ids.clear();
            if (value.type == msgpack::type::BIN) {
                const msgpack::object_bin& bin = value.via.bin;
                if (bin.size % sizeof(int32_t) != 0) {
                    HttpValidationError(
                        resp, "invalid_value",
                        "token_ids bin size must be a multiple of 4",
                        "token_ids");
                    return false;
                }
                const size_t count = bin.size / sizeof(int32_t);
                request->token_ids.resize(count);
                if constexpr (std::endian::native == std::endian::little) {
                    if (bin.size > 0) {
                        std::memcpy(request->token_ids.data(), bin.ptr,
                                    bin.size);
                    }
                } else {
                    for (size_t t = 0; t < count; ++t) {
                        request->token_ids[t] =
                            DecodeLeInt32(bin.ptr + t * sizeof(int32_t));
                    }
                }
            } else if (value.type == msgpack::type::ARRAY) {
                const msgpack::object_array& array = value.via.array;
                request->token_ids.reserve(array.size);
                for (uint32_t t = 0; t < array.size; ++t) {
                    const msgpack::object& element = array.ptr[t];
                    int64_t token_id = 0;
                    if (element.type == msgpack::type::POSITIVE_INTEGER) {
                        if (element.via.u64 >
                            static_cast<uint64_t>(
                                std::numeric_limits<int32_t>::max())) {
                            HttpValidationError(
                                resp, "out_of_range",
                                "token_ids element is outside the int32 range",
                                "token_ids", t);
                            return false;
                        }
                        token_id = static_cast<int64_t>(element.via.u64);
                    } else if (element.type ==
                               msgpack::type::NEGATIVE_INTEGER) {
                        if (element.via.i64 <
                            std::numeric_limits<int32_t>::min()) {
                            HttpValidationError(
                                resp, "out_of_range",
                                "token_ids element is outside the int32 range",
                                "token_ids", t);
                            return false;
                        }
                        token_id = element.via.i64;
                    } else {
                        HttpValidationError(
                            resp, "invalid_type",
                            "token_ids element must be an integer", "token_ids",
                            t);
                        return false;
                    }
                    request->token_ids.push_back(
                        static_cast<int32_t>(token_id));
                }
            } else {
                HttpValidationError(resp, "invalid_type",
                                    "token_ids must be a bin or an array",
                                    "token_ids");
                return false;
            }
            have_token_ids = true;
        } else if (key == "tenant_id") {
            if (value.type != msgpack::type::STR) {
                HttpValidationError(resp, "invalid_type",
                                    "tenant_id must be a string", "tenant_id");
                return false;
            }
            request->context.tenant_id.assign(value.via.str.ptr,
                                              value.via.str.size);
        } else if (key == "lora_name") {
            if (value.type != msgpack::type::STR) {
                HttpValidationError(resp, "invalid_type",
                                    "lora_name must be a string", "lora_name");
                return false;
            }
            request->context.lora_name.assign(value.via.str.ptr,
                                              value.via.str.size);
        } else if (key == "cache_salt") {
            if (value.type == msgpack::type::NIL) {
                // no salt
            } else if (value.type == msgpack::type::STR) {
                const std::string salt(value.via.str.ptr, value.via.str.size);
                if (!salt.empty()) {
                    request->cache_salt = salt;
                }
            } else {
                HttpValidationError(resp, "invalid_type",
                                    "cache_salt must be a string or null",
                                    "cache_salt");
                return false;
            }
        } else if (key == "instance_id") {
            if (value.type != msgpack::type::STR) {
                HttpValidationError(resp, "invalid_type",
                                    "instance_id must be a string",
                                    "instance_id");
                return false;
            }
            request->instance_filter =
                std::string(value.via.str.ptr, value.via.str.size);
        } else {
            const std::string field(key);
            HttpValidationError(resp, "unknown_field",
                                "unsupported request field: " + field,
                                field.c_str());
            return false;
        }
    }

    if (!have_model) {
        HttpValidationError(resp, "missing", "model is required", "model");
        return false;
    }
    if (!have_block_size) {
        HttpValidationError(resp, "missing", "block_size is required",
                            "block_size");
        return false;
    }
    if (!have_token_ids) {
        HttpValidationError(resp, "missing", "token_ids is required",
                            "token_ids");
        return false;
    }
    if (request->context.tenant_id.empty()) {
        request->context.tenant_id = "default";
    }
    return true;
}

bool ParseServiceConfigRequest(
    const msgpack::object_map& body, coro_http_response& resp,
    common::ServiceConfig* service,
    std::optional<std::string>* engine_http_base_url) {
    static const std::set<std::string> kAllowedFields = {
        "block_size",
        "cache_group",
        "dp_rank",
        "endpoint",
        "engine_http_base_url",
        "hash_profile",
        "instance_id",
        "lora_name",
        "modelname",
        "replay_endpoint",
        "tenant_id",
        "type"};
    std::string publisher_type;
    if (!RejectUnknownFields(body, kAllowedFields, resp) ||
        !RequiredString(body, "endpoint", resp, &service->endpoint) ||
        !RequiredString(body, "type", resp, &publisher_type) ||
        !RequiredString(body, "modelname", resp, &service->model_name) ||
        !RequiredString(body, "instance_id", resp, &service->instance_id) ||
        !RequiredPositiveInt64(body, "block_size", resp,
                               &service->block_size) ||
        !OptionalStringStrict(body, "replay_endpoint", "", resp,
                              &service->replay_endpoint) ||
        !OptionalStringStrict(body, "lora_name", "", resp,
                              &service->lora_name) ||
        !OptionalStringStrict(body, "tenant_id", "default", resp,
                              &service->tenant_id) ||
        !ParseOptionalCacheGroup(body, resp, &service->cache_group) ||
        !ParseHashProfileConfig(body, resp, &service->hash_profile)) {
        return false;
    }
    const auto publisher_kind = common::ParsePublisherKind(publisher_type);
    if (!publisher_kind.has_value()) {
        HttpValidationError(resp, "invalid_value",
                            "type must be vLLM, Mooncake, or SGLang", "type");
        return false;
    }
    service->publisher_kind = *publisher_kind;
    if (service->tenant_id.empty()) {
        service->tenant_id = "default";
    }

    if (engine_http_base_url != nullptr) {
        engine_http_base_url->reset();
        const msgpack::object* url_value =
            MapFind(body, "engine_http_base_url");
        if (url_value != nullptr && url_value->type != msgpack::type::NIL) {
            if (url_value->type != msgpack::type::STR) {
                HttpValidationError(
                    resp, "invalid_type",
                    "engine_http_base_url must be a string or null",
                    "engine_http_base_url");
                return false;
            }
            // Match static config.cpp: ignore engine_http_base_url for
            // Mooncake Store subscriptions.
            if (service->publisher_kind != common::PublisherKind::kMooncake) {
                *engine_http_base_url = std::string(ObjectStr(*url_value));
            }
        }
    }

    const msgpack::object* dp_rank_value = MapFind(body, "dp_rank");
    if (dp_rank_value == nullptr) {
        HttpValidationError(resp, "missing", "dp_rank is required", "dp_rank");
        return false;
    }
    int64_t dp_rank = 0;
    if (!MsgpackInt64(*dp_rank_value, &dp_rank)) {
        HttpValidationError(resp, "invalid_type", "dp_rank must be an integer",
                            "dp_rank");
        return false;
    }
    if (dp_rank < 0 ||
        dp_rank > static_cast<int64_t>(std::numeric_limits<int>::max())) {
        HttpValidationError(resp, "out_of_range",
                            "dp_rank must be a non-negative int", "dp_rank");
        return false;
    }
    service->dp_rank = static_cast<int>(dp_rank);

    if (const std::string error = ValidateServiceConfig(*service);
        !error.empty()) {
        HttpValidationError(resp, "invalid_registration", error);
        return false;
    }
    return true;
}

void PackRankKey(MsgpackPacker& packer, int64_t rank) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), rank);
    if (ec == std::errc{}) {
        const uint32_t len = static_cast<uint32_t>(ptr - buf);
        packer.pack_str(len);
        packer.pack_str_body(buf, len);
        return;
    }
    packer.pack(std::to_string(rank));
}

void PackCacheHitResult(MsgpackPacker& packer,
                        const prefixindex::CacheHitResult& result) {
    packer.pack_map(7);
    packer.pack("longest_matched");
    packer.pack(result.longest_match_tokens);
    packer.pack("dp");
    packer.pack_map(static_cast<uint32_t>(result.dp.size()));
    for (const auto& [rank, tokens] : result.dp) {
        // Rank keys keep their decimal-string form from the previous wire
        // contract.
        PackRankKey(packer, rank);
        packer.pack(tokens);
    }
    packer.pack("rank_matches");
    packer.pack_map(static_cast<uint32_t>(result.rank_matches.size()));
    for (const auto& [rank, match] : result.rank_matches) {
        PackRankKey(packer, rank);
        packer.pack_map(4);
        packer.pack("device");
        packer.pack(match.device);
        packer.pack("cpu_local");
        packer.pack(match.cpu_local);
        packer.pack("cpu_share");
        packer.pack(match.cpu_share);
        packer.pack("disk");
        packer.pack(match.disk);
    }
    packer.pack("device");
    packer.pack(result.device);
    packer.pack("cpu_local");
    packer.pack(result.cpu_local);
    packer.pack("cpu_share");
    packer.pack(result.cpu_share);
    packer.pack("disk");
    packer.pack(result.disk);
}

void PackHashProfile(MsgpackPacker& packer,
                     const common::ResolvedHashProfile& profile) {
    // Keep the resolved profile fields in one place so /services and
    // /global_view cannot drift when a new recipe is added.  root_digest is
    // intentionally emitted here only as a derived diagnostic; it is not
    // accepted by ParseHashProfileConfig as registration input.
    packer.pack_map(5);
    packer.pack("strategy");
    packer.pack(profile.strategy);
    packer.pack("algorithm");
    packer.pack(profile.algorithm);
    packer.pack("python_hash_seed");
    packer.pack(profile.python_hash_seed);
    packer.pack("root_digest");
    packer.pack(profile.root_digest);
    packer.pack("index_projection");
    packer.pack(profile.index_projection);
}

void PackServiceConfig(MsgpackPacker& packer,
                       const common::ServiceConfig& svc) {
    // Field names are the exported struct-field names of
    // common.ServiceConfig (fixed wire contract).
    packer.pack_map(11);
    packer.pack("Endpoint");
    packer.pack(svc.endpoint);
    packer.pack("ReplayEndpoint");
    packer.pack(svc.replay_endpoint);
    packer.pack("Type");
    packer.pack(std::string(common::PublisherKindName(svc.publisher_kind)));
    packer.pack("ModelName");
    packer.pack(svc.model_name);
    packer.pack("LoraName");
    packer.pack(svc.lora_name);
    packer.pack("TenantID");
    packer.pack(svc.tenant_id);
    packer.pack("InstanceID");
    packer.pack(svc.instance_id);
    packer.pack("BlockSize");
    packer.pack(svc.block_size);
    packer.pack("DPRank");
    packer.pack(svc.dp_rank);
    packer.pack("CacheGroup");
    if (svc.cache_group.has_value()) {
        packer.pack(*svc.cache_group);
    } else {
        packer.pack_nil();
    }
    packer.pack("HashProfile");
    PackHashProfile(packer, svc.hash_profile);
}

// vLLM hashes tagged extra keys from 0.31.0rc3; rc1 and rc2 still hash the
// bare salt. Orders the versions ParseVersion accepts as PEP 440 does.
bool HashesTaggedExtraKeys(const EngineVersionInfo& version) {
    constexpr std::array<uint32_t, 3> kRelease{0, 31, 0};
    constexpr uint32_t kFirstRc = 3;
    if (version.release != kRelease) return version.release > kRelease;
    static const std::regex kSuffix(
        R"(v?[0-9]+\.[0-9]+\.[0-9]+(?:(a|b|rc)([0-9]+))?(\.post[0-9]+)?)"
        R"((\.dev[0-9]+)?(?:\+.*)?)");
    std::smatch match;
    if (!std::regex_match(version.effective_version, match, kSuffix)) {
        return false;
    }
    const bool post = match[3].matched;
    const bool dev = match[4].matched;
    if (!match[1].matched) return post || !dev;  // 0.31.0.devN precedes rc1
    if (match[1] != "rc") return false;
    const auto rc = TryParseInteger<uint32_t>(match[2].str());
    // A post release follows its rc; a dev release precedes it.
    return !rc || *rc > kFirstRc || (*rc == kFirstRc && (post || !dev));
}

// A fallback version is not evidence of the engine's format, so the
// context's format applies instead.
std::optional<prefixindex::VllmExtraKeyFormat> ExtraKeyFormatFor(
    const common::ServiceConfig& svc, const EngineVersionInfo* version) {
    if (svc.publisher_kind != common::PublisherKind::kVllm || !version ||
        version->source != EngineVersionSource::kDetected) {
        return std::nullopt;
    }
    return HashesTaggedExtraKeys(*version)
               ? prefixindex::VllmExtraKeyFormat::kTagged
               : prefixindex::VllmExtraKeyFormat::kUntagged;
}

}  // namespace

std::string MakeServiceKey(const std::string& instance_id,
                           const std::string& tenant_id, int dp_rank) {
    return instance_id + "|" + tenant_id + "|" + std::to_string(dp_rank);
}

EventManager::EventManager(std::vector<common::ServiceConfig> services,
                           int http_server_port, int rpc_server_port,
                           size_t max_blocks_per_context,
                           ConductorRuntimeOptions runtime_options)
    : indexer_(max_blocks_per_context),
      services_(std::move(services)),
      http_server_port_(http_server_port),
      rpc_server_port_(rpc_server_port),
      runtime_options_(runtime_options),
      service_(std::make_unique<ConductorService>(*this)) {}

EventManager::~EventManager() { Stop(); }

bool EventManager::IsStopped() {
    return stopped_.load(std::memory_order_acquire);
}

std::optional<EngineVersionInfo> EventManager::GetEngineVersion(
    const std::string& instance_id, const std::string& tenant_id, int dp_rank) {
    const auto key = MakeServiceKey(
        instance_id, tenant_id.empty() ? "default" : tenant_id, dp_rank);
    std::shared_lock lock(mu_);
    const auto service = active_configs_.find(key);
    if (stopped_.load(std::memory_order_acquire) ||
        service == active_configs_.end() || unregistering_.contains(key) ||
        cleanup_quarantined_.contains(key)) {
        return std::nullopt;
    }
    if (const auto version = engine_versions_.find(key);
        version != engine_versions_.end()) {
        return version->second;
    }
    return DefaultEngineVersion(service->second.publisher_kind);
}

void EventManager::Start(const EngineVersionSnapshot& versions) {
    EngineProbeSnapshot probes;
    for (const auto& [key, info] : versions) {
        probes.try_emplace(key, EngineProbeInfo{.version = info});
    }
    StartWithProbes(probes);
}

void EventManager::StartWithProbes(const EngineProbeSnapshot& probes) {
    LOG(INFO) << "Starting KV Event Manager...";

    std::vector<common::ServiceConfig> services_snapshot;
    {
        std::shared_lock lock(mu_);
        services_snapshot = services_;
    }

    // Serialize subscription state changes with concurrent HTTP handlers.
    // Release the lock between services so HTTP work can make progress.
    size_t failure_count = 0;
    for (const auto& svc : services_snapshot) {
        const auto probe =
            probes.empty()
                ? probes.end()
                : probes.find({MakeServiceKey(svc.instance_id, svc.tenant_id,
                                              svc.dp_rank),
                               svc.endpoint, svc.publisher_kind});
        std::pair<bool, std::string> result;
        {
            std::unique_lock lock(mu_);
            result = SubscribeToService(
                svc, probe == probes.end() ? nullptr : &probe->second);
        }
        if (!result.second.empty()) {
            LOG(ERROR) << "Failed to initiate subscription service_type="
                       << common::PublisherKindName(svc.publisher_kind)
                       << " instance_id=" << svc.instance_id
                       << " endpoint=" << svc.endpoint
                       << " error=" << result.second;
            ++failure_count;
        }
    }

    LOG(INFO) << "Static KV Event Manager started. Subscriptions success="
              << (services_snapshot.size() - failure_count)
              << " failed=" << failure_count;
}

void EventManager::Stop() {
    {
        std::unique_lock lock(mu_);
        if (stopped_.load(std::memory_order_acquire)) {
            stop_cv_.wait(lock, [this] { return stop_complete_; });
            return;
        }
        stopped_.store(true, std::memory_order_release);
        active_epochs_.clear();
        for (const auto& [unused_key, handler] : handlers_) {
            (void)unused_key;
            handler->MarkUnavailable();
        }
        {
            std::lock_guard probe_lock(probe_mu_);
            probe_stopping_ = true;
            pending_probes_.clear();
        }
        probe_thread_.request_stop();
        probe_cv_.notify_all();
    }

    LOG(INFO) << "Stopping Conductor KV Event Manager.....";

    // yalantinglibs closes the acceptor and current connections, stops the
    // thread pool, and joins the server thread before stop() returns.
    if (http_server_) {
        LOG(INFO) << "Shutting down HTTP server";
        http_server_->stop();
    }
    if (rpc_server_) {
        LOG(INFO) << "Shutting down RPC server";
        rpc_server_->stop();
        rpc_server_.reset();
    }

    // Join the cold-start probe retry worker outside mu_ so an in-flight
    // callback acquiring mu_ cannot deadlock. stop_token + condition_variable
    // ensures 0 ms wakeup when sleeping between retries.
    if (probe_thread_.joinable()) {
        probe_thread_.join();
    }

    // Stop all ZMQ clients. Collect them under the lock but Stop()
    // outside it — same deadlock rule as UnsubscribeFromService.
    std::vector<std::pair<std::string, std::shared_ptr<zmq::ZMQClient>>>
        clients;
    std::vector<std::shared_ptr<KVEventHandler>> handlers;
    {
        std::unique_lock lock(mu_);
        clients.assign(subscribers_.begin(), subscribers_.end());
        handlers.reserve(handlers_.size());
        for (const auto& [unused_key, handler] : handlers_) {
            (void)unused_key;
            handlers.push_back(handler);
        }
    }
    for (auto& [key, client] : clients) {
        client->Stop();
        LOG(INFO) << "Stopped all subscription service_key=" << key;
    }
    for (const auto& handler : handlers) {
        handler->WaitForIdle();
    }

    {
        std::unique_lock lock(mu_);
        stop_complete_ = true;
    }
    stop_cv_.notify_all();
}

void EventManager::ScheduleProbeRetryLocked(const std::string& svc_key,
                                            uint64_t epoch,
                                            const common::ServiceConfig& svc,
                                            std::string base_url) {
    std::lock_guard lock(probe_mu_);
    if (probe_stopping_ || probe_retry_delays_.empty()) {
        return;
    }
    pending_probes_.push_back(ProbeRetryTask{
        .svc_key = svc_key,
        .epoch = epoch,
        .service = svc,
        .base_url = std::move(base_url),
        .next_attempt =
            std::chrono::steady_clock::now() + probe_retry_delays_.front(),
        .attempt_index = 0,
    });
    if (!probe_thread_.joinable()) {
        probe_thread_ = std::jthread(
            [this](std::stop_token stoken) { ProbeRetryLoop(stoken); });
    }
    probe_cv_.notify_all();
}

void EventManager::CancelProbeRetriesLocked(const std::string& svc_key) {
    {
        std::lock_guard lock(probe_mu_);
        std::erase_if(pending_probes_, [&](const ProbeRetryTask& task) {
            return task.svc_key == svc_key;
        });
    }
    probe_cv_.notify_all();
}

void EventManager::ProbeRetryLoop(std::stop_token stoken) {
    while (!stoken.stop_requested()) {
        ProbeRetryTask task;
        std::chrono::milliseconds timeout = std::chrono::seconds(1);
        {
            std::unique_lock lock(probe_mu_);
            while (!stoken.stop_requested() && !probe_stopping_) {
                if (pending_probes_.empty()) {
                    probe_cv_.wait(lock, stoken, [this] {
                        return probe_stopping_ || !pending_probes_.empty();
                    });
                    continue;
                }
                auto earliest = std::min_element(
                    pending_probes_.begin(), pending_probes_.end(),
                    [](const ProbeRetryTask& a, const ProbeRetryTask& b) {
                        return a.next_attempt < b.next_attempt;
                    });
                const auto due = earliest->next_attempt;
                if (std::chrono::steady_clock::now() < due) {
                    probe_cv_.wait_until(lock, stoken, due, [this, due] {
                        if (probe_stopping_ || pending_probes_.empty()) {
                            return true;
                        }
                        auto it = std::min_element(
                            pending_probes_.begin(), pending_probes_.end(),
                            [](const ProbeRetryTask& a,
                               const ProbeRetryTask& b) {
                                return a.next_attempt < b.next_attempt;
                            });
                        return it->next_attempt < due;
                    });
                    continue;
                }
                task = std::move(*earliest);
                pending_probes_.erase(earliest);
                timeout = probe_retry_timeout_;
                break;
            }
            if (stoken.stop_requested() || probe_stopping_) {
                break;
            }
        }

        // Skip network I/O if this registration epoch is no longer active.
        {
            std::shared_lock lock(mu_);
            const auto epoch_it = active_epochs_.find(task.svc_key);
            if (stopped_.load(std::memory_order_acquire) ||
                epoch_it == active_epochs_.end() ||
                epoch_it->second != task.epoch) {
                continue;
            }
        }

        // Perform the HTTP probe outside all EventManager / PrefixCacheTable
        // locks.
        const EngineProbeInfo result =
            ProbeSingleEngine(task.service, task.base_url, timeout);
        if (stoken.stop_requested()) {
            break;
        }

        if (result.version.source == EngineVersionSource::kDetected) {
            ApplyAsyncProbeSuccess(task, result);
            continue;
        }

        bool rescheduled = false;
        bool stopping = false;
        {
            std::lock_guard lock(probe_mu_);
            stopping = probe_stopping_ || stoken.stop_requested();
            const size_t next_index = task.attempt_index + 1;
            if (!stopping && next_index < probe_retry_delays_.size()) {
                task.attempt_index = next_index;
                task.next_attempt = std::chrono::steady_clock::now() +
                                    probe_retry_delays_[next_index];
                pending_probes_.push_back(std::move(task));
                rescheduled = true;
            }
        }
        if (!rescheduled && !stopping) {
            ApplyAsyncProbeExhausted(task);
        }
    }
}

void EventManager::ApplyAsyncProbeSuccess(const ProbeRetryTask& task,
                                          const EngineProbeInfo& result) {
    // Lock hierarchy: Level 1 (mu_) -> Level 2/3 (PrefixCacheTable) / Level 5
    // (lifecycle_mu_). Exclusive mu_ is required to mutate engine_versions_
    // and serialize cleanly against concurrent Unsubscribe/Subscribe.
    std::unique_lock lock(mu_);
    const auto epoch_it = active_epochs_.find(task.svc_key);
    if (stopped_.load(std::memory_order_acquire) ||
        epoch_it == active_epochs_.end() || epoch_it->second != task.epoch) {
        return;
    }

    engine_versions_[task.svc_key] = result.version;
    const auto context = ContextFromService(task.service);

    if (task.service.publisher_kind == common::PublisherKind::kSglang) {
        const std::optional<prefixindex::SourceLayout> source_layout =
            result.sglang_metadata ? result.sglang_metadata->l3_layout
                                   : std::nullopt;
        const std::optional<std::string> fail_reason =
            result.sglang_metadata ? result.sglang_metadata->fail_closed_reason
                                   : std::nullopt;
        const auto parse_sglang_object =
            [](const std::string& object_id, std::string* ns_prefix,
               std::string* comp_suffix,
               prefixindex::ProjectedPrefix* prefix) -> bool {
            ParsedSglangObjectKey parsed;
            if (!ParseSglangObjectKey(object_id, &parsed).empty()) {
                return false;
            }
            *ns_prefix = std::move(parsed.namespace_prefix);
            *comp_suffix = std::move(parsed.component_suffix);
            *prefix = parsed.prefix;
            return true;
        };
        const std::string err = indexer_.ApplySglangProbeResult(
            context, ProfileFromService(task.service), source_layout,
            fail_reason, /*probe_exhausted_fallback=*/false,
            parse_sglang_object);
        if (!err.empty()) {
            LOG(WARNING) << "Failed to apply async SGLang probe result "
                            "service_key="
                         << task.svc_key << " error=" << err;
        } else {
            LOG(INFO) << "Applied async SGLang /server_info probe result "
                         "service_key="
                      << task.svc_key
                      << " version=" << result.version.effective_version;
        }
        return;
    }

    if (task.service.publisher_kind == common::PublisherKind::kVllm) {
        const auto extra_key_format =
            ExtraKeyFormatFor(task.service, &result.version);
        std::optional<std::string> mamba_mode;
        bool any_non_align = false;
        if (result.vllm_metrics.has_value()) {
            mamba_mode = result.vllm_metrics->mamba_cache_mode;
            any_non_align = result.vllm_metrics->any_non_align_mamba;
        }
        const std::string err = indexer_.ApplyVllmProbeResult(
            context, extra_key_format, std::move(mamba_mode), any_non_align);
        if (!err.empty()) {
            LOG(ERROR) << "Async vLLM probe detected conflict; fail-closing "
                          "context and stopping conflicting handler "
                          "service_key="
                       << task.svc_key << " error=" << err;
            if (auto handler_it = handlers_.find(task.svc_key);
                handler_it != handlers_.end()) {
                handler_it->second->MarkUnavailable();
            }
        } else {
            LOG(INFO) << "Applied async vLLM probe result service_key="
                      << task.svc_key
                      << " version=" << result.version.effective_version;
        }
    }
}

void EventManager::ApplyAsyncProbeExhausted(const ProbeRetryTask& task) {
    std::unique_lock lock(mu_);
    const auto epoch_it = active_epochs_.find(task.svc_key);
    if (stopped_.load(std::memory_order_acquire) ||
        epoch_it == active_epochs_.end() || epoch_it->second != task.epoch) {
        return;
    }
    if (task.service.publisher_kind == common::PublisherKind::kSglang) {
        LOG(WARNING) << "SGLang /server_info probe retries exhausted "
                        "service_key="
                     << task.svc_key << " url=" << task.base_url
                     << " require_sglang_server_info="
                     << runtime_options_.require_sglang_server_info;
        const std::optional<std::string> fail_reason =
            runtime_options_.require_sglang_server_info
                ? std::optional<std::string>(
                      "SGLang /server_info probe retries exhausted "
                      "(require_sglang_server_info=true)")
                : std::nullopt;
        indexer_.ApplySglangProbeResult(
            ContextFromService(task.service), ProfileFromService(task.service),
            std::nullopt, fail_reason,
            /*probe_exhausted_fallback=*/
            !runtime_options_.require_sglang_server_info);
    } else if (task.service.publisher_kind == common::PublisherKind::kVllm) {
        LOG(WARNING) << "vLLM /version + /metrics probe retries exhausted "
                        "service_key="
                     << task.svc_key << " url=" << task.base_url;
    }
}

std::pair<bool, std::string> EventManager::SubscribeToService(
    const common::ServiceConfig& svc, const EngineProbeInfo* probe) {
    // The caller holds mu_ exclusively; check stopped_ atomically to match
    // Stop()'s release store.
    if (stopped_.load(std::memory_order_acquire)) {
        return {false, "manager stopped"};
    }

    if (const std::string error = ValidateServiceConfig(svc); !error.empty()) {
        return {false, "invalid service registration: " + error};
    }

    const std::string svc_key =
        MakeServiceKey(svc.instance_id, svc.tenant_id, svc.dp_rank);
    if (unregistering_.contains(svc_key)) {
        return {false, "service is being unregistered: " + svc_key};
    }
    if (cleanup_quarantined_.contains(svc_key)) {
        return {false, "service cleanup is quarantined: " + svc_key};
    }
    if (auto existing = active_configs_.find(svc_key);
        existing != active_configs_.end()) {
        if (existing->second == svc) {
            if (probe && svc.publisher_kind != common::PublisherKind::kMooncake)
                engine_versions_.try_emplace(svc_key, probe->version);
            return {false, ""};
        }
        return {false, "conflicting registration for service key: " + svc_key};
    }
    if (subscribers_.contains(svc_key)) {
        return {false,
                "inconsistent subscriber state for service key: " + svc_key};
    }
    if (auto endpoint = active_endpoints_.find(svc.endpoint);
        endpoint != active_endpoints_.end()) {
        return {false, "conflicting active registration for endpoint: " +
                           svc.endpoint};
    }

    // Use ReplayEndpoint directly, fallback to empty if not provided
    const std::string replay_endpoint = svc.replay_endpoint;

    auto handler = std::make_shared<KVEventHandler>(this, svc);

    // Configure ZMQ Client
    zmq::ZMQClientConfig zmq_config;
    zmq_config.cache_pool_key = svc_key;
    zmq_config.endpoint = svc.endpoint;
    zmq_config.replay_endpoint = replay_endpoint;
    zmq_config.publisher_kind = svc.publisher_kind;
    zmq_config.poll_timeout = std::chrono::milliseconds(100);
    zmq_config.replay_timeout = std::chrono::seconds(5);
    zmq_config.reconnect_delay = std::chrono::seconds(1);

    if (auto err = zmq::ValidateConfig(zmq_config); !err.empty()) {
        return {false, "invalid ZMQ config: " + err};
    }

    // A context can outlive its last engine when a shared publisher in another
    // context still held blocks; discard it now that it is empty.
    const auto context = ContextFromService(svc);
    const bool context_active = std::any_of(
        active_configs_.begin(), active_configs_.end(), [&](const auto& entry) {
            return ContextFromService(entry.second) == context;
        });
    if (!context_active) {
        indexer_.DiscardUnusedContext(context);
    }

    const EngineVersionInfo* version = probe ? &probe->version : nullptr;
    bool has_retry_delays = false;
    {
        std::lock_guard probe_lock(probe_mu_);
        has_retry_delays = !probe_retry_delays_.empty();
    }
    const bool should_retry_probe =
        has_retry_delays && probe != nullptr &&
        svc.publisher_kind != common::PublisherKind::kMooncake &&
        probe->version.source == EngineVersionSource::kProbeFailed &&
        probe->normalized_base_url.has_value() &&
        !probe->normalized_base_url->empty();

    auto make_sglang_fail_closed_source =
        [&](const std::string& reason,
            const std::optional<std::string>& supernode_domain) {
            const bool is_sglang_profile =
                svc.hash_profile.strategy == "sglang" ||
                svc.hash_profile.strategy == "sglang_bigram";
            auto fail_layout = std::make_shared<prefixindex::CacheLayout>();
            fail_layout->id = svc.model_name;
            fail_layout->hash_unit_tokens = svc.block_size;
            fail_layout->alignment_tokens = svc.block_size;
            fail_layout->require_dense_group = false;
            fail_layout->hash_domains = {
                is_sglang_profile ? prefixindex::HashDomain::kSglangStorage
                                  : prefixindex::HashDomain::kRaw};
            fail_layout->unavailable_reason = reason;

            auto fail_source = std::make_shared<prefixindex::SourceLayout>();
            fail_source->layout = fail_layout;
            fail_source->source = prefixindex::LayoutSource::kSglang;
            fail_source->storage_domain =
                supernode_domain.value_or("context-default");
            fail_source->readable_domains = {fail_source->storage_domain};
            fail_source->hash_domain = fail_layout->hash_domains.front();
            fail_source->dynamic_groups_allowed = false;
            return fail_source;
        };

    bool inserted_registration = false;
    bool created_context = false;
    if (svc.publisher_kind == common::PublisherKind::kVllm ||
        svc.publisher_kind == common::PublisherKind::kSglang) {
        auto registration = RegistrationFromService(svc);
        registration.extra_key_format = ExtraKeyFormatFor(svc, version);
        if (svc.publisher_kind == common::PublisherKind::kVllm) {
            if (probe && probe->vllm_metrics.has_value()) {
                registration.observed_mamba_cache_mode =
                    probe->vllm_metrics->mamba_cache_mode;
                registration.any_non_align_mamba =
                    probe->vllm_metrics->any_non_align_mamba;
            }
        } else {
            if (probe &&
                probe->version.source == EngineVersionSource::kDetected &&
                probe->sglang_metadata.has_value()) {
                const auto& meta = *probe->sglang_metadata;
                if (meta.fail_closed_reason.has_value()) {
                    LOG(WARNING)
                        << "Special-KV matching is unavailable model="
                        << svc.model_name
                        << " reason=" << *meta.fail_closed_reason;
                    auto fail_source = make_sglang_fail_closed_source(
                        *meta.fail_closed_reason, meta.supernode_domain);
                    registration.layout = fail_source->layout;
                    registration.source_layout = fail_source;
                    registration.readable_domains =
                        fail_source->readable_domains;
                } else if (meta.l3_layout.has_value()) {
                    auto l3 = std::make_shared<prefixindex::SourceLayout>(
                        *meta.l3_layout);
                    registration.layout = l3->layout;
                    registration.source_layout = l3;
                    registration.readable_domains = l3->readable_domains;
                } else if (meta.supernode_domain.has_value()) {
                    registration.readable_domains = {*meta.supernode_domain};
                }
            } else if (should_retry_probe) {
                registration.sglang_probe_pending = true;
            } else if (runtime_options_.require_sglang_server_info) {
                const std::string reason =
                    "SGLang /server_info verification is required "
                    "(require_sglang_server_info=true)";
                LOG(WARNING) << "Special-KV matching is unavailable model="
                             << svc.model_name << " reason=" << reason;
                auto fail_source =
                    make_sglang_fail_closed_source(reason, std::nullopt);
                registration.layout = fail_source->layout;
                registration.source_layout = fail_source;
                registration.readable_domains = fail_source->readable_domains;
            }
        }
        const auto registration_result = indexer_.Register(registration);
        if (!registration_result.error.empty()) {
            return {false, "failed to register prefix context: " +
                               registration_result.error};
        }
        inserted_registration = registration_result.inserted;
        created_context = registration_result.created_context;
    } else {
        const std::string binding_error = indexer_.ValidateProfileBinding(
            ContextFromService(svc), ProfileFromService(svc), nullptr);
        if (!binding_error.empty() &&
            binding_error != "ContextKey is not registered") {
            return {false,
                    "failed to bind shared-cache profile: " + binding_error};
        }
    }

    auto client = std::make_shared<zmq::ZMQClient>(zmq_config, handler);
    if (auto err = client->Start(); !err.empty()) {
        std::string rollback_error;
        if (inserted_registration) {
            rollback_error = indexer_.Unregister(ContextFromService(svc),
                                                 svc.instance_id, svc.dp_rank);
            if (!rollback_error.empty()) {
                LOG(ERROR) << "Registration rollback failed service_key="
                           << svc_key << " error=" << rollback_error;
            }
        }
        // A stale context would reject a retry with another profile.
        if (created_context && rollback_error.empty()) {
            indexer_.DiscardUnusedContext(ContextFromService(svc));
        }
        return {false, "failed to start ZMQ client: " + err};
    }

    subscribers_[svc_key] = client;
    handlers_[svc_key] = handler;
    active_configs_[svc_key] = svc;
    if (probe && svc.publisher_kind != common::PublisherKind::kMooncake) {
        engine_versions_.try_emplace(svc_key, probe->version);
    }
    active_endpoints_[svc.endpoint] = svc_key;
    const uint64_t epoch = ++next_registration_epoch_;
    active_epochs_[svc_key] = epoch;
    if (should_retry_probe) {
        ScheduleProbeRetryLocked(svc_key, epoch, svc,
                                 *probe->normalized_base_url);
    }

    LOG(INFO) << "Successfully subscribed to service publisher_kind="
              << common::PublisherKindName(svc.publisher_kind)
              << " service_key=" << svc_key
              << " instance_id=" << svc.instance_id
              << " tenant_id=" << svc.tenant_id << " endpoint=" << svc.endpoint
              << " replay_endpoint=" << replay_endpoint;

    return {true, ""};
}

std::pair<bool, std::string> EventManager::UnsubscribeFromService(
    const std::string& instance_id, const std::string& tenant_id, int dp_rank) {
    const std::string svc_key = MakeServiceKey(instance_id, tenant_id, dp_rank);

    std::shared_ptr<zmq::ZMQClient> client;
    std::shared_ptr<KVEventHandler> handler;
    common::ServiceConfig service;
    {
        std::unique_lock lock(mu_);
        if (unregistering_.contains(svc_key)) {
            return {false, "service is already being unregistered: " + svc_key};
        }
        auto client_it = subscribers_.find(svc_key);
        auto handler_it = handlers_.find(svc_key);
        auto config_it = active_configs_.find(svc_key);
        if (client_it == subscribers_.end() || handler_it == handlers_.end() ||
            config_it == active_configs_.end()) {
            return {false, "service not found: " + svc_key};
        }
        client = client_it->second;
        handler = handler_it->second;
        service = config_it->second;
        // Keep the maps populated while Stop joins the event loop. This
        // reserves the key and prevents a replacement registration from being
        // removed by this in-flight unregister operation.
        unregistering_.insert(svc_key);
        active_epochs_.erase(svc_key);
        CancelProbeRetriesLocked(svc_key);
        handler->MarkUnavailable();
    }

    // Stop the ZMQ client OUTSIDE mu_ to avoid deadlock:
    // HandleBatch acquires mu_ (read). If the ZMQ event-loop thread is
    // currently inside HandleBatch (or about to enter it), holding mu_
    // while waiting for that thread to exit via client->Stop() -> join
    // would deadlock.
    client->Stop();
    handler->WaitForIdle();

    std::string index_error = handler->InvalidateEndpoint();
    if (service.publisher_kind == common::PublisherKind::kVllm ||
        service.publisher_kind == common::PublisherKind::kSglang) {
        const std::string unregister_error = indexer_.Unregister(
            ContextFromService(service), service.instance_id, service.dp_rank);
        if (index_error.empty()) {
            index_error = unregister_error;
        }
    }
    if (!index_error.empty()) {
        std::unique_lock lock(mu_);
        unregistering_.erase(svc_key);
        cleanup_quarantined_.insert(svc_key);
        LOG(ERROR) << "Endpoint cleanup quarantined service_key=" << svc_key
                   << " endpoint=" << service.endpoint
                   << " error=" << index_error;
        return {true, index_error};
    }

    {
        std::unique_lock lock(mu_);
        subscribers_.erase(svc_key);
        handlers_.erase(svc_key);
        active_configs_.erase(svc_key);
        engine_versions_.erase(svc_key);
        if (auto endpoint = active_endpoints_.find(service.endpoint);
            endpoint != active_endpoints_.end() &&
            endpoint->second == svc_key) {
            active_endpoints_.erase(endpoint);
        }
        if (auto service_it =
                std::find(services_.begin(), services_.end(), service);
            service_it != services_.end()) {
            services_.erase(service_it);
        }
        unregistering_.erase(svc_key);
        cleanup_quarantined_.erase(svc_key);
        const auto context = ContextFromService(service);
        const bool shared =
            std::any_of(active_configs_.begin(), active_configs_.end(),
                        [&](const auto& entry) {
                            return ContextFromService(entry.second) == context;
                        });
        if (!shared) indexer_.DiscardUnusedContext(context);
    }

    LOG(INFO) << "Successfully unsubscribed from service service_key="
              << svc_key << " instance_id=" << instance_id
              << " tenant_id=" << tenant_id;
    return {true, ""};
}

void EventManager::RegisterHttpHandlers() {
    using coro_http::GET;
    using coro_http::POST;
    auto* server = http_server_.get();

    // ---- /query ---------------------------------------------------------
    // msgpack-only protocol (JSON support was dropped during development:
    // JsonCpp DOM parsing dominates cost at long context). token_ids may be
    // a bin of little-endian int32 or an integer array. Responses and error
    // bodies are also MessagePack maps.
    server->set_http_handler<POST>(
        "/query", [this](coro_http_request& req, coro_http_response& resp) {
            VLOG(1) << "receive req method=POST path=/query";

            const std::string_view content_type =
                req.get_header_value("content-type");
            if (content_type.find("application/msgpack") ==
                std::string_view::npos) {
                HttpValidationError(resp, "unsupported_content_type",
                                    "Content-Type must be application/msgpack");
                return;
            }

            QueryRequest query;
            if (!ParseQueryMsgpackRequest(req, resp, &query)) {
                return;
            }

            auto result = GetService().Query(query);
            if (!result) {
                HttpError(resp, ErrorToHttpStatus(result.error()),
                          std::string(ErrorCodeName(result.error())));
                return;
            }
            msgpack::sbuffer body;
            MsgpackPacker packer(&body);
            packer.pack_map(1);
            packer.pack("instances");
            packer.pack_map(static_cast<uint32_t>(result->instances.size()));
            for (const auto& [instance_id, hit] : result->instances) {
                packer.pack(instance_id);
                PackCacheHitResult(packer, hit);
            }
            HttpMsgpack(resp, status_type::ok, body);
        });
    server->set_http_handler<GET>("/query", [](coro_http_request&,
                                               coro_http_response& resp) {
        HttpError(resp, status_type::method_not_allowed, "Method not allowed");
    });

    // ---- /register ------------------------------------------------------
    server->set_http_handler<POST>(
        "/register", [this](coro_http_request& req, coro_http_response& resp) {
            msgpack::object_handle handle;
            msgpack::object_map body{};
            if (!ParseMsgpackBody(req, resp, "register", &handle, &body)) {
                return;
            }

            common::ServiceConfig svc;
            std::optional<std::string> engine_http_base_url;
            if (!ParseServiceConfigRequest(body, resp, &svc,
                                           &engine_http_base_url)) {
                return;
            }

            // ConductorService::RegisterWithMetadata probes outside mu_ and
            // takes mu_ exclusively inside; the handler must not add a lock
            // around the call.
            auto result = GetService().RegisterWithMetadata(
                svc, std::move(engine_http_base_url));
            if (!result) {
                LOG(ERROR) << "Dynamic register failed instance_id="
                           << svc.instance_id
                           << " err=" << ErrorCodeName(result.error());
                if (result.error() == ErrorCode::INVALID_PARAMS) {
                    HttpValidationError(
                        resp, "invalid_registration",
                        std::string(ErrorCodeName(result.error())));
                } else {
                    HttpError(resp, ErrorToHttpStatus(result.error()),
                              std::string(ErrorCodeName(result.error())));
                }
                return;
            }

            msgpack::sbuffer response_body;
            MsgpackPacker packer(&response_body);
            packer.pack_map(2);
            packer.pack("status");
            packer.pack("registered successfully");
            packer.pack("instance_id");
            packer.pack(svc.instance_id);
            HttpMsgpack(resp, status_type::ok, response_body);
        });
    server->set_http_handler<GET>("/register", [](coro_http_request&,
                                                  coro_http_response& resp) {
        HttpError(resp, status_type::method_not_allowed, "Method not allowed");
    });

    // ---- /unregister ----------------------------------------------------
    server->set_http_handler<POST>(
        "/unregister",
        [this](coro_http_request& req, coro_http_response& resp) {
            msgpack::object_handle handle;
            msgpack::object_map body{};
            if (!ParseMsgpackBody(req, resp, "unregister", &handle, &body)) {
                return;
            }

            static const std::set<std::string> kAllowedFields = {
                "dp_rank", "instance_id", "tenant_id"};
            if (!RejectUnknownFields(body, kAllowedFields, resp)) {
                return;
            }
            std::string target_tenant;
            std::string instance_id;
            if (!RequiredString(body, "instance_id", resp, &instance_id) ||
                !OptionalStringStrict(body, "tenant_id", "default", resp,
                                      &target_tenant)) {
                return;
            }
            if (target_tenant.empty()) {
                target_tenant = "default";
            }
            const msgpack::object* dp_rank_value = MapFind(body, "dp_rank");
            if (dp_rank_value == nullptr) {
                HttpValidationError(resp, "missing", "dp_rank is required",
                                    "dp_rank");
                return;
            }
            int64_t parsed_rank = 0;
            if (!MsgpackInt64(*dp_rank_value, &parsed_rank) ||
                parsed_rank < 0 ||
                parsed_rank >
                    static_cast<int64_t>(std::numeric_limits<int>::max())) {
                HttpValidationError(resp, "invalid_value",
                                    "dp_rank must be a non-negative int",
                                    "dp_rank");
                return;
            }
            const int dp_rank = static_cast<int>(parsed_rank);
            const std::string target_key =
                MakeServiceKey(instance_id, target_tenant, dp_rank);

            // ConductorService::Unregister runs UnsubscribeFromService, which
            // must be called without mu_ held (see the deadlock note in
            // EventManager::UnsubscribeFromService); no lock is added here.
            auto result =
                GetService().Unregister(instance_id, target_tenant, dp_rank);
            if (!result) {
                if (result.error() == ErrorCode::SERVICE_NOT_FOUND) {
                    HttpError(resp, status_type::not_found,
                              "service not found: " + target_key);
                } else {
                    HttpError(resp, ErrorToHttpStatus(result.error()),
                              std::string(ErrorCodeName(result.error())));
                }
                return;
            }

            msgpack::sbuffer response_body;
            MsgpackPacker packer(&response_body);
            packer.pack_map(2);
            packer.pack("status");
            packer.pack("unregistered successfully");
            packer.pack("removed_instances");
            packer.pack_array(1);
            packer.pack(target_key);
            HttpMsgpack(resp, status_type::ok, response_body);
        });
    server->set_http_handler<GET>("/unregister", [](coro_http_request&,
                                                    coro_http_response& resp) {
        HttpError(resp, status_type::method_not_allowed, "Method not allowed");
    });

    // ---- /global_view ---------------------------------------------------
    server->set_http_handler<GET>(
        "/global_view", [this](coro_http_request&, coro_http_response& resp) {
            const auto global_view = GetService().GetGlobalView();

            msgpack::sbuffer body;
            MsgpackPacker packer(&body);
            packer.pack_map(2);
            packer.pack("context_count");
            packer.pack(static_cast<uint64_t>(global_view.context_count));
            packer.pack("contexts");
            packer.pack_array(
                static_cast<uint32_t>(global_view.contexts.size()));
            for (const auto& view : global_view.contexts) {
                packer.pack_map(7);
                packer.pack("model_name");
                packer.pack(view.context.model_name);
                packer.pack("lora_name");
                packer.pack(view.context.lora_name);
                packer.pack("block_size");
                packer.pack(view.context.block_size);
                packer.pack("tenant_id");
                packer.pack(view.context.tenant_id);
                packer.pack("prefix_count");
                packer.pack(static_cast<uint64_t>(view.prefix_count));
                packer.pack("hash_profile");
                PackHashProfile(packer, view.profile);
                packer.pack("instances");
                packer.pack_map(
                    static_cast<uint32_t>(view.instance_ranks.size()));
                for (const auto& [instance_id, ranks] : view.instance_ranks) {
                    packer.pack(instance_id);
                    packer.pack_array(static_cast<uint32_t>(ranks.size()));
                    for (const int64_t rank : ranks) {
                        packer.pack(rank);
                    }
                }
            }
            HttpMsgpack(resp, status_type::ok, body);
        });
    server->set_http_handler<POST>(
        "/global_view", [](coro_http_request&, coro_http_response& resp) {
            HttpError(resp, status_type::method_not_allowed,
                      "Method not allowed");
        });

    // ---- /services ------------------------------------------------------
    server->set_http_handler<GET>(
        "/services", [this](coro_http_request&, coro_http_response& resp) {
            VLOG(1) << "receive req method=GET path=/services";

            // ListServices takes the shared lock internally and returns a
            // snapshot in active_configs_ (std::map) key order, so the packed
            // sequence matches the previous locked iteration byte for byte.
            const auto services = GetService().ListServices();
            msgpack::sbuffer body;
            MsgpackPacker packer(&body);
            packer.pack_map(2);
            packer.pack("count");
            packer.pack(static_cast<uint64_t>(services.size()));
            packer.pack("services");
            packer.pack_array(static_cast<uint32_t>(services.size()));
            for (const auto& svc : services) {
                PackServiceConfig(packer, svc);
            }
            HttpMsgpack(resp, status_type::ok, body);
        });
    server->set_http_handler<POST>("/services", [](coro_http_request&,
                                                   coro_http_response& resp) {
        HttpError(resp, status_type::method_not_allowed, "Method not allowed");
    });
}

bool EventManager::StartHTTPServer() {
    http_server_ = std::make_unique<coro_http::coro_http_server>(
        /*thread_num=*/4, static_cast<unsigned short>(http_server_port_));
    // Copied onto each connection at accept time.
    http_server_->set_max_http_body_size(kMaxHttpBodyBytes);
    RegisterHttpHandlers();

    // async_start returns a future that resolves on failure or stop;
    // errors surface asynchronously and are logged rather than returned.
    auto future = http_server_->async_start();
    // Give a synchronous bind failure a brief chance to surface, so
    // callers see startup errors like "address in use".
    if (future.hasResult()) {
        const auto ec = std::move(future).get();
        if (ec) {
            LOG(ERROR) << "HTTP server failed err=" << ec.message();
            http_server_.reset();
            return false;
        }
    }
    LOG(INFO) << "HTTP server listening port=" << http_server_port_;
    return true;
}

bool EventManager::StartRPCServer() {
    if (rpc_server_port_ == 0) {
        return true;  // RPC channel disabled.
    }
    rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        /*thread_num=*/4, static_cast<unsigned short>(rpc_server_port_));
    RegisterConductorRpcService(*rpc_server_, *service_);
    auto future = rpc_server_->async_start();
    if (future.hasResult()) {
        const auto ec = std::move(future).get();
        if (ec) {
            LOG(ERROR) << "RPC server failed err=" << ec.message();
            rpc_server_.reset();
            return false;
        }
    }
    LOG(INFO) << "RPC server listening port=" << rpc_server_->port();
    return true;
}

uint16_t EventManager::RpcPort() const {
    return rpc_server_ ? rpc_server_->port() : 0;
}

}  // namespace mooncake::conductor::kvevent
