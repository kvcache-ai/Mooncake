#include "conductor/store_snapshot_reader.h"

#include <json/json.h>
#include <ylt/coro_http/coro_http_client.hpp>
#include <ylt/standalone/cinatra/url_encode_decode.hpp>

#include <limits>
#include <memory>
#include <utility>

#include "ascii_string.h"
#include "conductor/zmq/msg_decoder.h"
#include "integer_parser.h"

namespace mooncake::conductor {
namespace {

std::string AdminUrl(std::string_view base, std::string_view path) {
    while (base.ends_with('/')) base.remove_suffix(1);
    return std::string(base).append(path);
}

std::string ResponseError(const coro_http::resp_data& response,
                          const std::string& url) {
    if (response.net_err) {
        return "GET " + url + " failed: " + response.net_err.message();
    }
    if (response.status != 200) {
        return "GET " + url + " returned HTTP " +
               std::to_string(response.status) + ": " +
               std::string(response.resp_body.substr(0, 256));
    }
    return "";
}

}  // namespace

StorePublisherStatus ReadStorePublisherStatus(
    const std::string& endpoint, std::chrono::milliseconds timeout) {
    const auto url = AdminUrl(endpoint, "/kv_events/status");
    coro_http::coro_http_client client;
    client.set_conn_timeout(timeout);
    client.set_req_timeout(timeout);
    auto response = client.get(url);
    if (auto error = ResponseError(response, url); !error.empty()) {
        return {.error = std::move(error)};
    }
    Json::Value body;
    std::string parse_error;
    auto reader = std::unique_ptr<Json::CharReader>(
        Json::CharReaderBuilder().newCharReader());
    const auto data = response.resp_body;
    if (data.empty() ||
        !reader->parse(data.data(), data.data() + data.size(), &body,
                       &parse_error) ||
        !body.isObject() || !body["enabled"].isBool()) {
        return {.error = "invalid master publisher status"};
    }
    if (!body["enabled"].asBool()) return {};
    if (!body["publisher_id"].isString() ||
        body["publisher_id"].asString().empty() ||
        !body["last_sequence"].isInt64() ||
        body["last_sequence"].asInt64() < 0) {
        return {.error = "master status has no publisher identity or sequence"};
    }
    return {.id = body["publisher_id"].asString(),
            .sequence = body["last_sequence"].asInt64()};
}

StoreSnapshotReader::StoreSnapshotReader(
    std::string_view endpoint, const std::string& tenant,
    std::chrono::milliseconds connect_timeout,
    std::chrono::milliseconds request_timeout)
    : url_prefix_(AdminUrl(endpoint, "/kv_events/snapshot?tenant_id=") +
                  code_utils::url_encode(tenant) + "&cursor="),
      connect_timeout_(connect_timeout),
      request_timeout_(request_timeout) {}

std::string StoreSnapshotReader::ReadPage(uint64_t cursor,
                                          StoreSnapshotPage& page) const {
    // Each page is an independent request. HTTP/1.0 proxies can close a
    // successful response without sending an explicit Connection header.
    coro_http::coro_http_client client;
    client.set_conn_timeout(connect_timeout_);
    client.set_req_timeout(request_timeout_);
    const auto url = url_prefix_ + std::to_string(cursor);
    auto response = client.get(url);
    if (auto error = ResponseError(response, url); !error.empty()) return error;
    std::optional<int64_t> sequence;
    std::optional<uint64_t> next_cursor;
    std::string publisher_id;
    for (const auto& header : response.resp_headers) {
        if (AsciiCaseInsensitiveEquals(header.name, "Kv-Events-Publisher-Id")) {
            publisher_id = header.value;
            continue;
        }
        const bool is_sequence =
            AsciiCaseInsensitiveEquals(header.name, "Kv-Events-Sequence");
        if (!is_sequence &&
            !AsciiCaseInsensitiveEquals(header.name, "Kv-Events-Next-Cursor")) {
            continue;
        }
        const auto value = TryParseInteger<uint64_t>(header.value);
        if (!value || *value > static_cast<uint64_t>(
                                   std::numeric_limits<int64_t>::max())) {
            return "snapshot response has an invalid " +
                   std::string(header.name) + " header";
        }
        if (is_sequence) {
            sequence = static_cast<int64_t>(*value);
        } else {
            next_cursor = *value;
        }
    }
    if (!sequence || publisher_id.empty()) {
        return "snapshot response has no publisher identity or sequence";
    }
    auto decoded = zmq::DecodeMooncakeEventBatch(response.resp_body.data(),
                                                 response.resp_body.size());
    if (!decoded.ok) return "failed to decode snapshot page: " + decoded.error;
    page = {std::move(publisher_id), *sequence, next_cursor,
            std::move(decoded.batch)};
    return "";
}

}  // namespace mooncake::conductor
