#include "ha/oplog/oplog_batch_codec.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>
#include <memory>
#include <ostream>
#include <sstream>
#include <streambuf>
#include <string_view>

#define XXH_STATIC_LINKING_ONLY
#include <xxhash.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

namespace mooncake {

namespace {

constexpr char kBase64Alphabet[] =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

void SetReason(std::string* reason, const std::string& value) {
    if (reason != nullptr) {
        *reason = value;
    }
}

std::string WriteJson(const Json::Value& root) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    std::unique_ptr<Json::StreamWriter> writer(builder.newStreamWriter());
    std::ostringstream oss;
    writer->write(root, &oss);
    return oss.str();
}

bool ParseJson(const std::string& value, Json::Value* root,
               std::string* reason) {
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::string errors;
    if (!reader->parse(value.data(), value.data() + value.size(), root,
                       &errors)) {
        SetReason(reason, errors.empty() ? "malformed json" : errors);
        return false;
    }
    return true;
}

bool GetUIntField(const Json::Value& root, const char* field, uint32_t* out,
                  std::string* reason) {
    if (!root.isMember(field)) {
        SetReason(reason, std::string("missing field: ") + field);
        return false;
    }
    if (!root[field].isUInt()) {
        SetReason(reason, std::string("field must be uint32: ") + field);
        return false;
    }
    *out = root[field].asUInt();
    return true;
}

bool GetUInt64Field(const Json::Value& root, const char* field, uint64_t* out,
                    std::string* reason) {
    if (!root.isMember(field)) {
        SetReason(reason, std::string("missing field: ") + field);
        return false;
    }
    if (!root[field].isUInt64()) {
        SetReason(reason, std::string("field must be uint64: ") + field);
        return false;
    }
    *out = root[field].asUInt64();
    return true;
}

size_t EstimateEncodedSize(const OpLogBatchRecord& batch) {
    size_t size = 128;
    for (const auto& entry : batch.entries) {
        const size_t base64_size =
            (entry.payload.size() / 3 + (entry.payload.size() % 3 != 0)) * 4;
        const size_t entry_size =
            entry.tenant_id.size() + entry.object_key.size() + base64_size + 32;
        if (entry_size > std::numeric_limits<size_t>::max() - size) {
            return 0;
        }
        size += entry_size;
    }
    return size;
}

class BatchEncoder {
   public:
    explicit BatchEncoder(const OpLogBatchRecord& batch) {
        XXH32_reset(&state_, 0);
        const size_t estimated_size = EstimateEncodedSize(batch);
        if (estimated_size != 0) {
            output_.reserve(estimated_size);
        }
        AppendBoth("[");
        AppendUInt(kOpLogBatchRecordSchemaVersion);
        AppendBoth(",");
        AppendUInt(batch.batch_id);
        AppendBoth(",");
        AppendUInt(batch.first_seq);
        AppendBoth(",");
        AppendUInt(batch.last_seq);
        AppendBoth(",[");
        for (const auto& entry : batch.entries) {
            if (&entry != &batch.entries.front()) {
                AppendBoth(",");
            }
            AppendBoth("[");
            AppendUInt(static_cast<uint32_t>(entry.op_type));
            AppendBoth(",");
            AppendJsonString(entry.tenant_id);
            AppendBoth(",");
            AppendJsonString(entry.object_key);
            AppendBoth(",\"");
            AppendBase64(entry.payload);
            AppendBoth("\"]");
        }
        AppendBoth("]");
        AppendHash("]");
        AppendOutput(",");
        AppendOutputUInt(XXH32_digest(&state_));
        AppendOutput("]");
    }

    std::string TakeOutput() { return std::move(output_); }

   private:
    void AppendBoth(std::string_view value) {
        output_.append(value);
        XXH32_update(&state_, value.data(), value.size());
    }

    void AppendOutput(std::string_view value) { output_.append(value); }

    void AppendHash(std::string_view value) {
        XXH32_update(&state_, value.data(), value.size());
    }

    void AppendUInt(uint64_t value) {
        char buffer[20];
        const auto result =
            std::to_chars(buffer, buffer + sizeof(buffer), value);
        AppendBoth(std::string_view(buffer, result.ptr - buffer));
    }

    void AppendOutputUInt(uint64_t value) {
        char buffer[20];
        const auto result =
            std::to_chars(buffer, buffer + sizeof(buffer), value);
        AppendOutput(std::string_view(buffer, result.ptr - buffer));
    }

    void AppendJsonString(const std::string& value) {
        const bool fast_path =
            std::none_of(value.begin(), value.end(), [](unsigned char c) {
                return c == '"' || c == '\\' || c < 0x20 || c > 0x7f;
            });
        if (fast_path) {
            AppendBoth("\"");
            AppendBoth(value);
            AppendBoth("\"");
            return;
        }
        AppendBoth(
            WriteJson(Json::Value(value.data(), value.data() + value.size())));
    }

    void AppendBase64(std::string_view value) {
        char buffer[4096];
        size_t buf_len = 0;
        size_t offset = 0;
        while (value.size() - offset >= 3) {
            const auto a = static_cast<unsigned char>(value[offset]);
            const auto b = static_cast<unsigned char>(value[offset + 1]);
            const auto c = static_cast<unsigned char>(value[offset + 2]);
            buffer[buf_len++] = kBase64Alphabet[a >> 2];
            buffer[buf_len++] = kBase64Alphabet[((a & 0x03) << 4) | (b >> 4)];
            buffer[buf_len++] = kBase64Alphabet[((b & 0x0f) << 2) | (c >> 6)];
            buffer[buf_len++] = kBase64Alphabet[c & 0x3f];
            offset += 3;
            if (buf_len == sizeof(buffer)) {
                AppendBoth(std::string_view(buffer, buf_len));
                buf_len = 0;
            }
        }
        const size_t remaining = value.size() - offset;
        if (remaining > 0) {
            if (buf_len + 4 > sizeof(buffer)) {
                AppendBoth(std::string_view(buffer, buf_len));
                buf_len = 0;
            }
            const auto a = static_cast<unsigned char>(value[offset]);
            const auto b = remaining == 2
                               ? static_cast<unsigned char>(value[offset + 1])
                               : 0;
            buffer[buf_len++] = kBase64Alphabet[a >> 2];
            buffer[buf_len++] = kBase64Alphabet[((a & 0x03) << 4) | (b >> 4)];
            buffer[buf_len++] =
                remaining == 2 ? kBase64Alphabet[(b & 0x0f) << 2] : '=';
            buffer[buf_len++] = '=';
        }
        if (buf_len > 0) {
            AppendBoth(std::string_view(buffer, buf_len));
        }
    }

    std::string output_;
    XXH32_state_t state_;
};

class HashStreamBuf : public std::streambuf {
   public:
    explicit HashStreamBuf(XXH32_state_t* state) : state_(state) {}

   protected:
    std::streamsize xsputn(const char* data, std::streamsize size) override {
        if (size > 0) {
            XXH32_update(state_, data, static_cast<size_t>(size));
        }
        return size;
    }

    int_type overflow(int_type ch) override {
        if (traits_type::eq_int_type(ch, traits_type::eof())) {
            return traits_type::not_eof(ch);
        }
        const char value = traits_type::to_char_type(ch);
        XXH32_update(state_, &value, 1);
        return ch;
    }

   private:
    XXH32_state_t* state_;
};

uint32_t ComputeBatchChecksum(const Json::Value& root) {
    XXH32_state_t state;
    XXH32_reset(&state, 0);
    HashStreamBuf buffer(&state);
    std::ostream stream(&buffer);
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    std::unique_ptr<Json::StreamWriter> writer(builder.newStreamWriter());
    stream.put('[');
    for (Json::ArrayIndex i = 0; i < 5; ++i) {
        if (i != 0) {
            stream.put(',');
        }
        writer->write(root[i], &stream);
    }
    stream.put(']');
    return static_cast<uint32_t>(XXH32_digest(&state));
}

int DecodeBase64Char(unsigned char value) {
    if (value >= 'A' && value <= 'Z') {
        return value - 'A';
    }
    if (value >= 'a' && value <= 'z') {
        return value - 'a' + 26;
    }
    if (value >= '0' && value <= '9') {
        return value - '0' + 52;
    }
    if (value == '+') {
        return 62;
    }
    if (value == '/') {
        return 63;
    }
    return -1;
}

bool DecodeCanonicalBase64(const char* data, size_t size,
                           std::string* payload) {
    if (size % 4 != 0) {
        return false;
    }
    std::string decoded;
    decoded.reserve(size / 4 * 3);
    for (size_t offset = 0; offset < size; offset += 4) {
        const bool last = offset + 4 == size;
        const int a = DecodeBase64Char(data[offset]);
        const int b = DecodeBase64Char(data[offset + 1]);
        if (a < 0 || b < 0) {
            return false;
        }
        if (data[offset + 2] == '=') {
            if (!last || data[offset + 3] != '=' || (b & 0x0f) != 0) {
                return false;
            }
            decoded.push_back(static_cast<char>((a << 2) | (b >> 4)));
            continue;
        }
        const int c = DecodeBase64Char(data[offset + 2]);
        if (c < 0) {
            return false;
        }
        decoded.push_back(static_cast<char>((a << 2) | (b >> 4)));
        decoded.push_back(static_cast<char>((b << 4) | (c >> 2)));
        if (data[offset + 3] == '=') {
            if (!last || (c & 0x03) != 0) {
                return false;
            }
            continue;
        }
        const int d = DecodeBase64Char(data[offset + 3]);
        if (d < 0) {
            return false;
        }
        decoded.push_back(static_cast<char>((c << 6) | d));
    }
    *payload = std::move(decoded);
    return true;
}

bool JsonEntryToOpLogEntry(const Json::Value& root, uint64_t sequence_id,
                           OpLogEntry* entry, std::string* reason) {
    if (!root.isArray() || root.size() != 4) {
        SetReason(reason, "oplog entry must be a four-element array");
        return false;
    }
    if (!root[0].isUInt() || !root[1].isString() || !root[2].isString() ||
        !root[3].isString()) {
        SetReason(reason, "oplog entry has invalid field types");
        return false;
    }
    const uint32_t op_type = root[0].asUInt();
    if (op_type == 0 || op_type >= static_cast<uint32_t>(OpType::OP_TYPE_MAX)) {
        SetReason(reason, "oplog entry op_type is outside the enum range");
        return false;
    }

    const char* encoded_begin = nullptr;
    const char* encoded_end = nullptr;
    root[3].getString(&encoded_begin, &encoded_end);
    std::string payload;
    if (!DecodeCanonicalBase64(encoded_begin, encoded_end - encoded_begin,
                               &payload)) {
        SetReason(reason, "oplog entry payload is not canonical base64");
        return false;
    }

    entry->sequence_id = sequence_id;
    entry->timestamp_ms = 0;
    entry->op_type = static_cast<OpType>(op_type);
    entry->tenant_id = root[1].asString();
    entry->object_key = root[2].asString();
    entry->payload = std::move(payload);
    entry->checksum = ComputeOpLogChecksum(entry->payload);
    entry->prefix_hash = 0;
    if (!ValidateOpLogBatchEntry(*entry, reason)) {
        return false;
    }
    return true;
}

}  // namespace

std::string EncodeDurablePrefix(const DurablePrefix& prefix) {
    Json::Value root;
    root["schema_version"] =
        static_cast<Json::UInt>(kDurablePrefixSchemaVersion);
    root["batch_id"] = static_cast<Json::UInt64>(prefix.batch_id);
    root["last_seq"] = static_cast<Json::UInt64>(prefix.last_seq);
    return WriteJson(root);
}

bool DecodeDurablePrefix(const std::string& value, DurablePrefix* prefix,
                         std::string* reason) {
    if (reason != nullptr) {
        reason->clear();
    }
    if (prefix == nullptr) {
        SetReason(reason, "prefix output is null");
        return false;
    }

    Json::Value root;
    if (!ParseJson(value, &root, reason)) {
        return false;
    }
    if (!root.isObject()) {
        SetReason(reason, "durable prefix must be a JSON object");
        return false;
    }
    uint32_t schema_version = 0;
    if (!GetUIntField(root, "schema_version", &schema_version, reason)) {
        return false;
    }
    if (schema_version != kDurablePrefixSchemaVersion) {
        SetReason(reason, "unsupported durable prefix schema_version");
        return false;
    }
    DurablePrefix decoded;
    if (!GetUInt64Field(root, "batch_id", &decoded.batch_id, reason)) {
        return false;
    }
    if (!GetUInt64Field(root, "last_seq", &decoded.last_seq, reason)) {
        return false;
    }
    *prefix = decoded;
    return true;
}

std::string EncodeOpLogBatchRecord(const OpLogBatchRecord& batch) {
    BatchEncoder encoder(batch);
    return encoder.TakeOutput();
}

bool DecodeOpLogBatchRecord(const std::string& value, OpLogBatchRecord* batch,
                            std::string* reason) {
    if (reason != nullptr) {
        reason->clear();
    }
    if (batch == nullptr) {
        SetReason(reason, "batch output is null");
        return false;
    }

    Json::Value root;
    if (!ParseJson(value, &root, reason)) {
        return false;
    }
    if (!root.isArray() || root.size() != 6) {
        SetReason(reason, "batch record must be a six-element array");
        return false;
    }
    if (!root[0].isUInt() || !root[1].isUInt64() || !root[2].isUInt64() ||
        !root[3].isUInt64() || !root[4].isArray() || !root[5].isUInt()) {
        SetReason(reason, "batch record has invalid field types");
        return false;
    }
    const uint32_t schema_version = root[0].asUInt();
    if (schema_version != kOpLogBatchRecordSchemaVersion) {
        SetReason(reason, "unsupported batch record schema_version");
        return false;
    }

    OpLogBatchRecord decoded;
    decoded.schema_version = schema_version;
    decoded.batch_id = root[1].asUInt64();
    decoded.first_seq = root[2].asUInt64();
    decoded.last_seq = root[3].asUInt64();
    decoded.checksum = root[5].asUInt();
    const auto& encoded_entries = root[4];
    if (encoded_entries.empty() || decoded.first_seq == 0 ||
        decoded.last_seq < decoded.first_seq ||
        decoded.last_seq - decoded.first_seq != encoded_entries.size() - 1) {
        SetReason(reason, "batch sequence range does not match entry count");
        return false;
    }

    const uint32_t expected = ComputeBatchChecksum(root);
    if (decoded.checksum != expected) {
        SetReason(reason, "batch record checksum mismatch");
        return false;
    }

    decoded.entries.reserve(encoded_entries.size());
    for (Json::ArrayIndex i = 0; i < encoded_entries.size(); ++i) {
        OpLogEntry entry;
        if (!JsonEntryToOpLogEntry(encoded_entries[i], decoded.first_seq + i,
                                   &entry, reason)) {
            return false;
        }
        decoded.entries.push_back(std::move(entry));
    }

    if (!ValidateOpLogBatchRecordShape(decoded, reason)) {
        return false;
    }
    *batch = std::move(decoded);
    return true;
}

}  // namespace mooncake
