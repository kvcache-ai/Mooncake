#include "ha/oplog/oplog_batch_codec.h"

#include <cstring>
#include <limits>
#include <memory>
#include <sstream>

#include <xxhash.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>
#else
#include <json/json.h>
#endif

#include "common/base64.h"

namespace mooncake {

namespace {

// Binary wire format layout (full specification including json_v1 and
// DurablePrefix lives in mooncake-store/include/ha/oplog/oplog_batch_codec.h):
//
//   Outer Frame (little-endian):
//     [magic:4]["MCOB"|"MCOP"][ver:1][flags:1][body_len:4][body:body_len][xxh32:4]
//
//   BatchBody ("MCOB", ver=2):
//     [header_len:2][batch_id:8][first_seq:8][last_seq:8][entry_count:4][hdr_tlv*]
//     + entry_count * (
//         [entry_len:4][op_type:1][entry_flags:1][tenant_len:2][key_len:4]
//         [payload_len:4][tenant_id][object_key][payload][entry_tlv*])
//
//   PointerBody ("MCOP", ver=1):
//     [fixed_len:2][batch_id:8][first_seq:8][last_seq:8][body_size:4]
//     [body_checksum:4][body_key_len:2][hdr_tlv*][body_key][tail_tlv*]
//
//   TLV extension item: [tag:1][len:4][val:len] (tag & 0x80 => critical).
constexpr char kBinaryMagic[4] = {'M', 'C', 'O', 'B'};
constexpr char kPointerMagic[4] = {'M', 'C', 'O', 'P'};
constexpr uint8_t kBinaryFormatVersion = 2;
constexpr uint8_t kPointerFormatVersion = 1;
constexpr uint8_t kBinaryFlagsNone = 0;
constexpr size_t kBinaryOuterHeaderSize =
    10;                                   // magic(4)+ver(1)+flags(1)+len(4)
constexpr size_t kBinaryTrailerSize = 4;  // xxh32(4)
constexpr size_t kBinaryMinFrameSize =
    kBinaryOuterHeaderSize + kBinaryTrailerSize;
constexpr uint16_t kBinaryBatchHeaderMinLen =
    30;  // header_len(2)+batch_id(8)+first_seq(8)+last_seq(8)+entry_count(4)
constexpr uint16_t kPointerFixedMinLen =
    36;  // fixed_len(2)+batch_id(8)+first_seq(8)+last_seq(8)+body_size(4)+body_checksum(4)+body_key_len(2)
constexpr size_t kBinaryEntryFixedSize =
    12;  // op_type(1)+flags(1)+tenant_len(2)+key_len(4)+payload_len(4)
constexpr uint8_t kEntryFlagHasTlvExt = 0x01;
constexpr uint8_t kTlvCriticalBit = 0x80;

bool EqualsIgnoreCaseAscii(std::string_view lhs,
                           std::string_view rhs) noexcept {
    if (lhs.size() != rhs.size()) {
        return false;
    }
    for (size_t i = 0; i < lhs.size(); ++i) {
        unsigned char a = static_cast<unsigned char>(lhs[i]);
        unsigned char b = static_cast<unsigned char>(rhs[i]);
        if (a >= 'A' && a <= 'Z') a = static_cast<unsigned char>(a - 'A' + 'a');
        if (b >= 'A' && b <= 'Z') b = static_cast<unsigned char>(b - 'A' + 'a');
        if (a != b) {
            return false;
        }
    }
    return true;
}

void SetReason(std::string* reason, const std::string& value) {
    if (reason != nullptr) {
        *reason = value;
    }
}

inline void WriteLe16(char* dst, uint16_t v) noexcept {
    dst[0] = static_cast<char>(v & 0xFFu);
    dst[1] = static_cast<char>((v >> 8) & 0xFFu);
}

inline void WriteLe32(char* dst, uint32_t v) noexcept {
    dst[0] = static_cast<char>(v & 0xFFu);
    dst[1] = static_cast<char>((v >> 8) & 0xFFu);
    dst[2] = static_cast<char>((v >> 16) & 0xFFu);
    dst[3] = static_cast<char>((v >> 24) & 0xFFu);
}

inline void WriteLe64(char* dst, uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) {
        dst[i] = static_cast<char>((v >> (i * 8)) & 0xFFu);
    }
}

inline uint16_t ReadLe16(const char* src) noexcept {
    const auto* p = reinterpret_cast<const unsigned char*>(src);
    return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

inline uint32_t ReadLe32(const char* src) noexcept {
    const auto* p = reinterpret_cast<const unsigned char*>(src);
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
}

inline uint64_t ReadLe64(const char* src) noexcept {
    const auto* p = reinterpret_cast<const unsigned char*>(src);
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(p[i]) << (i * 8);
    }
    return v;
}

bool SkipUnknownTlvExtensions(const char* data, size_t pos, size_t end,
                              std::string* reason) {
    while (pos < end) {
        if (end - pos < 5) {
            SetReason(reason, "truncated binary TLV extension header");
            return false;
        }
        const uint8_t tag = static_cast<uint8_t>(data[pos]);
        const uint32_t len = ReadLe32(data + pos + 1);
        pos += 5;
        if (len > end - pos) {
            SetReason(reason, "truncated binary TLV extension value");
            return false;
        }
        if ((tag & kTlvCriticalBit) != 0) {
            SetReason(reason, "unsupported critical binary TLV extension");
            return false;
        }
        pos += len;
    }
    return true;
}

char* WriteBinaryFrameHeader(std::string& out, const char (&magic)[4],
                             uint8_t version, size_t body_len) {
    out.resize(kBinaryOuterHeaderSize + body_len + kBinaryTrailerSize, '\0');
    char* p = out.data();
    std::memcpy(p, magic, sizeof(magic));
    p[4] = static_cast<char>(version);
    p[5] = static_cast<char>(kBinaryFlagsNone);
    WriteLe32(p + 6, static_cast<uint32_t>(body_len));
    return p + kBinaryOuterHeaderSize;
}

void FinalizeBinaryFrame(std::string& out) {
    const size_t payload_len = out.size() - kBinaryTrailerSize;
    const uint32_t checksum =
        static_cast<uint32_t>(XXH32(out.data(), payload_len, 0));
    WriteLe32(out.data() + payload_len, checksum);
}

bool UnwrapBinaryFrame(std::string_view value, const char (&expected_magic)[4],
                       uint8_t expected_version, const char* kind,
                       std::string_view* body, uint32_t* checksum,
                       std::string* reason) {
    if (value.size() < kBinaryMinFrameSize ||
        std::memcmp(value.data(), expected_magic, sizeof(expected_magic)) !=
            0) {
        SetReason(reason, std::string("invalid or truncated ") + kind);
        return false;
    }
    const char* data = value.data();
    if (static_cast<uint8_t>(data[4]) != expected_version) {
        SetReason(reason,
                  std::string("unsupported ") + kind + " format version");
        return false;
    }
    if (static_cast<uint8_t>(data[5]) != kBinaryFlagsNone) {
        SetReason(reason, std::string("unsupported ") + kind + " flags");
        return false;
    }
    const uint32_t body_len = ReadLe32(data + 6);
    if (static_cast<size_t>(body_len) != value.size() - kBinaryMinFrameSize) {
        SetReason(reason, std::string(kind) + " length mismatch");
        return false;
    }
    const uint32_t stored_checksum =
        ReadLe32(data + value.size() - kBinaryTrailerSize);
    const uint32_t computed_checksum = static_cast<uint32_t>(
        XXH32(data, value.size() - kBinaryTrailerSize, 0));
    if (stored_checksum != computed_checksum) {
        SetReason(reason, std::string(kind) + " checksum mismatch");
        return false;
    }
    *body = value.substr(kBinaryOuterHeaderSize, body_len);
    if (checksum != nullptr) {
        *checksum = stored_checksum;
    }
    return true;
}

std::string EncodeOpLogBatchRecordBinaryV2(const OpLogBatchRecord& batch) {
    size_t body_len = kBinaryBatchHeaderMinLen;
    for (const auto& entry : batch.entries) {
        body_len += 4 + kBinaryEntryFixedSize + entry.tenant_id.size() +
                    entry.object_key.size() + entry.payload.size();
    }

    std::string out;
    char* p = WriteBinaryFrameHeader(out, kBinaryMagic, kBinaryFormatVersion,
                                     body_len);

    // Batch header (30 bytes): header_len(2) + batch_id(8) + first_seq(8) +
    // last_seq(8) + entry_count(4).
    WriteLe16(p, kBinaryBatchHeaderMinLen);
    WriteLe64(p + 2, batch.batch_id);
    WriteLe64(p + 10, batch.first_seq);
    WriteLe64(p + 18, batch.last_seq);
    WriteLe32(p + 26, static_cast<uint32_t>(batch.entries.size()));
    p += kBinaryBatchHeaderMinLen;

    for (const auto& entry : batch.entries) {
        const size_t tenant_len = entry.tenant_id.size();
        const size_t key_len = entry.object_key.size();
        const size_t payload_len = entry.payload.size();
        const uint32_t entry_len = static_cast<uint32_t>(
            kBinaryEntryFixedSize + tenant_len + key_len + payload_len);
        WriteLe32(p, entry_len);
        p[4] = static_cast<char>(static_cast<uint8_t>(entry.op_type));
        p[5] = 0;  // entry_flags
        WriteLe16(p + 6, static_cast<uint16_t>(tenant_len));
        WriteLe32(p + 8, static_cast<uint32_t>(key_len));
        WriteLe32(p + 12, static_cast<uint32_t>(payload_len));
        p += 4 + kBinaryEntryFixedSize;

        if (tenant_len > 0) {
            std::memcpy(p, entry.tenant_id.data(), tenant_len);
            p += tenant_len;
        }
        if (key_len > 0) {
            std::memcpy(p, entry.object_key.data(), key_len);
            p += key_len;
        }
        if (payload_len > 0) {
            std::memcpy(p, entry.payload.data(), payload_len);
            p += payload_len;
        }
    }

    FinalizeBinaryFrame(out);
    return out;
}

bool DecodeOpLogBatchRecordBinaryV2(std::string_view value,
                                    OpLogBatchRecord* batch,
                                    std::string* reason) {
    std::string_view body;
    uint32_t stored_checksum = 0;
    if (!UnwrapBinaryFrame(value, kBinaryMagic, kBinaryFormatVersion,
                           "binary batch record", &body, &stored_checksum,
                           reason)) {
        return false;
    }

    const char* data = body.data();
    const size_t body_len = body.size();
    const size_t body_end = body_len;
    if (body_len < kBinaryBatchHeaderMinLen) {
        SetReason(reason, "binary batch header is truncated");
        return false;
    }
    const uint16_t header_len = ReadLe16(data);
    if (header_len < kBinaryBatchHeaderMinLen || header_len > body_len) {
        SetReason(reason, "invalid binary batch header_len");
        return false;
    }

    OpLogBatchRecord decoded;
    decoded.schema_version = kOpLogBatchRecordSchemaVersion;
    decoded.batch_id = ReadLe64(data + 2);
    decoded.first_seq = ReadLe64(data + 10);
    decoded.last_seq = ReadLe64(data + 18);
    const uint32_t entry_count = ReadLe32(data + 26);
    decoded.checksum = stored_checksum;

    if (decoded.batch_id == 0) {
        SetReason(reason, "batch_id must be non-zero");
        return false;
    }
    if (entry_count == 0 || decoded.first_seq == 0 ||
        decoded.last_seq < decoded.first_seq ||
        decoded.last_seq - decoded.first_seq !=
            static_cast<uint64_t>(entry_count) - 1) {
        SetReason(reason, "batch sequence range does not match entry count");
        return false;
    }

    if (header_len > kBinaryBatchHeaderMinLen &&
        !SkipUnknownTlvExtensions(data, kBinaryBatchHeaderMinLen, header_len,
                                  reason)) {
        return false;
    }

    size_t pos = header_len;
    if (static_cast<size_t>(entry_count) >
        (body_end - pos) / (4 + kBinaryEntryFixedSize)) {
        SetReason(reason, "entry_count exceeds binary batch size");
        return false;
    }
    decoded.entries.reserve(entry_count);
    for (uint32_t i = 0; i < entry_count; ++i) {
        if (body_end - pos < 4) {
            SetReason(reason, "truncated binary batch entry length");
            return false;
        }
        const uint32_t entry_len = ReadLe32(data + pos);
        pos += 4;
        if (entry_len < kBinaryEntryFixedSize || entry_len > body_end - pos) {
            SetReason(reason, "truncated binary batch entry");
            return false;
        }
        const size_t entry_end = pos + entry_len;
        const uint8_t op_type = static_cast<uint8_t>(data[pos]);
        const uint8_t entry_flags = static_cast<uint8_t>(data[pos + 1]);
        if (op_type == 0 ||
            op_type >= static_cast<uint8_t>(OpType::OP_TYPE_MAX)) {
            SetReason(reason, "oplog entry op_type is outside the enum range");
            return false;
        }
        if ((entry_flags & ~kEntryFlagHasTlvExt) != 0) {
            SetReason(reason, "unsupported binary batch entry flags");
            return false;
        }
        const uint16_t tenant_len = ReadLe16(data + pos + 2);
        const uint32_t key_len = ReadLe32(data + pos + 4);
        const uint32_t payload_len = ReadLe32(data + pos + 8);
        pos += kBinaryEntryFixedSize;

        const size_t rem = entry_end - pos;
        if (static_cast<size_t>(tenant_len) > rem ||
            static_cast<size_t>(key_len) > rem - tenant_len ||
            static_cast<size_t>(payload_len) > rem - tenant_len - key_len) {
            SetReason(reason, "binary batch entry field length out of bounds");
            return false;
        }

        OpLogEntry entry;
        entry.sequence_id = decoded.first_seq + i;
        entry.timestamp_ms = 0;
        entry.op_type = static_cast<OpType>(op_type);
        entry.tenant_id.assign(data + pos, tenant_len);
        pos += tenant_len;
        entry.object_key.assign(data + pos, key_len);
        pos += key_len;
        entry.payload.assign(data + pos, payload_len);
        pos += payload_len;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        entry.prefix_hash = 0;

        if ((entry_flags & kEntryFlagHasTlvExt) != 0) {
            if (!SkipUnknownTlvExtensions(data, pos, entry_end, reason)) {
                return false;
            }
        } else if (pos != entry_end) {
            SetReason(reason, "unexpected trailing bytes in binary entry");
            return false;
        }
        pos = entry_end;

        if (!ValidateOpLogBatchEntry(entry, reason)) {
            return false;
        }
        decoded.entries.push_back(std::move(entry));
    }

    if (pos != body_end) {
        SetReason(reason, "unexpected trailing bytes in binary batch record");
        return false;
    }
    *batch = std::move(decoded);
    return true;
}

std::string WriteJson(const Json::Value& root) {
    Json::StreamWriterBuilder builder;
    builder["indentation"] = "";
    std::unique_ptr<Json::StreamWriter> writer(builder.newStreamWriter());
    std::ostringstream oss;
    writer->write(root, &oss);
    return oss.str();
}

bool ParseJson(std::string_view value, Json::Value* root, std::string* reason) {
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

uint32_t ComputeJsonChecksum(const Json::Value& value) {
    const std::string stable_payload = WriteJson(value);
    return static_cast<uint32_t>(
        XXH32(stable_payload.data(), stable_payload.size(), 0));
}

Json::Value BatchRecordToJson(const OpLogBatchRecord& batch) {
    Json::Value root(Json::arrayValue);
    root.append(static_cast<Json::UInt>(kOpLogBatchRecordSchemaVersion));
    root.append(static_cast<Json::UInt64>(batch.batch_id));
    root.append(static_cast<Json::UInt64>(batch.first_seq));
    root.append(static_cast<Json::UInt64>(batch.last_seq));
    Json::Value entries(Json::arrayValue);
    for (const auto& entry : batch.entries) {
        Json::Value entry_root(Json::arrayValue);
        entry_root.append(static_cast<Json::UInt>(entry.op_type));
        entry_root.append(entry.tenant_id);
        entry_root.append(entry.object_key);
        entry_root.append(base64::Encode(entry.payload));
        entries.append(entry_root);
    }
    root.append(std::move(entries));
    // Hash the five-field array before appending its checksum.
    root.append(ComputeJsonChecksum(root));
    return root;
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

    const std::string encoded_payload = root[3].asString();
    std::string payload = base64::Decode(encoded_payload);
    if (base64::Encode(payload) != encoded_payload) {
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

bool DecodeOpLogBatchRecordJsonV1(std::string_view value,
                                  OpLogBatchRecord* batch,
                                  std::string* reason) {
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

    Json::Value checksum_payload(Json::arrayValue);
    for (Json::ArrayIndex i = 0; i < 5; ++i) {
        checksum_payload.append(root[i]);
    }
    const uint32_t expected = ComputeJsonChecksum(checksum_payload);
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

}  // namespace

std::optional<OpLogBatchEncoding> ParseOpLogBatchEncoding(
    std::string_view value) noexcept {
    if (EqualsIgnoreCaseAscii(value, "json_v1") ||
        EqualsIgnoreCaseAscii(value, "v1")) {
        return OpLogBatchEncoding::kJsonV1;
    }
    if (EqualsIgnoreCaseAscii(value, "binary_v2") ||
        EqualsIgnoreCaseAscii(value, "v2")) {
        return OpLogBatchEncoding::kBinaryV2;
    }
    return std::nullopt;
}

std::string_view ToString(OpLogBatchEncoding encoding) noexcept {
    switch (encoding) {
        case OpLogBatchEncoding::kJsonV1:
            return "json_v1";
        case OpLogBatchEncoding::kBinaryV2:
            return "binary_v2";
    }
    return "unknown";
}

std::string EncodeDurablePrefix(const DurablePrefix& prefix) {
    Json::Value root;
    root["schema_version"] =
        static_cast<Json::UInt>(kDurablePrefixSchemaVersion);
    root["batch_id"] = static_cast<Json::UInt64>(prefix.batch_id);
    root["last_seq"] = static_cast<Json::UInt64>(prefix.last_seq);
    return WriteJson(root);
}

bool DecodeDurablePrefix(std::string_view value, DurablePrefix* prefix,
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

std::string EncodeOpLogBatchRecord(const OpLogBatchRecord& batch,
                                   OpLogBatchEncoding encoding) {
    if (encoding == OpLogBatchEncoding::kJsonV1) {
        return WriteJson(BatchRecordToJson(batch));
    }
    return EncodeOpLogBatchRecordBinaryV2(batch);
}

bool DecodeOpLogBatchRecord(std::string_view value, OpLogBatchRecord* batch,
                            std::string* reason) {
    if (reason != nullptr) {
        reason->clear();
    }
    if (batch == nullptr) {
        SetReason(reason, "batch output is null");
        return false;
    }
    if (value.size() >= sizeof(kBinaryMagic) &&
        std::memcmp(value.data(), kBinaryMagic, sizeof(kBinaryMagic)) == 0) {
        return DecodeOpLogBatchRecordBinaryV2(value, batch, reason);
    }
    return DecodeOpLogBatchRecordJsonV1(value, batch, reason);
}

bool IsOpLogBatchPointer(std::string_view value) noexcept {
    return value.size() >= sizeof(kPointerMagic) &&
           std::memcmp(value.data(), kPointerMagic, sizeof(kPointerMagic)) == 0;
}

std::string EncodeOpLogBatchPointer(const OpLogBatchPointer& pointer) {
    const size_t key_len = pointer.body_key.size();
    const size_t body_len = kPointerFixedMinLen + key_len;

    std::string out;
    char* p = WriteBinaryFrameHeader(out, kPointerMagic, kPointerFormatVersion,
                                     body_len);

    WriteLe16(p, kPointerFixedMinLen);
    WriteLe64(p + 2, pointer.batch_id);
    WriteLe64(p + 10, pointer.first_seq);
    WriteLe64(p + 18, pointer.last_seq);
    WriteLe32(p + 26, pointer.body_size);
    WriteLe32(p + 30, pointer.body_checksum);
    WriteLe16(p + 34, static_cast<uint16_t>(key_len));
    p += kPointerFixedMinLen;
    if (key_len > 0) {
        std::memcpy(p, pointer.body_key.data(), key_len);
    }
    FinalizeBinaryFrame(out);
    return out;
}

bool DecodeOpLogBatchPointer(std::string_view value, OpLogBatchPointer* pointer,
                             std::string* reason) {
    if (reason != nullptr) {
        reason->clear();
    }
    if (pointer == nullptr) {
        SetReason(reason, "pointer output is null");
        return false;
    }
    std::string_view body;
    if (!UnwrapBinaryFrame(value, kPointerMagic, kPointerFormatVersion,
                           "OpLog batch pointer", &body, nullptr, reason)) {
        return false;
    }
    const char* data = body.data();
    const size_t body_len = body.size();
    if (body_len < kPointerFixedMinLen) {
        SetReason(reason, "OpLog batch pointer body is truncated");
        return false;
    }
    const size_t body_end = body_len;
    const uint16_t fixed_len = ReadLe16(data);
    if (fixed_len < kPointerFixedMinLen || fixed_len > body_len) {
        SetReason(reason, "invalid OpLog batch pointer fixed_len");
        return false;
    }

    OpLogBatchPointer decoded;
    decoded.batch_id = ReadLe64(data + 2);
    decoded.first_seq = ReadLe64(data + 10);
    decoded.last_seq = ReadLe64(data + 18);
    decoded.body_size = ReadLe32(data + 26);
    decoded.body_checksum = ReadLe32(data + 30);
    const uint16_t key_len = ReadLe16(data + 34);

    if (decoded.batch_id == 0 || decoded.first_seq == 0 ||
        decoded.last_seq < decoded.first_seq || decoded.body_size == 0 ||
        key_len == 0) {
        SetReason(reason, "OpLog batch pointer has invalid metadata fields");
        return false;
    }
    if (fixed_len > kPointerFixedMinLen &&
        !SkipUnknownTlvExtensions(data, kPointerFixedMinLen, fixed_len,
                                  reason)) {
        return false;
    }
    size_t pos = fixed_len;
    if (static_cast<size_t>(key_len) > body_end - pos) {
        SetReason(reason, "OpLog batch pointer body_key out of bounds");
        return false;
    }
    decoded.body_key.assign(data + pos, key_len);
    pos += key_len;
    if (pos < body_end &&
        !SkipUnknownTlvExtensions(data, pos, body_end, reason)) {
        return false;
    }
    *pointer = std::move(decoded);
    return true;
}

}  // namespace mooncake
