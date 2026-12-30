#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "ha/oplog/oplog_batch_types.h"

namespace mooncake {

// Wire format specification for OpLog batch records and durable prefix:
//
// 1) DurablePrefix (JSON object):
//    {"schema_version": 1, "batch_id": <u64>, "last_seq": <u64>}
//
// 2) OpLogBatchRecord legacy json_v1 (compact JSON 6-element array):
//    [schema_version(1), batch_id, first_seq, last_seq,
//     [[op_type, tenant_id, object_key, base64(payload)], ...],
//     xxh32_of_first_5_elements_compact_json]
//    Starts with '[' (0x5B), so decoders distinguish it unambiguously from
//    binary frames ("MCOB" / "MCOP").
//
// 3) OpLogBatchRecord binary_v2 ("MCOB") & external batch pointer ("MCOP"):
//    All multi-byte integers are unsigned little-endian.
//
//    Outer Frame (10-byte header + body + 4-byte trailer):
//      [0..3]    magic[4]       = "MCOB" (inline batch v2) or "MCOP" (external
//                                 batch pointer v1)
//      [4]       format_version = 2 for "MCOB", 1 for "MCOP" (unknown versions
//                                 fail closed)
//      [5]       flags          = 0 (reserved for future feature bits such as
//                                 compression; unknown non-zero bits fail
//                                 closed)
//      [6..9]    body_len       = u32 byte length of body (14 + body_len ==
//                                 total frame size)
//      [10..]    body           = BatchBody ("MCOB") or PointerBody ("MCOP")
//      [end-4..] checksum       = u32 XXH32 over frame[0 .. end-4) with seed 0
//
//    BatchBody ("MCOB"):
//      header_len   : u16  (>= 30; bytes [30..header_len) are header TLV)
//      batch_id     : u64
//      first_seq    : u64
//      last_seq     : u64
//      entry_count  : u32
//      [optional header TLV extensions: (header_len - 30) bytes]
//      Repeated entry_count times:
//        entry_len   : u32  (byte length following this u32; >= 12)
//        op_type     : u8
//        entry_flags : u8   (bit 0: has_tlv_ext; bits 1..7 reserved, must be 0)
//        tenant_len  : u16
//        key_len     : u32
//        payload_len : u32
//        tenant_id   : [tenant_len bytes]
//        object_key  : [key_len bytes]
//        payload     : [payload_len bytes] (raw bytes, no Base64)
//        [if entry_flags & 0x01: trailing TLV extension stream]
//
//    PointerBody ("MCOP", ~104 bytes total in etcd):
//      fixed_len     : u16  (>= 36; bytes [36..fixed_len) are header TLV)
//      batch_id      : u64
//      first_seq     : u64
//      last_seq      : u64
//      body_size     : u32  (exact byte size of external "MCOB" object)
//      body_checksum : u32  (XXH32 of the full external object bytes, seed 0)
//      body_key_len  : u16
//      [optional header TLV extensions: (fixed_len - 36) bytes]
//      body_key      : [body_key_len bytes] (immutable key in object store)
//      [optional trailing TLV extensions up to body_len]
//
//    TLV Extension Stream (header or entry/pointer tail):
//      Repeated { tag: u8, len: u32, val: [len bytes] }.
//      - bit 7 (0x80) == 0: optional extension; unknown tags are skipped.
//      - bit 7 (0x80) == 1: critical extension; unknown tags fail closed.
//
// Rolling-upgrade compatibility:
//   DecodeOpLogBatchRecord reads both v1 JSON and v2 binary frames. Deploy
//   readers capable of v2 / external pointers before enabling them on writers.
enum class OpLogBatchEncoding : uint8_t {
    kJsonV1 = 1,
    kBinaryV2 = 2,
};

std::optional<OpLogBatchEncoding> ParseOpLogBatchEncoding(
    std::string_view value) noexcept;
std::string_view ToString(OpLogBatchEncoding encoding) noexcept;

struct OpLogBatchPointer {
    uint64_t batch_id{0};
    uint64_t first_seq{0};
    uint64_t last_seq{0};
    uint32_t body_size{0};
    uint32_t body_checksum{0};
    std::string body_key;

    friend bool operator==(const OpLogBatchPointer&,
                           const OpLogBatchPointer&) = default;
};

std::string EncodeDurablePrefix(const DurablePrefix& prefix);
bool DecodeDurablePrefix(std::string_view value, DurablePrefix* prefix,
                         std::string* reason = nullptr);

std::string EncodeOpLogBatchRecord(
    const OpLogBatchRecord& batch,
    OpLogBatchEncoding encoding = OpLogBatchEncoding::kJsonV1);
bool DecodeOpLogBatchRecord(std::string_view value, OpLogBatchRecord* batch,
                            std::string* reason = nullptr);

bool IsOpLogBatchPointer(std::string_view value) noexcept;
std::string EncodeOpLogBatchPointer(const OpLogBatchPointer& pointer);
bool DecodeOpLogBatchPointer(std::string_view value, OpLogBatchPointer* pointer,
                             std::string* reason = nullptr);

}  // namespace mooncake
