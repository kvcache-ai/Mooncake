#pragma once

#include <cstdint>
#include <string>

#include "ha/oplog/oplog_batch_types.h"

namespace mooncake {

// Wire format specification for OpLogBatchRecord binary v2 ("MCOB"):
//
// All multi-byte integers are unsigned little-endian.
//
// Outer Frame (10-byte header + body + 4-byte trailer):
//   [0..3]   magic[4]       = "MCOB" (0x4D 0x43 0x4F 0x42); legacy v1 JSON
//                             always starts with '[' (0x5B), so readers
//                             dispatch v1/v2 unambiguously.
//   [4]      format_version = 2 (unknown versions fail closed).
//   [5]      flags          = 0 (reserved for future feature bits such as
//                             compression; unknown non-zero bits fail closed).
//   [6..9]   body_len       = u32 byte length of body (14 + body_len == size).
//   [10..]   body           = BatchBody (body_len bytes).
//   [end-4..] checksum      = u32 XXH32 over frame[0 .. end-4) with seed 0.
//
// BatchBody:
//   header_len   : u16  (>= 30; bytes [30..header_len) are header TLV stream)
//   batch_id     : u64
//   first_seq    : u64
//   last_seq     : u64
//   entry_count  : u32
//   [optional header TLV extensions: (header_len - 30) bytes]
//   Repeated entry_count times:
//     entry_len   : u32  (byte length following this u32; >= 12)
//     op_type     : u8
//     entry_flags : u8   (bit 0: has_tlv_ext; bits 1..7 reserved, must be 0)
//     tenant_len  : u16
//     key_len     : u32
//     payload_len : u32
//     tenant_id   : [tenant_len bytes]
//     object_key  : [key_len bytes]
//     payload     : [payload_len bytes] (raw bytes, no Base64)
//     [if entry_flags & 0x01: trailing TLV extension stream]
//
// TLV Extension Stream (header or entry tail):
//   Repeated { tag: u8, len: u32, val: [len bytes] }.
//   - bit 7 (0x80) == 0: optional extension; unknown tags are skipped safely.
//   - bit 7 (0x80) == 1: critical extension; unknown tags fail closed.
//
// Rolling-upgrade compatibility:
//   DecodeOpLogBatchRecord reads both v1 JSON and v2 binary frames. Deploy
//   readers capable of v2 before enabling v2 writers in mixed-version clusters.
enum class OpLogBatchEncoding : uint8_t {
    kJsonV1 = 1,
    kBinaryV2 = 2,
};

std::string EncodeDurablePrefix(const DurablePrefix& prefix);
bool DecodeDurablePrefix(const std::string& value, DurablePrefix* prefix,
                         std::string* reason = nullptr);

std::string EncodeOpLogBatchRecord(
    const OpLogBatchRecord& batch,
    OpLogBatchEncoding encoding = OpLogBatchEncoding::kBinaryV2);
bool DecodeOpLogBatchRecord(const std::string& value, OpLogBatchRecord* batch,
                            std::string* reason = nullptr);

}  // namespace mooncake
