#include "conductor/prefixindex/hash_strategy.h"

// Two SHA-256 backends, selected by CONDUCTOR_HAS_LOWLEVEL_SHA256 (probed by
// CMake).  The low-level SHA256_* API hashes through a stack context, so it
// skips the per-call EVP context allocation and provider lookup; its
// declarations are hidden in OpenSSL no-deprecated builds and it bypasses the
// provider framework FIPS requires, hence the EVP fallback.  Both backends
// dispatch to the same OpenSSL implementation and produce byte-identical
// digests.
#if CONDUCTOR_HAS_LOWLEVEL_SHA256
#define OPENSSL_SUPPRESS_DEPRECATED
#include <openssl/sha.h>
#else
#include <openssl/evp.h>
#endif

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <deque>
#include <limits>
#include <memory>
#include <string_view>
#include <utility>

#include "integer_parser.h"

namespace mooncake::conductor::prefixindex {

namespace {

constexpr size_t kSha256DigestSize = 32;
constexpr uint64_t kMaxPythonHashSeed = std::numeric_limits<uint32_t>::max();
constexpr std::string_view kInvalidSeedMessage =
    "python_hash_seed must be \"random\", \"vllm-none-hash\", or ASCII "
    "decimal text in 0..4294967295";

// ---------------------------------------------------------------------------
// Recipe boundary
//
// The vLLM v1 chain (complete-block selection, full-32-byte parent
// advancement, SHA-256 digesting, and the low64_be projection) is shared by
// every supported algorithm.  Each algorithm name selects exactly one value
// codec that owns serialization of the seed root and of each
// (parent, token tuple, extra keys) block value.  The codec receives the
// already-computed extra-key ordering (non-empty LoRA on every block,
// non-empty cache salt after LoRA only on the first block) and never sees
// value shapes outside the Conductor query contract.
//
// The extras slot has two shapes.  Untagged (vLLM < v0.31) holds the bare
// strings: (lora_name, cache_salt).  Tagged (vLLM >= v0.31,
// kv_cache_utils.generate_block_hash_extra_keys) holds one tuple per key:
// (("cache_salt", salt),).  vLLM's tagged LoRA key also carries the adapter
// path, which Conductor does not know, so LoRA contexts keep the untagged
// shape and tagged values never carry a LoRA name.
//
// With an EAGLE or MTP drafter, vLLM >= v0.33 also hashes the tokens that
// follow the block: the extras slot becomes (extra keys, token, ...), and a
// block whose lookahead tokens are not all there has no hash.
//
// Multimodal and prompt-embedding vLLM extra keys are deliberately NOT
// representable here: the Conductor query API cannot express them, so the
// codecs reject that shape by construction instead of approximating it.
// ---------------------------------------------------------------------------

struct VllmBlockValues {
    std::span<const uint8_t> parent_digest;  // full 32-byte parent digest
    std::span<const int32_t> token_ids;      // exactly one complete block
    const std::string* lora_name;            // nullptr when no LoRA extra key
    const std::string* cache_salt;           // nullptr when no salt extra key
    bool tagged_extra_keys = false;          // vLLM >= v0.31 tagged-tuple shape
    std::span<const int32_t> lookahead_token_ids;  // tokens after the block
};

constexpr std::string_view kCacheSaltTag = "cache_salt";

class VllmValueCodec {
   public:
    virtual ~VllmValueCodec() = default;

    virtual void EncodeSeed(std::string_view seed,
                            std::vector<uint8_t>* out) const = 0;
    virtual void EncodeBlock(const VllmBlockValues& values,
                             std::vector<uint8_t>* out) const = 0;
};

// ---------------------------------------------------------------------------
// Canonical-CBOR codec (sha256_cbor)
// ---------------------------------------------------------------------------

uint8_t* WriteCborTypeAndLength(uint8_t* p, uint8_t major_type,
                                uint64_t value) {
    const uint8_t initial = static_cast<uint8_t>(major_type << 5);
    if (value < 24) {
        *p++ = static_cast<uint8_t>(initial | value);
        return p;
    }
    if (value <= std::numeric_limits<uint8_t>::max()) {
        *p++ = static_cast<uint8_t>(initial | 24);
        *p++ = static_cast<uint8_t>(value);
        return p;
    }
    if (value <= std::numeric_limits<uint16_t>::max()) {
        *p++ = static_cast<uint8_t>(initial | 25);
        *p++ = static_cast<uint8_t>(value >> 8);
        *p++ = static_cast<uint8_t>(value);
        return p;
    }
    if (value <= std::numeric_limits<uint32_t>::max()) {
        *p++ = static_cast<uint8_t>(initial | 26);
        *p++ = static_cast<uint8_t>(value >> 24);
        *p++ = static_cast<uint8_t>(value >> 16);
        *p++ = static_cast<uint8_t>(value >> 8);
        *p++ = static_cast<uint8_t>(value);
        return p;
    }
    *p++ = static_cast<uint8_t>(initial | 27);
    *p++ = static_cast<uint8_t>(value >> 56);
    *p++ = static_cast<uint8_t>(value >> 48);
    *p++ = static_cast<uint8_t>(value >> 40);
    *p++ = static_cast<uint8_t>(value >> 32);
    *p++ = static_cast<uint8_t>(value >> 24);
    *p++ = static_cast<uint8_t>(value >> 16);
    *p++ = static_cast<uint8_t>(value >> 8);
    *p++ = static_cast<uint8_t>(value);
    return p;
}

uint8_t* WriteCborBytes(uint8_t* p, std::span<const uint8_t> value) {
    p = WriteCborTypeAndLength(p, 2, static_cast<uint64_t>(value.size()));
    if (!value.empty()) {
        std::memcpy(p, value.data(), value.size());
        p += value.size();
    }
    return p;
}

uint8_t* WriteCborText(uint8_t* p, std::string_view value) {
    p = WriteCborTypeAndLength(p, 3, static_cast<uint64_t>(value.size()));
    if (!value.empty()) {
        std::memcpy(p, value.data(), value.size());
        p += value.size();
    }
    return p;
}

class CborVllmCodec final : public VllmValueCodec {
   public:
    void EncodeSeed(std::string_view seed,
                    std::vector<uint8_t>* out) const override {
        out->resize(9 + seed.size());
        uint8_t* p = WriteCborText(out->data(), seed);
        out->resize(static_cast<size_t>(p - out->data()));
    }

    void EncodeBlock(const VllmBlockValues& values,
                     std::vector<uint8_t>* out) const override {
        const bool has_lora = values.lora_name != nullptr;
        const bool has_salt = values.cache_salt != nullptr;
        size_t extras_max = 1;
        if (has_lora || has_salt) {
            if (values.tagged_extra_keys) {
                extras_max = 2 + (1 + kCacheSaltTag.size()) +
                             (9 + values.cache_salt->size());
            } else {
                extras_max = 1 + (has_lora ? 9 + values.lora_name->size() : 0) +
                             (has_salt ? 9 + values.cache_salt->size() : 0);
            }
        }
        // Every signed int32 encodes in at most 5 CBOR bytes.
        const size_t max_bytes = 1 + (9 + values.parent_digest.size()) +
                                 (9 + values.token_ids.size() * 5) +
                                 extras_max +
                                 (9 + values.lookahead_token_ids.size() * 5);
        out->resize(max_bytes);
        uint8_t* p = out->data();
        *p++ = static_cast<uint8_t>((4U << 5) | 3U);
        p = WriteCborBytes(p, values.parent_digest);
        p = WriteCborTypeAndLength(
            p, 4, static_cast<uint64_t>(values.token_ids.size()));

        for (const int32_t token : values.token_ids) {
            uint32_t value;
            uint8_t base;
            if (token >= 0) {
                value = static_cast<uint32_t>(token);
                base = 0x00U;
            } else {
                value = static_cast<uint32_t>(-1 - static_cast<int64_t>(token));
                base = 0x20U;
            }
            if (value < 24U) {
                *p++ = static_cast<uint8_t>(base | value);
            } else if (value <= 0xffU) {
                *p++ = static_cast<uint8_t>(base | 24U);
                *p++ = static_cast<uint8_t>(value);
            } else if (value <= 0xffffU) {
                *p++ = static_cast<uint8_t>(base | 25U);
                *p++ = static_cast<uint8_t>(value >> 8);
                *p++ = static_cast<uint8_t>(value);
            } else {
                *p++ = static_cast<uint8_t>(base | 26U);
                *p++ = static_cast<uint8_t>(value >> 24);
                *p++ = static_cast<uint8_t>(value >> 16);
                *p++ = static_cast<uint8_t>(value >> 8);
                *p++ = static_cast<uint8_t>(value);
            }
        }

        const auto lookahead = values.lookahead_token_ids;
        if (!lookahead.empty()) {
            p = WriteCborTypeAndLength(p, 4, 1 + lookahead.size());
        }
        if (!has_lora && !has_salt) {
            *p++ = 0xf6U;
        } else if (values.tagged_extra_keys) {
            // [["cache_salt", salt]]: cbor2 encodes tuples as arrays.
            *p++ = static_cast<uint8_t>((4U << 5) | 1U);
            *p++ = static_cast<uint8_t>((4U << 5) | 2U);
            p = WriteCborText(p, kCacheSaltTag);
            p = WriteCborText(p, *values.cache_salt);
        } else {
            *p++ = static_cast<uint8_t>((4U << 5) |
                                        (static_cast<size_t>(has_lora) +
                                         static_cast<size_t>(has_salt)));
            if (has_lora) {
                p = WriteCborText(p, *values.lora_name);
            }
            if (has_salt) {
                p = WriteCborText(p, *values.cache_salt);
            }
        }
        for (const int64_t token : lookahead) {
            p = token >= 0 ? WriteCborTypeAndLength(p, 0, token)
                           : WriteCborTypeAndLength(p, 1, -1 - token);
        }
        out->resize(static_cast<size_t>(p - out->data()));
    }
};

// ---------------------------------------------------------------------------
// CPython Pickle protocol-5 codec (sha256)
//
// Restricted encoder for the value types the Conductor query contract can
// express: UTF-8 seed strings, full parent bytes, signed int32 token IDs,
// None, tuple containers, and LoRA/cache-salt strings.  It reproduces the
// CPython pickler byte-for-byte for those shapes:
//   * \x80\x05 protocol header and protocol-4+ framing (frames committed at
//     the start of every object save once the pending frame reaches 64 KiB,
//     and one final forced frame before/around STOP);
//   * SHORT_BINUNICODE/BINUNICODE/BINUNICODE8 and SHORT_BINBYTES/BINBYTES/
//     BINBYTES8 length thresholds;
//   * BININT1/BININT2/BININT integer thresholds;
//   * EMPTY_TUPLE/TUPLE1/TUPLE2/TUPLE3/MARK+TUPLE arity opcodes;
//   * MEMOIZE markers after every non-empty bytes/str/tuple object;
//   * the \x2e STOP terminator inside the final frame.
//
// Values are always emitted fresh (no BINGET back-references).  That matches
// CPython whenever the memoized objects are distinct, which is the only case
// the Conductor contract can produce; Python object-identity aliasing between
// equal strings is an explicitly unsupported shape, as are multimodal and
// prompt-embedding extra-key object graphs.
// ---------------------------------------------------------------------------

constexpr uint8_t kPickleMark = 0x28;             // MARK
constexpr uint8_t kPickleStop = 0x2e;             // STOP
constexpr uint8_t kPickleEmptyTuple = 0x29;       // EMPTY_TUPLE
constexpr uint8_t kPickleBinbytes = 0x42;         // BINBYTES
constexpr uint8_t kPickleShortBinbytes = 0x43;    // SHORT_BINBYTES
constexpr uint8_t kPickleBinint = 0x4a;           // BININT
constexpr uint8_t kPickleBinint1 = 0x4b;          // BININT1
constexpr uint8_t kPickleBinint2 = 0x4d;          // BININT2
constexpr uint8_t kPickleNone = 0x4e;             // NONE
constexpr uint8_t kPickleBinunicode = 0x58;       // BINUNICODE
constexpr uint8_t kPickleTuple = 0x74;            // TUPLE
constexpr uint8_t kPickleProto = 0x80;            // PROTO
constexpr uint8_t kPickleTuple1 = 0x85;           // TUPLE1
constexpr uint8_t kPickleTuple2 = 0x86;           // TUPLE2
constexpr uint8_t kPickleTuple3 = 0x87;           // TUPLE3
constexpr uint8_t kPickleShortBinunicode = 0x8c;  // SHORT_BINUNICODE
constexpr uint8_t kPickleBinunicode8 = 0x8d;      // BINUNICODE8
constexpr uint8_t kPickleBinbytes8 = 0x8e;        // BINBYTES8
constexpr uint8_t kPickleMemoize = 0x94;          // MEMOIZE
constexpr uint8_t kPickleFrame = 0x95;            // FRAME
constexpr uint8_t kPickleProtocol5 = 0x05;

// CPython _Framer._FRAME_SIZE_TARGET: a pending frame is committed before the
// next object save once it reaches this size.
constexpr size_t kPickleFrameTarget = 64 * 1024;

// Emulates CPython's protocol-4+ _Framer: object bytes accumulate in
// frame_bytes_; Checkpoint() flushes a full frame at the start of each object
// save, and Finish() emits the final forced frame.
class PickleStream {
   public:
    // Bytes written before framing starts (the protocol header).
    void WriteRaw(uint8_t value) { out_.push_back(value); }

    void Write(uint8_t value) { frame_.push_back(value); }

    void Write(std::span<const uint8_t> bytes) {
        frame_.insert(frame_.end(), bytes.begin(), bytes.end());
    }

    // Mirrors _Framer.commit_frame() at the start of Pickler.save().
    void Checkpoint() {
        if (frame_.size() >= kPickleFrameTarget) {
            FlushFrame();
        }
    }

    // Mirrors _Framer.write_large_bytes: the current frame is force-committed
    // and the large payload is written with its length header but without a
    // frame opcode.  `header` is the already-packed little-endian length.
    void WriteLargePayload(uint8_t opcode, std::span<const uint8_t> header,
                           std::span<const uint8_t> payload) {
        FlushFrame();
        out_.push_back(opcode);
        out_.insert(out_.end(), header.begin(), header.end());
        out_.insert(out_.end(), payload.begin(), payload.end());
    }

    // Mirrors _Framer.end_framing(): force-commit whatever remains.
    void Finish() { FlushFrame(); }

    const std::vector<uint8_t>& bytes() const { return out_; }

   private:
    void FlushFrame() {
        if (frame_.empty()) {
            return;
        }
        out_.push_back(kPickleFrame);
        AppendLittleEndian(static_cast<uint64_t>(frame_.size()), &out_);
        out_.insert(out_.end(), frame_.begin(), frame_.end());
        frame_.clear();
    }

    static void AppendLittleEndian(uint64_t value, std::vector<uint8_t>* out) {
        for (int shift = 0; shift < 64; shift += 8) {
            out->push_back(static_cast<uint8_t>(value >> shift));
        }
    }

    std::vector<uint8_t> out_;
    std::vector<uint8_t> frame_;
};

void PickleAppendLittleEndian(uint64_t value, size_t byte_count,
                              std::vector<uint8_t>* out) {
    for (size_t index = 0; index < byte_count; ++index) {
        out->push_back(static_cast<uint8_t>(value >> (index * 8)));
    }
}

void PickleEncodeBytes(std::span<const uint8_t> value, PickleStream* stream) {
    const uint64_t length = value.size();
    if (length <= 0xffU) {
        stream->Write(kPickleShortBinbytes);
        stream->Write(static_cast<uint8_t>(length));
        stream->Write(value);
    } else if (length > std::numeric_limits<uint32_t>::max()) {
        std::vector<uint8_t> header;
        PickleAppendLittleEndian(length, 8, &header);
        stream->WriteLargePayload(kPickleBinbytes8, header, value);
    } else if (length >= kPickleFrameTarget) {
        std::vector<uint8_t> header;
        PickleAppendLittleEndian(length, 4, &header);
        stream->WriteLargePayload(kPickleBinbytes, header, value);
    } else {
        stream->Write(kPickleBinbytes);
        for (int shift = 0; shift < 32; shift += 8) {
            stream->Write(static_cast<uint8_t>(length >> shift));
        }
        stream->Write(value);
    }
    stream->Write(kPickleMemoize);
}

void PickleEncodeString(std::string_view value, PickleStream* stream) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(value.data());
    const std::span<const uint8_t> encoded(bytes, value.size());
    const uint64_t length = encoded.size();
    if (length <= 0xffU) {
        stream->Write(kPickleShortBinunicode);
        stream->Write(static_cast<uint8_t>(length));
        stream->Write(encoded);
    } else if (length > std::numeric_limits<uint32_t>::max()) {
        std::vector<uint8_t> header;
        PickleAppendLittleEndian(length, 8, &header);
        stream->WriteLargePayload(kPickleBinunicode8, header, encoded);
    } else if (length >= kPickleFrameTarget) {
        std::vector<uint8_t> header;
        PickleAppendLittleEndian(length, 4, &header);
        stream->WriteLargePayload(kPickleBinunicode, header, encoded);
    } else {
        stream->Write(kPickleBinunicode);
        for (int shift = 0; shift < 32; shift += 8) {
            stream->Write(static_cast<uint8_t>(length >> shift));
        }
        stream->Write(encoded);
    }
    stream->Write(kPickleMemoize);
}

uint8_t* WritePickleInt(uint8_t* p, int32_t value) {
    if (value >= 0 && value <= 0xff) {
        *p++ = kPickleBinint1;
        *p++ = static_cast<uint8_t>(value);
        return p;
    }
    if (value >= 0 && value <= 0xffff) {
        *p++ = kPickleBinint2;
        const uint16_t narrow = static_cast<uint16_t>(value);
        *p++ = static_cast<uint8_t>(narrow);
        *p++ = static_cast<uint8_t>(narrow >> 8);
        return p;
    }
    *p++ = kPickleBinint;
    const uint32_t bits = static_cast<uint32_t>(value);
    *p++ = static_cast<uint8_t>(bits);
    *p++ = static_cast<uint8_t>(bits >> 8);
    *p++ = static_cast<uint8_t>(bits >> 16);
    *p++ = static_cast<uint8_t>(bits >> 24);
    return p;
}

uint8_t PickleTupleOpcode(size_t arity) {
    switch (arity) {
        case 1:
            return kPickleTuple1;
        case 2:
            return kPickleTuple2;
        case 3:
            return kPickleTuple3;
        default:
            return kPickleTuple;
    }
}

void PickleEncodeInt(int32_t value, PickleStream* stream) {
    uint8_t buf[5];
    uint8_t* end = WritePickleInt(buf, value);
    stream->Write(
        std::span<const uint8_t>(buf, static_cast<size_t>(end - buf)));
}

// Encodes the token tuple: per-element save checkpoints, the CPython tuple
// arity opcodes, and the trailing MEMOIZE marker for non-empty tuples.
void PickleEncodeTokenTuple(std::span<const int32_t> tokens,
                            PickleStream* stream) {
    if (tokens.empty()) {
        stream->Write(kPickleEmptyTuple);
        return;
    }
    if (tokens.size() > 3) {
        stream->Write(kPickleMark);
    }
    for (const int32_t token : tokens) {
        stream->Checkpoint();
        PickleEncodeInt(token, stream);
    }
    stream->Write(PickleTupleOpcode(tokens.size()));
    stream->Write(kPickleMemoize);
}

// Encodes the extra keys: Python None when there are none, otherwise the
// (LoRA, salt) string tuple in vLLM's ordering, or for tagged values the
// ((tag, salt),) tuple of tuples.  The caller must have executed the
// save-entry checkpoint for this value already.
void PickleEncodeExtraKeys(const VllmBlockValues& values,
                           PickleStream* stream) {
    const bool has_lora = values.lora_name != nullptr;
    const bool has_salt = values.cache_salt != nullptr;
    if (!has_lora && !has_salt) {
        stream->Write(kPickleNone);
        return;
    }
    if (values.tagged_extra_keys) {
        // Outer 1-tuple holding the inner ("cache_salt", salt) 2-tuple; each
        // nested save() starts with a frame checkpoint.
        stream->Checkpoint();  // save(("cache_salt", salt))
        stream->Checkpoint();  // save("cache_salt")
        PickleEncodeString(kCacheSaltTag, stream);
        stream->Checkpoint();  // save(salt)
        PickleEncodeString(*values.cache_salt, stream);
        stream->Write(kPickleTuple2);
        stream->Write(kPickleMemoize);
        stream->Write(kPickleTuple1);
        stream->Write(kPickleMemoize);
        return;
    }
    if (has_lora) {
        stream->Checkpoint();
        PickleEncodeString(*values.lora_name, stream);
    }
    if (has_salt) {
        stream->Checkpoint();
        PickleEncodeString(*values.cache_salt, stream);
    }
    stream->Write(has_lora && has_salt ? kPickleTuple2 : kPickleTuple1);
    stream->Write(kPickleMemoize);
}

// Encodes the extras slot: the extra keys, or the (extra keys, token, ...)
// tuple with lookahead tokens.  Same checkpoint contract as above.
void PickleEncodeExtras(const VllmBlockValues& values, PickleStream* stream) {
    const auto lookahead = values.lookahead_token_ids;
    if (lookahead.empty()) {
        PickleEncodeExtraKeys(values, stream);
        return;
    }
    if (1 + lookahead.size() > 3) {
        stream->Write(kPickleMark);
    }
    stream->Checkpoint();
    PickleEncodeExtraKeys(values, stream);
    for (const int32_t token : lookahead) {
        stream->Checkpoint();
        PickleEncodeInt(token, stream);
    }
    stream->Write(PickleTupleOpcode(1 + lookahead.size()));
    stream->Write(kPickleMemoize);
}

uint8_t* WritePickleShortOrMidString(uint8_t* p, std::string_view value) {
    const size_t len = value.size();
    if (len <= 0xffU) {
        *p++ = kPickleShortBinunicode;
        *p++ = static_cast<uint8_t>(len);
    } else {
        *p++ = kPickleBinunicode;
        const uint32_t len32 = static_cast<uint32_t>(len);
        *p++ = static_cast<uint8_t>(len32);
        *p++ = static_cast<uint8_t>(len32 >> 8);
        *p++ = static_cast<uint8_t>(len32 >> 16);
        *p++ = static_cast<uint8_t>(len32 >> 24);
    }
    if (len > 0) {
        std::memcpy(p, value.data(), len);
        p += len;
    }
    *p++ = kPickleMemoize;
    return p;
}

class PickleVllmCodec final : public VllmValueCodec {
   public:
    void EncodeSeed(std::string_view seed,
                    std::vector<uint8_t>* out) const override {
        PickleStream stream;
        stream.WriteRaw(kPickleProto);
        stream.WriteRaw(kPickleProtocol5);
        stream.Checkpoint();
        PickleEncodeString(seed, &stream);
        stream.Write(kPickleStop);
        stream.Finish();
        *out = stream.bytes();
    }

    void EncodeBlock(const VllmBlockValues& values,
                     std::vector<uint8_t>* out) const override {
        const bool has_lora = values.lora_name != nullptr;
        const bool has_salt = values.cache_salt != nullptr;
        const size_t lora_len = has_lora ? values.lora_name->size() : 0;
        const size_t salt_len = has_salt ? values.cache_salt->size() : 0;
        const auto lookahead = values.lookahead_token_ids;

        // Fast single-frame path: when the worst-case frame body stays strictly
        // below CPython's 64 KiB frame target and no string triggers
        // WriteLargePayload, protocol-5 emits exactly one FRAME header followed
        // by the payload. Writing directly into `out` eliminates all per-block
        // PickleStream allocations and double copies.
        const bool small_fields = values.parent_digest.size() <= 0xffU &&
                                  lora_len < kPickleFrameTarget &&
                                  salt_len < kPickleFrameTarget &&
                                  values.token_ids.size() <= 12000;
        if (small_fields) {
            size_t extras_max = 1;
            if (has_lora || has_salt) {
                if (values.tagged_extra_keys) {
                    extras_max =
                        (3 + kCacheSaltTag.size()) + (6 + salt_len) + 4;
                } else {
                    extras_max = (has_lora ? 6 + lora_len : 0) +
                                 (has_salt ? 6 + salt_len : 0) + 2;
                }
            }
            const size_t max_frame = (3 + values.parent_digest.size()) +
                                     (3 + values.token_ids.size() * 5) +
                                     extras_max + (3 + lookahead.size() * 5) +
                                     3;
            if (max_frame < kPickleFrameTarget) {
                out->resize(11 + max_frame);
                uint8_t* const base = out->data();
                base[0] = kPickleProto;
                base[1] = kPickleProtocol5;
                base[2] = kPickleFrame;
                uint8_t* p = base + 11;

                // Parent bytes (<= 255 bytes -> SHORT_BINBYTES + MEMOIZE).
                *p++ = kPickleShortBinbytes;
                *p++ = static_cast<uint8_t>(values.parent_digest.size());
                if (!values.parent_digest.empty()) {
                    std::memcpy(p, values.parent_digest.data(),
                                values.parent_digest.size());
                    p += values.parent_digest.size();
                }
                *p++ = kPickleMemoize;

                // Token tuple.
                const auto tokens = values.token_ids;
                if (tokens.empty()) {
                    *p++ = kPickleEmptyTuple;
                } else {
                    if (tokens.size() > 3) {
                        *p++ = kPickleMark;
                    }
                    for (const int32_t token : tokens) {
                        p = WritePickleInt(p, token);
                    }
                    *p++ = PickleTupleOpcode(tokens.size());
                    *p++ = kPickleMemoize;
                }

                // Extras slot.
                if (1 + lookahead.size() > 3) {
                    *p++ = kPickleMark;
                }
                if (!has_lora && !has_salt) {
                    *p++ = kPickleNone;
                } else if (values.tagged_extra_keys) {
                    p = WritePickleShortOrMidString(p, kCacheSaltTag);
                    p = WritePickleShortOrMidString(p, *values.cache_salt);
                    *p++ = kPickleTuple2;
                    *p++ = kPickleMemoize;
                    *p++ = kPickleTuple1;
                    *p++ = kPickleMemoize;
                } else {
                    if (has_lora) {
                        p = WritePickleShortOrMidString(p, *values.lora_name);
                    }
                    if (has_salt) {
                        p = WritePickleShortOrMidString(p, *values.cache_salt);
                    }
                    *p++ = has_lora && has_salt ? kPickleTuple2 : kPickleTuple1;
                    *p++ = kPickleMemoize;
                }
                if (!lookahead.empty()) {
                    for (const int32_t token : lookahead) {
                        p = WritePickleInt(p, token);
                    }
                    *p++ = PickleTupleOpcode(1 + lookahead.size());
                    *p++ = kPickleMemoize;
                }

                // Outer (parent, tokens, extras) tuple + STOP.
                *p++ = kPickleTuple3;
                *p++ = kPickleMemoize;
                *p++ = kPickleStop;

                const uint64_t frame_len =
                    static_cast<uint64_t>(p - (base + 11));
                for (int i = 0; i < 8; ++i) {
                    base[3 + i] = static_cast<uint8_t>(frame_len >> (i * 8));
                }
                out->resize(static_cast<size_t>(p - base));
                return;
            }
        }

        PickleStream stream;
        stream.WriteRaw(kPickleProto);
        stream.WriteRaw(kPickleProtocol5);

        // Outer (parent, tokens, extras) tuple: TUPLE3.  Each Checkpoint()
        // mirrors Pickler.save() entry for the corresponding value.
        stream.Checkpoint();  // save((parent, tokens, extras))
        stream.Checkpoint();  // save(parent bytes)
        PickleEncodeBytes(values.parent_digest, &stream);
        stream.Checkpoint();  // save(token tuple)
        PickleEncodeTokenTuple(values.token_ids, &stream);
        stream.Checkpoint();  // save(extras)
        PickleEncodeExtras(values, &stream);
        stream.Write(kPickleTuple3);
        stream.Write(kPickleMemoize);

        stream.Write(kPickleStop);
        stream.Finish();
        *out = stream.bytes();
    }
};

const VllmValueCodec* CodecForAlgorithm(std::string_view algorithm) {
    static const CborVllmCodec kCborCodec;
    static const PickleVllmCodec kPickleCodec;
    if (algorithm == "sha256_cbor") {
        return &kCborCodec;
    }
    if (algorithm == "sha256") {
        return &kPickleCodec;
    }
    return nullptr;
}

bool IsContinuationByte(uint8_t value) { return (value & 0xc0U) == 0x80U; }

bool IsValidUtf8(std::string_view value) {
    const auto* bytes = reinterpret_cast<const uint8_t*>(value.data());
    size_t index = 0;
    while (index < value.size()) {
        const uint8_t first = bytes[index];
        if (first <= 0x7fU) {
            ++index;
            continue;
        }

        if (first >= 0xc2U && first <= 0xdfU) {
            if (index + 1 >= value.size() ||
                !IsContinuationByte(bytes[index + 1])) {
                return false;
            }
            index += 2;
            continue;
        }

        if (first >= 0xe0U && first <= 0xefU) {
            if (index + 2 >= value.size() ||
                !IsContinuationByte(bytes[index + 1]) ||
                !IsContinuationByte(bytes[index + 2])) {
                return false;
            }
            if ((first == 0xe0U && bytes[index + 1] < 0xa0U) ||
                (first == 0xedU && bytes[index + 1] > 0x9fU)) {
                return false;
            }
            index += 3;
            continue;
        }

        if (first >= 0xf0U && first <= 0xf4U) {
            if (index + 3 >= value.size() ||
                !IsContinuationByte(bytes[index + 1]) ||
                !IsContinuationByte(bytes[index + 2]) ||
                !IsContinuationByte(bytes[index + 3])) {
                return false;
            }
            if ((first == 0xf0U && bytes[index + 1] < 0x90U) ||
                (first == 0xf4U && bytes[index + 1] > 0x8fU)) {
                return false;
            }
            index += 4;
            continue;
        }

        return false;
    }
    return true;
}

#if CONDUCTOR_HAS_LOWLEVEL_SHA256

std::string Sha256(std::span<const uint8_t> input,
                   std::array<uint8_t, kSha256DigestSize>* digest) {
    SHA256_CTX context;
    if (SHA256_Init(&context) != 1 ||
        SHA256_Update(&context, input.data(), input.size()) != 1 ||
        SHA256_Final(digest->data(), &context) != 1) {
        return "OpenSSL SHA-256 computation failed";
    }
    return "";
}

std::string Sha256TwoPart(std::span<const uint8_t> part1,
                          std::span<const uint8_t> part2,
                          std::array<uint8_t, kSha256DigestSize>* digest) {
    SHA256_CTX context;
    if (SHA256_Init(&context) != 1 ||
        (!part1.empty() &&
         SHA256_Update(&context, part1.data(), part1.size()) != 1) ||
        (!part2.empty() &&
         SHA256_Update(&context, part2.data(), part2.size()) != 1) ||
        SHA256_Final(digest->data(), &context) != 1) {
        return "OpenSSL SHA-256 computation failed";
    }
    return "";
}

#else  // EVP backend: no-deprecated builds and FIPS-forced configurations.

std::string Sha256(std::span<const uint8_t> input,
                   std::array<uint8_t, kSha256DigestSize>* digest) {
    using EvpContext = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    EvpContext context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!context ||
        EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1 ||
        EVP_DigestUpdate(context.get(), input.data(), input.size()) != 1) {
        return "OpenSSL EVP SHA-256 initialization failed";
    }

    unsigned int digest_size = 0;
    if (EVP_DigestFinal_ex(context.get(), digest->data(), &digest_size) != 1 ||
        digest_size != digest->size()) {
        return "OpenSSL EVP SHA-256 finalization failed";
    }
    return "";
}

// Same as Sha256 but reuses a caller-owned context across invocations,
// avoiding an EVP_MD_CTX allocation per hashed block in long hash chains.
std::string Sha256Reuse(EVP_MD_CTX* context, std::span<const uint8_t> input,
                        std::array<uint8_t, kSha256DigestSize>* digest) {
    if (EVP_MD_CTX_reset(context) != 1 ||
        EVP_DigestInit_ex(context, EVP_sha256(), nullptr) != 1 ||
        EVP_DigestUpdate(context, input.data(), input.size()) != 1) {
        return "OpenSSL EVP SHA-256 initialization failed";
    }

    unsigned int digest_size = 0;
    if (EVP_DigestFinal_ex(context, digest->data(), &digest_size) != 1 ||
        digest_size != digest->size()) {
        return "OpenSSL EVP SHA-256 finalization failed";
    }
    return "";
}

std::string Sha256TwoPartReuse(EVP_MD_CTX* context,
                               std::span<const uint8_t> part1,
                               std::span<const uint8_t> part2,
                               std::array<uint8_t, kSha256DigestSize>* digest) {
    if (EVP_MD_CTX_reset(context) != 1 ||
        EVP_DigestInit_ex(context, EVP_sha256(), nullptr) != 1 ||
        (!part1.empty() &&
         EVP_DigestUpdate(context, part1.data(), part1.size()) != 1) ||
        (!part2.empty() &&
         EVP_DigestUpdate(context, part2.data(), part2.size()) != 1)) {
        return "OpenSSL EVP SHA-256 initialization failed";
    }

    unsigned int digest_size = 0;
    if (EVP_DigestFinal_ex(context, digest->data(), &digest_size) != 1 ||
        digest_size != digest->size()) {
        return "OpenSSL EVP SHA-256 finalization failed";
    }
    return "";
}

#endif

int LowerHexValue(char value) {
    if (value >= '0' && value <= '9') {
        return value - '0';
    }
    if (value >= 'a' && value <= 'f') {
        return value - 'a' + 10;
    }
    return -1;
}

std::string ValidateProfileSelectors(std::string_view strategy,
                                     std::string_view algorithm,
                                     std::string_view index_projection,
                                     std::string* error_field = nullptr) {
    const auto reject = [&](const char* field, std::string message) {
        if (error_field != nullptr) *error_field = field;
        return message;
    };
    if (strategy != "vllm_v1" && strategy != "sglang" &&
        strategy != "sglang_bigram") {
        return reject("strategy",
                      "unsupported hash strategy: " + std::string(strategy));
    }
    if (strategy == "sglang" || strategy == "sglang_bigram") {
        if (algorithm != "sha256_raw") {
            return reject("algorithm", "unsupported SGLang hash algorithm: " +
                                           std::string(algorithm));
        }
        if (index_projection != "first64_be") {
            return reject("index_projection",
                          "unsupported SGLang index projection: " +
                              std::string(index_projection));
        }
        return "";
    }
    if (algorithm != "sha256" && algorithm != "sha256_cbor") {
        return reject("algorithm",
                      "unsupported hash algorithm: " + std::string(algorithm));
    }
    if (index_projection != "low64_be") {
        return reject("index_projection", "unsupported index projection: " +
                                              std::string(index_projection));
    }
    return "";
}

std::string ValidatePythonHashSeed(std::string_view seed) {
    if (!IsValidUtf8(seed)) {
        return "python_hash_seed must contain valid UTF-8";
    }
    // vLLM v0.29+ hashes with "vllm-none-hash" when PYTHONHASHSEED is unset
    // (kv_cache_utils.DEFAULT_NONE_HASH_SEED). Matched exactly, like "random".
    if (seed == "random" || seed == "vllm-none-hash") {
        return "";
    }
    if (seed.empty()) {
        return std::string(kInvalidSeedMessage);
    }

    // Accepts only bare ASCII decimal digits: the default options reject a
    // leading sign, surrounding whitespace, and trailing characters.  Parsing
    // into uint64 keeps the range check separate from the well-formedness
    // check, so a numeric seed past the uint32 ceiling reports the range
    // error.
    const auto value = TryParseInteger<uint64_t>(seed);
    if (!value.has_value()) {
        return std::string(kInvalidSeedMessage);
    }
    if (*value > kMaxPythonHashSeed) {
        return "python_hash_seed must be in range 0..4294967295";
    }
    return "";
}

std::string ValidateRootDigest(std::string_view root_digest) {
    if (root_digest.size() != kSha256DigestSize * 2) {
        return "root_digest must contain exactly 64 lowercase hex characters";
    }
    for (const char value : root_digest) {
        if (LowerHexValue(value) < 0) {
            return "root_digest must contain exactly 64 lowercase hex "
                   "characters";
        }
    }
    return "";
}

std::string ValidateResolvedHashProfileShape(const HashProfile& profile) {
    if (auto error = ValidateProfileSelectors(
            profile.strategy, profile.algorithm, profile.index_projection);
        !error.empty()) {
        return error;
    }
    if (profile.strategy == "vllm_v1") {
        if (auto error = ValidatePythonHashSeed(profile.python_hash_seed);
            !error.empty()) {
            return error;
        }
    }
    return ValidateRootDigest(profile.root_digest);
}

std::array<uint8_t, kSha256DigestSize> DecodeRootDigest(
    std::string_view root_digest) {
    std::array<uint8_t, kSha256DigestSize> result{};
    for (size_t index = 0; index < result.size(); ++index) {
        const int high = LowerHexValue(root_digest[index * 2]);
        const int low = LowerHexValue(root_digest[index * 2 + 1]);
        result[index] = static_cast<uint8_t>((high << 4) | low);
    }
    return result;
}

ProjectedPrefix ProjectDigest(
    const std::array<uint8_t, kSha256DigestSize>& digest) {
    uint64_t value = 0;
    for (size_t index = digest.size() - sizeof(value); index < digest.size();
         ++index) {
        value = (value << 8) | digest[index];
    }
    return ProjectedPrefix{value};
}

// Lazily-hashed vLLM v1 block chain. Hashing is incremental: block i is
// computed only when first requested via At(), and every block up to i is
// cached, so prefix-index walks that stall early never hash the tail.
class VllmV1HashChain final : public HashChain {
   public:
    VllmV1HashChain(const VllmValueCodec* codec, bool tagged_extra_keys,
                    size_t lookahead_tokens,
                    std::array<uint8_t, kSha256DigestSize> root_digest,
                    const ContextKey& context,
                    std::span<const int32_t> token_ids,
                    std::optional<std::string> cache_salt)
        : codec_(codec),
          // LoRA contexts keep the untagged shape (see VllmBlockValues).
          tagged_extra_keys_(tagged_extra_keys && context.lora_name.empty()),
          lookahead_tokens_(lookahead_tokens),
          parent_(std::move(root_digest)),
          lora_name_(context.lora_name),
          cache_salt_(std::move(cache_salt)),
          token_ids_(token_ids),
          block_size_(static_cast<size_t>(context.block_size)),
          block_count_((token_ids.size() -
                        std::min(token_ids.size(), lookahead_tokens)) /
                       block_size_) {
        // Reused across blocks: every codec overwrites the buffer at the start
        // of EncodeBlock, so reserving once keeps the chain on a single buffer.
        encoded_.reserve(64 + block_size_ * 6);
    }

    // Computes all blocks directly into `out` without duplicating into the
    // lazy deque cache.
    std::string ComputeAll(std::vector<HashBlock>* out) {
        if (!sticky_error_.empty()) {
            return sticky_error_;
        }
        if (block_count_ == 0) {
            return "";
        }
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
        if (!EnsureEvp()) {
            return sticky_error_;
        }
#endif
        out->reserve(block_count_);
        std::string error;
        for (size_t block_index = 0; block_index < block_count_;
             ++block_index) {
            HashBlock block;
            if (!ComputeBlock(block_index, &block, &error)) {
                out->clear();
                return error;
            }
            out->push_back(std::move(block));
        }
        return "";
    }

    // Validates inputs eagerly (same contract as Compute). Returns an empty
    // string on success.
    static std::string ValidateInputs(const ContextKey& context,
                                      std::optional<std::string> cache_salt) {
        if (context.block_size <= 0 ||
            static_cast<uint64_t>(context.block_size) >
                std::numeric_limits<size_t>::max()) {
            return "block_size must be a positive size_t value";
        }
        if (!IsValidUtf8(context.lora_name)) {
            return "lora_name must contain valid UTF-8";
        }
        if (cache_salt.has_value() && !IsValidUtf8(*cache_salt)) {
            return "cache_salt must contain valid UTF-8";
        }
        return "";
    }

    size_t BlockCount() const override { return block_count_; }

    size_t ComputedCount() const override { return computed_.size(); }

    const HashBlock* At(size_t index, std::string* error) override {
        if (index >= block_count_) {
            if (error != nullptr) {
                *error = "hash chain index out of range";
            }
            return nullptr;
        }
        if (!sticky_error_.empty()) {
            if (error != nullptr) {
                *error = sticky_error_;
            }
            return nullptr;
        }
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
        if (!EnsureEvp()) {
            if (error != nullptr) {
                *error = sticky_error_;
            }
            return nullptr;
        }
#endif
        while (computed_.size() <= index) {
            HashBlock block;
            if (!ComputeBlock(computed_.size(), &block, error)) {
                return nullptr;
            }
            computed_.push_back(std::move(block));
        }
        return &computed_[index];
    }

   private:
    bool ComputeBlock(size_t block_index, HashBlock* out, std::string* error) {
        const bool has_lora = !lora_name_.empty();
        const bool has_salt = block_index == 0 && cache_salt_.has_value() &&
                              !cache_salt_->empty();
        const VllmBlockValues values{
            .parent_digest = parent_,
            .token_ids =
                token_ids_.subspan(block_index * block_size_, block_size_),
            .lora_name = has_lora ? &lora_name_ : nullptr,
            .cache_salt = has_salt ? &*cache_salt_ : nullptr,
            .tagged_extra_keys = tagged_extra_keys_,
            .lookahead_token_ids = token_ids_.subspan(
                (block_index + 1) * block_size_, lookahead_tokens_),
        };

        codec_->EncodeBlock(values, &encoded_);

#if CONDUCTOR_HAS_LOWLEVEL_SHA256
        std::string hash_error = Sha256(encoded_, &out->digest);
#else
        std::string hash_error =
            Sha256Reuse(evp_.get(), encoded_, &out->digest);
#endif
        if (!hash_error.empty()) {
            sticky_error_ = std::move(hash_error);
            if (error != nullptr) {
                *error = sticky_error_;
            }
            return false;
        }
        out->projected = ProjectDigest(out->digest);
        parent_ = out->digest;
        return true;
    }

#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
    bool EnsureEvp() {
        if (evp_) {
            return true;
        }
        evp_ = EvpContext(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        if (!evp_) {
            sticky_error_ = "OpenSSL EVP MD context allocation failed";
            return false;
        }
        return true;
    }

    using EvpContext = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
#endif

    const VllmValueCodec* codec_;
    bool tagged_extra_keys_;
    size_t lookahead_tokens_;
    std::array<uint8_t, kSha256DigestSize> parent_;
    std::string lora_name_;
    std::optional<std::string> cache_salt_;
    std::span<const int32_t> token_ids_;
    size_t block_size_;
    size_t block_count_;
    // std::deque allocates lazily in fixed chunks and preserves pointer
    // stability for every HashBlock* returned by At() across subsequent calls.
    std::deque<HashBlock> computed_;
    std::vector<uint8_t> encoded_;
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
    EvpContext evp_{nullptr, EVP_MD_CTX_free};
#endif
    std::string sticky_error_;
};

class VllmV1HashStrategy final : public HashStrategy {
   public:
    VllmV1HashStrategy(const VllmValueCodec* codec, bool tagged_extra_keys,
                       size_t lookahead_tokens,
                       std::array<uint8_t, kSha256DigestSize> root_digest)
        : codec_(codec),
          tagged_extra_keys_(tagged_extra_keys),
          lookahead_tokens_(lookahead_tokens),
          root_digest_(std::move(root_digest)) {}

    std::string Compute(const ContextKey& context,
                        std::span<const int32_t> token_ids,
                        std::optional<std::string> cache_salt,
                        std::vector<HashBlock>* out) const override {
        if (out == nullptr) {
            return "hash output must not be null";
        }
        out->clear();

        if (std::string validation_error =
                VllmV1HashChain::ValidateInputs(context, cache_salt);
            !validation_error.empty()) {
            return validation_error;
        }
        VllmV1HashChain chain(codec_, tagged_extra_keys_, lookahead_tokens_,
                              root_digest_, context, token_ids,
                              std::move(cache_salt));
        return chain.ComputeAll(out);
    }

    std::unique_ptr<HashChain> CreateChain(
        const ContextKey& context, std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt,
        std::string* error) const override {
        if (std::string validation_error =
                VllmV1HashChain::ValidateInputs(context, cache_salt);
            !validation_error.empty()) {
            if (error != nullptr) {
                *error = std::move(validation_error);
            }
            return nullptr;
        }
        return std::make_unique<VllmV1HashChain>(
            codec_, tagged_extra_keys_, lookahead_tokens_, root_digest_,
            context, token_ids, std::move(cache_salt));
    }

   private:
    const VllmValueCodec* codec_;
    bool tagged_extra_keys_;
    size_t lookahead_tokens_;
    std::array<uint8_t, kSha256DigestSize> root_digest_;
};

ProjectedPrefix ProjectSglangDigest(
    const std::array<uint8_t, kSha256DigestSize>& digest) {
    uint64_t value = 0;
    for (size_t index = 0; index < sizeof(value); ++index) {
        value = (value << 8) | digest[index];
    }
    return ProjectedPrefix{value};
}

std::string SglangNamespaceSeed(std::string_view tag,
                                const std::optional<std::string>& key,
                                const std::optional<std::string>& salt,
                                std::optional<std::array<uint8_t, 32>>* seed) {
    seed->reset();
    if (!key && !salt) return "";
    std::vector<uint8_t> input(tag.begin(), tag.end());
    for (const auto* part : {&key, &salt}) {
        input.push_back(part->has_value() ? 1 : 0);
        if (!*part) continue;
        const uint64_t size = part->value().size();
        for (unsigned shift = 0; shift < 64; shift += 8)
            input.push_back(static_cast<uint8_t>(size >> shift));
        input.insert(input.end(), part->value().begin(), part->value().end());
    }
    std::array<uint8_t, 32> digest;
    if (auto error = Sha256(input, &digest); !error.empty()) return error;
    *seed = digest;
    return "";
}

class SglangHashChain final : public HashChain {
   public:
    SglangHashChain(
        const ContextKey& context, std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt, bool bigram,
        std::optional<std::array<uint8_t, 32>> initial_parent = std::nullopt,
        std::optional<std::array<uint8_t, 32>> event_seed = std::nullopt)
        : token_ids_(token_ids),
          block_size_(static_cast<size_t>(context.block_size)),
          block_count_(
              bigram ? (token_ids.size() < 2
                            ? 0
                            : (token_ids.size() - 1) / block_size_ +
                                  ((token_ids.size() - 1) % block_size_ != 0))
                     : token_ids.size() / block_size_ +
                           (token_ids.size() % block_size_ != 0)),
          bigram_(bigram),
          cache_salt_(std::move(cache_salt)),
          event_seed_(std::move(event_seed)) {
        if (initial_parent) {
            parent_ = *initial_parent;
            has_parent_ = true;
        } else if (cache_salt_.has_value()) {
            std::vector<uint8_t> root_input;
            constexpr std::string_view kSaltPrefix("sglang-cache-salt-v1\0",
                                                   21);
            root_input.insert(root_input.end(), kSaltPrefix.begin(),
                              kSaltPrefix.end());
            root_input.insert(root_input.end(), cache_salt_->begin(),
                              cache_salt_->end());
            if (std::string error = Sha256(root_input, &parent_);
                !error.empty()) {
                sticky_error_ = std::move(error);
            } else {
                has_parent_ = true;
            }
        }
    }

    static std::string ValidateInputs(const ContextKey& context,
                                      std::optional<std::string> cache_salt,
                                      std::span<const int32_t> token_ids) {
        if (context.block_size <= 0 ||
            static_cast<uint64_t>(context.block_size) >
                std::numeric_limits<size_t>::max()) {
            return "block_size must be a positive size_t value";
        }
        if (cache_salt.has_value() && !IsValidUtf8(*cache_salt)) {
            return "cache_salt must contain valid UTF-8";
        }
        for (int32_t token : token_ids) {
            if (token < 0) {
                return "SGLang token_ids must be non-negative";
            }
        }
        return "";
    }

    size_t BlockCount() const override { return block_count_; }
    size_t ComputedCount() const override { return computed_.size(); }

    std::string ComputeAll(std::vector<HashBlock>* out) {
        if (!sticky_error_.empty()) {
            return sticky_error_;
        }
        if (block_count_ == 0) {
            return "";
        }
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
        if (!EnsureEvp()) {
            return sticky_error_;
        }
#endif
        out->reserve(block_count_);
        std::string error;
        for (size_t block_index = 0; block_index < block_count_;
             ++block_index) {
            HashBlock block;
            if (!ComputeBlock(block_index, &block, &error)) {
                out->clear();
                return error;
            }
            out->push_back(std::move(block));
        }
        return "";
    }

    const HashBlock* At(size_t index, std::string* error) override {
        if (index >= block_count_) {
            if (error != nullptr) *error = "hash chain index out of range";
            return nullptr;
        }
        if (!sticky_error_.empty()) {
            if (error != nullptr) *error = sticky_error_;
            return nullptr;
        }
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
        if (!EnsureEvp()) {
            if (error != nullptr) *error = sticky_error_;
            return nullptr;
        }
#endif
        while (computed_.size() <= index) {
            HashBlock hashed;
            if (!ComputeBlock(computed_.size(), &hashed, error)) {
                return nullptr;
            }
            computed_.push_back(std::move(hashed));
        }
        return &computed_[index];
    }

   private:
    bool ComputeBlock(size_t block_index, HashBlock* out, std::string* error) {
        const size_t logical_length =
            bigram_ ? token_ids_.size() - 1 : token_ids_.size();
        const size_t block_begin = block_index * block_size_;
        const size_t block_end =
            std::min(block_begin + block_size_, logical_length);
        const size_t count = block_end - block_begin;
        std::string hash_error;
        if constexpr (std::endian::native == std::endian::little) {
            if (!bigram_) {
                const std::span<const uint8_t> parent_part =
                    has_parent_ ? std::span<const uint8_t>(parent_)
                                : std::span<const uint8_t>{};
                const std::span<const uint8_t> token_part(
                    reinterpret_cast<const uint8_t*>(token_ids_.data() +
                                                     block_begin),
                    count * sizeof(int32_t));
#if CONDUCTOR_HAS_LOWLEVEL_SHA256
                hash_error =
                    Sha256TwoPart(parent_part, token_part, &out->digest);
#else
                hash_error = Sha256TwoPartReuse(evp_.get(), parent_part,
                                                token_part, &out->digest);
#endif
            } else {
                const size_t parent_size = has_parent_ ? parent_.size() : 0;
                encoded_.resize(parent_size + count * 8);
                if (has_parent_) {
                    std::memcpy(encoded_.data(), parent_.data(), parent_size);
                }
                uint8_t* output = encoded_.data() + parent_size;
                for (size_t token_index = block_begin; token_index < block_end;
                     ++token_index) {
                    const uint32_t pair[2] = {
                        static_cast<uint32_t>(token_ids_[token_index]),
                        static_cast<uint32_t>(token_ids_[token_index + 1])};
                    std::memcpy(output, pair, sizeof(pair));
                    output += sizeof(pair);
                }
#if CONDUCTOR_HAS_LOWLEVEL_SHA256
                hash_error = Sha256(encoded_, &out->digest);
#else
                hash_error = Sha256Reuse(evp_.get(), encoded_, &out->digest);
#endif
            }
        } else {
            const size_t parent_size = has_parent_ ? parent_.size() : 0;
            encoded_.resize(parent_size + count * (bigram_ ? 8 : 4));
            if (has_parent_) {
                std::copy(parent_.begin(), parent_.end(), encoded_.begin());
            }
            uint8_t* output = encoded_.data() + parent_size;
            for (size_t token_index = block_begin; token_index < block_end;
                 ++token_index) {
                const uint32_t value =
                    static_cast<uint32_t>(token_ids_[token_index]);
                *output++ = static_cast<uint8_t>(value);
                *output++ = static_cast<uint8_t>(value >> 8);
                *output++ = static_cast<uint8_t>(value >> 16);
                *output++ = static_cast<uint8_t>(value >> 24);
                if (bigram_) {
                    const uint32_t next_value =
                        static_cast<uint32_t>(token_ids_[token_index + 1]);
                    *output++ = static_cast<uint8_t>(next_value);
                    *output++ = static_cast<uint8_t>(next_value >> 8);
                    *output++ = static_cast<uint8_t>(next_value >> 16);
                    *output++ = static_cast<uint8_t>(next_value >> 24);
                }
            }
#if CONDUCTOR_HAS_LOWLEVEL_SHA256
            hash_error = Sha256(encoded_, &out->digest);
#else
            hash_error = Sha256Reuse(evp_.get(), encoded_, &out->digest);
#endif
        }
        if (!hash_error.empty()) {
            sticky_error_ = std::move(hash_error);
            if (error != nullptr) *error = sticky_error_;
            return false;
        }
        out->projected = ProjectSglangDigest(out->digest);
        parent_ = out->digest;
        has_parent_ = true;
        if (event_seed_) {
            // Event namespacing transforms the exported hash only. The
            // next block must still chain from the unmodified digest.
            std::array<uint8_t, 40> namespaced;
            std::copy(event_seed_->begin(), event_seed_->end(),
                      namespaced.begin());
            for (size_t byte = 0; byte < sizeof(uint64_t); ++byte)
                namespaced[32 + byte] = static_cast<uint8_t>(
                    out->projected.value >> (56 - byte * 8));
#if CONDUCTOR_HAS_LOWLEVEL_SHA256
            auto ns_error = Sha256(namespaced, &out->digest);
#else
            auto ns_error = Sha256Reuse(evp_.get(), namespaced, &out->digest);
#endif
            if (!ns_error.empty()) {
                sticky_error_ = std::move(ns_error);
                if (error != nullptr) *error = sticky_error_;
                return false;
            }
            out->projected = ProjectSglangDigest(out->digest);
        }
        return true;
    }

#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
    bool EnsureEvp() {
        if (evp_) {
            return true;
        }
        evp_ = EvpContext(EVP_MD_CTX_new(), EVP_MD_CTX_free);
        if (!evp_) {
            sticky_error_ = "OpenSSL EVP MD context allocation failed";
            return false;
        }
        return true;
    }

    using EvpContext = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
#endif

    std::span<const int32_t> token_ids_;
    size_t block_size_;
    size_t block_count_;
    bool bigram_;
    std::optional<std::string> cache_salt_;
    std::optional<std::array<uint8_t, 32>> event_seed_;
    std::array<uint8_t, kSha256DigestSize> parent_{};
    bool has_parent_ = false;
    // std::deque allocates lazily in fixed chunks and preserves pointer
    // stability for every HashBlock* returned by At() across subsequent calls.
    std::deque<HashBlock> computed_;
    std::vector<uint8_t> encoded_;
#if !CONDUCTOR_HAS_LOWLEVEL_SHA256
    EvpContext evp_{nullptr, EVP_MD_CTX_free};
#endif
    std::string sticky_error_;
};

class SglangHashStrategy final : public HashStrategy {
   public:
    SglangHashStrategy(bool bigram, HashDomain domain,
                       std::optional<std::string> extra_key)
        : bigram_(bigram), domain_(domain), extra_key_(std::move(extra_key)) {}

    std::string Compute(const ContextKey& context,
                        std::span<const int32_t> token_ids,
                        std::optional<std::string> cache_salt,
                        std::vector<HashBlock>* out) const override {
        if (out == nullptr) return "hash output must not be null";
        out->clear();
        std::string error;
        auto base_chain =
            CreateChain(context, token_ids, std::move(cache_salt), &error);
        if (!base_chain) return error;
        auto* chain = static_cast<SglangHashChain*>(base_chain.get());
        return chain->ComputeAll(out);
    }

    std::unique_ptr<HashChain> CreateChain(
        const ContextKey& context, std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt,
        std::string* error) const override {
        if (std::string validation =
                SglangHashChain::ValidateInputs(context, cache_salt, token_ids);
            !validation.empty()) {
            if (error != nullptr) *error = std::move(validation);
            return nullptr;
        }
        std::optional<std::array<uint8_t, 32>> root, event_seed;
        if (domain_ == HashDomain::kSglangStorage) {
            if (auto hash_error = SglangNamespaceSeed(
                    "sglang-cache-namespace-v1", extra_key_, cache_salt, &root);
                !hash_error.empty()) {
                if (error != nullptr) *error = std::move(hash_error);
                return nullptr;
            }
            cache_salt.reset();
        } else if (domain_ != HashDomain::kRaw) {
            const auto event_key =
                domain_ == HashDomain::kSglangEvent && context.lora_name.empty()
                    ? std::optional<std::string>{}
                    : extra_key_;
            if (auto hash_error = SglangNamespaceSeed(
                    "sglang-kv-event-namespace-v1", event_key,
                    domain_ == HashDomain::kSglangDynamo ? cache_salt
                                                         : std::nullopt,
                    &event_seed);
                !hash_error.empty()) {
                if (error != nullptr) *error = std::move(hash_error);
                return nullptr;
            }
        }
        return std::make_unique<SglangHashChain>(context, token_ids,
                                                 std::move(cache_salt), bigram_,
                                                 root, event_seed);
    }

   private:
    bool bigram_ = false;
    HashDomain domain_;
    std::optional<std::string> extra_key_;
};

}  // namespace

bool IsStrategyCompatibleWithPublisher(common::PublisherKind publisher_kind,
                                       std::string_view strategy) {
    switch (publisher_kind) {
        case common::PublisherKind::kVllm:
            return strategy == "vllm_v1";
        case common::PublisherKind::kSglang:
            return strategy == "sglang" || strategy == "sglang_bigram";
        case common::PublisherKind::kMooncake:
            return strategy == "vllm_v1" || strategy == "sglang" ||
                   strategy == "sglang_bigram";
    }
    return false;
}

std::string ResolveHashProfileForPublisher(
    common::PublisherKind publisher_kind,
    const common::HashProfileConfig& config, HashProfile* out,
    std::string* error_field) {
    if (error_field != nullptr) error_field->clear();
    if (out == nullptr) {
        return "resolved hash profile output must not be null";
    }
    *out = {};

    common::HashProfileConfig filled = config;

    // Level 1: infer strategy from publisher kind when omitted or empty.
    if (filled.strategy.empty()) {
        switch (publisher_kind) {
            case common::PublisherKind::kVllm:
                filled.strategy = "vllm_v1";
                break;
            case common::PublisherKind::kSglang:
                filled.strategy = "sglang";
                break;
            case common::PublisherKind::kMooncake:
                if (error_field != nullptr) *error_field = "strategy";
                return "strategy is required for Mooncake publisher";
            default:
                return "unsupported publisher kind";
        }
    } else if (filled.strategy != "vllm_v1" && filled.strategy != "sglang" &&
               filled.strategy != "sglang_bigram") {
        if (error_field != nullptr) *error_field = "strategy";
        return "unsupported hash strategy: " + filled.strategy;
    } else if (!IsStrategyCompatibleWithPublisher(publisher_kind,
                                                  filled.strategy)) {
        if (error_field != nullptr) *error_field = "strategy";
        return "hash strategy " + filled.strategy +
               " is incompatible with publisher " +
               std::string(common::PublisherKindName(publisher_kind));
    }

    // Level 2: fill omitted or empty subfields from the resolved strategy.
    if (filled.strategy == "vllm_v1") {
        if (filled.algorithm.empty()) filled.algorithm = "sha256";
        if (filled.index_projection.empty()) {
            filled.index_projection = "low64_be";
        }
        if (filled.python_hash_seed.empty()) {
            filled.python_hash_seed = "vllm-none-hash";
        }
    } else {
        if (filled.algorithm.empty()) filled.algorithm = "sha256_raw";
        if (filled.index_projection.empty()) {
            filled.index_projection = "first64_be";
        }
    }

    return ResolveHashProfile(filled, out, error_field);
}

std::string ResolveHashProfile(const common::HashProfileConfig& config,
                               HashProfile* out, std::string* error_field) {
    if (error_field != nullptr) error_field->clear();
    if (out == nullptr) {
        return "resolved hash profile output must not be null";
    }
    *out = {};

    if (auto error =
            ValidateProfileSelectors(config.strategy, config.algorithm,
                                     config.index_projection, error_field);
        !error.empty()) {
        return error;
    }
    if (config.strategy == "sglang" || config.strategy == "sglang_bigram") {
        // SGLang has no process-level Python seed/root in its token hash
        // chain.  Keep a deterministic sentinel for the existing profile
        // registration wire contract; cache_salt, when present, supplies the
        // actual chain root at query time.
        *out = {.strategy = config.strategy,
                .algorithm = config.algorithm,
                .python_hash_seed = "0",
                .root_digest = std::string(64, '0'),
                .index_projection = config.index_projection};
        return "";
    }

    if (auto error = ValidatePythonHashSeed(config.python_hash_seed);
        !error.empty()) {
        if (error_field != nullptr) *error_field = "python_hash_seed";
        return error;
    }

    const VllmValueCodec* codec = CodecForAlgorithm(config.algorithm);
    if (codec == nullptr) {
        return "unsupported hash algorithm: " + config.algorithm;
    }

    std::vector<uint8_t> encoded_seed;
    codec->EncodeSeed(config.python_hash_seed, &encoded_seed);
    std::array<uint8_t, kSha256DigestSize> root_digest{};
    if (auto error = Sha256(encoded_seed, &root_digest); !error.empty()) {
        return error;
    }

    *out = {.strategy = config.strategy,
            .algorithm = config.algorithm,
            .python_hash_seed = config.python_hash_seed,
            .root_digest = DigestToHex(root_digest),
            .index_projection = config.index_projection};
    return "";
}

std::string ValidateHashProfile(const HashProfile& profile) {
    if (auto error = ValidateResolvedHashProfileShape(profile);
        !error.empty()) {
        return error;
    }

    HashProfile expected;
    const common::HashProfileConfig source{
        .strategy = profile.strategy,
        .algorithm = profile.algorithm,
        .python_hash_seed = profile.python_hash_seed,
        .index_projection = profile.index_projection,
    };
    if (auto error = ResolveHashProfile(source, &expected); !error.empty()) {
        return error;
    }
    if (profile.root_digest != expected.root_digest) {
        return "root_digest does not match python_hash_seed and hash selectors";
    }
    return "";
}

std::unique_ptr<HashStrategy> CreateHashStrategy(
    const HashProfile& profile, std::string* error, HashDomain domain,
    std::optional<std::string> extra_key, VllmExtraKeyFormat extra_key_format,
    size_t hash_lookahead_tokens) {
    const std::string validation_error =
        ValidateResolvedHashProfileShape(profile);
    if (error != nullptr) {
        *error = validation_error;
    }
    if (!validation_error.empty()) {
        return nullptr;
    }
    if (domain != HashDomain::kRaw && domain != HashDomain::kSglangStorage &&
        domain != HashDomain::kSglangEvent &&
        domain != HashDomain::kSglangDynamo) {
        if (error != nullptr) *error = "unsupported hash domain";
        return nullptr;
    }
    if (domain != HashDomain::kRaw) {
        if (profile.strategy != "sglang" &&
            profile.strategy != "sglang_bigram") {
            if (error != nullptr)
                *error = "SGLang domain requires SGLang strategy";
            return nullptr;
        }
        if (extra_key && !IsValidUtf8(*extra_key)) {
            if (error != nullptr) *error = "extra_key must contain valid UTF-8";
            return nullptr;
        }
    }
    if (profile.strategy == "sglang" || profile.strategy == "sglang_bigram") {
        return std::make_unique<SglangHashStrategy>(
            profile.strategy == "sglang_bigram", domain, std::move(extra_key));
    }
    const VllmValueCodec* codec = CodecForAlgorithm(profile.algorithm);
    if (codec == nullptr) {
        if (error != nullptr) {
            *error = "unsupported hash algorithm: " + profile.algorithm;
        }
        return nullptr;
    }
    // Every vLLM version with lookahead hashes tags the extra keys.
    const bool tagged = extra_key_format == VllmExtraKeyFormat::kTagged ||
                        hash_lookahead_tokens > 0;
    return std::make_unique<VllmV1HashStrategy>(
        codec, tagged, hash_lookahead_tokens,
        DecodeRootDigest(profile.root_digest));
}

bool DependsOnExtraKeyFormat(const HashProfile& profile,
                             const ContextKey& context,
                             const std::optional<std::string>& cache_salt) {
    return profile.strategy == "vllm_v1" && context.lora_name.empty() &&
           cache_salt.has_value() && !cache_salt->empty();
}

std::string DigestToHex(const std::array<uint8_t, 32>& digest) {
    static constexpr char kHexDigits[] = "0123456789abcdef";
    std::string result;
    result.resize(digest.size() * 2);
    for (size_t index = 0; index < digest.size(); ++index) {
        result[index * 2] = kHexDigits[digest[index] >> 4];
        result[index * 2 + 1] = kHexDigits[digest[index] & 0x0fU];
    }
    return result;
}

}  // namespace mooncake::conductor::prefixindex
