#include "compression/cpu_int4_codec.h"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <thread>

#if defined(__unix__) || defined(__APPLE__)
#include <pthread.h>
#include <unistd.h>
#endif

#if defined(MOONCAKE_CPU_INT4_HAS_ZLIB)
#include <zlib.h>
#endif

#if (defined(__x86_64__) || defined(_M_X64)) && \
    (defined(__GNUC__) || defined(__clang__))
#define MOONCAKE_CPU_INT4_X86_SIMD 1
#include <immintrin.h>
#define MOONCAKE_TARGET_AVX2 __attribute__((target("avx2")))
#define MOONCAKE_TARGET_AVX2_F16C __attribute__((target("avx2,f16c")))
#define MOONCAKE_TARGET_AVX512 \
    __attribute__((target("avx512f,avx512bw,avx512dq,avx512vl")))
#else
#define MOONCAKE_CPU_INT4_X86_SIMD 0
#endif

namespace mooncake::compression {
namespace {

inline uint64_t CurrentPid() {
#if defined(__unix__) || defined(__APPLE__)
    return static_cast<uint64_t>(::getpid());
#else
    return 1;
#endif
}

inline uint16_t ReadLe16(const uint8_t* p) {
    return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

inline uint32_t ReadLe32(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) |
           (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
}

inline uint64_t ReadLe64(const uint8_t* p) {
    uint64_t out = 0;
    for (int i = 0; i < 8; ++i) out |= static_cast<uint64_t>(p[i]) << (8 * i);
    return out;
}

inline void WriteLe16(uint8_t* p, uint16_t v) {
    p[0] = static_cast<uint8_t>(v & 0xffu);
    p[1] = static_cast<uint8_t>((v >> 8) & 0xffu);
}

inline void WriteLe32(uint8_t* p, uint32_t v) {
    for (int i = 0; i < 4; ++i)
        p[i] = static_cast<uint8_t>((v >> (8 * i)) & 0xffu);
}

inline void WriteLe64(uint8_t* p, uint64_t v) {
    for (int i = 0; i < 8; ++i)
        p[i] = static_cast<uint8_t>((v >> (8 * i)) & 0xffu);
}

#if !defined(MOONCAKE_CPU_INT4_HAS_ZLIB)
uint32_t FallbackCrc32(const uint8_t* data, size_t size) {
    uint32_t crc = 0xffffffffu;
    for (size_t i = 0; i < size; ++i) {
        crc ^= data[i];
        for (int b = 0; b < 8; ++b) {
            crc = (crc >> 1) ^ (0xedb88320u & -(crc & 1u));
        }
    }
    return ~crc;
}
#endif

inline bool ValidDtype(Int4Dtype dtype) {
    return dtype == Int4Dtype::BFloat16 || dtype == Int4Dtype::Float32 ||
           dtype == Int4Dtype::Float16;
}

inline bool ValidThreads(int threads) { return threads >= 1 && threads <= 256; }

inline float Fp16BitsToFloat(uint16_t h) {
    const uint32_t sign = static_cast<uint32_t>(h & 0x8000u) << 16;
    uint32_t exp = (h >> 10) & 0x1fu;
    uint32_t mant = h & 0x03ffu;
    uint32_t f_bits = 0;
    if (exp == 0) {
        if (mant == 0) {
            f_bits = sign;
        } else {
            exp = 113u;
            while ((mant & 0x0400u) == 0) {
                mant <<= 1;
                --exp;
            }
            f_bits = sign | (exp << 23) | ((mant & 0x03ffu) << 13);
        }
    } else if (exp == 31) {
        f_bits =
            sign | (mant == 0 ? 0x7f800000u : (0x7fc00000u | (mant << 13)));
    } else {
        f_bits = sign | ((exp + 112u) << 23) | (mant << 13);
    }
    float out = 0.0f;
    std::memcpy(&out, &f_bits, 4);
    return out;
}

inline uint16_t FloatToFp16Bits(float v) {
    uint32_t bits = 0;
    std::memcpy(&bits, &v, 4);
    const uint16_t sign = static_cast<uint16_t>((bits >> 16) & 0x8000u);
    const uint32_t exp = (bits >> 23) & 0xffu;
    const uint32_t mant = bits & 0x7fffffu;
    if (exp == 255u) {
        return mant == 0 ? static_cast<uint16_t>(sign | 0x7c00u)
                         : static_cast<uint16_t>(sign | 0x7e00u | (mant >> 13));
    }
    if (exp > 142u) return static_cast<uint16_t>(sign | 0x7c00u);
    if (exp < 102u) return sign;
    if (exp < 113u) {
        const uint32_t sig = 0x800000u | mant;
        const int rshift = static_cast<int>(126u - exp);
        const uint32_t round_bit = 1u << (rshift - 1);
        const uint32_t rem = sig & ((1u << rshift) - 1u);
        uint32_t q = sig >> rshift;
        if (rem > round_bit || (rem == round_bit && (q & 1u) != 0)) ++q;
        return static_cast<uint16_t>(sign | q);
    }
    uint32_t biased = ((exp - 112u) << 10) | (mant >> 13);
    const uint32_t rem = mant & 0x1fffu;
    if (rem > 0x1000u || (rem == 0x1000u && (biased & 1u) != 0)) ++biased;
    return biased >= 0x7c00u ? static_cast<uint16_t>(sign | 0x7c00u)
                             : static_cast<uint16_t>(sign | biased);
}

inline float ReadScalar(const uint8_t* p, uint64_t idx, Int4Dtype dtype) {
    float v = 0.0f;
    if (dtype == Int4Dtype::BFloat16) {
        uint16_t h = 0;
        std::memcpy(&h, p + 2 * idx, 2);
        const uint32_t bits = static_cast<uint32_t>(h) << 16;
        std::memcpy(&v, &bits, 4);
    } else if (dtype == Int4Dtype::Float16) {
        uint16_t h = 0;
        std::memcpy(&h, p + 2 * idx, 2);
        v = Fp16BitsToFloat(h);
    } else {
        std::memcpy(&v, p + 4 * idx, 4);
    }
    return v;
}

inline void WriteScalar(uint8_t* p, uint64_t idx, Int4Dtype dtype, float v) {
    if (dtype == Int4Dtype::BFloat16) {
        uint32_t bits = 0;
        std::memcpy(&bits, &v, 4);
        const uint16_t h =
            (bits & 0x7f800000u) == 0x7f800000u
                ? static_cast<uint16_t>(bits >> 16)
                : static_cast<uint16_t>(
                      (bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
        std::memcpy(p + 2 * idx, &h, 2);
    } else if (dtype == Int4Dtype::Float16) {
        const uint16_t h = FloatToFp16Bits(v);
        std::memcpy(p + 2 * idx, &h, 2);
    } else {
        std::memcpy(p + 4 * idx, &v, 4);
    }
}

inline void WriteMeta(uint8_t* meta, float scale, float q_min,
                      float outlier_val, int outlier_idx) {
    std::memcpy(meta, &scale, 4);
    std::memcpy(meta + 4, &q_min, 4);
    std::memcpy(meta + 8, &outlier_val, 4);
    meta[12] = static_cast<uint8_t>(outlier_idx);
}

inline int ClampUInt4FromFloat(float x, float q_min, float inv_scale,
                               bool use_double, double d_inv_scale) {
    float scaled = 0.0f;
    if (use_double) {
        scaled = static_cast<float>(
            (static_cast<double>(x) - static_cast<double>(q_min)) *
            d_inv_scale);
    } else {
        scaled = (x - q_min) * inv_scale;
    }
    scaled = std::min(15.0f, std::max(0.0f, scaled));
    return static_cast<int>(std::nearbyint(scaled));
}

// Transform-free Group64 asymmetric unsigned [0, 15] INT4 with 1 exact outlier.
// Selection uses only order-independent min/max/2nd-extrema comparisons, so
// Scalar, AVX2, and AVX-512 produce identical frames without summation proofs.
void EncodeGroupScalar(const Int4RawEncodeItem& item, uint64_t group_idx) {
    const auto* src = static_cast<const uint8_t*>(item.raw);
    auto* packed = static_cast<uint8_t*>(item.payload);
    const uint64_t base = group_idx * kInt4GroupSize;
    const int n = static_cast<int>(
        std::min<uint64_t>(kInt4GroupSize, item.element_count - base));
    auto* out = packed + base / 2;
    auto* meta = packed + Int4PackedBytes(item.element_count) +
                 group_idx * kInt4MetaBytes;

    float values[kInt4GroupSize]{};
    for (int i = 0; i < n; ++i) {
        values[i] = ReadScalar(src, base + i, item.dtype);
        if (!std::isfinite(values[i])) {
            std::memset(meta, 0, kInt4MetaBytes);
            std::memset(out, 0, static_cast<size_t>((n + 1) / 2));
            return;
        }
    }
    if (n == 1) {
        const float q0 = values[0] == 0.0f ? 0.0f : values[0];
        WriteMeta(meta, 0.0f, q0, values[0], 0);
        out[0] = 0;
        return;
    }

    float lo = values[0], hi = values[0];
    for (int i = 1; i < n; ++i) {
        lo = std::min(lo, values[i]);
        hi = std::max(hi, values[i]);
    }
    int cnt_lo = 0, cnt_hi = 0, first_lo = -1, first_hi = -1;
    float lo2 = std::numeric_limits<float>::infinity();
    float hi2 = -std::numeric_limits<float>::infinity();
    for (int i = 0; i < n; ++i) {
        const float v = values[i];
        if (v == lo) {
            if (first_lo < 0) first_lo = i;
            ++cnt_lo;
        } else {
            lo2 = std::min(lo2, v);
        }
        if (v == hi) {
            if (first_hi < 0) first_hi = i;
            ++cnt_hi;
        } else {
            hi2 = std::max(hi2, v);
        }
    }
    const float cand_lo = cnt_lo == 1 ? lo2 : lo;
    const float cand_hi = cnt_hi == 1 ? hi2 : hi;
    const double span_drop_lo =
        static_cast<double>(hi) - static_cast<double>(cand_lo);
    const double span_drop_hi =
        static_cast<double>(cand_hi) - static_cast<double>(lo);
    const bool drop_lo = span_drop_lo < span_drop_hi;
    const int out_idx = drop_lo ? first_lo : first_hi;
    float q_min = drop_lo ? cand_lo : lo;
    const float q_max = drop_lo ? hi : cand_hi;
    if (q_min == 0.0f) q_min = 0.0f;
    const float out_val = values[out_idx];

    const double dspan =
        static_cast<double>(q_max) - static_cast<double>(q_min);
    const float scale = dspan > 0.0 ? static_cast<float>(dspan / 15.0) : 0.0f;
    const double d_inv = dspan > 0.0 ? (15.0 / dspan) : 0.0;
    const float inv_scale = static_cast<float>(d_inv);
    if (!std::isfinite(scale) || !std::isfinite(inv_scale)) {
        std::memset(meta, 0, kInt4MetaBytes);
        std::memset(out, 0, static_cast<size_t>((n + 1) / 2));
        return;
    }
    WriteMeta(meta, scale, q_min, out_val, out_idx);
    if (inv_scale == 0.0f) {
        std::memset(out, 0, static_cast<size_t>((n + 1) / 2));
        return;
    }
    const bool use_double = !std::isfinite(q_max - q_min);
    const int pairs = n / 2;
    for (int k = 0; k < pairs; ++k) {
        const int a = ClampUInt4FromFloat(values[2 * k], q_min, inv_scale,
                                          use_double, d_inv);
        const int b = ClampUInt4FromFloat(values[2 * k + 1], q_min, inv_scale,
                                          use_double, d_inv);
        out[k] = static_cast<uint8_t>((a & 15) | ((b & 15) << 4));
    }
    if ((n & 1) != 0) {
        const int a = ClampUInt4FromFloat(values[n - 1], q_min, inv_scale,
                                          use_double, d_inv);
        out[pairs] = static_cast<uint8_t>(a & 15);
    }
}

void DecodeGroupScalar(const Int4RawDecodeItem& item, uint64_t group_idx) {
    const auto* packed = static_cast<const uint8_t*>(item.payload);
    auto* dst = static_cast<uint8_t*>(item.raw);
    const uint64_t base = group_idx * kInt4GroupSize;
    const int n = static_cast<int>(
        std::min<uint64_t>(kInt4GroupSize, item.element_count - base));
    const auto* in = packed + base / 2;
    const auto* meta = packed + Int4PackedBytes(item.element_count) +
                       group_idx * kInt4MetaBytes;
    float scale = 0.0f, q_min = 0.0f, out_val = 0.0f;
    std::memcpy(&scale, meta, 4);
    std::memcpy(&q_min, meta + 4, 4);
    std::memcpy(&out_val, meta + 8, 4);
    const int out_idx = meta[12];
    if (!std::isfinite(scale) || scale < 0.0f || !std::isfinite(q_min) ||
        out_idx >= n) {
        return;
    }
    const int pairs = n / 2;
    for (int k = 0; k < pairs; ++k) {
        const uint8_t bv = in[k];
        WriteScalar(dst, base + 2 * k, item.dtype,
                    static_cast<float>(bv & 15) * scale + q_min);
        WriteScalar(dst, base + 2 * k + 1, item.dtype,
                    static_cast<float>(bv >> 4) * scale + q_min);
    }
    if ((n & 1) != 0) {
        WriteScalar(dst, base + n - 1, item.dtype,
                    static_cast<float>(in[pairs] & 15) * scale + q_min);
    }
    WriteScalar(dst, base + out_idx, item.dtype, out_val);
}

#if MOONCAKE_CPU_INT4_X86_SIMD

inline bool HasF16c() {
    static const bool supported = __builtin_cpu_supports("f16c");
    return supported;
}

MOONCAKE_TARGET_AVX512 inline __m512 Load16(const uint8_t* p, uint64_t idx,
                                            Int4Dtype dtype) {
    if (dtype == Int4Dtype::BFloat16) {
        return _mm512_castsi512_ps(_mm512_slli_epi32(
            _mm512_cvtepu16_epi32(_mm256_loadu_si256(
                reinterpret_cast<const __m256i*>(p + 2 * idx))),
            16));
    }
    if (dtype == Int4Dtype::Float16) {
        return _mm512_cvtph_ps(
            _mm256_loadu_si256(reinterpret_cast<const __m256i*>(p + 2 * idx)));
    }
    return _mm512_loadu_ps(p + 4 * idx);
}

MOONCAKE_TARGET_AVX512 inline void Store16(uint8_t* p, uint64_t idx,
                                           Int4Dtype dtype, __m512 v) {
    if (dtype == Int4Dtype::Float32) {
        _mm512_storeu_ps(p + 4 * idx, v);
        return;
    }
    if (dtype == Int4Dtype::Float16) {
        _mm256_storeu_si256(
            reinterpret_cast<__m256i*>(p + 2 * idx),
            _mm512_cvtps_ph(v, _MM_FROUND_TO_NEAREST_INT | _MM_FROUND_NO_EXC));
        return;
    }
    const __m512i b = _mm512_castps_si512(v);
    const __mmask16 special = _mm512_cmpeq_epi32_mask(
        _mm512_and_si512(b, _mm512_set1_epi32(0x7f800000)),
        _mm512_set1_epi32(0x7f800000));
    __m512i r = _mm512_add_epi32(
        b, _mm512_add_epi32(_mm512_set1_epi32(0x7fff),
                            _mm512_and_si512(_mm512_srli_epi32(b, 16),
                                             _mm512_set1_epi32(1))));
    r = _mm512_mask_mov_epi32(r, special, b);
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(p + 2 * idx),
                        _mm512_cvtepi32_epi16(_mm512_srli_epi32(r, 16)));
}

MOONCAKE_TARGET_AVX512 bool EncodeGroupAvx512(const Int4RawEncodeItem& item,
                                              uint64_t group_idx) {
    const auto* src = static_cast<const uint8_t*>(item.raw);
    auto* packed = static_cast<uint8_t*>(item.payload);
    const uint64_t base = group_idx * kInt4GroupSize;
    auto* out = packed + base / 2;
    auto* meta = packed + Int4PackedBytes(item.element_count) +
                 group_idx * kInt4MetaBytes;

    __m512 x[4];
    const __m512i abs_mask = _mm512_set1_epi32(0x7fffffff);
    __m512i abs_max = _mm512_setzero_si512();
    for (int i = 0; i < 4; ++i) {
        x[i] = Load16(src, base + 16 * i, item.dtype);
        abs_max = _mm512_max_epu32(
            abs_max, _mm512_and_si512(_mm512_castps_si512(x[i]), abs_mask));
    }
    if (_mm512_reduce_max_epu32(abs_max) >= 0x7f800000u) {
        std::memset(meta, 0, kInt4MetaBytes);
        std::memset(out, 0, 32);
        return true;
    }

    __m512 min_v =
        _mm512_min_ps(_mm512_min_ps(x[0], x[1]), _mm512_min_ps(x[2], x[3]));
    __m512 max_v =
        _mm512_max_ps(_mm512_max_ps(x[0], x[1]), _mm512_max_ps(x[2], x[3]));
    const float lo = _mm512_reduce_min_ps(min_v);
    const float hi = _mm512_reduce_max_ps(max_v);
    const __m512 vlo = _mm512_set1_ps(lo), vhi = _mm512_set1_ps(hi);
    const __m512 pinf = _mm512_set1_ps(std::numeric_limits<float>::infinity());
    const __m512 ninf = _mm512_set1_ps(-std::numeric_limits<float>::infinity());
    __m512 lo2_v = pinf, hi2_v = ninf;
    int cnt_lo = 0, cnt_hi = 0, first_lo = -1, first_hi = -1;
    for (int i = 0; i < 4; ++i) {
        const __mmask16 m_lo = _mm512_cmp_ps_mask(x[i], vlo, _CMP_EQ_OQ);
        const __mmask16 m_hi = _mm512_cmp_ps_mask(x[i], vhi, _CMP_EQ_OQ);
        if (m_lo) {
            if (first_lo < 0) first_lo = i * 16 + std::countr_zero(m_lo);
            cnt_lo += std::popcount(m_lo);
        }
        if (m_hi) {
            if (first_hi < 0) first_hi = i * 16 + std::countr_zero(m_hi);
            cnt_hi += std::popcount(m_hi);
        }
        lo2_v = _mm512_min_ps(lo2_v, _mm512_mask_mov_ps(x[i], m_lo, pinf));
        hi2_v = _mm512_max_ps(hi2_v, _mm512_mask_mov_ps(x[i], m_hi, ninf));
    }
    const float cand_lo = cnt_lo == 1 ? _mm512_reduce_min_ps(lo2_v) : lo;
    const float cand_hi = cnt_hi == 1 ? _mm512_reduce_max_ps(hi2_v) : hi;
    const bool drop_lo = (static_cast<double>(hi) - cand_lo) <
                         (static_cast<double>(cand_hi) - lo);
    const int out_idx = drop_lo ? first_lo : first_hi;
    float q_min = drop_lo ? cand_lo : lo;
    const float q_max = drop_lo ? hi : cand_hi;
    if (q_min == 0.0f) q_min = 0.0f;
    const double dspan =
        static_cast<double>(q_max) - static_cast<double>(q_min);
    if (dspan > 0.0 && !std::isfinite(q_max - q_min)) return false;

    const float scale = dspan > 0.0 ? static_cast<float>(dspan / 15.0) : 0.0f;
    const float inv_scale =
        dspan > 0.0 ? static_cast<float>(15.0 / dspan) : 0.0f;
    if (!std::isfinite(scale) || !std::isfinite(inv_scale)) {
        std::memset(meta, 0, kInt4MetaBytes);
        std::memset(out, 0, 32);
        return true;
    }
    WriteMeta(meta, scale, q_min, ReadScalar(src, base + out_idx, item.dtype),
              out_idx);
    if (inv_scale == 0.0f) {
        std::memset(out, 0, 32);
        return true;
    }
    const __m512 vmin = _mm512_set1_ps(q_min);
    const __m512 vinv = _mm512_set1_ps(inv_scale);
    const __m512 v0 = _mm512_setzero_ps(), v15 = _mm512_set1_ps(15.0f);
    const __m128i w = _mm_set1_epi16(0x1001);
    for (int i = 0; i < 4; ++i) {
        __m512 s = _mm512_mul_ps(_mm512_sub_ps(x[i], vmin), vinv);
        s = _mm512_min_ps(_mm512_max_ps(s, v0), v15);
        const __m128i n = _mm512_cvtepi32_epi8(_mm512_cvtps_epi32(s));
        const __m128i p =
            _mm_packus_epi16(_mm_maddubs_epi16(n, w), _mm_setzero_si128());
        _mm_storel_epi64(reinterpret_cast<__m128i*>(out + i * 8), p);
    }
    return true;
}

MOONCAKE_TARGET_AVX512 void DecodeGroupAvx512(const Int4RawDecodeItem& item,
                                              uint64_t group_idx) {
    const auto* packed = static_cast<const uint8_t*>(item.payload);
    auto* dst = static_cast<uint8_t*>(item.raw);
    const uint64_t base = group_idx * kInt4GroupSize;
    const auto* meta = packed + Int4PackedBytes(item.element_count) +
                       group_idx * kInt4MetaBytes;
    float scale = 0.0f, q_min = 0.0f, out_val = 0.0f;
    std::memcpy(&scale, meta, 4);
    std::memcpy(&q_min, meta + 4, 4);
    std::memcpy(&out_val, meta + 8, 4);
    const int out_idx = meta[12];
    if (!std::isfinite(scale) || scale < 0.0f || !std::isfinite(q_min) ||
        out_idx >= static_cast<int>(kInt4GroupSize)) {
        return;
    }
    const auto* in = packed + base / 2;
    const __m512 vscale = _mm512_set1_ps(scale), vmin = _mm512_set1_ps(q_min);
    const __m256i mask = _mm256_set1_epi16(15);
    for (int k = 0; k < 64; k += 32) {
        __m256i b = _mm256_cvtepu8_epi16(
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(in + k / 2)));
        b = _mm256_or_si256(
            _mm256_and_si256(b, mask),
            _mm256_slli_epi16(_mm256_and_si256(_mm256_srli_epi16(b, 4), mask),
                              8));
        const __m512 a =
            _mm512_cvtepi32_ps(_mm512_cvtepu8_epi32(_mm256_castsi256_si128(b)));
        const __m512 c = _mm512_cvtepi32_ps(
            _mm512_cvtepu8_epi32(_mm256_extracti128_si256(b, 1)));
        Store16(dst, base + k, item.dtype,
                _mm512_add_ps(_mm512_mul_ps(a, vscale), vmin));
        Store16(dst, base + k + 16, item.dtype,
                _mm512_add_ps(_mm512_mul_ps(c, vscale), vmin));
    }
    WriteScalar(dst, base + out_idx, item.dtype, out_val);
}

MOONCAKE_TARGET_AVX2 inline __m256 Load8Bf16F32(const uint8_t* p, uint64_t idx,
                                                Int4Dtype dtype) {
    if (dtype == Int4Dtype::BFloat16) {
        return _mm256_castsi256_ps(_mm256_slli_epi32(
            _mm256_cvtepu16_epi32(
                _mm_loadu_si128(reinterpret_cast<const __m128i*>(p + 2 * idx))),
            16));
    }
    return _mm256_loadu_ps(reinterpret_cast<const float*>(p + 4 * idx));
}

MOONCAKE_TARGET_AVX2 inline void Store8Bf16F32(uint8_t* p, uint64_t idx,
                                               Int4Dtype dtype, __m256 v) {
    if (dtype == Int4Dtype::Float32) {
        _mm256_storeu_ps(reinterpret_cast<float*>(p + 4 * idx), v);
        return;
    }
    const __m256i b = _mm256_castps_si256(v);
    const __m256i special =
        _mm256_cmpeq_epi32(_mm256_and_si256(b, _mm256_set1_epi32(0x7f800000)),
                           _mm256_set1_epi32(0x7f800000));
    __m256i r = _mm256_add_epi32(
        b, _mm256_add_epi32(_mm256_set1_epi32(0x7fff),
                            _mm256_and_si256(_mm256_srli_epi32(b, 16),
                                             _mm256_set1_epi32(1))));
    r = _mm256_srli_epi32(_mm256_blendv_epi8(r, b, special), 16);
    _mm_storeu_si128(reinterpret_cast<__m128i*>(p + 2 * idx),
                     _mm_packus_epi32(_mm256_castsi256_si128(r),
                                      _mm256_extracti128_si256(r, 1)));
}

MOONCAKE_TARGET_AVX2 inline float ReduceMax8(__m256 m) {
    __m128 h =
        _mm_max_ps(_mm256_castps256_ps128(m), _mm256_extractf128_ps(m, 1));
    h = _mm_max_ps(h, _mm_movehl_ps(h, h));
    h = _mm_max_ss(h, _mm_shuffle_ps(h, h, 0x55));
    return _mm_cvtss_f32(h);
}

MOONCAKE_TARGET_AVX2 inline float ReduceMin8(__m256 m) {
    __m128 h =
        _mm_min_ps(_mm256_castps256_ps128(m), _mm256_extractf128_ps(m, 1));
    h = _mm_min_ps(h, _mm_movehl_ps(h, h));
    h = _mm_min_ss(h, _mm_shuffle_ps(h, h, 0x55));
    return _mm_cvtss_f32(h);
}

MOONCAKE_TARGET_AVX2 inline uint32_t ReduceMaxU32_8(__m256i v) {
    __m128i h = _mm_max_epu32(_mm256_castsi256_si128(v),
                              _mm256_extracti128_si256(v, 1));
    h = _mm_max_epu32(h, _mm_shuffle_epi32(h, 0x4e));
    h = _mm_max_epu32(h, _mm_shuffle_epi32(h, 0xb1));
    return static_cast<uint32_t>(_mm_cvtsi128_si32(h));
}

MOONCAKE_TARGET_AVX2 bool EncodeGroupAvx2Core(const uint8_t* src, uint64_t base,
                                              Int4Dtype dtype, __m256 (&x)[8],
                                              uint8_t* out, uint8_t* meta) {
    const __m256i abs_mask = _mm256_set1_epi32(0x7fffffff);
    __m256i abs_max = _mm256_setzero_si256();
    for (int i = 0; i < 8; ++i) {
        abs_max = _mm256_max_epu32(
            abs_max, _mm256_and_si256(_mm256_castps_si256(x[i]), abs_mask));
    }
    if (ReduceMaxU32_8(abs_max) >= 0x7f800000u) {
        std::memset(meta, 0, kInt4MetaBytes);
        std::memset(out, 0, 32);
        return true;
    }
    __m256 min_v = x[0], max_v = x[0];
    for (int i = 1; i < 8; ++i) {
        min_v = _mm256_min_ps(min_v, x[i]);
        max_v = _mm256_max_ps(max_v, x[i]);
    }
    const float lo = ReduceMin8(min_v), hi = ReduceMax8(max_v);
    const __m256 vlo = _mm256_set1_ps(lo), vhi = _mm256_set1_ps(hi);
    const __m256 pinf = _mm256_set1_ps(std::numeric_limits<float>::infinity());
    const __m256 ninf = _mm256_set1_ps(-std::numeric_limits<float>::infinity());
    __m256 lo2_v = pinf, hi2_v = ninf;
    int cnt_lo = 0, cnt_hi = 0, first_lo = -1, first_hi = -1;
    for (int i = 0; i < 8; ++i) {
        const __m256 eq_lo = _mm256_cmp_ps(x[i], vlo, _CMP_EQ_OQ);
        const __m256 eq_hi = _mm256_cmp_ps(x[i], vhi, _CMP_EQ_OQ);
        const unsigned m_lo = static_cast<unsigned>(_mm256_movemask_ps(eq_lo));
        const unsigned m_hi = static_cast<unsigned>(_mm256_movemask_ps(eq_hi));
        if (m_lo) {
            if (first_lo < 0) first_lo = i * 8 + std::countr_zero(m_lo);
            cnt_lo += std::popcount(m_lo);
        }
        if (m_hi) {
            if (first_hi < 0) first_hi = i * 8 + std::countr_zero(m_hi);
            cnt_hi += std::popcount(m_hi);
        }
        lo2_v = _mm256_min_ps(lo2_v, _mm256_blendv_ps(x[i], pinf, eq_lo));
        hi2_v = _mm256_max_ps(hi2_v, _mm256_blendv_ps(x[i], ninf, eq_hi));
    }
    const float cand_lo = cnt_lo == 1 ? ReduceMin8(lo2_v) : lo;
    const float cand_hi = cnt_hi == 1 ? ReduceMax8(hi2_v) : hi;
    const bool drop_lo = (static_cast<double>(hi) - cand_lo) <
                         (static_cast<double>(cand_hi) - lo);
    const int out_idx = drop_lo ? first_lo : first_hi;
    float q_min = drop_lo ? cand_lo : lo;
    const float q_max = drop_lo ? hi : cand_hi;
    if (q_min == 0.0f) q_min = 0.0f;
    const double dspan =
        static_cast<double>(q_max) - static_cast<double>(q_min);
    if (dspan > 0.0 && !std::isfinite(q_max - q_min)) return false;

    const float scale = dspan > 0.0 ? static_cast<float>(dspan / 15.0) : 0.0f;
    const float inv_scale =
        dspan > 0.0 ? static_cast<float>(15.0 / dspan) : 0.0f;
    if (!std::isfinite(scale) || !std::isfinite(inv_scale)) {
        std::memset(meta, 0, kInt4MetaBytes);
        std::memset(out, 0, 32);
        return true;
    }
    WriteMeta(meta, scale, q_min, ReadScalar(src, base + out_idx, dtype),
              out_idx);
    if (inv_scale == 0.0f) {
        std::memset(out, 0, 32);
        return true;
    }
    const __m256 vmin = _mm256_set1_ps(q_min);
    const __m256 vinv = _mm256_set1_ps(inv_scale);
    const __m256 v0 = _mm256_setzero_ps(), v15 = _mm256_set1_ps(15.0f);
    const __m128i w = _mm_set1_epi16(0x1001);
    for (int i = 0; i < 8; ++i) {
        __m256 s = _mm256_mul_ps(_mm256_sub_ps(x[i], vmin), vinv);
        s = _mm256_min_ps(_mm256_max_ps(s, v0), v15);
        const __m256i q = _mm256_cvtps_epi32(s);
        __m128i b =
            _mm_packus_epi16(_mm_packs_epi32(_mm256_castsi256_si128(q),
                                             _mm256_extracti128_si256(q, 1)),
                             _mm_setzero_si128());
        b = _mm_packus_epi16(_mm_maddubs_epi16(b, w), _mm_setzero_si128());
        const uint32_t four = static_cast<uint32_t>(_mm_cvtsi128_si32(b));
        std::memcpy(out + i * 4, &four, 4);
    }
    return true;
}

MOONCAKE_TARGET_AVX2 bool EncodeGroupAvx2(const Int4RawEncodeItem& item,
                                          uint64_t group_idx) {
    const auto* src = static_cast<const uint8_t*>(item.raw);
    auto* packed = static_cast<uint8_t*>(item.payload);
    const uint64_t base = group_idx * kInt4GroupSize;
    __m256 x[8];
    for (int i = 0; i < 8; ++i)
        x[i] = Load8Bf16F32(src, base + 8 * i, item.dtype);
    return EncodeGroupAvx2Core(src, base, item.dtype, x, packed + base / 2,
                               packed + Int4PackedBytes(item.element_count) +
                                   group_idx * kInt4MetaBytes);
}

MOONCAKE_TARGET_AVX2_F16C bool EncodeGroupAvx2Fp16(
    const Int4RawEncodeItem& item, uint64_t group_idx) {
    const auto* src = static_cast<const uint8_t*>(item.raw);
    auto* packed = static_cast<uint8_t*>(item.payload);
    const uint64_t base = group_idx * kInt4GroupSize;
    __m256 x[8];
    for (int i = 0; i < 8; ++i) {
        x[i] = _mm256_cvtph_ps(_mm_loadu_si128(
            reinterpret_cast<const __m128i*>(src + 2 * (base + 8 * i))));
    }
    return EncodeGroupAvx2Core(src, base, item.dtype, x, packed + base / 2,
                               packed + Int4PackedBytes(item.element_count) +
                                   group_idx * kInt4MetaBytes);
}

MOONCAKE_TARGET_AVX2 void DecodeGroupAvx2(const Int4RawDecodeItem& item,
                                          uint64_t group_idx) {
    const auto* packed = static_cast<const uint8_t*>(item.payload);
    auto* dst = static_cast<uint8_t*>(item.raw);
    const uint64_t base = group_idx * kInt4GroupSize;
    const auto* meta = packed + Int4PackedBytes(item.element_count) +
                       group_idx * kInt4MetaBytes;
    float scale = 0.0f, q_min = 0.0f, out_val = 0.0f;
    std::memcpy(&scale, meta, 4);
    std::memcpy(&q_min, meta + 4, 4);
    std::memcpy(&out_val, meta + 8, 4);
    const int out_idx = meta[12];
    if (!std::isfinite(scale) || scale < 0.0f || !std::isfinite(q_min) ||
        out_idx >= static_cast<int>(kInt4GroupSize)) {
        return;
    }
    const auto* in = packed + base / 2;
    const __m256 vscale = _mm256_set1_ps(scale), vmin = _mm256_set1_ps(q_min);
    const __m256i mask = _mm256_set1_epi16(15);
    for (int k = 0; k < 64; k += 32) {
        __m256i b = _mm256_cvtepu8_epi16(
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(in + k / 2)));
        b = _mm256_or_si256(
            _mm256_and_si256(b, mask),
            _mm256_slli_epi16(_mm256_and_si256(_mm256_srli_epi16(b, 4), mask),
                              8));
        const __m128i l = _mm256_castsi256_si128(b);
        const __m128i h = _mm256_extracti128_si256(b, 1);
        Store8Bf16F32(
            dst, base + k, item.dtype,
            _mm256_add_ps(
                _mm256_mul_ps(_mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(l)),
                              vscale),
                vmin));
        Store8Bf16F32(
            dst, base + k + 8, item.dtype,
            _mm256_add_ps(_mm256_mul_ps(_mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(
                                            _mm_srli_si128(l, 8))),
                                        vscale),
                          vmin));
        Store8Bf16F32(
            dst, base + k + 16, item.dtype,
            _mm256_add_ps(
                _mm256_mul_ps(_mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(h)),
                              vscale),
                vmin));
        Store8Bf16F32(
            dst, base + k + 24, item.dtype,
            _mm256_add_ps(_mm256_mul_ps(_mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(
                                            _mm_srli_si128(h, 8))),
                                        vscale),
                          vmin));
    }
    WriteScalar(dst, base + out_idx, item.dtype, out_val);
}

MOONCAKE_TARGET_AVX2_F16C void DecodeGroupAvx2Fp16(
    const Int4RawDecodeItem& item, uint64_t group_idx) {
    const auto* packed = static_cast<const uint8_t*>(item.payload);
    auto* dst = static_cast<uint8_t*>(item.raw);
    const uint64_t base = group_idx * kInt4GroupSize;
    const auto* meta = packed + Int4PackedBytes(item.element_count) +
                       group_idx * kInt4MetaBytes;
    float scale = 0.0f, q_min = 0.0f, out_val = 0.0f;
    std::memcpy(&scale, meta, 4);
    std::memcpy(&q_min, meta + 4, 4);
    std::memcpy(&out_val, meta + 8, 4);
    const int out_idx = meta[12];
    if (!std::isfinite(scale) || scale < 0.0f || !std::isfinite(q_min) ||
        out_idx >= static_cast<int>(kInt4GroupSize)) {
        return;
    }
    const auto* in = packed + base / 2;
    const __m256 vscale = _mm256_set1_ps(scale), vmin = _mm256_set1_ps(q_min);
    const __m256i mask = _mm256_set1_epi16(15);
    constexpr int kRound = _MM_FROUND_TO_NEAREST_INT | _MM_FROUND_NO_EXC;
    for (int k = 0; k < 64; k += 32) {
        __m256i b = _mm256_cvtepu8_epi16(
            _mm_loadu_si128(reinterpret_cast<const __m128i*>(in + k / 2)));
        b = _mm256_or_si256(
            _mm256_and_si256(b, mask),
            _mm256_slli_epi16(_mm256_and_si256(_mm256_srli_epi16(b, 4), mask),
                              8));
        const __m128i l = _mm256_castsi256_si128(b);
        const __m128i h = _mm256_extracti128_si256(b, 1);
        const __m128i parts[4] = {l, _mm_srli_si128(l, 8), h,
                                  _mm_srli_si128(h, 8)};
        for (int p = 0; p < 4; ++p) {
            const __m256 v = _mm256_add_ps(
                _mm256_mul_ps(
                    _mm256_cvtepi32_ps(_mm256_cvtepu8_epi32(parts[p])), vscale),
                vmin);
            _mm_storeu_si128(
                reinterpret_cast<__m128i*>(dst + 2 * (base + k + 8 * p)),
                _mm256_cvtps_ph(v, kRound));
        }
    }
    WriteScalar(dst, base + out_idx, item.dtype, out_val);
}

#endif  // MOONCAKE_CPU_INT4_X86_SIMD

inline void EncodeGroupDispatch(const Int4RawEncodeItem& item,
                                uint64_t group_idx, Int4CpuIsa isa) {
    const uint64_t rem = std::min<uint64_t>(
        kInt4GroupSize, item.element_count - group_idx * kInt4GroupSize);
    if (rem != kInt4GroupSize || isa == Int4CpuIsa::Scalar) {
        EncodeGroupScalar(item, group_idx);
        return;
    }
#if MOONCAKE_CPU_INT4_X86_SIMD
    if (isa == Int4CpuIsa::Avx512 && EncodeGroupAvx512(item, group_idx)) return;
    if (isa == Int4CpuIsa::Avx2) {
        if (item.dtype == Int4Dtype::Float16) {
            if (HasF16c() && EncodeGroupAvx2Fp16(item, group_idx)) return;
        } else if (EncodeGroupAvx2(item, group_idx)) {
            return;
        }
    }
#endif
    EncodeGroupScalar(item, group_idx);
}

inline void DecodeGroupDispatch(const Int4RawDecodeItem& item,
                                uint64_t group_idx, Int4CpuIsa isa) {
    const uint64_t rem = std::min<uint64_t>(
        kInt4GroupSize, item.element_count - group_idx * kInt4GroupSize);
    if (rem != kInt4GroupSize || isa == Int4CpuIsa::Scalar) {
        DecodeGroupScalar(item, group_idx);
        return;
    }
#if MOONCAKE_CPU_INT4_X86_SIMD
    if (isa == Int4CpuIsa::Avx512) {
        DecodeGroupAvx512(item, group_idx);
        return;
    }
    if (isa == Int4CpuIsa::Avx2) {
        if (item.dtype == Int4Dtype::Float16) {
            if (HasF16c()) {
                DecodeGroupAvx2Fp16(item, group_idx);
                return;
            }
        } else {
            DecodeGroupAvx2(item, group_idx);
            return;
        }
    }
#endif
    DecodeGroupScalar(item, group_idx);
}

inline void CpuRelax() {
#if MOONCAKE_CPU_INT4_X86_SIMD
    _mm_pause();
#elif defined(__aarch64__) || defined(__arm__)
    __asm__ __volatile__("yield" ::: "memory");
#else
    std::this_thread::yield();
#endif
}

// Reusable std::thread pool (0 libgomp), PID-safe fork reset, default spin=0.
class Int4WorkerPool {
   public:
    using TaskFn = void (*)(void*, uint64_t, uint64_t);

    static Int4WorkerPool& Instance() {
        static Int4WorkerPool* const pool = Create();
        return *pool;
    }

    template <typename Fn>
    void Run(int threads, Fn&& fn) {
        if (threads <= 1) {
            fn(uint64_t{0}, uint64_t{1});
            return;
        }
        struct Wrapper {
            static void Invoke(void* ctx, uint64_t tid, uint64_t nt) {
                (*static_cast<Fn*>(ctx))(tid, nt);
            }
        };
        Dispatch(threads, &Wrapper::Invoke, &fn);
    }

   private:
    struct State {
        explicit State(uint64_t pid, int spin)
            : owner_pid(pid), spin_iters(spin) {}
        uint64_t owner_pid;
        int spin_iters;
        std::mutex dispatch_mu, mu;
        std::condition_variable cv_work, cv_done;
        std::vector<std::thread> workers;
        alignas(64) std::atomic<uint64_t> generation{0};
        alignas(64) std::atomic<uint64_t> remaining{0};
        alignas(64) std::atomic<uint32_t> parked_workers{0};
        alignas(64) std::atomic<bool> dispatcher_waiting{false};
        alignas(64) std::atomic<bool> stop{false};
        uint64_t active_threads = 1;
        TaskFn fn = nullptr;
        void* ctx = nullptr;
    };

    static inline std::atomic<Int4WorkerPool*> g_instance_{nullptr};
    std::atomic<State*> state_{nullptr};

    static void ResetAfterFork() {
        if (Int4WorkerPool* p = g_instance_.load(std::memory_order_acquire)) {
            p->state_.store(nullptr, std::memory_order_release);
        }
    }

    static Int4WorkerPool* Create() {
        auto* p = new Int4WorkerPool();
        g_instance_.store(p, std::memory_order_release);
#if defined(__unix__) || defined(__APPLE__)
        static std::once_flag once;
        std::call_once(once, []() {
            ::pthread_atfork(nullptr, nullptr, &Int4WorkerPool::ResetAfterFork);
        });
#endif
        return p;
    }

    State* EnsureState() {
        const uint64_t pid = CurrentPid();
        State* cur = state_.load(std::memory_order_acquire);
        if (cur && cur->owner_pid == pid) return cur;
        State* fresh = new State(pid, DefaultInt4SpinIters());
        if (state_.compare_exchange_strong(cur, fresh,
                                           std::memory_order_acq_rel,
                                           std::memory_order_acquire)) {
            return fresh;
        }
        delete fresh;
        return cur;
    }

    static void EnsureWorkers(State* s, int needed) {
        const uint64_t init_gen = s->generation.load(std::memory_order_acquire);
        const int spin_iters = s->spin_iters;
        while (static_cast<int>(s->workers.size()) < needed) {
            const uint64_t worker_tid = s->workers.size() + 1;
            s->workers.emplace_back([s, worker_tid, init_gen, spin_iters]() {
                uint64_t seen_gen = init_gen;
                for (;;) {
                    for (int sp = 0; sp < spin_iters; ++sp) {
                        if (s->stop.load(std::memory_order_acquire) ||
                            s->generation.load(std::memory_order_acquire) !=
                                seen_gen)
                            break;
                        CpuRelax();
                    }
                    if (!s->stop.load(std::memory_order_acquire) &&
                        s->generation.load(std::memory_order_acquire) ==
                            seen_gen) {
                        std::unique_lock<std::mutex> lk(s->mu);
                        s->parked_workers.fetch_add(1,
                                                    std::memory_order_seq_cst);
                        while (!s->stop.load(std::memory_order_acquire) &&
                               s->generation.load(std::memory_order_seq_cst) ==
                                   seen_gen) {
                            s->cv_work.wait(lk);
                        }
                        s->parked_workers.fetch_sub(1,
                                                    std::memory_order_release);
                    }
                    if (s->stop.load(std::memory_order_acquire)) return;
                    seen_gen = s->generation.load(std::memory_order_acquire);
                    const uint64_t nt = s->active_threads;
                    if (worker_tid < nt && s->fn) s->fn(s->ctx, worker_tid, nt);
                    if (s->remaining.fetch_sub(1, std::memory_order_seq_cst) ==
                            1 &&
                        s->dispatcher_waiting.load(std::memory_order_seq_cst)) {
                        std::lock_guard<std::mutex> lk(s->mu);
                        s->cv_done.notify_one();
                    }
                }
            });
        }
    }

    void Dispatch(int threads, TaskFn fn, void* ctx) {
        const uint64_t nt = static_cast<uint64_t>(std::max(1, threads));
        State* s = EnsureState();
        std::lock_guard<std::mutex> guard(s->dispatch_mu);
        EnsureWorkers(s, static_cast<int>(nt - 1));
        s->fn = fn;
        s->ctx = ctx;
        s->active_threads = nt;
        s->remaining.store(static_cast<uint64_t>(s->workers.size()),
                           std::memory_order_release);
        s->generation.store(s->generation.load(std::memory_order_relaxed) + 1,
                            std::memory_order_seq_cst);
        if (s->parked_workers.load(std::memory_order_seq_cst) != 0) {
            std::lock_guard<std::mutex> lk(s->mu);
            s->cv_work.notify_all();
        }
        fn(ctx, uint64_t{0}, nt);
        for (int sp = 0; sp < s->spin_iters; ++sp) {
            if (s->remaining.load(std::memory_order_acquire) == 0) return;
            CpuRelax();
        }
        if (s->remaining.load(std::memory_order_acquire) != 0) {
            std::unique_lock<std::mutex> lk(s->mu);
            s->dispatcher_waiting.store(true, std::memory_order_seq_cst);
            while (s->remaining.load(std::memory_order_seq_cst) != 0) {
                s->cv_done.wait(lk);
            }
            s->dispatcher_waiting.store(false, std::memory_order_release);
        }
    }
};

inline constexpr uint64_t kMinParallelGroups = 2048;
inline constexpr size_t kMinParallelCrcBytes = 1u << 20;

template <typename ItemT, typename GroupFn>
void RunGroupParallel(const std::vector<uint64_t>& offsets, const ItemT* items,
                      int threads, GroupFn&& group_fn) {
    const uint64_t total = offsets.back();
    if (total == 0) return;
    const int use_threads =
        (threads > 1 && total >= kMinParallelGroups)
            ? static_cast<int>(std::min<uint64_t>(threads, total))
            : 1;
    if (use_threads <= 1) {
        for (size_t i = 0; i + 1 < offsets.size(); ++i) {
            const uint64_t count = offsets[i + 1] - offsets[i];
            for (uint64_t g = 0; g < count; ++g) group_fn(items[i], g);
        }
        return;
    }
    Int4WorkerPool::Instance().Run(use_threads, [&](uint64_t tid, uint64_t nt) {
        const uint64_t per = total / nt, extra = total % nt;
        uint64_t pos = tid * per + std::min(tid, extra);
        const uint64_t end = pos + per + (tid < extra ? 1u : 0u);
        if (pos >= end) return;
        size_t item_idx = static_cast<size_t>(
            std::upper_bound(offsets.begin(), offsets.end(), pos) -
            offsets.begin() - 1);
        while (pos < end) {
            const uint64_t upto = std::min(end, offsets[item_idx + 1]);
            for (; pos < upto; ++pos)
                group_fn(items[item_idx], pos - offsets[item_idx]);
            ++item_idx;
        }
    });
}

void WriteFrameHeader(uint8_t* dst, const Int4FrameHeader& header) {
    std::memset(dst, 0, kInt4HeaderBytes);
    std::memcpy(dst, kInt4Magic, sizeof(kInt4Magic));
    WriteLe16(dst + 8, header.version);
    dst[10] = static_cast<uint8_t>(header.dtype);
    dst[11] = header.flags;
    WriteLe32(dst + 12, header.group_size);
    WriteLe64(dst + 16, header.element_count);
    WriteLe64(dst + 24, header.payload_bytes);
    WriteLe32(dst + 32, header.payload_offset);
    WriteLe32(dst + 36, header.crc32);
}

struct CrcSpan {
    const void* data = nullptr;
    size_t size = 0;
};

std::vector<uint32_t> ComputeCrc32Batch(std::span<const CrcSpan> spans,
                                        int threads) {
    std::vector<uint32_t> out(spans.size(), 0u);
    size_t total_bytes = 0;
    for (const auto& s : spans) total_bytes += s.size;
    if (total_bytes == 0) return out;
#if defined(MOONCAKE_CPU_INT4_HAS_ZLIB)
    if (threads > 1 && total_bytes >= kMinParallelCrcBytes) {
        const size_t target_chunks =
            std::max<size_t>(spans.size(), static_cast<size_t>(threads));
        const size_t chunk_bytes = std::min<size_t>(
            8u << 20,
            std::max<size_t>(
                256u << 10, (total_bytes + target_chunks - 1) / target_chunks));
        struct ChunkTask {
            size_t span_idx;
            const Bytef* ptr;
            size_t len;
            uint32_t crc;
        };
        std::vector<ChunkTask> tasks;
        for (size_t i = 0; i < spans.size(); ++i) {
            const auto* base = reinterpret_cast<const Bytef*>(spans[i].data);
            for (size_t off = 0; off < spans[i].size; off += chunk_bytes) {
                tasks.push_back({i, base + off,
                                 std::min(chunk_bytes, spans[i].size - off),
                                 0u});
            }
        }
        if (tasks.size() > 1) {
            const int use_threads =
                static_cast<int>(std::min<size_t>(threads, tasks.size()));
            Int4WorkerPool::Instance().Run(use_threads, [&](uint64_t tid,
                                                            uint64_t nt) {
                const size_t per = tasks.size() / nt, extra = tasks.size() % nt;
                const size_t begin = tid * per + std::min<size_t>(tid, extra);
                const size_t end = begin + per + (tid < extra ? 1u : 0u);
                for (size_t t = begin; t < end; ++t) {
                    tasks[t].crc = static_cast<uint32_t>(
                        ::crc32_z(0u, tasks[t].ptr, tasks[t].len));
                }
            });
            for (const auto& t : tasks) {
                out[t.span_idx] = static_cast<uint32_t>(::crc32_combine(
                    out[t.span_idx], t.crc, static_cast<z_off_t>(t.len)));
            }
            return out;
        }
    }
#else
    (void)threads;
#endif
    for (size_t i = 0; i < spans.size(); ++i) {
        out[i] = ComputeInt4Crc32(spans[i].data, spans[i].size);
    }
    return out;
}

template <typename Item, typename GroupFn>
bool RunRawBatch(std::span<const Item> items, int threads, Int4CpuIsa isa,
                 std::string* err, GroupFn group_fn) {
    if (!ValidThreads(threads)) {
        if (err) *err = "threads must be in [1, 256]";
        return false;
    }
    if (!IsInt4IsaSupported(isa)) {
        if (err) *err = "Requested CPU ISA is unsupported on this host";
        return false;
    }
    std::vector<uint64_t> offsets(items.size() + 1, 0);
    for (size_t i = 0; i < items.size(); ++i) {
        if (!ValidDtype(items[i].dtype)) {
            if (err) *err = "Invalid Int4Dtype in raw batch item";
            return false;
        }
        if (items[i].element_count > 0 &&
            (!items[i].raw || !items[i].payload)) {
            if (err) *err = "Null buffer with positive element_count";
            return false;
        }
        const uint64_t groups = Int4GroupCount(items[i].element_count);
        if (groups > std::numeric_limits<uint64_t>::max() - offsets[i]) {
            if (err) *err = "Group count overflow";
            return false;
        }
        offsets[i + 1] = offsets[i] + groups;
    }
    RunGroupParallel(offsets, items.data(), threads,
                     [isa, group_fn](const Item& item, uint64_t g) {
                         group_fn(item, g, isa);
                     });
    return true;
}

}  // namespace

uint32_t ComputeInt4Crc32(const void* data, size_t size) {
    if (size == 0) return 0u;
#if defined(MOONCAKE_CPU_INT4_HAS_ZLIB)
    return static_cast<uint32_t>(
        ::crc32_z(0u, reinterpret_cast<const Bytef*>(data), size));
#else
    return FallbackCrc32(static_cast<const uint8_t*>(data), size);
#endif
}

int DefaultInt4Threads() {
    if (const char* env = std::getenv("MOONCAKE_CPU_INT4_THREADS");
        env && *env) {
        char* end = nullptr;
        const long parsed = std::strtol(env, &end, 10);
        if (end != env && *end == '\0' && parsed >= 1 && parsed <= 256) {
            return static_cast<int>(parsed);
        }
    }
    const unsigned hw = std::thread::hardware_concurrency();
    return std::max(1,
                    hw == 0 ? 1 : static_cast<int>(std::min<unsigned>(hw, 4)));
}

int DefaultInt4SpinIters() {
    if (const char* env = std::getenv("MOONCAKE_CPU_INT4_SPIN_ITERS");
        env && *env) {
        char* end = nullptr;
        const long parsed = std::strtol(env, &end, 10);
        if (end != env && *end == '\0' && parsed >= 0 && parsed <= 1000000) {
            return static_cast<int>(parsed);
        }
    }
    return 0;
}

bool IsInt4IsaSupported(Int4CpuIsa isa) {
    if (isa == Int4CpuIsa::Scalar) return true;
#if MOONCAKE_CPU_INT4_X86_SIMD
    if (isa == Int4CpuIsa::Avx2) return __builtin_cpu_supports("avx2");
    if (isa == Int4CpuIsa::Avx512) {
        return __builtin_cpu_supports("avx512f") &&
               __builtin_cpu_supports("avx512bw") &&
               __builtin_cpu_supports("avx512dq") &&
               __builtin_cpu_supports("avx512vl");
    }
#endif
    return false;
}

std::string_view Int4IsaName(Int4CpuIsa isa) {
    switch (isa) {
        case Int4CpuIsa::Avx512:
            return "avx512";
        case Int4CpuIsa::Avx2:
            return "avx2";
        case Int4CpuIsa::Scalar:
            return "scalar";
    }
    return "unknown";
}

Int4CpuIsa ParseInt4Isa(std::string_view name) {
    if (name.empty() || name == "auto") {
        if (IsInt4IsaSupported(Int4CpuIsa::Avx512)) return Int4CpuIsa::Avx512;
        if (IsInt4IsaSupported(Int4CpuIsa::Avx2)) return Int4CpuIsa::Avx2;
        return Int4CpuIsa::Scalar;
    }
    if (name == "scalar") return Int4CpuIsa::Scalar;
    if (name == "avx2" || name == "avx512") {
        const auto isa = name == "avx2" ? Int4CpuIsa::Avx2 : Int4CpuIsa::Avx512;
        if (!IsInt4IsaSupported(isa)) {
            throw std::invalid_argument("CPU does not support " +
                                        std::string(name));
        }
        return isa;
    }
    throw std::invalid_argument("Unknown CPU INT4 ISA: " + std::string(name));
}

Int4CpuIsa ResolveDefaultInt4Isa() {
    const char* env = std::getenv("MOONCAKE_CPU_INT4_ISA");
    return (env && *env) ? ParseInt4Isa(env) : ParseInt4Isa("auto");
}

std::vector<Int4CpuIsa> SupportedInt4Isas() {
    std::vector<Int4CpuIsa> out;
    if (IsInt4IsaSupported(Int4CpuIsa::Avx512))
        out.push_back(Int4CpuIsa::Avx512);
    if (IsInt4IsaSupported(Int4CpuIsa::Avx2)) out.push_back(Int4CpuIsa::Avx2);
    out.push_back(Int4CpuIsa::Scalar);
    return out;
}

bool ParseInt4FrameHeader(const void* frame, size_t frame_bytes,
                          Int4FrameHeader* out_header, std::string* err) {
    if (!out_header || !frame || frame_bytes < kInt4HeaderBytes) {
        if (err) *err = "Truncated MCINT4 frame header";
        return false;
    }
    const auto* b = static_cast<const uint8_t*>(frame);
    if (std::memcmp(b, kInt4Magic, sizeof(kInt4Magic)) != 0 ||
        ReadLe16(b + 8) != kInt4FormatVersion) {
        if (err) *err = "Invalid MCINT4 magic or version";
        return false;
    }
    const auto dtype = static_cast<Int4Dtype>(b[10]);
    const uint8_t flags = b[11];
    const uint32_t group_size = ReadLe32(b + 12);
    if (!ValidDtype(dtype) ||
        (flags & ~(kInt4FlagCrc32Present | kInt4FlagAsymOutlier64)) != 0 ||
        (flags & kInt4FlagAsymOutlier64) == 0 || group_size != kInt4GroupSize) {
        if (err) *err = "Unsupported MCINT4 dtype, flags, or group_size";
        return false;
    }
    const uint64_t element_count = ReadLe64(b + 16);
    const uint64_t payload_bytes = ReadLe64(b + 24);
    const uint32_t payload_offset = ReadLe32(b + 32);
    const uint32_t crc32 = ReadLe32(b + 36);
    for (size_t i = 40; i < kInt4HeaderBytes; ++i) {
        if (b[i] != 0) {
            if (err) *err = "Non-zero reserved bytes in MCINT4 header";
            return false;
        }
    }
    if (payload_offset < kInt4HeaderBytes ||
        payload_bytes != Int4PayloadBytes(element_count) ||
        payload_bytes > std::numeric_limits<size_t>::max() - payload_offset ||
        frame_bytes != static_cast<size_t>(payload_offset + payload_bytes)) {
        if (err) *err = "MCINT4 frame length or payload_bytes mismatch";
        return false;
    }
    *out_header = {kInt4FormatVersion, dtype,         flags,
                   group_size,         element_count, payload_bytes,
                   payload_offset,     crc32};
    return true;
}

bool EncodeInt4RawBatch(std::span<const Int4RawEncodeItem> items, int threads,
                        Int4CpuIsa isa, std::string* err) {
    return RunRawBatch(items, threads, isa, err, EncodeGroupDispatch);
}

bool DecodeInt4RawBatch(std::span<const Int4RawDecodeItem> items, int threads,
                        Int4CpuIsa isa, std::string* err) {
    return RunRawBatch(items, threads, isa, err, DecodeGroupDispatch);
}

Int4CodecResult EncodeInt4FrameInto(const void* raw, size_t raw_bytes,
                                    Int4Dtype dtype, void* dst_frame,
                                    size_t dst_capacity, int threads,
                                    Int4CpuIsa isa, uint32_t payload_offset,
                                    bool compute_crc) {
    const Int4FrameEncodeItem item{raw,          raw_bytes, dst_frame,
                                   dst_capacity, dtype,     payload_offset,
                                   compute_crc};
    return EncodeInt4FrameBatchInto(std::span(&item, 1), threads, isa).front();
}

Int4CodecResult EncodeInt4Frame(const void* raw, size_t raw_bytes,
                                Int4Dtype dtype,
                                std::vector<uint8_t>* out_frame, int threads,
                                Int4CpuIsa isa, uint32_t payload_offset,
                                bool compute_crc) {
    Int4CodecResult res;
    if (!out_frame || !ValidDtype(dtype) || payload_offset < kInt4HeaderBytes ||
        raw_bytes % Int4ElementBytes(dtype) != 0) {
        res.error = "Invalid out_frame, dtype, payload_offset, or alignment";
        return res;
    }
    out_frame->resize(Int4EncodedFrameBytes(raw_bytes / Int4ElementBytes(dtype),
                                            payload_offset));
    res = EncodeInt4FrameInto(raw, raw_bytes, dtype, out_frame->data(),
                              out_frame->size(), threads, isa, payload_offset,
                              compute_crc);
    if (!res.ok) out_frame->clear();
    return res;
}

Int4CodecResult DecodeInt4FrameInto(const void* frame, size_t frame_bytes,
                                    void* dst_raw, size_t dst_capacity,
                                    int threads, Int4CpuIsa isa,
                                    bool validate_crc, uint8_t expected_dtype,
                                    uint64_t expected_element_count) {
    const Int4FrameDecodeItem item{frame,
                                   frame_bytes,
                                   dst_raw,
                                   dst_capacity,
                                   validate_crc,
                                   expected_dtype,
                                   expected_element_count};
    return DecodeInt4FrameBatchInto(std::span(&item, 1), threads, isa).front();
}

std::vector<Int4CodecResult> EncodeInt4FrameBatchInto(
    std::span<const Int4FrameEncodeItem> items, int threads, Int4CpuIsa isa) {
    std::vector<Int4CodecResult> results(items.size());
    std::vector<size_t> valid_idx;
    std::vector<Int4RawEncodeItem> jobs;
    valid_idx.reserve(items.size());
    jobs.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& it = items[i];
        if (!ValidDtype(it.dtype) || it.payload_offset < kInt4HeaderBytes ||
            it.raw_bytes % Int4ElementBytes(it.dtype) != 0 ||
            (it.raw_bytes > 0 && !it.raw) || !it.dst_frame) {
            results[i].error = "Invalid encode item arguments";
            continue;
        }
        const uint64_t count = it.raw_bytes / Int4ElementBytes(it.dtype);
        if (it.dst_capacity < Int4EncodedFrameBytes(count, it.payload_offset)) {
            results[i].capacity_error = true;
            results[i].error = "Destination frame buffer smaller than required";
            continue;
        }
        auto* dst = static_cast<uint8_t*>(it.dst_frame);
        if (it.payload_offset > kInt4HeaderBytes) {
            std::memset(dst + kInt4HeaderBytes, 0,
                        it.payload_offset - kInt4HeaderBytes);
        }
        valid_idx.push_back(i);
        jobs.push_back({it.raw, dst + it.payload_offset, count, it.dtype});
    }
    if (!ValidThreads(threads) || !IsInt4IsaSupported(isa)) {
        for (size_t idx : valid_idx) {
            results[idx].error = "Invalid thread count or unsupported CPU ISA";
        }
        return results;
    }
    auto finish = [&](size_t idx, uint64_t count, uint32_t crc) {
        const auto& it = items[idx];
        const uint64_t plen = Int4PayloadBytes(count);
        const uint8_t flags = kInt4FlagAsymOutlier64 |
                              (it.compute_crc ? kInt4FlagCrc32Present : 0u);
        WriteFrameHeader(static_cast<uint8_t*>(it.dst_frame),
                         {kInt4FormatVersion, it.dtype, flags, kInt4GroupSize,
                          count, plen, it.payload_offset, crc});
        results[idx].ok = true;
        results[idx].bytes_written =
            static_cast<size_t>(it.payload_offset + plen);
    };

    uint64_t total_groups = 0, min_g = UINT64_MAX, max_g = 0;
    for (const auto& j : jobs) {
        const uint64_t g = Int4GroupCount(j.element_count);
        total_groups += g;
        min_g = std::min(min_g, g);
        max_g = std::max(max_g, g);
    }
    if (threads > 1 && valid_idx.size() >= static_cast<size_t>(threads) &&
        total_groups >= kMinParallelGroups && max_g <= 2 * min_g) {
        const int use_t = static_cast<int>(
            std::min<size_t>(static_cast<size_t>(threads), valid_idx.size()));
        Int4WorkerPool::Instance().Run(use_t, [&](uint64_t tid, uint64_t nt) {
            for (size_t k = tid; k < valid_idx.size(); k += nt) {
                const size_t idx = valid_idx[k];
                const uint64_t groups = Int4GroupCount(jobs[k].element_count);
                for (uint64_t g = 0; g < groups; ++g) {
                    EncodeGroupDispatch(jobs[k], g, isa);
                }
                const uint32_t crc =
                    items[idx].compute_crc
                        ? ComputeInt4Crc32(
                              jobs[k].payload,
                              Int4PayloadBytes(jobs[k].element_count))
                        : 0u;
                finish(idx, jobs[k].element_count, crc);
            }
        });
        return results;
    }

    std::string raw_err;
    if (!EncodeInt4RawBatch(jobs, threads, isa, &raw_err)) {
        for (size_t idx : valid_idx) results[idx].error = raw_err;
        return results;
    }
    std::vector<CrcSpan> spans;
    std::vector<size_t> crc_pos;
    for (size_t k = 0; k < valid_idx.size(); ++k) {
        if (items[valid_idx[k]].compute_crc) {
            spans.push_back(
                {jobs[k].payload, Int4PayloadBytes(jobs[k].element_count)});
            crc_pos.push_back(k);
        }
    }
    const auto crcs = ComputeCrc32Batch(spans, threads);
    std::vector<uint32_t> frame_crcs(valid_idx.size(), 0u);
    for (size_t j = 0; j < crc_pos.size(); ++j)
        frame_crcs[crc_pos[j]] = crcs[j];
    for (size_t k = 0; k < valid_idx.size(); ++k) {
        finish(valid_idx[k], jobs[k].element_count, frame_crcs[k]);
    }
    return results;
}

std::vector<Int4CodecResult> DecodeInt4FrameBatchInto(
    std::span<const Int4FrameDecodeItem> items, int threads, Int4CpuIsa isa) {
    std::vector<Int4CodecResult> results(items.size());
    struct Cand {
        size_t idx;
        Int4RawDecodeItem job;
        size_t out_bytes;
        uint32_t crc;
        uint64_t plen;
        bool check_crc;
    };
    std::vector<Cand> cands;
    cands.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        const auto& it = items[i];
        Int4FrameHeader hdr;
        std::string err;
        if (!ParseInt4FrameHeader(it.frame, it.frame_bytes, &hdr, &err)) {
            results[i].format_error = true;
            results[i].error = std::move(err);
            continue;
        }
        if ((it.expected_dtype &&
             it.expected_dtype != static_cast<uint8_t>(hdr.dtype)) ||
            (it.expected_element_count &&
             it.expected_element_count != hdr.element_count)) {
            results[i].format_error = true;
            results[i].error = "MCINT4 dtype or element_count mismatch";
            continue;
        }
        const uint64_t out_b = hdr.element_count * Int4ElementBytes(hdr.dtype);
        if (out_b > std::numeric_limits<size_t>::max() ||
            it.dst_capacity < static_cast<size_t>(out_b)) {
            results[i].capacity_error = true;
            results[i].error = "Destination buffer smaller than decoded bytes";
            continue;
        }
        if (out_b > 0 && !it.dst_raw) {
            results[i].error = "Destination raw pointer must not be null";
            continue;
        }
        cands.push_back(
            {i,
             {static_cast<const uint8_t*>(it.frame) + hdr.payload_offset,
              it.dst_raw, hdr.element_count, hdr.dtype},
             static_cast<size_t>(out_b),
             hdr.crc32,
             hdr.payload_bytes,
             it.validate_crc && (hdr.flags & kInt4FlagCrc32Present) != 0});
    }
    if (!ValidThreads(threads) || !IsInt4IsaSupported(isa)) {
        for (const auto& c : cands) {
            results[c.idx].error =
                "Invalid thread count or unsupported CPU ISA";
        }
        return results;
    }

    uint64_t total_groups = 0, min_g = UINT64_MAX, max_g = 0;
    for (const auto& c : cands) {
        const uint64_t g = Int4GroupCount(c.job.element_count);
        total_groups += g;
        min_g = std::min(min_g, g);
        max_g = std::max(max_g, g);
    }
    if (threads > 1 && cands.size() >= static_cast<size_t>(threads) &&
        total_groups >= kMinParallelGroups && max_g <= 2 * min_g) {
        const int use_t = static_cast<int>(
            std::min<size_t>(static_cast<size_t>(threads), cands.size()));
        Int4WorkerPool::Instance().Run(use_t, [&](uint64_t tid, uint64_t nt) {
            for (size_t k = tid; k < cands.size(); k += nt) {
                const auto& c = cands[k];
                if (c.check_crc &&
                    ComputeInt4Crc32(c.job.payload,
                                     static_cast<size_t>(c.plen)) != c.crc) {
                    results[c.idx].format_error = true;
                    results[c.idx].error = "MCINT4 payload CRC32 mismatch";
                    continue;
                }
                const uint64_t groups = Int4GroupCount(c.job.element_count);
                for (uint64_t g = 0; g < groups; ++g) {
                    DecodeGroupDispatch(c.job, g, isa);
                }
                results[c.idx].ok = true;
                results[c.idx].bytes_written = c.out_bytes;
            }
        });
        return results;
    }

    std::vector<CrcSpan> spans;
    std::vector<size_t> crc_pos;
    for (size_t k = 0; k < cands.size(); ++k) {
        if (cands[k].check_crc) {
            spans.push_back(
                {cands[k].job.payload, static_cast<size_t>(cands[k].plen)});
            crc_pos.push_back(k);
        }
    }
    const auto actual_crcs = ComputeCrc32Batch(spans, threads);
    std::vector<bool> crc_ok(cands.size(), true);
    for (size_t j = 0; j < crc_pos.size(); ++j) {
        const size_t ck = crc_pos[j];
        if (actual_crcs[j] != cands[ck].crc) {
            crc_ok[ck] = false;
            results[cands[ck].idx].format_error = true;
            results[cands[ck].idx].error = "MCINT4 payload CRC32 mismatch";
        }
    }
    std::vector<size_t> valid_idx;
    std::vector<Int4RawDecodeItem> jobs;
    for (size_t k = 0; k < cands.size(); ++k) {
        if (!crc_ok[k]) continue;
        valid_idx.push_back(cands[k].idx);
        jobs.push_back(cands[k].job);
        results[cands[k].idx].bytes_written = cands[k].out_bytes;
    }
    std::string raw_err;
    if (!DecodeInt4RawBatch(jobs, threads, isa, &raw_err)) {
        for (size_t idx : valid_idx) {
            results[idx].bytes_written = 0;
            results[idx].error = raw_err;
        }
        return results;
    }
    for (size_t idx : valid_idx) results[idx].ok = true;
    return results;
}

}  // namespace mooncake::compression
