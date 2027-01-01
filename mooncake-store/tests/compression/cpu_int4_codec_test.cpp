#include "compression/cpu_int4_codec.h"

#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <vector>

namespace mooncake::compression {
namespace {

TEST(CpuInt4CodecTest, HeaderAndFormatValidation) {
    EXPECT_EQ(kInt4GroupSize, 64u);
    EXPECT_EQ(kInt4HeaderBytes, 64u);
    EXPECT_EQ(Int4PayloadBytes(0), 0u);
    EXPECT_EQ(Int4PayloadBytes(64), 32u + 13u);
    EXPECT_EQ(Int4PayloadBytes(65), 33u + 26u);

    std::vector<uint16_t> raw(128, 0x3f80);
    std::vector<uint8_t> frame;
    auto enc = EncodeInt4Frame(raw.data(), raw.size() * 2, Int4Dtype::BFloat16,
                               &frame, 1, Int4CpuIsa::Scalar, 64, true);
    ASSERT_TRUE(enc.ok) << enc.error;
    Int4FrameHeader hdr;
    std::string err;
    ASSERT_TRUE(ParseInt4FrameHeader(frame.data(), frame.size(), &hdr, &err))
        << err;
    EXPECT_EQ(hdr.group_size, 64u);
    EXPECT_EQ(hdr.element_count, 128u);
    EXPECT_EQ(hdr.flags, kInt4FlagAsymOutlier64 | kInt4FlagCrc32Present);

    // Legacy / missing flag bit 0x08 must be rejected.
    auto bad_flag = frame;
    bad_flag[11] = kInt4FlagCrc32Present | 4u;
    EXPECT_FALSE(
        ParseInt4FrameHeader(bad_flag.data(), bad_flag.size(), &hdr, &err));

    // CRC corruption must fail decode.
    auto corrupt = frame;
    corrupt.back() ^= 0x55;
    std::vector<uint16_t> dst(128, 0);
    auto dec = DecodeInt4FrameInto(corrupt.data(), corrupt.size(), dst.data(),
                                   dst.size() * 2, 1, Int4CpuIsa::Scalar, true);
    EXPECT_FALSE(dec.ok);
    EXPECT_TRUE(dec.format_error);
}

TEST(CpuInt4CodecTest, OutlierPreservedAndAllIsasBitExact) {
    const auto isas = SupportedInt4Isas();
    std::mt19937 rng(42);
    std::uniform_real_distribution<float> dist(-4.0f, 4.0f);

    std::vector<float> f32(256 + 19);
    for (size_t i = 0; i < f32.size(); ++i) f32[i] = dist(rng);
    f32[17] = 420.0f;   // positive KV outlier
    f32[91] = -380.0f;  // negative KV outlier
    f32[128] = 0.0f;    // tie-heavy constant group
    for (int i = 128; i < 192; ++i) f32[i] = 3.5f;
    f32[195] = std::numeric_limits<float>::quiet_NaN();
    f32[256] = 1.25f;

    std::vector<uint8_t> ref_frame, ref_dec(f32.size() * 4);
    ASSERT_TRUE(EncodeInt4Frame(f32.data(), f32.size() * 4, Int4Dtype::Float32,
                                &ref_frame, 1, Int4CpuIsa::Scalar, 64, true)
                    .ok);
    ASSERT_TRUE(DecodeInt4FrameInto(ref_frame.data(), ref_frame.size(),
                                    ref_dec.data(), ref_dec.size(), 1,
                                    Int4CpuIsa::Scalar, true)
                    .ok);
    float restored[256 + 19]{};
    std::memcpy(restored, ref_dec.data(), ref_dec.size());
    EXPECT_FLOAT_EQ(restored[17], 420.0f);
    EXPECT_FLOAT_EQ(restored[91], -380.0f);
    EXPECT_FLOAT_EQ(restored[150], 3.5f);
    EXPECT_LT(std::fabs(restored[18] - f32[18]), 0.6f);

    for (Int4CpuIsa isa : isas) {
        for (int threads : {1, 2, 4}) {
            std::vector<uint8_t> frame, dec(f32.size() * 4);
            ASSERT_TRUE(EncodeInt4Frame(f32.data(), f32.size() * 4,
                                        Int4Dtype::Float32, &frame, threads,
                                        isa, 64, true)
                            .ok);
            EXPECT_EQ(frame, ref_frame) << "ISA=" << Int4IsaName(isa);
            ASSERT_TRUE(DecodeInt4FrameInto(frame.data(), frame.size(),
                                            dec.data(), dec.size(), threads,
                                            isa, true)
                            .ok);
            EXPECT_EQ(dec, ref_dec) << "ISA=" << Int4IsaName(isa);
        }
    }
}

TEST(CpuInt4CodecTest, ExtremeFloatAndAllBf16Fp16PatternsBitExact) {
    const auto isas = SupportedInt4Isas();
    // Extreme FP32 +-FLT_MAX overflow path + signed zero mix
    std::vector<float> extreme(128, 0.0f);
    extreme[0] = -std::numeric_limits<float>::max();
    extreme[1] = std::numeric_limits<float>::max();
    extreme[2] = 1e38f;
    extreme[64] = -0.0f;
    extreme[65] = +0.0f;
    std::vector<uint8_t> f_ref, d_ref(extreme.size() * 4);
    ASSERT_TRUE(EncodeInt4Frame(extreme.data(), extreme.size() * 4,
                                Int4Dtype::Float32, &f_ref, 1,
                                Int4CpuIsa::Scalar, 64, true)
                    .ok);
    ASSERT_TRUE(DecodeInt4FrameInto(f_ref.data(), f_ref.size(), d_ref.data(),
                                    d_ref.size(), 1, Int4CpuIsa::Scalar, true)
                    .ok);
    for (Int4CpuIsa isa : isas) {
        std::vector<uint8_t> f, d(extreme.size() * 4);
        ASSERT_TRUE(EncodeInt4Frame(extreme.data(), extreme.size() * 4,
                                    Int4Dtype::Float32, &f, 1, isa, 64, true)
                        .ok);
        ASSERT_TRUE(DecodeInt4FrameInto(f.data(), f.size(), d.data(), d.size(),
                                        1, isa, true)
                        .ok);
        EXPECT_EQ(f, f_ref) << "FP32 extreme encode ISA=" << Int4IsaName(isa);
        EXPECT_EQ(d, d_ref) << "FP32 extreme decode ISA=" << Int4IsaName(isa);
    }

    // All 65536 bit patterns for BF16 and FP16
    std::vector<uint16_t> all16(65536);
    for (uint32_t i = 0; i < 65536; ++i) all16[i] = static_cast<uint16_t>(i);
    for (Int4Dtype dt : {Int4Dtype::BFloat16, Int4Dtype::Float16}) {
        std::vector<uint8_t> rf, rd(all16.size() * 2);
        ASSERT_TRUE(EncodeInt4Frame(all16.data(), all16.size() * 2, dt, &rf, 1,
                                    Int4CpuIsa::Scalar, 64, true)
                        .ok);
        ASSERT_TRUE(DecodeInt4FrameInto(rf.data(), rf.size(), rd.data(),
                                        rd.size(), 1, Int4CpuIsa::Scalar, true)
                        .ok);
        for (Int4CpuIsa isa : isas) {
            std::vector<uint8_t> f, d(all16.size() * 2);
            ASSERT_TRUE(EncodeInt4Frame(all16.data(), all16.size() * 2, dt, &f,
                                        1, isa, 64, true)
                            .ok);
            ASSERT_TRUE(DecodeInt4FrameInto(f.data(), f.size(), d.data(),
                                            d.size(), 1, isa, true)
                            .ok);
            EXPECT_EQ(f, rf) << "dt=" << int(dt) << " ISA=" << Int4IsaName(isa);
            EXPECT_EQ(d, rd) << "dt=" << int(dt) << " ISA=" << Int4IsaName(isa);
        }
    }
}

TEST(CpuInt4CodecTest, BatchEncodeAndDecodeInto) {
    std::vector<uint16_t> a(1024, 0x4000), b(513, 0x3f80);
    std::vector<uint8_t> fa(Int4EncodedFrameBytes(a.size())),
        fb(Int4EncodedFrameBytes(b.size()));
    std::vector<Int4FrameEncodeItem> enc_items = {
        {a.data(), a.size() * 2, fa.data(), fa.size(), Int4Dtype::BFloat16, 64,
         true},
        {b.data(), b.size() * 2, fb.data(), fb.size(), Int4Dtype::BFloat16, 64,
         true},
    };
    auto er = EncodeInt4FrameBatchInto(enc_items, 2, ResolveDefaultInt4Isa());
    ASSERT_TRUE(er[0].ok && er[1].ok);

    std::vector<uint16_t> da(a.size()), db(b.size());
    auto bad_fb = fb;
    bad_fb.back() ^= 1;
    std::vector<Int4FrameDecodeItem> dec_items = {
        {fa.data(), fa.size(), da.data(), da.size() * 2, true,
         static_cast<uint8_t>(Int4Dtype::BFloat16), a.size()},
        {bad_fb.data(), bad_fb.size(), db.data(), db.size() * 2, true,
         static_cast<uint8_t>(Int4Dtype::BFloat16), b.size()},
    };
    auto dr = DecodeInt4FrameBatchInto(dec_items, 2, ResolveDefaultInt4Isa());
    EXPECT_TRUE(dr[0].ok);
    EXPECT_FALSE(dr[1].ok);
    EXPECT_TRUE(dr[1].format_error);
    EXPECT_EQ(da, a);
}

}  // namespace
}  // namespace mooncake::compression
