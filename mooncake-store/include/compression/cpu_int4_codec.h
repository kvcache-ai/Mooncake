#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace mooncake::compression {

enum class Int4Dtype : uint8_t {
    BFloat16 = 1,
    Float32 = 2,
    Float16 = 3,
};

enum class Int4CpuIsa : uint8_t {
    Scalar = 0,
    Avx2 = 2,
    Avx512 = 5,
};

inline constexpr uint32_t kInt4GroupSize = 64;
inline constexpr size_t kInt4MetaBytes =
    13;  // scale, q_min, outlier (fp32), idx (u8)
inline constexpr size_t kInt4HeaderBytes = 64;
inline constexpr uint16_t kInt4FormatVersion = 1;
inline constexpr uint8_t kInt4FlagCrc32Present = 1u;
inline constexpr uint8_t kInt4FlagAsymOutlier64 = 8u;
inline constexpr const char* kCpuInt4FormatId = "cpu-int4-g64-v1";
inline constexpr uint8_t kInt4Magic[8] = {'M', 'C', 'I', 'N', 'T', '4', 0, 0};

struct Int4FrameHeader {
    uint16_t version = kInt4FormatVersion;
    Int4Dtype dtype = Int4Dtype::BFloat16;
    uint8_t flags = 0;
    uint32_t group_size = kInt4GroupSize;
    uint64_t element_count = 0;
    uint64_t payload_bytes = 0;
    uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes);
    uint32_t crc32 = 0;
};

struct Int4CodecResult {
    bool ok = false;
    bool format_error = false;
    bool capacity_error = false;
    size_t bytes_written = 0;
    std::string error;
};

struct Int4RawEncodeItem {
    const void* raw = nullptr;
    void* payload = nullptr;
    uint64_t element_count = 0;
    Int4Dtype dtype = Int4Dtype::BFloat16;
};

struct Int4RawDecodeItem {
    const void* payload = nullptr;
    void* raw = nullptr;
    uint64_t element_count = 0;
    Int4Dtype dtype = Int4Dtype::BFloat16;
};

struct Int4FrameEncodeItem {
    const void* raw = nullptr;
    size_t raw_bytes = 0;
    void* dst_frame = nullptr;
    size_t dst_capacity = 0;
    Int4Dtype dtype = Int4Dtype::BFloat16;
    uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes);
    bool compute_crc = true;
};

struct Int4FrameDecodeItem {
    const void* frame = nullptr;
    size_t frame_bytes = 0;
    void* dst_raw = nullptr;
    size_t dst_capacity = 0;
    bool validate_crc = true;
    uint8_t expected_dtype = 0;
    uint64_t expected_element_count = 0;
};

constexpr size_t Int4ElementBytes(Int4Dtype dtype) {
    return dtype == Int4Dtype::Float32 ? 4 : 2;
}

constexpr uint64_t Int4GroupCount(uint64_t element_count) {
    return element_count == 0 ? 0 : (element_count - 1) / kInt4GroupSize + 1;
}

constexpr uint64_t Int4PackedBytes(uint64_t element_count) {
    return element_count == 0 ? 0 : (element_count - 1) / 2 + 1;
}

constexpr uint64_t Int4PayloadBytes(uint64_t element_count) {
    return Int4PackedBytes(element_count) +
           Int4GroupCount(element_count) * kInt4MetaBytes;
}

constexpr size_t Int4EncodedFrameBytes(
    uint64_t element_count,
    uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes)) {
    return static_cast<size_t>(payload_offset) +
           static_cast<size_t>(Int4PayloadBytes(element_count));
}

uint32_t ComputeInt4Crc32(const void* data, size_t size);

int DefaultInt4Threads();
int DefaultInt4SpinIters();
bool IsInt4IsaSupported(Int4CpuIsa isa);
std::string_view Int4IsaName(Int4CpuIsa isa);
Int4CpuIsa ParseInt4Isa(std::string_view name);
Int4CpuIsa ResolveDefaultInt4Isa();
std::vector<Int4CpuIsa> SupportedInt4Isas();

bool ParseInt4FrameHeader(const void* frame, size_t frame_bytes,
                          Int4FrameHeader* out_header,
                          std::string* err = nullptr);

bool EncodeInt4RawBatch(std::span<const Int4RawEncodeItem> items, int threads,
                        Int4CpuIsa isa, std::string* err = nullptr);

bool DecodeInt4RawBatch(std::span<const Int4RawDecodeItem> items, int threads,
                        Int4CpuIsa isa, std::string* err = nullptr);

Int4CodecResult EncodeInt4Frame(
    const void* raw, size_t raw_bytes, Int4Dtype dtype,
    std::vector<uint8_t>* out_frame, int threads = 1,
    Int4CpuIsa isa = ResolveDefaultInt4Isa(),
    uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes),
    bool compute_crc = true);

Int4CodecResult EncodeInt4FrameInto(
    const void* raw, size_t raw_bytes, Int4Dtype dtype, void* dst_frame,
    size_t dst_capacity, int threads = 1,
    Int4CpuIsa isa = ResolveDefaultInt4Isa(),
    uint32_t payload_offset = static_cast<uint32_t>(kInt4HeaderBytes),
    bool compute_crc = true);

Int4CodecResult DecodeInt4FrameInto(const void* frame, size_t frame_bytes,
                                    void* dst_raw, size_t dst_capacity,
                                    int threads = 1,
                                    Int4CpuIsa isa = ResolveDefaultInt4Isa(),
                                    bool validate_crc = true,
                                    uint8_t expected_dtype = 0,
                                    uint64_t expected_element_count = 0);

std::vector<Int4CodecResult> EncodeInt4FrameBatchInto(
    std::span<const Int4FrameEncodeItem> items, int threads, Int4CpuIsa isa);

std::vector<Int4CodecResult> DecodeInt4FrameBatchInto(
    std::span<const Int4FrameDecodeItem> items, int threads, Int4CpuIsa isa);

}  // namespace mooncake::compression
