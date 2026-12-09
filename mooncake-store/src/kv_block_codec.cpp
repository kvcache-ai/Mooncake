#include "kv_block_codec.h"
#include "kv_transform.h"

#include <zlib.h>

#include <algorithm>
#include <array>
#include <cstdlib>
#include <stdexcept>
#include <utility>
#include <vector>

namespace mooncake::kv {
namespace {
constexpr size_t kChunk = 32768;
constexpr std::string_view kMagic = "MCKD";
constexpr uint8_t kVersion = 1;
constexpr uint8_t kCodecRawDeflate = 1;
constexpr uint8_t kNoChecksum = 1;
constexpr uint8_t kChunkRaw = 0;
constexpr uint8_t kChunkDeflate = 1;
constexpr size_t kHeader = 16;
constexpr size_t kChunkEntry = 5;

uint32_t CombineChunkChecksum(uint32_t previous, uint32_t chunk, size_t size) {
    if (size != kChunk) return crc32_combine(previous, chunk, size);
    static const auto shifts = [] {
        std::array<uint32_t, 32> basis{};
        for (size_t bit = 0; bit < basis.size(); ++bit)
            basis[bit] = crc32_combine(uint32_t{1} << bit, 0, kChunk);
        return basis;
    }();
    for (size_t bit = 0; previous; ++bit, previous >>= 1)
        if (previous & 1) chunk ^= shifts[bit];
    return chunk;
}

void Append32(std::string& out, uint32_t value) {
    for (unsigned shift = 0; shift < 32; shift += 8)
        out.push_back(static_cast<char>(value >> shift));
}

uint32_t Read32(std::string_view& in) {
    if (in.size() < 4) throw std::invalid_argument("truncated KV header");
    uint32_t value = 0;
    for (unsigned shift = 0; shift < 32; shift += 8)
        value |= uint32_t(static_cast<unsigned char>(in[shift / 8])) << shift;
    in.remove_prefix(4);
    return value;
}

std::string ZlibTransform(std::string_view input, size_t capacity,
                          bool compress) {
    std::string out(capacity, '\0');
    z_stream stream{};
    int status = compress ? deflateInit2(&stream, 1, Z_DEFLATED, -15, 8,
                                         Z_DEFAULT_STRATEGY)
                          : inflateInit2(&stream, -15);
    if (status != Z_OK) throw std::runtime_error("zlib initialization failed");
    stream.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(input.data()));
    stream.avail_in = input.size();
    stream.next_out = reinterpret_cast<Bytef*>(out.data());
    stream.avail_out = out.size();
    status = compress ? deflate(&stream, Z_FINISH) : inflate(&stream, Z_FINISH);
    if (compress)
        deflateEnd(&stream);
    else
        inflateEnd(&stream);
    if (status != Z_STREAM_END || stream.avail_in != 0 ||
        (!compress && stream.total_out != capacity))
        throw std::runtime_error("invalid KV DEFLATE stream");
    out.resize(stream.total_out);
    return out;
}

size_t Depth(Backend backend) {
#ifdef MOONCAKE_STORE_QAT
    if (backend == Backend::Qat) return QatDepth();
#endif
    return 1;
}

void Transform(std::span<CodecBlock> blocks, bool compress, Backend backend) {
    if (backend == Backend::Qat) {
        if (std::all_of(blocks.begin(), blocks.end(),
                        [](const auto& block) { return block.raw; }))
            return;
#ifdef MOONCAKE_STORE_QAT
        return QatTransform(blocks, compress);
#else
        throw std::runtime_error("Mooncake built without QAT");
#endif
    }
    for (auto& block : blocks)
        if (!block.raw)
            block.output = ZlibTransform(block.input, block.capacity, compress);
}
}  // namespace

bool TestChecksumEnabled() {
    static const bool enabled = [] {
        const char* value = std::getenv("MC_KV_CODEC_TEST_CRC");
        return value && std::string_view(value) == "1";
    }();
    return enabled;
}

std::string Encode(std::string_view input, Backend backend) {
    if (input.size() > UINT32_MAX)
        throw std::length_error("KV object too large");
    const size_t chunks = (input.size() + kChunk - 1) / kChunk;
    std::string table, payload;
    std::array<CodecBlock, kMaxQatDepth> storage;
    const auto depth = Depth(backend);
    for (size_t first = 0; first < chunks; first += depth) {
        auto blocks = std::span(storage).first(std::min(depth, chunks - first));
        for (size_t index = 0; index < blocks.size(); ++index) {
            auto chunk = input.substr((first + index) * kChunk, kChunk);
            blocks[index].input = chunk;
            blocks[index].capacity = compressBound(chunk.size());
        }
        Transform(blocks, true, backend);
        for (const auto& block : blocks) {
            auto chunk = block.input;
            const auto& encoded = block.output;
            bool raw = encoded.size() >= chunk.size();
            table.push_back(static_cast<char>(raw ? kChunkRaw : kChunkDeflate));
            Append32(table, raw ? chunk.size() : encoded.size());
            payload.append(raw ? chunk : std::string_view(encoded));
        }
    }
    std::string out(kMagic);
    out.push_back(static_cast<char>(kVersion));
    out.push_back(static_cast<char>(kCodecRawDeflate));
    const bool checked = TestChecksumEnabled();
    out.push_back(checked ? 0 : kNoChecksum);
    out.push_back('\0');
    Append32(out, input.size());
    Append32(out, checked
                      ? crc32_z(0, reinterpret_cast<const Bytef*>(input.data()),
                                input.size())
                      : 0);
    out.reserve(kHeader + chunks * kChunkEntry + payload.size());
    out += table;
    out += payload;
    return out;
}

std::string Decode(std::string_view frame, Backend backend, size_t max_output) {
    if (frame.size() < kHeader || !frame.starts_with(kMagic))
        throw std::invalid_argument("unknown KV format");
    frame.remove_prefix(kMagic.size());
    const auto flags = static_cast<uint8_t>(frame[2]);
    if (static_cast<uint8_t>(frame[0]) != kVersion ||
        static_cast<uint8_t>(frame[1]) != kCodecRawDeflate ||
        flags > kNoChecksum || frame[3])
        throw std::invalid_argument("unsupported KV codec");
    frame.remove_prefix(4);
    const size_t size = Read32(frame);
    const auto checksum = Read32(frame);
    const bool verify = TestChecksumEnabled();
    if (flags == kNoChecksum && (verify || checksum != 0))
        throw std::invalid_argument("missing or malformed KV checksum");
    if (size > max_output) throw std::length_error("KV output exceeds limit");

    // Validate the whole chunk table before inflating anything.
    const size_t chunks = (size + kChunk - 1) / kChunk;
    if (frame.size() / kChunkEntry < chunks)
        throw std::invalid_argument("truncated KV chunk table");
    std::vector<std::pair<bool, size_t>> table(chunks);
    size_t payload = 0;
    for (size_t index = 0; index < chunks; ++index) {
        const auto kind = static_cast<uint8_t>(frame[0]);
        frame.remove_prefix(1);
        const size_t stored = Read32(frame);
        const size_t logical = std::min(kChunk, size - index * kChunk);
        if ((kind == kChunkRaw && stored != logical) ||
            (kind == kChunkDeflate && (stored == 0 || stored >= logical)) ||
            kind > kChunkDeflate)
            throw std::invalid_argument("invalid KV chunk entry");
        table[index] = {kind == kChunkDeflate, stored};
        payload += stored;
    }
    if (payload != frame.size())
        throw std::invalid_argument("KV payload length mismatch");

    std::string out;
    out.reserve(size);
    uint32_t actual_checksum = 0;
    std::array<CodecBlock, kMaxQatDepth> storage;
    const auto depth = Depth(backend);
    for (size_t first = 0; first < chunks; first += depth) {
        auto blocks = std::span(storage).first(std::min(depth, chunks - first));
        for (size_t index = 0; index < blocks.size(); ++index) {
            const auto [deflated, stored] = table[first + index];
            auto& block = blocks[index];
            block.input = frame.substr(0, stored);
            block.capacity = std::min(kChunk, size - (first + index) * kChunk);
            block.raw = !deflated;
            frame.remove_prefix(stored);
        }
        Transform(blocks, false, backend);
        for (const auto& block : blocks) {
            out.append(block.raw ? block.input
                                 : std::string_view(block.output));
            if (verify && backend == Backend::Qat) {
                if (block.raw)
                    actual_checksum = crc32_z(
                        actual_checksum,
                        reinterpret_cast<const Bytef*>(block.input.data()),
                        block.capacity);
                else
                    actual_checksum = CombineChunkChecksum(
                        actual_checksum, block.checksum, block.capacity);
            }
        }
    }
    if (verify && backend != Backend::Qat)
        actual_checksum =
            crc32_z(0, reinterpret_cast<const Bytef*>(out.data()), size);
    if (verify && actual_checksum != checksum)
        throw std::invalid_argument("KV original-byte checksum mismatch");
    return out;
}

}  // namespace mooncake::kv
