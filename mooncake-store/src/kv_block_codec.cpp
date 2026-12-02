#include "kv_block_codec.h"

#include <zlib.h>

#include <algorithm>
#include <stdexcept>
#include <utility>
#include <vector>

namespace mooncake::kv {
#ifdef MOONCAKE_STORE_QAT
std::string QatTransform(std::string_view input, size_t capacity,
                         bool compress);
#endif
namespace {
constexpr size_t kChunk = 32768;
constexpr std::string_view kMagic = "MCKD";
constexpr uint8_t kVersion = 1;
constexpr uint8_t kCodecRawDeflate = 1;
constexpr uint8_t kChunkRaw = 0;
constexpr uint8_t kChunkDeflate = 1;
constexpr size_t kHeader = 16;
constexpr size_t kChunkEntry = 5;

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

std::string Transform(std::string_view input, size_t capacity, bool compress,
                      Backend backend) {
    if (backend == Backend::Qat) {
#ifdef MOONCAKE_STORE_QAT
        return QatTransform(input, capacity, compress);
#else
        throw std::runtime_error("Mooncake built without QAT");
#endif
    }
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
}  // namespace

std::string Encode(std::string_view input, Backend backend) {
    if (input.size() > UINT32_MAX)
        throw std::length_error("KV object too large");
    const size_t chunks = (input.size() + kChunk - 1) / kChunk;
    std::string table, payload;
    for (size_t offset = 0; offset < input.size(); offset += kChunk) {
        auto chunk = input.substr(offset, kChunk);
        auto encoded =
            Transform(chunk, compressBound(chunk.size()), true, backend);
        bool raw = encoded.size() >= chunk.size();
        table.push_back(static_cast<char>(raw ? kChunkRaw : kChunkDeflate));
        Append32(table, raw ? chunk.size() : encoded.size());
        payload.append(raw ? chunk : std::string_view(encoded));
    }
    std::string out(kMagic);
    out.push_back(static_cast<char>(kVersion));
    out.push_back(static_cast<char>(kCodecRawDeflate));
    out.append(2, '\0');
    Append32(out, input.size());
    Append32(out, crc32_z(0, reinterpret_cast<const Bytef*>(input.data()),
                          input.size()));
    out.reserve(kHeader + chunks * kChunkEntry + payload.size());
    out += table;
    out += payload;
    return out;
}

std::string Decode(std::string_view frame, Backend backend, size_t max_output) {
    if (frame.size() < kHeader || !frame.starts_with(kMagic))
        throw std::invalid_argument("unknown KV format");
    frame.remove_prefix(kMagic.size());
    if (static_cast<uint8_t>(frame[0]) != kVersion ||
        static_cast<uint8_t>(frame[1]) != kCodecRawDeflate || frame[2] ||
        frame[3])
        throw std::invalid_argument("unsupported KV codec");
    frame.remove_prefix(4);
    const size_t size = Read32(frame);
    const auto checksum = Read32(frame);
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
    for (size_t index = 0; index < chunks; ++index) {
        const auto [deflated, stored] = table[index];
        const size_t logical = std::min(kChunk, size - index * kChunk);
        if (deflated)
            out += Transform(frame.substr(0, stored), logical, false, backend);
        else
            out.append(frame.substr(0, stored));
        frame.remove_prefix(stored);
    }
    if (crc32_z(0, reinterpret_cast<const Bytef*>(out.data()), size) !=
        checksum)
        throw std::invalid_argument("KV original-byte checksum mismatch");
    return out;
}

}  // namespace mooncake::kv
