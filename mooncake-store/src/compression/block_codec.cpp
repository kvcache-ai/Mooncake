#include "compression/block_codec.h"
#include "transform.h"

#include <zlib.h>

#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>
#include <vector>

namespace mooncake::compression {
namespace {
constexpr size_t kChunk = 32768;
constexpr std::string_view kMagic = "MCKD";
constexpr uint8_t kVersion = 1;
constexpr uint8_t kCodecRawDeflate = 1;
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

tl::expected<void, ErrorCode> Transform(std::span<CodecBlock> blocks,
                                        bool compress, Backend backend) {
    if (backend == Backend::Qat) {
        if (std::all_of(blocks.begin(), blocks.end(),
                        [](const auto& block) { return block.raw; }))
            return {};
#ifdef MOONCAKE_STORE_QAT
        QatTransform(blocks, compress);
        return {};
#else
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
#endif
    }
    for (auto& block : blocks)
        if (!block.raw)
            block.output = ZlibTransform(block.input, block.capacity, compress);
    return {};
}
}  // namespace

template <typename Operation>
Result RunCodec(Operation operation) {
    try {
        return operation();
    } catch (const std::invalid_argument&) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    } catch (const std::length_error&) {
        return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
    } catch (const std::bad_alloc&) {
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    } catch (const std::runtime_error&) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

static Result EncodeImpl(std::string_view input, Backend backend) {
    if (input.size() > UINT32_MAX)
        return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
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
        auto status = Transform(blocks, true, backend);
        if (!status) return tl::unexpected(status.error());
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
    out.append(2, '\0');
    Append32(out, input.size());
    Append32(out, crc32_z(0, reinterpret_cast<const Bytef*>(input.data()),
                          input.size()));
    out.reserve(kHeader + chunks * kChunkEntry + payload.size());
    out += table;
    out += payload;
    return out;
}

static Result DecodeImpl(std::string_view frame, Backend backend,
                         size_t max_output) {
    if (frame.size() < kHeader || !frame.starts_with(kMagic))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    frame.remove_prefix(kMagic.size());
    const auto flags = static_cast<uint8_t>(frame[2]);
    if (static_cast<uint8_t>(frame[0]) != kVersion ||
        static_cast<uint8_t>(frame[1]) != kCodecRawDeflate || flags != 0 ||
        frame[3])
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    frame.remove_prefix(4);
    const size_t size = Read32(frame);
    const auto checksum = Read32(frame);
    if (size > max_output) return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);

    // Validate the whole chunk table before inflating anything.
    const size_t chunks = (size + kChunk - 1) / kChunk;
    if (frame.size() / kChunkEntry < chunks)
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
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
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        table[index] = {kind == kChunkDeflate, stored};
        payload += stored;
    }
    if (payload != frame.size())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);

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
        auto status = Transform(blocks, false, backend);
        if (!status) return tl::unexpected(status.error());
        for (const auto& block : blocks) {
            out.append(block.raw ? block.input
                                 : std::string_view(block.output));
            if (backend == Backend::Qat) {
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
    if (backend != Backend::Qat)
        actual_checksum =
            crc32_z(0, reinterpret_cast<const Bytef*>(out.data()), size);
    if (actual_checksum != checksum)
        return tl::unexpected(ErrorCode::CHECKSUM_MISMATCH);
    return out;
}

Result Encode(std::string_view input, Backend backend) {
    return RunCodec([&] { return EncodeImpl(input, backend); });
}

Result Decode(std::string_view frame, Backend backend, size_t max_output) {
    return RunCodec([&] { return DecodeImpl(frame, backend, max_output); });
}
}  // namespace mooncake::compression
