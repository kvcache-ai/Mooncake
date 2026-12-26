#include "compression/block_codec.h"

#include <zlib.h>

#include <cstring>
#include <future>
#include <iostream>
#include <random>
#include <stdexcept>

using mooncake::ErrorCode;
using mooncake::compression::Backend;
using mooncake::compression::Decode;
using mooncake::compression::DecodeInto;

namespace {
void Require(bool condition, const char* what) {
    if (!condition) throw std::runtime_error(what);
}

void RequireInvalid(std::string_view frame, size_t limit, Backend backend,
                    const char* what) {
    Require(!Decode(frame, backend, limit), what);
}

std::string RawDeflate(std::string_view input) {
    std::string out(compressBound(input.size()), '\0');
    z_stream stream{};
    deflateInit2(&stream, 1, Z_DEFLATED, -15, 8, Z_DEFAULT_STRATEGY);
    stream.next_in = reinterpret_cast<Bytef*>(const_cast<char*>(input.data()));
    stream.avail_in = input.size();
    stream.next_out = reinterpret_cast<Bytef*>(out.data());
    stream.avail_out = out.size();
    deflate(&stream, Z_FINISH);
    out.resize(stream.total_out);
    deflateEnd(&stream);
    return out;
}

void Put32(std::string& out, size_t at, uint32_t value) {
    for (unsigned i = 0; i < 4; ++i) out[at + i] = char(value >> (8 * i));
}

// One DEFLATE chunk that inflates past its declared logical length.
std::string OverflowFrame() {
    const std::string declared(100, 'a');
    const auto stream = RawDeflate(std::string(4096, 'a'));
    std::string frame("MCKD\x01\x01\0\0", 8);
    frame.append(8, '\0');
    Put32(frame, 8, declared.size());
    Put32(frame, 12,
          crc32_z(0, reinterpret_cast<const Bytef*>(declared.data()),
                  declared.size()));
    frame.push_back('\x01');
    frame.append(4, '\0');
    Put32(frame, 17, stream.size());
    return frame + stream;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        auto backend = Backend::Cpu;
        for (int index = 1; index < argc; ++index) {
            const std::string_view arg(argv[index]);
            if (arg == "--qat")
                backend = Backend::Qat;
            else
                throw std::invalid_argument("unknown test option");
        }
        std::mt19937 random(17);
        // Compressible chunk, random (raw) chunk, then a short tail.
        std::string value(32768, '\0');
        for (size_t i = 0; i < 32768; ++i)
            value.push_back(static_cast<char>(random()));
        value.append("partial block");

        const auto frame = Encode(value, backend).value();
        std::string target(value.size() + 2, '#');
        auto short_read =
            DecodeInto(frame, backend, target.data() + 1, value.size() - 1);
        Require(!short_read &&
                    short_read.error() == ErrorCode::BUFFER_OVERFLOW &&
                    target.find_first_not_of('#') == std::string::npos,
                "short destination modified");
        Require(DecodeInto(frame, backend, target.data() + 1,
                           value.size() + 1) == value.size() &&
                    target == "#" + value + "#",
                "direct decode mismatch");
        for (size_t capacity : {size_t{0}, value.size() - 1, value.size()}) {
            auto invalid = DecodeInto(frame, backend, nullptr, capacity);
            Require(!invalid && invalid.error() == ErrorCode::INVALID_PARAMS,
                    "null output must take precedence over capacity");
        }
        Require(
            DecodeInto(Encode("", backend).value(), backend, nullptr, 0) == 0,
            "empty output");
        auto bad_crc = frame;
        bad_crc[12] ^= 1;
        auto crc_result =
            DecodeInto(bad_crc, backend, target.data(), target.size());
        Require(
            !crc_result && crc_result.error() == ErrorCode::CHECKSUM_MISMATCH,
            "direct decode skipped checksum");
        Require(frame[6] == 0, "unexpected checksum flag");
        auto legacy = frame;
        legacy[6] = 0;
        Put32(legacy, 12,
              crc32_z(0, reinterpret_cast<const Bytef*>(value.data()),
                      value.size()));
        Require(Decode(legacy, backend, value.size()) == value, "legacy frame");
        auto unchecked = legacy;
        unchecked[6] = 1;
        Put32(unchecked, 12, 0);
        RequireInvalid(unchecked, value.size(), backend,
                       "accepted missing CRC");
        Require(frame.size() < value.size(), "mixed frame did not shrink");
        Require(Decode(frame, Backend::Cpu, value.size()) == value,
                "encoded frame not readable by zlib");
        Require(Decode(Encode(value, Backend::Cpu).value(), backend,
                       value.size()) == value,
                "zlib frame not readable by selected backend");
        Require(Decode(Encode("", backend).value(), backend, 0).value().empty(),
                "empty object round trip");

        std::string waves;
        for (int index = 0; index < 17; ++index)
            waves.append(32768, static_cast<char>(index));
        waves.append("short final chunk");
        const auto wave_frame = Encode(waves, backend).value();
        auto broken_wave = wave_frame;
        broken_wave[16 + 18 * 5] = static_cast<char>(0xff);
        RequireInvalid(broken_wave, waves.size(), backend,
                       "accepted invalid stream in first batch");
        Require(Decode(wave_frame, backend, waves.size()) == waves,
                "multi-batch decode after failed request");
        if (backend == Backend::Qat) {
            std::vector<std::future<bool>> results;
            for (int index = 0; index < 8; ++index) {
                results.emplace_back(std::async(std::launch::async, [&, index] {
                    auto data = waves + std::to_string(index);
                    auto encoded = Encode(data, backend);
                    return encoded &&
                           Decode(*encoded, backend, data.size()) == data;
                }));
            }
            for (auto& result : results)
                Require(result.get(), "concurrent QAT round trip");
        }

        std::string entropy(65536, '\0');
        for (auto& byte : entropy) byte = static_cast<char>(random());
        const auto stored = Encode(entropy, backend).value();
        Require(stored.size() == 16 + 2 * 5 + entropy.size(),
                "high-entropy object did not take the raw path");
        Require(Decode(stored, backend, entropy.size()) == entropy,
                "raw path round trip");

        const auto overflow = Decode(frame, backend, value.size() - 1);
        Require(!overflow && overflow.error() == ErrorCode::BUFFER_OVERFLOW,
                "wrong output limit error");
        RequireInvalid(frame + "x", value.size(), backend,
                       "accepted trailing bytes");
        for (size_t length = 0; length < frame.size(); ++length)
            RequireInvalid(frame.substr(0, length), value.size(), backend,
                           "accepted truncated frame");
        RequireInvalid(OverflowFrame(), 4096, backend,
                       "accepted inflate beyond declared length");

        auto corrupt = frame;
        corrupt[12] ^= 1;
        const auto mismatch = Decode(corrupt, backend, value.size());
        Require(!mismatch && mismatch.error() == ErrorCode::CHECKSUM_MISMATCH,
                "wrong checksum error");
        auto short_tail = value + std::string(4096, 'z');
        Require(Decode(Encode(short_tail, Backend::Cpu).value(), backend,
                       short_tail.size()) == short_tail,
                "compressed partial chunk following raw chunk");
        corrupt = frame;
        corrupt.back() ^= 1;
        RequireInvalid(corrupt, value.size(), backend,
                       "accepted corrupted payload");
        corrupt = frame;
        corrupt[6] = 2;
        RequireInvalid(corrupt, value.size(), backend, "accepted unknown flag");
        corrupt = frame;
        corrupt[5] = 2;
        RequireInvalid(corrupt, value.size(), backend,
                       "accepted unknown codec id");
        corrupt = frame;
        corrupt[16] = 7;
        RequireInvalid(corrupt, value.size(), backend,
                       "accepted unknown chunk kind");
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
