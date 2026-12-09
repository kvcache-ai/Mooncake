#include "kv_block_codec.h"

#include <zlib.h>

#include <cstdlib>
#include <cstring>
#include <iostream>
#include <random>
#include <stdexcept>

using mooncake::kv::Backend;
using mooncake::kv::Decode;
using mooncake::kv::Encode;

namespace {
void Require(bool condition, const char* what) {
    if (!condition) throw std::runtime_error(what);
}

void RequireInvalid(std::string_view frame, size_t limit, Backend backend,
                    const char* what) {
    try {
        Decode(frame, backend, limit);
    } catch (const std::exception&) {
        return;
    }
    throw std::runtime_error(what);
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
        bool checked = true;
        for (int index = 1; index < argc; ++index) {
            const std::string_view arg(argv[index]);
            if (arg == "--qat")
                backend = Backend::Qat;
            else if (arg == "--no-crc")
                checked = false;
            else
                throw std::invalid_argument("unknown test option");
        }
        Require((checked ? setenv("MC_KV_CODEC_TEST_CRC", "1", 1)
                         : unsetenv("MC_KV_CODEC_TEST_CRC")) == 0,
                "could not configure test CRC");
        std::mt19937 random(17);
        // Compressible chunk, random (raw) chunk, then a short tail.
        std::string value(32768, '\0');
        for (size_t i = 0; i < 32768; ++i)
            value.push_back(static_cast<char>(random()));
        value.append("partial block");

        const auto frame = Encode(value, backend);
        Require(frame[6] == (checked ? 0 : 1), "unexpected checksum flag");
        auto legacy = frame;
        legacy[6] = 0;
        Put32(legacy, 12,
              crc32_z(0, reinterpret_cast<const Bytef*>(value.data()),
                      value.size()));
        Require(Decode(legacy, backend, value.size()) == value, "legacy frame");
        auto unchecked = legacy;
        unchecked[6] = 1;
        Put32(unchecked, 12, 0);
        if (checked)
            RequireInvalid(unchecked, value.size(), backend,
                           "missing test CRC");
        else {
            Require(frame == unchecked, "unchecked frame has a checksum");
            legacy[12] ^= 1;
            Require(Decode(legacy, backend, value.size()) == value,
                    "production unexpectedly verified legacy CRC");
        }
        Require(frame.size() < value.size(), "mixed frame did not shrink");
        Require(Decode(frame, Backend::Cpu, value.size()) == value,
                "encoded frame not readable by zlib");
        Require(
            Decode(Encode(value, Backend::Cpu), backend, value.size()) == value,
            "zlib frame not readable by selected backend");
        Require(Decode(Encode("", backend), backend, 0).empty(),
                "empty object round trip");

        std::string waves;
        for (int index = 0; index < 17; ++index)
            waves.append(32768, static_cast<char>(index));
        waves.append("short final chunk");
        const auto wave_frame = Encode(waves, backend);
        auto broken_wave = wave_frame;
        broken_wave[16 + 18 * 5] = static_cast<char>(0xff);
        RequireInvalid(broken_wave, waves.size(), backend,
                       "accepted invalid stream in first batch");
        Require(Decode(wave_frame, backend, waves.size()) == waves,
                "multi-batch decode after failed request");

        std::string entropy(65536, '\0');
        for (auto& byte : entropy) byte = static_cast<char>(random());
        const auto stored = Encode(entropy, backend);
        Require(stored.size() == 16 + 2 * 5 + entropy.size(),
                "high-entropy object did not take the raw path");
        Require(Decode(stored, backend, entropy.size()) == entropy,
                "raw path round trip");

        RequireInvalid(frame, value.size() - 1, backend,
                       "accepted output above max_output");
        RequireInvalid(frame + "x", value.size(), backend,
                       "accepted trailing bytes");
        for (size_t length = 0; length < frame.size(); ++length)
            RequireInvalid(frame.substr(0, length), value.size(), backend,
                           "accepted truncated frame");
        RequireInvalid(OverflowFrame(), 4096, backend,
                       "accepted inflate beyond declared length");

        auto corrupt = frame;
        corrupt[12] ^= 1;
        RequireInvalid(corrupt, value.size(), backend,
                       "accepted wrong original-byte CRC");
        auto short_tail = value + std::string(4096, 'z');
        Require(Decode(Encode(short_tail, Backend::Cpu), backend,
                       short_tail.size()) == short_tail,
                "compressed partial chunk following raw chunk");
        corrupt = frame;
        corrupt.back() ^= 1;
        if (checked)
            RequireInvalid(corrupt, value.size(), backend,
                           "accepted corrupted payload");
        else {
            auto expected = value;
            expected.back() ^= 1;
            Require(Decode(corrupt, backend, value.size()) == expected,
                    "unexpected unchecked raw tail");
        }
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
