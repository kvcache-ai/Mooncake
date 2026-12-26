// Copyright 2026 KVCache.AI
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <algorithm>
#include <cstdint>
#include <optional>
#include <thread>

#include "integer_parser.h"

namespace mooncake::detail {

// Scale the per-client SSD read pool with hardware concurrency within [8, 32]
// so single-owner multi-rank restores are not capped at 8 threads on 100+ core
// servers while avoiding full hardware_concurrency thread explosion per client.
// Override explicitly via MOONCAKE_OFFLOAD_READ_IO_THREADS (1..128).
inline constexpr uint32_t kMinDefaultOffloadReadIoThreads = 8;
inline constexpr uint32_t kMaxDefaultOffloadReadIoThreads = 32;
inline constexpr uint32_t kMaxOffloadReadIoThreads = 128;
inline constexpr uint32_t kOffloadVerifyIoThreads = 2;

inline uint32_t DefaultOffloadReadIoThreads(
    uint32_t hardware_threads = std::thread::hardware_concurrency()) noexcept {
    if (hardware_threads == 0) return kMinDefaultOffloadReadIoThreads;
    return std::clamp(hardware_threads, kMinDefaultOffloadReadIoThreads,
                      kMaxDefaultOffloadReadIoThreads);
}

inline std::optional<uint32_t> ParseOffloadReadIoThreads(
    const char* value,
    uint32_t default_threads = DefaultOffloadReadIoThreads()) noexcept {
    if (!value || !*value) return default_threads;
    auto parsed = TryParseInteger<uint32_t>(
        value, {.trim_ascii_whitespace = true, .allow_leading_plus = true});
    if (!parsed || *parsed == 0 || *parsed > kMaxOffloadReadIoThreads) {
        return std::nullopt;
    }
    return parsed;
}

}  // namespace mooncake::detail
