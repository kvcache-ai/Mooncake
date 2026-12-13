#pragma once

#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "types.h"

namespace mooncake {

class KvcsDriver;

// PR1 binds one Low-Level client to one validated EFC mountpoint.
tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsLowLevelDriver(
    uint32_t mountpoint_index);
// Constructs a built-in KVCS Standard driver backed by the public C ABI.
tl::expected<std::unique_ptr<KvcsDriver>, ErrorCode> CreateKvcsStandardDriver();

// Constructs target-bound drivers that share one Low-Level SDK client. The
// mountpoint remains a per-batch option, so one client can reuse its worker and
// ring resources across all configured EFC filesystems.
//
// `get_workers_hints` optionally carries a per-target ring Get worker count
// (0 keeps the built-in default). The targets share one SDK client, so the
// strongest hint becomes the client-wide ring Get worker count.
// MOONCAKE_KVCS_GET_WORKERS still wins over a hint.
// Physical probes lazily create a second, isolated SDK client shared by these
// targets. Only that context parses MOONCAKE_KVCS_PROBE_KEYS_PER_BATCH and
// MOONCAKE_KVCS_PROBE_WORKERS; ordinary worker/ring settings remain unchanged.
tl::expected<std::vector<std::unique_ptr<KvcsDriver>>, ErrorCode>
CreateKvcsLowLevelDrivers(std::span<const uint32_t> mountpoint_indices,
                          std::span<const int> get_workers_hints = {});

}  // namespace mooncake
