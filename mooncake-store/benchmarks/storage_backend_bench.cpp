// Copyright 2025 Mooncake Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

/**
 * @file storage_backend_bench.cpp
 * @brief Comprehensive benchmark for storage backends (OffsetAllocator, Bucket,
 * FilePerKey)
 *
 * TESTS AVAILABLE:
 *   - init: Backend initialization time
 *   - offload: BatchOffload (write) performance
 *   - concurrent_offload: Multi-threaded BatchOffload (write) performance
 *   - load: BatchLoad (read) performance - CRITICAL for TTFT
 *   - concurrent_load: Multi-threaded read performance
 *   - exist: IsExist metadata lookup (hit/miss separated)
 *   - mixed_rw: Concurrent readers + writers (realistic contention)
 *   - churn: Near-capacity steady-state with overwrites
 *   - restart: Recovery time (Init + ScanMeta)
 *
 * MEASUREMENT METHODOLOGY:
 *   - Thread-local stats (no mutex in hot path)
 *   - 4KB-aligned buffer pools with 2-page O_DIRECT alignment headroom
 *   - Reusable containers (no allocation in timed region)
 *   - Data integrity verification via deterministic patterns
 *   - Throughput = bytes / wall clock of the measured phase, across all
 *     threads; busy rate = bytes / sum of per-op latencies
 *   - Read verification re-reads sampled batches after the measured phase,
 *     so it never counts toward throughput
 *
 * CACHE MODE STATUS:
 *   - buffered: default, uses OS page cache (may measure RAM, not SSD)
 *   - direct: enables O_DIRECT via io_uring (and aligned/packed direct writes
 *     for bucket); fails fast if USE_URING is unavailable or the selected
 *     backend/test writes through buffered I/O (file_per_key writes)
 *   - fadvise_dontneed: flushes dirty pages (fdatasync) and evicts clean pages
 *     (posix_fadvise POSIX_FADV_DONTNEED) for files under storage_path before
 *     timed read/mixed/churn/restart phases (Linux, no root required)
 *   - drop_cache_external: drops Linux global caches via
 *     /proc/sys/vm/drop_caches after pre-population (requires root)
 *
 * USAGE EXAMPLES:
 *
 *   # Basic with verification
 *   ./storage_backend_bench --backend=offset_allocator --verify=true
 *
 *   # Cold cache without root via posix_fadvise(DONTNEED)
 *   ./storage_backend_bench --backend=bucket --cache_mode=fadvise_dontneed
 *
 *   # O_DIRECT + io_uring across multiple NVMe mount directories (bucket only)
 *   ./storage_backend_bench --backend=bucket --cache_mode=direct \
 *     --storage_path=/mnt/nvme0/bench,/mnt/nvme1/bench --test=concurrent_load
 *
 *   # Cold cache test via global drop_caches (requires root)
 *   sudo -E ./storage_backend_bench --backend=offset_allocator \
 *     --cache_mode=drop_cache_external
 *
 *   # Mixed read/write contention (8 readers, 2 writers)
 *   ./storage_backend_bench --backend=bucket --test=mixed_rw --read_threads=8 \
 *     --write_threads=2
 *
 *   # Churn test at 80% capacity
 *   ./storage_backend_bench --test=churn --fill_ratio=0.8
 *
 *   # Restart/recovery benchmark
 *   ./storage_backend_bench --test=restart
 *
 *   # Zipf access pattern (hot keys)
 *   ./storage_backend_bench --pattern=zipf --zipf_skew=1.2
 */

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <latch>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#ifdef __linux__
#include <sys/stat.h>
#include <sys/utsname.h>
#endif

#include "gflags/gflags.h"
#include "glog/logging.h"
#include "storage_backend.h"

namespace fs = std::filesystem;

// ============================================================================
// Command-line Flags
// ============================================================================

// === Core Parameters ===
DEFINE_string(backend, "offset_allocator",
              "Backend type: offset_allocator, bucket, file_per_key, or all");
DEFINE_uint64(value_size, 128 * 1024, "Value size in bytes (default: 128KB)");
DEFINE_uint64(batch_size, 32, "Batch size for operations (default: 32)");
DEFINE_uint64(num_operations, 1000,
              "Number of operations per test (default: 1000)");
DEFINE_uint64(warmup_operations, 100,
              "Number of warmup operations (default: 100)");
DEFINE_uint64(num_threads, 1,
              "Number of threads for concurrent tests (default: 1)");
DEFINE_string(storage_path, "/tmp/mooncake_bench_data",
              "Parent of private benchmark directories (comma-separated roots "
              "supported for bucket backend)");
DEFINE_uint64(capacity_gb, 20, "Storage capacity in GB (default: 20GB)");
DEFINE_bool(bucket_aligned_direct_write, false,
            "bucket backend: write data files with O_DIRECT and 4 KiB-aligned "
            "values (MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=aligned)");
DEFINE_bool(run_all, false,
            "Run full benchmark suite with all parameter combinations");
DEFINE_bool(skip_cleanup, false,
            "Keep private benchmark directories after each test");
DEFINE_string(test, "all",
              "Test to run: init, offload, concurrent_offload, load, "
              "concurrent_load, exist, mixed_rw, churn, restart, all");

// === PR1: Verification & Correctness ===
DEFINE_bool(verify, true, "Enable data integrity verification (default: true)");
DEFINE_uint64(verify_rate, 1,
              "Verify 1 in N operations (default: 1 = verify all)");
DEFINE_bool(verify_warmup_all, true, "Always verify all warmup operations");
DEFINE_bool(fail_fast, true, "Exit immediately on first corruption detected");
DEFINE_bool(verify_self_test, false,
            "Run built-in verification self-test (stamped buffer tampering "
            "and misplacement checks) and exit");
DEFINE_double(fill_ratio, 0.1,
              "Churn fill fraction (0, 1], at least one value");

// === PR2: Cache Modes ===
DEFINE_string(cache_mode, "buffered",
              "Cache mode: buffered (page cache), direct (O_DIRECT via "
              "io_uring + bucket direct write), fadvise_dontneed (fdatasync + "
              "posix_fadvise DONTNEED before timed phases, Linux, no root), "
              "drop_cache_external (/proc/sys/vm/drop_caches, requires root)");
DEFINE_bool(use_uring, false,
            "Use io_uring+O_DIRECT backend file I/O where supported (requires "
            "USE_URING build). Default false = buffered PosixFile.");
DEFINE_bool(flush_between_ops, false,
            "Call fdatasync after each write (NOT IMPLEMENTED - rejected "
            "during validation)");

// === PR3: Realistic Workloads ===
DEFINE_uint64(read_threads, 8, "Number of reader threads for mixed_rw test");
DEFINE_uint64(write_threads, 2,
              "Number of writer threads for mixed_rw (offset_allocator "
              "supports at most one, default one)");
DEFINE_double(duration_sec, 0.0,
              "Shared measurement window in seconds for mixed_rw "
              "(0 = fixed num_operations per thread; --num_operations still "
              "sizes the pre-populated read set)");
DEFINE_double(write_rate_mbps, 0.0,
              "Aggregate write rate limit in MiB/s across writer threads "
              "(0 = unlimited; applies to mixed_rw, offload, and "
              "concurrent_offload)");
DEFINE_double(read_ratio, 0.9,
              "Fraction of read ops in mixed workload (0.0-1.0)");
DEFINE_string(pattern, "uniform",
              "Key access pattern: sequential, uniform, zipf, scattered "
              "(load/concurrent_load default to sequential unless --pattern "
              "is explicitly set)");
DEFINE_double(zipf_skew, 1.0,
              "Zipf distribution skew parameter (higher = more skewed)");
DEFINE_uint64(report_interval, 100,
              "Report stats every N operations in time-series mode");
DEFINE_bool(time_series, false, "Enable periodic stats reporting during test");

// ============================================================================
// Constants
// ============================================================================

namespace {
constexpr size_t KB = 1024;
constexpr size_t MB = 1024 * KB;
constexpr size_t GB = 1024 * MB;

// Alignment for O_DIRECT I/O and false-sharing avoidance
constexpr size_t kAlignment = 4096;  // 4KB page alignment
// Conservative ceiling (~31.7 years) so steady_clock::now() + duration never
// overflows signed 64-bit nanosecond ticks.
constexpr double kMaxDurationSec = 1e9;
// Upper bound on retained latency samples across all threads in duration mode
// (262,144 doubles = 2 MiB per BenchmarkStats), keeping memory constant even
// during long high-IOPS runs while preserving exact op/byte/time/min/max stats.
constexpr size_t kMaxDurationLatencySamples = 262144;

// Realistic KV cache block sizes for different scenarios
const std::vector<size_t> kValueSizes = {
    32 * KB,   // Small model, short context
    128 * KB,  // Typical KV cache block
    512 * KB,  // Large model
    2 * MB     // MoE model, long context
};

// Batch sizes (matching HiCache transfer patterns)
const std::vector<size_t> kBatchSizes = {1, 8, 32, 128};

// Thread counts for concurrency testing
const std::vector<size_t> kThreadCounts = {1, 4, 8, 16};

// Global corruption counter for fail-fast
std::atomic<size_t> g_total_checksum_failures{0};
// Workers can also report failed verification reads after timing stops.
std::atomic<bool> g_io_failed{false};

// Round up to alignment boundary
inline size_t AlignUp(size_t size, size_t alignment) {
    return (size + alignment - 1) & ~(alignment - 1);
}

}  // namespace

// ============================================================================
// Cache Mode (PR2)
// ============================================================================

enum class CacheMode {
    BUFFERED,            // Default Linux page cache
    DIRECT,              // O_DIRECT (bypass page cache)
    FADVISE_DONTNEED,    // Evict before the read workload
    DROP_CACHE_EXTERNAL  // Linux system-wide cache drop
};

bool TryParseCacheMode(const std::string& str, CacheMode* out) {
    if (str == "buffered") {
        *out = CacheMode::BUFFERED;
        return true;
    }
    if (str == "direct") {
        *out = CacheMode::DIRECT;
        return true;
    }
    if (str == "fadvise_dontneed") {
        *out = CacheMode::FADVISE_DONTNEED;
        return true;
    }
    if (str == "drop_cache_external") {
        *out = CacheMode::DROP_CACHE_EXTERNAL;
        return true;
    }
    return false;
}

CacheMode StringToCacheMode(const std::string& str) {
    CacheMode mode = CacheMode::BUFFERED;
    if (!TryParseCacheMode(str, &mode)) {
        LOG(FATAL) << "Unknown cache mode: '" << str
                   << "'. Expected: buffered, direct, fadvise_dontneed, or "
                      "drop_cache_external";
    }
    return mode;
}

std::string CacheModeToString(CacheMode mode) {
    switch (mode) {
        case CacheMode::BUFFERED:
            return FLAGS_use_uring ? "no cache eviction"
                                   : "buffered (page cache)";
        case CacheMode::DIRECT:
            return "direct (O_DIRECT)";
        case CacheMode::FADVISE_DONTNEED:
            return "fadvise_dontneed";
        case CacheMode::DROP_CACHE_EXTERNAL:
            return "drop_cache_external";
    }
    return "unknown";
}

// ============================================================================
// Access Pattern (PR3)
// ============================================================================

enum class AccessPattern { SEQUENTIAL, UNIFORM, ZIPF, SCATTERED };

bool TryParseAccessPattern(const std::string& str, AccessPattern* out) {
    if (str == "sequential") {
        *out = AccessPattern::SEQUENTIAL;
        return true;
    }
    if (str == "uniform") {
        *out = AccessPattern::UNIFORM;
        return true;
    }
    if (str == "zipf") {
        *out = AccessPattern::ZIPF;
        return true;
    }
    if (str == "scattered") {
        *out = AccessPattern::SCATTERED;
        return true;
    }
    return false;
}

std::string AccessPatternToString(AccessPattern pattern) {
    switch (pattern) {
        case AccessPattern::SEQUENTIAL:
            return "sequential";
        case AccessPattern::UNIFORM:
            return "uniform";
        case AccessPattern::ZIPF:
            return "zipf";
        case AccessPattern::SCATTERED:
            return "scattered";
    }
    return "unknown";
}

AccessPattern StringToAccessPattern(const std::string& str) {
    AccessPattern pattern = AccessPattern::UNIFORM;
    if (!TryParseAccessPattern(str, &pattern)) {
        LOG(FATAL) << "Unknown --pattern='" << str
                   << "'. Expected: sequential, uniform, zipf, or scattered";
    }
    return pattern;
}

bool IsPatternFlagDefault() {
    return gflags::GetCommandLineFlagInfoOrDie("pattern").is_default;
}

// Keep load/concurrent_load sequential by default unless the caller explicitly
// passes --pattern.
AccessPattern EffectiveLoadPattern() {
    if (IsPatternFlagDefault()) {
        return AccessPattern::SEQUENTIAL;
    }
    return StringToAccessPattern(FLAGS_pattern);
}

// ============================================================================
// Backend Types
// ============================================================================

enum class BackendType { OFFSET_ALLOCATOR, BUCKET, FILE_PER_KEY };

std::string BackendTypeToString(BackendType type) {
    switch (type) {
        case BackendType::OFFSET_ALLOCATOR:
            return "offset_allocator";
        case BackendType::BUCKET:
            return "bucket";
        case BackendType::FILE_PER_KEY:
            return "file_per_key";
    }
    return "unknown";
}

BackendType StringToBackendType(const std::string& str) {
    if (str == "offset_allocator") return BackendType::OFFSET_ALLOCATOR;
    if (str == "bucket") return BackendType::BUCKET;
    if (str == "file_per_key") return BackendType::FILE_PER_KEY;
    LOG(FATAL) << "Unknown backend type: " << str;
    return BackendType::OFFSET_ALLOCATOR;
}

// ============================================================================
// Cache Control Utilities
// ============================================================================

// Drop Linux page cache globally (requires root)
static bool DropLinuxPageCacheGlobal() {
#ifdef __linux__
    if (::geteuid() != 0) {
        std::cerr << "[CACHE] Not root (euid=" << ::geteuid()
                  << "). Cannot write /proc/sys/vm/drop_caches.\n"
                  << "        Run: sudo -E ./storage_backend_bench ... "
                     "--cache_mode=drop_cache_external\n";
        return false;
    }

    ::sync();
    std::ofstream drop("/proc/sys/vm/drop_caches");
    if (!drop.is_open()) {
        std::cerr << "[CACHE] Failed to open /proc/sys/vm/drop_caches: "
                  << std::strerror(errno) << "\n";
        return false;
    }

    // 3 = drop pagecache + dentries + inodes
    drop << "3\n";
    drop.flush();
    if (!drop) {
        std::cerr << "[CACHE] Failed to write to drop_caches: "
                  << std::strerror(errno) << "\n";
        return false;
    }

    // Another sync to reduce timing weirdness
    ::sync();
    std::cerr
        << "[CACHE] Dropped Linux global caches via /proc/sys/vm/drop_caches\n";
    return true;
#else
    return false;
#endif
}

// Flush dirty pages and evict clean pages from the Linux page cache for every
// regular file under storage_path (which may be a comma-separated list of
// directories). Unlike /proc/sys/vm/drop_caches, this does not require root.
static bool EvictPageCacheFadvise(const std::string& storage_path) {
#ifdef __linux__
    size_t advised_files = 0;
    for (const auto& root : mooncake::ResolveOffloadDiskPaths(storage_path)) {
        std::error_code ec;
        for (fs::recursive_directory_iterator it(root, ec), end;
             !ec && it != end; it.increment(ec)) {
            const bool regular = it->is_regular_file(ec);
            if (ec) break;
            if (!regular) continue;
            const auto size = it->file_size(ec);
            if (ec) break;
            if (size == 0) continue;  // Skip empty lock files.

            const auto& path = it->path();
            const int fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
            if (fd < 0) {
                PLOG(ERROR) << "[CACHE] Cannot open " << path;
                return false;
            }

            // DONTNEED cannot discard dirty pages. A global sync cannot
            // report whether this file's writeback succeeded.
            const char* op = "fdatasync";
            int error = 0;
            if (::fdatasync(fd) != 0) {
                error = errno;
            } else {
                op = "posix_fadvise";
                error = ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
            }
            if (::close(fd) != 0 && !error) {
                op = "close";
                error = errno;
            }
            if (error) {
                LOG(ERROR) << "[CACHE] " << op << " failed for " << path << ": "
                           << std::strerror(error);
                return false;
            }
            ++advised_files;
        }
        if (ec) {
            LOG(ERROR) << "[CACHE] Failed to traverse " << root << ": "
                       << ec.message();
            return false;
        }
    }
    std::cout << "  [CACHE] Requested page eviction for " << advised_files
              << " files\n";
    return true;
#else
    (void)storage_path;
    return false;
#endif
}

[[nodiscard]] static bool PrepareColdCacheBeforeTimedPhase(
    CacheMode cache_mode, const std::string& storage_path,
    const char* phase_label) {
    if (cache_mode == CacheMode::BUFFERED) return true;
    std::cout << "  Preparing cache before " << phase_label << "...\n";
    // Direct mode can still have buffered pre-population or metadata writes.
    const bool ok = cache_mode == CacheMode::DROP_CACHE_EXTERNAL
                        ? DropLinuxPageCacheGlobal()
                        : EvictPageCacheFadvise(storage_path);
    if (!ok) {
        LOG(ERROR) << "Cache preparation failed before " << phase_label;
        g_io_failed = true;
    }
    return ok;
}

bool IsBucketPackedDirectWriteEnv() {
    const char* raw = std::getenv("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE");
    if (!raw) return false;
    const std::string_view val(raw);
    return val == "packed" || val == "true" || val == "1";
}

bool IsBucketAlignedDirectWriteEnv() {
    const char* raw = std::getenv("MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE");
    return raw && std::string_view(raw) == "aligned";
}

bool EffectiveUseUring(CacheMode cache_mode) {
    return FLAGS_use_uring || cache_mode == CacheMode::DIRECT;
}

bool EffectiveBucketAlignedDirectWrite(CacheMode cache_mode) {
    if (FLAGS_bucket_aligned_direct_write || IsBucketAlignedDirectWriteEnv()) {
        return true;
    }
    return cache_mode == CacheMode::DIRECT && !IsBucketPackedDirectWriteEnv();
}

bool TestIncludesWrites(const std::string& test_name) {
    return test_name == "all" || test_name == "offload" ||
           test_name == "concurrent_offload" ||
           (test_name == "mixed_rw" && FLAGS_write_threads > 0) ||
           (test_name == "churn" && FLAGS_read_ratio < 1);
}

bool ValidateBenchmarkConfig(const std::string& storage_path,
                             bool run_all_backends, BackendType single_backend,
                             CacheMode* out_mode) {
    if (!TryParseCacheMode(FLAGS_cache_mode, out_mode)) {
        LOG(ERROR) << "Unknown --cache_mode='" << FLAGS_cache_mode
                   << "'. Expected: buffered, direct, fadvise_dontneed, or "
                      "drop_cache_external.";
        return false;
    }
    const CacheMode cache_mode = *out_mode;

    if (FLAGS_flush_between_ops) {
        LOG(ERROR) << "--flush_between_ops=true is not implemented (requires "
                      "backend Flush API).";
        return false;
    }

    AccessPattern parsed_pattern = AccessPattern::UNIFORM;
    if (!TryParseAccessPattern(FLAGS_pattern, &parsed_pattern)) {
        LOG(ERROR) << "Unknown --pattern='" << FLAGS_pattern
                   << "'. Expected: sequential, uniform, zipf, or scattered.";
        return false;
    }
    const bool uses_zipf =
        parsed_pattern == AccessPattern::ZIPF &&
        (run_all_backends
             ? !IsPatternFlagDefault()
             : (FLAGS_test == "mixed_rw" ? FLAGS_read_threads > 0
                                         : ((FLAGS_test == "load" ||
                                             FLAGS_test == "concurrent_load" ||
                                             FLAGS_test == "all") &&
                                            !IsPatternFlagDefault())));
    if (uses_zipf &&
        (!(FLAGS_zipf_skew > 0.0) || !std::isfinite(FLAGS_zipf_skew))) {
        LOG(ERROR) << "--zipf_skew must be finite and positive when "
                      "--pattern=zipf (got "
                   << FLAGS_zipf_skew << ").";
        return false;
    }
    if (!(FLAGS_duration_sec >= 0.0) || !std::isfinite(FLAGS_duration_sec) ||
        FLAGS_duration_sec > kMaxDurationSec) {
        LOG(ERROR) << "--duration_sec must be finite and in [0, "
                   << kMaxDurationSec << "] (got " << FLAGS_duration_sec
                   << ").";
        return false;
    }
    if (!(FLAGS_write_rate_mbps >= 0.0) ||
        !std::isfinite(FLAGS_write_rate_mbps)) {
        LOG(ERROR) << "--write_rate_mbps must be finite and non-negative (got "
                   << FLAGS_write_rate_mbps << ").";
        return false;
    }

    if (FLAGS_num_operations == 0 || FLAGS_batch_size == 0 ||
        FLAGS_value_size == 0 || (FLAGS_verify && FLAGS_verify_rate == 0)) {
        LOG(ERROR) << "--num_operations, --batch_size, --value_size and "
                      "--verify_rate (when verifying) must be positive";
        return false;
    }
    if (run_all_backends && FLAGS_duration_sec > 0.0) {
        LOG(ERROR) << "--duration_sec is only supported with --test=mixed_rw";
        return false;
    }
    if (run_all_backends && FLAGS_write_rate_mbps > 0.0) {
        LOG(ERROR) << "--write_rate_mbps is not supported with --run_all or "
                      "--backend=all";
        return false;
    }
    if (!run_all_backends) {
        const auto& test = FLAGS_test;
        if (test != "all" && test != "offload" &&
            test != "concurrent_offload" && test != "mixed_rw" &&
            test != "churn" && test != "init" && test != "load" &&
            test != "concurrent_load" && test != "exist" && test != "restart") {
            LOG(ERROR) << "Unknown --test='" << test << "'";
            return false;
        }
        if (FLAGS_duration_sec > 0.0 && test != "mixed_rw") {
            LOG(ERROR)
                << "--duration_sec is only supported with --test=mixed_rw";
            return false;
        }
        if (FLAGS_write_rate_mbps > 0.0 && test != "mixed_rw" &&
            test != "offload" && test != "concurrent_offload" &&
            test != "all") {
            LOG(ERROR) << "--write_rate_mbps is only supported with "
                          "--test=mixed_rw, offload, concurrent_offload, or "
                          "all";
            return false;
        }
        if ((test == "concurrent_load" || test == "concurrent_offload" ||
             test == "all") &&
            !FLAGS_num_threads) {
            LOG(ERROR) << "--num_threads must be positive for " << test;
            return false;
        }
        if (test == "concurrent_offload" &&
            single_backend == BackendType::OFFSET_ALLOCATOR &&
            FLAGS_num_threads > 1) {
            LOG(ERROR) << "offset_allocator requires --num_threads=1 for "
                          "concurrent_offload";
            return false;
        }
        if (test == "mixed_rw") {
            if (!FLAGS_read_threads && !FLAGS_write_threads) {
                LOG(ERROR) << "mixed_rw needs at least one reader or writer";
                return false;
            }
            if (single_backend == BackendType::OFFSET_ALLOCATOR &&
                FLAGS_write_threads > 1) {
                LOG(ERROR)
                    << "offset_allocator requires --write_threads=0 or 1";
                return false;
            }
        }
        if (test == "churn") {
            if (!(FLAGS_fill_ratio > 0 && FLAGS_fill_ratio <= 1) ||
                FLAGS_capacity_gb * GB * FLAGS_fill_ratio < FLAGS_value_size) {
                LOG(ERROR) << "--fill_ratio must be in (0, 1] and cover at "
                              "least one value";
                return false;
            }
            if (!(FLAGS_read_ratio >= 0 && FLAGS_read_ratio <= 1) ||
                (FLAGS_time_series && !FLAGS_report_interval)) {
                LOG(ERROR)
                    << "churn needs --read_ratio in [0, 1] and a positive "
                       "--report_interval for time series";
                return false;
            }
        }
    }
    const auto disk_paths = mooncake::ResolveOffloadDiskPaths(storage_path);
    if (disk_paths.empty()) {
        LOG(ERROR) << "--storage_path must not be empty.";
        return false;
    }
    std::unordered_set<std::string> seen_paths;
    for (const auto& p : disk_paths) {
        if (p.empty()) {
            LOG(ERROR) << "--storage_path='" << storage_path
                       << "' contains an empty path entry.";
            return false;
        }
        if (!seen_paths.insert(p).second) {
            LOG(ERROR) << "--storage_path='" << storage_path
                       << "' contains duplicate path '" << p << "'.";
            return false;
        }
    }

    if (disk_paths.size() > 1 &&
        (run_all_backends || single_backend != BackendType::BUCKET)) {
        LOG(ERROR) << "Comma-separated multi-disk --storage_path ("
                   << disk_paths.size()
                   << " paths) is only supported with --backend=bucket.";
        return false;
    }

#ifndef __linux__
    if (cache_mode == CacheMode::FADVISE_DONTNEED) {
        LOG(ERROR) << "--cache_mode=fadvise_dontneed is only supported on "
                      "Linux.";
        return false;
    }
#endif

    const bool use_uring = EffectiveUseUring(cache_mode);
#ifndef USE_URING
    if (use_uring) {
        LOG(ERROR) << (cache_mode == CacheMode::DIRECT ? "--cache_mode=direct"
                                                       : "--use_uring=true")
                   << " requires a build with USE_URING enabled (liburing).";
        return false;
    }
#else
    if (use_uring && !mooncake::UringFile::is_supported()) {
        LOG(ERROR) << "Requested io_uring is unavailable at runtime";
        return false;
    }
#endif

    const bool packed =
        (run_all_backends || single_backend == BackendType::BUCKET) &&
        IsBucketPackedDirectWriteEnv();
    if (packed && !use_uring) {
        LOG(ERROR) << "Packed bucket writes require --use_uring=true or "
                      "--cache_mode=direct";
        return false;
    }
    if (packed && FLAGS_bucket_aligned_direct_write) {
        LOG(ERROR) << "--bucket_aligned_direct_write=true conflicts with "
                      "MOONCAKE_OFFLOAD_BUCKET_DIRECT_WRITE=packed.";
        return false;
    }

    if (cache_mode == CacheMode::DIRECT) {
        const bool tests_file_per_key =
            run_all_backends || single_backend == BackendType::FILE_PER_KEY;
        const bool includes_writes =
            run_all_backends || TestIncludesWrites(FLAGS_test);
        if (tests_file_per_key && includes_writes) {
            LOG(ERROR) << "--cache_mode=direct is not supported for "
                          "file_per_key write workloads (file_per_key writes "
                          "always use buffered I/O; only reads use "
                          "O_DIRECT). Use --cache_mode=fadvise_dontneed, "
                          "--backend=bucket/offset_allocator, or a read-only "
                          "--test (load/concurrent_load/restart).";
            return false;
        }
    }

    return true;
}

// ============================================================================
// Thread-Local Statistics (NO MUTEX in hot path)
// ============================================================================

// Per-thread stats - no synchronization needed during collection
struct ThreadStats {
    std::vector<double> latencies;
    size_t max_samples = 0;  // 0 = unbounded (retain all latency samples)
    size_t successful_ops = 0;
    double latency_sum_ms = 0.0;
    double min_latency_ms = std::numeric_limits<double>::infinity();
    double max_latency_ms = 0.0;
    uint64_t reservoir_rng_state = 0x9e3779b97f4a7c15ULL;
    size_t bytes = 0;
    size_t operations = 0;
    size_t errors = 0;
    size_t checksum_failures = 0;

    void ConfigureReservoir(size_t cap, size_t thread_id) {
        max_samples = cap;
        uint64_t seed =
            0x9e3779b97f4a7c15ULL ^
            ((static_cast<uint64_t>(thread_id) + 1ULL) * 0xbf58476d1ce4e5b9ULL);
        reservoir_rng_state = seed != 0 ? seed : 0x9e3779b97f4a7c15ULL;
    }

    // Reserve space upfront to avoid reallocs in hot path
    void Reserve(size_t expected_ops) {
        const size_t cap = max_samples > 0 ? std::min(expected_ops, max_samples)
                                           : expected_ops;
        latencies.reserve(cap);
    }

    void RecordLatency(double latency_ms) {
        ++successful_ops;
        latency_sum_ms += latency_ms;
        if (latency_ms < min_latency_ms) min_latency_ms = latency_ms;
        if (latency_ms > max_latency_ms) max_latency_ms = latency_ms;
        if (max_samples == 0 || latencies.size() < max_samples) {
            latencies.push_back(latency_ms);
        } else {
            // Algorithm R reservoir sampling: keep an unbiased uniform sample
            // of size max_samples across all successful_ops.
            const size_t slot = NextReservoirIndex(successful_ops);
            if (slot < max_samples) {
                latencies[slot] = latency_ms;
            }
        }
    }

    void RecordBytes(size_t b) { bytes += b; }
    void RecordOperation() { operations++; }
    void RecordError() { errors++; }
    void RecordIO(bool success, double latency_ms, size_t size) {
        RecordOperation();
        if (!success) {
            RecordError();
            return;
        }
        RecordLatency(latency_ms);
        RecordBytes(size);
    }
    void RecordChecksumFailure() { checksum_failures++; }

   private:
    size_t NextReservoirIndex(size_t bound) {
        const uint64_t b = static_cast<uint64_t>(bound);
        const uint64_t limit = std::numeric_limits<uint64_t>::max() -
                               (std::numeric_limits<uint64_t>::max() % b);
        while (true) {
            uint64_t x = reservoir_rng_state;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            reservoir_rng_state = x;
            const uint64_t r = x * 2685821657736338717ULL;
            if (r < limit) {
                return static_cast<size_t>(r % b);
            }
        }
    }
};

// Aggregated stats - merge happens AFTER benchmark completes
class BenchmarkStats {
   public:
    // Create thread-local stats for N threads. When max_total_samples > 0,
    // latency storage across all threads is capped via reservoir sampling.
    void InitThreads(size_t num_threads, size_t expected_ops_per_thread,
                     size_t max_total_samples = 0) {
        thread_stats_.assign(num_threads, ThreadStats{});
        const size_t per_thread_cap =
            (max_total_samples > 0 && num_threads > 0)
                ? std::max<size_t>(1, max_total_samples / num_threads)
                : 0;
        for (size_t i = 0; i < num_threads; ++i) {
            thread_stats_[i].ConfigureReservoir(per_thread_cap, i);
            thread_stats_[i].Reserve(expected_ops_per_thread);
        }
    }

    // Get stats for a specific thread (no locking)
    ThreadStats& GetThreadStats(size_t thread_id) {
        return thread_stats_[thread_id];
    }

    // For single-threaded tests
    ThreadStats& GetStats() {
        if (thread_stats_.empty()) {
            thread_stats_.resize(1);
        }
        return thread_stats_[0];
    }

    void StartTimer() { start_time_ = std::chrono::steady_clock::now(); }

    void StopTimer() { end_time_ = std::chrono::steady_clock::now(); }

    double GetElapsedSeconds() const {
        return std::chrono::duration<double>(end_time_ - start_time_).count();
    }

    void Clear() { thread_stats_.clear(); }

    // Merge all thread stats and compute final results (call AFTER benchmark)
    void Finalize() {
        merged_latencies_.clear();
        total_bytes_ = 0;
        total_operations_ = 0;
        total_successful_ops_ = 0;
        total_errors_ = 0;
        total_checksum_failures_ = 0;
        total_backend_time_ms_ = 0;
        min_latency_ms_ = std::numeric_limits<double>::infinity();
        max_latency_ms_ = 0.0;

        bool any_sampled = false;
        double min_sample_rate = 1.0;
        size_t total_retained = 0;

        for (const auto& ts : thread_stats_) {
            total_bytes_ += ts.bytes;
            total_operations_ += ts.operations;
            total_successful_ops_ += ts.successful_ops;
            total_errors_ += ts.errors;
            total_checksum_failures_ += ts.checksum_failures;
            total_backend_time_ms_ += ts.latency_sum_ms;
            total_retained += ts.latencies.size();
            if (ts.successful_ops > 0) {
                if (ts.min_latency_ms < min_latency_ms_) {
                    min_latency_ms_ = ts.min_latency_ms;
                }
                if (ts.max_latency_ms > max_latency_ms_) {
                    max_latency_ms_ = ts.max_latency_ms;
                }
                if (ts.latencies.size() < ts.successful_ops) {
                    any_sampled = true;
                    const double rate =
                        static_cast<double>(ts.latencies.size()) /
                        static_cast<double>(ts.successful_ops);
                    if (rate < min_sample_rate) {
                        min_sample_rate = rate;
                    }
                }
            }
        }

        merged_latencies_.reserve(total_retained);
        if (!any_sampled) {
            for (const auto& ts : thread_stats_) {
                merged_latencies_.insert(merged_latencies_.end(),
                                         ts.latencies.begin(),
                                         ts.latencies.end());
            }
        } else {
            // Weight each thread's reservoir proportionally to its actual
            // successful_ops so slower threads are not over-represented.
            for (size_t t = 0; t < thread_stats_.size(); ++t) {
                const auto& ts = thread_stats_[t];
                if (ts.latencies.empty() || ts.successful_ops == 0) continue;
                const size_t keep = std::min(
                    ts.latencies.size(),
                    static_cast<size_t>(
                        std::llround(min_sample_rate *
                                     static_cast<double>(ts.successful_ops))));
                if (keep == 0) continue;
                if (keep == ts.latencies.size()) {
                    merged_latencies_.insert(merged_latencies_.end(),
                                             ts.latencies.begin(),
                                             ts.latencies.end());
                } else {
                    std::vector<double> shuffled = ts.latencies;
                    std::mt19937_64 rng(42 + t);
                    for (size_t i = 0; i < keep; ++i) {
                        std::uniform_int_distribution<size_t> dist(
                            i, shuffled.size() - 1);
                        std::swap(shuffled[i], shuffled[dist(rng)]);
                    }
                    merged_latencies_.insert(merged_latencies_.end(),
                                             shuffled.begin(),
                                             shuffled.begin() + keep);
                }
            }
        }

        if (total_errors_ != 0) g_io_failed = true;
        std::sort(merged_latencies_.begin(), merged_latencies_.end());
    }

    void PrintStatistics(const std::string& test_name) const {
        if (total_successful_ops_ == 0 || merged_latencies_.empty()) {
            std::cout << "  No successful samples (errors: " << total_errors_
                      << ")\n";
            return;
        }

        double wall_clock_sec = GetElapsedSeconds();
        double backend_time_sec = total_backend_time_ms_ / 1000.0;
        size_t total_n = total_successful_ops_;
        size_t sampled_n = merged_latencies_.size();

        double min_lat = min_latency_ms_;
        double max_lat = max_latency_ms_;
        double mean_lat = total_backend_time_ms_ / static_cast<double>(total_n);
        double p50 = GetPercentile(50);
        double p90 = GetPercentile(90);
        double p99 = GetPercentile(99);
        double p999 = GetPercentile(99.9);

        // THROUGHPUT: bytes delivered per wall-clock second of the measured
        // phase. With N threads the per-op latencies overlap, so dividing by
        // their sum would report roughly one thread's rate, and the number
        // would fall as threads are added even when the device delivers more.
        double throughput_mbps = GetThroughputMBps();
        double ops_per_sec =
            (wall_clock_sec > 0) ? total_n / wall_clock_sec : 0;
        // BUSY RATE: bytes per second spent inside backend calls, averaged
        // over threads. For one thread it excludes harness work between ops;
        // with several threads it is not an aggregate rate.
        double busy_rate_mbps = GetBusyRateMBps();

        // Harness overhead = wall clock - backend time (for single-threaded
        // tests)
        double overhead_pct =
            (wall_clock_sec > 0 && backend_time_sec > 0)
                ? ((wall_clock_sec - backend_time_sec) / wall_clock_sec) * 100.0
                : 0;

        std::cout << std::fixed << std::setprecision(3);
        std::cout << "\n  Wall clock:     " << wall_clock_sec << " s\n";
        std::cout << "  Backend time:   " << backend_time_sec
                  << " s (sum of latencies)\n";
        std::cout << std::setprecision(2);

        // Interpretation notes:
        // - Single-threaded: backend_time should be close to wall_clock
        // - Multi-threaded: backend_time = sum of all thread latencies (can
        // exceed wall_clock)
        if (thread_stats_.size() == 1) {
            if (overhead_pct > 5.0) {
                std::cout << "  ⚠️  Harness overhead: " << overhead_pct
                          << "% of wall clock\n";
            }
        } else {
            // Multi-threaded: show aggregate backend CPU time vs wall time
            double parallelism =
                (wall_clock_sec > 0) ? backend_time_sec / wall_clock_sec : 0;
            std::cout << "  Parallelism:    " << parallelism << "x ("
                      << thread_stats_.size() << " threads)\n";
        }
        std::cout << "  Operations:     " << total_operations_
                  << " (errors: " << total_errors_ << ")\n";
        if (total_checksum_failures_ > 0) {
            std::cout << "  *** CHECKSUM FAILURES: " << total_checksum_failures_
                      << " ***\n";
        }
        std::cout << "  Samples:        " << total_n << " latency measurements";
        if (sampled_n < total_n) {
            std::cout << " (" << sampled_n << " sampled for percentiles)";
        }
        std::cout << "\n";
        std::cout << "  Total data:     " << (total_bytes_ / GB) << "."
                  << std::setw(2) << std::setfill('0')
                  << ((total_bytes_ % GB) * 100 / GB) << " GB (" << total_bytes_
                  << " bytes)\n"
                  << std::setfill(' ');
        std::cout << "  Throughput:     " << throughput_mbps
                  << " MB/s (wall clock)";
        if (throughput_mbps > 1024) {
            std::cout << " (" << (throughput_mbps / 1024) << " GB/s)";
        }
        std::cout << "\n";
        std::cout << "  Ops/sec:        " << ops_per_sec << " (wall clock)\n";
        std::cout << "  Busy rate:      " << busy_rate_mbps
                  << " MB/s (bytes / sum of latencies, per thread)\n";
        std::cout << "\n  Latency (ms):   [n=" << total_n;
        if (sampled_n < total_n) {
            std::cout << ", sampled=" << sampled_n;
        }
        std::cout << "]\n";
        std::cout << "    Min:    " << std::setw(8) << min_lat << "\n";
        std::cout << "    Mean:   " << std::setw(8) << mean_lat << "\n";
        std::cout << "    P50:    " << std::setw(8) << p50 << "\n";
        std::cout << "    P90:    " << std::setw(8) << p90 << "\n";
        std::cout << "    P99:    " << std::setw(8) << p99;
        if (sampled_n < 100) std::cout << "  (caution: n<100)";
        std::cout << "\n";
        std::cout << "    P999:   " << std::setw(8) << p999;
        if (sampled_n < 1000) std::cout << "  (caution: n<1000)";
        std::cout << "\n";
        std::cout << "    Max:    " << std::setw(8) << max_lat << "\n";
    }

    // Bytes per wall-clock second of the measured phase, across all threads.
    // This is the number the summary table reports.
    double GetThroughputMBps() const {
        double wall_clock_sec = GetElapsedSeconds();
        return (wall_clock_sec > 0)
                   ? (static_cast<double>(total_bytes_) / MB) / wall_clock_sec
                   : 0;
    }

    // Bytes per second spent inside backend calls (sum of latencies).
    double GetBusyRateMBps() const {
        double backend_time_sec = total_backend_time_ms_ / 1000.0;
        return (backend_time_sec > 0)
                   ? (static_cast<double>(total_bytes_) / MB) / backend_time_sec
                   : 0;
    }

    size_t GetTotalChecksumFailures() const { return total_checksum_failures_; }
    size_t GetTotalOperations() const { return total_operations_; }
    size_t GetTotalSuccessfulOps() const { return total_successful_ops_; }
    size_t GetSampledLatencyCount() const { return merged_latencies_.size(); }
    double GetMinLatency() const { return min_latency_ms_; }
    double GetMaxLatency() const { return max_latency_ms_; }

    double GetP99Latency() const {
        if (merged_latencies_.empty()) return 0;
        return GetPercentile(99);
    }

   private:
    double GetPercentile(double percentile) const {
        if (merged_latencies_.empty()) return 0;
        // Linear interpolation for better accuracy
        double rank = (percentile / 100.0) * (merged_latencies_.size() - 1);
        size_t lower = static_cast<size_t>(rank);
        size_t upper = std::min(lower + 1, merged_latencies_.size() - 1);
        double frac = rank - lower;
        return merged_latencies_[lower] * (1.0 - frac) +
               merged_latencies_[upper] * frac;
    }

    std::vector<ThreadStats> thread_stats_;
    std::vector<double> merged_latencies_;
    size_t total_bytes_ = 0;
    size_t total_operations_ = 0;
    size_t total_successful_ops_ = 0;
    size_t total_errors_ = 0;
    size_t total_checksum_failures_ = 0;
    double total_backend_time_ms_ =
        0;  // Sum of all latencies (backend-only time)
    double min_latency_ms_ = std::numeric_limits<double>::infinity();
    double max_latency_ms_ = 0.0;
    std::chrono::steady_clock::time_point start_time_;
    std::chrono::steady_clock::time_point end_time_;
};

// ============================================================================
// Checksum Utilities (fast, not cryptographic)
// ============================================================================

// Simple but fast checksum - XOR all 64-bit words + length
inline uint64_t ComputeChecksum(const char* data, size_t size) {
    uint64_t checksum = size;  // Include size to catch truncation
    size_t num_words = size / sizeof(uint64_t);

    for (size_t i = 0; i < num_words; ++i) {
        uint64_t word = 0;
        std::memcpy(&word, data + i * sizeof(word), sizeof(word));
        checksum ^= word;
        checksum = (checksum << 7) | (checksum >> 57);  // Rotate to spread bits
    }

    // Handle remaining bytes
    size_t remaining = size % sizeof(uint64_t);
    if (remaining > 0) {
        uint64_t last_word = 0;
        std::memcpy(&last_word, data + num_words * sizeof(uint64_t), remaining);
        checksum ^= last_word;
    }

    return checksum;
}

// ============================================================================
// Pre-allocated ALIGNED Buffer Pool
// Buffers are 4KB-aligned with 2 extra alignment pages of headroom so
// O_DIRECT readers (BucketStorageBackend / OffsetAllocatorStorageBackend) can
// read a 4KB-aligned superset of each value without overflowing the buffer.
// ============================================================================

// Custom deleter for aligned memory
struct AlignedDeleter {
    void operator()(void* ptr) const {
        if (ptr) std::free(ptr);
    }
};

using AlignedBuffer = std::unique_ptr<char, AlignedDeleter>;

class BufferPool {
   public:
    BufferPool() = default;
    ~BufferPool() = default;

    // Pre-allocate N buffers of given size (aligned to 4KB)
    void Init(size_t num_buffers, size_t buffer_size) {
        // Round up to alignment and add 2 pages of headroom: O_DIRECT readers
        // (bucket and offset_allocator BatchLoad) read a 4KB-aligned superset
        // of the value into this buffer and shift slice.ptr to the value start.
        buffer_size_ = AlignUp(buffer_size, kAlignment) + 2 * kAlignment;
        buffers_.resize(num_buffers);
        for (auto& buf : buffers_) {
            void* ptr = nullptr;
            int ret = posix_memalign(&ptr, kAlignment, buffer_size_);
            if (ret != 0 || ptr == nullptr) {
                LOG(FATAL) << "Failed to allocate aligned buffer of size "
                           << buffer_size_;
            }
            buf = AlignedBuffer(static_cast<char*>(ptr));
        }
    }

    // Get buffer by index (no bounds check for speed)
    char* Get(size_t index) { return buffers_[index].get(); }

    size_t Size() const { return buffers_.size(); }
    size_t BufferSize() const { return buffer_size_; }
    size_t AlignedBufferSize() const { return buffer_size_; }

   private:
    std::vector<AlignedBuffer> buffers_;
    size_t buffer_size_ = 0;
};

// ============================================================================
// Pre-built Keys (avoids string allocation in hot path)
// ============================================================================

class KeySet {
   public:
    void Init(size_t num_keys, const std::string& prefix = "kvcache_block_") {
        keys_.reserve(num_keys);
        for (size_t i = 0; i < num_keys; ++i) {
            keys_.push_back(prefix + std::to_string(i));
        }
    }

    const std::string& Get(size_t index) const {
        return keys_[index % keys_.size()];
    }

    size_t Size() const { return keys_.size(); }

   private:
    std::vector<std::string> keys_;
};

// ============================================================================
// Write Rate Limiter (per-writer pacing for --write_rate_mbps)
// ============================================================================

// Interruptible stop signal so paced writers wake immediately when another
// thread exhausts the duration capacity budget.
struct PacingStopSignal {
    std::mutex mutex;
    std::condition_variable cv;
    bool stopped = false;  // Guarded by mutex

    void NotifyStop() {
        {
            std::lock_guard<std::mutex> lock(mutex);
            stopped = true;
        }
        cv.notify_all();
    }

    void WaitUntil(std::chrono::steady_clock::time_point target) {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait_until(lock, target, [this] { return stopped; });
    }
};

class WriteRateLimiter {
   public:
    WriteRateLimiter(double aggregate_mbps, size_t num_writers)
        : enabled_(aggregate_mbps > 0.0 && num_writers > 0),
          bytes_per_sec_(enabled_ ? (aggregate_mbps * static_cast<double>(MB)) /
                                        static_cast<double>(num_writers)
                                  : 0.0) {}

    void Start(std::chrono::steady_clock::time_point now) {
        start_time_ = now;
        bytes_accounted_ = 0;
    }

    // Pace after a completed write op so average write throughput stays near
    // bytes_per_sec_. When deadline is set, clamp in floating-point before
    // converting to clock ticks so extreme rates never overflow duration_cast.
    void PaceAfterOp(size_t op_bytes,
                     std::optional<std::chrono::steady_clock::time_point>
                         deadline = std::nullopt,
                     PacingStopSignal* stop_signal = nullptr) {
        if (!enabled_ || op_bytes == 0) return;
        bytes_accounted_ += op_bytes;
        const double target_elapsed_sec =
            static_cast<double>(bytes_accounted_) / bytes_per_sec_;
        const auto now = std::chrono::steady_clock::now();
        auto sleep_to = [&](std::chrono::steady_clock::time_point target) {
            if (target <= now) return;
            if (stop_signal != nullptr) {
                stop_signal->WaitUntil(target);
            } else {
                std::this_thread::sleep_until(target);
            }
        };
        if (deadline.has_value()) {
            const double max_elapsed_sec =
                std::chrono::duration<double>(*deadline - start_time_).count();
            if (!std::isfinite(target_elapsed_sec) ||
                target_elapsed_sec >= max_elapsed_sec) {
                sleep_to(*deadline);
                return;
            }
        }
        const double clamped_sec = (!std::isfinite(target_elapsed_sec) ||
                                    target_elapsed_sec > kMaxDurationSec)
                                       ? kMaxDurationSec
                                       : std::max(0.0, target_elapsed_sec);
        const auto target_time =
            start_time_ +
            std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                std::chrono::duration<double>(clamped_sec));
        sleep_to(target_time);
    }

   private:
    bool enabled_ = false;
    double bytes_per_sec_ = 0.0;
    std::chrono::steady_clock::time_point start_time_{};
    size_t bytes_accounted_ = 0;
};

// ============================================================================
// Key Index Generator (supports different access patterns)
// ============================================================================

class KeyIndexGenerator {
   public:
    using ZipfCdfPtr = std::shared_ptr<const std::vector<double>>;

    struct State {
        std::mt19937_64 rng;
        size_t sequential_idx = 0;
    };

    static ZipfCdfPtr BuildZipfCdf(size_t num_keys, double skew) {
        auto cdf = std::make_shared<std::vector<double>>(num_keys);
        if (num_keys == 0) return cdf;
        double sum = 0.0;
        for (size_t i = 1; i <= num_keys; ++i) {
            sum += 1.0 / std::pow(static_cast<double>(i), skew);
        }
        double cumulative = 0.0;
        for (size_t i = 0; i < num_keys; ++i) {
            cumulative +=
                (1.0 / std::pow(static_cast<double>(i + 1), skew)) / sum;
            (*cdf)[i] = cumulative;
        }
        // Guard against floating-point rounding leaving back() < 1.0.
        cdf->back() = 1.0;
        return cdf;
    }

    KeyIndexGenerator(size_t num_keys, AccessPattern pattern,
                      double zipf_skew = 1.0, size_t seed = 42,
                      size_t stride = 1, size_t start_step = 0,
                      ZipfCdfPtr shared_zipf_cdf = nullptr)
        : num_keys_(num_keys),
          pattern_(pattern),
          rng_(seed),
          sequential_idx_(start_step),
          stride_(num_keys > 0 ? std::max<size_t>(1, std::min(stride, num_keys))
                               : 1),
          num_groups_(num_keys > 0 ? (num_keys + stride_ - 1) / stride_ : 1) {
        if (pattern == AccessPattern::ZIPF) {
            if (shared_zipf_cdf && shared_zipf_cdf->size() == num_keys) {
                zipf_cdf_ = std::move(shared_zipf_cdf);
            } else {
                zipf_cdf_ = BuildZipfCdf(num_keys, zipf_skew);
            }
        }
    }

    State SaveState() const { return State{rng_, sequential_idx_}; }

    void RestoreState(const State& state) {
        rng_ = state.rng;
        sequential_idx_ = state.sequential_idx;
    }

    // Get next key index based on pattern
    size_t Next() {
        if (num_keys_ == 0) return 0;
        switch (pattern_) {
            case AccessPattern::SEQUENTIAL:
                return sequential_idx_++ % num_keys_;

            case AccessPattern::UNIFORM: {
                std::uniform_int_distribution<size_t> dist(0, num_keys_ - 1);
                return dist(rng_);
            }

            case AccessPattern::ZIPF:
                return SampleZipf();

            case AccessPattern::SCATTERED:
                return NextScattered();
        }
        return 0;
    }

    // Get index for specific operation (deterministic for verification)
    size_t GetForOp(size_t op_index) const {
        if (num_keys_ == 0) return 0;
        switch (pattern_) {
            case AccessPattern::SEQUENTIAL:
                return op_index % num_keys_;
            case AccessPattern::SCATTERED: {
                const size_t offset = (op_index / num_groups_) % stride_;
                const size_t group = (op_index % num_groups_ +
                                      (offset * num_groups_) / stride_) %
                                     num_groups_;
                const size_t idx = group * stride_ + offset;
                return idx < num_keys_ ? idx : idx % num_keys_;
            }
            case AccessPattern::UNIFORM:
            case AccessPattern::ZIPF:
                // Use op_index as seed for deterministic but "random-looking"
                // access
                return (op_index * 2654435761ULL) %
                       num_keys_;  // Knuth's multiplicative hash
        }
        return op_index % num_keys_;
    }

   private:
    size_t SampleZipf() {
        std::uniform_real_distribution<double> dist(0.0, 1.0);
        double u = dist(rng_);
        // Binary search for the appropriate bucket
        const auto& cdf = *zipf_cdf_;
        auto it = std::lower_bound(cdf.begin(), cdf.end(), u);
        size_t idx = static_cast<size_t>(std::distance(cdf.begin(), it));
        return std::min(idx, num_keys_ - 1);
    }

    size_t NextScattered() {
        // Step across populate batches (groups of stride_ keys) so each read
        // batch spreads across distinct buckets/disks before advancing to the
        // next offset within each group. Rotate the starting group by offset so
        // multi-threaded callers starting at distinct offsets (for example when
        // batch_size is a multiple of thread count) do not hit the same groups
        // in lockstep.
        while (true) {
            const size_t step = sequential_idx_++;
            const size_t offset = (step / num_groups_) % stride_;
            const size_t group =
                (step % num_groups_ + (offset * num_groups_) / stride_) %
                num_groups_;
            const size_t idx = group * stride_ + offset;
            if (idx < num_keys_) {
                return idx;
            }
        }
    }

    size_t num_keys_;
    AccessPattern pattern_;
    std::mt19937_64 rng_;
    size_t sequential_idx_ = 0;
    size_t stride_ = 1;
    size_t num_groups_ = 1;
    ZipfCdfPtr zipf_cdf_;
};

// ============================================================================
// Reusable Batch Containers (avoid allocation in hot path)
// ============================================================================

struct BatchContainers {
    std::unordered_map<std::string, std::vector<mooncake::Slice>> offload_batch;
    std::unordered_map<std::string, mooncake::Slice> load_batch;
    std::vector<size_t> key_indices;

    void Reserve(size_t batch_size) {
        offload_batch.reserve(batch_size);
        load_batch.reserve(batch_size);
        key_indices.resize(batch_size);
    }

    void ClearOffload() { offload_batch.clear(); }

    void ClearLoad() { load_batch.clear(); }
};

// ============================================================================
// Data Generator with Checksum Support
// ============================================================================

class DataGenerator {
   public:
    static constexpr uint64_t kLcgMul = 6364136223846793005ULL;
    static constexpr uint64_t kLcgInc = 1442695040888963407ULL;
    static constexpr uint64_t kTailSalt = 0x9e3779b97f4a7c15ULL;

    explicit DataGenerator(size_t seed = 42) : rng_(seed) {}

    // Generate a unique key for the given operation index
    std::string GenerateKey(size_t index) {
        return "kvcache_block_" + std::to_string(index);
    }

    static uint64_t KeyHeadTag(size_t key_index) {
        return static_cast<uint64_t>(key_index) * kLcgMul + kLcgInc;
    }

    static uint64_t KeyTailTag(size_t key_index) {
        return (static_cast<uint64_t>(key_index) ^ kTailSalt) * kLcgMul +
               kLcgInc;
    }

    // Fill buffer with deterministic data based on seed_index.
    // Returns checksum of generated data.
    uint64_t FillBuffer(char* buffer, size_t size, size_t seed_index) {
        uint64_t val = static_cast<uint64_t>(seed_index) * kLcgMul + kLcgInc;

        size_t num_words = size / sizeof(uint64_t);

        for (size_t i = 0; i < num_words; ++i) {
            std::memcpy(buffer + i * sizeof(val), &val, sizeof(val));
            val = val * kLcgMul + kLcgInc;
        }

        // Fill remaining bytes
        size_t remaining = size % sizeof(uint64_t);
        if (remaining > 0) {
            std::memcpy(buffer + num_words * sizeof(uint64_t), &val, remaining);
        }

        return ComputeChecksum(buffer, size);
    }

    // O(1) per-key stamp on a pre-filled slot buffer: writes distinct
    // key_index-derived tags into the leading and trailing 8 bytes using
    // memcpy for alignment safety.
    void StampKeyMarker(char* buffer, size_t size, size_t key_index) {
        if (size == 0) return;
        const uint64_t head_tag = KeyHeadTag(key_index);
        const size_t head_len = std::min(sizeof(uint64_t), size);
        std::memcpy(buffer, &head_tag, head_len);
        if (size > sizeof(uint64_t)) {
            const uint64_t tail_tag = KeyTailTag(key_index);
            const size_t tail_offset =
                std::max(sizeof(uint64_t), size - sizeof(uint64_t));
            const size_t tail_len = size - tail_offset;
            std::memcpy(buffer + tail_offset, &tail_tag, tail_len);
        }
    }

    // Verify buffer matches expected content for key_index (full LCG fill)
    bool VerifyBuffer(const char* buffer, size_t size, size_t key_index) {
        uint64_t val = static_cast<uint64_t>(key_index) * kLcgMul + kLcgInc;

        // Packed bucket values can start at any byte after the key, even
        // when the buffer passed to O_DIRECT was page-aligned.
        size_t num_words = size / sizeof(uint64_t);

        for (size_t i = 0; i < num_words; ++i) {
            uint64_t actual;
            std::memcpy(&actual, buffer + i * sizeof(actual), sizeof(actual));
            if (actual != val) {
                return false;  // Mismatch
            }
            val = val * kLcgMul + kLcgInc;
        }

        // Check remaining bytes
        size_t remaining = size % sizeof(uint64_t);
        if (remaining > 0) {
            uint64_t expected = 0;
            std::memcpy(&expected, &val, remaining);
            uint64_t actual = 0;
            std::memcpy(&actual, buffer + num_words * sizeof(uint64_t),
                        remaining);
            if (actual != expected) {
                return false;
            }
        }

        return true;
    }

    // Verify full content of a buffer prepared via FillBuffer(slot_index) +
    // StampKeyMarker(key_index). Alignment-safe for packed unaligned readback.
    bool VerifyBuffer(const char* buffer, size_t size, size_t key_index,
                      size_t slot_index) {
        if (size == 0) return true;
        const uint64_t expected_head = KeyHeadTag(key_index);
        const size_t head_len = std::min(sizeof(uint64_t), size);
        if (std::memcmp(buffer, &expected_head, head_len) != 0) {
            return false;
        }
        if (size <= sizeof(uint64_t)) {
            return true;
        }

        const uint64_t expected_tail = KeyTailTag(key_index);
        const size_t tail_offset =
            std::max(sizeof(uint64_t), size - sizeof(uint64_t));
        const size_t tail_len = size - tail_offset;
        if (std::memcmp(buffer + tail_offset, &expected_tail, tail_len) != 0) {
            return false;
        }

        // Verify interior [sizeof(uint64_t), tail_offset) against slot_index's
        // LCG stream (skipping word 0, which the head tag overwrote).
        uint64_t val = static_cast<uint64_t>(slot_index) * kLcgMul + kLcgInc;
        val = val * kLcgMul + kLcgInc;

        const size_t interior_full_words = tail_offset / sizeof(uint64_t);
        for (size_t i = 1; i < interior_full_words; ++i) {
            uint64_t actual;
            std::memcpy(&actual, buffer + i * sizeof(actual), sizeof(actual));
            if (actual != val) {
                return false;
            }
            val = val * kLcgMul + kLcgInc;
        }

        const size_t interior_rem = tail_offset % sizeof(uint64_t);
        if (interior_rem > 0) {
            if (std::memcmp(buffer + interior_full_words * sizeof(uint64_t),
                            &val, interior_rem) != 0) {
                return false;
            }
        }

        return true;
    }

    // Legacy: Generate random data (still used for some setup)
    std::unique_ptr<char[]> GenerateData(size_t size) {
        auto data = std::make_unique<char[]>(size);
        uint64_t val = rng_();
        for (size_t i = 0; i < size; i += sizeof(uint64_t)) {
            size_t remaining = std::min(sizeof(uint64_t), size - i);
            std::memcpy(data.get() + i, &val, remaining);
            val = val * kLcgMul + kLcgInc;
        }
        return data;
    }

   private:
    std::mt19937_64 rng_;
};

// Built-in self-test validating that pre-filled slot + O(1) key marker
// verification catches head/tail/interior tampering, key misplacement across
// batches sharing a slot, slot misplacement, and unaligned packed reads.
bool RunVerifySelfTest() {
    DataGenerator gen;
    auto expect = [](bool cond, const char* msg) {
        if (!cond) LOG(ERROR) << "VerifySelfTest: " << msg;
        return cond;
    };
    for (size_t size : {size_t(1), size_t(8), size_t(9), size_t(16), size_t(17),
                        size_t(8192), size_t(8193)}) {
        for (size_t offset : {size_t(0), size_t(1), size_t(7), size_t(15)}) {
            std::vector<char> backing(size + offset + 16, 0);
            char* buf = backing.data() + offset;
            constexpr size_t kSlot = 3;
            constexpr size_t kKey = 35;
            gen.FillBuffer(buf, size, kSlot);
            gen.StampKeyMarker(buf, size, kKey);
            if (!expect(gen.VerifyBuffer(buf, size, kKey, kSlot), "valid") ||
                !expect(!gen.VerifyBuffer(buf, size, kKey + 32, kSlot),
                        "misplaced key")) {
                return false;
            }
            auto check_flip = [&](size_t pos, const char* label) {
                buf[pos] ^= 0x05;
                const bool caught = !gen.VerifyBuffer(buf, size, kKey, kSlot);
                buf[pos] ^= 0x05;
                return expect(caught, label);
            };
            if (!check_flip(0, "head flip")) return false;
            if (size > sizeof(uint64_t) && !check_flip(size - 1, "tail flip")) {
                return false;
            }
            if (size > 2 * sizeof(uint64_t)) {
                if (!check_flip(size / 2, "mid flip") ||
                    !check_flip(size - sizeof(uint64_t) - 1,
                                "last interior flip") ||
                    !expect(!gen.VerifyBuffer(buf, size, kKey, kSlot + 1),
                            "slot mismatch")) {
                    return false;
                }
            }
        }
    }

    BenchmarkStats stats;
    constexpr size_t kCap = 200;
    stats.InitThreads(2, 1000, kCap);
    for (size_t i = 0; i < 1000; ++i)
        stats.GetThreadStats(0).RecordIO(true, 1.0, 64);
    for (size_t i = 0; i < 100; ++i)
        stats.GetThreadStats(1).RecordIO(true, 10.0, 64);
    stats.GetThreadStats(0).RecordIO(true, 0.25, 64);
    stats.GetThreadStats(1).RecordIO(true, 50.0, 64);
    stats.Finalize();
    if (!expect(stats.GetSampledLatencyCount() <= 130 &&
                    stats.GetTotalSuccessfulOps() == 1102 &&
                    stats.GetMinLatency() == 0.25 &&
                    stats.GetMaxLatency() == 50.0,
                "reservoir stats")) {
        return false;
    }

    // Verify NextScattered bijection (including partial tail group) and
    // multi-thread bucket spread when batch_size is a multiple of thread count.
    {
        constexpr size_t kPartialKeys = 100;
        constexpr size_t kStride = 16;
        KeyIndexGenerator partial_gen(kPartialKeys, AccessPattern::SCATTERED,
                                      1.0, 42, kStride);
        std::vector<bool> seen(kPartialKeys, false);
        for (size_t i = 0; i < kPartialKeys; ++i) {
            const size_t idx = partial_gen.Next();
            if (!expect(idx < kPartialKeys && !seen[idx],
                        "scattered partial bijection")) {
                return false;
            }
            seen[idx] = true;
        }
    }
    {
        // BenchConcurrentLoad shape: T=4, B=16, ops=16 -> 64 groups.
        constexpr size_t kThreads = 4;
        constexpr size_t kBatch = 16;
        constexpr size_t kOps = 16;
        constexpr size_t kTotalKeys = kThreads * kOps * kBatch;
        std::vector<bool> seen_keys(kTotalKeys, false);
        std::unordered_set<size_t> op0_groups;
        for (size_t t = 0; t < kThreads; ++t) {
            const size_t start_step = t * kOps * kBatch;
            KeyIndexGenerator gen_t(kTotalKeys, AccessPattern::SCATTERED, 1.0,
                                    42 + t, kBatch, start_step);
            for (size_t op = 0; op < kOps; ++op) {
                for (size_t i = 0; i < kBatch; ++i) {
                    const size_t idx = gen_t.Next();
                    if (!expect(idx < kTotalKeys && !seen_keys[idx],
                                "scattered concurrent disjoint")) {
                        return false;
                    }
                    seen_keys[idx] = true;
                    if (op == 0) {
                        op0_groups.insert(idx / kBatch);
                    }
                }
            }
        }
        if (!expect(op0_groups.size() == kThreads * kBatch,
                    "scattered T=4 B=16 spread")) {
            return false;
        }
    }
    {
        // BenchConcurrentLoad shape: T=16, B=32, ops=20 -> 320 groups.
        constexpr size_t kThreads = 16;
        constexpr size_t kBatch = 32;
        constexpr size_t kOps = 20;
        constexpr size_t kTotalKeys = kThreads * kOps * kBatch;
        std::unordered_set<size_t> op0_groups;
        for (size_t t = 0; t < kThreads; ++t) {
            const size_t start_step = t * kOps * kBatch;
            KeyIndexGenerator gen_t(kTotalKeys, AccessPattern::SCATTERED, 1.0,
                                    42 + t, kBatch, start_step);
            for (size_t i = 0; i < kBatch; ++i) {
                op0_groups.insert(gen_t.Next() / kBatch);
            }
        }
        if (!expect(op0_groups.size() == kThreads * kOps,
                    "scattered T=16 B=32 spread")) {
            return false;
        }
    }
    {
        // BenchMixedRW default thread/batch shape: R=8, W=2, B=32, ops=100.
        constexpr size_t kReaders = 8;
        constexpr size_t kWriters = 2;
        constexpr size_t kBatch = 32;
        constexpr size_t kOps = 100;
        constexpr size_t kInitialKeys =
            kOps * kBatch * (kReaders + kWriters) / 2;
        std::unordered_set<size_t> op0_groups;
        for (size_t t = 0; t < kReaders; ++t) {
            const size_t start_step = (t * kInitialKeys) / kReaders;
            KeyIndexGenerator gen_t(kInitialKeys, AccessPattern::SCATTERED, 1.0,
                                    42 + t, kBatch, start_step);
            for (size_t i = 0; i < kBatch; ++i) {
                op0_groups.insert(gen_t.Next() / kBatch);
            }
        }
        if (!expect(op0_groups.size() == kReaders * kBatch,
                    "scattered mixed_rw R=8 B=32 spread")) {
            return false;
        }
    }

    std::cout << "Verify self-test passed\n";
    return true;
}

// ============================================================================
// Backend Factory
// ============================================================================

std::shared_ptr<mooncake::StorageBackendInterface> CreateBackend(
    BackendType type, const std::string& storage_path, size_t capacity_bytes,
    bool restart = false) {
    const CacheMode cache_mode = StringToCacheMode(FLAGS_cache_mode);
    mooncake::FileStorageConfig config;
    config.storage_filepath = storage_path;
    config.total_size_limit = capacity_bytes;
    config.total_keys_limit = 10'000'000;
    config.use_uring = EffectiveUseUring(cache_mode);

    switch (type) {
        case BackendType::OFFSET_ALLOCATOR: {
            config.storage_backend_type =
                mooncake::StorageBackendType::kOffsetAllocator;
            mooncake::OffsetAllocatorBackendConfig offset_config;
            if (restart) {
                // A clean shutdown checkpoints the index in relaxed mode.
                // With persistence disabled Init would start with an empty
                // file.
                offset_config.persist_mode =
                    mooncake::OffsetPersistMode::kRelaxed;
            }
            return std::make_shared<mooncake::OffsetAllocatorStorageBackend>(
                config, offset_config);
        }
        case BackendType::BUCKET: {
            config.storage_backend_type = mooncake::StorageBackendType::kBucket;
            mooncake::BucketBackendConfig bucket_config;
            bucket_config.bucket_size_limit = 256 * MB;
            bucket_config.bucket_keys_limit = 500;
            bucket_config.aligned_direct_write =
                EffectiveBucketAlignedDirectWrite(cache_mode);
            return std::make_shared<mooncake::BucketStorageBackend>(
                config, bucket_config);
        }
        case BackendType::FILE_PER_KEY: {
            config.storage_backend_type =
                mooncake::StorageBackendType::kFilePerKey;
            mooncake::FilePerKeyConfig fpk_config;
            fpk_config.fsdir = "file_per_key_bench";
            fpk_config.enable_eviction = false;
            return std::make_shared<mooncake::StorageBackendAdaptor>(
                config, fpk_config);
        }
    }
    return nullptr;
}

// ============================================================================
// Utility Functions
// ============================================================================

// Each test owns only the directories it created. Keep them alive across
// both phases of restart and destroy the backend before removing its files.
class BenchmarkStorage {
   public:
    explicit BenchmarkStorage(const std::string& roots) {
        for (const auto& root : mooncake::ResolveOffloadDiskPaths(roots)) {
            std::error_code ec;
            fs::create_directories(root, ec);
            if (ec) {
                LOG(ERROR) << "Cannot create storage root " << root << ": "
                           << ec.message();
                g_io_failed = true;
                return;
            }
            std::string dir =
                (fs::path(root) / "mooncake-bench-XXXXXX").string();
            if (!::mkdtemp(dir.data())) {
                PLOG(ERROR)
                    << "Cannot create benchmark directory under " << root;
                g_io_failed = true;
                return;
            }
            dirs_.push_back(dir);
            if (!path_.empty()) path_ += ',';
            path_ += dir;
        }
        ready_ = true;
        std::cout << "  Benchmark directories: " << path_ << "\n";
    }
    BenchmarkStorage(const BenchmarkStorage&) = delete;
    BenchmarkStorage& operator=(const BenchmarkStorage&) = delete;

    ~BenchmarkStorage() {
        if (ready_ && FLAGS_skip_cleanup) return;
        for (const auto& dir : dirs_) {
            std::error_code ec;
            fs::remove_all(dir, ec);
            if (ec) {
                LOG(ERROR) << "Cannot clean up " << dir << ": " << ec.message();
                g_io_failed = true;
            }
        }
    }

    bool ready() const { return ready_; }
    const std::string& path() const { return path_; }

   private:
    std::vector<std::string> dirs_;
    std::string path_;
    bool ready_ = false;
};

mooncake::ErrorCode AcceptBatch(const std::vector<std::string>&,
                                std::vector<mooncake::StorageObjectMetadata>&) {
    return mooncake::ErrorCode::OK;
}

bool InitBackend(mooncake::StorageBackendInterface& backend) {
    auto result = backend.Init();
    if (!result) {
        LOG(ERROR) << "Init failed: " << result.error();
        g_io_failed = true;
    }
    return result.has_value();
}

bool ScanFilePerKey(mooncake::StorageBackendInterface& backend) {
    auto result = backend.ScanMeta(AcceptBatch);
    if (!result) {
        LOG(ERROR) << "ScanMeta failed: " << result.error();
        g_io_failed = true;
    }
    return result.has_value();
}

// Verify that every target directory supports 4 KiB-aligned O_DIRECT before
// BucketStorageBackend opens data files, since normal Store offload falls back
// to buffered page cache when O_DIRECT is refused.
bool CheckAlignedDirectWriteSupport(const std::string& storage_path) {
#ifdef O_DIRECT
    for (const auto& dir : mooncake::ResolveOffloadDiskPaths(storage_path)) {
        std::string probe =
            (fs::path(dir) / ".mooncake-direct-probe-XXXXXX").string();
        const int fd = ::mkstemp(probe.data());
        if (fd < 0) {
            PLOG(ERROR) << "Cannot create O_DIRECT probe file under " << dir;
            g_io_failed = true;
            return false;
        }
        ::unlink(probe.c_str());

        int direct_error = 0;
#ifdef STATX_DIOALIGN
        struct statx stx{};
        if (::statx(fd, "", AT_EMPTY_PATH, STATX_DIOALIGN, &stx) == 0 &&
            (stx.stx_mask & STATX_DIOALIGN) != 0) {
            if (stx.stx_dio_offset_align == 0 ||
                stx.stx_dio_offset_align > kAlignment ||
                stx.stx_dio_mem_align > kAlignment) {
                direct_error = EINVAL;
            }
        }
#endif
        if (direct_error == 0) {
            const int file_flags = ::fcntl(fd, F_GETFL);
            if (file_flags < 0 ||
                ::fcntl(fd, F_SETFL, file_flags | O_DIRECT) != 0) {
                direct_error = errno;
            }
        }
        ::close(fd);

        if (direct_error != 0) {
            LOG(ERROR) << "Required O_DIRECT unavailable for " << dir << ": "
                       << std::strerror(direct_error);
            g_io_failed = true;
            return false;
        }
    }
    return true;
#else
    LOG(ERROR) << "Required O_DIRECT is not supported on this platform for "
               << storage_path;
    g_io_failed = true;
    return false;
#endif
}

std::shared_ptr<mooncake::StorageBackendInterface> OpenBackend(
    BackendType type, const std::string& storage_path, size_t capacity,
    bool restart = false) {
    if (type == BackendType::BUCKET &&
        EffectiveBucketAlignedDirectWrite(
            StringToCacheMode(FLAGS_cache_mode)) &&
        !CheckAlignedDirectWriteSupport(storage_path)) {
        return nullptr;
    }
    auto backend = CreateBackend(type, storage_path, capacity, restart);
    if (!backend || !InitBackend(*backend) ||
        (type == BackendType::FILE_PER_KEY && !ScanFilePerKey(*backend))) {
        g_io_failed = true;
        return nullptr;
    }
    return backend;
}

// Bucket returns an ID. The other backends can report partial success by
// returning fewer keys than requested, even when the expected has a value.
bool FullWrite(BackendType type,
               const tl::expected<int64_t, mooncake::ErrorCode>& result,
               size_t expected_keys) {
    return result && (type == BackendType::BUCKET ||
                      *result == static_cast<int64_t>(expected_keys));
}

bool Populate(BackendType type, mooncake::StorageBackendInterface& backend,
              const std::unordered_map<std::string,
                                       std::vector<mooncake::Slice>>& batch) {
    auto result = backend.BatchOffload(batch, AcceptBatch);
    if (FullWrite(type, result, batch.size())) return true;
    LOG(ERROR) << "Pre-population failed for batch of " << batch.size()
               << " keys";
    g_io_failed = true;
    return false;
}

// Print system info (best effort)
void PrintSystemInfo() {
#ifdef __linux__
    struct utsname uts;
    if (uname(&uts) == 0) {
        std::cout << "  System:       " << uts.sysname << " " << uts.release
                  << "\n";
        std::cout << "  Machine:      " << uts.machine << "\n";
    }
#else
    std::cout << "  System:       " << "macOS/BSD" << "\n";
#endif
}

// Print cache mode warning/status
void PrintCacheModeWarning(CacheMode mode, BackendType backend) {
    if (mode != CacheMode::DIRECT && EffectiveUseUring(mode)) {
        std::cout << "  Data reads use io_uring+O_DIRECT (--use_uring).\n";
        if (mode == CacheMode::BUFFERED) return;
    }
    switch (mode) {
        case CacheMode::BUFFERED:
            std::cout << "\n  ⚠️  WARNING: Running in BUFFERED mode (page cache "
                         "enabled)\n";
            std::cout << "     Results may reflect RAM bandwidth, not SSD "
                         "performance.\n";
            std::cout << "     Use --cache_mode=fadvise_dontneed (no root), "
                         "--cache_mode=direct (O_DIRECT), or\n";
            std::cout << "     --cache_mode=drop_cache_external (root) for "
                         "cold-cache testing.\n\n";
            break;

        case CacheMode::DIRECT:
            std::cout << "\n  ℹ️  DIRECT (O_DIRECT) mode enabled.\n";
            if (backend == BackendType::BUCKET) {
                std::cout << "     Bucket reads use io_uring+O_DIRECT; data "
                             "writes use "
                          << (IsBucketPackedDirectWriteEnv()
                                  ? "packed io_uring+O_DIRECT"
                                  : "aligned O_DIRECT")
                          << " (.meta writes remain buffered).\n\n";
            } else if (backend == BackendType::OFFSET_ALLOCATOR) {
                std::cout << "     OffsetAllocator data reads and writes use "
                             "io_uring+O_DIRECT.\n\n";
            } else {
                std::cout << "     FilePerKey reads use io_uring+O_DIRECT "
                             "(pre-population writes remain buffered and are "
                             "synced/evicted before timed reads).\n\n";
            }
            break;

        case CacheMode::FADVISE_DONTNEED:
            std::cout << "\n  ℹ️  FADVISE_DONTNEED mode enabled.\n";
            std::cout << "     Benchmark files will be flushed "
                         "(fdatasync) and evicted from the page cache\n";
            std::cout << "     via posix_fadvise(POSIX_FADV_DONTNEED) before "
                         "timed read/mixed/churn/restart phases.\n\n";
            break;

        case CacheMode::DROP_CACHE_EXTERNAL:
            std::cout << "\n  ℹ️  DROP_CACHE_EXTERNAL mode selected.\n";
            std::cout << "     Drops Linux page cache via "
                         "/proc/sys/vm/drop_caches after pre-population "
                         "(requires root).\n\n";
            break;
    }
}

// Print full benchmark configuration
void PrintBenchmarkConfig(BackendType backend, CacheMode cache_mode) {
    const auto disk_paths =
        mooncake::ResolveOffloadDiskPaths(FLAGS_storage_path);
    std::cout << "\n" << std::string(70, '=') << "\n";
    std::cout << "           STORAGE BACKEND BENCHMARK\n";
    std::cout << std::string(70, '=') << "\n";
    PrintSystemInfo();
    std::cout << "\n  --- Configuration ---\n";
    std::cout << "  Backend:      " << BackendTypeToString(backend) << "\n";
    std::cout << "  Storage:      " << FLAGS_storage_path;
    if (disk_paths.size() > 1) {
        std::cout << " (" << disk_paths.size() << " disks)";
    }
    std::cout << "\n";
    std::cout << "  Capacity:     " << FLAGS_capacity_gb << " GB\n";
    std::cout << "  Value size:   " << (FLAGS_value_size / KB)
              << " KB (aligned: "
              << (AlignUp(FLAGS_value_size, kAlignment) / KB) << " KB)\n";
    std::cout << "  Batch size:   " << FLAGS_batch_size << "\n";
    std::cout << "  Operations:   " << FLAGS_num_operations
              << " (warmup: " << FLAGS_warmup_operations << ")\n";
    std::cout << "  Threads:      " << FLAGS_num_threads << "\n";
    if (FLAGS_test == "mixed_rw" && FLAGS_duration_sec > 0.0) {
        std::cout << "  Duration:     " << FLAGS_duration_sec << " s\n";
    }
    if (FLAGS_write_rate_mbps > 0.0) {
        std::cout << "  Write rate:   " << FLAGS_write_rate_mbps
                  << " MB/s (aggregate cap)\n";
    }
    std::cout << "  Fill ratio:   " << (FLAGS_fill_ratio * 100) << "%\n";
    std::cout << "\n  --- Cache & Verification ---\n";
    std::cout << "  Cache mode:   " << CacheModeToString(cache_mode) << "\n";
    std::cout << "  Use io_uring: "
              << (EffectiveUseUring(cache_mode) ? "yes" : "no") << "\n";
    if (backend == BackendType::BUCKET) {
        std::cout << "  Direct write: "
                  << (IsBucketPackedDirectWriteEnv()
                          ? "packed (env)"
                          : (EffectiveBucketAlignedDirectWrite(cache_mode)
                                 ? "aligned"
                                 : "buffered"))
                  << "\n";
    }
    if (backend != BackendType::BUCKET) {
        std::cout << "  Data writes:  "
                  << (backend == BackendType::OFFSET_ALLOCATOR &&
                              EffectiveUseUring(cache_mode)
                          ? "io_uring+O_DIRECT"
                          : "buffered")
                  << "\n";
    }
    const bool verifies_values =
        FLAGS_test == "all" || FLAGS_test == "offload" ||
        FLAGS_test == "concurrent_offload" || FLAGS_test == "load" ||
        FLAGS_test == "concurrent_load" || FLAGS_test == "restart";
    std::cout << "  Verify:       "
              << (verifies_values && FLAGS_verify ? "yes" : "no");
    if (verifies_values && FLAGS_verify && FLAGS_test != "restart" &&
        FLAGS_verify_rate > 1) {
        std::cout << " (1 in " << FLAGS_verify_rate << " ops)";
    }
    std::cout << "\n";
    std::cout << "  Fail fast:    " << (FLAGS_fail_fast ? "yes" : "no") << "\n";
    std::cout << "\n  --- Access Pattern ---\n";
    const bool is_load_test =
        FLAGS_test == "load" || FLAGS_test == "concurrent_load";
    const AccessPattern printed_pattern =
        (is_load_test || FLAGS_test == "all")
            ? EffectiveLoadPattern()
            : StringToAccessPattern(FLAGS_pattern);
    std::cout << "  Pattern:      " << AccessPatternToString(printed_pattern);
    if (FLAGS_test == "all" && IsPatternFlagDefault()) {
        std::cout << " (default for load/concurrent_load)";
    }
    std::cout << "\n";
    if (printed_pattern == AccessPattern::ZIPF) {
        std::cout << "  Zipf skew:    " << FLAGS_zipf_skew << "\n";
    }
    std::cout << std::string(70, '=') << "\n";

    PrintCacheModeWarning(cache_mode, backend);
}

void PrintHeader(const std::string& test_name, BackendType backend_type,
                 size_t value_size, size_t batch_size, size_t num_threads = 1) {
    std::cout << "\n" << std::string(70, '=') << "\n";
    std::cout << "[" << test_name << "]\n";
    std::cout << "  Backend:      " << BackendTypeToString(backend_type)
              << "\n";
    if (value_size > 0) {
        std::cout << "  Value size:   " << (value_size / KB) << " KB\n";
    }
    if (batch_size > 0) {
        std::cout << "  Batch size:   " << batch_size << "\n";
    }
    if (num_threads > 1) {
        std::cout << "  Threads:      " << num_threads << "\n";
    }
    std::cout << std::string(70, '-') << "\n";
}

// Check for corruption and optionally fail fast
bool CheckVerification(size_t checksum_failures, const std::string& context) {
    if (checksum_failures > 0) {
        g_total_checksum_failures.fetch_add(checksum_failures);
        LOG(ERROR) << "*** DATA CORRUPTION DETECTED: " << checksum_failures
                   << " checksum failures in " << context << " ***";
        if (FLAGS_fail_fast) {
            LOG(FATAL) << "Exiting due to --fail_fast=true";
        }
        return false;
    }
    return true;
}

// Determine if this operation should be verified
// NOTE: op_index should be the measured operation index (starting at 0 after
// warmup), not the total operation index including warmup.
inline bool ShouldVerify(size_t measured_op_index, bool is_warmup) {
    if (!FLAGS_verify) return false;
    if (is_warmup && FLAGS_verify_warmup_all) return true;
    // verify_rate means "verify 1 in N operations"
    return (measured_op_index % FLAGS_verify_rate) == 0;
}

// Re-read the measured batches that ShouldVerify() selects by replaying
// `key_gen` deterministically and check their content. Callers run this after
// the wall clock has stopped, so verification never counts toward throughput.
// When `stamped_slot_count > 0`, buffers are verified against the pre-filled
// slot (`key_idx % stamped_slot_count`) plus head/tail key markers; otherwise
// against full per-key LCG generation. Data is checked through the slice
// pointers left in the load map, since a backend may redirect them.
size_t VerifyReadbackPattern(mooncake::StorageBackendInterface& backend,
                             const KeySet& keys, DataGenerator& gen,
                             BufferPool& buffers, KeyIndexGenerator& key_gen,
                             size_t num_ops, size_t batch_size,
                             size_t value_size, const std::string& context,
                             size_t stamped_slot_count = 0,
                             bool verify_all = false, size_t key_offset = 0) {
    if (!FLAGS_verify) return 0;

    std::unordered_map<std::string, mooncake::Slice> load_batch;
    load_batch.reserve(batch_size);
    std::vector<size_t> unique_keys;
    unique_keys.reserve(batch_size);
    size_t failures = 0;

    for (size_t op = 0; op < num_ops; ++op) {
        const bool verify_op =
            verify_all || ShouldVerify(op, /*is_warmup=*/false);
        if (!verify_op) {
            for (size_t i = 0; i < batch_size; ++i) {
                (void)key_gen.Next();
            }
            continue;
        }

        load_batch.clear();
        unique_keys.clear();
        for (size_t i = 0; i < batch_size; ++i) {
            const size_t key_idx = key_offset + key_gen.Next();
            const size_t slot = unique_keys.size();
            auto [it, inserted] = load_batch.emplace(
                keys.Get(key_idx),
                mooncake::Slice{buffers.Get(slot), value_size});
            if (inserted) {
                // Poison the entire aligned buffer (including O_DIRECT
                // headroom) before each readback so stale bytes from prior
                // writes or reads cannot mask incomplete/no-op loads.
                std::memset(buffers.Get(slot), 0xA5, buffers.BufferSize());
                unique_keys.push_back(key_idx);
            }
        }

        auto result = backend.BatchLoad(load_batch);
        if (!result) {
            g_io_failed = true;
            LOG(ERROR) << context << ": readback failed for measured op " << op;
            continue;
        }

        for (size_t key_idx : unique_keys) {
            const auto& slice = load_batch.at(keys.Get(key_idx));
            const bool ok =
                slice.size == value_size &&
                (stamped_slot_count > 0
                     ? gen.VerifyBuffer(static_cast<const char*>(slice.ptr),
                                        value_size, key_idx,
                                        key_idx % stamped_slot_count)
                     : gen.VerifyBuffer(static_cast<const char*>(slice.ptr),
                                        value_size, key_idx));
            if (!ok) {
                LOG(ERROR) << context << ": checksum mismatch for key "
                           << key_idx;
                if (FLAGS_fail_fast) CheckVerification(1, context);
                ++failures;
            }
        }
    }
    return failures;
}

// Convenience wrapper for contiguous sequential batches covering
// [first_key + op * batch_size, first_key + (op + 1) * batch_size).
size_t VerifyReadback(mooncake::StorageBackendInterface& backend,
                      const KeySet& keys, DataGenerator& gen,
                      BufferPool& buffers, size_t first_key, size_t num_ops,
                      size_t batch_size, size_t value_size,
                      const std::string& context, size_t stamped_slot_count = 0,
                      bool verify_all = false) {
    KeyIndexGenerator seq_gen(keys.Size(), AccessPattern::SEQUENTIAL, 1.0, 42,
                              batch_size, first_key);
    return VerifyReadbackPattern(backend, keys, gen, buffers, seq_gen, num_ops,
                                 batch_size, value_size, context,
                                 stamped_slot_count, verify_all);
}

// ============================================================================
// Benchmark: Init
// ============================================================================

double BenchInit(BackendType type, const std::string& roots, size_t capacity) {
    PrintHeader("INIT", type, 0, 0);

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return -1;
    const auto& storage_path = storage.path();

    auto backend = CreateBackend(type, storage_path, capacity);
    if (!backend) {
        g_io_failed = true;
        LOG(ERROR) << "Failed to create backend";
        return -1;
    }

    auto start = std::chrono::steady_clock::now();
    auto result = backend->Init();
    auto end = std::chrono::steady_clock::now();

    double elapsed_ms =
        std::chrono::duration<double, std::milli>(end - start).count();

    if (!result) {
        g_io_failed = true;
        LOG(ERROR) << "Init failed with error: "
                   << static_cast<int>(result.error());
        return -1;
    }

    std::cout << "  Init time: " << std::fixed << std::setprecision(2)
              << elapsed_ms << " ms\n";
    return elapsed_ms;
}

// ============================================================================
// Benchmark: BatchOffload (Write)
// ============================================================================

void BenchBatchOffload(BackendType type, const std::string& roots,
                       size_t capacity, size_t value_size, size_t batch_size,
                       size_t num_operations, size_t warmup_operations,
                       BenchmarkStats& stats) {
    PrintHeader("BATCH_OFFLOAD", type, value_size, batch_size);

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    size_t total_ops = warmup_operations + num_operations;
    size_t total_keys = total_ops * batch_size;
    size_t aligned_size = AlignUp(value_size, kAlignment);

    // === PRE-ALLOCATE EVERYTHING OUTSIDE TIMED REGION ===
    DataGenerator gen;
    KeySet keys;
    keys.Init(total_keys);

    BufferPool write_buffers;
    write_buffers.Init(batch_size, value_size);
    // Pre-fill each slot once outside the timed loop; inside the loop we only
    // stamp O(1) head/tail key markers to avoid CPU FillBuffer pollution.
    for (size_t i = 0; i < batch_size; ++i) {
        gen.FillBuffer(write_buffers.Get(i), value_size, i);
    }

    // Reusable batch container (avoid allocation in hot path)
    BatchContainers batch;
    batch.Reserve(batch_size);

    stats.Clear();
    stats.InitThreads(1, num_operations);
    auto& thread_stats = stats.GetStats();
    thread_stats.Reserve(num_operations);

    std::cout << "  Aligned buffer size: " << (aligned_size / KB) << " KB\n";
    std::cout << "  Warmup: " << warmup_operations << " operations\n";
    std::cout << "  Benchmark: " << num_operations << " operations\n";

    WriteRateLimiter rate_limiter(FLAGS_write_rate_mbps, 1);

    size_t key_index = 0;
    bool timer_started = false;

    for (size_t op = 0; op < total_ops; ++op) {
        bool is_warmup = (op < warmup_operations);

        // === SETUP OUTSIDE TIMED REGION ===
        // Stamp O(1) per-key head/tail markers onto the pre-filled slot buffers
        for (size_t i = 0; i < batch_size; ++i) {
            batch.key_indices[i] = key_index + i;
            gen.StampKeyMarker(write_buffers.Get(i), value_size,
                               batch.key_indices[i]);
        }

        // Build batch object (allocation here is fine - outside timed region)
        // Note: we clear and rebuild each iteration, but it's not in the timed
        // path
        batch.ClearOffload();
        for (size_t i = 0; i < batch_size; ++i) {
            batch.offload_batch.emplace(
                keys.Get(batch.key_indices[i]),
                std::vector<mooncake::Slice>{
                    {write_buffers.Get(i), value_size}});
        }

        // Start timer right before first measured op
        if (!is_warmup && !timer_started) {
            stats.StartTimer();
            rate_limiter.Start(std::chrono::steady_clock::now());
            timer_started = true;
        }

        // === TIMED REGION - ONLY THE ACTUAL OPERATION ===
        auto start = std::chrono::steady_clock::now();
        auto result = backend->BatchOffload(batch.offload_batch, AcceptBatch);
        auto end = std::chrono::steady_clock::now();
        // === END TIMED REGION ===

        key_index += batch_size;

        if (is_warmup && !FullWrite(type, result, batch.offload_batch.size())) {
            LOG(ERROR) << "Warmup write failed at operation " << op;
            g_io_failed = true;
            return;
        }
        if (!is_warmup) {
            double latency_ms =
                std::chrono::duration<double, std::milli>(end - start).count();
            const size_t op_bytes = batch_size * value_size;
            const bool ok = FullWrite(type, result, batch.offload_batch.size());
            thread_stats.RecordIO(ok, latency_ms, op_bytes);
            if (!ok) {
                g_io_failed = true;
                if (FLAGS_write_rate_mbps > 0.0) {
                    break;
                }
            } else if (op + 1 < total_ops) {
                rate_limiter.PaceAfterOp(op_bytes);
            }
        }
    }

    stats.StopTimer();
    stats.Finalize();

    // === WRITE VERIFICATION (after timing, sample readback) ===
    if (FLAGS_verify && thread_stats.errors == 0) {
        std::cout << "  Verifying writes (readback check)...\n";

        size_t failures = 0;
        if (FLAGS_verify_warmup_all && warmup_operations > 0) {
            failures += VerifyReadback(
                *backend, keys, gen, write_buffers, /*first_key=*/0,
                warmup_operations, batch_size, value_size,
                "BatchOffload warmup", /*stamped_slot_count=*/batch_size,
                /*verify_all=*/true);
        }
        failures += VerifyReadback(
            *backend, keys, gen, write_buffers, warmup_operations * batch_size,
            num_operations, batch_size, value_size, "BatchOffload",
            /*stamped_slot_count=*/batch_size);
        if (CheckVerification(failures, "BatchOffload") &&
            !g_io_failed.load()) {
            const size_t verify_ops =
                1 + (num_operations - 1) / FLAGS_verify_rate;
            std::cout << "  Write verification passed ("
                      << verify_ops * batch_size << " keys, " << verify_ops
                      << " ops sampled)";
            if (FLAGS_verify_warmup_all && warmup_operations > 0) {
                std::cout << " + " << warmup_operations
                          << " warmup ops verified";
            }
            std::cout << "\n";
        }
    }

    stats.PrintStatistics("BATCH_OFFLOAD");
}

// ============================================================================
// Benchmark: Concurrent Offload (multi-threaded write)
// ============================================================================

void BenchConcurrentOffload(BackendType type, const std::string& roots,
                            size_t capacity, size_t value_size,
                            size_t batch_size, size_t num_operations,
                            size_t warmup_operations, size_t num_threads,
                            BenchmarkStats& stats) {
    PrintHeader("CONCURRENT_OFFLOAD", type, value_size, batch_size,
                num_threads);

    const size_t ops_per_thread = num_operations;
    const size_t total_ops_per_thread = warmup_operations + ops_per_thread;
    const size_t total_keys = total_ops_per_thread * batch_size * num_threads;

    if (total_keys > capacity / value_size) {
        LOG(ERROR) << "concurrent_offload requires logical payload capacity ("
                   << capacity << " bytes) to fit " << total_keys << " keys ("
                   << total_keys << " * " << value_size
                   << " bytes, including warmup); increase --capacity_gb or "
                      "reduce workload size.";
        g_io_failed = true;
        return;
    }

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    KeySet keys;
    keys.Init(total_keys);

    std::cout << "  Threads: " << num_threads << "\n";
    std::cout << "  Warmup per thread: " << warmup_operations
              << " operations\n";
    std::cout << "  Ops per thread: " << ops_per_thread << "\n";

    stats.Clear();
    stats.InitThreads(num_threads, ops_per_thread);

    std::atomic<bool> warmup_failed{false};
    std::atomic<bool> write_failed{false};
    PacingStopSignal pacing_stop;
    std::latch ready_latch(num_threads);
    std::latch go_latch(1);
    std::latch end_latch(num_threads);
    // Released after the wall clock stops so readback verification never
    // overlaps with threads still in the measured write phase.
    std::latch timer_stopped(1);
    std::vector<std::thread> threads;
    threads.reserve(num_threads);

    for (size_t t = 0; t < num_threads; ++t) {
        threads.emplace_back([&, t]() {
            DataGenerator local_gen(42 + t);
            BufferPool local_buffers;
            local_buffers.Init(batch_size, value_size);
            for (size_t i = 0; i < batch_size; ++i) {
                local_gen.FillBuffer(local_buffers.Get(i), value_size, i);
            }

            BatchContainers batch;
            batch.Reserve(batch_size);

            ThreadStats& my_stats = stats.GetThreadStats(t);
            my_stats.Reserve(ops_per_thread);

            WriteRateLimiter rate_limiter(FLAGS_write_rate_mbps, num_threads);
            const size_t thread_base_key =
                t * total_ops_per_thread * batch_size;
            const size_t measured_base_key =
                thread_base_key + warmup_operations * batch_size;

            // Run untimed warmup writes before the synchronized start barrier.
            for (size_t op = 0; op < warmup_operations &&
                                !warmup_failed.load(std::memory_order_acquire);
                 ++op) {
                const size_t op_base = thread_base_key + op * batch_size;
                batch.ClearOffload();
                for (size_t i = 0; i < batch_size; ++i) {
                    const size_t key_idx = op_base + i;
                    local_gen.StampKeyMarker(local_buffers.Get(i), value_size,
                                             key_idx);
                    batch.offload_batch.emplace(
                        keys.Get(key_idx),
                        std::vector<mooncake::Slice>{
                            {local_buffers.Get(i), value_size}});
                }
                auto result =
                    backend->BatchOffload(batch.offload_batch, AcceptBatch);
                if (!FullWrite(type, result, batch.offload_batch.size())) {
                    LOG(ERROR) << "ConcurrentOffload warmup write failed on "
                                  "thread "
                               << t << " at operation " << op;
                    g_io_failed = true;
                    warmup_failed.store(true, std::memory_order_release);
                    break;
                }
            }

            ready_latch.count_down();
            go_latch.wait();
            if (warmup_failed.load(std::memory_order_acquire)) {
                end_latch.count_down();
                return;
            }
            rate_limiter.Start(std::chrono::steady_clock::now());

            for (size_t op = 0; op < ops_per_thread; ++op) {
                if (FLAGS_write_rate_mbps > 0.0 &&
                    write_failed.load(std::memory_order_acquire)) {
                    break;
                }
                const size_t op_base = measured_base_key + op * batch_size;
                batch.ClearOffload();
                for (size_t i = 0; i < batch_size; ++i) {
                    const size_t key_idx = op_base + i;
                    local_gen.StampKeyMarker(local_buffers.Get(i), value_size,
                                             key_idx);
                    batch.offload_batch.emplace(
                        keys.Get(key_idx),
                        std::vector<mooncake::Slice>{
                            {local_buffers.Get(i), value_size}});
                }

                auto start = std::chrono::steady_clock::now();
                auto result =
                    backend->BatchOffload(batch.offload_batch, AcceptBatch);
                auto end = std::chrono::steady_clock::now();

                const double latency_ms =
                    std::chrono::duration<double, std::milli>(end - start)
                        .count();
                const bool ok =
                    FullWrite(type, result, batch.offload_batch.size());
                const size_t op_bytes = batch_size * value_size;
                my_stats.RecordIO(ok, latency_ms, op_bytes);
                if (!ok) {
                    g_io_failed = true;
                    write_failed.store(true, std::memory_order_release);
                    pacing_stop.NotifyStop();
                    if (FLAGS_write_rate_mbps > 0.0) {
                        break;
                    }
                } else if (op + 1 < ops_per_thread) {
                    rate_limiter.PaceAfterOp(op_bytes, std::nullopt,
                                             &pacing_stop);
                }
            }

            end_latch.count_down();

            // === VERIFICATION AFTER THE MEASURED PHASE ===
            timer_stopped.wait();
            if (FLAGS_verify && !write_failed.load(std::memory_order_acquire)) {
                if (FLAGS_verify_warmup_all && warmup_operations > 0) {
                    my_stats.checksum_failures += VerifyReadback(
                        *backend, keys, local_gen, local_buffers,
                        thread_base_key, warmup_operations, batch_size,
                        value_size, "ConcurrentOffload warmup",
                        /*stamped_slot_count=*/batch_size,
                        /*verify_all=*/true);
                }
                my_stats.checksum_failures += VerifyReadback(
                    *backend, keys, local_gen, local_buffers, measured_base_key,
                    ops_per_thread, batch_size, value_size, "ConcurrentOffload",
                    /*stamped_slot_count=*/batch_size);
            }
        });
    }

    ready_latch.wait();
    if (warmup_failed.load(std::memory_order_acquire)) {
        go_latch.count_down();
        end_latch.wait();
        timer_stopped.count_down();
        for (auto& t : threads) {
            t.join();
        }
        return;
    }
    stats.StartTimer();
    go_latch.count_down();
    end_latch.wait();
    stats.StopTimer();
    timer_stopped.count_down();

    for (auto& t : threads) {
        t.join();
    }

    stats.Finalize();
    if (FLAGS_verify && !write_failed.load(std::memory_order_acquire)) {
        if (CheckVerification(stats.GetTotalChecksumFailures(),
                              "ConcurrentOffload") &&
            !g_io_failed.load()) {
            const size_t verify_ops_per_thread =
                1 + (ops_per_thread - 1) / FLAGS_verify_rate;
            const size_t total_verify_ops = verify_ops_per_thread * num_threads;
            std::cout << "  Write verification passed ("
                      << total_verify_ops * batch_size << " keys, "
                      << total_verify_ops << " ops sampled)";
            if (FLAGS_verify_warmup_all && warmup_operations > 0) {
                std::cout << " + " << (warmup_operations * num_threads)
                          << " warmup ops verified";
            }
            std::cout << "\n";
        }
    }
    stats.PrintStatistics("CONCURRENT_OFFLOAD");
}

// ============================================================================
// Benchmark: BatchLoad (Read) - THE CRITICAL BENCHMARK
// ============================================================================

void BenchBatchLoad(BackendType type, const std::string& roots, size_t capacity,
                    size_t value_size, size_t batch_size, size_t num_operations,
                    size_t warmup_operations, BenchmarkStats& stats) {
    PrintHeader("BATCH_LOAD", type, value_size, batch_size);

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    const size_t warmup_keys = warmup_operations * batch_size;
    const size_t measured_keys = num_operations * batch_size;
    const size_t total_keys = warmup_keys + measured_keys;
    size_t aligned_size = AlignUp(value_size, kAlignment);

    // === PRE-ALLOCATE EVERYTHING ===
    DataGenerator gen;
    KeySet keys;
    keys.Init(total_keys);

    BufferPool write_buffers, read_buffers;
    write_buffers.Init(batch_size, value_size);
    read_buffers.Init(batch_size, value_size);

    // Reusable containers
    BatchContainers batch;
    batch.Reserve(batch_size);

    // Phase 1: Write all data with deterministic stamped-slot content
    std::cout << "  Pre-populating " << total_keys << " keys...\n";
    for (size_t i = 0; i < batch_size; ++i) {
        gen.FillBuffer(write_buffers.Get(i), value_size, i);
    }

    for (size_t key_idx = 0; key_idx < total_keys; key_idx += batch_size) {
        for (size_t i = 0; i < batch_size && (key_idx + i) < total_keys; ++i) {
            gen.StampKeyMarker(write_buffers.Get(i), value_size, key_idx + i);
        }

        batch.ClearOffload();
        for (size_t i = 0; i < batch_size && (key_idx + i) < total_keys; ++i) {
            batch.offload_batch.emplace(
                keys.Get(key_idx + i), std::vector<mooncake::Slice>{
                                           {write_buffers.Get(i), value_size}});
        }

        if (!Populate(type, *backend, batch.offload_batch)) return;
    }

    std::cout << "  Pre-population complete.\n";

    // === DROP CACHE AFTER PRE-POPULATION (before timed benchmark) ===
    if (!PrepareColdCacheBeforeTimedPhase(StringToCacheMode(FLAGS_cache_mode),
                                          storage_path, "benchmark"))
        return;

    const AccessPattern pattern = EffectiveLoadPattern();
    std::cout << "  Aligned buffer size: " << (aligned_size / KB) << " KB\n";
    std::cout << "  Pattern: " << AccessPatternToString(pattern) << "\n";
    std::cout << "  Warmup: " << warmup_operations << " operations\n";
    std::cout << "  Benchmark: " << num_operations << " operations\n";
    std::cout << "  Verification: " << (FLAGS_verify ? "enabled" : "disabled");
    if (FLAGS_verify && FLAGS_verify_rate > 1) {
        std::cout << " (1 in " << FLAGS_verify_rate << ")";
    }
    std::cout << "\n";

    // Phase 2: Read data back with verification
    stats.Clear();
    stats.InitThreads(1, num_operations);
    auto& thread_stats = stats.GetStats();
    thread_stats.Reserve(num_operations);

    // Warmup reads [0, warmup_keys) sequentially so non-sequential measured
    // patterns (especially scattered under fadvise_dontneed) do not pre-warm
    // the measured [warmup_keys, total_keys) buckets before timing starts.
    for (size_t op = 0; op < warmup_operations; ++op) {
        batch.ClearLoad();
        for (size_t i = 0; i < batch_size; ++i) {
            const size_t key_idx = op * batch_size + i;
            batch.load_batch.emplace(
                keys.Get(key_idx),
                mooncake::Slice{read_buffers.Get(i), value_size});
            batch.key_indices[i] = key_idx;
        }

        if (FLAGS_verify_warmup_all && FLAGS_verify) {
            for (size_t i = 0; i < batch_size; ++i) {
                std::memset(read_buffers.Get(i), 0xA5,
                            read_buffers.BufferSize());
            }
        }

        auto result = backend->BatchLoad(batch.load_batch);
        if (!result) {
            LOG(ERROR) << "Warmup read failed: " << result.error();
            g_io_failed = true;
            return;
        }
        if (FLAGS_verify_warmup_all && FLAGS_verify) {
            // Verify all warmup ops inline: they run before the timer starts.
            for (size_t i = 0; i < batch_size; ++i) {
                const size_t key_idx = batch.key_indices[i];
                const auto& slice = batch.load_batch.at(keys.Get(key_idx));
                if (slice.size != value_size ||
                    !gen.VerifyBuffer(static_cast<const char*>(slice.ptr),
                                      value_size, key_idx,
                                      key_idx % batch_size)) {
                    thread_stats.RecordChecksumFailure();
                    LOG(ERROR)
                        << "Warmup verification failed for key " << key_idx;
                    if (FLAGS_fail_fast) {
                        CheckVerification(1, "BatchLoad warmup");
                    }
                }
            }
        }
    }

    KeyIndexGenerator key_gen(measured_keys, pattern, FLAGS_zipf_skew,
                              /*seed=*/42, /*stride=*/batch_size);
    const KeyIndexGenerator::State measured_start_state = key_gen.SaveState();

    for (size_t op = 0; op < num_operations; ++op) {
        // === SETUP OUTSIDE TIMED REGION ===
        // Build load request using reusable container, deduplicating repeated
        // keys sampled by uniform/zipf so throughput counts submitted bytes.
        batch.ClearLoad();
        size_t unique_count = 0;
        for (size_t i = 0; i < batch_size; ++i) {
            const size_t key_idx = warmup_keys + key_gen.Next();
            auto [it, inserted] = batch.load_batch.emplace(
                keys.Get(key_idx),
                mooncake::Slice{read_buffers.Get(unique_count), value_size});
            if (inserted) {
                batch.key_indices[unique_count++] = key_idx;
            }
        }

        // Start timer right before first measured op
        if (op == 0) {
            stats.StartTimer();
        }

        // === TIMED REGION - ONLY THE ACTUAL OPERATION ===
        auto start = std::chrono::steady_clock::now();
        auto result = backend->BatchLoad(batch.load_batch);
        auto end = std::chrono::steady_clock::now();
        // === END TIMED REGION ===

        double latency_ms =
            std::chrono::duration<double, std::milli>(end - start).count();
        thread_stats.RecordIO(result.has_value(), latency_ms,
                              batch.load_batch.size() * value_size);
    }

    stats.StopTimer();

    // === VERIFICATION AFTER THE MEASURED PHASE ===
    key_gen.RestoreState(measured_start_state);
    thread_stats.checksum_failures += VerifyReadbackPattern(
        *backend, keys, gen, read_buffers, key_gen, num_operations, batch_size,
        value_size, "BatchLoad", /*stamped_slot_count=*/batch_size,
        /*verify_all=*/false, /*key_offset=*/warmup_keys);
    stats.Finalize();

    // Final verification check
    CheckVerification(thread_stats.checksum_failures, "BatchLoad");

    stats.PrintStatistics("BATCH_LOAD");
}

// ============================================================================
// Benchmark: Concurrent Load (with thread-local stats, buffer pools)
// ============================================================================

void BenchConcurrentLoad(BackendType type, const std::string& roots,
                         size_t capacity, size_t value_size, size_t batch_size,
                         size_t num_operations, size_t num_threads,
                         BenchmarkStats& stats) {
    PrintHeader("CONCURRENT_LOAD", type, value_size, batch_size, num_threads);

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    size_t total_keys = num_operations * batch_size * num_threads;
    size_t ops_per_thread = num_operations;

    // === PRE-ALLOCATE SHARED RESOURCES ===
    DataGenerator gen;
    KeySet keys;
    keys.Init(total_keys);

    // Pre-populate data with verifiable stamped-slot content
    std::cout << "  Pre-populating " << total_keys << " keys...\n";

    BufferPool setup_buffers;
    setup_buffers.Init(batch_size, value_size);
    for (size_t i = 0; i < batch_size; ++i) {
        gen.FillBuffer(setup_buffers.Get(i), value_size, i);
    }

    for (size_t key_idx = 0; key_idx < total_keys; key_idx += batch_size) {
        for (size_t i = 0; i < batch_size && (key_idx + i) < total_keys; ++i) {
            gen.StampKeyMarker(setup_buffers.Get(i), value_size, key_idx + i);
        }

        std::unordered_map<std::string, std::vector<mooncake::Slice>>
            batch_object;
        batch_object.reserve(batch_size);
        for (size_t i = 0; i < batch_size && (key_idx + i) < total_keys; ++i) {
            std::vector<mooncake::Slice> slices;
            slices.emplace_back(
                mooncake::Slice{setup_buffers.Get(i), value_size});
            batch_object.emplace(keys.Get(key_idx + i), std::move(slices));
        }

        if (!Populate(type, *backend, batch_object)) return;
    }

    std::cout << "  Pre-population complete.\n";

    // === DROP CACHE AFTER PRE-POPULATION (before timed benchmark) ===
    if (!PrepareColdCacheBeforeTimedPhase(StringToCacheMode(FLAGS_cache_mode),
                                          storage_path,
                                          "concurrent load benchmark"))
        return;

    const AccessPattern pattern = EffectiveLoadPattern();
    std::cout << "  Threads: " << num_threads << "\n";
    std::cout << "  Ops per thread: " << ops_per_thread << "\n";
    std::cout << "  Pattern: " << AccessPatternToString(pattern) << "\n";

    KeyIndexGenerator::ZipfCdfPtr shared_zipf_cdf;
    if (pattern == AccessPattern::ZIPF) {
        shared_zipf_cdf =
            KeyIndexGenerator::BuildZipfCdf(total_keys, FLAGS_zipf_skew);
    }

    // === SETUP THREAD-LOCAL STATS (NO MUTEX IN HOT PATH) ===
    stats.Clear();
    stats.InitThreads(num_threads, ops_per_thread);

    std::latch ready_latch(num_threads);
    std::latch go_latch(1);
    std::latch end_latch(num_threads);
    // Released once the wall clock has stopped. Threads wait on it before
    // verifying, so an early thread's readback cannot compete with threads
    // still in the measured phase.
    std::latch timer_stopped(1);
    std::vector<std::thread> threads;
    threads.reserve(num_threads);

    for (size_t t = 0; t < num_threads; ++t) {
        threads.emplace_back([&, t]() {
            // === PER-THREAD RESOURCES (allocated before timing) ===
            DataGenerator local_gen(42 + t);
            BufferPool local_buffers;
            local_buffers.Init(batch_size, value_size);

            ThreadStats& my_stats = stats.GetThreadStats(t);
            my_stats.Reserve(ops_per_thread);

            const size_t start_step = t * ops_per_thread * batch_size;
            KeyIndexGenerator key_gen(total_keys, pattern, FLAGS_zipf_skew,
                                      42 + t, /*stride=*/batch_size, start_step,
                                      shared_zipf_cdf);
            const KeyIndexGenerator::State start_state = key_gen.SaveState();

            // === PRE-ALLOCATE REUSABLE CONTAINERS (avoid per-op allocation)
            // ===
            std::unordered_map<std::string, mooncake::Slice> load_slices;
            load_slices.reserve(batch_size);

            ready_latch.count_down();
            go_latch.wait();

            for (size_t op = 0; op < ops_per_thread; ++op) {
                // === SETUP OUTSIDE TIMED REGION ===
                // Clear but preserve capacity (no reallocation)
                load_slices.clear();

                size_t unique_count = 0;
                for (size_t i = 0; i < batch_size; ++i) {
                    const size_t key_idx = key_gen.Next();
                    auto [it, inserted] = load_slices.emplace(
                        keys.Get(key_idx),
                        mooncake::Slice{local_buffers.Get(unique_count),
                                        value_size});
                    if (inserted) {
                        ++unique_count;
                    }
                }

                // === TIMED REGION ===
                auto start = std::chrono::steady_clock::now();
                auto result = backend->BatchLoad(load_slices);
                auto end = std::chrono::steady_clock::now();
                // === END TIMED REGION ===

                double latency_ms =
                    std::chrono::duration<double, std::milli>(end - start)
                        .count();
                my_stats.RecordIO(result.has_value(), latency_ms,
                                  load_slices.size() * value_size);
            }

            end_latch.count_down();

            // === VERIFICATION AFTER THE MEASURED PHASE ===
            timer_stopped.wait();
            key_gen.RestoreState(start_state);
            my_stats.checksum_failures += VerifyReadbackPattern(
                *backend, keys, local_gen, local_buffers, key_gen,
                ops_per_thread, batch_size, value_size, "ConcurrentLoad",
                /*stamped_slot_count=*/batch_size);
        });
    }

    ready_latch.wait();
    stats.StartTimer();
    go_latch.count_down();
    end_latch.wait();
    stats.StopTimer();
    timer_stopped.count_down();

    for (auto& t : threads) {
        t.join();
    }

    stats.Finalize();
    CheckVerification(stats.GetTotalChecksumFailures(), "ConcurrentLoad");
    stats.PrintStatistics("CONCURRENT_LOAD");
}

// ============================================================================
// Benchmark: IsExist (Metadata Lookup) - with HIT/MISS separation
// ============================================================================

void BenchIsExist(BackendType type, const std::string& roots, size_t capacity,
                  size_t num_operations, BenchmarkStats& hit_stats,
                  BenchmarkStats& miss_stats) {
    PrintHeader("IS_EXIST", type, 0, 0);

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    DataGenerator gen;
    size_t value_size = 1024;  // Small values for IsExist test

    // Pre-populate half the keys (will be "hits")
    size_t num_keys = num_operations / 2;
    std::cout << "  Pre-populating " << num_keys
              << " keys for hit testing...\n";

    KeySet keys;
    keys.Init(num_operations);

    BufferPool setup_buf;
    setup_buf.Init(1, value_size);

    for (size_t i = 0; i < num_keys; ++i) {
        gen.FillBuffer(setup_buf.Get(0), value_size, i);
        std::unordered_map<std::string, std::vector<mooncake::Slice>> batch;
        batch[keys.Get(i)] = {mooncake::Slice{setup_buf.Get(0), value_size}};
        if (!Populate(type, *backend, batch)) return;
    }

    std::cout << "  Testing " << num_operations << " lookups:\n";
    std::cout << "    - Keys 0.." << (num_keys - 1) << " should HIT\n";
    std::cout << "    - Keys " << num_keys << ".." << (num_operations - 1)
              << " should MISS\n";

    // Initialize stats
    hit_stats.Clear();
    hit_stats.InitThreads(1, num_keys);
    miss_stats.Clear();
    miss_stats.InitThreads(1, num_operations - num_keys);

    auto& hit_thread_stats = hit_stats.GetStats();
    auto& miss_thread_stats = miss_stats.GetStats();

    hit_thread_stats.Reserve(num_keys);
    miss_thread_stats.Reserve(num_operations - num_keys);

    // === PHASE 1: Time HIT lookups separately ===
    std::cout << "  Phase 1: HIT lookups...\n";
    hit_stats.StartTimer();

    for (size_t i = 0; i < num_keys; ++i) {
        const std::string& key = keys.Get(i);

        auto start = std::chrono::steady_clock::now();
        auto result = backend->IsExist(key);
        auto end = std::chrono::steady_clock::now();

        double latency_ms =
            std::chrono::duration<double, std::milli>(end - start).count();
        hit_thread_stats.RecordOperation();

        // Verify it actually existed
        if (!result || !result.value()) {
            hit_thread_stats.RecordError();
            LOG(WARNING) << "Expected key " << i << " to exist but it didn't";
        } else {
            hit_thread_stats.RecordLatency(latency_ms);
        }
    }

    hit_stats.StopTimer();
    hit_stats.Finalize();

    // === PHASE 2: Time MISS lookups separately ===
    std::cout << "  Phase 2: MISS lookups...\n";
    miss_stats.StartTimer();

    for (size_t i = num_keys; i < num_operations; ++i) {
        const std::string& key = keys.Get(i);

        auto start = std::chrono::steady_clock::now();
        auto result = backend->IsExist(key);
        auto end = std::chrono::steady_clock::now();

        double latency_ms =
            std::chrono::duration<double, std::milli>(end - start).count();
        miss_thread_stats.RecordOperation();

        // Verify it actually didn't exist
        if (!result || result.value()) {
            miss_thread_stats.RecordError();
            LOG(WARNING) << "Expected key " << i << " to NOT exist but it did";
        } else {
            miss_thread_stats.RecordLatency(latency_ms);
        }
    }

    miss_stats.StopTimer();
    miss_stats.Finalize();

    std::cout << "\n  --- HIT Latency (key exists) ---";
    hit_stats.PrintStatistics("IS_EXIST_HIT");

    std::cout << "\n  --- MISS Latency (key not found) ---";
    miss_stats.PrintStatistics("IS_EXIST_MISS");
}

// Wrapper for backward compatibility
void BenchIsExist(BackendType type, const std::string& storage_path,
                  size_t capacity, size_t num_operations,
                  BenchmarkStats& stats) {
    BenchmarkStats miss_stats;
    BenchIsExist(type, storage_path, capacity, num_operations, stats,
                 miss_stats);
}

// ============================================================================
// PR3: Mixed Read/Write Workload
// ============================================================================

void BenchMixedRW(BackendType type, const std::string& roots, size_t capacity,
                  size_t value_size, size_t batch_size, size_t num_operations,
                  size_t read_threads, size_t write_threads,
                  BenchmarkStats& read_stats, BenchmarkStats& write_stats) {
    size_t total_threads = read_threads + write_threads;
    const bool use_duration = FLAGS_duration_sec > 0.0;
    PrintHeader("MIXED_RW", type, value_size, batch_size, total_threads);

    std::cout << "  Reader threads: " << read_threads << "\n";
    std::cout << "  Writer threads: " << write_threads << "\n";
    if (use_duration) {
        std::cout << "  Duration: " << FLAGS_duration_sec << " s\n";
    }
    if (FLAGS_write_rate_mbps > 0.0) {
        std::cout << "  Write rate limit: " << FLAGS_write_rate_mbps
                  << " MB/s\n";
    }

    // Keep the read set separate even when writers outnumber readers.
    // In duration mode, writers generate unbounded monotonic keys above
    // initial_keys directly so they never wrap into [0, initial_keys).
    const size_t keys_per_thread = num_operations * batch_size;
    const size_t initial_keys =
        read_threads ? std::max<size_t>(1, keys_per_thread * total_threads / 2)
                     : 0;
    const size_t total_keys =
        use_duration ? initial_keys
                     : (initial_keys + keys_per_thread * write_threads);

    const bool initial_exceeds_capacity =
        value_size > 0 && initial_keys > capacity / value_size;
    const size_t initial_bytes =
        initial_exceeds_capacity ? capacity : initial_keys * value_size;
    if (use_duration && initial_exceeds_capacity) {
        LOG(ERROR) << "mixed_rw duration mode requires logical payload "
                      "capacity ("
                   << capacity << " bytes) to fit pre-populated data ("
                   << initial_keys
                   << " keys); increase --capacity_gb or reduce "
                      "--num_operations.";
        g_io_failed = true;
        return;
    }
    if (use_duration && write_threads > 0 &&
        batch_size > (capacity - initial_bytes) / value_size) {
        LOG(ERROR) << "mixed_rw duration mode requires logical payload "
                      "capacity ("
                   << capacity << " bytes) to fit pre-populated data ("
                   << initial_keys << " keys) plus at least one write batch ("
                   << batch_size * value_size
                   << " bytes); increase --capacity_gb or reduce "
                      "--num_operations.";
        g_io_failed = true;
        return;
    }

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    DataGenerator gen;
    KeySet keys;
    keys.Init(total_keys);

    BufferPool setup_buffers;
    setup_buffers.Init(batch_size, value_size);
    for (size_t i = 0; i < batch_size; ++i) {
        gen.FillBuffer(setup_buffers.Get(i), value_size, i);
    }

    std::cout << "  Pre-populating " << initial_keys << " keys...\n";

    for (size_t key_idx = 0; key_idx < initial_keys; key_idx += batch_size) {
        for (size_t i = 0; i < batch_size && (key_idx + i) < initial_keys;
             ++i) {
            gen.StampKeyMarker(setup_buffers.Get(i), value_size, key_idx + i);
        }

        std::unordered_map<std::string, std::vector<mooncake::Slice>>
            batch_object;
        for (size_t i = 0; i < batch_size && (key_idx + i) < initial_keys;
             ++i) {
            batch_object[keys.Get(key_idx + i)] = {
                mooncake::Slice{setup_buffers.Get(i), value_size}};
        }
        if (!Populate(type, *backend, batch_object)) return;
    }

    std::cout << "  Pre-population complete.\n";

    // === DROP CACHE AFTER PRE-POPULATION (before timed benchmark) ===
    if (!PrepareColdCacheBeforeTimedPhase(StringToCacheMode(FLAGS_cache_mode),
                                          storage_path, "mixed_rw benchmark"))
        return;

    const AccessPattern read_pattern = StringToAccessPattern(FLAGS_pattern);
    KeyIndexGenerator::ZipfCdfPtr shared_zipf_cdf;
    if (read_threads > 0 && read_pattern == AccessPattern::ZIPF) {
        shared_zipf_cdf =
            KeyIndexGenerator::BuildZipfCdf(initial_keys, FLAGS_zipf_skew);
    }

    // Setup stats (cap retained latency samples in duration mode so long
    // high-IOPS runs stay within constant memory while keeping exact counters).
    const size_t reserve_ops =
        use_duration ? std::max<size_t>(num_operations, 1024) : num_operations;
    const size_t duration_sample_cap =
        use_duration ? kMaxDurationLatencySamples : 0;
    read_stats.Clear();
    read_stats.InitThreads(read_threads, reserve_ops, duration_sample_cap);
    write_stats.Clear();
    write_stats.InitThreads(write_threads, reserve_ops, duration_sample_cap);

    std::atomic<size_t> next_write_key{initial_keys};
    // Shared write budget for duration mode so writers cannot exceed
    // --capacity_gb on backends whose default quota tracks physical disk size.
    std::atomic<size_t> reserved_bytes{initial_bytes};
    std::atomic<bool> capacity_exhausted{false};
    std::atomic<bool> io_error_stopped{false};
    PacingStopSignal pacing_stop;
    auto should_stop = [&]() {
        return capacity_exhausted.load(std::memory_order_acquire) ||
               io_error_stopped.load(std::memory_order_acquire);
    };
    auto try_reserve_write_bytes = [&](size_t bytes) -> bool {
        size_t cur = reserved_bytes.load(std::memory_order_relaxed);
        while (true) {
            if (bytes > capacity || cur > capacity - bytes) {
                return false;
            }
            if (reserved_bytes.compare_exchange_weak(
                    cur, cur + bytes, std::memory_order_acq_rel,
                    std::memory_order_relaxed)) {
                return true;
            }
        }
    };
    std::latch ready_latch(total_threads);
    std::latch go_latch(1);
    std::atomic<size_t> readers_remaining{read_threads};
    std::atomic<size_t> writers_remaining{write_threads};
    std::latch end_latch(total_threads);
    std::chrono::steady_clock::time_point deadline{};
    std::vector<std::thread> threads;
    threads.reserve(total_threads);

    // Create reader threads
    for (size_t t = 0; t < read_threads; ++t) {
        threads.emplace_back([&, t]() {
            BufferPool local_buffers;
            local_buffers.Init(batch_size, value_size);
            BatchContainers batch;
            batch.Reserve(batch_size);

            ThreadStats& my_stats = read_stats.GetThreadStats(t);
            my_stats.Reserve(reserve_ops);

            const size_t start_step = (t * initial_keys) / read_threads;
            KeyIndexGenerator key_gen(
                initial_keys, read_pattern, FLAGS_zipf_skew, 42 + t,
                /*stride=*/batch_size, start_step, shared_zipf_cdf);

            auto run_read_op = [&]() -> bool {
                batch.ClearLoad();
                size_t unique_count = 0;
                for (size_t i = 0; i < batch_size; ++i) {
                    const size_t key_idx = key_gen.Next();
                    auto [it, inserted] = batch.load_batch.emplace(
                        keys.Get(key_idx),
                        mooncake::Slice{local_buffers.Get(unique_count),
                                        value_size});
                    if (inserted) {
                        ++unique_count;
                    }
                }

                auto start = std::chrono::steady_clock::now();
                auto result = backend->BatchLoad(batch.load_batch);
                auto end = std::chrono::steady_clock::now();

                double latency_ms =
                    std::chrono::duration<double, std::milli>(end - start)
                        .count();
                const bool ok = result.has_value();
                my_stats.RecordIO(ok, latency_ms,
                                  batch.load_batch.size() * value_size);
                return ok;
            };

            ready_latch.count_down();
            go_latch.wait();

            if (use_duration) {
                while (!should_stop() &&
                       std::chrono::steady_clock::now() < deadline) {
                    if (!run_read_op()) {
                        io_error_stopped.store(true, std::memory_order_release);
                        pacing_stop.NotifyStop();
                        break;
                    }
                }
            } else {
                for (size_t op = 0; op < num_operations; ++op) {
                    if (FLAGS_write_rate_mbps > 0.0 &&
                        io_error_stopped.load(std::memory_order_acquire)) {
                        break;
                    }
                    if (!run_read_op()) {
                        io_error_stopped.store(true, std::memory_order_release);
                        pacing_stop.NotifyStop();
                        if (FLAGS_write_rate_mbps > 0.0) {
                            break;
                        }
                    }
                }
            }

            if (readers_remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                1) {
                read_stats.StopTimer();
            }
            end_latch.count_down();
        });
    }

    // Create writer threads
    for (size_t t = 0; t < write_threads; ++t) {
        threads.emplace_back([&, t]() {
            DataGenerator local_gen(1000 + t);
            BufferPool local_buffers;
            local_buffers.Init(batch_size, value_size);
            // Pre-fill slot buffers once before timing starts so writers do
            // only O(1) key stamping inside the measured window.
            for (size_t i = 0; i < batch_size; ++i) {
                local_gen.FillBuffer(local_buffers.Get(i), value_size, i);
            }
            BatchContainers batch;
            batch.Reserve(batch_size);

            ThreadStats& my_stats = write_stats.GetThreadStats(t);
            my_stats.Reserve(reserve_ops);

            WriteRateLimiter rate_limiter(FLAGS_write_rate_mbps, write_threads);

            auto run_write_op = [&]() -> std::pair<bool, size_t> {
                const size_t base_key = next_write_key.fetch_add(batch_size);

                batch.ClearOffload();
                for (size_t i = 0; i < batch_size; ++i) {
                    const size_t key_idx = base_key + i;
                    local_gen.StampKeyMarker(local_buffers.Get(i), value_size,
                                             key_idx);
                    if (use_duration) {
                        batch.offload_batch.emplace(
                            local_gen.GenerateKey(key_idx),
                            std::vector<mooncake::Slice>{
                                {local_buffers.Get(i), value_size}});
                    } else {
                        batch.offload_batch.emplace(
                            keys.Get(key_idx),
                            std::vector<mooncake::Slice>{
                                {local_buffers.Get(i), value_size}});
                    }
                }

                auto start = std::chrono::steady_clock::now();
                auto result =
                    backend->BatchOffload(batch.offload_batch, AcceptBatch);
                auto end = std::chrono::steady_clock::now();

                double latency_ms =
                    std::chrono::duration<double, std::milli>(end - start)
                        .count();
                const size_t op_bytes = batch.offload_batch.size() * value_size;
                const bool ok =
                    FullWrite(type, result, batch.offload_batch.size());
                my_stats.RecordIO(ok, latency_ms, op_bytes);
                return {ok, op_bytes};
            };

            ready_latch.count_down();
            go_latch.wait();
            rate_limiter.Start(std::chrono::steady_clock::now());

            if (use_duration) {
                const size_t batch_bytes = batch_size * value_size;
                while (!should_stop() &&
                       std::chrono::steady_clock::now() < deadline) {
                    if (!try_reserve_write_bytes(batch_bytes)) {
                        capacity_exhausted.store(true,
                                                 std::memory_order_release);
                        pacing_stop.NotifyStop();
                        break;
                    }
                    const auto [ok, op_bytes] = run_write_op();
                    if (!ok) {
                        io_error_stopped.store(true, std::memory_order_release);
                        pacing_stop.NotifyStop();
                        break;
                    }
                    if (should_stop()) {
                        break;
                    }
                    rate_limiter.PaceAfterOp(op_bytes, deadline, &pacing_stop);
                }
            } else {
                for (size_t op = 0; op < num_operations; ++op) {
                    if (FLAGS_write_rate_mbps > 0.0 &&
                        io_error_stopped.load(std::memory_order_acquire)) {
                        break;
                    }
                    const auto [ok, op_bytes] = run_write_op();
                    if (!ok) {
                        io_error_stopped.store(true, std::memory_order_release);
                        pacing_stop.NotifyStop();
                        if (FLAGS_write_rate_mbps > 0.0) {
                            break;
                        }
                    } else if (op + 1 < num_operations) {
                        rate_limiter.PaceAfterOp(op_bytes, std::nullopt,
                                                 &pacing_stop);
                    }
                }
            }

            if (writers_remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                1) {
                write_stats.StopTimer();
            }
            end_latch.count_down();
        });
    }

    ready_latch.wait();
    if (use_duration) {
        deadline =
            std::chrono::steady_clock::now() +
            std::chrono::duration_cast<std::chrono::steady_clock::duration>(
                std::chrono::duration<double>(FLAGS_duration_sec));
    }
    read_stats.StartTimer();
    write_stats.StartTimer();
    go_latch.count_down();
    end_latch.wait();
    if (read_threads == 0) {
        read_stats.StopTimer();
    }
    if (write_threads == 0) {
        write_stats.StopTimer();
    }

    for (auto& t : threads) {
        t.join();
    }

    read_stats.Finalize();
    write_stats.Finalize();

    if (use_duration && io_error_stopped.load(std::memory_order_acquire)) {
        LOG(ERROR) << "mixed_rw duration window (" << FLAGS_duration_sec
                   << " s) stopped early after a backend I/O error.";
        g_io_failed = true;
    } else if (capacity_exhausted.load(std::memory_order_acquire)) {
        LOG(ERROR) << "mixed_rw duration window (" << FLAGS_duration_sec
                   << " s) exhausted logical payload capacity budget ("
                   << capacity << " bytes including " << initial_bytes
                   << " bytes pre-populated); increase --capacity_gb, reduce "
                      "--num_operations/--duration_sec, or set "
                      "--write_rate_mbps.";
        g_io_failed = true;
    } else if (use_duration) {
        if (read_threads > 0 && read_stats.GetTotalOperations() == 0) {
            LOG(ERROR) << "mixed_rw duration window (" << FLAGS_duration_sec
                       << " s) expired before any read operation executed.";
            g_io_failed = true;
        }
        if (write_threads > 0 && write_stats.GetTotalOperations() == 0) {
            LOG(ERROR) << "mixed_rw duration window (" << FLAGS_duration_sec
                       << " s) expired before any write operation executed.";
            g_io_failed = true;
        }
    }

    std::cout << "\n  --- READ Performance ---";
    read_stats.PrintStatistics("MIXED_RW_READ");

    std::cout << "\n  --- WRITE Performance ---";
    write_stats.PrintStatistics("MIXED_RW_WRITE");
}

// ============================================================================
// PR3: Churn Test (near-capacity steady-state)
// ============================================================================

void BenchChurn(BackendType type, const std::string& roots, size_t capacity,
                size_t value_size, size_t batch_size, size_t num_operations,
                double fill_ratio, BenchmarkStats& stats) {
    PrintHeader("CHURN", type, value_size, batch_size);
    std::cout << "  Fill ratio: " << (fill_ratio * 100) << "%\n";

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    auto backend = OpenBackend(type, storage_path, capacity);
    if (!backend) return;

    // Calculate how many keys to fill
    size_t target_bytes = static_cast<size_t>(capacity * fill_ratio);
    size_t num_fill_keys = target_bytes / value_size;

    DataGenerator gen;
    KeySet keys;
    keys.Init(num_fill_keys + num_operations * batch_size);

    BufferPool buffers;
    buffers.Init(batch_size, value_size);
    BatchContainers batch;
    batch.Reserve(batch_size);

    // Phase 1: Fill to target ratio
    std::cout << "  Filling to " << (num_fill_keys * value_size / MB) << " MB ("
              << num_fill_keys << " keys)...\n";

    for (size_t key_idx = 0; key_idx < num_fill_keys; key_idx += batch_size) {
        for (size_t i = 0; i < batch_size && (key_idx + i) < num_fill_keys;
             ++i) {
            gen.FillBuffer(buffers.Get(i), value_size, key_idx + i);
        }

        batch.ClearOffload();
        for (size_t i = 0; i < batch_size && (key_idx + i) < num_fill_keys;
             ++i) {
            batch.offload_batch.emplace(
                keys.Get(key_idx + i),
                std::vector<mooncake::Slice>{{buffers.Get(i), value_size}});
        }

        if (!Populate(type, *backend, batch.offload_batch)) return;
    }

    std::cout << "  Initial fill complete.\n";

    // === DROP CACHE AFTER INITIAL FILL (before timed churn benchmark) ===
    if (!PrepareColdCacheBeforeTimedPhase(StringToCacheMode(FLAGS_cache_mode),
                                          storage_path, "churn benchmark"))
        return;

    std::cout << "  Running churn: " << num_operations
              << " mixed read/overwrite ops...\n";

    // Phase 2: Churn - mix of reads and overwrites
    stats.Clear();
    stats.InitThreads(1, num_operations);
    auto& thread_stats = stats.GetStats();
    thread_stats.Reserve(num_operations);

    std::mt19937_64 rng(42);
    std::uniform_real_distribution<double> op_dist(0.0, 1.0);
    std::uniform_int_distribution<size_t> key_dist(0, num_fill_keys - 1);

    auto churn_start = std::chrono::steady_clock::now();
    stats.StartTimer();

    for (size_t op = 0; op < num_operations; ++op) {
        bool is_read = (op_dist(rng) < FLAGS_read_ratio);

        if (is_read) {
            // Read existing keys
            batch.ClearLoad();
            for (size_t i = 0; i < batch_size; ++i) {
                batch.key_indices[i] = key_dist(rng);
                batch.load_batch.emplace(
                    keys.Get(batch.key_indices[i]),
                    mooncake::Slice{buffers.Get(i), value_size});
            }

            auto start = std::chrono::steady_clock::now();
            auto result = backend->BatchLoad(batch.load_batch);
            auto end = std::chrono::steady_clock::now();

            double latency_ms =
                std::chrono::duration<double, std::milli>(end - start).count();
            thread_stats.RecordIO(result.has_value(), latency_ms,
                                  batch.load_batch.size() * value_size);
        } else {
            // Overwrite existing keys (forces allocator reuse)
            for (size_t i = 0; i < batch_size; ++i) {
                batch.key_indices[i] = key_dist(rng);
                gen.FillBuffer(buffers.Get(i), value_size,
                               batch.key_indices[i] + op * 1000);
            }

            batch.ClearOffload();
            for (size_t i = 0; i < batch_size; ++i) {
                batch.offload_batch.emplace(
                    keys.Get(batch.key_indices[i]),
                    std::vector<mooncake::Slice>{{buffers.Get(i), value_size}});
            }

            auto start = std::chrono::steady_clock::now();
            auto result =
                backend->BatchOffload(batch.offload_batch, AcceptBatch);
            auto end = std::chrono::steady_clock::now();

            double latency_ms =
                std::chrono::duration<double, std::milli>(end - start).count();
            thread_stats.RecordIO(
                FullWrite(type, result, batch.offload_batch.size()), latency_ms,
                batch.offload_batch.size() * value_size);
        }

        // Time-series reporting: wall clock for progress, and the busy rate
        // (bytes / sum of latencies) for the backend. The final stats report
        // wall-clock throughput.
        if (FLAGS_time_series && (op + 1) % FLAGS_report_interval == 0) {
            double wall_elapsed =
                std::chrono::duration<double>(std::chrono::steady_clock::now() -
                                              churn_start)
                    .count();
            // Sum of latencies for backend time
            double backend_time_sec =
                std::accumulate(thread_stats.latencies.begin(),
                                thread_stats.latencies.end(), 0.0) /
                1000.0;
            double backend_throughput =
                (backend_time_sec > 0)
                    ? static_cast<double>(thread_stats.bytes) / MB /
                          backend_time_sec
                    : 0;
            std::cout << "  [" << (op + 1) << "/" << num_operations << "] "
                      << "wall=" << std::fixed << std::setprecision(1)
                      << wall_elapsed << "s, "
                      << "ops=" << thread_stats.operations << ", "
                      << "throughput=" << std::setprecision(1)
                      << backend_throughput << " MB/s (backend)\n";
        }
    }

    stats.StopTimer();
    stats.Finalize();
    stats.PrintStatistics("CHURN");
}

// ============================================================================
// PR3: Restart Benchmark (recovery time)
// ============================================================================

void BenchRestart(BackendType type, const std::string& roots, size_t capacity,
                  size_t value_size, size_t num_keys) {
    PrintHeader("RESTART", type, value_size, 0);
    std::cout << "  Testing recovery with " << num_keys << " keys\n";

    BenchmarkStorage storage(roots);
    if (!storage.ready()) return;
    const auto& storage_path = storage.path();

    DataGenerator gen;
    KeySet keys;
    keys.Init(num_keys);

    BufferPool buffers;
    buffers.Init(1, value_size);

    // Phase 1: Create backend and populate data
    std::cout << "  Phase 1: Populating " << num_keys << " keys...\n";
    {
        auto backend =
            OpenBackend(type, storage_path, capacity, /*restart=*/true);
        if (!backend) return;

        for (size_t i = 0; i < num_keys; ++i) {
            gen.FillBuffer(buffers.Get(0), value_size, i);
            std::unordered_map<std::string, std::vector<mooncake::Slice>> batch;
            batch[keys.Get(i)] = {mooncake::Slice{buffers.Get(0), value_size}};
            if (!Populate(type, *backend, batch)) return;
        }

        std::cout << "  Population complete. Destroying backend...\n";
        // Backend destructor called here
    }

    if (!PrepareColdCacheBeforeTimedPhase(StringToCacheMode(FLAGS_cache_mode),
                                          storage_path, "restart benchmark"))
        return;

    // Phase 2: Measure restart time
    std::cout << "  Phase 2: Measuring restart time...\n";

    auto restart_start = std::chrono::steady_clock::now();

    auto backend =
        CreateBackend(type, storage_path, capacity, /*restart=*/true);
    if (!backend) {
        g_io_failed = true;
        LOG(ERROR) << "Failed to create backend on restart";
        return;
    }

    auto init_start = std::chrono::steady_clock::now();
    if (!InitBackend(*backend)) return;
    auto init_end = std::chrono::steady_clock::now();

    double init_ms =
        std::chrono::duration<double, std::milli>(init_end - init_start)
            .count();

    // For FilePerKey, ScanMeta is the expensive part
    double scanmeta_ms = 0;
    if (type == BackendType::FILE_PER_KEY) {
        auto scan_start = std::chrono::steady_clock::now();
        if (!ScanFilePerKey(*backend)) return;
        auto scan_end = std::chrono::steady_clock::now();
        scanmeta_ms =
            std::chrono::duration<double, std::milli>(scan_end - scan_start)
                .count();
    }

    auto restart_end = std::chrono::steady_clock::now();
    double total_restart_ms =
        std::chrono::duration<double, std::milli>(restart_end - restart_start)
            .count();

    // Phase 3: Measure first-load latency
    std::cout << "  Phase 3: Measuring first-load latency...\n";

    std::vector<double> first_load_latencies;
    first_load_latencies.reserve(10);
    size_t restart_verification_failures = 0;

    for (size_t i = 0; i < std::min(num_keys, size_t(10)); ++i) {
        if (FLAGS_verify) {
            std::memset(buffers.Get(0), 0xA5, buffers.BufferSize());
        }
        std::unordered_map<std::string, mooncake::Slice> load_batch;
        load_batch[keys.Get(i)] = mooncake::Slice{buffers.Get(0), value_size};

        auto start = std::chrono::steady_clock::now();
        auto result = backend->BatchLoad(load_batch);
        auto end = std::chrono::steady_clock::now();

        double latency_ms =
            std::chrono::duration<double, std::milli>(end - start).count();
        if (!result) {
            LOG(ERROR) << "Post-restart load failed for key " << i << ": "
                       << result.error();
            g_io_failed = true;
            return;
        }
        first_load_latencies.push_back(latency_ms);

        // Verify data through the returned slice pointer (O_DIRECT reads may
        // shift ptr within the aligned buffer).
        if (FLAGS_verify) {
            const auto& slice = load_batch.at(keys.Get(i));
            if (slice.size != value_size ||
                !gen.VerifyBuffer(static_cast<const char*>(slice.ptr),
                                  value_size, i)) {
                ++restart_verification_failures;
                LOG(ERROR) << "Post-restart verification failed for key " << i;
            }
        }
    }
    CheckVerification(restart_verification_failures, "Restart");

    // Report results
    std::cout << "\n  --- RESTART TIMING ---\n";
    std::cout << std::fixed << std::setprecision(2);
    std::cout << "  Total restart:    " << total_restart_ms << " ms\n";
    std::cout << "  Init() time:      " << init_ms << " ms\n";
    if (type == BackendType::FILE_PER_KEY) {
        std::cout << "  ScanMeta() time:  " << scanmeta_ms << " ms\n";
    }

    double avg_first_load = std::accumulate(first_load_latencies.begin(),
                                            first_load_latencies.end(), 0.0) /
                            first_load_latencies.size();
    std::cout << "\n  --- FIRST-LOAD LATENCY (post-restart) ---\n";
    std::cout << "  Samples:          " << first_load_latencies.size() << "\n";
    std::cout << "  Average:          " << avg_first_load << " ms\n";
    std::cout << "  First:            " << first_load_latencies[0] << " ms\n";
}

// ============================================================================
// Run All Benchmarks
// ============================================================================

struct BenchmarkResult {
    BackendType backend;
    std::string test_name;
    size_t value_size;
    size_t batch_size;
    size_t threads;
    double throughput_mbps;
    double p99_latency_ms;
};

void RunAllBenchmarks(const std::string& storage_path, size_t capacity) {
    std::vector<BackendType> backends = {BackendType::OFFSET_ALLOCATOR,
                                         BackendType::BUCKET,
                                         BackendType::FILE_PER_KEY};

    std::vector<BenchmarkResult> results;

    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "          STORAGE BACKEND BENCHMARK SUITE\n";
    std::cout << std::string(60, '=') << "\n";
    std::cout << "Storage Path: " << storage_path << "\n";
    std::cout << "Capacity: " << (capacity / GB) << " GB\n";

    for (auto backend_type : backends) {
        std::cout << "\n" << std::string(60, '=') << "\n";
        std::cout << "BACKEND: " << BackendTypeToString(backend_type) << "\n";
        std::cout << std::string(60, '=') << "\n";

        // Init benchmark
        if (BenchInit(backend_type, storage_path, capacity) < 0) return;

        // BatchLoad and BatchOffload with different parameters
        for (size_t value_size : {128 * KB, 512 * KB}) {
            for (size_t batch_size : {8, 32, 128}) {
                BenchmarkStats write_stats, read_stats;

                BenchBatchOffload(backend_type, storage_path, capacity,
                                  value_size, batch_size, 500, 50, write_stats);

                if (g_io_failed.load()) return;
                results.push_back({backend_type, "BATCH_OFFLOAD", value_size,
                                   batch_size, 1,
                                   write_stats.GetThroughputMBps(),
                                   write_stats.GetP99Latency()});

                BenchBatchLoad(backend_type, storage_path, capacity, value_size,
                               batch_size, 500, 50, read_stats);

                if (g_io_failed.load()) return;
                results.push_back({backend_type, "BATCH_LOAD", value_size,
                                   batch_size, 1,
                                   read_stats.GetThroughputMBps(),
                                   read_stats.GetP99Latency()});
            }
        }

        // Concurrent load test
        for (size_t threads : {4, 8}) {
            BenchmarkStats concurrent_stats;
            BenchConcurrentLoad(backend_type, storage_path, capacity, 128 * KB,
                                32, 200, threads, concurrent_stats);

            if (g_io_failed.load()) return;
            results.push_back({backend_type, "CONCURRENT_LOAD", 128 * KB, 32,
                               threads, concurrent_stats.GetThroughputMBps(),
                               concurrent_stats.GetP99Latency()});
        }

        // IsExist benchmark
        BenchmarkStats exist_stats;
        BenchIsExist(backend_type, storage_path, capacity, 10000, exist_stats);
        if (g_io_failed.load()) return;
    }

    // Print summary table
    std::cout << "\n" << std::string(100, '=') << "\n";
    std::cout << "                                 SUMMARY TABLE\n";
    std::cout << std::string(100, '=') << "\n";
    std::cout << std::left << std::setw(18) << "Backend" << std::setw(18)
              << "Test" << std::setw(12) << "Value(KB)" << std::setw(10)
              << "Batch" << std::setw(10) << "Threads" << std::setw(15)
              << "MB/s (wall)" << std::setw(12) << "P99(ms)" << "\n";
    std::cout << std::string(100, '-') << "\n";

    for (const auto& r : results) {
        std::cout << std::left << std::setw(18)
                  << BackendTypeToString(r.backend) << std::setw(18)
                  << r.test_name << std::setw(12) << (r.value_size / KB)
                  << std::setw(10) << r.batch_size << std::setw(10) << r.threads
                  << std::fixed << std::setprecision(2) << std::setw(15)
                  << r.throughput_mbps << std::setw(12) << r.p99_latency_ms
                  << "\n";
    }
    std::cout << std::string(100, '=') << "\n";
}

// ============================================================================
// Main
// ============================================================================

int main(int argc, char** argv) {
    google::InitGoogleLogging("StorageBackendBench");
    FLAGS_logtostderr = true;
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    if (FLAGS_verify_self_test) {
        const bool ok = RunVerifySelfTest();
        google::ShutdownGoogleLogging();
        return ok ? 0 : 1;
    }

    std::string storage_path = FLAGS_storage_path;
    size_t capacity = FLAGS_capacity_gb * GB;
    const bool run_all_backends = FLAGS_run_all || FLAGS_backend == "all";
    BackendType single_backend = BackendType::OFFSET_ALLOCATOR;
    if (!run_all_backends) {
        single_backend = StringToBackendType(FLAGS_backend);
        // OffsetAllocator's BatchOffload accounting requires a single writer.
        // Preserve explicit settings so invalid requests fail validation.
        if (single_backend == BackendType::OFFSET_ALLOCATOR &&
            FLAGS_test == "mixed_rw") {
            gflags::SetCommandLineOptionWithMode("write_threads", "1",
                                                 gflags::SET_FLAGS_DEFAULT);
        }
    }

    CacheMode cache_mode = CacheMode::BUFFERED;
    if (!ValidateBenchmarkConfig(storage_path, run_all_backends, single_backend,
                                 &cache_mode)) {
        google::ShutdownGoogleLogging();
        return 1;
    }

    if (run_all_backends) {
        RunAllBenchmarks(storage_path, capacity);
    } else {
        BackendType backend_type = single_backend;
        BenchmarkStats stats;

        // Print full configuration (PR1 requirement)
        PrintBenchmarkConfig(backend_type, cache_mode);

        if (FLAGS_test == "init" || FLAGS_test == "all") {
            BenchInit(backend_type, storage_path, capacity);
        }

        if (FLAGS_test == "offload" || FLAGS_test == "all") {
            BenchBatchOffload(backend_type, storage_path, capacity,
                              FLAGS_value_size, FLAGS_batch_size,
                              FLAGS_num_operations, FLAGS_warmup_operations,
                              stats);
        }

        if (FLAGS_test == "concurrent_offload") {
            stats.Clear();
            BenchConcurrentOffload(
                backend_type, storage_path, capacity, FLAGS_value_size,
                FLAGS_batch_size, FLAGS_num_operations, FLAGS_warmup_operations,
                FLAGS_num_threads, stats);
        }

        if (FLAGS_test == "load" || FLAGS_test == "all") {
            stats.Clear();
            BenchBatchLoad(backend_type, storage_path, capacity,
                           FLAGS_value_size, FLAGS_batch_size,
                           FLAGS_num_operations, FLAGS_warmup_operations,
                           stats);
        }

        if (FLAGS_test == "concurrent_load" || FLAGS_test == "all") {
            stats.Clear();
            BenchConcurrentLoad(backend_type, storage_path, capacity,
                                FLAGS_value_size, FLAGS_batch_size,
                                FLAGS_num_operations, FLAGS_num_threads, stats);
        }

        if (FLAGS_test == "exist" || FLAGS_test == "all") {
            stats.Clear();
            BenchIsExist(backend_type, storage_path, capacity,
                         FLAGS_num_operations, stats);
        }

        // PR3: New tests
        if (FLAGS_test == "mixed_rw") {
            BenchmarkStats read_stats, write_stats;
            BenchMixedRW(backend_type, storage_path, capacity, FLAGS_value_size,
                         FLAGS_batch_size, FLAGS_num_operations,
                         FLAGS_read_threads, FLAGS_write_threads, read_stats,
                         write_stats);
        }

        if (FLAGS_test == "churn") {
            stats.Clear();
            BenchChurn(backend_type, storage_path, capacity, FLAGS_value_size,
                       FLAGS_batch_size, FLAGS_num_operations, FLAGS_fill_ratio,
                       stats);
        }

        if (FLAGS_test == "restart") {
            BenchRestart(backend_type, storage_path, capacity, FLAGS_value_size,
                         FLAGS_num_operations);
        }
    }

    // Final corruption check
    size_t total_failures = g_total_checksum_failures.load();
    if (total_failures > 0) {
        std::cout << "\n" << std::string(70, '!') << "\n";
        std::cout << "  *** TOTAL CHECKSUM FAILURES: " << total_failures
                  << " ***\n";
        std::cout << std::string(70, '!') << "\n";
    }

    google::ShutdownGoogleLogging();

    return total_failures > 0 || g_io_failed.load() ? 1 : 0;
}
