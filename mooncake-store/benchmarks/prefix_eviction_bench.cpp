#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "prefix_eviction_workload.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <span>
#include <string>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

DEFINE_string(layout, "hybrid", "dense, indexed or hybrid");
DEFINE_string(policy, "lease", "lease, position, defer or both");
DEFINE_uint32(families, 32, "Even number of two-branch families in [2, 128]");
DEFINE_bool(shared_root, true, "Share the first 32 pages of each pair");
DEFINE_bool(dense_newer, false,
            "Give KV and index pages more recent leases than checkpoints");
DEFINE_double(eviction_ratio, 0.25, "Fraction of objects to evict in [0, 1]");

namespace mooncake::benchmarks::prefix {
namespace {
using Peer = test::MasterServiceTestPeer;
constexpr size_t kPages = 96;
constexpr size_t kStride = 32;
const TenantId kTenant = TenantId::Default();

struct Workload {
    std::vector<std::string> keys;
    std::vector<uint64_t> sizes;
    std::vector<KVCacheKind> kinds;
    std::vector<uint64_t> positions;
    std::vector<size_t> lease_slots;
    std::vector<Path> paths;

    void Add(KVCacheKind kind, uint64_t bytes, size_t page) {
        keys.push_back("prefix-" + std::to_string(keys.size()));
        sizes.push_back(bytes);
        kinds.push_back(kind);
        positions.push_back(page * kPageTokens);
    }

    void Extend(Path& path, size_t pages, size_t branch) {
        for (size_t i = path.size(); i < pages; ++i) {
            const size_t begin = keys.size();
            Add(FLAGS_layout == "dense" ? KVCacheKind::FULL : KVCacheKind::DSA,
                2'883'584, i);
            if (FLAGS_layout != "dense") Add(KVCacheKind::INDEXER, 92'928, i);
            const size_t dense_end = keys.size();
            if (FLAGS_layout == "hybrid" && (i + 1) % kStride == 0) {
                Add(KVCacheKind::MAMBA, 142'606'336, i);
                Add(KVCacheKind::MAMBA, 5'013'504, i);
            }
            path.push_back({begin, dense_end, keys.size()});
            // Reserve four time slots even on pages without an index or
            // checkpoint. Changing the layout must not change the page clock.
            for (size_t j = begin; j < keys.size(); ++j) {
                lease_slots.push_back(4 * (branch * kPages + i) + (j - begin));
            }
        }
    }

    void Generate() {
        for (size_t i = 0; i < FLAGS_families; ++i) {
            Path root;
            if (FLAGS_shared_root) Extend(root, kStride, 2 * i);
            for (size_t branch = 0; branch < 2; ++branch) {
                paths.push_back(root);
                Extend(paths.back(), kPages, 2 * i + branch);
            }
        }
    }
};

bool Populate(MasterService& service, const Workload& work) {
    const auto client = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "prefix_eviction_segment";
    segment.te_endpoint = segment.name;
    segment.base = 0x300000000ULL;
    // Virtual address space only. Allow for offset allocator rounding.
    segment.size = uint64_t{FLAGS_families} * (4ULL << 30);
    if (!service.MountSegment(segment, client)) {
        LOG(ERROR) << "Could not mount synthetic segment";
        return false;
    }

    // Give each object an expired deadline in its own 100 ms bucket.
    // The last half of the families are the most recently touched.
    const auto base = std::chrono::floor<std::chrono::seconds>(
                          std::chrono::system_clock::now()) -
                      std::chrono::hours(24);
    ReplicateConfig config;
    config.replica_num = 1;
    config.data_type = ObjectDataType::KVCACHE;
    for (size_t i = 0; i < work.keys.size(); ++i) {
        const auto& key = work.keys[i];
        config.kv_cache_kinds = std::vector<KVCacheKind>{work.kinds[i]};
        config.prefix_positions = std::vector<uint64_t>{work.positions[i]};
        auto put =
            service.PutStart(client, key, kTenant, work.sizes[i], config);
        if (!put || put->size() != 1 ||
            !service.PutEnd(client, key, kTenant, ReplicaType::MEMORY)) {
            LOG(ERROR) << "Could not populate " << key;
            return false;
        }
        auto guard =
            Peer::WriteObject(service, Peer::ObjectIdentity{kTenant, key});
        if (!guard) {
            LOG(ERROR) << "Missing just-written key " << key;
            return false;
        }
        // Model a second pass over dense pages only. Six hours exceeds
        // the entire synthetic time span even with 128 families.
        const bool refreshed =
            FLAGS_dense_newer && work.kinds[i] != KVCacheKind::MAMBA;
        guard->metadata().SetLeaseDeadline(
            base + std::chrono::milliseconds(100 * work.lease_slots[i]) +
            std::chrono::hours(refreshed ? 6 : 0));
    }
    return true;
}

void Report(const char* cohort, const Workload& work,
            std::span<const Path> paths, size_t pages,
            const std::vector<uint8_t>& live) {
    const Score s =
        Evaluate(paths, pages, FLAGS_layout == "hybrid", work.sizes, live);
    std::cout << std::fixed << std::setprecision(3)
              << "RESULT cohort=" << cohort << " requests=" << s.requests
              << " objects=" << s.objects << " live_objects=" << s.live_objects
              << " object_hit_pct=" << 100.0 * s.live_objects / s.objects
              << " bytes=" << s.bytes << " live_bytes=" << s.live_bytes
              << " byte_hit_pct=" << 100.0 * s.live_bytes / s.bytes
              << " stranded_bytes=" << s.stranded_bytes
              << " dense_complete=" << s.dense_complete << " full=" << s.full
              << " full_pct=" << 100.0 * s.full / s.requests
              << " recoverable_tokens=" << s.recoverable_tokens
              << " requested_tokens=" << s.requested_tokens
              << " recoverable_pct="
              << 100.0 * s.recoverable_tokens / s.requested_tokens << '\n';
}

bool Run() {
    const bool position = FLAGS_policy == "position" || FLAGS_policy == "both";
    const bool defer = FLAGS_policy == "defer" || FLAGS_policy == "both";
    auto config =
        MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::OFFSET)
            .set_eviction_ratio(0.0)
            .set_eviction_high_watermark_ratio(1.0)
            .set_default_kv_lease_ttl(0)
            .set_client_live_ttl_sec(86400)
            .set_enable_ha(false)
            .set_eviction_age_ms_per_prefix_token(position ? 16.0 : 0.0)
            .set_kv_cache_kind_evict(defer ? "MAMBA=DEFER" : "")
            .build();
    config.eviction_worker_threads = 1;
    MasterService service(config);
    if (service.Start() != ErrorCode::OK) {
        LOG(ERROR) << "Could not start MasterService";
        return false;
    }
    Peer peer(service);
    peer.StopEvictionThreadForTesting();
    Workload work;
    work.Generate();
    if (!Populate(service, work)) return false;
    const size_t before = service.GetKeyCount();
    if (before != work.keys.size()) {
        LOG(ERROR) << "Expected " << work.keys.size() << " keys, got "
                   << before;
        return false;
    }

    using Clock = std::chrono::steady_clock;
    const auto start = Clock::now();
    if (FLAGS_eviction_ratio > 0) {
        peer.RunBatchEvictForTesting(FLAGS_eviction_ratio,
                                     FLAGS_eviction_ratio);
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        Clock::now() - start);
    const size_t after = service.GetKeyCount();
    // One worker, one replica, no groups, and all leases expired. No
    // concurrent writer can replace a key or change the requested target.
    const auto target =
        static_cast<size_t>(std::ceil(before * FLAGS_eviction_ratio));
    if (after != before - target) {
        LOG(ERROR) << "Expected " << before - target << " survivors, got "
                   << after;
        return false;
    }
    // Observe the eviction result once, without renewing any read leases.
    const auto status =
        service.BatchProbeKey(GrantLeasePolicy{}, work.keys, kTenant);
    if (status.size() != before) {
        LOG(ERROR) << "Wrong probe result count: " << status.size();
        return false;
    }
    std::vector<uint8_t> live;
    live.reserve(before);
    uint64_t evicted_bytes = 0;
    for (const auto& hit : status) {
        if (!hit) {
            LOG(ERROR) << "Probe failed at index " << live.size();
            return false;
        }
        if (!hit.value()) evicted_bytes += work.sizes[live.size()];
        live.push_back(hit.value());
    }
    if (static_cast<size_t>(std::count(live.begin(), live.end(), 1)) != after) {
        LOG(ERROR) << "Probe and Master object counts differ";
        return false;
    }

    std::cout << "CONFIG layout=" << FLAGS_layout << " policy=" << FLAGS_policy
              << " families=" << FLAGS_families
              << " shared_root=" << FLAGS_shared_root
              << " dense_newer=" << FLAGS_dense_newer
              << " eviction_ratio=" << FLAGS_eviction_ratio
              << " written=" << before << " evicted=" << before - after
              << " evicted_payload_bytes=" << evicted_bytes
              << " eviction_us=" << elapsed.count() << '\n';
    const std::span<const Path> paths(work.paths);
    const size_t half = paths.size() / 2;
    Report("all", work, paths, kPages, live);
    Report("recent", work, paths.last(half), kPages, live);
    Report("shifted", work, paths.first(half), kPages, live);
    Report("ancestor", work, paths.last(half), 2 * kStride, live);
    return true;
}
}  // namespace
}  // namespace mooncake::benchmarks::prefix

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    if ((FLAGS_layout != "dense" && FLAGS_layout != "indexed" &&
         FLAGS_layout != "hybrid") ||
        (FLAGS_policy != "lease" && FLAGS_policy != "position" &&
         FLAGS_policy != "defer" && FLAGS_policy != "both") ||
        FLAGS_families < 2 || FLAGS_families > 128 || FLAGS_families % 2 ||
        !(FLAGS_eviction_ratio >= 0.0 && FLAGS_eviction_ratio <= 1.0)) {
        LOG(ERROR) << "Invalid layout, policy, family count, or eviction ratio";
        return 1;
    }
    const bool ok = mooncake::benchmarks::prefix::Run();
    google::ShutdownGoogleLogging();
    return ok ? 0 : 1;
}
