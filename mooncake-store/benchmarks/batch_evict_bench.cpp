#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

#include "gflags/gflags.h"
#include "glog/logging.h"
#include "types.h"

DEFINE_uint64(
    num_objects, 0,
    "Run a single custom scale with this object count (0 = default scales)");
DEFINE_double(evict_ratio_target, 0.50, "BatchEvict target eviction ratio");
DEFINE_double(evict_ratio_lowerbound, 0.25,
              "BatchEvict lower-bound eviction ratio");

namespace mooncake::benchmarks {

using mooncake::test::MasterServiceTestPeer;

class BatchEvictBench {
   public:
    static bool RunRealBatchEvictScales() {
        std::vector<size_t> scales = {10000, 100000};
        const char* large_mode = std::getenv("MOONCAKE_EVICT_BENCH_LARGE");
        if (large_mode != nullptr && std::string(large_mode) == "1") {
            scales.push_back(1000000);
        }
        if (FLAGS_num_objects > 0) {
            scales = {static_cast<size_t>(FLAGS_num_objects)};
        }

        std::cout << "num_objects,total_us,objects_before,objects_after,"
                     "evicted_count,freed_bytes"
                  << std::endl;
        for (size_t scale : scales) {
            if (!RunOneScale(scale)) {
                return false;
            }
        }
        return true;
    }

   private:
    static constexpr const char* kSegmentName = "batch_evict_bench_segment";
    static constexpr size_t kSegmentBase = 0x300000000;
    static constexpr uint64_t kObjectSize = 1024;

    struct MetadataStats {
        size_t object_count{0};
        size_t completed_memory_replicas{0};
        size_t busy_memory_replicas{0};
        size_t non_memory_replicas{0};
        size_t incomplete_replicas{0};
        size_t unexpired_leases{0};
    };

    static MasterServiceConfig MakeConfig() {
        return MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::OFFSET)
            .set_eviction_ratio(0.0)
            .set_eviction_high_watermark_ratio(1.0)
            .set_client_live_ttl_sec(3600)
            .build();
    }

    static size_t SegmentSizeFor(size_t num_objects) {
        constexpr size_t kMinSegmentSize = 16 * 1024 * 1024;
        const size_t needed = num_objects * kObjectSize;
        const size_t headroom = needed / 8 + 1024 * kObjectSize;
        return std::max(kMinSegmentSize, needed + headroom);
    }

    static Segment MakeSegment(size_t num_objects) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = kSegmentName;
        segment.base = kSegmentBase;
        segment.size = SegmentSizeFor(num_objects);
        segment.te_endpoint = segment.name;
        return segment;
    }

    static std::string MakeKey(size_t index) {
        return "batch_evict_bench_key_" + std::to_string(index);
    }

    static MetadataStats ExpireLeasesAndCollectStats(MasterService& service) {
        MetadataStats stats;
        auto now = std::chrono::system_clock::now();
        const auto base_expiration = now - std::chrono::hours(1);
        size_t ordinal = 0;

        // Each object is changed under its key's write lock, so whatever the
        // service files by lease sees the new deadline once it is let go.
        std::vector<std::string> keys;
        const metadata::Namespace* ns =
            MasterServiceTestPeer::Namespaces(service).Lookup(
                TenantId::Default());
        if (ns != nullptr) {
            for (auto object : ns->objects.ReadCursor()) {
                keys.push_back(object.key());
            }
        }
        for (const auto& key : keys) {
            auto hold = MasterServiceTestPeer::WriteObject(
                service, MasterServiceTestPeer::ObjectIdentity{
                             TenantId::Default(), key});
            if (!hold) {
                continue;
            }
            auto& metadata = hold->metadata();
            metadata.SetLeaseDeadline(base_expiration +
                                      std::chrono::nanoseconds(ordinal++));

            ++stats.object_count;
            if (!metadata.IsLeaseExpired(now)) {
                ++stats.unexpired_leases;
            }
            for (const auto& replica : metadata.GetAllReplicas()) {
                if (replica.is_memory_replica()) {
                    if (replica.is_completed()) {
                        ++stats.completed_memory_replicas;
                    } else {
                        ++stats.incomplete_replicas;
                    }
                    if (replica.get_refcnt() != 0) {
                        ++stats.busy_memory_replicas;
                    }
                } else {
                    ++stats.non_memory_replicas;
                }
            }
        }

        return stats;
    }

    static bool MountBenchSegment(MasterService& service, const UUID& client_id,
                                  size_t num_objects) {
        auto segment = MakeSegment(num_objects);
        auto mount_result = service.MountSegment(segment, client_id);
        if (!mount_result.has_value()) {
            LOG(ERROR) << "MountSegment failed: "
                       << toString(mount_result.error());
            return false;
        }
        return true;
    }

    static bool CreateCompletedMemoryObjects(MasterService& service,
                                             const UUID& client_id,
                                             size_t num_objects) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segment = kSegmentName;

        for (size_t i = 0; i < num_objects; ++i) {
            const std::string key = MakeKey(i);
            auto put_start = service.PutStart(
                client_id, key, TenantId::Default(), kObjectSize, config);
            if (!put_start.has_value()) {
                LOG(ERROR) << "PutStart failed for i=" << i
                           << ", error=" << toString(put_start.error());
                return false;
            }
            if (put_start->size() != 1u) {
                LOG(ERROR) << "PutStart returned " << put_start->size()
                           << " replicas for i=" << i;
                return false;
            }

            auto put_end = service.PutEnd(client_id, key, TenantId::Default(),
                                          ReplicaType::MEMORY);
            if (!put_end.has_value()) {
                LOG(ERROR) << "PutEnd failed for i=" << i
                           << ", error=" << toString(put_end.error());
                return false;
            }
        }
        return true;
    }

    static bool UsedBytes(MasterService& service, uint64_t& used_bytes) {
        auto segment_usage = service.QuerySegments(kSegmentName);
        if (!segment_usage.has_value()) {
            LOG(ERROR) << "QuerySegments failed: "
                       << toString(segment_usage.error());
            return false;
        }
        used_bytes = segment_usage->first;
        return true;
    }

    static bool ValidatePopulatedObjects(const MasterService& service,
                                         size_t num_objects,
                                         const MetadataStats& stats) {
        if (service.GetKeyCount() != num_objects) {
            LOG(ERROR) << "GetKeyCount mismatch: expected=" << num_objects
                       << ", actual=" << service.GetKeyCount();
            return false;
        }
        if (stats.object_count != num_objects ||
            stats.completed_memory_replicas != num_objects ||
            stats.busy_memory_replicas != 0 || stats.non_memory_replicas != 0 ||
            stats.incomplete_replicas != 0 || stats.unexpired_leases != 0) {
            LOG(ERROR) << "metadata validation failed: objects="
                       << stats.object_count << ", completed_memory_replicas="
                       << stats.completed_memory_replicas
                       << ", busy_memory_replicas="
                       << stats.busy_memory_replicas
                       << ", non_memory_replicas=" << stats.non_memory_replicas
                       << ", incomplete_replicas=" << stats.incomplete_replicas
                       << ", unexpired_leases=" << stats.unexpired_leases;
            return false;
        }
        return true;
    }

    static bool ValidateEvictionResult(size_t objects_before,
                                       size_t evicted_count,
                                       uint64_t freed_bytes) {
        const size_t lowerbound = static_cast<size_t>(
            std::ceil(objects_before * FLAGS_evict_ratio_lowerbound));
        if (evicted_count < lowerbound) {
            LOG(ERROR) << "evicted_count below lowerbound: evicted="
                       << evicted_count << ", lowerbound=" << lowerbound;
            return false;
        }
        if (evicted_count * kObjectSize != freed_bytes) {
            LOG(ERROR) << "freed_bytes mismatch: evicted_count="
                       << evicted_count << ", object_size=" << kObjectSize
                       << ", freed_bytes=" << freed_bytes;
            return false;
        }
        return true;
    }

    static bool RunOneScale(size_t num_objects) {
        MasterService service(MakeConfig());
        const UUID client_id = generate_uuid();

        if (!MountBenchSegment(service, client_id, num_objects) ||
            !CreateCompletedMemoryObjects(service, client_id, num_objects)) {
            return false;
        }

        const MetadataStats stats = ExpireLeasesAndCollectStats(service);
        if (!ValidatePopulatedObjects(service, num_objects, stats)) {
            return false;
        }

        const size_t objects_before = service.GetKeyCount();
        uint64_t used_before = 0;
        if (!UsedBytes(service, used_before)) {
            return false;
        }

        const auto evict_start = std::chrono::steady_clock::now();
        MasterServiceTestPeer(service).RunBatchEvictForTesting(
            FLAGS_evict_ratio_target, FLAGS_evict_ratio_lowerbound);
        const auto total_us =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - evict_start)
                .count();

        const size_t objects_after = service.GetKeyCount();
        uint64_t used_after = 0;
        if (!UsedBytes(service, used_after)) {
            return false;
        }
        const size_t evicted_count = objects_before - objects_after;
        const uint64_t freed_bytes =
            used_before >= used_after ? used_before - used_after : 0;

        if (!ValidateEvictionResult(objects_before, evicted_count,
                                    freed_bytes)) {
            return false;
        }

        std::cout << num_objects << "," << total_us << "," << objects_before
                  << "," << objects_after << "," << evicted_count << ","
                  << freed_bytes << std::endl;
        return true;
    }
};

}  // namespace mooncake::benchmarks

int main(int argc, char** argv) {
    google::InitGoogleLogging("BatchEvictBench");
    FLAGS_logtostderr = true;
    gflags::ParseCommandLineFlags(&argc, &argv, true);

    if (!(FLAGS_evict_ratio_lowerbound > 0.0 &&
          FLAGS_evict_ratio_lowerbound <= FLAGS_evict_ratio_target &&
          FLAGS_evict_ratio_target <= 1.0)) {
        LOG(ERROR) << "Invalid eviction ratios: require 0 < lowerbound <= "
                      "target <= 1, got target="
                   << FLAGS_evict_ratio_target
                   << ", lowerbound=" << FLAGS_evict_ratio_lowerbound;
        google::ShutdownGoogleLogging();
        return 1;
    }

    LOG(INFO) << "BatchEvict benchmark config: num_objects="
              << FLAGS_num_objects
              << ", target_ratio=" << FLAGS_evict_ratio_target
              << ", lowerbound_ratio=" << FLAGS_evict_ratio_lowerbound;

    using mooncake::benchmarks::BatchEvictBench;
    const bool ok = BatchEvictBench::RunRealBatchEvictScales();

    google::ShutdownGoogleLogging();
    return ok ? 0 : 1;
}
