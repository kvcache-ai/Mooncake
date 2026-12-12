// Reads DFS replicas into CUDA device buffers through RealClient and reports
// throughput, batch latency and CPU time. The fs adapter comes from
// MOONCAKE_DFS_FS_ADAPTER, so the same binary measures `posix` (read into a
// host staging buffer, then copy to the GPU) against `cufile`.
//
// One process populates the DFS root through an in-process master, optionally
// drops the page cache, then runs the read passes:
//
//   MOONCAKE_DFS_FS_ADAPTER=cufile ./dfs_device_read_bench \
//       --root=/mnt/dfs/bench --object_kb=4096 --objects=4096 --batch=16 \
//       --threads=4 --passes=3 --drop_caches
//
// --drop_caches writes /proc/sys/vm/drop_caches before each pass, so it needs
// root; without it a dataset larger than RAM keeps the passes cold.

#include <cuda_runtime_api.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <memory>
#include <numeric>
#include <string>
#include <thread>
#include <vector>

#include "real_client.h"
#include "test_server_helpers.h"

DEFINE_string(root, "",
              "DFS root directory (must support O_DIRECT for cufile)");
DEFINE_uint64(object_kb, 4096, "Object size in KiB");
DEFINE_uint64(objects, 1024, "Number of objects");
DEFINE_uint64(batch, 16, "Keys per batch_get_into call");
DEFINE_uint64(threads, 4, "Reader threads (one device buffer each)");
DEFINE_uint64(passes, 3, "Read passes; each pass reads every object once");
DEFINE_int32(gpu, 0, "CUDA device for the destination buffers");
DEFINE_bool(drop_caches, false, "Drop the page cache before each pass");
DEFINE_uint64(shard_count, 64, "MOONCAKE_DFS_SHARD_COUNT");
DEFINE_uint64(shard_capacity_gb, 64, "MOONCAKE_DFS_SHARD_CAPACITY in GiB");
DEFINE_uint64(segment_mb, 4096, "Client global segment (put staging) in MiB");
DEFINE_uint64(local_buffer_mb, 4096, "Client local buffer (read staging) MiB");
DEFINE_uint64(verify, 8, "Objects per pass whose bytes are checked");
DEFINE_bool(keep_root, false, "Keep the DFS files after the run");
DEFINE_uint64(lease_ms, 30000,
              "KV lease; a read that outlasts it fails with LEASE_EXPIRED");

namespace {

using Clock = std::chrono::steady_clock;

void SetEnv(const char* name, const std::string& value) {
    setenv(name, value.c_str(), 1);
}

// Object bytes: a 251-periodic ramp shifted per object, with the object and
// 4 KiB block index stamped at the start of every block so a misplaced block
// or object is caught.
void FillObject(uint64_t object, std::string& out) {
    static std::string ramp;
    if (ramp.size() < out.size() + 251) {
        ramp.resize(out.size() + 251);
        for (size_t k = 0; k < ramp.size(); ++k) {
            ramp[k] = static_cast<char>((k * 17) % 251);
        }
    }
    std::memcpy(out.data(), ramp.data() + (object * 131) % 251, out.size());
    for (size_t off = 0; off + sizeof(uint64_t) <= out.size(); off += 4096) {
        const uint64_t stamp = (object << 32) | (off >> 12);
        std::memcpy(out.data() + off, &stamp, sizeof(stamp));
    }
}

double CpuSeconds() {
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    auto sec = [](const timeval& tv) {
        return static_cast<double>(tv.tv_sec) + tv.tv_usec / 1e6;
    };
    return sec(usage.ru_utime) + sec(usage.ru_stime);
}

bool DropCaches() {
    sync();
    std::ofstream out("/proc/sys/vm/drop_caches");
    out << "3\n";
    out.flush();
    return static_cast<bool>(out);
}

double Percentile(std::vector<double> values, double p) {
    if (values.empty()) return 0;
    std::sort(values.begin(), values.end());
    const size_t idx =
        std::min(values.size() - 1, static_cast<size_t>(p * values.size()));
    return values[idx];
}

}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    FLAGS_logtostderr = 1;

    if (FLAGS_root.empty()) {
        LOG(ERROR) << "--root is required";
        return 1;
    }
    const char* adapter = std::getenv("MOONCAKE_DFS_FS_ADAPTER");
    const std::string adapter_name = adapter ? adapter : "posix";
    const size_t object_size = FLAGS_object_kb << 10;
    const uint64_t objects = FLAGS_objects;

    std::filesystem::create_directories(FLAGS_root);
    const std::string root =
        FLAGS_root + "/run_" + std::to_string(static_cast<long>(getpid()));
    std::filesystem::create_directories(root);

    SetEnv("MOONCAKE_ENABLE_DFS", "1");
    SetEnv("MOONCAKE_OFFLOAD_STORAGE_BACKEND_DESCRIPTOR",
           "distributed_storage_backend");
    SetEnv("MOONCAKE_DFS_ROOT_DIR", root);
    SetEnv("MOONCAKE_DFS_SHARD_COUNT", std::to_string(FLAGS_shard_count));
    SetEnv("MOONCAKE_DFS_SHARD_CAPACITY",
           std::to_string(FLAGS_shard_capacity_gb << 30));
    SetEnv("MOONCAKE_DFS_ALIGNMENT", "4096");
    SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    SetEnv("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");
    SetEnv("MOONCAKE_OFFLOAD_LOCAL_BUFFER_SIZE_BYTES",
           std::to_string(FLAGS_local_buffer_mb << 20));

    if (cudaSetDevice(FLAGS_gpu) != cudaSuccess) {
        LOG(ERROR) << "cudaSetDevice(" << FLAGS_gpu << ") failed";
        return 1;
    }

    mooncake::testing::InProcMaster master;
    if (!master.Start(mooncake::InProcMasterConfigBuilder()
                          .set_default_kv_lease_ttl(FLAGS_lease_ms)
                          .build())) {
        LOG(ERROR) << "in-proc master failed to start";
        return 1;
    }
    auto client = mooncake::RealClient::create();
    if (client->setup_real("localhost:17911", "P2PHANDSHAKE",
                           FLAGS_segment_mb << 20, FLAGS_local_buffer_mb << 20,
                           "tcp", "", master.master_address(), nullptr, "",
                           true, root) != 0) {
        LOG(ERROR) << "client setup failed";
        return 1;
    }

    // Populate: put through the memory tier with one DFS replica, then drop
    // the memory replicas so every read below is served from the DFS.
    std::vector<std::string> keys(objects);
    for (uint64_t i = 0; i < objects; ++i) keys[i] = "obj" + std::to_string(i);
    {
        mooncake::ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        std::string value(object_size, '\0');
        const uint64_t chunk =
            std::max<uint64_t>(1, (FLAGS_segment_mb << 20) / 2 / object_size);
        const auto start = Clock::now();
        for (uint64_t base = 0; base < objects; base += chunk) {
            const uint64_t end = std::min(objects, base + chunk);
            for (uint64_t i = base; i < end; ++i) {
                FillObject(i, value);
                if (client->put(keys[i], value, config) != 0) {
                    LOG(ERROR) << "put failed for " << keys[i];
                    return 1;
                }
            }
            std::vector<std::string> cleared(keys.begin() + base,
                                             keys.begin() + end);
            client->batch_replica_clear(cleared, "localhost:17911");
        }
        const double sec =
            std::chrono::duration<double>(Clock::now() - start).count();
        const auto replicas = client->get_replica_desc(keys.front());
        if (replicas.size() != 1 || !replicas.front().is_dfs_replica()) {
            LOG(ERROR) << "expected exactly one DFS replica after populate";
            return 1;
        }
        std::printf(
            "populate objects=%lu size_kb=%lu total_gib=%.2f sec=%.1f\n",
            objects, FLAGS_object_kb,
            objects * static_cast<double>(object_size) / (1ull << 30), sec);
    }

    const uint64_t threads = FLAGS_threads;
    const uint64_t batch = FLAGS_batch;
    std::vector<char*> device(threads, nullptr);
    for (auto& ptr : device) {
        if (cudaMalloc(reinterpret_cast<void**>(&ptr), batch * object_size) !=
            cudaSuccess) {
            LOG(ERROR) << "cudaMalloc failed";
            return 1;
        }
    }

    std::printf(
        "adapter=%s object_kb=%lu objects=%lu batch=%lu threads=%lu "
        "drop_caches=%d\n",
        adapter_name.c_str(), FLAGS_object_kb, objects, batch, threads,
        FLAGS_drop_caches ? 1 : 0);
    int rc = 0;
    for (uint64_t pass = 0; pass < FLAGS_passes && rc == 0; ++pass) {
        if (FLAGS_drop_caches && !DropCaches()) {
            LOG(ERROR) << "drop_caches failed (needs root)";
            rc = 1;
            break;
        }
        // Each thread reads a contiguous key range so reads spread over the
        // shards the same way in every pass.
        std::atomic<bool> failed{false};
        std::vector<std::vector<double>> latencies(threads);
        const double cpu0 = CpuSeconds();
        const auto t0 = Clock::now();
        std::vector<std::thread> workers;
        for (uint64_t t = 0; t < threads; ++t) {
            workers.emplace_back([&, t] {
                cudaSetDevice(FLAGS_gpu);
                const uint64_t lo = objects * t / threads;
                const uint64_t hi = objects * (t + 1) / threads;
                std::vector<std::string> batch_keys;
                std::vector<void*> buffers;
                std::vector<size_t> sizes;
                for (uint64_t i = lo; i < hi && !failed; i += batch) {
                    const uint64_t n = std::min(batch, hi - i);
                    batch_keys.assign(keys.begin() + i, keys.begin() + i + n);
                    buffers.clear();
                    for (uint64_t j = 0; j < n; ++j) {
                        buffers.push_back(device[t] + j * object_size);
                    }
                    sizes.assign(n, object_size);
                    const auto b0 = Clock::now();
                    const auto res =
                        client->batch_get_into(batch_keys, buffers, sizes);
                    latencies[t].push_back(
                        std::chrono::duration<double, std::milli>(Clock::now() -
                                                                  b0)
                            .count());
                    for (uint64_t j = 0; j < n; ++j) {
                        if (res[j] != static_cast<int64_t>(object_size)) {
                            LOG(ERROR) << "read " << batch_keys[j]
                                       << " returned " << res[j];
                            failed = true;
                        }
                    }
                }
            });
        }
        for (auto& w : workers) w.join();
        const double wall =
            std::chrono::duration<double>(Clock::now() - t0).count();
        const double cpu = CpuSeconds() - cpu0;
        if (failed) {
            rc = 1;
            break;
        }

        // The last batch of thread 0 is still in its buffer.
        const uint64_t lo0 = 0, hi0 = objects / threads;
        const uint64_t last_first = lo0 + ((hi0 - lo0 - 1) / batch) * batch;
        const uint64_t check =
            std::min<uint64_t>(FLAGS_verify, hi0 - last_first);
        std::string got(object_size, '\0');
        std::string want(object_size, '\0');
        for (uint64_t j = 0; j < check && rc == 0; ++j) {
            cudaMemcpy(got.data(), device[0] + j * object_size, object_size,
                       cudaMemcpyDeviceToHost);
            FillObject(last_first + j, want);
            if (got != want) {
                LOG(ERROR) << "data mismatch in obj" << last_first + j;
                rc = 1;
            }
        }

        std::vector<double> all;
        for (auto& l : latencies) all.insert(all.end(), l.begin(), l.end());
        const double gb = objects * static_cast<double>(object_size) / 1e9;
        std::printf(
            "RESULT adapter=%s object_kb=%lu batch=%lu threads=%lu pass=%lu "
            "GBps=%.2f wall_s=%.2f cpu_cores=%.2f lat_p50_ms=%.2f "
            "lat_p99_ms=%.2f verified=%lu\n",
            adapter_name.c_str(), FLAGS_object_kb, batch, threads, pass,
            gb / wall, wall, cpu / wall, Percentile(all, 0.5),
            Percentile(all, 0.99), rc ? 0 : check);
        std::fflush(stdout);
    }

    for (auto* ptr : device) cudaFree(ptr);
    client->tearDownAll();
    client.reset();
    master.Stop();
    if (!FLAGS_keep_root) std::filesystem::remove_all(root);
    return rc;
}
