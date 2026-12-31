// Multi-process Mooncake Store cluster benchmark.
//
// One mooncake_master + N "server" processes (each mounts a global segment) +
// M "bench" processes (each mounts a destination segment, Puts a key pinned to
// a chosen server, then Gets it back over RDMA). Every Get is verified against
// the source payload. Run with MC_STORE_READ_VIA_WRITE=1 to compare the
// owner-push WRITE path against the native READ path.
//
// With --duration_sec=N the bench keeps cycling through --size_list for N
// seconds and reports aggregate throughput plus error counters, so it can be
// used as a soak/stability test. Without it, the bench does --rounds timed
// Gets per size and reports the best latency, like the original harness.
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include "client_service.h"
#include "replica.h"

DEFINE_string(master, "127.0.0.1:50051", "master address");
DEFINE_string(role, "server", "server | bench");
DEFINE_string(name, "", "unique client name, e.g. server0:17901");
DEFINE_string(device, "", "RDMA device");
DEFINE_uint64(segment_gb, 8, "mounted segment size, GiB");
DEFINE_string(target, "", "server name that owns the key");
DEFINE_int32(rounds, 3, "timed Get repetitions per size");
DEFINE_int32(duration_sec, 0,
             "if > 0, cycle Get over the size list for this many seconds");
DEFINE_int32(progress_sec, 30, "progress report interval in duration mode");
DEFINE_string(size_list, "1048576,16777216,67108864,268435456,1073741824",
              "comma separated buffer sizes");
DEFINE_bool(verify, true, "memcmp the full destination after each Get");

namespace {
using namespace mooncake;

constexpr uint8_t kPoison = 0xA5;

void* MapSegment(size_t size) {
    void* p = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    CHECK(p != MAP_FAILED) << "mmap " << size << " failed";
    return p;
}

uint64_t Mix(uint64_t x) {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

// Position dependent pseudo-random payload: any duplicated, shifted or
// truncated write shows up as a mismatch even if the shift is large.
void Fill(void* base, size_t size, uint64_t seed) {
    auto* p = static_cast<uint8_t*>(base);
    size_t i = 0;
    for (; i + sizeof(uint64_t) <= size; i += sizeof(uint64_t)) {
        const uint64_t word = Mix(seed + i);
        std::memcpy(p + i, &word, sizeof(word));
    }
    for (; i < size; ++i) p[i] = static_cast<uint8_t>(Mix(seed + i));
}

std::vector<size_t> ParseSizes() {
    std::vector<size_t> out;
    size_t begin = 0;
    for (;;) {
        const size_t end = FLAGS_size_list.find(',', begin);
        const std::string item = FLAGS_size_list.substr(
            begin, end == std::string::npos ? std::string::npos : end - begin);
        if (!item.empty())
            out.push_back(std::strtoull(item.c_str(), nullptr, 0));
        if (end == std::string::npos) break;
        begin = end + 1;
    }
    CHECK(!out.empty());
    return out;
}

std::string Label(ErrorCode code) { return toString(code); }

struct SizeStats {
    uint64_t ok = 0;
    uint64_t err = 0;
    double total_us = 0;
    double best_us = 0;
    double worst_us = 0;
    double total_bytes = 0;
    uint64_t best_bytes = 0;
};

void PrintSizeStats(size_t size, const SizeStats& s) {
    const double avg_us = s.ok ? s.total_us / s.ok : 0;
    const double avg_gbs = (s.ok && avg_us > 0) ? size / (avg_us * 1e3) : 0;
    const double best_gbs =
        (s.best_us > 0) ? static_cast<double>(s.best_bytes) / (s.best_us * 1e3)
                        : 0;
    printf(
        "STAT size=%zu ok=%llu err=%llu avg_us=%.1f best_us=%.1f "
        "worst_us=%.1f avg_gbs=%.3f best_gbs=%.3f\n",
        size, static_cast<unsigned long long>(s.ok),
        static_cast<unsigned long long>(s.err), avg_us, s.best_us, s.worst_us,
        avg_gbs, best_gbs);
    fflush(stdout);
}
}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    CHECK(!FLAGS_name.empty()) << "--name is required";

    auto client = Client::Create(FLAGS_name, P2PHANDSHAKE, "rdma", FLAGS_device,
                                 FLAGS_master);
    CHECK(client.has_value()) << "Client::Create failed";
    auto store = *client;

    CHECK(FLAGS_segment_gb > 0 && FLAGS_segment_gb <= (SIZE_MAX >> 30));
    CHECK(FLAGS_rounds > 0);
    const size_t segment = FLAGS_segment_gb * (1ULL << 30);
    void* buf = MapSegment(segment);
    auto mounted = store->MountSegment(buf, segment, "rdma");
    CHECK(mounted.has_value())
        << "MountSegment failed: " << Label(mounted.error());
    printf("CLIENT_READY role=%s name=%s device=%s\n", FLAGS_role.c_str(),
           FLAGS_name.c_str(), FLAGS_device.c_str());
    fflush(stdout);

    if (FLAGS_role == "server") {
        for (;;) std::this_thread::sleep_for(std::chrono::seconds(10));
    }

    CHECK(!FLAGS_target.empty()) << "--target is required for bench";
    std::vector<size_t> sizes = ParseSizes();
    const size_t max_size = *std::max_element(sizes.begin(), sizes.end());
    CHECK_LE(max_size, segment);
    CHECK_GT(*std::min_element(sizes.begin(), sizes.end()), 0);
    std::vector<std::vector<uint8_t>> expected;
    void* src = MapSegment(max_size);
    auto registered = store->RegisterLocalMemory(src, max_size, "rdma");
    CHECK(registered.has_value())
        << "RegisterLocalMemory failed: " << Label(registered.error());

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {FLAGS_target};

    std::vector<std::string> keys;
    keys.reserve(sizes.size());
    for (size_t size : sizes) {
        const std::string key =
            "cluster_" + FLAGS_name + "_" + std::to_string(size);
        keys.push_back(key);
        Fill(src, size, Mix(size) ^ std::hash<std::string>{}(key));
        if (FLAGS_verify) {
            auto* bytes = static_cast<uint8_t*>(src);
            expected.emplace_back(bytes, bytes + size);
        }
        std::vector<Slice> put_slices{{src, size}};
        auto put = store->Put(key, put_slices, config);
        if (!put.has_value()) {
            printf("RESULT %zu PUT_FAILED %s\n", size,
                   Label(put.error()).c_str());
            return 1;
        }
        fflush(stdout);
    }

    if (FLAGS_duration_sec <= 0) {
        for (size_t i = 0; i < sizes.size(); ++i) {
            const size_t size = sizes[i];
            double best = 0;
            bool failed = false;
            for (int r = 0; r < FLAGS_rounds && !failed; ++r) {
                std::memset(buf, kPoison, size);
                auto begin = std::chrono::steady_clock::now();
                std::vector<Slice> get_slices{{buf, size}};
                auto got = store->Get(keys[i], get_slices);
                auto end = std::chrono::steady_clock::now();
                if (!got.has_value()) {
                    printf("RESULT %zu GET_FAILED %s\n", size,
                           Label(got.error()).c_str());
                    failed = true;
                    break;
                }
                const double us =
                    std::chrono::duration<double, std::micro>(end - begin)
                        .count();
                if (FLAGS_verify &&
                    std::memcmp(expected[i].data(), buf, size) != 0) {
                    printf("RESULT %zu DATA_MISMATCH\n", size);
                    failed = true;
                    break;
                }
                if (best == 0 || us < best) best = us;
            }
            if (failed) return 1;
            if (best > 0)
                printf("RESULT %zu %.3f %.1f OK\n", size, size / (best * 1e3),
                       best);
            fflush(stdout);
        }
        printf("BENCH_DONE %s\n", FLAGS_name.c_str());
        return 0;
    }

    // Duration (soak) mode: cycle Get over the size list until the deadline.
    std::vector<SizeStats> stats(sizes.size());
    const auto start = std::chrono::steady_clock::now();
    const auto deadline = start + std::chrono::seconds(FLAGS_duration_sec);
    auto next_report = start + std::chrono::seconds(FLAGS_progress_sec);
    uint64_t total_ok = 0, total_err = 0;
    size_t cursor = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        const size_t i = cursor++ % sizes.size();
        const size_t size = sizes[i];
        SizeStats& s = stats[i];
        std::memset(buf, kPoison, size);
        auto begin = std::chrono::steady_clock::now();
        std::vector<Slice> get_slices{{buf, size}};
        auto got = store->Get(keys[i], get_slices);
        auto end = std::chrono::steady_clock::now();
        const double us =
            std::chrono::duration<double, std::micro>(end - begin).count();
        if (!got.has_value()) {
            ++s.err;
            ++total_err;
            if (s.err <= 5)
                printf("RESULT %zu GET_FAILED %s\n", size,
                       Label(got.error()).c_str());
        } else if (FLAGS_verify &&
                   std::memcmp(expected[i].data(), buf, size) != 0) {
            ++s.err;
            ++total_err;
            if (s.err <= 5) printf("RESULT %zu DATA_MISMATCH\n", size);
        } else {
            ++s.ok;
            ++total_ok;
            s.total_us += us;
            s.total_bytes += size;
            if (s.best_us == 0 || us < s.best_us) {
                s.best_us = us;
                s.best_bytes = size;
            }
            if (us > s.worst_us) s.worst_us = us;
        }
        const auto now = std::chrono::steady_clock::now();
        if (now >= next_report) {
            const double elapsed =
                std::chrono::duration<double>(now - start).count();
            double bytes = 0;
            for (const auto& st : stats) bytes += st.total_bytes;
            printf("PROGRESS name=%s t=%.0f ok=%llu err=%llu gbs=%.3f\n",
                   FLAGS_name.c_str(), elapsed,
                   static_cast<unsigned long long>(total_ok),
                   static_cast<unsigned long long>(total_err),
                   bytes / (elapsed * 1e9));
            fflush(stdout);
            next_report = now + std::chrono::seconds(FLAGS_progress_sec);
        }
    }
    const double elapsed =
        std::chrono::duration<double>(std::chrono::steady_clock::now() - start)
            .count();
    double bytes = 0;
    for (const auto& st : stats) bytes += st.total_bytes;
    for (size_t i = 0; i < sizes.size(); ++i)
        PrintSizeStats(sizes[i], stats[i]);
    printf(
        "SUMMARY name=%s seconds=%.1f ok=%llu err=%llu bytes=%.0f "
        "wall_gbs=%.3f\n",
        FLAGS_name.c_str(), elapsed, static_cast<unsigned long long>(total_ok),
        static_cast<unsigned long long>(total_err), bytes,
        bytes / (elapsed * 1e9));
    fflush(stdout);
    printf("BENCH_DONE %s\n", FLAGS_name.c_str());
    return total_err || !total_ok ? 1 : 0;
}
