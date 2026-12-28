// Multi-key get_into_ranges benchmark (owner-push batch RPC).
//
// Puts N keys through an owner client, then reads all of them back with one
// get_into_ranges call on a RealClient reader. Each key lands in its own
// contiguous range of the destination buffer and is fully verified.
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <sys/mman.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "client_service.h"
#include "master_config.h"
#include "real_client.h"
#include "replica.h"
#include "embedded_master.h"

DEFINE_string(device, "", "RDMA device used by both clients");
DEFINE_uint64(segment_gb, 2, "mounted segment size per client, GiB");
DEFINE_int32(keys, 32, "number of keys read by one get_into_ranges call");
DEFINE_int64(size, 65536, "bytes per key");
DEFINE_int32(repeat, 3, "verified iterations");
DEFINE_bool(verify, true, "compare the whole destination with the source");

namespace {
using namespace mooncake;

constexpr uint8_t kPoison = 0xA5;

void* MapMemory(size_t size) {
    void* p = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    CHECK(p != MAP_FAILED) << "mmap of " << size << " bytes failed";
    return p;
}

uint64_t Mix(uint64_t x) {
    x += 0x9e3779b97f4a7c15ULL;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

void Fill(void* base, size_t size, uint64_t seed) {
    auto* p = static_cast<uint8_t*>(base);
    size_t i = 0;
    for (; i + sizeof(uint64_t) <= size; i += sizeof(uint64_t)) {
        const uint64_t word = Mix(seed + i);
        std::memcpy(p + i, &word, sizeof(word));
    }
    for (; i < size; ++i) p[i] = static_cast<uint8_t>(Mix(seed + i));
}

size_t FirstMismatch(const void* expected, const void* actual, size_t size) {
    const auto* a = static_cast<const uint8_t*>(expected);
    const auto* b = static_cast<const uint8_t*>(actual);
    if (std::memcmp(a, b, size) == 0) return SIZE_MAX;
    size_t lo = 0, hi = size;
    while (hi - lo > 1) {
        const size_t mid = lo + (hi - lo) / 2;
        if (std::memcmp(a + lo, b + lo, mid - lo) == 0)
            lo = mid;
        else
            hi = mid;
    }
    return lo;
}
}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;

    CHECK(FLAGS_segment_gb > 0 && FLAGS_segment_gb <= (SIZE_MAX >> 30));
    CHECK(FLAGS_repeat > 0);
    const size_t segment = FLAGS_segment_gb * (1ULL << 30);
    CHECK_GT(FLAGS_size, 0);
    const size_t size = static_cast<size_t>(FLAGS_size);
    const int keys = FLAGS_keys;
    CHECK(keys > 0 && size > 0);
    CHECK_LE(size, (SIZE_MAX - 4096) / keys);
    const size_t payload = size * keys;
    CHECK(payload <= segment) << "payload does not fit the segment";

    mooncake::EmbeddedMaster master;
    CHECK(master.Start(InProcMasterConfigBuilder().build()))
        << "in-process master failed to start";
    const std::string master_address = master.master_address();

    auto owner = Client::Create("127.0.0.1:0", P2PHANDSHAKE, "rdma",
                                FLAGS_device, master_address);
    CHECK(owner.has_value()) << "failed to create owner client";
    void* owner_buf = MapMemory(segment);
    auto mounted = (*owner)->MountSegment(owner_buf, segment, "rdma");
    CHECK(mounted.has_value()) << "owner mount failed";

    // Put source outside the mounted segment, one padding key apart.
    void* src = MapMemory(payload + 4096);
    auto registered =
        (*owner)->RegisterLocalMemory(src, payload + 4096, "rdma");
    CHECK(registered.has_value()) << "failed to register the Put source";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {(*owner)->GetSegmentEndpoint()};
    std::vector<std::string> object_keys;
    object_keys.reserve(keys);
    for (int i = 0; i < keys; ++i) {
        void* key_src = static_cast<char*>(src) + static_cast<size_t>(i) * size;
        Fill(key_src, size, static_cast<uint64_t>(i) * 1315423911ULL + size);
        const std::string key = "ranges_bench_" + std::to_string(keys) + "_" +
                                std::to_string(size) + "_" + std::to_string(i);
        std::vector<Slice> slices{{key_src, size}};
        auto put = (*owner)->Put(key, slices, config);
        CHECK(put.has_value()) << "put failed for " << key;
        object_keys.push_back(key);
    }

    auto reader = RealClient::create();
    CHECK(reader) << "failed to create reader";
    CHECK(reader->setup_real("127.0.0.2:0", P2PHANDSHAKE, segment,
                             /*local_buffer_size=*/64ULL << 20, "rdma",
                             FLAGS_device, master_address, nullptr, "") == 0)
        << "reader setup failed";
    void* dst = MapMemory(payload);
    CHECK(reader->register_buffer(dst, payload) == 0)
        << "reader buffer registration failed";

    printf("# keys=%d size=%ld repeat=%d\n", keys, static_cast<long>(size),
           FLAGS_repeat);
    printf("%12s %14s %8s\n", "keys", "best_us", "verify");

    unsigned failures = 0;
    double best_us = 0;
    for (int r = 0; r < FLAGS_repeat; ++r) {
        std::memset(dst, kPoison, payload);
        const std::vector<void*> buffers{dst};
        const std::vector<std::vector<std::string>> all_keys{object_keys};
        std::vector<std::vector<size_t>> key_offsets;
        std::vector<std::vector<size_t>> key_src_offsets;
        std::vector<std::vector<size_t>> key_sizes;
        key_offsets.reserve(keys);
        for (int i = 0; i < keys; ++i) {
            key_offsets.push_back({static_cast<size_t>(i) * size});
            key_src_offsets.push_back({0});
            key_sizes.push_back({size});
        }
        const std::vector<std::vector<std::vector<size_t>>> all_offsets{
            key_offsets};
        const std::vector<std::vector<std::vector<size_t>>> all_src_offsets{
            key_src_offsets};
        const std::vector<std::vector<std::vector<size_t>>> all_sizes{
            key_sizes};

        auto begin = std::chrono::steady_clock::now();
        auto results = reader->get_into_ranges(buffers, all_keys, all_offsets,
                                               all_src_offsets, all_sizes);
        auto end = std::chrono::steady_clock::now();
        const double us =
            std::chrono::duration<double, std::micro>(end - begin).count();

        bool ok = results.size() == 1 &&
                  results[0].size() == static_cast<size_t>(keys);
        if (ok) {
            for (int i = 0; i < keys && ok; ++i) {
                if (results[0][i].size() != 1 ||
                    results[0][i][0] != static_cast<int64_t>(size)) {
                    printf("key %d short read %ld\n", i,
                           static_cast<long>(
                               results[0][i].empty() ? -1 : results[0][i][0]));
                    ok = false;
                }
            }
        } else {
            printf("unexpected result shape\n");
        }
        if (ok && FLAGS_verify) {
            for (int i = 0; i < keys && ok; ++i) {
                const size_t mismatch = FirstMismatch(
                    static_cast<char*>(src) + static_cast<size_t>(i) * size,
                    static_cast<char*>(dst) + static_cast<size_t>(i) * size,
                    size);
                if (mismatch != SIZE_MAX) {
                    printf("key %d data mismatch at %zu\n", i, mismatch);
                    ok = false;
                }
            }
        }
        if (!ok)
            ++failures;
        else if (best_us == 0 || us < best_us)
            best_us = us;
    }

    const double gbps = best_us > 0 ? (payload / (best_us * 1e3)) : 0;
    printf("%12d %14.1f %8s\n", keys, best_us, failures ? "FAIL" : "OK");
    printf("# gbps=%.3f failures=%u\n", gbps, failures);
    reader->unregister_buffer(dst);
    (*owner)->UnmountSegment(owner_buf, segment);
    return failures == 0 ? 0 : 1;
}
