// Store-level owner-push (GET-via-WRITE) benchmark and data-integrity check.
//
// Mounts one RDMA segment per client, writes a key through the owner client and
// reads it back through a second client, so the read lands on the owner-push
// path instead of a reader-initiated RDMA READ. Run with and without
// MC_STORE_READ_VIA_WRITE=1 to compare both directions.
//
// Data integrity is checked on every iteration: the destination is poisoned
// before the Get and the whole buffer is compared with the source afterwards,
// so a short, shifted or misrouted write is always detected.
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
#include "gather_read.h"
#include "master_config.h"
#include "replica.h"
#include "test_server_helpers.h"

DEFINE_string(device, "mlx5_bond_0", "RDMA device used by both clients");
DEFINE_uint64(segment_gb, 8, "mounted segment size per client, GiB");
DEFINE_string(master, "", "external master address; empty starts in-process");
DEFINE_int32(repeat, 3, "verified iterations per buffer size");
DEFINE_bool(verify, true, "compare the whole destination with the source");
DEFINE_int64(dest_offset, 0,
             "byte offset of the Get destination inside the reader buffer");
DEFINE_bool(split, false, "submit each Get as two contiguous slices");
DEFINE_bool(reader_local_only, false,
            "register the reader buffer without remote access to force the "
            "owner write to fail and the READ fallback to run");
DEFINE_string(size_list, "",
              "comma separated buffer sizes; default is 1 KiB to 1 GiB powers "
              "of two");

namespace {
using namespace mooncake;

constexpr size_t kKiB = 1024;
constexpr uint8_t kPoison = 0xA5;

void* MapSegment(size_t size) {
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

void Poison(void* base, size_t size) { std::memset(base, kPoison, size); }

// Returns SIZE_MAX when equal, otherwise the first differing byte offset.
size_t FirstMismatch(const void* expected, const void* actual, size_t size) {
    const auto* a = static_cast<const uint8_t*>(expected);
    const auto* b = static_cast<const uint8_t*>(actual);
    if (std::memcmp(a, b, size) == 0) return SIZE_MAX;
    size_t lo = 0;
    size_t hi = size;
    while (hi - lo > 1) {
        const size_t mid = lo + (hi - lo) / 2;
        if (std::memcmp(a + lo, b + lo, mid - lo) == 0)
            lo = mid;
        else
            hi = mid;
    }
    return lo;
}

std::shared_ptr<Client> MakeClient(const std::string& name,
                                   const std::string& master) {
    auto c = Client::Create(name, P2PHANDSHAKE, "rdma", FLAGS_device, master);
    CHECK(c.has_value()) << "failed to create client " << name;
    return *c;
}

std::string Label(ErrorCode code) { return toString(code); }

std::vector<size_t> ParseSizes() {
    std::vector<size_t> sizes;
    if (FLAGS_size_list.empty()) {
        for (size_t size = kKiB; size <= (1ULL << 30); size <<= 1)
            sizes.push_back(size);
        return sizes;
    }
    size_t begin = 0;
    for (;;) {
        const size_t end = FLAGS_size_list.find(',', begin);
        const std::string item = FLAGS_size_list.substr(
            begin, end == std::string::npos ? std::string::npos : end - begin);
        if (!item.empty()) {
            const auto value = std::strtoull(item.c_str(), nullptr, 0);
            CHECK(value > 0) << "invalid size " << item;
            sizes.push_back(static_cast<size_t>(value));
        }
        if (end == std::string::npos) break;
        begin = end + 1;
    }
    CHECK(!sizes.empty()) << "--size_list produced no sizes";
    return sizes;
}
}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;

    const size_t segment = FLAGS_segment_gb * (1ULL << 30);
    CHECK(FLAGS_dest_offset >= 0);
    CHECK(static_cast<size_t>(FLAGS_dest_offset) < segment);
    const size_t destination_room =
        segment - static_cast<size_t>(FLAGS_dest_offset);

    mooncake::testing::InProcMaster master;
    std::string master_address = FLAGS_master;
    if (master_address.empty()) {
        CHECK(master.Start(InProcMasterConfigBuilder().build()))
            << "in-process master failed to start";
        master_address = master.master_address();
    }

    auto owner = MakeClient("localhost:17901", master_address);
    auto reader = MakeClient("localhost:17902", master_address);

    void* owner_buf = MapSegment(segment);
    void* reader_buf = MapSegment(segment);
    // Keep the Put source outside the mounted segments: a replica allocated
    // next to the source inside one segment would make the local memcpy
    // overlap and corrupt the payload.
    void* src_buf = MapSegment(1ULL << 30);
    auto registered = owner->RegisterLocalMemory(src_buf, 1ULL << 30, "rdma");
    CHECK(registered.has_value())
        << "failed to register the Put source: " << Label(registered.error());
    auto mounted = owner->MountSegment(owner_buf, segment, "rdma");
    CHECK(mounted.has_value())
        << "owner mount failed: " << Label(mounted.error());
    bool reader_mounted = false;
    if (FLAGS_reader_local_only) {
        // Remote-inaccessible buffer: the owner cannot build a WRITE and the
        // non-strict client falls back to a reader-issued READ. Data integrity
        // must still hold for every size.
        auto local = reader->RegisterLocalMemory(reader_buf, segment, "rdma",
                                                 /*remote_accessible=*/false);
        CHECK(local.has_value())
            << "reader registration failed: " << Label(local.error());
    } else {
        mounted = reader->MountSegment(reader_buf, segment, "rdma");
        CHECK(mounted.has_value())
            << "reader mount failed: " << Label(mounted.error());
        reader_mounted = true;
    }
    LOG(INFO) << "mounted " << FLAGS_segment_gb << " GiB per client, device "
              << FLAGS_device;

    printf(
        "# read_via_write=%d strict=%d device=%s segment_gb=%llu "
        "dest_offset=%lld split=%d reader_local_only=%d\n",
        static_cast<int>(store::ForceReadViaWrite()),
        static_cast<int>(store::ForceReadViaWriteStrict()),
        FLAGS_device.c_str(), static_cast<unsigned long long>(FLAGS_segment_gb),
        static_cast<long long>(FLAGS_dest_offset),
        static_cast<int>(FLAGS_split),
        static_cast<int>(FLAGS_reader_local_only));
    printf("%12s %14s %14s %8s\n", "size_bytes", "GB/s", "best_us", "verify");

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"localhost:17901"};

    unsigned failures = 0;
    auto* destination = static_cast<char*>(reader_buf) + FLAGS_dest_offset;
    for (size_t size : ParseSizes()) {
        if (size > destination_room) {
            printf("%12zu %14s %14s %8s\n", size, "SKIP_OVERSIZE", "-", "-");
            ++failures;
            continue;
        }
        const std::string key = "owner_push_bench_" + std::to_string(size);
        Fill(src_buf, size, size);
        std::vector<Slice> put_slices{{src_buf, size}};
        auto put = owner->Put(key, put_slices, config);
        if (!put.has_value()) {
            printf("%12zu %14s %14s %8s\n", size, "PUT_FAILED",
                   Label(put.error()).c_str(), "-");
            ++failures;
            continue;
        }

        double best_us = 0;
        bool failed = false;
        for (int i = 0; i < FLAGS_repeat && !failed; ++i) {
            Poison(destination, size);
            std::vector<Slice> get_slices;
            if (FLAGS_split && size > 1) {
                const size_t half = size / 2;
                get_slices.emplace_back(Slice{destination, half});
                get_slices.emplace_back(Slice{destination + half, size - half});
            } else {
                get_slices.emplace_back(Slice{destination, size});
            }
            auto begin = std::chrono::steady_clock::now();
            auto got = reader->Get(key, get_slices);
            auto end = std::chrono::steady_clock::now();
            if (!got.has_value()) {
                printf("%12zu %14s %14s %8s\n", size, "GET_FAILED",
                       Label(got.error()).c_str(), "-");
                failed = true;
                ++failures;
                break;
            }
            const double us =
                std::chrono::duration<double, std::micro>(end - begin).count();
            if (FLAGS_verify) {
                const size_t mismatch =
                    FirstMismatch(src_buf, destination, size);
                if (mismatch != SIZE_MAX) {
                    printf("%12zu %14s %14s %8s first@%zu\n", size,
                           "DATA_MISMATCH", "-", "FAIL", mismatch);
                    failed = true;
                    ++failures;
                    break;
                }
            }
            if (best_us == 0 || us < best_us) best_us = us;
        }
        if (failed || best_us <= 0) continue;
        const double gbps = static_cast<double>(size) / (best_us * 1e3);
        printf("%12zu %14.3f %14.1f %8s\n", size, gbps, best_us, "OK");
        fflush(stdout);
    }

    printf("# failures=%u\n", failures);
    if (reader_mounted) reader->UnmountSegment(reader_buf, segment);
    owner->UnmountSegment(owner_buf, segment);
    return failures == 0 ? 0 : 1;
}
