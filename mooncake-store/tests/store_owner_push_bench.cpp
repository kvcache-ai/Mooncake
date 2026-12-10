// Store-level owner-push (GET-via-WRITE) benchmark.
//
// Mounts one RDMA segment per client, writes a key through the owner client and
// reads it back through a second client, so the read lands on the owner-push
// path instead of a reader-initiated RDMA READ. Run with and without
// MC_STORE_READ_VIA_WRITE=1 to compare both directions.
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <sys/mman.h>

#include <algorithm>
#include <chrono>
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
DEFINE_int32(repeat, 3, "measured iterations per buffer size");
DEFINE_bool(verify, true, "compare reader output with the source pattern");

namespace {
using namespace mooncake;

constexpr size_t kKiB = 1024;

void* MapSegment(size_t size) {
    void* p = mmap(nullptr, size, PROT_READ | PROT_WRITE,
                   MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE, -1, 0);
    CHECK(p != MAP_FAILED) << "mmap of " << size << " bytes failed";
    return p;
}

void Fill(void* base, size_t size, uint8_t seed) {
    auto* p = static_cast<uint8_t*>(base);
    for (size_t i = 0; i < size; ++i)
        p[i] = static_cast<uint8_t>((i * 131 + seed) % 251);
}

std::shared_ptr<Client> MakeClient(const std::string& name,
                                   const std::string& master) {
    auto c = Client::Create(name, P2PHANDSHAKE, "rdma", FLAGS_device, master);
    CHECK(c.has_value()) << "failed to create client " << name;
    return *c;
}

std::string Label(ErrorCode code) { return toString(code); }
}  // namespace

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;

    const size_t segment = FLAGS_segment_gb * (1ULL << 30);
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
    CHECK(mounted.has_value()) << "owner mount failed: " << Label(mounted.error());
    mounted = reader->MountSegment(reader_buf, segment, "rdma");
    CHECK(mounted.has_value()) << "reader mount failed: " << Label(mounted.error());
    LOG(INFO) << "mounted " << FLAGS_segment_gb << " GiB per client, device "
              << FLAGS_device;

    printf("# read_via_write=%d strict=%d device=%s segment_gb=%llu\n",
           static_cast<int>(store::ForceReadViaWrite()),
           static_cast<int>(store::ForceReadViaWriteStrict()),
           FLAGS_device.c_str(),
           static_cast<unsigned long long>(FLAGS_segment_gb));
    printf("%12s %14s %14s\n", "size_bytes", "GB/s", "best_us");

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"localhost:17901"};

    for (size_t size = kKiB; size <= (1ULL << 30); size <<= 1) {
        const std::string key = "owner_push_bench_" + std::to_string(size);
        Fill(src_buf, size, static_cast<uint8_t>(size & 0xff));
        std::vector<Slice> put_slices{{src_buf, size}};
        auto put = owner->Put(key, put_slices, config);
        if (!put.has_value()) {
            printf("%12zu %14s %14s\n", size, "PUT_FAILED",
                   Label(put.error()).c_str());
            continue;
        }

        double best_us = 0;
        bool failed = false;
        for (int i = 0; i < FLAGS_repeat && !failed; ++i) {
            std::vector<Slice> get_slices{{reader_buf, size}};
            auto begin = std::chrono::steady_clock::now();
            auto got = reader->Get(key, get_slices);
            auto end = std::chrono::steady_clock::now();
            if (!got.has_value()) {
                printf("%12zu %14s %14s\n", size, "GET_FAILED",
                       Label(got.error()).c_str());
                failed = true;
                break;
            }
            const double us =
                std::chrono::duration<double, std::micro>(end - begin).count();
            if (best_us == 0 || us < best_us) best_us = us;
        }
        if (failed || best_us <= 0) continue;

        if (FLAGS_verify) {
            const size_t head = std::min<size_t>(size, 1 << 20);
            CHECK(memcmp(reader_buf, src_buf, head) == 0)
                << "head verify failed at " << size;
            if (size > 64)
                CHECK(memcmp(static_cast<char*>(reader_buf) + size - 64,
                             static_cast<char*>(src_buf) + size - 64, 64) == 0)
                    << "tail verify failed at " << size;
        }
        const double gbps = static_cast<double>(size) / (best_us * 1e3);
        printf("%12zu %14.3f %14.1f\n", size, gbps, best_us);
        fflush(stdout);
    }

    reader->UnmountSegment(reader_buf, segment);
    owner->UnmountSegment(owner_buf, segment);
    return 0;
}
