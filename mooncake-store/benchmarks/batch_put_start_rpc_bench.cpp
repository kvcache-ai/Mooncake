// A control-only RPC benchmark: no transfer engine or object payload writes.
#include <atomic>
#include <barrier>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include "master_client.h"

DEFINE_string(master_server, "127.0.0.1:50051", "Dedicated Master endpoint");
DEFINE_uint64(clients, 4, "Concurrent clients (1 to 4)");
DEFINE_uint64(batch_size, 1024, "Physical keys per client, at most 1024");
DEFINE_uint64(warmup, 10, "Warmup waves excluded from samples");
DEFINE_uint64(iterations, 100, "Measured waves");

int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    google::InitGoogleLogging(argv[0]);
    FLAGS_logtostderr = true;
    if (FLAGS_clients == 0 || FLAGS_clients > 4 || FLAGS_batch_size == 0 ||
        FLAGS_batch_size > 1024 || FLAGS_iterations == 0) {
        return 2;
    }
    using namespace mooncake;
    constexpr uint64_t object_bytes = 262144;
    constexpr uint64_t segment_bytes = 512ULL * 1024 * 1024;
    std::vector<std::unique_ptr<MasterClient>> clients;
    std::vector<Segment> segments(FLAGS_clients);
    for (size_t rank = 0; rank < FLAGS_clients; ++rank) {
        clients.emplace_back(std::make_unique<MasterClient>(generate_uuid()));
        if (clients.back()->Connect(FLAGS_master_server) != ErrorCode::OK) {
            return 1;
        }
        auto& segment = segments[rank];
        segment.id = generate_uuid();
        segment.name = "127.0.0.1:" + std::to_string(17814 + rank);
        segment.base = 0x100000000ULL + rank * segment_bytes;
        segment.size = segment_bytes;
        segment.te_endpoint = segment.name;
        if (!clients.back()->MountSegment(segment)) return 1;
    }
    std::barrier gate(static_cast<std::ptrdiff_t>(FLAGS_clients));
    std::atomic<bool> failed{false};
    std::vector<std::vector<double>> samples(FLAGS_clients);
    std::vector<std::thread> threads;
    for (size_t rank = 0; rank < FLAGS_clients; ++rank) {
        threads.emplace_back([&, rank] {
            std::vector<std::vector<uint64_t>> lengths(
                FLAGS_batch_size, std::vector<uint64_t>{object_bytes});
            ReplicateConfig config;
            config.replica_num = 1;
            config.prefer_alloc_in_same_node = false;
            samples[rank].reserve(FLAGS_iterations);
            for (size_t wave = 0; wave < FLAGS_warmup + FLAGS_iterations;
                 ++wave) {
                std::vector<std::string> keys;
                keys.reserve(FLAGS_batch_size);
                for (size_t i = 0; i < FLAGS_batch_size; ++i) {
                    std::string key = "r" + std::to_string(rank) + "-w" +
                                      std::to_string(wave) + "-k" +
                                      std::to_string(i);
                    key.resize(64, '#');
                    keys.emplace_back(std::move(key));
                }
                gate.arrive_and_wait();
                const auto start = std::chrono::steady_clock::now();
                auto result =
                    clients[rank]->BatchPutStart(keys, lengths, config);
                const auto end = std::chrono::steady_clock::now();
                if (result.size() != keys.size()) failed = true;
                for (const auto& entry : result) {
                    if (!entry || entry->size() != 1 ||
                        !entry->front().is_memory_replica() ||
                        entry->front()
                                .get_memory_descriptor()
                                .buffer_descriptor.size_ != object_bytes) {
                        failed = true;
                    }
                }
                if (wave >= FLAGS_warmup) {
                    samples[rank].push_back(
                        std::chrono::duration<double, std::micro>(end - start)
                            .count());
                }
                // Cancel the in-progress writes without a data transfer or
                // finalize. Cleanup is outside the RPC timing boundary.
                auto removed =
                    clients[rank]->BatchPutRevoke(keys, ReplicaType::MEMORY);
                if (removed.size() != keys.size()) failed = true;
                for (const auto& entry : removed) {
                    if (!entry) failed = true;
                }
                gate.arrive_and_wait();
                if (failed) break;
            }
        });
    }
    for (auto& thread : threads) thread.join();
    for (size_t rank = 0; rank < clients.size(); ++rank) {
        if (!clients[rank]->UnmountSegment(segments[rank].id)) failed = true;
    }
    if (failed) {
        LOG(ERROR) << "RPC allocation/cleanup validation failed";
        return 1;
    }
    for (size_t rank = 0; rank < samples.size(); ++rank) {
        std::cout << "{\"event\":\"rpc_samples\",\"rank\":" << rank
                  << ",\"batch\":" << FLAGS_batch_size << ",\"samples_us\":[";
        for (size_t i = 0; i < samples[rank].size(); ++i) {
            if (i) std::cout << ',';
            std::cout << std::fixed << std::setprecision(3) << samples[rank][i];
        }
        std::cout << "]}\n";
    }
    return 0;
}
