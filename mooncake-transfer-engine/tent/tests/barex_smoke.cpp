// Copyright 2026 KVCache.AI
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

// Run the server with a fresh DONE_PATH. Use its READY endpoint on the client.
// Create DONE_PATH on the server only after the client finishes both transfers.
#include <unistd.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#ifdef USE_CUDA
#include <cuda_runtime_api.h>
#endif

#include "tent/common/config.h"
#include "tent/transfer_engine.h"

namespace {
using namespace mooncake::tent;
using namespace std::chrono_literals;

constexpr size_t kSize = 4096;
using Bytes = std::array<uint8_t, kSize>;

bool parsePort(std::string_view text, uint16_t& port) {
    const char* end = text.data() + text.size();
    auto result = std::from_chars(text.data(), end, port);
    return result.ec == std::errc{} && result.ptr == end && port != 0;
}

std::shared_ptr<Config> makeConfig(const std::string& ip,
                                   const std::string& nic, uint16_t port,
                                   uint16_t rpc_port) {
    auto conf = std::make_shared<Config>();
    conf->set("metadata_type", "p2p");
    conf->set("metadata_servers", "P2PHANDSHAKE");
    conf->set("rpc_server_hostname", ip);
    conf->set("rpc_server_port", rpc_port);
    conf->set("rpc_server_threads", 1);
    conf->set("merge_requests", false);
    for (const char* name :
         {"tcp", "hp_tcp", "rdma", "shm", "io_uring", "mnnvl", "nvlink",
          "fabric", "ub", "gds", "ascend_direct", "sunrise_link", "tpu", "mlu",
          "xpu", "mpcomm", "hylink", "memfabric"}) {
        conf->set(std::string("transports/") + name + "/enable", false);
    }
    conf->set("transports/barex/enable", true);
    conf->set("transports/barex/ip", ip);
    conf->set("transports/barex/nic", nic);
    conf->set("transports/barex/port", port);
    return conf;
}

Status transfer(TransferEngine& engine, const Request& request) {
    const char* op = request.opcode == Request::WRITE ? "WRITE" : "READ";
    // Different lengths catch accidentally publishing the group size or
    // the first request's byte count for every result.
    std::vector<Request> requests;
    size_t offset = 0;
    for (size_t length : {64, 128, 192, 256, 320, 384, 448, 2304}) {
        auto& entry = requests.emplace_back(request);
        entry.source = static_cast<uint8_t*>(request.source) + offset;
        entry.target_offset += offset;
        entry.length = length;
        offset += length;
    }
    if (offset != request.length)
        return Status::InvalidArgument("Unexpected smoke test size");
    BatchID batch = engine.allocateBatch(requests.size());
    if (!batch) return Status::InternalError("Batch allocation failed");
    std::cout << "Submitting BareX " << op << std::endl;
    CHECK_STATUS(engine.submitTransfer(batch, requests));
    std::vector<TransferStatus> results;
    CHECK_STATUS(engine.waitTransfer(batch, &results, 10000));
    if (results.size() != requests.size())
        return Status::InternalError("Missing BareX results");
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i].s != COMPLETED ||
            results[i].transferred_bytes != requests[i].length)
            return Status::InternalError("BareX transfer incomplete");
    }
    CHECK_STATUS(engine.freeBatch(batch));
    std::cout << op << " COMPLETED bytes=" << kSize << std::endl;
    return Status::OK();
}

Status run(bool server, const std::string& endpoint, bool gpu,
           const std::shared_ptr<Config>& config) {
    std::error_code ec;
    if (server && (std::filesystem::exists(endpoint, ec) || ec))
        return Status::InvalidArgument("Use a fresh server completion path");

    Bytes expected{};
    for (size_t i = 0; i < kSize; ++i)
        expected[i] = static_cast<uint8_t>(1 + (i * 37 + i / 251) % 255);

    // Both allocations outlive the engine, including on timeout or error.
    alignas(4096) Bytes host{};
    if (!server) host = expected;
    void* data = host.data();
#ifdef USE_CUDA
    std::unique_ptr<void, decltype(&cudaFree)> device(nullptr, cudaFree);
    if (gpu) {
        CHECK_CUDA(cudaSetDevice(0));
        CHECK_CUDA(cudaMalloc(&data, kSize));
        device.reset(data);
        CHECK_CUDA(
            cudaMemcpy(data, host.data(), kSize, cudaMemcpyHostToDevice));
    }
#else
    if (gpu) return Status::NotImplemented("cuda:0 requires a CUDA build");
#endif

    TransferEngine engine(config);
    if (!engine.available())
        return Status::InternalError("TENT initialization failed");
    MemoryOptions options;
    options.type = BAREX;
    options.perm = kGlobalReadWrite;
    options.location = gpu ? "cuda:0" : "cpu:0";
    CHECK_STATUS(engine.registerLocalMemory(data, kSize, options));

    if (server) {
        std::cout << "READY " << engine.getSegmentName() << std::endl;
        auto deadline = std::chrono::steady_clock::now() + 90s;
        while (!std::filesystem::exists(endpoint, ec)) {
            if (ec) return Status::InternalError(ec.message());
            if (std::chrono::steady_clock::now() >= deadline)
                return Status::TimedOut("Missing client completion marker");
            std::this_thread::sleep_for(50ms);
        }
    } else {
        SegmentID peer{};
        CHECK_STATUS(engine.openSegment(peer, endpoint));
        SegmentInfo info{};
        CHECK_STATUS(engine.getSegmentInfo(peer, info));
        if (peer == LOCAL_SEGMENT_ID || info.type != SegmentInfo::Memory ||
            info.buffers.size() != 1 || info.buffers.front().length != kSize)
            return Status::InvalidArgument("Unexpected server segment");
        Request req{};
        req.source = data;
        req.target_id = peer;
        req.target_offset = info.buffers.front().base;
        req.length = kSize;
        req.transport_hint = BAREX;
        req.opcode = Request::WRITE;
        CHECK_STATUS(transfer(engine, req));

        // Poison the destination so a no-op READ cannot pass verification.
        host.fill(0);
#ifdef USE_CUDA
        if (gpu) {
            CHECK_CUDA(cudaMemset(data, 0, kSize));
            CHECK_CUDA(cudaDeviceSynchronize());
        }
#endif
        req.opcode = Request::READ;
        CHECK_STATUS(transfer(engine, req));
        CHECK_STATUS(engine.closeSegment(peer));
    }
#ifdef USE_CUDA
    if (gpu)
        CHECK_CUDA(
            cudaMemcpy(host.data(), data, kSize, cudaMemcpyDeviceToHost));
#endif
    CHECK_STATUS(engine.unregisterLocalMemory(data, kSize));
    if (host != expected)
        return Status::InternalError("BareX data verification failed");
    return Status::OK();
}
}  // namespace

int main(int argc, char** argv) {
    uint16_t port{}, rpc_port{};
    if ((argc != 7 && argc != 8) ||
        (std::string_view(argv[1]) != "server" &&
         std::string_view(argv[1]) != "client") ||
        !parsePort(argv[4], port) || !parsePort(argv[5], rpc_port) ||
        rpc_port == port || !argv[6][0] ||
        (argc == 8 && std::string_view(argv[7]) != "cuda:0")) {
        std::cerr << "Usage: barex_smoke server|client LOCAL_IP NIC BAREX_PORT "
                     "RPC_PORT DONE_PATH|SERVER_IP:RPC_PORT [cuda:0]\n";
        return 2;
    }
    // Bound even SDK calls that block outside waitTransfer().
    alarm(120);
    auto result = run(std::string_view(argv[1]) == "server", argv[6], argc == 8,
                      makeConfig(argv[2], argv[3], port, rpc_port));
    if (!result.ok()) {
        std::cerr << argv[1] << " FAILED " << result.ToString() << '\n';
        return 1;
    }
    std::cout << argv[1] << " PASS BareX " << (argc == 8 ? "cuda:0" : "cpu")
              << " verified bytes=" << kSize << std::endl;
    return 0;
}
