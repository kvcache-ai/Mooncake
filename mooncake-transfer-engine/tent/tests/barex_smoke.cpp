// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

// Run the server with a fresh DONE_PATH. Use its READY endpoint on the client.
// Create DONE_PATH on the server only after the client finishes both transfers.
#include <unistd.h>

#include <array>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <iostream>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "tent/common/config.h"
#include "tent/runtime/platform.h"
#include "tent/transfer_engine.h"

namespace {
using namespace mooncake::tent;
using namespace std::chrono_literals;

constexpr size_t kSize = 4096;
using Bytes = std::array<uint8_t, kSize>;

Status configure(Config& conf, const char* path) {
    CHECK_STATUS(conf.loadFile(path));
    conf.set("rpc_server_threads", 1);
    conf.set("merge_requests", false);
    for (int i = 1; i < kSupportedTransportTypes; ++i) {
        auto type = static_cast<TransportType>(i);
        const std::string name =
            type == AscendDirect ? "ascend_direct" : transportTypeName(type);
        conf.set("transports/" + name + "/enable", type == BAREX);
    }
    return Status::OK();
}

Status transfer(TransferEngine& engine, const Request& request) {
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
    return engine.freeBatch(batch);
}

Status run(bool server, const std::string& endpoint, bool gpu,
           const char* path) {
    auto config = std::make_shared<Config>();
    CHECK_STATUS(configure(*config, path));
    std::error_code ec;
    if (server && (std::filesystem::exists(endpoint, ec) || ec))
        return Status::InvalidArgument("Use a fresh server completion path");

    Bytes expected{};
    for (size_t i = 0; i < kSize; ++i)
        expected[i] = static_cast<uint8_t>(1 + (i * 37 + i / 251) % 255);

    MemoryOptions options;
    options.type = BAREX;
    options.location = gpu ? "cuda:0" : "cpu:0";
    auto& platform = Platform::getLoader(config);
    void* data = nullptr;
    CHECK_STATUS(platform.allocate(&data, kSize, options));
    // Release the allocation after engine teardown, including on timeout.
    auto release = [&](void* ptr) { (void)platform.free(ptr, kSize); };
    std::unique_ptr<void, decltype(release)> storage(data, release);
    Bytes host{};
    if (!server) host = expected;
    CHECK_STATUS(platform.copy(data, host.data(), kSize));
    TransferEngine engine(config);
    if (!engine.available())
        return Status::InternalError("TENT initialization failed");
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
        Request req{Request::WRITE, data, peer, info.buffers.front().base,
                    kSize};
        req.transport_hint = BAREX;
        CHECK_STATUS(transfer(engine, req));

        // Poison the destination so a no-op READ cannot pass verification.
        host.fill(0);
        CHECK_STATUS(platform.copy(data, host.data(), kSize));
        req.opcode = Request::READ;
        CHECK_STATUS(transfer(engine, req));
        CHECK_STATUS(engine.closeSegment(peer));
    }
    CHECK_STATUS(platform.copy(host.data(), data, kSize));
    CHECK_STATUS(engine.unregisterLocalMemory(data, kSize));
    if (host != expected)
        return Status::InternalError("BareX data verification failed");
    return Status::OK();
}
}  // namespace

int main(int argc, char** argv) {
    if ((argc != 4 && argc != 5) ||
        (std::string_view(argv[1]) != "server" &&
         std::string_view(argv[1]) != "client") ||
        !argv[3][0] || (argc == 5 && std::string_view(argv[4]) != "cuda:0")) {
        std::cerr << "Usage: tent_barex_smoke server|client CONFIG_PATH "
                     "DONE_PATH|SERVER_IP:RPC_PORT [cuda:0]\n";
        return 2;
    }
    alarm(120);
    auto result =
        run(std::string_view(argv[1]) == "server", argv[3], argc == 5, argv[2]);
    if (!result.ok()) {
        std::cerr << argv[1] << " FAILED " << result.ToString() << '\n';
        return 1;
    }
    std::cout << argv[1] << " PASS BareX " << (argc == 5 ? "cuda:0" : "cpu")
              << " verified bytes=" << kSize << std::endl;
    return 0;
}
