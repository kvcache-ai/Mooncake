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

#include "nixl_backend.h"

#include <endian.h>
#include <glog/logging.h>
#include <nixl.h>
#include <unistd.h>

#include <array>
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include "split_output.h"
#include "utils.h"

namespace mooncake {
namespace tent {
namespace {

using Tcp = asio::ip::tcp;

constexpr uint64_t kStopDrainTimeoutNs = 5ull * 1000 * 1000 * 1000;
constexpr uint64_t kMaxMetadataBytes = 16ull << 20;

bool succeeded(nixl_status_t status, const char* operation) {
    if (status == NIXL_SUCCESS) return true;
    LOG(ERROR) << operation
               << " failed: " << nixlEnumStrings::statusStr(status);
    return false;
}

nixlAgentConfig agentConfig(bool is_target) {
    nixlAgentConfig config;
    config.useProgThread = is_target;
    if (XferBenchConfig::max_num_threads > 1) {
        config.syncMode = nixl_thread_sync_t::NIXL_THREAD_SYNC_RW;
    }
    return config;
}

double elapsedUs(XferBenchTimer& timer) {
    return static_cast<double>(timer.lap_ns(false)) /
           kNanosecondsPerMicrosecond;
}

class NixlBenchRunner final : public BenchRunner {
   public:
    NixlBenchRunner()
        : is_target_(XferBenchConfig::target_seg_name.empty()),
          agent_((is_target_ ? "tebench-target-" : "tebench-initiator-") +
                     std::to_string(getpid()),
                 agentConfig(is_target_)) {}

    ~NixlBenchRunner() override {
        if (abandoned_batches_.load() > 0) {
            LOG(WARNING) << abandoned_batches_.load()
                         << " NIXL transfers did not finish; keeping their "
                            "buffer registered until exit";
            (void)buffer_.release();
            return;
        }
        for (auto& [key, reused] : reused_requests_) {
            if (reused.handle != nullptr) releaseRequest(reused.handle);
        }
        if (registered_) {
            succeeded(agent_.deregisterMem(memory_), "deregisterMem");
        }
    }

    bool initialize() {
        nixlBackendH* backend = nullptr;
        nixl_b_params_t params;
        params["num_workers"] =
            std::to_string(XferBenchConfig::max_num_threads + 1);
        if (!succeeded(agent_.createBackend("UCX", params, backend),
                       "createBackend(UCX)")) {
            return false;
        }
        if (!allocateBuffer()) return false;
        memory_.addDesc(
            {localBase(), XferBenchConfig::total_buffer_size, 0, ""});
        registered_ = succeeded(agent_.registerMem(memory_), "registerMem");
        if (!registered_) return false;
        LOG(INFO) << "NIXL UCX backend ready, requests "
                  << (XferBenchConfig::nixl_reuse_xfer ? "reused"
                                                       : "per batch");
        return is_target_ ? listen() : true;
    }

    void pinThread(int thread_id) override { (void)thread_id; }

    int runTarget() override {
        while (!stopRequested()) {
            asio::error_code error;
            Tcp::socket socket(io_);
            acceptor_.accept(socket, error);
            if (error == asio::error::would_block ||
                error == asio::error::try_again ||
                error == asio::error::interrupted) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }
            if (error) {
                LOG(ERROR) << "Failed to accept an initiator: "
                           << error.message();
                return -1;
            }
            sendMetadata(socket);
        }
        return 0;
    }

    int startInitiator(int num_threads) override {
        if (target_handles_.empty()) {
            if (!connectTarget()) return -1;
            target_handles_.push_back(0);
        }
        startWorkers(num_threads);
        return 0;
    }

    std::string getSegmentName() const override {
        asio::error_code error;
        const auto endpoint = acceptor_.local_endpoint(error);
        const std::string host = XferBenchConfig::seg_name.empty()
                                     ? "127.0.0.1"
                                     : XferBenchConfig::seg_name;
        return host + ":" + std::to_string(error ? 0 : endpoint.port());
    }

    std::optional<uint64_t> getLocalBufferBase(int thread_id,
                                               uint64_t stride) const override {
        return slotAddress(localBase(), XferBenchConfig::total_buffer_size,
                           stride, thread_id);
    }

    std::optional<uint64_t> getTargetBufferBase(
        int thread_id, uint64_t window) const override {
        return targetSlotAddress(remote_base_, remote_size_, window,
                                 localTargetThreadId(thread_id));
    }

    double runSingleTransfer(uint64_t local_addr, uint64_t target_id,
                             uint64_t target_addr, uint64_t block_size,
                             uint64_t batch_size, OpCode opcode,
                             uint64_t deadline_ns, IntentType intent_type,
                             const uint64_t* block_offsets) override {
        (void)target_id;
        (void)deadline_ns;
        (void)intent_type;
        if (!running()) return -1.0;
        if (XferBenchConfig::nixl_reuse_xfer) {
            nixlXferReqH* request =
                reusedRequest(local_addr, target_addr, block_size, batch_size,
                              opcode, block_offsets);
            if (request == nullptr) return fail();
            XferBenchTimer timer;
            const Outcome outcome =
                transfer(request, timer, block_size, batch_size);
            if (outcome == Outcome::kAbandoned) return -1.0;
            if (outcome == Outcome::kFailed) return fail();
            return elapsedUs(timer);
        }
        XferBenchTimer timer;
        nixlXferReqH* request =
            createRequest(local_addr, target_addr, block_size, batch_size,
                          opcode, block_offsets);
        if (request == nullptr) return fail();
        const Outcome outcome =
            transfer(request, timer, block_size, batch_size);
        if (outcome == Outcome::kAbandoned) return -1.0;
        const bool released = releaseRequest(request);
        if (outcome == Outcome::kFailed || !released) return fail();
        return elapsedUs(timer);
    }

   private:
    enum class Outcome { kCompleted, kFailed, kAbandoned };

    struct ReusedRequest {
        uint64_t target_addr = 0;
        uint64_t block_size = 0;
        uint64_t batch_size = 0;
        const uint64_t* block_offsets = nullptr;
        nixlXferReqH* handle = nullptr;
    };

    uint64_t localBase() const {
        return reinterpret_cast<uint64_t>(buffer_.get());
    }

    double fail() {
        noteTransferFailed();
        return -1.0;
    }

    bool allocateBuffer() {
        const size_t size = XferBenchConfig::total_buffer_size;
        const long page = sysconf(_SC_PAGESIZE);
        void* data = nullptr;
        // Freed by buffer_ after the destructor deregisters it from NIXL.
        if (page <= 0 || posix_memalign(&data, page, size) != 0) {
            LOG(ERROR) << "Failed to allocate " << size
                       << " bytes of page-aligned DRAM";
            return false;
        }
        buffer_.reset(data);
        std::memset(data, 0, size);
        return true;
    }

    bool listen() {
        const std::string host = XferBenchConfig::seg_name.empty()
                                     ? "0.0.0.0"
                                     : XferBenchConfig::seg_name;
        asio::error_code error;
        const auto address = asio::ip::make_address(host, error);
        if (!error) {
            const Tcp::endpoint endpoint(
                address,
                static_cast<unsigned short>(XferBenchConfig::rpc_server_port));
            acceptor_.open(endpoint.protocol(), error);
            if (!error) {
                acceptor_.set_option(Tcp::acceptor::reuse_address(true), error);
            }
            if (!error) acceptor_.bind(endpoint, error);
            if (!error) {
                acceptor_.listen(asio::socket_base::max_listen_connections,
                                 error);
            }
            if (!error) acceptor_.non_blocking(true, error);
        }
        if (error) {
            LOG(ERROR) << "Failed to listen on " << host << ":"
                       << XferBenchConfig::rpc_server_port << ": "
                       << error.message();
            return false;
        }
        return succeeded(agent_.getLocalMD(metadata_), "getLocalMD");
    }

    void sendMetadata(Tcp::socket& socket) {
        const std::array<uint64_t, 3> header{
            htobe64(localBase()), htobe64(XferBenchConfig::total_buffer_size),
            htobe64(metadata_.size())};
        asio::error_code error;
        socket.non_blocking(false, error);
        if (!error) {
            asio::write(socket,
                        std::array<asio::const_buffer, 2>{
                            asio::buffer(header), asio::buffer(metadata_)},
                        error);
        }
        if (error) {
            LOG(WARNING) << "Failed to send NIXL metadata: " << error.message();
        }
    }

    bool connectTarget() {
        const std::string& name = XferBenchConfig::target_seg_name;
        const auto colon = name.rfind(':');
        if (colon == std::string::npos || colon == 0 ||
            colon + 1 == name.size()) {
            LOG(ERROR) << "--backend=nixl expects --target_seg_name="
                          "<host>:<port>, got '"
                       << name << "'";
            return false;
        }
        asio::error_code error;
        Tcp::resolver resolver(io_);
        const auto endpoints = resolver.resolve(name.substr(0, colon),
                                                name.substr(colon + 1), error);
        Tcp::socket socket(io_);
        if (!error) asio::connect(socket, endpoints, error);
        std::array<uint64_t, 3> header{};
        if (!error) asio::read(socket, asio::buffer(header), error);
        const uint64_t metadata_size = be64toh(header[2]);
        if (!error &&
            (metadata_size == 0 || metadata_size > kMaxMetadataBytes)) {
            LOG(ERROR) << "Target " << name << " sent " << metadata_size
                       << " bytes of NIXL metadata";
            return false;
        }
        if (!error) {
            metadata_.resize(metadata_size);
            asio::read(socket, asio::buffer(metadata_), error);
        }
        if (error) {
            LOG(ERROR) << "Failed to fetch NIXL metadata from " << name << ": "
                       << error.message();
            return false;
        }
        remote_base_ = be64toh(header[0]);
        remote_size_ = be64toh(header[1]);
        return succeeded(agent_.loadRemoteMD(metadata_, peer_),
                         "loadRemoteMD") &&
               succeeded(agent_.makeConnection(peer_), "makeConnection");
    }

    nixlXferReqH* createRequest(uint64_t local_addr, uint64_t target_addr,
                                uint64_t block_size, uint64_t batch_size,
                                OpCode opcode, const uint64_t* block_offsets) {
        nixl_xfer_dlist_t local(DRAM_SEG);
        nixl_xfer_dlist_t remote(DRAM_SEG);
        local.reserve(batch_size);
        remote.reserve(batch_size);
        for (uint64_t i = 0; i < batch_size; ++i) {
            const uint64_t offset =
                block_offsets ? block_offsets[i] : block_size * i;
            local.addDesc({local_addr + offset, block_size, 0});
            remote.addDesc({target_addr + offset, block_size, 0});
        }
        nixlXferReqH* request = nullptr;
        if (!succeeded(
                agent_.createXferReq(opcode == READ ? NIXL_READ : NIXL_WRITE,
                                     local, remote, peer_, request),
                "createXferReq")) {
            return nullptr;
        }
        return request;
    }

    bool releaseRequest(nixlXferReqH* request) {
        return succeeded(agent_.releaseXferReq(request), "releaseXferReq");
    }

    nixlXferReqH* reusedRequest(uint64_t local_addr, uint64_t target_addr,
                                uint64_t block_size, uint64_t batch_size,
                                OpCode opcode, const uint64_t* block_offsets) {
        ReusedRequest* reused = nullptr;
        {
            std::lock_guard<std::mutex> lock(reused_requests_mutex_);
            reused = &reused_requests_[{local_addr, opcode}];
        }
        if (reused->handle != nullptr && reused->target_addr == target_addr &&
            reused->block_size == block_size &&
            reused->batch_size == batch_size &&
            reused->block_offsets == block_offsets) {
            return reused->handle;
        }
        if (reused->handle != nullptr &&
            !releaseRequest(std::exchange(reused->handle, nullptr))) {
            return nullptr;
        }
        *reused = {target_addr, block_size, batch_size, block_offsets,
                   createRequest(local_addr, target_addr, block_size,
                                 batch_size, opcode, block_offsets)};
        return reused->handle;
    }

    Outcome transfer(nixlXferReqH* request, XferBenchTimer& timer,
                     uint64_t block_size, uint64_t batch_size) {
        const bool split = splitOutputEnabled();
        const uint64_t post_start_ns = split ? timer.lap_ns(false) : 0;
        nixl_status_t status = agent_.postXferReq(request);
        const uint64_t post_end_ns = split ? timer.lap_ns(false) : 0;
        uint64_t polls = 0;
        uint64_t stop_seen_ns = 0;
        while (status == NIXL_IN_PROG) {
            status = agent_.getXferStatus(request);
            ++polls;
            if (status != NIXL_IN_PROG || running()) continue;
            const uint64_t now_ns = timer.lap_ns(false);
            if (stop_seen_ns == 0) {
                stop_seen_ns = now_ns;
            } else if (now_ns - stop_seen_ns > kStopDrainTimeoutNs) {
                abandoned_batches_.fetch_add(1);
                return Outcome::kAbandoned;
            }
        }
        if (!succeeded(status, "NIXL transfer")) return Outcome::kFailed;
        if (split) {
            logSplitXfer({block_size, batch_size, splitWarmup(),
                          post_end_ns - post_start_ns,
                          timer.lap_ns(false) - post_end_ns, polls});
        }
        return Outcome::kCompleted;
    }

    const bool is_target_;
    std::unique_ptr<void, decltype(&std::free)> buffer_{nullptr, std::free};
    nixlAgent agent_;
    nixl_reg_dlist_t memory_{DRAM_SEG};
    bool registered_ = false;
    asio::io_context io_;
    Tcp::acceptor acceptor_{io_};
    nixl_blob_t metadata_;
    std::string peer_;
    uint64_t remote_base_ = 0;
    uint64_t remote_size_ = 0;
    std::mutex reused_requests_mutex_;
    std::map<std::pair<uint64_t, int>, ReusedRequest> reused_requests_;
    std::atomic<uint64_t> abandoned_batches_{0};
};

}  // namespace

std::unique_ptr<BenchRunner> makeNixlBenchRunner() {
    auto runner = std::make_unique<NixlBenchRunner>();
    if (!runner->initialize()) return nullptr;
    return runner;
}

}  // namespace tent
}  // namespace mooncake
