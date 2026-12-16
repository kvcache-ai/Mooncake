#include "storage/distributed/nixl_s3_adapter.h"

#include <nixl.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>

#include <glog/logging.h>

#include "storage/distributed/s3_adapter.h"

namespace mooncake {
namespace {

// Registered memory belongs to this adapter. A failed fence must never expose
// an application's allocator to late DMA. Keep at most two transfers in flight
// and register the buffers once, independently of the number of objects.
constexpr size_t kBufferSize = 16 * 1024 * 1024;
constexpr size_t kLanes = 2;
std::atomic<bool> fabric_failed{false};

struct Lane {
    std::unique_ptr<void, decltype(&std::free)> buffer{nullptr, std::free};
    nixl_reg_dlist_t memory{DRAM_SEG};
    bool registered = false;
    bool busy = false;
};

struct Transport {
    Transport()
        : name("mooncake-s3-" + UuidToString(generate_uuid())),
          agent(name,
                nixlAgentConfig(false, false, 0,
                                nixl_thread_sync_t::NIXL_THREAD_SYNC_STRICT)) {}
    std::string name;
    // Destroy the agent before freeing the backing allocations.
    std::array<Lane, kLanes> lanes;
    nixlAgent agent;
    nixl_opt_args_t opts;
    std::condition_variable available;
    std::mutex mutex;
    size_t lane_count = 0;
    bool quarantined = false;

    bool init(const nixl_b_params_t& params, size_t count) {
        nixl_mem_list_t mems;
        nixl_b_params_t supported;
        if (agent.getPluginParams("OBJ", mems, supported) != NIXL_SUCCESS ||
            !supported.contains("rdma_strict_completion")) {
            LOG(ERROR)
                << "NIXL OBJ requires single-attempt, fenced RDMA completion";
            return false;
        }
        nixlBackendH* backend = nullptr;
        if (agent.createBackend("OBJ", params, backend) != NIXL_SUCCESS)
            return false;
        opts.backends.push_back(backend);
        for (size_t i = 0; i < count; ++i) {
            auto& lane = lanes[i];
            lane.buffer.reset(std::aligned_alloc(65536, kBufferSize));
            if (!lane.buffer) return false;
            lane.memory.addDesc({reinterpret_cast<uintptr_t>(lane.buffer.get()),
                                 kBufferSize, 0, ""});
            if (agent.registerMem(lane.memory, &opts) != NIXL_SUCCESS)
                return false;
            lane.registered = true;
            ++lane_count;
        }
        return true;
    }

    void quarantine() {
        std::lock_guard lock(mutex);
        quarantined = true;
        fabric_failed = true;
        LOG(ERROR) << "Unable to fence NIXL object I/O; retaining registered "
                      "buffers and "
                      "disabling cuObject in this process";
        available.notify_all();
    }

    bool close() {
        if (quarantined) return false;
        for (auto& lane : lanes) {
            if (lane.registered &&
                agent.deregisterMem(lane.memory, &opts) != NIXL_SUCCESS) {
                quarantine();
                return false;
            }
        }
        return true;
    }

    tl::expected<size_t, ErrorCode> transfer(const std::string& key,
                                             const char* source,
                                             void* destination, size_t size) {
        const bool write = source != nullptr;
        const auto error =
            write ? ErrorCode::FILE_WRITE_FAIL : ErrorCode::FILE_READ_FAIL;
        size_t index = 0;
        {
            std::unique_lock lock(mutex);
            available.wait(lock, [&] {
                if (fabric_failed) return true;
                for (index = 0; index < lane_count; ++index)
                    if (!lanes[index].busy) return true;
                return false;
            });
            if (fabric_failed)
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            lanes[index].busy = true;
        }
        struct Lease {
            Transport& owner;
            size_t index;
            ~Lease() {
                std::lock_guard lock(owner.mutex);
                owner.lanes[index].busy = false;
                owner.available.notify_one();
            }
        } lease{*this, index};

        auto& lane = lanes[index];
        const uintptr_t ptr = reinterpret_cast<uintptr_t>(lane.buffer.get());
        const uint64_t id = index + 1;
        nixl_reg_dlist_t object(OBJ_SEG);
        object.addDesc({0, size, id, key});
        nixl_xfer_dlist_t dram(DRAM_SEG), obj(OBJ_SEG);
        dram.addDesc({ptr, size, 0});
        obj.addDesc({0, size, id});
        if (agent.registerMem(object, &opts) != NIXL_SUCCESS)
            return tl::make_unexpected(error);
        try {
            if (write) std::memcpy(lane.buffer.get(), source, size);
            nixlXferReqH* handle = nullptr;
            auto status = agent.createXferReq(write ? NIXL_WRITE : NIXL_READ,
                                              dram, obj, name, handle, &opts);
            if (status == NIXL_SUCCESS) {
                status = agent.postXferReq(handle);
                while (status == NIXL_IN_PROG) {
                    std::this_thread::sleep_for(std::chrono::microseconds(100));
                    status = agent.getXferStatus(handle);
                }
                // Strict OBJ only reports CANCELED when a rejected/failed
                // submission has no remaining access to the buffer.
                if ((status != NIXL_SUCCESS && status != NIXL_ERR_CANCELED) ||
                    agent.releaseXferReq(handle) != NIXL_SUCCESS) {
                    quarantine();
                    return tl::make_unexpected(error);
                }
            }
            if (agent.deregisterMem(object, &opts) != NIXL_SUCCESS) {
                quarantine();
                return tl::make_unexpected(error);
            }
            if (status != NIXL_SUCCESS) return tl::make_unexpected(error);
            if (!write) std::memcpy(destination, lane.buffer.get(), size);
            return size;
        } catch (...) {
            quarantine();
            throw;
        }
    }
};

class NixlS3Adapter final : public S3ObjectStorageAdapter {
   public:
    using S3ObjectStorageAdapter::S3ObjectStorageAdapter;
    ~NixlS3Adapter() override {
        // Only an unconfirmed fence/teardown takes this path. New agents
        // refuse to start after such a fault, bounding retained resources.
        if (!transport_) return;
        try {
            if (transport_->close()) return;
        } catch (...) {
            transport_->quarantine();
        }
        (void)transport_.release();
    }
    const char* GetName() const override { return "s3/cuobject (NIXL OBJ)"; }

    tl::expected<void, ErrorCode> Init() override {
        if (transport_ || fabric_failed)
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        auto init = S3ObjectStorageAdapter::Init();
        if (!init) return init;
        if (anonymous_) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        nixl_b_params_t params{
            {"accelerated", "true"},
            {"type", "s3"},
            {"rdma_strict_completion", "true"},
            {"bucket", bucket_},
            {"region", region_},
            {"endpoint_override", endpoint_},
            {"scheme", endpoint_.substr(0, endpoint_.find(':'))},
            {"use_virtual_addressing", path_style_ ? "false" : "true"},
            {"access_key", access_key_id_},
            {"secret_key", access_key_secret_},
            {"session_token", security_token_}};
        try {
            transport_ = std::make_unique<Transport>();
            if (!transport_->init(params,
                                  std::min<size_t>(kLanes, max_connections_))) {
                return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            }
            auto probe = Probe();
            ready_ = probe.has_value();
            return probe;
        } catch (const std::exception&) {
            LOG(ERROR) << "Failed to initialize NIXL OBJ for S3 offload";
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
    }

    tl::expected<void, ErrorCode> Put(const std::string& key,
                                      std::span<const char> data) override {
        if (!ready_)
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        if (data.empty() || data.size() > kBufferSize)
            return S3ObjectStorageAdapter::Put(key, data);
        if (!data.data() || !transport_)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        auto result = Transfer(LogicalToPhysicalKey(key), data.data(), nullptr,
                               data.size());
        if (!result) return tl::make_unexpected(result.error());
        return {};
    }
    tl::expected<void, ErrorCode> PutV(const std::string& key, const iovec* iov,
                                       int count) override {
        if (!ready_)
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        if (count != 1 || !iov || !iov->iov_len || iov->iov_len > kBufferSize)
            return S3ObjectStorageAdapter::PutV(key, iov, count);
        if (!iov->iov_base)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return Put(key,
                   {static_cast<const char*>(iov->iov_base), iov->iov_len});
    }
    tl::expected<size_t, ErrorCode> Get(const std::string& key, void* ptr,
                                        size_t size) override {
        if (!ready_)
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        if (!size || size > kBufferSize)
            return S3ObjectStorageAdapter::Get(key, ptr, size);
        if (!ptr || !transport_)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        auto read = Transfer(LogicalToPhysicalKey(key), nullptr, ptr, size);
        if (!read && read.error() == ErrorCode::FILE_READ_FAIL) {
            auto exists = Exists(key);
            if (exists && !*exists)
                return tl::make_unexpected(ErrorCode::FILE_NOT_FOUND);
        }
        return read;
    }
    std::vector<tl::expected<void, ErrorCode>> PutBatch(
        const std::vector<ObjectPutRequest>& requests) override {
        return ObjectStorageAdapter::PutBatch(requests);
    }
    std::vector<tl::expected<size_t, ErrorCode>> GetBatch(
        const std::vector<ObjectGetRequest>& requests) override {
        return ObjectStorageAdapter::GetBatch(requests);
    }

   private:
    tl::expected<size_t, ErrorCode> Transfer(const std::string& physical_key,
                                             const char* source,
                                             void* destination, size_t size) {
        try {
            return transport_->transfer(physical_key, source, destination,
                                        size);
        } catch (const std::exception&) {
            return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
        }
    }
    tl::expected<void, ErrorCode> Probe() {
        const std::string prefix = CuObjectProbePrefix();
        const std::string key = UuidToString(generate_uuid());
        const std::string physical_key = prefix + key;
        S3ObjectStorageAdapter tcp(prefix);
        auto init = tcp.Init();
        if (!init) return init;

        std::string data(65536, 'A'), result(data.size(), '\0');
        auto seed = tcp.Put(key, data);
        if (!seed) return seed;
        // An endpoint that ignores a token might acknowledge an empty PUT.
        // Verify both directions independently before accepting caller keys.
        auto exercise = [&]() -> tl::expected<void, ErrorCode> {
            auto read =
                Transfer(physical_key, nullptr, result.data(), result.size());
            if (!read || result != data)
                return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
            std::fill(data.begin(), data.end(), 'B');
            auto write =
                Transfer(physical_key, data.data(), nullptr, data.size());
            if (!write) return tl::make_unexpected(write.error());
            auto verify = tcp.Get(key, result.data(), result.size());
            if (!verify || *verify != data.size() || result != data)
                return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
            return {};
        };
        auto check = exercise();
        auto removed = tcp.Delete(key);
        if (!removed)
            LOG(ERROR) << "Could not clean up cuObject probe " << physical_key;
        return check ? removed : check;
    }
    bool ready_ = false;
    std::unique_ptr<Transport> transport_;
};
}  // namespace
std::unique_ptr<ObjectStorageAdapter> MakeNixlS3Adapter(
    const std::string& prefix) {
    return std::make_unique<NixlS3Adapter>(prefix);
}
}  // namespace mooncake
