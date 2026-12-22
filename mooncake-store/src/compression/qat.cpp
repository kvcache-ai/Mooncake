#include "compression/block_codec.h"
#include "transform.h"

#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>

extern "C" {
#include <cpa_dc.h>
#include <icp_sal_poll.h>
#include <icp_sal_user.h>
#include <qae_mem.h>
}

namespace mooncake::compression {
namespace {
void Check(CpaStatus status, const char* operation) {
    if (status != CPA_STATUS_SUCCESS) throw std::runtime_error(operation);
}

struct Dma {
    void* ptr{};
    void Allocate(size_t bytes, int node) {
        ptr = qaeMemAllocNUMA(bytes, node, 64);
        if (!ptr) throw std::bad_alloc();
    }
    ~Dma() {
        if (ptr) qaeMemFreeNUMA(&ptr);
    }
};

struct Slot {
    Dma source, dest, source_meta, dest_meta;
    CpaFlatBuffer src{}, dst{};
    CpaBufferList from{}, to{};
    CpaDcOpData options{};
    CpaDcRqResults result{};
    std::atomic<int> completion{};
};

struct Session {
    static constexpr size_t capacity = 65536;
    CpaInstanceHandle instance{};
    bool started{}, initialized{}, quarantined{};
    Dma session;
    std::array<Slot, kMaxQatDepth> slots;

    void Init(CpaInstanceHandle handle) {
        instance = handle;
        CpaInstanceInfo2 info{};
        Check(cpaDcInstanceGetInfo2(instance, &info),
              "QAT instance info failed");
        Check(cpaDcSetAddressTranslation(instance, qaeVirtToPhysNUMA),
              "QAT DMA mapping failed");
        Check(cpaDcStartInstance(instance, 0, nullptr),
              "QAT instance start failed");
        started = true;
        CpaDcSessionSetupData setup{};
        setup.compLevel = CPA_DC_L1;
        setup.compType = CPA_DC_DEFLATE;
        CpaDcInstanceCapabilities caps{};
        Check(cpaDcQueryCapabilities(instance, &caps),
              "QAT capability query failed");
        Cpa16U intermediate_count{};
        if (caps.dynamicHuffman && caps.dynamicHuffmanBufferReq)
            Check(cpaDcGetNumIntermediateBuffers(instance, &intermediate_count),
                  "QAT intermediate buffer query failed");
        setup.huffType = caps.dynamicHuffman && intermediate_count == 0
                             ? CPA_DC_HT_FULL_DYNAMIC
                             : CPA_DC_HT_STATIC;
        setup.sessDirection = CPA_DC_DIR_COMBINED;
        setup.sessState = CPA_DC_STATELESS;
        setup.checksum = CPA_DC_CRC32;
        setup.windowSize = CPA_DC_WINSIZE_32K;
        Cpa32U bytes{}, context{}, meta{};
        Check(cpaDcGetSessionSize(instance, &setup, &bytes, &context),
              "QAT session size failed");
        Check(cpaDcBufferListGetMetaSize(instance, 1, &meta),
              "QAT metadata size failed");
        session.Allocate(bytes, info.nodeAffinity);
        for (auto& slot : std::span(slots).first(QatDepth())) {
            slot.source.Allocate(capacity, info.nodeAffinity);
            slot.dest.Allocate(capacity, info.nodeAffinity);
            if (meta) {
                slot.source_meta.Allocate(meta, info.nodeAffinity);
                slot.dest_meta.Allocate(meta, info.nodeAffinity);
            }
            slot.src.pData = static_cast<Cpa8U*>(slot.source.ptr);
            slot.dst.pData = static_cast<Cpa8U*>(slot.dest.ptr);
            slot.from.numBuffers = slot.to.numBuffers = 1;
            slot.from.pBuffers = &slot.src;
            slot.to.pBuffers = &slot.dst;
            slot.from.pPrivateMetaData = slot.source_meta.ptr;
            slot.to.pPrivateMetaData = slot.dest_meta.ptr;
        }
        Check(cpaDcInitSession(instance, session.ptr, &setup, nullptr,
                               [](void* tag, CpaStatus status) {
                                   static_cast<std::atomic<int>*>(tag)->store(
                                       status);
                               }),
              "QAT session initialization failed");
        initialized = true;
    }

    ~Session() {
        if (initialized) cpaDcRemoveSession(instance, session.ptr);
        if (started) cpaDcStopInstance(instance);
    }
};

size_t Setting(const char* name, size_t maximum) {
    const char* text = std::getenv(name);
    if (!text) return 1;
    const char* end = text + std::strlen(text);
    size_t value{};
    const auto parsed = std::from_chars(text, end, value);
    if (parsed.ec != std::errc{} || parsed.ptr != end || value < 1 ||
        value > maximum)
        throw std::invalid_argument(name);
    return value;
}

struct Service {
    bool quarantined{};
    Service() {
        const char* section = std::getenv("MC_QAT_PROCESS_SECTION");
        Check(icp_sal_userStartMultiProcess(
                  section && *section ? section : "SHIM", CPA_FALSE),
              "QAT service unavailable");
    }
    ~Service() {
        if (!quarantined) icp_sal_userStop();
    }
};

class Pool {
    Service service;
    std::mutex mutex;
    std::condition_variable ready;
    std::vector<std::unique_ptr<Session>> idle;
    size_t healthy{};

   public:
    Pool() {
        Cpa16U available{};
        Check(cpaDcGetNumInstances(&available), "QAT instance query failed");
        if (!available) throw std::runtime_error("no QAT DC instance");
        healthy = Setting("MC_QAT_NUM_INSTANCES", available);
        std::vector<CpaInstanceHandle> handles(healthy);
        Check(cpaDcGetInstances(healthy, handles.data()),
              "QAT instance discovery failed");
        idle.reserve(healthy);
        for (auto handle : handles) {
            auto session = std::make_unique<Session>();
            session->Init(handle);
            idle.push_back(std::move(session));
        }
    }

    struct Lease {
        Pool& pool;
        std::unique_ptr<Session> session;
        ~Lease() {
            std::lock_guard lock(pool.mutex);
            if (session->quarantined) {
                pool.service.quarantined = true;
                session.release();
                --pool.healthy;
                pool.ready.notify_all();
            } else {
                pool.idle.push_back(std::move(session));
                pool.ready.notify_one();
            }
        }
    };

    Lease Acquire() {
        std::unique_lock lock(mutex);
        ready.wait(lock, [&] { return !idle.empty() || !healthy; });
        if (!healthy) throw std::runtime_error("QAT unavailable until restart");
        auto session = std::move(idle.back());
        idle.pop_back();
        return {*this, std::move(session)};
    }
};
}  // namespace

size_t QatDepth() {
    static const size_t depth = Setting("MC_QAT_QUEUE_DEPTH", kMaxQatDepth);
    return depth;
}

void QatTransform(std::span<CodecBlock> blocks, std::string* encoded) {
    const bool compress = encoded != nullptr;
    static Pool pool;
    auto lease = pool.Acquire();
    auto& engine = lease.session;
    if (blocks.size() > QatDepth())
        throw std::length_error("QAT batch too large");
    for (const auto& block : blocks) {
        if (block.input.size() > Session::capacity ||
            block.capacity > Session::capacity)
            throw std::length_error("QAT block too large");
    }
    constexpr int pending = 9999;
    auto submit = compress ? cpaDcCompressData2 : cpaDcDecompressData2;
    size_t accepted = 0;
    CpaStatus status = CPA_STATUS_SUCCESS;
    for (; accepted < blocks.size(); ++accepted) {
        const auto& block = blocks[accepted];
        if (block.raw) continue;
        auto& slot = engine->slots[accepted];
        std::memcpy(slot.source.ptr, block.input.data(), block.input.size());
        slot.src.dataLenInBytes = block.input.size();
        slot.dst.dataLenInBytes = compress ? Session::capacity : block.capacity;
        slot.options.flushFlag = CPA_DC_FLUSH_FINAL;
        slot.options.compressAndVerify = compress ? CPA_TRUE : CPA_FALSE;
        slot.result = {};
        slot.completion.store(pending);
        status =
            submit(engine->instance, engine->session.ptr, &slot.from, &slot.to,
                   &slot.options, &slot.result, &slot.completion);
        if (status != CPA_STATUS_SUCCESS) break;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    for (size_t index = 0; index < accepted; ++index) {
        if (blocks[index].raw) continue;
        while (engine->slots[index].completion.load() == pending) {
            const auto poll = icp_sal_DcPollInstance(engine->instance, 0);
            const bool failed =
                poll != CPA_STATUS_SUCCESS && poll != CPA_STATUS_RETRY;
            if (failed || (engine->slots[index].completion.load() == pending &&
                           std::chrono::steady_clock::now() >= deadline)) {
                // In-flight DMA and callback tags must stay valid until process
                // exit.
                engine->quarantined = true;
                throw std::runtime_error(
                    failed ? "QAT polling failed; restart required"
                           : "QAT completion timed out; restart required");
            }
            std::this_thread::yield();
        }
    }
    Check(status, "QAT submission failed");
    for (size_t index = 0; index < blocks.size(); ++index) {
        auto& block = blocks[index];
        if (block.raw) {
            block.input.copy(block.destination, block.capacity);
            continue;
        }
        auto& slot = engine->slots[index];
        Check(slot.completion.load(), "QAT completion failed");
        const auto& result = slot.result;
        if (result.status != CPA_DC_OK ||
            result.consumed != block.input.size() ||
            result.produced > slot.dst.dataLenInBytes ||
            (!compress &&
             (!result.endOfLastBlock || result.produced != block.capacity)))
            throw std::runtime_error("QAT invalid DEFLATE result");
        block.checksum = result.checksum;
        block.produced = result.produced;
        if (!compress)
            std::memcpy(block.destination, slot.dest.ptr, block.produced);
        else if (block.produced >= block.input.size())
            encoded->append(block.input);
        else
            encoded->append(static_cast<const char*>(slot.dest.ptr),
                            block.produced);
    }
}
}  // namespace mooncake::compression
