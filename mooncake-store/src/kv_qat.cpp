#include "kv_block_codec.h"

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <thread>

extern "C" {
#include <cpa_dc.h>
#include <icp_sal_poll.h>
#include <icp_sal_user.h>
#include <qae_mem.h>
}

namespace mooncake::kv {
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

struct Session {
    static constexpr size_t capacity = 65536;
    CpaInstanceHandle instance{};
    bool service{}, started{}, initialized{};
    Dma session, source, dest, source_meta, dest_meta;
    std::mutex mutex;

    void Init() {
        const char* section = std::getenv("MC_QAT_PROCESS_SECTION");
        Check(icp_sal_userStartMultiProcess(
                  section && *section ? section : "SHIM", CPA_FALSE),
              "QAT service unavailable");
        service = true;
        Check(cpaDcGetInstances(1, &instance), "no QAT DC instance");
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
        source.Allocate(capacity, info.nodeAffinity);
        dest.Allocate(capacity, info.nodeAffinity);
        if (meta) {
            source_meta.Allocate(meta, info.nodeAffinity);
            dest_meta.Allocate(meta, info.nodeAffinity);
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
        if (service) icp_sal_userStop();
    }
};
}  // namespace

std::string QatTransform(std::string_view input, size_t limit, bool compress) {
    static const auto engine = [] {
        auto state = std::make_unique<Session>();
        state->Init();
        return state;
    }();
    std::lock_guard lock(engine->mutex);
    if (input.size() > Session::capacity || limit > Session::capacity)
        throw std::length_error("QAT block too large");
    std::memcpy(engine->source.ptr, input.data(), input.size());
    CpaFlatBuffer src{}, dst{};
    src.pData = static_cast<Cpa8U*>(engine->source.ptr);
    src.dataLenInBytes = input.size();
    dst.pData = static_cast<Cpa8U*>(engine->dest.ptr);
    dst.dataLenInBytes = compress ? Session::capacity : limit;
    CpaBufferList from{}, to{};
    from.numBuffers = to.numBuffers = 1;
    from.pBuffers = &src;
    to.pBuffers = &dst;
    from.pPrivateMetaData = engine->source_meta.ptr;
    to.pPrivateMetaData = engine->dest_meta.ptr;
    CpaDcOpData options{};
    options.flushFlag = CPA_DC_FLUSH_FINAL;
    options.compressAndVerify = compress ? CPA_TRUE : CPA_FALSE;
    CpaDcRqResults result{};
    constexpr int pending = 9999;
    std::atomic<int> completion{pending};
    auto submit = compress ? cpaDcCompressData2 : cpaDcDecompressData2;
    Check(submit(engine->instance, engine->session.ptr, &from, &to, &options,
                 &result, &completion),
          "QAT submission failed");
    while (completion.load() == pending) {
        icp_sal_DcPollInstance(engine->instance, 0);
        std::this_thread::yield();
    }
    Check(completion.load(), "QAT completion failed");
    if (result.status != CPA_DC_OK || result.consumed != input.size() ||
        result.produced > dst.dataLenInBytes ||
        (!compress && (!result.endOfLastBlock || result.produced != limit)))
        throw std::runtime_error("QAT invalid DEFLATE result");
    return {static_cast<const char*>(engine->dest.ptr), result.produced};
}
}  // namespace mooncake::kv
