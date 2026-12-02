// Compiled on the target Ascend host with bisheng; GVA reads run on AICore.
#include <cstdint>
#include "kernel_operator.h"
#include "smem_shm_aicore_base_api.h"

template <typename Id>
__aicore__ inline void Gather(GM_ADDR ids_addr, GM_ADDR meta_addr,
                              GM_ADDR out_addr, uint64_t count, uint32_t heads,
                              uint32_t width, uint64_t id0, uint64_t id1,
                              uint64_t out0, uint64_t out1, uint32_t blocks) {
    __gm__ Id* ids = reinterpret_cast<__gm__ Id*>(ids_addr);
    __gm__ int64_t* meta = reinterpret_cast<__gm__ int64_t*>(meta_addr);
    __gm__ uint8_t* out = reinterpret_cast<__gm__ uint8_t*>(out_addr);
    AscendC::TPipe pipe;
    AscendC::TQue<AscendC::TPosition::VECIN, 1> queue;
    pipe.InitBuffer(queue, 1, 8192);
    auto row = queue.AllocTensor<uint8_t>();
    __ubuf__ uint8_t* bytes =
        reinterpret_cast<__ubuf__ uint8_t*>(row.address_.bufferAddr);
    for (uint64_t index = AscendC::GetBlockIdx(); index < count;
         index += blocks) {
        const uint32_t column = index % heads;
        const int64_t id = ids[index / heads * id0 + column * id1];
        if (id == -1) continue;
        const int64_t offset = meta[2 * heads + column];
        const int64_t rows = meta[heads + column];
        if (id < offset || id - offset >= rows) {
            ASCENDC_ASSERT(false, "Engram row ID out of bounds");
            continue;
        }
        const uint64_t address = static_cast<uint64_t>(meta[column]) +
                                 static_cast<uint64_t>(id - offset) * width;
        smem_shm_copy_gm2ub(bytes, reinterpret_cast<__gm__ uint8_t*>(address),
                            width);
        AscendC::SetFlag<AscendC::HardEvent::MTE2_MTE3>(EVENT_ID0);
        AscendC::WaitFlag<AscendC::HardEvent::MTE2_MTE3>(EVENT_ID0);
        smem_shm_copy_ub2gm(out + index / heads * out0 + column * out1, bytes,
                            width);
        AscendC::SetFlag<AscendC::HardEvent::MTE3_MTE2>(EVENT_ID1);
        AscendC::WaitFlag<AscendC::HardEvent::MTE3_MTE2>(EVENT_ID1);
    }
    queue.FreeTensor(row);
}

extern "C" __global__ __aicore__ void engram_gva_gather32(
    GM_ADDR ids, GM_ADDR meta, GM_ADDR out, uint64_t count, uint32_t heads,
    uint32_t width, uint64_t id0, uint64_t id1, uint64_t out0, uint64_t out1,
    uint32_t blocks) {
    Gather<int32_t>(ids, meta, out, count, heads, width, id0, id1, out0, out1,
                    blocks);
}

extern "C" __global__ __aicore__ void engram_gva_gather64(
    GM_ADDR ids, GM_ADDR meta, GM_ADDR out, uint64_t count, uint32_t heads,
    uint32_t width, uint64_t id0, uint64_t id1, uint64_t out0, uint64_t out1,
    uint32_t blocks) {
    Gather<int64_t>(ids, meta, out, count, heads, width, id0, id1, out0, out1,
                    blocks);
}

extern "C" int mooncake_engram_gva_lookup(uint64_t ids, uint64_t meta,
                                          uint64_t out, uint64_t count,
                                          uint32_t heads, uint32_t width,
                                          uint64_t id0, uint64_t id1,
                                          uint64_t out0, uint64_t out1,
                                          uint32_t is64, void* stream) {
    if (!ids || !meta || !out || !count || !heads || !width || !stream)
        return -1;
    const uint32_t blocks = count < 4096 ? count : 4096;
    if (is64) {
        engram_gva_gather64<<<blocks, nullptr, stream>>>(
            reinterpret_cast<GM_ADDR>(ids), reinterpret_cast<GM_ADDR>(meta),
            reinterpret_cast<GM_ADDR>(out), count, heads, width, id0, id1, out0,
            out1, blocks);
    } else {
        engram_gva_gather32<<<blocks, nullptr, stream>>>(
            reinterpret_cast<GM_ADDR>(ids), reinterpret_cast<GM_ADDR>(meta),
            reinterpret_cast<GM_ADDR>(out), count, heads, width, id0, id1, out0,
            out1, blocks);
    }
    return 0;
}
