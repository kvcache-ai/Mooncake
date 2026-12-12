#include "engram_local_cuda.h"

#include <cstdio>

namespace {
template <typename Id, typename Vec>
__global__ void gather(const EngramLocalTable* __restrict__ tables,
                       const Id* __restrict__ ids, uint8_t* __restrict__ output,
                       size_t total_rows, size_t heads, unsigned head_shift,
                       size_t width, size_t its, size_t id_head_stride,
                       size_t ots, size_t ohs, unsigned group_shift) {
    const unsigned group_size = 1u << group_shift;
    const unsigned lane = threadIdx.x & (group_size - 1u);
    const unsigned row_in_block = threadIdx.x >> group_shift;
    const unsigned rows_per_block = blockDim.x >> group_shift;
    const size_t row_stride = static_cast<size_t>(gridDim.x) * rows_per_block;
    const size_t vec_width = width / sizeof(Vec);
    const bool heads_pow2 = (heads & (heads - 1)) == 0;

    for (size_t row =
             static_cast<size_t>(blockIdx.x) * rows_per_block + row_in_block;
         row < total_rows; row += row_stride) {
        size_t token;
        size_t head;
        if (heads_pow2) {
            token = row >> head_shift;
            head = row & (heads - 1);
        } else if (row <= 0xffffffffu && heads <= 0xffffffffu) {
            const uint32_t row32 = static_cast<uint32_t>(row);
            const uint32_t heads32 = static_cast<uint32_t>(heads);
            const uint32_t tok32 = row32 / heads32;
            token = tok32;
            head = row32 - tok32 * heads32;
        } else {
            token = row / heads;
            head = row - token * heads;
        }

        const auto table = tables[head];
        const int64_t id = ids[token * its + head * id_head_stride];
        if (id == -1) continue;
        if (id < table.offset || id - table.offset >= table.count) {
            if (lane == 0) printf("Mooncake Engram row ID out of bounds\n");
            asm volatile("trap;");
            return;
        }

        const uint8_t* __restrict__ source =
            table.rows + static_cast<size_t>(id - table.offset) * width;
        uint8_t* __restrict__ destination = output + token * ots + head * ohs;

        if constexpr (sizeof(Vec) > 1) {
            if ((reinterpret_cast<uintptr_t>(source) & (sizeof(Vec) - 1)) !=
                0) {
                for (size_t byte = lane; byte < width; byte += group_size)
                    destination[byte] = source[byte];
                continue;
            }
        }

        const auto* __restrict__ src_vec = reinterpret_cast<const Vec*>(source);
        auto* __restrict__ dst_vec = reinterpret_cast<Vec*>(destination);
        for (size_t i = lane; i < vec_width; i += group_size)
            dst_vec[i] = src_vec[i];
    }
}

template <typename Id, typename Vec>
cudaError_t launch_gather(const EngramLocalTable* tables, const void* ids,
                          uint8_t* output, size_t tokens, size_t heads,
                          unsigned head_shift, size_t width, size_t its,
                          size_t id_head_stride, size_t ots, size_t ohs,
                          cudaStream_t stream) {
    const size_t total_rows = tokens * heads;
    const size_t vec_width = width / sizeof(Vec);
    unsigned group_shift = 5;
    while (group_shift < 8 && (size_t{2} << group_shift) <= vec_width)
        ++group_shift;

    unsigned block_threads = 1u << group_shift;
    while (block_threads < 256u &&
           total_rows / ((block_threads * 2u) >> group_shift) >= 256u) {
        block_threads *= 2u;
    }

    const size_t rows_per_block = block_threads >> group_shift;
    const size_t blocks = (total_rows - 1) / rows_per_block + 1;
    const unsigned grid_blocks =
        static_cast<unsigned>(blocks < 65535 ? blocks : 65535);

    gather<Id, Vec><<<grid_blocks, block_threads, 0, stream>>>(
        tables, static_cast<const Id*>(ids), output, total_rows, heads,
        head_shift, width, its, id_head_stride, ots, ohs, group_shift);
    return cudaGetLastError();
}

template <typename Id>
cudaError_t dispatch_vec(const EngramLocalTable* tables, const void* ids,
                         uint8_t* output, size_t tokens, size_t heads,
                         unsigned head_shift, size_t width, size_t its,
                         size_t id_head_stride, size_t ots, size_t ohs,
                         cudaStream_t stream) {
    const size_t align_mask = reinterpret_cast<uintptr_t>(output) | width |
                              (tokens > 1 ? ots : 0) | (heads > 1 ? ohs : 0);
    if ((align_mask & 15) == 0)
        return launch_gather<Id, uint4>(tables, ids, output, tokens, heads,
                                        head_shift, width, its, id_head_stride,
                                        ots, ohs, stream);
    if ((align_mask & 7) == 0)
        return launch_gather<Id, uint2>(tables, ids, output, tokens, heads,
                                        head_shift, width, its, id_head_stride,
                                        ots, ohs, stream);
    if ((align_mask & 3) == 0)
        return launch_gather<Id, uint32_t>(tables, ids, output, tokens, heads,
                                           head_shift, width, its,
                                           id_head_stride, ots, ohs, stream);
    return launch_gather<Id, uint8_t>(tables, ids, output, tokens, heads,
                                      head_shift, width, its, id_head_stride,
                                      ots, ohs, stream);
}
}  // namespace

cudaError_t engram_local_gather(const EngramLocalTable* tables, const void* ids,
                                bool ids_int64, uint8_t* output, size_t tokens,
                                size_t heads, size_t width, size_t its,
                                size_t id_head_stride, size_t ots, size_t ohs,
                                cudaStream_t stream) {
    if (!tokens || !heads || !width) return cudaSuccess;
    unsigned head_shift = 0;
    if ((heads & (heads - 1)) == 0) {
        size_t h = heads;
        while (h > 1) {
            h >>= 1;
            ++head_shift;
        }
    }
    if (ids_int64)
        return dispatch_vec<int64_t>(tables, ids, output, tokens, heads,
                                     head_shift, width, its, id_head_stride,
                                     ots, ohs, stream);
    return dispatch_vec<int32_t>(tables, ids, output, tokens, heads, head_shift,
                                 width, its, id_head_stride, ots, ohs, stream);
}
