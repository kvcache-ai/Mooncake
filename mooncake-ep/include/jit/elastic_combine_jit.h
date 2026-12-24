#pragma once

#include <cuda_runtime.h>

#include <cstdint>

namespace mooncake {

enum class ElasticTransportBackend : uint8_t;

namespace jit {

// args points to the elastic::CombineKernelArgs<Ops> of the given backend.
void launch_elastic_combine_jit(ElasticTransportBackend backend, int num_warps,
                                int num_sms, int num_scaleup_ranks, int hidden,
                                int num_max_tokens_per_rank, int num_experts,
                                int num_topk, bool expanded, int smem_bytes,
                                const void* args, cudaStream_t stream);

}  // namespace jit
}  // namespace mooncake
