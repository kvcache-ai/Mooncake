#pragma once

#include <cuda_runtime.h>

#include <cstdint>

namespace mooncake {

enum class ElasticTransportBackend : uint8_t;

namespace jit {

// args points to the elastic::DispatchKernelArgs<Ops> of the given backend.
void launch_elastic_dispatch_jit(ElasticTransportBackend backend,
                                 bool is_scaleup_nvlink,
                                 bool reuse_slot_indices, int num_notify_warps,
                                 int num_dispatch_warps, int num_sms,
                                 int num_scaleup_ranks, int num_hidden_bytes,
                                 int num_sf_packs, int num_max_tokens_per_rank,
                                 int num_experts, int num_topk, int smem_bytes,
                                 const void* args, cudaStream_t stream);

}  // namespace jit
}  // namespace mooncake
