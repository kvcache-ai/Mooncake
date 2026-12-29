#!/usr/bin/env python3
"""Run with torchrun to check weighted expanded dispatch/combine."""

import os

import torch
import torch.distributed as dist

from mooncake.mooncake_elastic_buffer import ElasticBuffer

# Intel GPUs run the same checks through torch.xpu and the xccl backend.
DEVICE = "xpu" if hasattr(torch, "xpu") and torch.xpu.is_available() else "cuda"


def main():
    local_rank = int(os.environ["LOCAL_RANK"])
    getattr(torch, DEVICE).set_device(local_rank)
    dist.init_process_group(dist.get_default_backend_for_device(DEVICE))
    rank = dist.get_rank()
    world = dist.get_world_size()
    n_experts = int(os.environ.get("MOONCAKE_TEST_EXPERTS", 8 * world))
    topk = int(os.environ.get("MOONCAKE_TEST_TOPK", 4))
    hidden = int(os.environ.get("MOONCAKE_TEST_HIDDEN", 256))
    alignment = int(os.environ.get("MOONCAKE_TEST_ALIGNMENT", 1))
    assert n_experts % world == 0
    local_experts = n_experts // world
    assert topk <= local_experts
    buffer = ElasticBuffer(
        dist.group.WORLD,
        num_max_tokens_per_rank=32,
        hidden=hidden,
        num_topk=topk,
        allow_multiple_reduction=True,
        explicitly_destroy=True,
    )
    for mode in ("random", "local", "concentrated"):
        for asynchronous in (False, True):
            torch.manual_seed(1000 + rank)
            x = torch.randn(13, hidden, dtype=torch.bfloat16, device=DEVICE)
            if mode == "random":
                ids = torch.stack(
                    [
                        torch.randperm(n_experts, device=DEVICE)[:topk]
                        for _ in range(x.size(0))
                    ]
                )
            else:
                first = rank * local_experts if mode == "local" else 0
                ids = (
                    torch.arange(first, first + topk, device=DEVICE)
                    .expand(x.size(0), -1)
                    .contiguous()
                )
            weights = torch.rand(x.size(0), topk, device=DEVICE)
            received, _, recv_weights, handle, _ = buffer.dispatch(
                x,
                topk_idx=ids,
                topk_weights=weights,
                num_experts=n_experts,
                do_expand=True,
                do_cpu_sync=True,
                expert_alignment=alignment,
            )
            counts = handle.num_recv_tokens_per_expert_list
            expert_out = torch.zeros_like(received)
            offset = 0
            for local_id, count in enumerate(counts):
                end = offset + count
                factor = rank * local_experts + local_id + 1
                expert_out[offset:end] = (
                    received[offset:end].float()
                    * factor
                    * recv_weights[offset:end, None]
                ).to(torch.bfloat16)
                offset = ((end + alignment - 1) // alignment) * alignment
            out, _, event = buffer.combine(
                expert_out, handle, async_with_compute_stream=asynchronous
            )
            if asynchronous:
                event.current_stream_wait()
            expected = x.float() * ((ids.float() + 1) * weights).sum(
                dim=1, keepdim=True
            )
            torch.testing.assert_close(out.float(), expected, rtol=0.04, atol=0.1)
            print(
                f"EXPANDED_COMBINE_OK rank={rank} mode={mode} "
                f"async={asynchronous} alignment={alignment}",
                flush=True,
            )
    dist.barrier()
    buffer.destroy()
    dist.destroy_process_group()


if __name__ == "__main__":
    main()
