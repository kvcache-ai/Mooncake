# Copyright 2026 KVCache.AI

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import importlib.util
import inspect
import subprocess
import sys
import threading
import types
from unittest.mock import Mock

import pytest
import torch
import torch.distributed as dist

import mooncake.mooncake_elastic_buffer as elastic_buffer_module
import mooncake.mooncake_ep_buffer as ep_buffer_module
from mooncake.mooncake_ep_buffer import Buffer as LegacyBuffer
from mooncake.mooncake_elastic_buffer import (
    ElasticBuffer,
    RecoveryOption,
    _bootstrap_collective_device,
    _requested_transport,
    _requested_xpu_transport,
    _resolve_nccl_membership_masks,
    _resolve_transport_consensus,
    _select_transport,
    _select_transport_for_group,
)


def test_legacy_buffer_requires_explicit_size() -> None:
    parameter = inspect.signature(LegacyBuffer).parameters["num_ep_buffer_bytes"]
    assert parameter.default is inspect.Parameter.empty


@pytest.mark.parametrize(
    ("rank", "num_ranks", "num_buffer_bytes", "expected_error"),
    [
        (-1, 1, 4096, "invalid EP rank or world size"),
        (1, 1, 4096, "invalid EP rank or world size"),
        (0, 0, 4096, "invalid EP rank or world size"),
        # One past CUDA's MAX_QP_COUNT; XPU allows more ranks.
        (0, 257, 4096, "invalid EP rank or world size"),
        (0, 1 << 16, 4096, "invalid EP rank or world size"),
        (0, 1, -1, "EP buffer size must be positive"),
        (0, 1, 0, "EP buffer size must be positive"),
    ],
)
def test_legacy_buffer_rejects_invalid_constructor_arguments(
    rank: int, num_ranks: int, num_buffer_bytes: int, expected_error: str
) -> None:
    if importlib.util.find_spec("mooncake._ep") is None:
        pytest.skip("requires Mooncake EP native extension")
    if num_ranks == 257:
        from mooncake import _ep

        if _ep.DEVICE_TYPE == "xpu":
            pytest.skip("257 ranks is within the XPU limit")

    script = f"""
from mooncake._ep import Buffer
try:
    Buffer({rank}, {num_ranks}, {num_buffer_bytes})
except ValueError as error:
    if str(error) == {expected_error!r}:
        raise SystemExit(0)
    raise SystemExit(2)
raise SystemExit(1)
"""
    result = subprocess.run([sys.executable, "-c", script], check=False, timeout=30)
    assert result.returncode == 0


def test_public_constructor_defaults_are_backward_compatible() -> None:
    parameters = inspect.signature(ElasticBuffer).parameters
    assert parameters["transport"].default == "auto"
    assert parameters["explicitly_destroy"].default is False


@pytest.mark.parametrize(
    ("num_ranks", "num_rdma_ranks", "num_nvlink_ranks"),
    [
        (2, 1, 2),
        (8, 1, 8),
        (8, 2, 4),
        (16, 2, 8),
        (16, 4, 4),
    ],
)
def test_auto_prefers_nccl_for_compiled_topologies(
    num_ranks: int, num_rdma_ranks: int, num_nvlink_ranks: int
) -> None:
    assert (
        _select_transport(
            "auto",
            True,
            num_ranks,
            num_rdma_ranks,
            num_nvlink_ranks,
            True,
        )
        == "nccl"
    )


@pytest.mark.parametrize(
    ("nccl_available", "num_ranks", "num_rdma_ranks", "num_nvlink_ranks"),
    [
        (False, 8, 1, 8),
        (True, 1, 1, 1),
        (True, 4, 1, 4),
        (True, 32, 4, 8),
        (True, 10, 2, 4),
    ],
)
def test_auto_falls_back_to_ibgda_when_nccl_cannot_run(
    nccl_available: bool,
    num_ranks: int,
    num_rdma_ranks: int,
    num_nvlink_ranks: int,
) -> None:
    assert (
        _select_transport(
            "auto",
            nccl_available,
            num_ranks,
            num_rdma_ranks,
            num_nvlink_ranks,
            True,
        )
        == "ibgda"
    )


@pytest.mark.parametrize("requested", ["ibgda", "nccl"])
def test_explicit_transport_is_never_rewritten(requested: str) -> None:
    assert _select_transport(requested, False, 4, 1, 4, True) == requested


def test_auto_falls_back_without_required_hybrid_mode() -> None:
    assert _select_transport("auto", True, 8, 2, 4, False) == "ibgda"


def test_torchrun_local_world_size_drives_topology(monkeypatch) -> None:
    class Group:
        @staticmethod
        def size() -> int:
            return 16

    monkeypatch.delenv("MOONCAKE_EP_NUM_LOCAL_RANKS", raising=False)
    monkeypatch.setenv("LOCAL_WORLD_SIZE", "4")
    assert ElasticBuffer._calculate_physical_domain_size(Group()) == (4, 4)


@pytest.mark.parametrize(
    ("device_type", "ranks_per_node", "local_world_size", "reserves_room"),
    [
        ("xpu", "4", "8", True),  # MC_EP_RANKS_PER_NODE splits the ranks
        ("xpu", None, "4", True),  # torchrun across nodes
        ("xpu", None, "8", False),  # one node
        ("xpu", "8", "4", False),  # MC_EP_RANKS_PER_NODE takes precedence
        ("cuda", "4", "4", False),  # CUDA needs no room for flat RDMA
    ],
)
def test_buffer_size_hint_reserves_room_for_ranks_on_other_nodes(
    monkeypatch,
    device_type: str,
    ranks_per_node: str | None,
    local_world_size: str,
    reserves_room: bool,
) -> None:
    class Group:
        @staticmethod
        def size() -> int:
            return 8

    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: device_type)
    monkeypatch.delenv("MOONCAKE_EP_NUM_LOCAL_RANKS", raising=False)
    monkeypatch.setenv("LOCAL_WORLD_SIZE", local_world_size)
    if ranks_per_node is None:
        monkeypatch.delenv("MC_EP_RANKS_PER_NODE", raising=False)
    else:
        monkeypatch.setenv("MC_EP_RANKS_PER_NODE", ranks_per_node)

    def hint(allow_hybrid_mode: bool) -> int:
        return ElasticBuffer.get_buffer_size_hint(
            Group(), 128, 1024, num_topk=8, allow_hybrid_mode=allow_hybrid_mode
        )

    assert (hint(False) == hint(True)) == reserves_room
    assert hint(False) <= hint(True)


def test_buffer_size_hint_exact_layout_bounds_and_parity(monkeypatch) -> None:
    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: "cuda")
    prefix = (
        ElasticBuffer._workspace_num_bytes() + ElasticBuffer._atomic_scratch_num_bytes()
    )

    native_calc = None
    if importlib.util.find_spec("mooncake._ep") is not None:
        from mooncake import _ep

        if getattr(_ep, "DEVICE_TYPE", None) == "cuda" and hasattr(
            _ep, "calculate_elastic_buffer_size"
        ):
            native_calc = _ep.calculate_elastic_buffer_size

    def py_hint(
        num_ranks: int,
        max_tokens: int,
        hidden: int,
        num_topk: int,
        use_fp8: bool,
        allow_hybrid: bool,
        allow_mult: bool,
    ) -> int:
        # Exercise the pure-Python fallback even when native _ep is installed.
        with monkeypatch.context() as ctx:
            ctx.setitem(sys.modules, "mooncake.ep", types.ModuleType("mooncake.ep"))
            return ElasticBuffer.get_buffer_size_hint(
                num_ranks,
                max_tokens,
                hidden,
                num_topk=num_topk,
                use_fp8_dispatch=use_fp8,
                allow_hybrid_mode=allow_hybrid,
                allow_multiple_reduction=allow_mult,
            )

    # Zero-rank / zero-token cases return only the fixed workspace + scratch prefix.
    for args in [
        (0, 128, 7168, 8, False, True, True),
        (8, 0, 7168, 8, True, True, False),
    ]:
        got = py_hint(*args)
        assert got == prefix
        if native_calc is not None:
            assert native_calc(*args) == got

    # Strict hybrid > direct invariant for R > 1, M > 0 and native/Python parity.
    for num_ranks in (1, 2, 8, 16, 64):
        for max_tokens in (1, 128, 1280, 1281):
            for hidden in (0, 1024, 7168):
                for num_topk in (0, 1, 8):
                    for use_fp8 in (False, True):
                        for allow_mult in (True, False):
                            direct = py_hint(
                                num_ranks,
                                max_tokens,
                                hidden,
                                num_topk,
                                use_fp8,
                                False,
                                allow_mult,
                            )
                            hybrid = py_hint(
                                num_ranks,
                                max_tokens,
                                hidden,
                                num_topk,
                                use_fp8,
                                True,
                                allow_mult,
                            )
                            if num_ranks > 1:
                                assert direct < hybrid
                            else:
                                assert direct == hybrid
                            if native_calc is not None:
                                assert (
                                    native_calc(
                                        num_ranks,
                                        max_tokens,
                                        hidden,
                                        num_topk,
                                        use_fp8,
                                        False,
                                        allow_mult,
                                    )
                                    == direct
                                )
                                assert (
                                    native_calc(
                                        num_ranks,
                                        max_tokens,
                                        hidden,
                                        num_topk,
                                        use_fp8,
                                        True,
                                        allow_mult,
                                    )
                                    == hybrid
                                )

    # Small-M FP8 hybrid combine transfers nv_bfloat16 and pads scale-out
    # channels to C * ceil(M / C); verify the hint covers that high-water mark.
    small_m_fp8 = py_hint(16, 1, 7168, 1, True, True, True)
    combine_slot = ((7168 * 2 + 31) // 32) * 32 + ((8 * 1 + 31) // 32) * 32
    # Example topology: SO=2, SU=8, C=192 channels (24 SMs * 8 ch/SM).
    needed_small_m = prefix + ((1 * 2 + 1) * 1 + 2 * 192) * combine_slot
    assert small_m_fp8 >= needed_small_m

    # Realistic MoE decode/prefill shape stays tightly bounded vs old heuristic.
    prefill_8g = py_hint(8, 512, 7168, 8, False, True, True)
    assert prefill_8g < 300 * 1024 * 1024


def test_environment_can_roll_auto_mode_back_to_ibgda(monkeypatch) -> None:
    monkeypatch.setenv("MOONCAKE_EP_TRANSPORT", "IBGDA")
    assert _requested_transport("auto") == "ibgda"
    assert _requested_transport("nccl") == "nccl"


def test_invalid_transport_is_rejected(monkeypatch) -> None:
    monkeypatch.setenv("MOONCAKE_EP_TRANSPORT", "tcp")
    with pytest.raises(ValueError, match="transport must be one of"):
        _requested_transport("auto")


@pytest.mark.parametrize("backend_name", ["gloo", "mooncake-cpu"])
def test_group_transport_selection_uses_every_rank_capability(
    monkeypatch, backend_name: str
) -> None:
    class Group:
        @staticmethod
        def size() -> int:
            return 2

    test_group = Group()
    monkeypatch.setattr(dist, "get_backend", lambda _: backend_name)

    def fake_all_gather(gathered_states, local_state, group=None) -> None:
        assert group is test_group
        assert local_state.device.type == "cpu"
        for state in gathered_states:
            state.copy_(local_state)
        # Simulate rank 1 having the same request but no usable NCCL backend.
        gathered_states[1][1] = 0

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    assert (
        _select_transport_for_group(test_group, "auto", True, 2, 1, 2, True) == "ibgda"
    )


@pytest.mark.parametrize("rank_world_sizes", [[2, 2, 8, 8, 8, 8, 8, 8], [8, 8]])
def test_nccl_consensus_rejects_changed_world_size_on_every_rank(
    monkeypatch, rank_world_sizes: list[int]
) -> None:
    class Group:
        @staticmethod
        def size() -> int:
            return len(rank_world_sizes)

    test_group = Group()
    monkeypatch.setattr(dist, "get_backend", lambda _: "gloo")

    def fake_all_gather(gathered_states, local_state, group=None) -> None:
        assert group is test_group
        assert len(gathered_states) == test_group.size()
        assert local_state.numel() == 4
        for state, world_size in zip(gathered_states, rank_world_sizes):
            # Survivors require NCCL; newly constructed buffers request auto.
            required_code = 2 if world_size != test_group.size() else 0
            state.copy_(
                torch.tensor([0, 1, required_code, world_size], dtype=torch.int32)
            )

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    for world_size in rank_world_sizes:
        with pytest.raises(RuntimeError, match="fixed logical world size"):
            _select_transport_for_group(
                test_group,
                "auto",
                True,
                world_size,
                1,
                world_size,
                True,
                required_transport="nccl" if world_size != test_group.size() else None,
            )


def test_nccl_consensus_rejects_missing_rank_state(monkeypatch) -> None:
    class Group:
        @staticmethod
        def size() -> int:
            return 2

    test_group = Group()
    monkeypatch.setattr(dist, "get_backend", lambda _: "gloo")

    def fake_all_gather(gathered_states, local_state, group=None) -> None:
        # Mooncake PG can leave inactive ranks' output slots untouched.
        gathered_states[0].copy_(local_state)

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    with pytest.raises(RuntimeError, match="requirements are not met on ranks: 1"):
        _select_transport_for_group(test_group, "nccl", True, 2, 1, 2, True)


def test_transport_consensus_selects_nccl_when_every_rank_is_ready() -> None:
    assert (
        _resolve_transport_consensus([("auto", True, None), ("auto", True, None)])
        == "nccl"
    )


@pytest.mark.parametrize(
    "rank_states",
    [
        [("auto", True, None), ("auto", False, None)],
        [("auto", False, None), ("auto", True, None)],
    ],
)
def test_transport_consensus_falls_back_to_ibgda_group_wide(
    rank_states: list[tuple[str, bool, str | None]],
) -> None:
    assert _resolve_transport_consensus(rank_states) == "ibgda"


def test_transport_consensus_rejects_inconsistent_requests() -> None:
    with pytest.raises(RuntimeError, match="requests differ"):
        _resolve_transport_consensus([("auto", True, None), ("ibgda", True, None)])


def test_transport_consensus_rejects_explicit_nccl_when_a_rank_is_unready() -> None:
    with pytest.raises(RuntimeError, match="requirements are not met on ranks: 1"):
        _resolve_transport_consensus([("nccl", True, None), ("nccl", False, None)])


def test_transport_consensus_preserves_existing_nccl_generation() -> None:
    assert (
        _resolve_transport_consensus([("auto", True, "nccl"), ("auto", True, None)])
        == "nccl"
    )


def test_existing_nccl_generation_rejects_an_unready_replacement() -> None:
    with pytest.raises(RuntimeError, match="requirements are not met on ranks: 1"):
        _resolve_transport_consensus([("auto", True, "nccl"), ("auto", False, None)])


def test_transport_consensus_preserves_existing_ibgda_generation() -> None:
    assert (
        _resolve_transport_consensus([("auto", True, "ibgda"), ("auto", True, None)])
        == "ibgda"
    )


def test_nccl_reconfiguration_accepts_consistent_full_membership() -> None:
    _resolve_nccl_membership_masks([[1, 1], [1, 1]])


@pytest.mark.parametrize(
    "rank_masks",
    [
        [[1, 0], [1, 0]],
        [[1, 1], [1, 0]],
        [[1, 1], [1]],
    ],
)
def test_nccl_reconfiguration_rejects_incomplete_membership(
    rank_masks: list[list[int]],
) -> None:
    with pytest.raises(RuntimeError, match="complete fixed logical rank set"):
        _resolve_nccl_membership_masks(rank_masks)


@pytest.mark.parametrize("backend_name", ["gloo", "mooncake-cpu"])
@pytest.mark.parametrize("active_mask", [[1, 1], [1, 1, 0, 0]])
def test_nccl_membership_accepts_reserved_capacity(
    monkeypatch, active_mask, backend_name: str
) -> None:
    buffer = object.__new__(ElasticBuffer)
    buffer.num_ranks = 2
    buffer.group = object()
    monkeypatch.setattr(buffer, "_active_ranks_mask", lambda: active_mask)
    monkeypatch.setattr(dist, "get_backend", lambda _: backend_name)

    def fake_all_gather(gathered_masks, local_mask, group=None) -> None:
        assert group is buffer.group
        assert local_mask.device.type == "cpu"
        assert local_mask.tolist() == [1, 1]
        assert len(gathered_masks) == buffer.num_ranks
        for mask in gathered_masks:
            mask.copy_(local_mask)

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    buffer._require_full_nccl_membership()


@pytest.mark.parametrize("active_mask", [[1, 0, 0, 0], [1], []])
def test_nccl_membership_rejects_missing_logical_ranks(
    monkeypatch, active_mask
) -> None:
    buffer = object.__new__(ElasticBuffer)
    buffer.num_ranks = 2
    buffer.group = object()
    monkeypatch.setattr(buffer, "_active_ranks_mask", lambda: active_mask)
    monkeypatch.setattr(dist, "get_backend", lambda _: "gloo")

    def fake_all_gather(gathered_masks, local_mask, group=None) -> None:
        for mask in gathered_masks:
            mask.copy_(local_mask)

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    with pytest.raises(RuntimeError, match="complete fixed logical rank set"):
        buffer._require_full_nccl_membership()


def test_nccl_membership_rejects_incomplete_remote_view(monkeypatch) -> None:
    buffer = object.__new__(ElasticBuffer)
    buffer.num_ranks = 2
    buffer.group = object()
    monkeypatch.setattr(buffer, "_active_ranks_mask", lambda: [1, 1, 0, 0])
    monkeypatch.setattr(dist, "get_backend", lambda _: "gloo")

    def fake_all_gather(gathered_masks, local_mask, group=None) -> None:
        gathered_masks[0].copy_(local_mask)
        gathered_masks[1].copy_(torch.tensor([1, 0], dtype=torch.int32))

    monkeypatch.setattr(dist, "all_gather", fake_all_gather)
    with pytest.raises(RuntimeError, match=r"logical slots: \[1\]"):
        buffer._require_full_nccl_membership()


def test_nccl_generation_rejects_stale_handle() -> None:
    class Handle:
        _generation = (1, 2, 3)

    buffer = object.__new__(ElasticBuffer)
    buffer._generation = (4, 5, 6)
    with pytest.raises(RuntimeError, match="obsolete NCCL ElasticBuffer generation"):
        buffer._validate_handle_generation(Handle())


def test_handle_without_generation_is_rejected_by_nccl_generation() -> None:
    class LegacyHandle:
        pass

    buffer = object.__new__(ElasticBuffer)
    buffer._generation = (4, 5, 6)
    with pytest.raises(RuntimeError, match="obsolete NCCL ElasticBuffer generation"):
        buffer._validate_handle_generation(LegacyHandle())


def test_handle_without_generation_remains_valid_for_ibgda() -> None:
    class LegacyHandle:
        pass

    buffer = object.__new__(ElasticBuffer)
    buffer._generation = None
    buffer._validate_handle_generation(LegacyHandle())


@pytest.mark.parametrize("device_type", ["cuda", "xpu"])
@pytest.mark.parametrize("backend_name", ["mooncake", "mooncake-cpu"])
def test_active_rank_mask_uses_registered_mooncake_backend(
    monkeypatch, backend_name: str, device_type: str
) -> None:
    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: device_type)
    backend = object()
    buffer = object.__new__(ElasticBuffer)
    buffer.backend = backend
    buffer.num_ranks = 2
    buffer._device_index = 3

    fake_pg = types.ModuleType("mooncake.pg")
    fake_pg.get_active_ranks = lambda group: torch.tensor([1, 0])
    monkeypatch.setitem(sys.modules, "mooncake.pg", fake_pg)
    monkeypatch.setattr(dist, "get_backend", lambda group: backend_name)
    synchronized_devices = []
    monkeypatch.setattr(
        getattr(torch, device_type), "synchronize", synchronized_devices.append
    )

    assert buffer._active_ranks_mask() == [1, 0]
    assert synchronized_devices == [3]


@pytest.mark.parametrize("backend_name", ["gloo", "nccl"])
def test_non_mooncake_group_uses_full_membership(monkeypatch, backend_name) -> None:
    buffer = object.__new__(ElasticBuffer)
    buffer.backend = object()
    buffer.num_ranks = 2
    monkeypatch.setattr(dist, "get_backend", lambda _: backend_name)
    # No native EP/PG helper is available for these process-group backends.
    monkeypatch.setitem(sys.modules, "mooncake.pg", types.ModuleType("mooncake.pg"))
    assert buffer._active_ranks_mask() == [1, 1]


@pytest.mark.parametrize(
    ("ep_device", "backend_name", "device"),
    [
        ("cuda", "gloo", "cpu"),
        ("cuda", "mooncake-cpu", "cpu"),
        ("cuda", "mooncake", "cuda"),
        ("cuda", "nccl", "cuda"),
        ("xpu", "gloo", "cpu"),
        ("xpu", "xccl", "xpu"),
    ],
)
def test_bootstrap_collective_device(
    monkeypatch, ep_device, backend_name, device
) -> None:
    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: ep_device)
    monkeypatch.setattr(dist, "get_backend", lambda _: backend_name)
    assert _bootstrap_collective_device(object()) == device


@pytest.mark.parametrize("requested", ["auto", "ipc", " IPC "])
def test_xpu_transport_is_ipc(monkeypatch, requested: str) -> None:
    monkeypatch.delenv("MOONCAKE_EP_TRANSPORT", raising=False)
    assert _requested_xpu_transport(requested) == "ipc"


def test_xpu_auto_transport_honours_environment(monkeypatch) -> None:
    monkeypatch.setenv("MOONCAKE_EP_TRANSPORT", "ipc")
    assert _requested_xpu_transport("auto") == "ipc"
    monkeypatch.setenv("MOONCAKE_EP_TRANSPORT", "ibgda")
    with pytest.raises(ValueError, match="only transport 'ipc'"):
        _requested_xpu_transport("auto")


@pytest.mark.parametrize("requested", ["ibgda", "nccl", "xccl"])
def test_xpu_rejects_other_transports(monkeypatch, requested: str) -> None:
    monkeypatch.delenv("MOONCAKE_EP_TRANSPORT", raising=False)
    with pytest.raises(ValueError, match="only transport 'ipc'"):
        _requested_xpu_transport(requested)


def _xpu_store_buffer(monkeypatch, gathered: list) -> ElasticBuffer:
    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: "xpu")
    buffer = object.__new__(ElasticBuffer)
    buffer._planned_scaling = False

    class Collectives:
        def all_gather(self, operation, value):
            gathered.append(operation)
            return [value]

    buffer._store_collectives = Collectives()
    return buffer


@pytest.mark.parametrize("required", [None, "ipc"])
def test_xpu_store_transport_is_ipc(monkeypatch, required) -> None:
    gathered = []
    buffer = _xpu_store_buffer(monkeypatch, gathered)
    # XPU has no NCCL device support to query, and nothing to agree on.
    assert buffer._select_store_transport(object(), required) == "ipc"
    assert gathered == []


@pytest.mark.parametrize("required", ["nccl", "ibgda"])
def test_xpu_store_cannot_join_other_transports(monkeypatch, required) -> None:
    buffer = _xpu_store_buffer(monkeypatch, [])
    with pytest.raises(RuntimeError, match="cannot join"):
        buffer._select_store_transport(object(), required)


def test_xpu_store_rdma_agrees_through_the_store(monkeypatch) -> None:
    gathered = []
    buffer = _xpu_store_buffer(monkeypatch, gathered)
    buffer.rank_idx = 0
    buffer.num_ranks = 2
    buffer.runtime = types.SimpleNamespace(rdma_available=lambda: False)
    monkeypatch.setenv("MC_EP_RANKS_PER_NODE", "1")
    with pytest.raises(elastic_buffer_module._XpuRdmaError, match="verbs"):
        buffer._connect_xpu_rdma([[0] * 8, [0] * 8], [1, 1], None)
    assert gathered == ["xpu-rdma-status"]


@pytest.mark.parametrize("device_type", ["xpu", "cuda"])
def test_capacity_runtime_uses_device_specific_constructor(
    monkeypatch, device_type
) -> None:
    monkeypatch.setattr(elastic_buffer_module, "_ep_device_type", lambda: device_type)
    monkeypatch.setattr(
        elastic_buffer_module, "_native_current_stream_ptr", lambda: 123
    )
    token, callback = object(), object()
    buffer = types.SimpleNamespace(
        _transport_rank=0,
        _capacity_ranks=2,
        rank_idx=0,
        num_ranks=2,
        num_bytes=4096,
        num_max_tokens_per_rank=4,
        hidden=16,
        num_topk=1,
        use_fp8_dispatch=False,
        deterministic=False,
        allow_hybrid_mode=True,
        allow_multiple_reduction=True,
        prefer_overlap_with_compute=True,
        sl_idx=3,
        num_allocated_qps=0,
        num_cpu_timeout_secs=30,
        num_gpu_timeout_secs=30,
        transport="ipc" if device_type == "xpu" else "nccl",
        _members=[0, 1],
        _init_deadline_ms=500,
        _init_cancel_token=token,
    )
    ep = types.SimpleNamespace(ElasticBuffer=lambda *args, **kwargs: (args, kwargs))
    args, kwargs = ElasticBuffer._construct_capacity_runtime(buffer, ep, [42], callback)
    if device_type == "xpu":
        assert args[-2:] == ([42], [0, 1])
        assert kwargs == {"stream_ptr": 123}
    else:
        assert args[-3:] == ([42], [0, 1], callback)
        assert kwargs == {"init_deadline_ms": 500, "init_cancel_token": token}


@pytest.mark.parametrize("backend_name", ["gloo", "mooncake-cpu"])
def test_nccl_unique_id_exchange_uses_cpu_metadata(monkeypatch, backend_name) -> None:
    buffer = object.__new__(ElasticBuffer)
    buffer.group = object()
    buffer.rank_idx = 0
    expected_id = list(range(buffer._NCCL_UNIQUE_ID_WORDS))
    fake_ep = types.SimpleNamespace(create_nccl_unique_id=lambda: expected_id)
    monkeypatch.setattr(dist, "get_backend", lambda _: backend_name)
    monkeypatch.setattr(dist, "get_global_rank", lambda group, rank: 0)
    broadcasts = []

    def fake_broadcast(tensor, src, group) -> None:
        assert group is buffer.group
        assert src == 0
        assert tensor.device.type == "cpu"
        broadcasts.append(tensor.tolist())

    monkeypatch.setattr(dist, "broadcast", fake_broadcast)
    assert buffer._exchange_nccl_unique_id(fake_ep) == expected_id
    assert broadcasts == [[0], expected_id]


@pytest.mark.parametrize(
    ("do_cpu_sync", "async_with_compute_stream", "expected_calls"),
    [
        (True, True, ["dispatch", "wait", "cpu", "cpu"]),
        (True, False, ["dispatch", "cpu", "cpu"]),
        (False, True, ["dispatch"]),
    ],
)
def test_dispatch_cpu_sync_waits_for_async_kernels(
    monkeypatch, do_cpu_sync: bool, async_with_compute_stream: bool, expected_calls
) -> None:
    calls = []

    class FakeEvent:
        def current_stream_wait(self, stream_ptr: int) -> None:
            calls.append("wait")

    def fake_dispatch(*args) -> FakeEvent:
        calls.append("dispatch")
        return FakeEvent()

    original_cpu = torch.Tensor.cpu

    def recording_cpu(self, *args, **kwargs):
        calls.append("cpu")
        return original_cpu(self, *args, **kwargs)

    monkeypatch.setattr(torch.Tensor, "cpu", recording_cpu)
    monkeypatch.setattr(elastic_buffer_module, "_native_current_stream_ptr", lambda: 0)
    monkeypatch.setattr(ep_buffer_module, "_native_current_stream_ptr", lambda: 0)
    buffer = object.__new__(ElasticBuffer)
    buffer.runtime = types.SimpleNamespace(dispatch=fake_dispatch)
    buffer._active = True
    buffer.num_ranks = 1
    buffer.num_scaleup_ranks = 1
    buffer.num_scaleout_ranks = 1
    buffer._active_ranks = torch.ones(1, dtype=torch.int32)
    buffer._generation = 0

    buffer.dispatch(
        torch.zeros((2, 4), dtype=torch.bfloat16),
        topk_idx=torch.zeros((2, 1), dtype=torch.int64),
        num_experts=2,
        num_max_tokens_per_rank=2,
        expert_alignment=1,
        do_cpu_sync=do_cpu_sync,
        num_sms=1,
        async_with_compute_stream=async_with_compute_stream,
    )

    assert calls == expected_calls


def test_expanded_dispatch_output_includes_alignment_padding(monkeypatch) -> None:
    # One rank, one token, top-2 experts 0 and 1, alignment 8: expert 1's row
    # starts at 8, so the output needs at least 9 rows, not 1 * 2.
    monkeypatch.setattr(elastic_buffer_module, "_native_current_stream_ptr", lambda: 0)
    buffer = object.__new__(ElasticBuffer)
    buffer.runtime = types.SimpleNamespace(dispatch=lambda *args: object())
    buffer._active = True
    buffer.num_ranks = 1
    buffer.num_scaleup_ranks = 1
    buffer.num_scaleout_ranks = 1
    buffer._active_ranks = torch.ones(1, dtype=torch.int32)
    buffer._generation = 0

    with pytest.warns(RuntimeWarning, match="do_expand=True"):
        recv_x, _, recv_topk_weights, _, _ = buffer.dispatch(
            torch.zeros((1, 4), dtype=torch.bfloat16),
            topk_idx=torch.tensor([[0, 1]], dtype=torch.int64),
            topk_weights=torch.ones((1, 2), dtype=torch.float32),
            num_experts=2,
            num_max_tokens_per_rank=1,
            expert_alignment=8,
            do_expand=True,
            do_cpu_sync=False,
            num_sms=1,
            async_with_compute_stream=False,
        )

    assert recv_x.shape[0] >= 9
    assert recv_topk_weights.shape[0] == recv_x.shape[0]


@pytest.fixture
def gate_buffer(monkeypatch):
    runtime, collectives = Mock(), Mock()
    runtime.dispatch.return_value = runtime.combine.return_value = None
    runtime.query_fault_status.return_value = (False, 0, 0, 0)
    runtime.run_recovery_fence.return_value = True
    runtime.cleanup_and_apply_masks.return_value = 1
    collectives.all_gather.side_effect = lambda name, value: [value]
    monkeypatch.setattr(elastic_buffer_module, "_native_current_stream_ptr", lambda: 0)
    monkeypatch.setattr(elastic_buffer_module, "clone_tcp_store", lambda store: store)
    monkeypatch.setattr(
        elastic_buffer_module, "TCPStoreCollectives", lambda *args: collectives
    )
    monkeypatch.setattr(torch.cuda, "is_available", lambda: False)
    buffer = object.__new__(ElasticBuffer)
    buffer.runtime, buffer._active, buffer._pending_membership = runtime, True, None
    buffer._members, buffer._tcp_store, buffer._store_timeout_secs = [0], object(), 3
    buffer._device_index = buffer._transport_rank = buffer._generation = 0
    buffer.scaleup_rank_idx = buffer.scaleout_rank_idx = 0
    buffer.num_ranks = buffer.num_scaleup_ranks = buffer.num_scaleout_ranks = 1
    buffer._active_ranks = torch.ones(1, dtype=torch.int32)
    buffer._initialize_fault_state()
    return buffer


def test_fault_status_uses_scaleout_and_scaleup_names(gate_buffer):
    gate_buffer.runtime.query_fault_status.return_value = (True, 5, 2, 3)
    assert gate_buffer.query_fault_status() == {
        "aborted": True,
        "failed_scaleout_mask": 5,
        "failed_scaleup_mask": 2,
        "reporter_scaleout": 0,
        "reporter_scaleup": 0,
        "generation": 0,
        "recovery_epoch": 3,
        "state": "FAULTED",
    }


def test_recover_in_place_accepts_scaleout_and_scaleup_keywords(gate_buffer):
    gate_buffer.recover_in_place(
        active_scaleout_mask=1,
        active_scaleup_mask=1,
        recovery_namespace="recovery",
        alive_old_members=[0],
    )
    gate_buffer.runtime.run_recovery_fence.assert_called_once_with(1)
    gate_buffer.runtime.cleanup_and_apply_masks.assert_called_once_with(1, 1)


def _gate_dispatch(buffer, sync=False):
    x = torch.zeros((2, 4), dtype=torch.bfloat16)
    topk = torch.zeros((2, 1), dtype=torch.int64)
    return buffer.dispatch(
        x,
        topk_idx=topk,
        num_experts=1,
        num_max_tokens_per_rank=2,
        num_sms=1,
        do_cpu_sync=sync,
    )


@pytest.mark.parametrize(
    "operation", ["dispatch", "combine", "query_async", "query_sync"]
)
@pytest.mark.parametrize("transition", ["recovery", "abort"])
@pytest.mark.parametrize("condition", [True, False])
def test_transition_drains_inflight_launch_or_fault_query(
    gate_buffer, operation, transition, condition
):
    buffer, runtime = gate_buffer, gate_buffer.runtime
    handle = _gate_dispatch(buffer)[3]
    entered, release, waiting = threading.Event(), threading.Event(), threading.Event()
    original_wait = buffer._wait_for_launches

    def blocked(*args):
        entered.set()
        assert release.wait(5)
        assert not runtime.abort.called
        return (False, 0, 0, 0) if operation.startswith("query") else None

    def observe_wait():
        waiting.set()
        original_wait()

    native_method = "query_fault_status" if operation.startswith("query") else operation
    getattr(runtime, native_method).side_effect = blocked
    buffer._wait_for_launches = observe_wait
    if not condition:
        buffer._launch_done = None
    with ThreadPoolExecutor(max_workers=2) as pool:
        if operation == "combine":
            launch = pool.submit(
                buffer.combine, torch.zeros((2, 4), dtype=torch.bfloat16), handle
            )
        else:
            launch = pool.submit(_gate_dispatch, buffer, operation == "query_sync")
        assert entered.wait(5)
        change = pool.submit(
            buffer.recover_in_place
            if transition == "recovery"
            else buffer.abort_and_destroy,
            *((1, 1, "recovery", [0]) if transition == "recovery" else ()),
        )
        assert waiting.wait(5) and not change.done()
        assert not runtime.abort.called and not runtime.run_recovery_fence.called
        release.set()
        error = launch.exception(timeout=5)
        assert error is None or (
            isinstance(error, RuntimeError) and "ElasticBuffer" in str(error)
        )
        change.result(timeout=5)
    assert buffer._inflight_launches == 0
    if transition == "recovery":
        assert runtime.run_recovery_fence.called and buffer._recovery_epoch == 1
        with pytest.raises(RuntimeError, match="obsolete recovery epoch"):
            buffer.combine(torch.zeros((2, 4), dtype=torch.bfloat16), handle)
    else:
        assert runtime.abort.called and buffer._ft_state == "DESTROYED"


def test_combine_native_fault_guard_and_mock_fallback(gate_buffer):
    buffer, runtime = gate_buffer, gate_buffer.runtime
    handle = _gate_dispatch(buffer)[3]
    x = torch.zeros((2, 4), dtype=torch.bfloat16)
    lock = buffer._transition_lock

    class CheckedLock:
        def __enter__(self):
            assert buffer._inflight_launches == 0
            return lock.__enter__()

        def __exit__(self, *args):
            return lock.__exit__(*args)

    buffer._transition_lock, buffer._launch_done = CheckedLock(), None
    runtime.query_fault_status.return_value = (True, 0, 0, 0)
    with pytest.raises(RuntimeError, match="FAULTED"):
        buffer.combine(x, handle)
    assert buffer._ft_state == "FAULTED"
    buffer._ft_state, buffer._native_combine_checks_fault = "ACTIVE", True
    runtime.query_fault_status.reset_mock()
    buffer.combine(x, handle)
    runtime.query_fault_status.assert_not_called()
    runtime.combine.side_effect = RuntimeError("ElasticBuffer data path is FAULTED")
    with pytest.raises(RuntimeError, match="FAULTED"):
        buffer.combine(x, handle)
    assert buffer._ft_state == "FAULTED" and buffer._inflight_launches == 0


@pytest.mark.parametrize("change", ["abort", "recovery", "fault", "fault_cleared"])
def test_synchronizing_dispatch_handles_concurrent_transition(
    gate_buffer, monkeypatch, change
):
    buffer, runtime = gate_buffer, gate_buffer.runtime
    entered, release = threading.Event(), threading.Event()

    def synchronize():
        entered.set()
        assert release.wait(5)

    runtime.abort.side_effect = release.set
    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "synchronize", lambda *_: None)
    monkeypatch.setattr(
        torch.cuda,
        "current_stream",
        lambda *_: types.SimpleNamespace(synchronize=synchronize),
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        launch = pool.submit(_gate_dispatch, buffer, True)
        assert entered.wait(5) and buffer._inflight_launches == 0
        if change == "abort":
            pool.submit(buffer.abort_and_destroy).result(timeout=5)
            assert runtime.abort.called
        elif change == "recovery":
            pool.submit(buffer.recover_in_place, 1, 1, "recovery", [0]).result(
                timeout=5
            )
            assert buffer.runtime is runtime and buffer._recovery_epoch == 1
        else:
            runtime.query_fault_status.return_value = (True, 0, 0, 0)
            assert buffer.query_fault_status()["state"] == "FAULTED"
            if change == "fault_cleared":
                runtime.query_fault_status.return_value = (False, 0, 0, 0)
        release.set()
        if change == "fault":
            recv_x, recv_topk, weights, handle, _ = launch.result(timeout=5)
            assert recv_x.shape == (0, 4) and recv_topk.shape == (0, 1)
            assert weights is None and handle is None
        else:
            message = (
                "FAULTED"
                if change == "fault_cleared"
                else "changed while dispatch was running"
            )
            with pytest.raises(RuntimeError, match=message):
                launch.result(timeout=5)
            if change in ("abort", "recovery"):
                runtime.query_fault_status.assert_not_called()


def _make_plan_buffer(
    num_scaleout_ranks: int,
    num_scaleup_ranks: int,
    members: list[int] | None = None,
    active_scaleout_mask: int | None = None,
    active_scaleup_mask: int | None = None,
) -> ElasticBuffer:
    buf = ElasticBuffer.__new__(ElasticBuffer)
    buf._transition_lock = threading.RLock()
    buf.num_scaleout_ranks = num_scaleout_ranks
    buf.num_scaleup_ranks = num_scaleup_ranks
    buf._members = (
        list(range(num_scaleout_ranks * num_scaleup_ranks))
        if members is None
        else list(members)
    )
    buf._active_scaleout_mask = (
        (1 << num_scaleout_ranks) - 1
        if active_scaleout_mask is None
        else active_scaleout_mask
    )
    buf._active_scaleup_mask = (
        (1 << num_scaleup_ranks) - 1
        if active_scaleup_mask is None
        else active_scaleup_mask
    )
    return buf


def test_plan_recovery_options_2x8_single_rank_fault() -> None:
    buf = _make_plan_buffer(2, 8)
    options = buf.plan_recovery_options(list(range(15)))
    assert options == [
        RecoveryOption(
            policy="rail",
            active_scaleout_mask=0b11,
            active_scaleup_mask=0b0111_1111,
            active_members=(0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14),
            parked_members=(7,),
        ),
        RecoveryOption(
            policy="node",
            active_scaleout_mask=0b01,
            active_scaleup_mask=0b1111_1111,
            active_members=(0, 1, 2, 3, 4, 5, 6, 7),
            parked_members=(8, 9, 10, 11, 12, 13, 14),
        ),
    ]


def test_plan_recovery_options_chained_and_combined_faults() -> None:
    # Chained fault: rank 15 already isolated via rail 7; now rank 0 fails.
    degraded = _make_plan_buffer(
        2, 8, active_scaleout_mask=0b11, active_scaleup_mask=0b0111_1111
    )
    chained = degraded.plan_recovery_options([r for r in range(15) if r != 0])
    assert chained == [
        RecoveryOption(
            policy="rail",
            active_scaleout_mask=0b11,
            active_scaleup_mask=0b0111_1110,
            active_members=(1, 2, 3, 4, 5, 6, 9, 10, 11, 12, 13, 14),
            parked_members=(7, 8),
        ),
        RecoveryOption(
            policy="node",
            active_scaleout_mask=0b10,
            active_scaleup_mask=0b0111_1111,
            active_members=(8, 9, 10, 11, 12, 13, 14),
            parked_members=(1, 2, 3, 4, 5, 6, 7),
        ),
    ]

    # Combined fault in 3x8: node 2 fully dead (16..23) + rank 15 dead on node 1.
    combined = _make_plan_buffer(3, 8).plan_recovery_options(list(range(15)))
    assert [
        (o.policy, o.active_scaleout_mask, o.active_scaleup_mask) for o in combined
    ] == [
        ("rail", 0b011, 0b0111_1111),
        ("node", 0b001, 0b1111_1111),
    ]
    assert combined[0].parked_members == (7,)
    assert combined[1].parked_members == (8, 9, 10, 11, 12, 13, 14)


def test_plan_recovery_options_edge_topologies_and_validation() -> None:
    # Single node (1x8): only rail option is valid.
    single_node = _make_plan_buffer(1, 8).plan_recovery_options(list(range(7)))
    assert [o.policy for o in single_node] == ["rail"]
    assert single_node[0].active_members == (0, 1, 2, 3, 4, 5, 6)
    assert single_node[0].parked_members == ()

    # Whole-node fault in 2x8: deduplicates cleanly as "node" policy.
    whole_node = _make_plan_buffer(2, 8).plan_recovery_options(list(range(8)))
    assert whole_node == [
        RecoveryOption(
            policy="node",
            active_scaleout_mask=0b01,
            active_scaleup_mask=0b1111_1111,
            active_members=(0, 1, 2, 3, 4, 5, 6, 7),
            parked_members=(),
        )
    ]

    # Non-hybrid (4x1): only node option is valid.
    non_hybrid = _make_plan_buffer(4, 1).plan_recovery_options([0, 1, 2])
    assert [o.policy for o in non_hybrid] == ["node"]
    assert non_hybrid[0].active_members == (0, 1, 2)
    assert non_hybrid[0].parked_members == ()

    # Sparse stable member IDs (2x2): returns member IDs, not logical indices.
    sparse = _make_plan_buffer(2, 2, members=[2, 5, 8, 11]).plan_recovery_options(
        [2, 5, 8]
    )
    assert sparse == [
        RecoveryOption("rail", 0b11, 0b01, (2, 8), (5,)),
        RecoveryOption("node", 0b01, 0b11, (2, 5), (8,)),
    ]

    # Unrecoverable diagonal fault in 2x2 (ranks 0 and 3 dead): no option left.
    assert _make_plan_buffer(2, 2).plan_recovery_options([1, 2]) == []

    # Invalid alive_old_members.
    buf = _make_plan_buffer(2, 2)
    for invalid in ([], [0, 0], [0, 99]):
        with pytest.raises(ValueError, match="alive_old_members"):
            buf.plan_recovery_options(invalid)
