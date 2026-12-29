"""Run the shared snapshot contract tests against the RS backend."""

from __future__ import annotations

import importlib
import inspect
from pathlib import Path
import sys
import types

import pytest


ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "mooncake-reshard" / "tests"))

helpers = importlib.import_module("model_weight_store.helpers")
CPP_GUARDED_WEIGHT_STORE = helpers.GuardedWeightStore


def test_snapshot_flows_share_implementation_and_select_rs_backend():
    from mooncake.reshard.weight.store import WeightStore as CppWeightStore
    from mooncake.store.rs.weight.store import WeightStore as RsWeightStore
    from mooncake.store.rs.weight.backend import StoreBackend

    raw, weights = helpers.make_weight_store()
    cpp = CppWeightStore(raw, config_factory=weights.config_factory)
    rs = RsWeightStore(raw)
    assert isinstance(rs.store, StoreBackend)
    assert type(cpp.store) is not type(rs.store)
    for name in (
        "plan_upload",
        "upload",
        "commit_upload",
        "load_manifest",
        "plan_load",
        "load",
        "begin_weight_snapshot",
    ):
        assert getattr(RsWeightStore, name) is getattr(CppWeightStore, name)
    for name in ("registration", "_payloads", "_transaction", "_upload", "_load"):
        assert type(getattr(rs, name)) is type(getattr(cpp, name))
    config = rs.config_factory(["snapshot"], "payload")
    assert config.with_hard_pin is True
    assert config.group_ids == ["snapshot"]
    assert config.data_type == "weight"


def test_snapshot_public_signatures_match():
    from mooncake.reshard.weight.store import WeightStore as CppWeightStore
    from mooncake.store.rs.weight.store import WeightStore as RsWeightStore

    assert inspect.signature(CppWeightStore) == inspect.signature(RsWeightStore)
    for name, method in vars(CppWeightStore).items():
        if not name.startswith("_") and callable(method):
            assert inspect.signature(method) == inspect.signature(
                getattr(RsWeightStore, name)
            )


@pytest.mark.parametrize("writer_backend", ["cpp", "rs"])
def test_manifest_exchange_loads_cross_tp(writer_backend):
    raw, rs = helpers.make_weight_store()
    cpp = CPP_GUARDED_WEIGHT_STORE(raw, config_factory=rs.config_factory)
    writer, reader = (cpp, rs) if writer_backend == "cpp" else (rs, cpp)
    source = helpers.source_manifests(dp=1, tp=2)
    plan = writer.plan_upload(source.placement, source.bindings)
    manifest = writer.commit_upload(plan, helpers.upload_all(writer, plan, source))
    loaded = reader.load_manifest(manifest.manifest_key)
    assert loaded.to_json() == manifest.to_json()
    for tp in (1, 4):
        target = helpers.target_manifests(dp=1, tp=tp)
        load_plan = reader.plan_load(loaded, target.placement, target.bindings)
        helpers.load_all(reader, load_plan, target)
        for fragment in helpers.bound_fragments(target):
            begin = fragment.placement.global_offset[0]
            extent = fragment.placement.local_shape[0]
            expected = bytes(range(begin, begin + extent))
            assert bytes(fragment.owner) == expected


def test_same_snapshot_plan_can_retry_upload_and_commit():
    raw, weights = helpers.make_weight_store()
    source = helpers.source_manifests(dp=1, tp=2)
    plan = weights.plan_upload(source.placement, source.bindings)
    first = helpers.upload_all(weights, plan, source)
    persisted = dict(raw.objects)
    retried = helpers.upload_all(weights, plan, source)
    assert retried == first
    assert raw.objects == persisted
    manifest = weights.commit_upload(plan, retried)
    assert weights.commit_upload(plan, first) == manifest


def test_native_ranged_load_supplies_bounded_destination_sizes():
    from mooncake.store.rs.weight.backend import StoreBackend

    class RawStore:
        def _invoke(self, name, *args, **kwargs):
            raise AssertionError("this adapter uses the public ranged-read method")

        def get_into_ranges(self, *args, buffer_sizes=None):
            assert buffer_sizes == [12, 5]
            return [[[3, 4]], [[5]]]

    result = StoreBackend(RawStore()).get_into_ranges(
        [0x1000, 0x2000],
        [["first"], ["second"]],
        [[[1, 8]], [[0]]],
        [[[0, 4]], [[0]]],
        [[[3, 4]], [[5]]],
    )
    assert result == (((3, 4),), ((5,),))


@pytest.fixture(autouse=True)
def rs_executor(monkeypatch):
    # Import the executor without requiring an installed native wheel.
    import mooncake

    facade = types.ModuleType("mooncake.store")
    facade.__path__ = [str(ROOT / "python" / "mooncake" / "store")]
    monkeypatch.setitem(sys.modules, "mooncake.store", facade)
    monkeypatch.setattr(mooncake, "store", facade, raising=False)
    from mooncake.store.rs.weight.store import WeightStore

    class GuardedWeightStore(WeightStore):
        def upload(self, plan, source_placement, source_binding, **kwargs):
            kwargs.setdefault(
                "source_allocation_guards",
                helpers.allocation_guards_for_bindings((source_binding,)),
            )
            return super().upload(plan, source_placement, source_binding, **kwargs)

        def load(self, plan, target_placement, target_binding, **kwargs):
            kwargs.setdefault(
                "target_allocation_guards",
                helpers.allocation_guards_for_bindings((target_binding,)),
            )
            return super().load(plan, target_placement, target_binding, **kwargs)

    monkeypatch.setattr(helpers, "GuardedWeightStore", GuardedWeightStore)


for module_name in (
    "test_snapshot_writer",
    "test_transaction_decisions",
    "test_load_and_ranged_read",
    "test_registration_and_recovery",
    "test_upload_payload",
):
    module = importlib.import_module(f"model_weight_store.{module_name}")
    for name, value in vars(module).items():
        if name.startswith("test_") and callable(value):
            if name == "test_native_store_exposes_explicit_snapshot_writer_only":
                value = pytest.mark.skip(
                    reason="installed-wheel coverage runs separately from in-memory contracts"
                )(value)
            globals()[f"{name}_{module_name}"] = value
