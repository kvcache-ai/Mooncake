from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest


@pytest.mark.parametrize("backend", ["centralized", "rs"])
def test_weight_entry_selects_backend_without_loading_other_backend(backend):
    root = Path(__file__).resolve().parents[3]
    source = f"""
import sys
import types
native_name = 'mooncake._store' if {backend!r} == 'centralized' else 'mooncake._store_rs'
native = types.ModuleType(native_name)
for name in ('MooncakeDistributedStore', 'MooncakeHostMemAllocator', 'BufferPool'):
    setattr(native, name, type(name, (), {{}}))
sys.modules[native_name] = native
from mooncake.store import WeightStore, WeightSnapshotDescriptor, WeightStoreError
assert WeightStore.__module__ == {("mooncake.reshard.weight._store.store" if backend == "centralized" else "mooncake.store.rs.weight.store")!r}
from mooncake.reshard.weight.store import WeightSnapshotDescriptor as Descriptor
from mooncake.reshard.weight.store import WeightStoreError as Error
assert WeightSnapshotDescriptor is Descriptor
assert WeightStoreError is Error
for name in ('begin_weight_snapshot', 'plan_upload', 'upload', 'commit_upload',
             'load_manifest', 'plan_load', 'load'):
    assert callable(getattr(WeightStore, name)), name
for name in ('begin_weight_import', 'commit_weight_import', 'abort_weight_import',
             'get_weight_revision', 'list_weight_revisions',
             'acquire_weight_revision_lease', 'renew_weight_revision_lease',
             'release_weight_revision_lease', 'start_weight_residency_operation',
             'query_weight_operation', 'delete_weight_revision'):
    assert not hasattr(WeightStore, name), name
other = 'mooncake._store_rs' if {backend!r} == 'centralized' else 'mooncake._store'
assert other not in sys.modules
"""
    environment = os.environ.copy()
    environment["MOONCAKE_STORE_BACKEND"] = backend
    environment["PYTHONPATH"] = os.pathsep.join(
        (str(root / "python"), str(root / "mooncake-reshard" / "python"))
    )
    result = subprocess.run(
        [sys.executable, "-c", source], env=environment, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
