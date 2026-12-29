import gc
import weakref

import pytest

from mooncake.reshard.contracts import RuntimeBindingFragment

torch = pytest.importorskip("torch")


def binding(owner, **changes):
    values = dict(
        placement_fragment_id="p",
        fragment_id="r",
        address=owner.data_ptr(),
        nbytes=owner.numel() * owner.element_size(),
        worker_id="w",
        endpoint="e",
        device="cpu",
        itemsize=owner.element_size(),
        local_shape=tuple(owner.shape),
        strides_bytes=tuple(s * owner.element_size() for s in owner.stride()),
        storage_address=owner.data_ptr(),
        storage_nbytes=owner.untyped_storage().nbytes(),
        storage_offset_bytes=0,
        owner=owner,
    )
    return RuntimeBindingFragment(**(values | changes))


@pytest.mark.parametrize(
    "shape,strides,expected",
    [
        ((8, 16), (64, 4), (64, 4)),
        ((1, 16), (0, 4), (64, 4)),
        ((8, 1), (4, 0), (4, 4)),
        ((1, 1), (0, 0), (4, 4)),
    ],
)
def test_public_fragment_normalizes_only_singleton_dimensions(shape, strides, expected):
    owner = torch.empty(shape)
    result = binding(owner, strides_bytes=strides)
    assert result.strides_bytes == expected
    if 1 not in shape:
        assert result.strides_bytes is strides
    assert result.owner is owner


@pytest.mark.parametrize(
    "changes",
    [
        {"local_shape": (True, 16)},
        {"strides_bytes": (0, 4)},
        {"strides_bytes": (64,)},
        {"strides_bytes": (-1, 4)},
        {"itemsize": True},
        {"storage_nbytes": 511},
        {"address": 1},
        {"storage_offset_bytes": -1},
    ],
)
def test_public_fragment_fast_path_preserves_full_validation(changes):
    with pytest.raises(ValueError):
        binding(torch.empty(8, 16), **changes)


def test_fresh_public_bindings_release_retired_owner():
    old_owner = torch.empty(8, 16)
    old_reference = weakref.ref(old_owner)
    old = binding(old_owner)
    current_owner = torch.empty(8, 16)
    current = binding(current_owner)
    assert current.owner is current_owner
    del old_owner
    gc.collect()
    assert old_reference() is not None
    del old
    gc.collect()
    assert old_reference() is None
    assert current.owner is current_owner
