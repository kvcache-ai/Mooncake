import ctypes
import gc
import weakref

import pytest

from mooncake.reshard.transfer_engine import (
    RegisteredTransferEngine,
    TransferCompletionUnknownError,
    TransferRegistrationCleanupPendingError,
)
from mooncake.reshard.weight.direct_targets import RegisteredDenseTargets
from reshard_transfer_engine.test_registered import CopyEngine
from .test_direct_targets import binding, fragment


class LocalTargetEngine(CopyEngine):
    def __init__(self):
        super().__init__()
        self.registration_modes = []

    def register_memory(self, ptr, size, *, remote_accessible=True):
        self.registration_modes.append(remote_accessible)
        if remote_accessible:
            return -1
        return super().register_memory(ptr, size)


def test_local_vmm_target_begin_copy_and_cleanup():
    engine = LocalTargetEngine()
    transport = RegisteredTransferEngine(
        engine, endpoint="local", remote_accessible=False
    )
    targets = RegisteredDenseTargets(transport)
    owner = ctypes.create_string_buffer(16)
    source = ctypes.create_string_buffer(b"abcdef")
    assert targets.begin([binding(owner)])["registered_owner_count"] == 1
    assert engine.registration_modes == [False]
    targets.read_dense("remote", ctypes.addressof(source), 6, [fragment()], 1)
    assert owner.raw[1:4] == b"abc"
    assert owner.raw[6:9] == b"def"
    targets.end()
    transport.close()
    assert engine.unregistrations == [ctypes.addressof(owner)]


def test_default_registration_keeps_legacy_two_argument_contract():
    engine = CopyEngine()
    transport = RegisteredTransferEngine(engine, endpoint="local")
    owner = ctypes.create_string_buffer(8)
    transport.register_buffer(ctypes.addressof(owner), 8, owner)
    assert transport.remote_accessible is True
    with pytest.raises(AttributeError):
        transport.remote_accessible = False
    transport.close()


@pytest.mark.parametrize("mode", [None, 0, 1, "false"])
def test_registration_mode_requires_bool(mode):
    with pytest.raises(ValueError):
        RegisteredTransferEngine(CopyEngine(), endpoint="local", remote_accessible=mode)


def test_unsupported_local_mode_quarantines_owner_without_remote_fallback():
    engine = CopyEngine()
    transport = RegisteredTransferEngine(
        engine, endpoint="local", remote_accessible=False
    )
    owner = ctypes.create_string_buffer(8)
    reference = weakref.ref(owner)
    with pytest.raises(TransferRegistrationCleanupPendingError) as caught:
        transport.register_buffer(ctypes.addressof(owner), 8, owner)
    assert isinstance(caught.value.__cause__, TypeError)
    del caught
    del owner
    gc.collect()
    assert reference() is not None
    assert transport.poisoned
    assert engine.registrations == []
    assert transport.drain_pending()
    assert engine.unregistrations == []
    with pytest.raises(RuntimeError):
        transport.close()


def test_local_unregister_failure_retains_owner_until_terminal_cleanup():
    engine = LocalTargetEngine()
    transport = RegisteredTransferEngine(
        engine, endpoint="local", remote_accessible=False
    )
    owner = ctypes.create_string_buffer(8)
    reference = weakref.ref(owner)
    transport.register_buffer(ctypes.addressof(owner), 8, owner)
    engine.unregister_result = -1
    with pytest.raises(TransferRegistrationCleanupPendingError):
        transport.close()
    del owner
    gc.collect()
    assert reference() is not None
    engine.unregister_result = 0
    assert transport.drain_pending() == ()
    gc.collect()
    assert reference() is None
    transport.close()


def test_local_unknown_transfer_retains_owner_until_terminal_drain():
    engine = LocalTargetEngine()
    engine.unknown_call = 1
    transport = RegisteredTransferEngine(
        engine, endpoint="local", remote_accessible=False
    )
    owner = ctypes.create_string_buffer(8)
    reference = weakref.ref(owner)
    source = ctypes.create_string_buffer(b"abcd")
    ptr = ctypes.addressof(owner)
    transport.register_buffer(ptr, 8, owner)
    with pytest.raises(TransferCompletionUnknownError):
        transport.read_into_targets(
            "remote", ctypes.addressof(source), 4, [(0, ptr, 4, owner)]
        )
    del owner
    gc.collect()
    assert reference() is not None
    assert transport.poisoned
    assert transport.drain_pending()
    assert engine.unregistrations == []
    engine.ticket.status = "COMPLETED"
    assert transport.drain_pending() == ()
    transport.close()
    gc.collect()
    assert reference() is None
    assert engine.registration_modes == [False]
