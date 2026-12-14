from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import (
    Generator,
    NoReturn,
    Optional,
    Protocol,
    Sequence,
    TypeGuard,
    Union,
    cast,
)

from ..contracts import LeaseId, RuntimeBindingFragment, RuntimeFragmentId
from .completion import (
    TransferCompletionFailedError,
    TransferCompletionInterrupted,
    TransferCompletionUnknownError,
    TransferEngineError,
    TransferRegistrationCleanupPendingError,
)
from .lifetime import AllocationLifetimeToken, AllocationTokenSet, TerminalTransferState


class _RegistrationEngine(Protocol):
    def register_memory(self, address: int, nbytes: int) -> int: ...

    def unregister_memory(self, address: int) -> int: ...


class _RemoteRegistrationEngine(_RegistrationEngine, Protocol):
    def register_memory(
        self, address: int, nbytes: int, *, remote_accessible: bool = True
    ) -> int: ...


class _PendingResourceOwner(Protocol):
    @property
    def engine_identity(self) -> tuple[str, int]: ...

    def retain_pending_resources(
        self,
        pending_transfer_id: str,
        *,
        registrations: Sequence[int],
        resources: Sequence[object],
        allocation_tokens: Sequence[AllocationLifetimeToken] = (),
    ) -> None: ...

    def _stage_pending_resources(
        self,
        pending_transfer_id: str,
        *,
        registrations: Sequence[int],
        resources: Sequence[object],
        allocation_tokens: Sequence[AllocationLifetimeToken] = (),
    ) -> None: ...

    def _seal_pending_resource_handoff(self, pending_transfer_id: str) -> None: ...

    def retain_pending_registration_cleanup(
        self,
        *,
        terminal_state: TerminalTransferState,
        registrations: Sequence[int],
        resources: Sequence[object],
        allocation_tokens: Sequence[AllocationLifetimeToken] = (),
        restart_required: bool = False,
    ) -> str: ...


@dataclass(frozen=True)
class BufferRegistrationLease:
    """Lease for one registered allocation plus its bound tensor view."""

    fragment_id: RuntimeFragmentId
    worker_id: str
    device: str
    address: int
    nbytes: int
    itemsize: int
    local_shape: tuple[int, ...]
    strides_bytes: tuple[int, ...]
    storage_address: int
    storage_nbytes: int
    storage_offset_bytes: int
    lease_generation: int
    runtime_lease_id: Optional[LeaseId] = None

    def __post_init__(self) -> None:
        if not self.fragment_id or not self.worker_id or not self.device:
            raise ValueError("registration lease identifiers must not be empty")
        for name in (
            "address",
            "nbytes",
            "itemsize",
            "storage_address",
            "storage_nbytes",
            "storage_offset_bytes",
            "lease_generation",
        ):
            value = getattr(self, name)
            if type(value) is not int:
                raise ValueError(f"registration lease {name} must be an integer")
        if (
            self.address <= 0
            or self.nbytes <= 0
            or self.itemsize <= 0
            or self.storage_address <= 0
            or self.storage_nbytes <= 0
            or self.storage_offset_bytes < 0
            or self.lease_generation < 0
        ):
            raise ValueError("registration lease values are invalid")
        local_shape = tuple(self.local_shape)
        strides_bytes = tuple(self.strides_bytes)
        if (
            not local_shape
            or len(local_shape) != len(strides_bytes)
            or any(type(value) is not int or value <= 0 for value in local_shape)
            or any(type(value) is not int or value <= 0 for value in strides_bytes)
        ):
            raise ValueError("registration lease tensor geometry is invalid")
        object.__setattr__(self, "local_shape", local_shape)
        object.__setattr__(self, "strides_bytes", strides_bytes)
        if self.address != self.storage_address + self.storage_offset_bytes:
            raise ValueError("registration lease view address is invalid")
        if self.storage_offset_bytes > self.storage_nbytes - self.nbytes:
            raise ValueError("registration lease view exceeds allocation")
        if self.runtime_lease_id is not None and (
            type(self.runtime_lease_id) is not str or not self.runtime_lease_id
        ):
            raise ValueError("registration runtime_lease_id must be a non-empty string")

    @classmethod
    def from_fragment(
        cls,
        fragment: RuntimeBindingFragment,
        *,
        lease_generation: int,
        runtime_lease_id: LeaseId,
    ) -> BufferRegistrationLease:
        return cls(
            fragment_id=fragment.fragment_id,
            worker_id=fragment.worker_id,
            device=fragment.device,
            address=fragment.address,
            nbytes=fragment.nbytes,
            itemsize=fragment.itemsize,
            local_shape=fragment.local_shape,
            strides_bytes=fragment.strides_bytes,
            storage_address=fragment.storage_address,
            storage_nbytes=fragment.storage_nbytes,
            storage_offset_bytes=fragment.storage_offset_bytes,
            lease_generation=lease_generation,
            runtime_lease_id=runtime_lease_id,
        )


@dataclass
class _RegistrationFrame:
    pending_owner: _PendingResourceOwner
    engine_identity: tuple[str, int]
    registrations: tuple[int, ...]
    resources: tuple[object, ...]
    lifetime_tokens: Optional[AllocationTokenSet]
    handed_off: bool = False


_registration_frames: ContextVar[tuple[_RegistrationFrame, ...]] = ContextVar(
    "reshard_registration_frames",
    default=(),
)


@contextmanager
def _registration_frame(
    pending_owner: _PendingResourceOwner,
    *,
    registrations: Sequence[int],
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet],
) -> Generator[_RegistrationFrame, None, None]:
    frame = _RegistrationFrame(
        pending_owner=pending_owner,
        engine_identity=pending_owner.engine_identity,
        registrations=tuple(registrations),
        resources=tuple(resources),
        lifetime_tokens=lifetime_tokens,
    )
    token = _registration_frames.set((*_registration_frames.get(), frame))
    try:
        yield frame
    finally:
        _registration_frames.reset(token)


def same_runtime_snapshot(
    current: RuntimeBindingFragment,
    planned: RuntimeBindingFragment,
) -> bool:
    return (
        current.placement_fragment_id == planned.placement_fragment_id
        and current.fragment_id == planned.fragment_id
        and current.address == planned.address
        and current.nbytes == planned.nbytes
        and current.worker_id == planned.worker_id
        and current.endpoint == planned.endpoint
        and current.device == planned.device
        and current.itemsize == planned.itemsize
        and current.local_shape == planned.local_shape
        and current.strides_bytes == planned.strides_bytes
        and current.storage_address == planned.storage_address
        and current.storage_nbytes == planned.storage_nbytes
        and current.storage_offset_bytes == planned.storage_offset_bytes
    )


def registration_map(
    registrations: Optional[Sequence[BufferRegistrationLease]],
    label: str,
) -> dict[RuntimeFragmentId, BufferRegistrationLease]:
    if registrations is None:
        raise TransferEngineError(f"{label} registration leases are required")
    result: dict[RuntimeFragmentId, BufferRegistrationLease] = {}
    for registration in registrations:
        if registration.fragment_id in result:
            raise TransferEngineError(
                f"duplicate {label} registration lease: {registration.fragment_id}"
            )
        result[registration.fragment_id] = registration
    return result


def validate_registration(
    fragment: RuntimeBindingFragment,
    registrations: dict[RuntimeFragmentId, BufferRegistrationLease],
    label: str,
    *,
    lease_generation: int,
    runtime_lease_id: LeaseId,
) -> None:
    registration = registrations.get(fragment.fragment_id)
    if registration is None or (
        registration.worker_id != fragment.worker_id
        or registration.device != fragment.device
        or registration.address != fragment.address
        or registration.nbytes != fragment.nbytes
        or registration.itemsize != fragment.itemsize
        or registration.local_shape != fragment.local_shape
        or registration.strides_bytes != fragment.strides_bytes
        or registration.storage_address != fragment.storage_address
        or registration.storage_nbytes != fragment.storage_nbytes
        or registration.storage_offset_bytes != fragment.storage_offset_bytes
        or registration.lease_generation != lease_generation
        or registration.runtime_lease_id != runtime_lease_id
    ):
        raise TransferEngineError(
            f"{label} registration lease mismatch: {fragment.fragment_id}"
        )


def _handoff_pending_resources(
    pending_owner: _PendingResourceOwner,
    error: Union[TransferCompletionUnknownError, TransferCompletionInterrupted],
) -> BaseException:
    _handoff_active_registration_frames(
        error.pending_transfer_id,
        engine_identity=error.engine_identity,
    )
    return error


def _handoff_active_registration_frames(
    pending_transfer_id: str,
    *,
    engine_identity: tuple[str, int],
) -> bool:
    frames = tuple(
        frame
        for frame in _registration_frames.get()
        if frame.engine_identity == engine_identity and not frame.handed_off
    )
    if not frames:
        return False
    pending_owner = frames[-1].pending_owner
    allocation_tokens = tuple(
        token
        for frame in frames
        if frame.lifetime_tokens is not None
        for token in frame.lifetime_tokens.tokens
    )
    pending_owner._stage_pending_resources(
        pending_transfer_id,
        registrations=tuple(
            address for frame in frames for address in frame.registrations
        ),
        resources=tuple(resource for frame in frames for resource in frame.resources),
        allocation_tokens=allocation_tokens,
    )
    for frame in frames:
        frame.handed_off = True
        if frame.lifetime_tokens is not None:
            frame.lifetime_tokens.handoff_to_pending()
    pending_owner._seal_pending_resource_handoff(pending_transfer_id)
    return True


def _pending_error_belongs_to(
    error: BaseException,
    pending_owner: _PendingResourceOwner,
) -> TypeGuard[Union[TransferCompletionUnknownError, TransferCompletionInterrupted]]:
    return (
        isinstance(
            error,
            (TransferCompletionUnknownError, TransferCompletionInterrupted),
        )
        and error.engine_identity == pending_owner.engine_identity
    )


def _cleanup_terminal_state(
    primary_error: Optional[BaseException],
    *,
    body_entered: bool,
) -> TerminalTransferState:
    if primary_error is None:
        return TerminalTransferState.COMPLETED
    if isinstance(primary_error, TransferCompletionFailedError):
        return TerminalTransferState.FAILED_DRAINED
    if body_entered:
        return TerminalTransferState.FAILED_DRAINED
    return TerminalTransferState.ABORTED


def _raise_pending_registration_cleanup(
    pending_owner: _PendingResourceOwner,
    *,
    label: str,
    failures: Sequence[tuple[int, Union[str, int]]],
    primary_error: Optional[BaseException],
    body_entered: bool,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet],
) -> NoReturn:
    terminal_state = _cleanup_terminal_state(
        primary_error,
        body_entered=body_entered,
    )
    pending_transfer_id = pending_owner.retain_pending_registration_cleanup(
        terminal_state=terminal_state,
        registrations=tuple(address for address, _ in failures),
        resources=resources,
        allocation_tokens=(
            lifetime_tokens.tokens if lifetime_tokens is not None else ()
        ),
    )
    if lifetime_tokens is not None:
        lifetime_tokens.handoff_to_pending()
    detail = (
        f"{label} unregister_memory failed: {list(failures)}; registration "
        f"cleanup is quarantined as {pending_transfer_id}"
    )
    error = TransferRegistrationCleanupPendingError(
        detail,
        pending_transfer_id=pending_transfer_id,
    )
    if primary_error is not None:
        raise error from primary_error
    raise error


def _quarantine_unknown_registration_cleanup(
    pending_owner: _PendingResourceOwner,
    *,
    label: str,
    operation: str,
    registrations: Sequence[int],
    error: BaseException,
    primary_error: Optional[BaseException],
    body_entered: bool,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet],
) -> NoReturn:
    terminal_state = _cleanup_terminal_state(
        primary_error,
        body_entered=body_entered,
    )
    pending_transfer_id = pending_owner.retain_pending_registration_cleanup(
        terminal_state=terminal_state,
        registrations=registrations,
        resources=resources,
        allocation_tokens=(
            lifetime_tokens.tokens if lifetime_tokens is not None else ()
        ),
        restart_required=True,
    )
    if lifetime_tokens is not None:
        lifetime_tokens.handoff_to_pending()
    detail = (
        f"{label} {operation} outcome is unknown: {error}; cleanup is quarantined "
        f"as {pending_transfer_id} and engine restart is required"
    )
    if isinstance(error, Exception):
        raise TransferRegistrationCleanupPendingError(
            detail,
            pending_transfer_id=pending_transfer_id,
        ) from error
    add_note = getattr(error, "add_note", None)
    if callable(add_note):
        add_note(detail)
    raise error


def _unregister_owned_allocations(
    engine: _RegistrationEngine,
    pending_owner: _PendingResourceOwner,
    owned: Sequence[int],
    *,
    label: str,
    primary_error: Optional[BaseException],
    body_entered: bool,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet],
) -> None:
    ordered = tuple(reversed(owned))
    failures: list[tuple[int, Union[str, int]]] = []
    unresolved = set(ordered)
    try:
        for address in ordered:
            result = engine.unregister_memory(address)
            if result != 0:
                failures.append((address, result))
            else:
                unresolved.remove(address)
    except BaseException as error:
        _quarantine_unknown_registration_cleanup(
            pending_owner,
            label=label,
            operation="unregister_memory",
            registrations=tuple(sorted(unresolved, reverse=True)),
            error=error,
            primary_error=primary_error,
            body_entered=body_entered,
            resources=resources,
            lifetime_tokens=lifetime_tokens,
        )
    if failures:
        _raise_pending_registration_cleanup(
            pending_owner,
            label=label,
            failures=failures,
            primary_error=primary_error,
            body_entered=body_entered,
            resources=resources,
            lifetime_tokens=lifetime_tokens,
        )


def _register_allocations(
    engine: _RegistrationEngine,
    pending_owner: _PendingResourceOwner,
    sizes_by_address: dict[int, int],
    *,
    label: str,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet],
    remote_accessible: bool = True,
) -> list[int]:
    owned: list[int] = []
    for address, nbytes in sizes_by_address.items():
        try:
            if remote_accessible:
                result = engine.register_memory(address, nbytes)
            else:
                result = cast(_RemoteRegistrationEngine, engine).register_memory(
                    address, nbytes, remote_accessible=False
                )
        except BaseException as error:
            _quarantine_unknown_registration_cleanup(
                pending_owner,
                label=label,
                operation="register_memory",
                registrations=(*owned, address),
                error=error,
                primary_error=error,
                body_entered=False,
                resources=resources,
                lifetime_tokens=lifetime_tokens,
            )
        if result != 0:
            primary_error = TransferEngineError(
                f"{label} register_memory failed for {address}: {result}"
            )
            _unregister_owned_allocations(
                engine,
                pending_owner,
                owned,
                label=label,
                primary_error=primary_error,
                body_entered=False,
                resources=resources,
                lifetime_tokens=lifetime_tokens,
            )
            raise primary_error
        owned.append(address)
    return owned


@contextmanager
def registered_sources(
    engine: _RegistrationEngine,
    pending_owner: _PendingResourceOwner,
    fragments: Sequence[RuntimeBindingFragment],
    *,
    pre_registered: bool,
    registrations: Optional[Sequence[BufferRegistrationLease]],
    lease_generation: int,
    runtime_lease_id: LeaseId,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet] = None,
) -> Generator[None, None, None]:
    if pre_registered:
        registration_by_id = registration_map(registrations, "source")
        for fragment in fragments:
            validate_registration(
                fragment,
                registration_by_id,
                "source",
                lease_generation=lease_generation,
                runtime_lease_id=runtime_lease_id,
            )
        with _registration_frame(
            pending_owner,
            registrations=(),
            resources=resources,
            lifetime_tokens=lifetime_tokens,
        ):
            try:
                yield
            except (
                TransferCompletionUnknownError,
                TransferCompletionInterrupted,
            ) as error:
                if _pending_error_belongs_to(error, pending_owner):
                    raise _handoff_pending_resources(pending_owner, error)
                raise
        return
    if registrations is not None:
        raise TransferEngineError(
            "source registration leases require source_pre_registered=True"
        )

    sizes_by_address = _registered_allocations(fragments, "source")
    owned = _register_allocations(
        engine,
        pending_owner,
        sizes_by_address,
        label="source",
        resources=resources,
        lifetime_tokens=lifetime_tokens,
    )
    with _registration_frame(
        pending_owner,
        registrations=owned,
        resources=resources,
        lifetime_tokens=lifetime_tokens,
    ) as frame:
        primary_error: Optional[BaseException] = None
        try:
            yield
        except BaseException as error:
            primary_error = error

        if primary_error is not None and _pending_error_belongs_to(
            primary_error,
            pending_owner,
        ):
            raise _handoff_pending_resources(pending_owner, primary_error)

        if not frame.handed_off:
            _unregister_owned_allocations(
                engine,
                pending_owner,
                owned,
                label="source",
                primary_error=primary_error,
                body_entered=True,
                resources=resources,
                lifetime_tokens=lifetime_tokens,
            )
        if primary_error is not None:
            raise primary_error


@contextmanager
def registered_targets(
    engine: _RegistrationEngine,
    pending_owner: _PendingResourceOwner,
    fragments: Sequence[RuntimeBindingFragment],
    *,
    pre_registered: bool,
    resources: Sequence[object],
    lifetime_tokens: Optional[AllocationTokenSet] = None,
) -> Generator[None, None, None]:
    if pre_registered:
        with _registration_frame(
            pending_owner,
            registrations=(),
            resources=resources,
            lifetime_tokens=lifetime_tokens,
        ):
            try:
                yield
            except (
                TransferCompletionUnknownError,
                TransferCompletionInterrupted,
            ) as error:
                if _pending_error_belongs_to(error, pending_owner):
                    raise _handoff_pending_resources(pending_owner, error)
                raise
        return

    sizes_by_address = _registered_allocations(fragments, "target")
    owned = _register_allocations(
        engine,
        pending_owner,
        sizes_by_address,
        label="target",
        resources=resources,
        lifetime_tokens=lifetime_tokens,
    )
    with _registration_frame(
        pending_owner,
        registrations=owned,
        resources=resources,
        lifetime_tokens=lifetime_tokens,
    ) as frame:
        primary_error: Optional[BaseException] = None
        try:
            yield
        except BaseException as error:
            primary_error = error

        if primary_error is not None and _pending_error_belongs_to(
            primary_error,
            pending_owner,
        ):
            raise _handoff_pending_resources(pending_owner, primary_error)

        if not frame.handed_off:
            _unregister_owned_allocations(
                engine,
                pending_owner,
                owned,
                label="target",
                primary_error=primary_error,
                body_entered=True,
                resources=resources,
                lifetime_tokens=lifetime_tokens,
            )
        if primary_error is not None:
            raise primary_error


def _registered_allocations(
    fragments: Sequence[RuntimeBindingFragment],
    label: str,
) -> dict[int, int]:
    allocations: dict[int, int] = {}
    for fragment in fragments:
        existing = allocations.get(fragment.storage_address)
        if existing is not None and existing != fragment.storage_nbytes:
            raise TransferEngineError(
                f"{label} allocation capacity mismatch: {fragment.storage_address}"
            )
        allocations[fragment.storage_address] = fragment.storage_nbytes
    return allocations
