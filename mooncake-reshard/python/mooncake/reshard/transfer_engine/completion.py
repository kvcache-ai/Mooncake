from __future__ import annotations

import time
from collections.abc import Sequence
from dataclasses import dataclass
from threading import Lock
from typing import Any, Protocol, Union, cast
from uuid import uuid4

from .lifetime import (
    AllocationLifetimeToken,
    TerminalTransferState,
)


class _CompletionTicket(Protocol):
    @property
    def status(self) -> object: ...

    def drain(self, timeout_ms: int) -> object: ...


class TransferEngineError(RuntimeError):
    pass


class TransferCompletionUnknownError(TransferEngineError):
    def __init__(
        self,
        message: str,
        *,
        pending_transfer_id: str,
        engine_identity: tuple[str, int],
    ) -> None:
        super().__init__(message)
        self.pending_transfer_id = pending_transfer_id
        self.engine_identity = engine_identity


class TransferCompletionFailedError(TransferEngineError):
    """Native transfer reached a known terminal failure state."""


class TransferRegistrationCleanupPendingError(TransferEngineError):
    """Registration cleanup is quarantined until retry reaches a terminal state."""

    def __init__(self, message: str, *, pending_transfer_id: str) -> None:
        super().__init__(message)
        self.pending_transfer_id = pending_transfer_id


class _CompletionUnknown(RuntimeError):
    def __init__(self, ticket: _CompletionTicket) -> None:
        super().__init__("transfer completion remains unknown")
        self.ticket = ticket


class _CompletionWaitInterrupted(BaseException):
    def __init__(
        self,
        ticket: _CompletionTicket,
        interruption: BaseException,
    ) -> None:
        super().__init__(str(interruption))
        self.ticket = ticket
        self.interruption = interruption


class TransferCompletionInterrupted(BaseException):
    """Completion wait was interrupted while the transfer remained pending."""

    def __init__(
        self,
        pending_transfer_id: str,
        interruption: BaseException,
        *,
        engine_identity: tuple[str, int],
    ) -> None:
        super().__init__(str(interruption))
        self.pending_transfer_id = pending_transfer_id
        self.interruption = interruption
        self.engine_identity = engine_identity


class _UndrainableCompletionUnknownTicket:
    status = "COMPLETION_UNKNOWN"
    restart_required = True

    def __init__(self, owner: object | None = None) -> None:
        # Keep the original ticket alive so its native destructor cannot run
        # while quarantined. This placeholder never delegates drain to it.
        self._owner = owner

    def drain(self, timeout_ms: int) -> str:
        return self.status


class _TerminalCleanupTicket:
    restart_required = False

    def __init__(self, status: str) -> None:
        self.status = status

    def drain(self, timeout_ms: int) -> str:
        return self.status


class _CompositeCompletionTicket:
    """Retain multiple native operations behind one pending-transfer handle."""

    def __init__(
        self,
        tickets: Sequence[_CompletionTicket],
        *,
        terminal_failed: bool = False,
    ) -> None:
        self._tickets = tuple(tickets)
        if not self._tickets:
            raise ValueError("composite completion ticket requires child tickets")
        self._terminal_failed = terminal_failed
        self.restart_required = any(
            getattr(ticket, "restart_required", False) for ticket in self._tickets
        )

    @property
    def status(self) -> str:
        return self._aggregate(tuple(ticket.status for ticket in self._tickets))

    def drain(self, timeout_ms: int) -> str:
        deadline_ns = time.monotonic_ns() + timeout_ms * 1_000_000
        statuses: list[object] = []
        interruption: BaseException | None = None
        for ticket in self._tickets:
            try:
                status = ticket.status
                if _completion_status_name(status) == "COMPLETION_UNKNOWN":
                    remaining_ms = max(
                        0, (deadline_ns - time.monotonic_ns()) // 1_000_000
                    )
                    status = ticket.drain(remaining_ms)
                statuses.append(status)
            except BaseException as error:
                statuses.append("COMPLETION_UNKNOWN")
                if interruption is None:
                    interruption = error
        if interruption is not None:
            raise interruption
        return self._aggregate(tuple(statuses))

    def _aggregate(self, statuses: Sequence[object]) -> str:
        names = tuple(_completion_status_name(status) for status in statuses)
        if "COMPLETION_UNKNOWN" in names:
            return "COMPLETION_UNKNOWN"
        if self._terminal_failed or any(name != "COMPLETED" for name in names):
            return "FAILED_DRAINED"
        return "COMPLETED"


def _composite_completion_ticket(
    tickets: Sequence[_CompletionTicket],
    *,
    terminal_failed: bool = False,
) -> _CompletionTicket:
    return _CompositeCompletionTicket(
        tickets,
        terminal_failed=terminal_failed,
    )


def _canonical_engine_identity(engine: Any) -> tuple[str, int]:
    try:
        get_engine_ptr = getattr(engine, "get_engine_ptr", None)
    except Exception as error:
        raise TransferEngineError(
            "failed to resolve canonical engine identity"
        ) from error
    if not callable(get_engine_ptr):
        return ("python", id(engine))
    try:
        engine_ptr = get_engine_ptr()
    except Exception as error:
        raise TransferEngineError(
            "failed to resolve canonical engine identity"
        ) from error
    if type(engine_ptr) is not int or engine_ptr <= 0:
        raise TransferEngineError(
            "get_engine_ptr returned an invalid canonical engine identity"
        )
    return ("native", engine_ptr)


@dataclass
class _PendingTransfer:
    engine: Any
    engine_identity: tuple[str, int]
    ticket: _CompletionTicket
    registrations: set[int]
    resources: tuple[Any, ...]
    allocation_tokens: tuple[AllocationLifetimeToken, ...]
    restart_required: bool
    terminal_state: TerminalTransferState | None = None
    resources_handed_off: bool = False
    draining: bool = False


_pending_transfer_lock = Lock()
_pending_transfers: dict[str, _PendingTransfer] = {}
_active_submission_engine_ids: set[tuple[str, int]] = set()


def _completion_status_name(status: Any) -> str:
    # Only the two explicit terminal states prove that DMA has drained.
    # Unknown adapter values must keep the ticket and its allocations alive.
    value = getattr(status, "name", status)
    if type(value) is int:
        return {0: "COMPLETED", -1: "FAILED_DRAINED"}.get(value, "COMPLETION_UNKNOWN")
    if isinstance(value, str):
        name = value.removeprefix("ScatterTransferCompletionStatus.")
        if name in ("COMPLETED", "FAILED_DRAINED"):
            return name
    return "COMPLETION_UNKNOWN"


def _batch_transfer_with_completion_fence(
    engine: Any,
    *,
    ticket_method_name: str,
    legacy_method_name: str,
    arguments: tuple[Any, ...],
    max_drain_attempts: int,
    drain_timeout_ms: int,
) -> Union[int, str]:
    ticket_method = getattr(engine, ticket_method_name, None)
    if not callable(ticket_method):
        try:
            result = getattr(engine, legacy_method_name)(*arguments)
        except Exception as error:
            # A legacy call does not return a drainable completion token. Once
            # it throws, the caller cannot prove whether DMA was submitted.
            raise _CompletionUnknown(_UndrainableCompletionUnknownTicket()) from error
        except BaseException as error:
            raise _CompletionWaitInterrupted(
                _UndrainableCompletionUnknownTicket(),
                error,
            ) from error
        if result != 0:
            # The legacy synchronous API has no ticket. A non-zero result can
            # represent a timeout while native DMA still owns the allocation.
            raise _CompletionUnknown(_UndrainableCompletionUnknownTicket())
        return result

    try:
        ticket = cast(_CompletionTicket, ticket_method(*arguments))
    except Exception as error:
        # A ticket-bearing entry point can also cross the native submission
        # boundary before throwing. With no ticket to drain, fail closed and
        # require engine restart rather than releasing caller allocations.
        raise _CompletionUnknown(_UndrainableCompletionUnknownTicket()) from error
    except BaseException as error:
        # The call may have crossed the native submission boundary before the
        # interruption. Without a returned ticket, only restart is safe.
        raise _CompletionWaitInterrupted(
            _UndrainableCompletionUnknownTicket(),
            error,
        ) from error
    return _drain_completion_ticket(
        ticket,
        max_drain_attempts=max_drain_attempts,
        drain_timeout_ms=drain_timeout_ms,
    )


def _drain_completion_ticket(
    ticket: _CompletionTicket,
    *,
    max_drain_attempts: int,
    drain_timeout_ms: int,
) -> Union[int, str]:
    try:
        status_name = _completion_status_name(ticket.status)
    except Exception as error:
        # A ticket exists but its status cannot be observed. DMA may still
        # reference caller allocations, so retain the ticket for quarantine.
        raise _CompletionUnknown(ticket) from error
    except BaseException as error:
        raise _CompletionWaitInterrupted(ticket, error) from error
    for _ in range(max_drain_attempts):
        if status_name != "COMPLETION_UNKNOWN":
            break
        try:
            status_name = _completion_status_name(ticket.drain(drain_timeout_ms))
        except Exception:
            # UNKNOWN means native DMA may still reference caller buffers.
            continue
        except BaseException as error:
            raise _CompletionWaitInterrupted(ticket, error) from error
    if status_name == "COMPLETION_UNKNOWN":
        raise _CompletionUnknown(ticket)
    return 0 if status_name == "COMPLETED" else status_name


class PendingTransferManager:
    """Own completion quarantine and submission state for one engine identity."""

    def __init__(self, engine: Any) -> None:
        self.engine = engine
        self.engine_identity = _canonical_engine_identity(engine)

    def _retain_pending_ticket(
        self,
        ticket: _CompletionTicket,
        *,
        terminal_state: TerminalTransferState | None = None,
    ) -> str:
        pending_transfer_id = uuid4().hex
        with _pending_transfer_lock:
            _pending_transfers[pending_transfer_id] = _PendingTransfer(
                engine=self.engine,
                engine_identity=self.engine_identity,
                ticket=ticket,
                registrations=set(),
                resources=(),
                allocation_tokens=(),
                restart_required=getattr(ticket, "restart_required", False),
                terminal_state=terminal_state,
            )
        return pending_transfer_id

    def _retain_pending_registration_cleanup(
        self,
        *,
        terminal_state: TerminalTransferState,
        registrations: Sequence[int],
        resources: Sequence[Any],
        allocation_tokens: Sequence[AllocationLifetimeToken] = (),
        restart_required: bool = False,
    ) -> str:
        if not isinstance(terminal_state, TerminalTransferState):
            raise TypeError("terminal_state must be a TerminalTransferState")
        if type(restart_required) is not bool:
            raise TypeError("restart_required must be a boolean")
        status = {
            TerminalTransferState.ABORTED: "ABORTED",
            TerminalTransferState.COMPLETED: "COMPLETED",
            TerminalTransferState.FAILED_DRAINED: "FAILED_DRAINED",
        }[terminal_state]
        token_ids: set[str] = set()
        for token in allocation_tokens:
            token_id = token.fence.token_id
            if token_id in token_ids:
                raise TransferEngineError(
                    "pending registration cleanup has duplicate allocation lifetime token"
                )
            token_ids.add(token_id)
        pending_transfer_id = uuid4().hex
        with _pending_transfer_lock:
            _pending_transfers[pending_transfer_id] = _PendingTransfer(
                engine=self.engine,
                engine_identity=self.engine_identity,
                ticket=(
                    _UndrainableCompletionUnknownTicket()
                    if restart_required
                    else _TerminalCleanupTicket(status)
                ),
                registrations=set(registrations),
                resources=tuple(resources),
                allocation_tokens=tuple(allocation_tokens),
                restart_required=restart_required,
                terminal_state=terminal_state,
                resources_handed_off=True,
            )
        return pending_transfer_id

    def _retain_pending_resources(
        self,
        pending_transfer_id: str,
        *,
        registrations: Sequence[int],
        resources: Sequence[Any],
        allocation_tokens: Sequence[AllocationLifetimeToken] = (),
        handoff_complete: bool = True,
    ) -> None:
        with _pending_transfer_lock:
            pending = _pending_transfers.get(pending_transfer_id)
            if pending is None:
                raise TransferEngineError(
                    f"pending transfer does not exist: {pending_transfer_id}"
                )
            if pending.engine_identity != self.engine_identity:
                raise TransferEngineError(
                    f"pending transfer does not exist: {pending_transfer_id}"
                )
            if pending.draining:
                raise TransferEngineError(
                    "pending transfer resources cannot be handed off while draining: "
                    f"{pending_transfer_id}"
                )
            if pending.resources_handed_off:
                raise TransferEngineError(
                    "pending transfer resources were already handed off: "
                    f"{pending_transfer_id}"
                )
            pending.registrations.update(registrations)
            resource_ids = {id(resource) for resource in pending.resources}
            additional_resources: list[Any] = []
            for resource in resources:
                resource_id = id(resource)
                if resource_id in resource_ids:
                    continue
                resource_ids.add(resource_id)
                additional_resources.append(resource)
            pending.resources += tuple(additional_resources)
            tokens_by_id = {
                token.fence.token_id: token for token in pending.allocation_tokens
            }
            for token in allocation_tokens:
                token_id = token.fence.token_id
                existing = tokens_by_id.get(token_id)
                if existing is token:
                    continue
                if existing is not None:
                    raise TransferEngineError(
                        "pending transfer has conflicting allocation lifetime token"
                    )
                tokens_by_id[token_id] = token
                pending.allocation_tokens += (token,)
            pending.resources_handed_off = handoff_complete

    def _seal_pending_resource_handoff(self, pending_transfer_id: str) -> None:
        with _pending_transfer_lock:
            pending = self._get_pending_transfer(pending_transfer_id)
            if pending.draining:
                raise TransferEngineError(
                    "pending transfer resources cannot be sealed while draining: "
                    f"{pending_transfer_id}"
                )
            if pending.resources_handed_off:
                raise TransferEngineError(
                    "pending transfer resources were already handed off: "
                    f"{pending_transfer_id}"
                )
            pending.resources_handed_off = True

    def _reserve_submission(self) -> None:
        with _pending_transfer_lock:
            pending = sorted(
                (
                    transfer_id,
                    transfer,
                )
                for transfer_id, transfer in _pending_transfers.items()
                if transfer.engine_identity == self.engine_identity
            )
            if pending:
                pending_transfer_id, transfer = pending[0]
                if transfer.restart_required:
                    raise TransferEngineError(
                        "transfer engine is blocked by restart-required pending "
                        f"transfer {pending_transfer_id}; restart before submitting "
                        "another transfer"
                    )
                raise TransferEngineError(
                    f"transfer engine has pending transfer {pending_transfer_id}; "
                    "call drain_pending_transfer before submitting another transfer, "
                    "or restart if it cannot be drained"
                )
            if self.engine_identity in _active_submission_engine_ids:
                raise TransferEngineError(
                    "transfer engine already has an active resource transfer submission"
                )
            _active_submission_engine_ids.add(self.engine_identity)

    def _release_submission(self) -> None:
        with _pending_transfer_lock:
            _active_submission_engine_ids.remove(self.engine_identity)

    def _get_pending_transfer(
        self,
        pending_transfer_id: str,
    ) -> _PendingTransfer:
        pending = _pending_transfers.get(pending_transfer_id)
        if pending is None or pending.engine_identity != self.engine_identity:
            raise TransferEngineError(
                f"pending transfer does not exist: {pending_transfer_id}"
            )
        return pending

    def pending_transfer_ids(self) -> tuple[str, ...]:
        with _pending_transfer_lock:
            return tuple(
                sorted(
                    transfer_id
                    for transfer_id, pending in _pending_transfers.items()
                    if pending.engine_identity == self.engine_identity
                )
            )

    def pending_transfer_status(self, pending_transfer_id: str) -> str:
        with _pending_transfer_lock:
            pending = self._get_pending_transfer(pending_transfer_id)
            if not pending.resources_handed_off:
                raise TransferEngineError(
                    "pending transfer resource handoff is incomplete: "
                    f"{pending_transfer_id}"
                )
            # Local registration cleanup also represents pre-submission ABORTED.
            if isinstance(pending.ticket, _TerminalCleanupTicket):
                return pending.ticket.status
            status = _completion_status_name(pending.ticket.status)
            if pending.restart_required and status == "COMPLETION_UNKNOWN":
                return "COMPLETION_UNKNOWN_RESTART_REQUIRED"
            return status

    def drain_pending_transfer(
        self,
        pending_transfer_id: str,
        *,
        timeout_ms: int = 1000,
    ) -> str:
        if timeout_ms < 0:
            raise ValueError("timeout_ms must be non-negative")
        with _pending_transfer_lock:
            pending = self._get_pending_transfer(pending_transfer_id)
            if not pending.resources_handed_off:
                raise TransferEngineError(
                    "pending transfer resource handoff is incomplete: "
                    f"{pending_transfer_id}"
                )
            if pending.draining:
                raise TransferEngineError(
                    f"pending transfer is already being drained: {pending_transfer_id}"
                )
            pending.draining = True
            ticket = pending.ticket
            cleanup_engine = pending.engine
        try:
            try:
                if isinstance(ticket, _TerminalCleanupTicket):
                    status_name = ticket.status
                else:
                    status_name = _completion_status_name(ticket.drain(timeout_ms))
            except Exception:
                return "COMPLETION_UNKNOWN"
            if status_name == "COMPLETION_UNKNOWN":
                return status_name

            with _pending_transfer_lock:
                current = _pending_transfers.get(pending_transfer_id)
                if current is None:
                    raise TransferEngineError(
                        f"pending transfer does not exist: {pending_transfer_id}"
                    )
                owned = set(current.registrations)
                terminal_state = current.terminal_state
            failures: list[tuple[int, Union[str, int]]] = []
            ordered_addresses = tuple(sorted(owned, reverse=True))
            for address in ordered_addresses:
                try:
                    result = cleanup_engine.unregister_memory(address)
                    if result != 0:
                        failures.append((address, result))
                    else:
                        with _pending_transfer_lock:
                            current = _pending_transfers.get(pending_transfer_id)
                            if current is None:
                                raise TransferEngineError(
                                    "pending transfer disappeared during registration "
                                    f"cleanup: {pending_transfer_id}"
                                )
                            current.registrations.discard(address)
                except BaseException as error:
                    with _pending_transfer_lock:
                        current = _pending_transfers.get(pending_transfer_id)
                        if current is not None:
                            current.ticket = _UndrainableCompletionUnknownTicket(
                                current.ticket
                            )
                            current.restart_required = True
                    detail = (
                        "pending transfer unregister_memory outcome is unknown; "
                        f"engine restart required: {error}"
                    )
                    if isinstance(error, Exception):
                        raise TransferEngineError(detail) from error
                    add_note = getattr(error, "add_note", None)
                    if callable(add_note):
                        add_note(detail)
                    raise
            if failures:
                raise TransferEngineError(
                    f"pending transfer registration cleanup failed: {failures}"
                )
            if terminal_state is None:
                terminal_state = (
                    TerminalTransferState.COMPLETED
                    if status_name == "COMPLETED"
                    else TerminalTransferState.FAILED_DRAINED
                )
            while True:
                with _pending_transfer_lock:
                    current = _pending_transfers.get(pending_transfer_id)
                    if current is None:
                        raise TransferEngineError(
                            f"pending transfer does not exist: {pending_transfer_id}"
                        )
                    if not current.allocation_tokens:
                        break
                    token = current.allocation_tokens[-1]
                try:
                    token.release_after_terminal(terminal_state)
                    with _pending_transfer_lock:
                        current = _pending_transfers.get(pending_transfer_id)
                        if current is None:
                            raise TransferEngineError(
                                "pending transfer disappeared during allocation "
                                f"release: {pending_transfer_id}"
                            )
                        if (
                            not current.allocation_tokens
                            or current.allocation_tokens[-1] is not token
                        ):
                            raise TransferEngineError(
                                "pending transfer allocation release order changed"
                            )
                        current.allocation_tokens = current.allocation_tokens[:-1]
                except BaseException as error:
                    with _pending_transfer_lock:
                        current = _pending_transfers.get(pending_transfer_id)
                        if current is not None:
                            current.ticket = _UndrainableCompletionUnknownTicket(
                                current.ticket
                            )
                            current.restart_required = True
                    detail = (
                        "pending transfer allocation lifetime release outcome is "
                        f"unknown; engine restart required: {error}"
                    )
                    if isinstance(error, Exception):
                        raise TransferEngineError(detail) from error
                    add_note = getattr(error, "add_note", None)
                    if callable(add_note):
                        add_note(detail)
                    raise
            with _pending_transfer_lock:
                _pending_transfers.pop(pending_transfer_id, None)
            return status_name
        finally:
            with _pending_transfer_lock:
                pending = _pending_transfers.get(pending_transfer_id)
                if pending is not None:
                    pending.draining = False
