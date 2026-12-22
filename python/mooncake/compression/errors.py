"""Explicit error types and per-item batch results for compression paths."""

from __future__ import annotations

from dataclasses import dataclass


class CompressionError(RuntimeError):
    """Base error for Mooncake client-side compression paths."""


class UnsupportedCapabilityError(CompressionError, NotImplementedError):
    """Raised when a backend, memory domain, or path is unavailable."""


class FormatMismatchError(CompressionError, ValueError):
    """Raised on corrupt frames, checksum failures, or profile mismatches."""


class CapacityExceededError(CompressionError, ValueError):
    """Raised when a payload or decoded output exceeds buffer capacity."""


class QuarantinedSlotError(CompressionError, RuntimeError):
    """Raised when accessing a slot quarantined after an unsettled failure."""


@dataclass(frozen=True)
class BatchItemResult:
    key: str
    ok: bool
    value: bytes | None = None
    bytes_read: int = 0
    error: Exception | None = None


class PartialBatchError(CompressionError):
    def __init__(
        self, msg: str, results: tuple[BatchItemResult, ...], failed: tuple[int, ...]
    ) -> None:
        super().__init__(msg)
        self.results = results
        self.failed_indices = failed


def clear_traceback(exc: BaseException) -> BaseException:
    exc.__traceback__ = None
    return exc
