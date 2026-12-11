"""Fail-closed adapter for the native Mooncake Store object boundary."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal, Optional, cast

from mooncake.reshard._typing import TypeAlias

from mooncake.reshard.weight._store.errors import WeightStoreError


StoreRecordType: TypeAlias = Literal["payload", "metadata"]
StoreConfigFactory: TypeAlias = Callable[[Sequence[str], StoreRecordType], object]
RangeResults: TypeAlias = tuple[tuple[tuple[int, ...], ...], ...]
RangedReadSnapshot: TypeAlias = object


@dataclass(frozen=True)
class _SnapshotWriteConfig:
    group_ids: list[str]
    data_type: str
    with_hard_pin: bool = True
    replica_num: int = 1


def default_config_factory(
    group_ids: Sequence[str], record_type: StoreRecordType
) -> object:
    """Build the RS native snapshot protection policy."""
    return _SnapshotWriteConfig(
        group_ids=list(group_ids),
        with_hard_pin=True,
        data_type="weight" if record_type == "payload" else "metadata",
    )


class StoreBackend:
    """Normalize the raw Store API to checked operations used by weight flows."""

    def __init__(self, raw: object) -> None:
        self._raw = raw

    def get(self, key: str) -> bytes:
        result = self._call("get", key)
        if isinstance(result, bytearray):
            return bytes(result)
        if isinstance(result, bytes):
            return result
        raise WeightStoreError(f"get returned invalid payload for {key}")

    def put(self, key: str, value: bytes, config: object) -> int:
        return self._status("put", key, value, config=config)

    def remove(self, key: str, *, force: bool) -> int:
        return self._status("remove", key, force=force)

    def is_exist(self, key: str) -> int:
        result = self._call("is_exist", key)
        if type(result) is bool:
            return int(result)
        if type(result) is not int:
            raise WeightStoreError(f"is_exist returned invalid status for {key}")
        return result

    def batch_is_exist(self, keys: Sequence[str]) -> Optional[tuple[int, ...]]:
        candidate = self._optional_method("batch_is_exist")
        if candidate is None:
            return None
        result = self._invoke(candidate, list(keys), operation="batch_is_exist")
        if type(result) is int:
            raise WeightStoreError(f"existence check failed: {result}")
        return self._int_sequence(result, "batch_is_exist")

    def batch_put_from(
        self,
        keys: Sequence[str],
        addresses: Sequence[int],
        sizes: Sequence[int],
        config: object,
    ) -> tuple[int, ...]:
        result = self._call(
            "batch_put_from",
            list(keys),
            list(addresses),
            list(sizes),
            config=config,
        )
        return self._int_sequence(result, "batch_put_from")

    def register_buffer(self, address: int, nbytes: int) -> int:
        return self._status("register_buffer", address, nbytes)

    def unregister_buffer(self, address: int) -> int:
        return self._status("unregister_buffer", address)

    def prepare_get_into_ranges_snapshot(
        self, keys: Sequence[str]
    ) -> Optional[RangedReadSnapshot]:
        prepare = self._optional_method("prepare_get_into_ranges_snapshot")
        read = self._optional_method("get_into_ranges_from_snapshot")
        if prepare is None and read is None:
            return None
        if prepare is None or read is None:
            raise WeightStoreError(
                "Store backend must expose both ranged-read snapshot methods"
            )
        unique_keys = list(dict.fromkeys(keys))
        snapshot = self._invoke(
            prepare,
            unique_keys,
            operation="prepare_get_into_ranges_snapshot",
        )
        if snapshot is None:
            raise WeightStoreError("Store returned an invalid ranged-read snapshot")
        return snapshot

    def get_into_ranges(
        self,
        addresses: Sequence[int],
        all_keys: Sequence[Sequence[str]],
        all_target_offsets: Sequence[Sequence[Sequence[int]]],
        all_source_offsets: Sequence[Sequence[Sequence[int]]],
        all_sizes: Sequence[Sequence[Sequence[int]]],
        *,
        snapshot: Optional[RangedReadSnapshot] = None,
    ) -> RangeResults:
        if snapshot is None:
            method = self._required_method("get_into_ranges")
            args: tuple[object, ...] = ()
            operation = "get_into_ranges"
        else:
            method = self._required_method("get_into_ranges_from_snapshot")
            args = (snapshot,)
            operation = "get_into_ranges_from_snapshot"
        kwargs: dict[str, object] = {}
        if snapshot is None and callable(getattr(self._raw, "_invoke", None)):
            # The native IPC path needs a finite span for each shared buffer.
            kwargs["buffer_sizes"] = [
                max(
                    (
                        offset + size
                        for offsets, sizes in zip(
                            target_groups, size_groups, strict=True
                        )
                        for offset, size in zip(offsets, sizes, strict=True)
                    ),
                    default=0,
                )
                for target_groups, size_groups in zip(
                    all_target_offsets, all_sizes, strict=True
                )
            ]
        result = self._invoke(
            method,
            *args,
            list(addresses),
            [list(keys) for keys in all_keys],
            [[list(offsets) for offsets in groups] for groups in all_target_offsets],
            [[list(offsets) for offsets in groups] for groups in all_source_offsets],
            [[list(sizes) for sizes in groups] for groups in all_sizes],
            operation=operation,
            **kwargs,
        )
        return self._range_results(result)

    def _status(self, method_name: str, *args: object, **kwargs: object) -> int:
        result = self._call(method_name, *args, **kwargs)
        if type(result) is not int:
            raise WeightStoreError(f"{method_name} returned an invalid status")
        return result

    def _call(self, method_name: str, *args: object, **kwargs: object) -> object:
        native_invoke = getattr(self._raw, "_invoke", None)
        if callable(native_invoke):
            if method_name in {"put", "batch_put_from"}:
                from mooncake.store.rs.store import _replication_kwargs

                config = kwargs.pop("config")
                if getattr(config, "with_hard_pin", False) is not True:
                    raise WeightStoreError(
                        "snapshot writes require hard-pinned objects"
                    )
                groups = getattr(config, "group_ids", None)
                data_type = str(getattr(config, "data_type", "")).lower()
                if (
                    not isinstance(groups, (list, tuple))
                    or not all(isinstance(group, str) and group for group in groups)
                    or data_type not in {"weight", "metadata"}
                ):
                    raise WeightStoreError("snapshot write configuration is invalid")
                expected_groups = 1 if method_name == "put" else len(args[0])
                if len(groups) != expected_groups:
                    raise WeightStoreError("snapshot groups must match the write items")
                kwargs.update(_replication_kwargs(config))
                kwargs.update(
                    group_ids=list(groups),
                    data_type=data_type,
                )
                if method_name == "batch_put_from":
                    keys, addresses, sizes = args
                    if not len(keys) == len(addresses) == len(sizes):
                        raise WeightStoreError("snapshot write argument counts differ")
                    args = (list(zip(keys, addresses, sizes)),)
                method_name = f"_snapshot_{method_name}"
            return self._invoke(
                native_invoke, method_name, *args, operation=method_name, **kwargs
            )
        method = self._required_method(method_name)
        return self._invoke(method, *args, operation=method_name, **kwargs)

    def _required_method(self, method_name: str) -> Callable[..., object]:
        method = self._optional_method(method_name)
        if method is None:
            raise WeightStoreError(f"Store backend does not implement {method_name}")
        return method

    def _optional_method(
        self,
        method_name: str,
    ) -> Optional[Callable[..., object]]:
        try:
            candidate = getattr(self._raw, method_name, None)
        except Exception as error:
            raise WeightStoreError(
                f"failed to access Store method {method_name}"
            ) from error
        if candidate is None:
            return None
        if not callable(candidate):
            raise WeightStoreError(f"Store attribute {method_name} is not callable")
        return candidate

    @staticmethod
    def _invoke(
        method: Callable[..., object],
        *args: object,
        operation: str,
        **kwargs: object,
    ) -> object:
        try:
            return method(*args, **kwargs)
        except Exception as error:
            raise WeightStoreError(f"{operation} failed: {error}") from error

    @staticmethod
    def _int_sequence(value: object, operation: str) -> tuple[int, ...]:
        if type(value) is int:
            raise WeightStoreError(f"{operation} failed: {value}")
        if isinstance(value, (str, bytes, bytearray)) or not isinstance(
            value, Sequence
        ):
            raise WeightStoreError(f"{operation} returned invalid result sequence")
        values = tuple(cast(Sequence[object], value))
        if any(type(item) is not int for item in values):
            raise WeightStoreError(f"{operation} returned non-integer status")
        return cast(tuple[int, ...], values)

    @classmethod
    def _range_results(cls, value: object) -> RangeResults:
        if type(value) is int:
            raise WeightStoreError(f"get_into_ranges failed: {value}")
        if isinstance(value, (str, bytes, bytearray)) or not isinstance(
            value, Sequence
        ):
            raise WeightStoreError("get_into_ranges returned invalid buffer result")
        buffers: list[tuple[tuple[int, ...], ...]] = []
        for buffer_result in cast(Sequence[object], value):
            buffers.append(cls._range_buffer_result(buffer_result))
        return tuple(buffers)

    @staticmethod
    def _range_buffer_result(value: object) -> tuple[tuple[int, ...], ...]:
        if isinstance(value, (str, bytes, bytearray)) or not isinstance(
            value, Sequence
        ):
            raise WeightStoreError("get_into_ranges returned invalid object result")
        groups: list[tuple[int, ...]] = []
        for group in cast(Sequence[object], value):
            groups.append(StoreBackend._int_sequence(group, "get_into_ranges"))
        return tuple(groups)


__all__ = [
    "RangeResults",
    "RangedReadSnapshot",
    "StoreBackend",
    "StoreConfigFactory",
    "StoreRecordType",
    "default_config_factory",
]
