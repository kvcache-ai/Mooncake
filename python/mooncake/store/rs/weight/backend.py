"""Fail-closed adapter for the native Mooncake Store object boundary."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Literal, Optional

from mooncake.reshard._typing import TypeAlias
from mooncake.reshard.weight._store.backend import StoreBackend as SharedStoreBackend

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


class StoreBackend(SharedStoreBackend):
    """Translate shared weight operations to the independent RS native API."""

    def put(self, key: str, value: bytes, config: object) -> int:
        return self._status("put", key, value, config=config)

    def is_exist(self, key: str) -> int:
        result = self._call("is_exist", key)
        if type(result) is bool:
            return int(result)
        if type(result) is not int:
            raise WeightStoreError(f"is_exist returned invalid status for {key}")
        return result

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
