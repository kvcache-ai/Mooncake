#!/usr/bin/env python3
"""Mooncake Store end-to-end KV benchmark."""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import ctypes
import importlib
import json
import logging
import math
import os
import random
import statistics
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable, Iterable, List, Optional


def load_store_module(backend: str):
    # The facade picks its implementation on first import, so select first.
    os.environ["MOONCAKE_STORE_BACKEND"] = backend
    return importlib.import_module(
        os.environ.get("MOONCAKE_STORE_MODULE", "mooncake.store")
    )


@contextmanager
def rs_nof_environment(args: argparse.Namespace):
    overrides = {
        "MC_STORE_RS_NOF_TARGETS": None,
        "MC_STORE_RS_NOF_REPLICA_COUNT": None,
    }
    if args.nof_replica_num and args.rs_nof_targets:
        with open(args.rs_nof_targets, encoding="utf-8") as targets:
            specs = json.load(targets)
        if not isinstance(specs, list) or len(specs) < args.nof_replica_num:
            raise ValueError(
                "--rs-nof-targets must contain at least --nof-replica-num targets"
            )
        overrides["MC_STORE_RS_NOF_TARGETS"] = json.dumps(specs)
        overrides["MC_STORE_RS_NOF_REPLICA_COUNT"] = str(args.nof_replica_num)
        args._rs_nof_target_specs = specs
    with temporary_environment(overrides):
        yield


@contextmanager
def temporary_environment(overrides: dict):
    previous = {name: os.environ.get(name) for name in overrides}
    try:
        for name, value in overrides.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        yield
    finally:
        for name, value in previous.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


LOG = logging.getLogger("store_kv_bench")


def nof_copy_only(args: argparse.Namespace) -> bool:
    return (
        args.nof_replica_num > 0
        and args.memory_replica_num == 0
        and args.dfs_replica_num == 0
        and args.io_api == "plain"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Mooncake Store end-to-end KV benchmark",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "--scenario",
        required=True,
        choices=[
            "verify_write",
            "fill",
            "write_perf",
            "read_perf",
            "mixed_rw",
            "metadata_smoke",
            "mixed_metadata",
            "remove_perf",
            "replay",
            "capabilities",
        ],
        help="Benchmark scenario to execute.",
    )

    parser.add_argument(
        "--store-backend",
        choices=["cpp", "rs"],
        default="cpp",
        help="Store implementation to drive: the C++ Store (cpp) or Store-RS (rs).",
    )
    parser.add_argument(
        "--rs-metadata-url",
        default="redis://127.0.0.1:6380",
        help="Store-RS metadata backend. Accepts redis:// or etcd://.",
    )
    parser.add_argument(
        "--rs-transport-metadata-url",
        default="P2PHANDSHAKE",
        help="Store-RS transfer engine metadata. Accepts P2PHANDSHAKE or redis://.",
    )
    parser.add_argument(
        "--rs-keyspace",
        default="",
        help="Store-RS metadata keyspace prefix. Empty uses the backend default.",
    )
    parser.add_argument(
        "--rs-route-control",
        choices=["embedded_wrh", "metadata_only"],
        default="embedded_wrh",
        help="Store-RS route control mode.",
    )

    parser.add_argument("--local-hostname", default="127.0.0.1:50071")
    parser.add_argument("--metadata-server", default="http://127.0.0.1:8080/metadata")
    parser.add_argument("--master-server", default="127.0.0.1:50051")
    parser.add_argument("--protocol", default="tcp")
    parser.add_argument("--device-name", default="")
    parser.add_argument("--global-segment-size", type=int, default=64 * 1024 * 1024)
    parser.add_argument("--local-buffer-size", type=int, default=32 * 1024 * 1024)
    parser.add_argument("--enable-ssd-offload", action="store_true")
    parser.add_argument(
        "--io-api",
        choices=["plain", "zcopy"],
        default="plain",
        help="plain uses put/get/put_batch/get_batch, zcopy uses put_from/get_into/batch_put_from/batch_get_into",
    )

    parser.add_argument("--numjobs", type=int, default=1)
    parser.add_argument("--iodepth", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=1)
    parser.add_argument(
        "--runtime", type=int, default=0, help="Seconds. 0 means object-count based."
    )
    parser.add_argument("--nr-objects", type=int, default=128)
    parser.add_argument("--write-objects", type=int, default=0)
    parser.add_argument(
        "--prepare-objects",
        type=int,
        default=0,
        help="Object count used by the prepare phase. 0 means reuse nr-objects.",
    )
    parser.add_argument("--object-id-start", type=int, default=0)
    parser.add_argument("--key-prefix", default="kvbench")
    parser.add_argument("--key-size", type=int, default=20)
    parser.add_argument("--value-size", type=int, default=4096)
    parser.add_argument("--rand-seed", type=int, default=1)
    parser.add_argument("--put-pct", type=int, default=40)
    parser.add_argument("--get-pct", type=int, default=40)
    parser.add_argument("--exist-pct", type=int, default=10)
    parser.add_argument("--remove-pct", type=int, default=10)
    parser.add_argument("--latency-sample-rate", type=int, default=100)
    parser.add_argument("--output-dir", default="")
    parser.add_argument(
        "--journal", choices=["none", "failures", "all"], default="failures"
    )
    parser.add_argument("--summary-json", default="")
    parser.add_argument("--replay-file", default="")
    parser.add_argument("--tenant-id", default="default")

    parser.add_argument("--memory-replica-num", type=int, default=1)
    parser.add_argument("--nof-replica-num", type=int, default=0)
    parser.add_argument(
        "--rs-nof-targets",
        default="",
        help="JSON file describing exclusive Store-RS SPDK NoF targets.",
    )
    parser.add_argument("--dfs-replica-num", type=int, default=0)

    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--pattern", default="")
    parser.add_argument(
        "--prepare-mode",
        choices=["auto", "none", "write", "local_disk"],
        default="auto",
        help="local_disk reads an existing LOCAL_DISK-only dataset without writing.",
    )
    parser.add_argument(
        "--read-pattern",
        choices=["sequential", "scattered"],
        default="sequential",
        help="Object ID order for --prepare-mode local_disk.",
    )
    parser.add_argument(
        "--read-stride", type=int, help="ID stride for scattered reads."
    )
    parser.add_argument("--rwmixread", type=int, default=70)

    parser.add_argument(
        "--phase-gap-mode",
        choices=["none", "sleep", "manual", "file"],
        default="none",
    )
    parser.add_argument("--phase-gap-sec", type=int, default=0)
    parser.add_argument("--phase-gap-file", default="")
    parser.add_argument("--phase-gap-timeout-sec", type=int, default=600)
    parser.add_argument("--log-level", default="INFO")
    return parser


def setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def capability_status(state: str, reason: str) -> dict:
    return {
        "capability": state,
        "result": {
            "not_configured": "SKIP_NOT_CONFIGURED",
            "not_implemented": "SKIP_NOT_IMPLEMENTED",
        }.get(state),
        "reason": reason,
    }


def probe_nof_capabilities(args: argparse.Namespace) -> dict:
    """Report NoF support without setting up a client or contacting a target."""
    if args.store_backend == "rs":
        state = "not_configured"
        reason = "Set --rs-nof-targets and --nof-replica-num to configure NoF copy I/O."
        if args.nof_replica_num > 0 and args.rs_nof_targets:
            module = load_store_module("rs")
            if getattr(module, "NOF_ENABLED", False):
                state = "supported"
                reason = "The Store-RS Python build enables SPDK NoF targets."
            else:
                reason = (
                    "Rebuild the Store-RS Python extension with the nof-spdk feature."
                )
        return {
            "nof_replica_count": capability_status(state, reason),
            "nof_promotion": capability_status(
                "not_implemented", "Store-RS does not implement NoF promotion."
            ),
            "nof_zero_copy_read": capability_status(
                "not_implemented", "Store-RS does not implement NoF zero-copy reads."
            ),
            "nof_zero_copy_write": capability_status(
                "not_implemented", "No dedicated NoF zero-copy write workload exists."
            ),
        }

    state = "not_configured"
    reason = "Set --nof-replica-num > 0 and install a USE_NOF=ON C++ Store build."
    if args.nof_replica_num > 0:
        module = load_store_module(args.store_backend)
        nof_enabled = getattr(module, "NOF_ENABLED", None)
        if nof_enabled is True:
            state = "supported"
            reason = "The C++ Store build enables NoF and NoF replicas are requested."
        elif nof_enabled is False:
            reason = "The C++ Store was built with USE_NOF=OFF."
        else:
            reason = "This C++ Store binding does not report NOF_ENABLED; rebuild it."

    promotion = capability_status(state, reason)
    if state == "supported" and args.memory_replica_num == 0:
        promotion = capability_status(
            "not_configured", "NoF promotion requires --memory-replica-num > 0."
        )
    zero_copy_read = capability_status(state, reason)
    if state == "supported" and args.io_api != "zcopy":
        zero_copy_read = capability_status(
            "not_configured", "NoF zero-copy reads require --io-api=zcopy."
        )
    return {
        "nof_replica_count": capability_status(state, reason),
        "nof_promotion": promotion,
        "nof_zero_copy_read": zero_copy_read,
        "nof_zero_copy_write": capability_status(
            "not_implemented", "No dedicated NoF zero-copy write workload exists."
        ),
    }


def report_capabilities(args: argparse.Namespace) -> None:
    if min(args.memory_replica_num, args.nof_replica_num, args.dfs_replica_num) < 0:
        raise ValueError("replica counts must be >= 0")
    report = {
        "schema_version": 1,
        "scenario": "capabilities",
        "backend": summarize_backend(args),
        "capabilities": probe_nof_capabilities(args),
    }
    # A supported capability has no result until an I/O workload actually runs.
    print(json.dumps(report, indent=2))
    path = args.summary_json
    if not path and args.output_dir:
        path = os.path.join(args.output_dir, "summary.json")
    if path:
        write_json_atomic(path, report)


@dataclass
class PhaseStats:
    name: str
    request_latencies: List[float] = field(default_factory=list)
    requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    kvs: int = 0
    successful_kvs: int = 0
    failed_kvs: int = 0
    misses: int = 0
    verify_failures: int = 0
    bytes_processed: int = 0
    error_counts: Counter = field(default_factory=Counter)
    start_time: float = 0.0
    end_time: float = 0.0
    dataset_exhausted: bool = False
    latency_seen: int = 0


@dataclass
class RequestResult:
    request_ok: bool
    kv_successes: int
    kv_failures: int
    bytes_processed: int
    successful_object_ids: List[int] = field(default_factory=list)
    misses: int = 0
    verify_failures: int = 0
    error_counts: Counter = field(default_factory=Counter)


METADATA_OPERATIONS = ("put", "get", "exist", "remove")


def validate_operation_percentages(weights: dict) -> None:
    if set(weights) != set(METADATA_OPERATIONS):
        raise ValueError(f"operation percentages require {METADATA_OPERATIONS}")
    if any(not isinstance(value, int) or value < 0 for value in weights.values()):
        raise ValueError("operation percentages must be non-negative integers")
    if sum(weights.values()) != 100:
        raise ValueError("operation percentages must sum to 100")


def choose_metadata_operations(
    seed: int, lane: int, count: int, weights: dict
) -> List[str]:
    validate_operation_percentages(weights)
    rng = random.Random(seed + lane)
    boundaries = []
    total = 0
    for operation in METADATA_OPERATIONS:
        total += weights[operation]
        boundaries.append((total, operation))
    result = []
    for _ in range(count):
        choice = rng.randrange(100)
        result.append(
            next(operation for limit, operation in boundaries if choice < limit)
        )
    return result


class MetadataLaneModel:
    def __init__(self):
        self._present = set()

    def is_present(self, object_id: int) -> bool:
        return object_id in self._present

    def record(self, object_id: int, operation: str, success: bool) -> None:
        if not success:
            return
        if operation == "put":
            self._present.add(object_id)
        elif operation == "remove":
            self._present.discard(object_id)


class LatencySampler:
    def __init__(self, rate: int):
        if rate <= 0:
            raise ValueError("latency sample rate must be > 0")
        self.rate = rate
        self.seen = 0
        self.samples = []

    def add(self, value: float) -> None:
        if self.seen % self.rate == 0:
            self.samples.append(value)
        self.seen += 1


def write_jsonl(path, records: Iterable[dict]) -> None:
    os.makedirs(os.path.dirname(os.fspath(path)) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as output:
        for record in records:
            output.write(json.dumps(record, sort_keys=True) + "\n")


def read_replay(path) -> List[dict]:
    required = {
        "schema_version",
        "op_id",
        "lane",
        "op",
        "object_id",
        "key",
        "invoke_ns",
        "return_ns",
        "result",
    }
    records = []
    with open(path, encoding="utf-8") as input_file:
        for line_number, line in enumerate(input_file, 1):
            if not line.strip():
                continue
            record = json.loads(line)
            missing = required - set(record)
            if (
                missing
                or record.get("schema_version") != 1
                or record.get("op") not in METADATA_OPERATIONS
            ):
                raise ValueError(
                    f"invalid replay record at line {line_number}: missing={sorted(missing)}"
                )
            records.append(record)
    return records


def write_json_atomic(path, value: dict) -> None:
    path = os.fspath(path)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    temporary = path + ".tmp"
    with open(temporary, "w", encoding="utf-8") as output:
        json.dump(value, output, sort_keys=True)
        output.write("\n")
    os.replace(temporary, path)


class PayloadFactory:
    def __init__(self, value_size: int, pattern: bytes):
        self.value_size = value_size
        self.pattern = pattern
        self._default_cache: dict[int, bytes] = {}
        self._pattern_payload = self._repeat(pattern) if pattern else b""

    def _repeat(self, token: bytes) -> bytes:
        repeat = (self.value_size + len(token) - 1) // len(token)
        return (token * repeat)[: self.value_size]

    def build(self, object_id: int) -> bytes:
        if self.pattern:
            return self._pattern_payload
        fill_byte = object_id & 0xFF
        payload = self._default_cache.get(fill_byte)
        if payload is None:
            payload = bytes([fill_byte]) * self.value_size
            self._default_cache[fill_byte] = payload
        return payload

    def verify_payload(self, object_id: int, payload: bytes) -> bool:
        return payload == self.build(object_id)


class DatasetState:
    def __init__(self, object_id_start: int):
        self.write_lock = threading.Lock()
        self.ids_lock = threading.Lock()
        self.cursor_lock = threading.Lock()
        self.next_write_id = object_id_start
        self.prepared_ids: tuple[int, ...] = ()
        self.written_ids: tuple[int, ...] = ()
        self.read_cursor = 0

    def reserve_write_ids(self, count: int, upper_bound: int) -> List[int]:
        with self.write_lock:
            if self.next_write_id >= upper_bound:
                return []
            end = min(self.next_write_id + count, upper_bound)
            ids = list(range(self.next_write_id, end))
            self.next_write_id = end
            return ids

    def mark_prepared(self, ids: Iterable[int]) -> None:
        ids = tuple(ids)
        if not ids:
            return
        with self.ids_lock:
            self.prepared_ids = self.prepared_ids + ids
            self.written_ids = self.written_ids + ids

    def mark_runtime_written(self, ids: Iterable[int]) -> None:
        ids = tuple(ids)
        if not ids:
            return
        with self.ids_lock:
            self.written_ids = self.written_ids + ids

    def written_count(self) -> int:
        with self.ids_lock:
            return len(self.written_ids)

    def snapshot_written_ids(self) -> List[int]:
        with self.ids_lock:
            return list(self.written_ids)

    def next_read_ids(
        self,
        count: int,
        *,
        loop: bool,
        sequential: bool,
        rng,
        source: str = "written",
    ) -> List[int]:
        with self.ids_lock:
            readable_ids = (
                self.prepared_ids if source == "prepared" else self.written_ids
            )
        if not readable_ids:
            return []
        if sequential:
            with self.cursor_lock:
                result = []
                for _ in range(count):
                    if self.read_cursor >= len(readable_ids):
                        if not loop:
                            break
                        self.read_cursor = 0
                    result.append(readable_ids[self.read_cursor])
                    self.read_cursor += 1
                return result
        return [readable_ids[rng.randrange(len(readable_ids))] for _ in range(count)]


def parse_pattern(pattern_text: str) -> bytes:
    if not pattern_text:
        return b""
    if pattern_text.startswith("0x"):
        hex_text = pattern_text[2:]
        if len(hex_text) % 2 != 0:
            raise ValueError("hex pattern length must be even")
        return bytes.fromhex(hex_text)
    return pattern_text.encode("utf-8")


def make_key(prefix: str, key_size: int, object_id: int) -> str:
    suffix = f"{object_id:016d}"
    if key_size < len(suffix):
        raise ValueError(
            f"key_size={key_size} is smaller than suffix length {len(suffix)}"
        )
    prefix_space = key_size - len(suffix)
    prefix_part = prefix[:prefix_space].ljust(prefix_space, "_")
    return f"{prefix_part}{suffix}"


class StoreSession:
    def __init__(
        self,
        args: argparse.Namespace,
        lane_id: int,
        payload_factory: PayloadFactory,
        store_obj,
        replica_config,
        zcopy: Optional["ZcopyBufferView"] = None,
    ):
        self.args = args
        self.lane_id = lane_id
        self.payload_factory = payload_factory
        self.store = store_obj
        self.config = replica_config
        self._zcopy = zcopy

    def close(self) -> None:
        self._zcopy = None

    def put_ids(self, object_ids: List[int]) -> RequestResult:
        keys = [
            make_key(self.args.key_prefix, self.args.key_size, object_id)
            for object_id in object_ids
        ]
        ret_codes = self._put_keys(keys, object_ids)

        errors: Counter = Counter()
        success_ids: List[int] = []
        if self.args.io_api == "plain" and not (
            len(object_ids) == 1 and self.args.batch_size == 1
        ):
            ret = ret_codes[0]
            if ret == 0:
                success_ids.extend(object_ids)
            else:
                errors[ret] += 1
        else:
            for object_id, ret in zip(object_ids, ret_codes):
                if ret == 0:
                    success_ids.append(object_id)
                else:
                    errors[ret] += 1
        request_ok = len(success_ids) == len(object_ids)
        return RequestResult(
            request_ok=request_ok,
            kv_successes=len(success_ids),
            kv_failures=len(object_ids) - len(success_ids),
            bytes_processed=len(success_ids) * self.args.value_size,
            successful_object_ids=success_ids,
            error_counts=errors,
        )

    def get_ids(self, object_ids: List[int], verify: bool) -> RequestResult:
        keys = [
            make_key(self.args.key_prefix, self.args.key_size, object_id)
            for object_id in object_ids
        ]
        errors: Counter = Counter()
        kv_successes = 0
        misses = 0
        verify_failures = 0
        if self.args.io_api == "plain":
            payloads = self._get_payloads_plain(keys)
            for object_id, payload in zip(object_ids, payloads):
                if payload in (None, b""):
                    misses += 1
                    errors["MISS"] += 1
                    continue
                if verify and not self.payload_factory.verify_payload(
                    object_id, payload
                ):
                    verify_failures += 1
                    errors["VERIFY_FAIL"] += 1
                    continue
                kv_successes += 1
        else:
            assert self._zcopy is not None
            lengths = self._get_lengths_zcopy(keys, len(object_ids))
            strict = self.args.prepare_mode == "local_disk"
            if strict and len(lengths) != len(keys):
                raise RuntimeError(
                    f"expected {len(keys)} lengths, received {len(lengths)}"
                )
            for slot, (object_id, length) in enumerate(zip(object_ids, lengths)):
                if length < 0:
                    if self.store.is_exist(keys[slot]) == 0:
                        misses += 1
                        errors["MISS"] += 1
                    else:
                        errors[length] += 1
                    continue
                if strict and length != self.args.value_size:
                    raise RuntimeError(
                        f"object {object_id}: expected {self.args.value_size} bytes, received {length}"
                    )
                payload = self._zcopy.read_bytes(slot, length)
                if verify:
                    if length != self.args.value_size:
                        verify_failures += 1
                        errors["VERIFY_SIZE_MISMATCH"] += 1
                        continue
                    if not self.payload_factory.verify_payload(object_id, payload):
                        verify_failures += 1
                        errors["VERIFY_FAIL"] += 1
                        continue
                kv_successes += 1

        kv_failures = len(object_ids) - kv_successes
        return RequestResult(
            request_ok=(kv_failures == 0),
            kv_successes=kv_successes,
            kv_failures=kv_failures,
            bytes_processed=kv_successes * self.args.value_size,
            misses=misses,
            verify_failures=verify_failures,
            error_counts=errors,
        )

    def metadata_operation(
        self, operation: str, object_id: int, expected_present: bool
    ):
        key = make_key(self.args.key_prefix, self.args.key_size, object_id)
        result_code = 0
        actual_present = expected_present
        bytes_processed = 0
        success = False
        verify_failures = 0

        if operation == "put":
            payload = self.payload_factory.build(object_id)
            result_code = self.store.put(key, payload, config=self.config)
            actual_present = result_code == 0 or self.store.is_exist(key) == 1
            success = result_code == 0 or (expected_present and actual_present)
            bytes_processed = len(payload) if success else 0
        elif operation == "get":
            payload = self.store.get(key)
            actual_present = payload not in (None, b"")
            success = actual_present == expected_present
            if actual_present and not self.payload_factory.verify_payload(
                object_id, payload
            ):
                success = False
                verify_failures = 1
                result_code = "VERIFY_FAIL"
            elif not success:
                result_code = "PRESENCE_MISMATCH"
            bytes_processed = len(payload) if actual_present else 0
        elif operation == "exist":
            result_code = self.store.is_exist(key)
            actual_present = result_code == 1
            success = result_code >= 0 and actual_present == expected_present
        elif operation == "remove":
            result_code = self.store.remove(key)
            existence_result = self.store.is_exist(key)
            actual_present = existence_result == 1
            success = existence_result == 0 and (
                result_code == 0 or not expected_present
            )
            if existence_result < 0:
                result_code = existence_result
        else:
            raise ValueError(f"unsupported metadata operation: {operation}")

        errors = Counter()
        if not success:
            errors[result_code] += 1
        return (
            RequestResult(
                request_ok=success,
                kv_successes=int(success),
                kv_failures=int(not success),
                bytes_processed=bytes_processed,
                verify_failures=verify_failures,
                error_counts=errors,
            ),
            actual_present,
            result_code,
        )

    def _put_keys(self, keys: List[str], object_ids: List[int]) -> List[int]:
        values = [self.payload_factory.build(object_id) for object_id in object_ids]
        if self.args.io_api == "plain":
            if len(object_ids) == 1 and self.args.batch_size == 1:
                results = [self.store.put(keys[0], values[0], config=self.config)]
            else:
                results = [self.store.put_batch(keys, values, config=self.config)]
            if nof_copy_only(self.args) and all(result == 0 for result in results):
                # Include the DRAM -> NoF handoff and its checks in the timed
                # request. A successful hot put alone is not a NoF write.
                if self.args.store_backend == "rs":
                    result = self.store.debug_evict_all()
                    if (
                        not result["completed"]
                        or result["remaining_hot_replicas"]
                        or result["dropped_without_cold"]
                    ):
                        raise RuntimeError(f"NoF handoff failed: {result}")
                self._verify_nof_routes(keys)
            return results

        assert self._zcopy is not None
        ptrs = self._zcopy.fill_write_buffers(values)
        sizes = [len(value) for value in values]
        if len(object_ids) == 1 and self.args.batch_size == 1:
            return [self.store.put_from(keys[0], ptrs[0], sizes[0], config=self.config)]
        return list(self.store.batch_put_from(keys, ptrs, sizes, config=self.config))

    def _verify_nof_routes(
        self, keys: List[str], *, allow_missing: bool = False
    ) -> None:
        for key in keys:
            if self.args.store_backend == "cpp":
                replicas = self.store.get_replica_desc(key)
                if not replicas and allow_missing:
                    continue
                if len(replicas) != self.args.nof_replica_num or not all(
                    replica.is_nof_replica() and replica.status.name == "COMPLETE"
                    for replica in replicas
                ):
                    raise RuntimeError(f"expected NoF-only replicas for {key}")
                continue
            route = self.store.query_route(key)
            if route is None and allow_missing:
                continue
            backing = (route or {}).get("nof_backing")
            if (
                not backing
                or route.get("state") != "Active"
                or backing["state"] != "Materialized"
                or backing["replica_count"] != self.args.nof_replica_num
                or route["replicas"]
            ):
                raise RuntimeError(
                    f"expected a materialized NoF-only route for {key}: {route}"
                )

    def _get_payloads_plain(self, keys: List[str]) -> List[bytes]:
        if nof_copy_only(self.args):
            self._verify_nof_routes(keys, allow_missing=True)
        if len(keys) == 1 and self.args.batch_size == 1:
            return [self.store.get(keys[0])]
        return list(self.store.get_batch(keys))

    def _get_lengths_zcopy(self, keys: List[str], slot_count: int) -> List[int]:
        assert self._zcopy is not None
        ptrs = self._zcopy.prepare_read_buffers(slot_count)
        sizes = [self.args.value_size] * slot_count
        if slot_count == 1 and self.args.batch_size == 1:
            return [self.store.get_into(keys[0], ptrs[0], sizes[0])]
        return list(self.store.batch_get_into(keys, ptrs, sizes))


class ZcopyBufferPool:
    def __init__(
        self,
        store_obj,
        buffer_pool,
        value_size: int,
        slots: int,
        local_buffer_size: int,
        external: bool = False,
    ):
        self.store = store_obj
        self.external = external
        self.value_size = value_size
        self.slots = slots
        self.total_size = self.value_size * self.slots
        self._pool = None
        self._lease = None
        self._external = None
        self.base_ptr = 0

        if external:
            # Store-RS tracks put_from buffers in a tenant-scoped registration
            # table, and its local scratch pool is already registered with the
            # transfer engine. Allocate and register a dedicated region.
            self._external = ctypes.create_string_buffer(self.total_size)
            self.base_ptr = ctypes.addressof(self._external)
            ret = self.store.register_buffer(self.base_ptr, self.total_size)
            if ret != 0:
                self.base_ptr = 0
                self._external = None
                raise RuntimeError(f"register_buffer failed: {ret}")
            return

        if self.total_size > local_buffer_size:
            raise ValueError(
                "zcopy pool requires "
                f"{self.total_size} bytes, but --local-buffer-size is "
                f"{local_buffer_size}; increase --local-buffer-size"
            )
        self._pool = buffer_pool(self.store, max_bytes=local_buffer_size, max_regions=1)
        try:
            self._lease = self._pool.acquire(self.total_size, block=False)
        except Exception:
            self._pool.close()
            self._pool = None
            raise
        self.base_ptr = self._lease.ptr

    def close(self) -> None:
        if self.external:
            if self.base_ptr:
                try:
                    self.store.unregister_buffer(self.base_ptr)
                except Exception:
                    LOG.debug("unregister_buffer failed", exc_info=True)
            self.base_ptr = 0
            self._external = None
            return
        self.base_ptr = 0
        if self._lease is not None:
            self._lease.release()
            self._lease = None
        if self._pool is not None:
            self._pool.close()
            self._pool = None

    def slot_ptr(self, slot: int) -> int:
        if slot < 0 or slot >= self.slots:
            raise IndexError(f"zcopy slot {slot} is out of range [0, {self.slots})")
        return self.base_ptr + slot * self.value_size


class ZcopyBufferView:
    def __init__(self, pool: ZcopyBufferPool, slot_offset: int, slots: int):
        self.pool = pool
        self.slot_offset = slot_offset
        self.slots = slots

    def _slot_ptr(self, slot: int) -> int:
        if slot < 0 or slot >= self.slots:
            raise IndexError(
                f"zcopy view slot {slot} is out of range [0, {self.slots})"
            )
        return self.pool.slot_ptr(self.slot_offset + slot)

    def fill_write_buffers(self, payloads: List[bytes]) -> List[int]:
        ptrs: List[int] = []
        for slot, payload in enumerate(payloads):
            if len(payload) > self.pool.value_size:
                raise ValueError(
                    f"Payload size {len(payload)} exceeds slot size {self.pool.value_size}"
                )
            ptr = self._slot_ptr(slot)
            ctypes.memmove(ptr, payload, len(payload))
            ptrs.append(ptr)
        return ptrs

    def prepare_read_buffers(self, slot_count: int) -> List[int]:
        ptrs: List[int] = []
        for slot in range(slot_count):
            ptr = self._slot_ptr(slot)
            ctypes.memset(ptr, 0, self.pool.value_size)
            ptrs.append(ptr)
        return ptrs

    def read_bytes(self, slot: int, size: int) -> bytes:
        if size > self.pool.value_size:
            raise ValueError(
                f"Read size {size} exceeds slot size {self.pool.value_size}"
            )
        return ctypes.string_at(self._slot_ptr(slot), size)


class StoreRuntime:
    def __init__(self, args: argparse.Namespace, lane_count: int):
        self.lane_count = lane_count
        self.is_rs = args.store_backend == "rs"
        self.module = load_store_module(args.store_backend)
        self.store = self.module.MooncakeDistributedStore()
        setup_ret = self._setup(args)
        if setup_ret != 0:
            raise RuntimeError(f"setup failed: {setup_ret}")
        self.replica_config = self._replica_config(args)

        self.zcopy_pool: Optional[ZcopyBufferPool] = None
        if args.io_api == "zcopy":
            slots = max(1, args.batch_size) * lane_count
            self.zcopy_pool = ZcopyBufferPool(
                self.store,
                self.module.BufferPool,
                args.value_size,
                slots,
                args.local_buffer_size,
                external=self.is_rs,
            )

    def _replica_config(self, args: argparse.Namespace):
        config = self.module.ReplicateConfig()
        config.replica_num = args.memory_replica_num
        if self.is_rs and args.nof_replica_num:
            # Store-RS stages each write through one hot replica and drains it
            # before acknowledging the benchmark request.
            config.replica_num = 1
        # C++ carries NoF in its per-put config; Store-RS configures NoF targets
        # and replication when constructing the runtime.
        if hasattr(config, "nof_replica_num"):
            config.nof_replica_num = args.nof_replica_num
        if hasattr(config, "dfs_replica_num"):
            config.dfs_replica_num = args.dfs_replica_num
        return config

    def _setup(self, args: argparse.Namespace) -> int:
        if self.is_rs:
            LOG.info(
                "store-rs setup: metadata_url=%s transport_metadata_url=%s "
                "keyspace=%s route_control=%s replica_count=%d",
                args.rs_metadata_url,
                args.rs_transport_metadata_url,
                args.rs_keyspace or "<default>",
                args.rs_route_control,
                args.memory_replica_num,
            )
            with rs_nof_environment(args):
                return self.store.setup(
                    args.local_hostname,
                    args.rs_transport_metadata_url,
                    args.global_segment_size,
                    args.local_buffer_size,
                    args.protocol,
                    args.device_name,
                    args.rs_metadata_url,
                    tenant=args.tenant_id,
                    replica_count=1
                    if args.nof_replica_num
                    else args.memory_replica_num,
                    keyspace=args.rs_keyspace or None,
                    route_control=args.rs_route_control,
                )
        LOG.info(
            "cpp store setup: metadata_server=%s master=%s protocol=%s",
            args.metadata_server,
            args.master_server,
            args.protocol,
        )
        local_disk = args.prepare_mode == "local_disk"
        if local_disk and os.getenv("MC_STORE_LOCAL_HOT_CACHE_SIZE"):
            LOG.warning("Disabling MC_STORE_LOCAL_HOT_CACHE_SIZE for LOCAL_DISK reads")
        overrides = (
            {"MC_STORE_LOCAL_HOT_CACHE_SIZE": None}
            if nof_copy_only(args) or local_disk
            else {}
        )
        with temporary_environment(overrides):
            return self.store.setup(
                args.local_hostname,
                args.metadata_server,
                args.global_segment_size,
                args.local_buffer_size,
                args.protocol,
                args.device_name,
                args.master_server,
                enable_ssd_offload=args.enable_ssd_offload,
            )

    def make_session(
        self,
        args: argparse.Namespace,
        lane_id: int,
        payload_factory: PayloadFactory,
    ) -> StoreSession:
        zcopy_view: Optional[ZcopyBufferView] = None
        if self.zcopy_pool is not None:
            slots_per_lane = max(1, args.batch_size)
            zcopy_view = ZcopyBufferView(
                self.zcopy_pool, lane_id * slots_per_lane, slots_per_lane
            )
        return StoreSession(
            args,
            lane_id,
            payload_factory,
            self.store,
            self.replica_config,
            zcopy_view,
        )

    def close(self) -> None:
        if self.zcopy_pool is not None:
            self.zcopy_pool.close()
            self.zcopy_pool = None
        if hasattr(self.store, "close"):
            try:
                self.store.close()
            except Exception:
                LOG.debug("shared store close failed", exc_info=True)
        elif hasattr(self.store, "tearDownAll"):
            try:
                self.store.tearDownAll()
            except Exception:
                LOG.debug("shared tearDownAll failed", exc_info=True)


def summarize_backend(args: argparse.Namespace) -> dict:
    """Describe the backend and workload settings needed to reproduce a run."""
    common = {
        "protocol": args.protocol,
        "tenant": args.tenant_id,
        "replica_num": args.memory_replica_num,
        "nof_replica_num": args.nof_replica_num,
        "dfs_replica_num": args.dfs_replica_num,
        "io_api": args.io_api,
        "global_segment_size": args.global_segment_size,
        "local_buffer_size": args.local_buffer_size,
        "nof_copy_only": nof_copy_only(args),
    }
    if args.store_backend == "rs":
        return {
            "store": "rs",
            "metadata": args.rs_metadata_url,
            "transport_metadata": args.rs_transport_metadata_url,
            "routing": args.rs_route_control,
            "keyspace": args.rs_keyspace or None,
            "nof_targets_file": args.rs_nof_targets or None,
            "nof_targets": getattr(args, "_rs_nof_target_specs", None),
            "nof_write_completion": "materialized_no_hot_replicas"
            if args.nof_replica_num
            else None,
            **common,
        }
    return {
        "store": "cpp",
        "metadata_server": args.metadata_server,
        "master_server": args.master_server,
        "routing": "master",
        "keyspace": None,
        **common,
    }


def merge_stats(name: str, stats_list: List[PhaseStats]) -> PhaseStats:
    merged = PhaseStats(name=name)
    if not stats_list:
        return merged
    merged.start_time = min(
        (s.start_time for s in stats_list if s.start_time), default=0.0
    )
    merged.end_time = max((s.end_time for s in stats_list if s.end_time), default=0.0)
    for stats in stats_list:
        merged.request_latencies.extend(stats.request_latencies)
        merged.latency_seen += stats.latency_seen
        merged.requests += stats.requests
        merged.successful_requests += stats.successful_requests
        merged.failed_requests += stats.failed_requests
        merged.kvs += stats.kvs
        merged.successful_kvs += stats.successful_kvs
        merged.failed_kvs += stats.failed_kvs
        merged.misses += stats.misses
        merged.verify_failures += stats.verify_failures
        merged.bytes_processed += stats.bytes_processed
        merged.error_counts.update(stats.error_counts)
        merged.dataset_exhausted = merged.dataset_exhausted or stats.dataset_exhausted
    return merged


def percentile(values: List[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * p
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def summarize_stats(stats: PhaseStats) -> dict:
    duration = max(stats.end_time - stats.start_time, 0.0)
    return {
        "requests": stats.requests,
        "successful_requests": stats.successful_requests,
        "failed_requests": stats.failed_requests,
        "kvs": stats.kvs,
        "successful_kvs": stats.successful_kvs,
        "failed_kvs": stats.failed_kvs,
        "misses": stats.misses,
        "verify_failures": stats.verify_failures,
        "bytes": stats.bytes_processed,
        "duration_sec": duration,
        "req_per_sec": (stats.requests / duration) if duration > 0 else 0.0,
        "kv_per_sec": (stats.kvs / duration) if duration > 0 else 0.0,
        "MiB_per_sec": (stats.bytes_processed / duration / (1024 * 1024))
        if duration > 0
        else 0.0,
        "lat_mean_ms": statistics.mean(stats.request_latencies) * 1000
        if stats.request_latencies
        else 0.0,
        "lat_p50_ms": percentile(stats.request_latencies, 0.50) * 1000,
        "lat_p95_ms": percentile(stats.request_latencies, 0.95) * 1000,
        "lat_p99_ms": percentile(stats.request_latencies, 0.99) * 1000,
        "latency_samples": len(stats.request_latencies),
        "dataset_exhausted": stats.dataset_exhausted,
        "error_counts": dict(stats.error_counts),
    }


def log_phase_stats(stats: PhaseStats) -> None:
    summary = summarize_stats(stats)
    LOG.info("=== phase %s ===", stats.name)
    LOG.info(
        "requests=%d successful_requests=%d failed_requests=%d kvs=%d successful_kvs=%d failed_kvs=%d",
        summary["requests"],
        summary["successful_requests"],
        summary["failed_requests"],
        summary["kvs"],
        summary["successful_kvs"],
        summary["failed_kvs"],
    )
    LOG.info(
        "misses=%d verify_failures=%d bytes=%d duration=%.3fs req/s=%.2f kv/s=%.2f MiB/s=%.2f",
        summary["misses"],
        summary["verify_failures"],
        summary["bytes"],
        summary["duration_sec"],
        summary["req_per_sec"],
        summary["kv_per_sec"],
        summary["MiB_per_sec"],
    )
    LOG.info(
        "lat_mean=%.3fms lat_p50=%.3fms lat_p95=%.3fms lat_p99=%.3fms dataset_exhausted=%s",
        summary["lat_mean_ms"],
        summary["lat_p50_ms"],
        summary["lat_p95_ms"],
        summary["lat_p99_ms"],
        summary["dataset_exhausted"],
    )
    if summary["error_counts"]:
        LOG.info("errors=%s", summary["error_counts"])


class BenchmarkRunner:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.pattern = parse_pattern(args.pattern)
        self.payload_factory = PayloadFactory(args.value_size, self.pattern)
        self.dataset = DatasetState(args.object_id_start)
        self.lane_count = args.numjobs * args.iodepth
        self._sessions: Optional[List[StoreSession]] = None
        self._runtime: Optional[StoreRuntime] = None
        self.capability: Optional[dict] = None
        self.local_disk_read: Optional[dict] = None
        self._journal_records: List[List[dict]] = [[] for _ in range(self.lane_count)]
        self._validate_args()

    def _validate_args(self) -> None:
        if (
            min(
                self.args.memory_replica_num,
                self.args.nof_replica_num,
                self.args.dfs_replica_num,
            )
            < 0
        ):
            raise ValueError("replica counts must be >= 0")
        if self.args.numjobs <= 0 or self.args.iodepth <= 0:
            raise ValueError("numjobs and iodepth must be > 0")
        if self.args.batch_size <= 0:
            raise ValueError("batch-size must be > 0")
        if self.args.value_size <= 0:
            raise ValueError("value-size must be > 0")
        if nof_copy_only(self.args) and self.args.value_size % 4096:
            raise ValueError("NoF copy comparison requires a 4 KiB-aligned value-size")
        if self.args.key_size <= 0:
            raise ValueError("key-size must be > 0")
        if self.args.nr_objects <= 0:
            raise ValueError("nr-objects must be > 0")
        if self.args.write_objects < 0:
            raise ValueError("write-objects must be >= 0")
        if self.args.prepare_objects < 0:
            raise ValueError("prepare-objects must be >= 0")
        if self.args.rwmixread < 0 or self.args.rwmixread > 100:
            raise ValueError("rwmixread must be within [0, 100]")
        validate_operation_percentages(
            {
                "put": self.args.put_pct,
                "get": self.args.get_pct,
                "exist": self.args.exist_pct,
                "remove": self.args.remove_pct,
            }
        )
        if self.args.latency_sample_rate <= 0:
            raise ValueError("latency-sample-rate must be > 0")
        if self.args.tenant_id != "default":
            raise ValueError("only --tenant-id=default is currently supported")
        if self.args.scenario == "replay" and not self.args.replay_file:
            raise ValueError("replay requires --replay-file")
        if self.args.verify and not self.pattern:
            raise ValueError("verify mode currently requires --pattern")
        if (
            self.args.memory_replica_num == 0
            and self.args.nof_replica_num == 0
            and self.args.dfs_replica_num == 0
        ):
            raise ValueError("at least one memory, NoF, or DFS replica is required")
        if self.args.store_backend == "rs":
            if not self.args.rs_metadata_url:
                raise ValueError("rs backend requires --rs-metadata-url")
            if self.args.nof_replica_num and self.args.rs_nof_targets:
                if (
                    self.args.memory_replica_num
                    or self.args.dfs_replica_num
                    or self.args.io_api != "plain"
                ):
                    raise ValueError(
                        "Store-RS NoF copy requires --memory-replica-num=0, --dfs-replica-num=0 and --io-api=plain"
                    )
                if self.lane_count != 1:
                    raise ValueError(
                        "Store-RS NoF handoff requires --numjobs=1 and --iodepth=1"
                    )
        if self.args.phase_gap_mode == "sleep" and self.args.phase_gap_sec <= 0:
            raise ValueError("phase-gap-sec must be > 0 when phase-gap-mode=sleep")
        if self.args.phase_gap_mode == "file" and not self.args.phase_gap_file:
            raise ValueError("phase-gap-file must be set when phase-gap-mode=file")
        if self.args.scenario == "mixed_rw" and self.args.runtime <= 0:
            raise ValueError("mixed_rw requires --runtime > 0")
        if self._scenario_has_write() and self.args.value_size % 512 != 0:
            raise ValueError(
                "write-involved scenarios require value-size to be 512B aligned"
            )
        make_key(self.args.key_prefix, self.args.key_size, self.args.object_id_start)
        if self.args.prepare_mode == "local_disk":
            self._validate_local_disk()
        elif (
            self.args.read_pattern != "sequential" or self.args.read_stride is not None
        ):
            raise ValueError(
                "read pattern and stride require --prepare-mode local_disk"
            )

    def _validate_local_disk(self) -> None:
        args = self.args
        if (
            args.scenario != "read_perf"
            or args.store_backend != "cpp"
            or args.io_api != "zcopy"
        ):
            raise ValueError(
                "local_disk requires read_perf, --store-backend cpp and --io-api zcopy"
            )
        if args.global_segment_size or args.enable_ssd_offload:
            raise ValueError(
                "local_disk requires --global-segment-size 0 and a separate offload owner"
            )
        if args.memory_replica_num != 1 or args.nof_replica_num or args.dfs_replica_num:
            raise ValueError("local_disk requires default replica counts")
        if args.write_objects or args.phase_gap_mode != "none":
            raise ValueError("local_disk does not prepare writes or support phase gaps")
        count = self._prepare_budget()
        if args.runtime < 0 or args.object_id_start < 0 or args.batch_size > count:
            raise ValueError(
                "local_disk requires nonnegative runtime and IDs, and batch-size <= dataset size"
            )
        make_key(args.key_prefix, args.key_size, args.object_id_start + count - 1)
        if args.value_size * args.batch_size * self.lane_count > args.local_buffer_size:
            raise ValueError("local_disk zcopy pool exceeds --local-buffer-size")
        if args.read_pattern == "scattered":
            if args.read_stride is None or not 1 < args.read_stride < count:
                raise ValueError(
                    "scattered reads require 1 < --read-stride < dataset size"
                )
        elif args.read_stride is not None:
            raise ValueError("--read-stride requires --read-pattern scattered")

    def _scenario_has_write(self) -> bool:
        return self.args.scenario in {
            "verify_write",
            "fill",
            "write_perf",
            "mixed_rw",
            "metadata_smoke",
            "mixed_metadata",
            "remove_perf",
            "replay",
        }

    def _write_budget(self) -> int:
        return (
            self.args.write_objects
            if self.args.write_objects > 0
            else self.args.nr_objects
        )

    def _prepare_budget(self) -> int:
        return (
            self.args.prepare_objects
            if self.args.prepare_objects > 0
            else self.args.nr_objects
        )

    def _make_sessions(self) -> List[StoreSession]:
        if self._sessions is None:
            self._runtime = StoreRuntime(self.args, self.lane_count)
            self._sessions = [
                self._runtime.make_session(self.args, lane_id, self.payload_factory)
                for lane_id in range(self.lane_count)
            ]
        return self._sessions

    def close(self) -> None:
        if self._sessions is not None:
            for session in self._sessions:
                session.close()
            self._sessions = None
        if self._runtime is not None:
            self._runtime.close()
            self._runtime = None

    def _phase_gap(self, label: str) -> None:
        mode = self.args.phase_gap_mode
        if mode == "none":
            return
        LOG.info("phase gap before %s, mode=%s", label, mode)
        if mode == "sleep":
            LOG.info("sleeping %d seconds before %s", self.args.phase_gap_sec, label)
            time.sleep(self.args.phase_gap_sec)
            return
        if mode == "manual":
            input(
                f"phase '{label}' is waiting, finish external operations then press Enter to continue..."
            )
            return
        deadline = time.time() + self.args.phase_gap_timeout_sec
        while time.time() < deadline:
            if os.path.exists(self.args.phase_gap_file):
                LOG.info(
                    "detected phase gap file %s, continuing to %s",
                    self.args.phase_gap_file,
                    label,
                )
                return
            time.sleep(1.0)
        raise TimeoutError(
            f"timed out waiting for phase gap file {self.args.phase_gap_file}"
        )

    def _run_threads(
        self,
        phase_name: str,
        worker_builder: Callable[[StoreSession, int], Callable[[PhaseStats], None]],
    ) -> PhaseStats:
        sessions = self._make_sessions()
        per_lane_stats: List[Optional[PhaseStats]] = [None] * self.lane_count
        threads: List[threading.Thread] = []
        errors: List[Optional[BaseException]] = [None] * self.lane_count

        def runner(index: int, session: StoreSession) -> None:
            stats = PhaseStats(name=f"{phase_name}/lane{index}")
            stats.start_time = time.perf_counter()
            try:
                worker_builder(session, index)(stats)
            except BaseException as exc:
                errors[index] = exc
                return
            stats.end_time = time.perf_counter()
            per_lane_stats[index] = stats

        for lane_id, session in enumerate(sessions):
            thread = threading.Thread(
                target=runner,
                args=(lane_id, session),
                name=f"{phase_name}-lane{lane_id}",
            )
            threads.append(thread)
            thread.start()

        for thread in threads:
            thread.join()

        # Join every lane before allowing the caller to release shared buffers.
        for lane_id, error in enumerate(errors):
            if error is not None:
                raise RuntimeError(f"{phase_name} lane {lane_id} failed") from error

        merged = merge_stats(phase_name, [s for s in per_lane_stats if s is not None])
        # A promotion during the run can invalidate even successful reads.
        if self.local_disk_read is None:
            log_phase_stats(merged)
        return merged

    def _record(
        self, stats: PhaseStats, latency: float, request: RequestResult, kv_count: int
    ) -> None:
        if (
            self.args.runtime <= 0
            or stats.latency_seen % self.args.latency_sample_rate == 0
        ):
            stats.request_latencies.append(latency)
        stats.latency_seen += 1
        stats.requests += 1
        stats.kvs += kv_count
        if request.request_ok:
            stats.successful_requests += 1
        else:
            stats.failed_requests += 1
        stats.successful_kvs += request.kv_successes
        stats.failed_kvs += request.kv_failures
        stats.misses += request.misses
        stats.verify_failures += request.verify_failures
        stats.bytes_processed += request.bytes_processed
        stats.error_counts.update(request.error_counts)

    def _run_metadata_operations(
        self, phase_name: str, operations_by_lane
    ) -> PhaseStats:
        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                model = MetadataLaneModel()
                for op_id, (operation, object_id) in enumerate(
                    operations_by_lane(lane_id)
                ):
                    expected_present = model.is_present(object_id)
                    invoke_ns = time.time_ns()
                    start = time.perf_counter()
                    result, actual_present, result_code = session.metadata_operation(
                        operation, object_id, expected_present
                    )
                    return_ns = time.time_ns()
                    self._record(
                        stats,
                        time.perf_counter() - start,
                        result,
                        1,
                    )
                    model.record(object_id, operation, result.request_ok)
                    if self.args.journal == "all" or (
                        self.args.journal == "failures" and not result.request_ok
                    ):
                        self._journal_records[lane_id].append(
                            {
                                "schema_version": 1,
                                "op_id": op_id,
                                "lane": lane_id,
                                "op": operation,
                                "object_id": object_id,
                                "key": make_key(
                                    self.args.key_prefix,
                                    self.args.key_size,
                                    object_id,
                                ),
                                "invoke_ns": invoke_ns,
                                "return_ns": return_ns,
                                "result": result_code,
                                "ok": result.request_ok,
                                "expected_present": expected_present,
                                "actual_present": actual_present,
                            }
                        )

            return run

        return self._run_threads(phase_name, worker)

    def _metadata_smoke(self) -> PhaseStats:
        sequence = ("put", "exist", "get", "remove", "exist")

        def operations(lane_id: int):
            object_id = self.args.object_id_start + lane_id
            if object_id >= self.args.object_id_start + self.args.nr_objects:
                return []
            return [(operation, object_id) for operation in sequence]

        stats = self._run_metadata_operations("metadata_smoke", operations)
        if stats.failed_kvs:
            raise RuntimeError(f"metadata_smoke failed operations={stats.failed_kvs}")
        return stats

    def _mixed_metadata(self) -> PhaseStats:
        weights = {
            "put": self.args.put_pct,
            "get": self.args.get_pct,
            "exist": self.args.exist_pct,
            "remove": self.args.remove_pct,
        }

        def operations(lane_id: int):
            object_ids = list(
                range(
                    self.args.object_id_start + lane_id,
                    self.args.object_id_start + self.args.nr_objects,
                    self.lane_count,
                )
            )
            if not object_ids:
                return []
            count = len(object_ids)
            choices = choose_metadata_operations(
                self.args.rand_seed, lane_id, count, weights
            )
            return [
                (operation, object_ids[index % len(object_ids)])
                for index, operation in enumerate(choices)
            ]

        return self._run_metadata_operations("mixed_metadata", operations)

    def _remove_prepared(self) -> PhaseStats:
        object_ids = self.dataset.snapshot_written_ids()

        def operations(lane_id: int):
            return [
                ("remove", object_id)
                for index, object_id in enumerate(object_ids)
                if index % self.lane_count == lane_id
            ]

        return self._run_metadata_operations("remove_perf", operations)

    def _replay(self) -> PhaseStats:
        records = read_replay(self.args.replay_file)

        def operations(lane_id: int):
            return [
                (record["op"], int(record["object_id"]))
                for record in records
                if int(record["lane"]) == lane_id
            ]

        return self._run_metadata_operations("replay", operations)

    def write_outputs(self, phases: List[PhaseStats]) -> None:
        records = sorted(
            (record for lane in self._journal_records for record in lane),
            key=lambda record: (
                record["invoke_ns"],
                record["lane"],
                record["op_id"],
            ),
        )
        if self.args.output_dir:
            os.makedirs(self.args.output_dir, exist_ok=True)
        if self.args.journal != "none" and self.args.output_dir:
            write_jsonl(os.path.join(self.args.output_dir, "journal.jsonl"), records)
        summary_path = self.args.summary_json
        if not summary_path and self.args.output_dir:
            summary_path = os.path.join(self.args.output_dir, "summary.json")
        if summary_path:
            overall = merge_stats("overall", phases)
            skipped = (
                self.capability is not None and self.capability["result"] is not None
            )
            invalid = (
                self.local_disk_read is not None
                and self.local_disk_read["failure"] is not None
            )
            ok = (
                not invalid and overall.failed_kvs == 0 and overall.verify_failures == 0
            )
            write_json_atomic(
                summary_path,
                {
                    "schema_version": 1,
                    "scenario": self.args.scenario,
                    "backend": summarize_backend(self.args),
                    "ok": None if skipped else ok,
                    "result": self.capability["result"]
                    if skipped
                    else ("PASS" if ok else "FAIL"),
                    "capability": self.capability,
                    "phases": {phase.name: summarize_stats(phase) for phase in phases},
                    "overall": None if skipped or invalid else summarize_stats(overall),
                    **(
                        {"local_disk_read": self.local_disk_read}
                        if self.local_disk_read is not None
                        else {}
                    ),
                    "journal_records": len(records),
                },
            )

    def _run_fixed_write(
        self,
        phase_name: str,
        total_objects: int,
        *,
        strict: bool,
        write_scope: str = "runtime",
    ) -> PhaseStats:
        write_upper = self.dataset.next_write_id + total_objects

        def worker(
            session: StoreSession, _lane_id: int
        ) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                while True:
                    object_ids = self.dataset.reserve_write_ids(
                        self.args.batch_size, write_upper
                    )
                    if not object_ids:
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids:
                        if write_scope == "prepared":
                            self.dataset.mark_prepared(result.successful_object_ids)
                        else:
                            self.dataset.mark_runtime_written(
                                result.successful_object_ids
                            )

            return run

        stats = self._run_threads(phase_name, worker)
        expected = total_objects
        if stats.successful_kvs < expected:
            stats.dataset_exhausted = True
        if strict and (stats.failed_kvs > 0 or stats.successful_kvs != expected):
            raise RuntimeError(
                f"{phase_name} strict write failed: expected {expected} objects, "
                f"got success={stats.successful_kvs}, failed={stats.failed_kvs}"
            )
        return stats

    def _run_time_based_write(self, phase_name: str, total_objects: int) -> PhaseStats:
        deadline = time.time() + self.args.runtime
        write_upper = self.dataset.next_write_id + total_objects
        stop_event = threading.Event()

        def worker(
            session: StoreSession, _lane_id: int
        ) -> Callable[[PhaseStats], None]:
            def run(stats: PhaseStats) -> None:
                while time.time() < deadline and not stop_event.is_set():
                    object_ids = self.dataset.reserve_write_ids(
                        self.args.batch_size, write_upper
                    )
                    if not object_ids:
                        stats.dataset_exhausted = True
                        stop_event.set()
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids:
                        self.dataset.mark_runtime_written(result.successful_object_ids)

            return run

        return self._run_threads(phase_name, worker)

    def _run_read_phase(
        self,
        phase_name: str,
        *,
        verify: bool,
        sequential: bool,
        loop: bool,
        runtime_sec: int = 0,
    ) -> PhaseStats:
        seed_base = self.args.rand_seed
        if runtime_sec > 0:
            deadline = time.time() + runtime_sec

            def worker(
                session: StoreSession, lane_id: int
            ) -> Callable[[PhaseStats], None]:
                rng = random.Random(seed_base + lane_id)

                def run(stats: PhaseStats) -> None:
                    while time.time() < deadline:
                        object_ids = self.dataset.next_read_ids(
                            self.args.batch_size,
                            loop=True,
                            sequential=sequential,
                            rng=rng,
                            source="prepared",
                        )
                        if not object_ids:
                            stats.dataset_exhausted = True
                            break
                        start = time.perf_counter()
                        result = session.get_ids(object_ids, verify)
                        latency = time.perf_counter() - start
                        self._record(stats, latency, result, len(object_ids))

                return run

            return self._run_threads(phase_name, worker)

        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            rng = random.Random(seed_base + lane_id)

            def run(stats: PhaseStats) -> None:
                while True:
                    object_ids = self.dataset.next_read_ids(
                        self.args.batch_size,
                        loop=loop,
                        sequential=sequential,
                        rng=rng,
                        source="prepared",
                    )
                    if not object_ids:
                        break
                    start = time.perf_counter()
                    result = session.get_ids(object_ids, verify)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))

            return run

        return self._run_threads(phase_name, worker)

    def _run_mixed_phase(self, phase_name: str, extra_write_budget: int) -> PhaseStats:
        deadline = time.time() + self.args.runtime
        write_upper = self.dataset.next_write_id + extra_write_budget
        stop_event = threading.Event()
        seed_base = self.args.rand_seed

        def worker(session: StoreSession, lane_id: int) -> Callable[[PhaseStats], None]:
            rng = random.Random(seed_base + lane_id)

            def run(stats: PhaseStats) -> None:
                while time.time() < deadline and not stop_event.is_set():
                    do_read = rng.randrange(100) < self.args.rwmixread
                    if do_read:
                        object_ids = self.dataset.next_read_ids(
                            self.args.batch_size,
                            loop=True,
                            sequential=False,
                            rng=rng,
                            source="prepared",
                        )
                        if not object_ids:
                            continue
                        start = time.perf_counter()
                        result = session.get_ids(object_ids, verify=self.args.verify)
                        latency = time.perf_counter() - start
                        self._record(stats, latency, result, len(object_ids))
                        continue

                    object_ids = self.dataset.reserve_write_ids(
                        self.args.batch_size, write_upper
                    )
                    if not object_ids:
                        stats.dataset_exhausted = True
                        stop_event.set()
                        break
                    start = time.perf_counter()
                    result = session.put_ids(object_ids)
                    latency = time.perf_counter() - start
                    self._record(stats, latency, result, len(object_ids))
                    if result.successful_object_ids:
                        self.dataset.mark_runtime_written(result.successful_object_ids)

            return run

        return self._run_threads(phase_name, worker)

    def _check_disk_replicas(self, store, ids: range, stage: str) -> None:
        assert self.local_disk_read is not None
        field = f"{stage}_verified"
        self.local_disk_read[field] = 0
        # Bound metadata RPCs independently of the measured batch size.
        for offset in range(0, len(ids), 256):
            chunk = ids[offset : offset + 256]
            keys = [
                make_key(self.args.key_prefix, self.args.key_size, i) for i in chunk
            ]
            routes = store.batch_get_replica_desc(keys)
            # Query failures can omit keys from the response.
            for object_id, key in zip(chunk, keys):
                replicas = routes.get(key, [])
                if len(replicas) != 1:
                    reason = f"{len(replicas)} readable replicas"
                elif not replicas[0].is_local_disk_replica():
                    reason = "a different replica type"
                elif replicas[0].status.name != "COMPLETE":
                    reason = f"status {replicas[0].status.name}"
                else:
                    self.local_disk_read[field] += 1
                    continue
                raise RuntimeError(
                    f"{stage} check failed for object {object_id}: expected one COMPLETE "
                    f"LOCAL_DISK replica, got {reason}"
                )

    def _run_local_disk_read(self) -> PhaseStats:
        args = self.args
        count = self._prepare_budget()
        ids = range(args.object_id_start, args.object_id_start + count)
        report = self.local_disk_read = {
            "verification": "pre_post_and_restore_count",
            "expected_keys": count,
            "pre_verified": None,
            "post_verified": None,
            "restore_calls_delta": None,
            "batch_size": args.batch_size,
            "value_size": args.value_size,
            "lanes": self.lane_count,
            "latency_sample_rate": args.latency_sample_rate,
            "read_pattern": args.read_pattern,
            "read_stride": args.read_stride,
            "failure": None,
        }
        stage = "pre"
        try:
            store = self._make_sessions()[0].store
            self._check_disk_replicas(store, ids, stage)
            # Visit each residue class once, even if stride and count share factors.
            stride = args.read_stride or 1
            self.dataset.mark_prepared(
                i for start in range(stride) for i in ids[start::stride]
            )
            before = store.get_offload_rpc_read_count()
            stage = "read"
            stats = self._run_read_phase(
                "read_perf",
                verify=args.verify,
                sequential=True,
                loop=args.runtime > 0,
                runtime_sec=args.runtime,
            )
            stage = "post"
            delta = store.get_offload_rpc_read_count() - before
            report["restore_calls_delta"] = delta
            self._check_disk_replicas(store, ids, stage)
            if (
                not stats.requests
                or stats.failed_requests
                or not stats.successful_kvs
                or stats.failed_kvs
                or stats.bytes_processed != stats.successful_kvs * args.value_size
            ):
                stage = "read"
                raise RuntimeError(
                    f"invalid read workload: {stats.requests} requests, "
                    f"{stats.failed_requests} failed, errors={dict(stats.error_counts)}"
                )
            if not args.runtime and (
                stats.successful_kvs != count
                or stats.requests != math.ceil(count / args.batch_size)
            ):
                stage = "read"
                raise RuntimeError("incomplete LOCAL_DISK read pass")
            # Each successful request must enter restore at least once. A batch
            # may be split across owners or limited by the read chunk size.
            if delta < stats.requests:
                raise RuntimeError(
                    f"only {delta} restore calls for {stats.requests} requests"
                )
        except Exception as exc:
            report["failure"] = {"stage": stage, "reason": str(exc.__cause__ or exc)}
            self.write_outputs([])
            raise
        log_phase_stats(stats)
        return stats

    def _maybe_prepare_dataset(self) -> Optional[PhaseStats]:
        if self.args.prepare_mode == "none":
            return None
        if self.args.prepare_mode == "write" or self.args.scenario in {
            "read_perf",
            "mixed_rw",
        }:
            stats = self._run_fixed_write(
                "prepare_write",
                self._prepare_budget(),
                strict=True,
                write_scope="prepared",
            )
            self._phase_gap("main_run")
            return stats
        return None

    def run(self) -> List[PhaseStats]:
        if self.args.nof_replica_num > 0:
            capabilities = probe_nof_capabilities(self.args)
            name = (
                "nof_zero_copy_read"
                if self.args.scenario == "read_perf" and self.args.io_api == "zcopy"
                else "nof_replica_count"
            )
            self.capability = {"name": name, **capabilities[name]}
            if self.capability["result"] is not None:
                LOG.info(
                    "%s capability=%s: %s",
                    self.capability["result"],
                    self.capability["capability"],
                    self.capability["reason"],
                )
                return []
        LOG.info(
            "scenario=%s io_api=%s numjobs=%d iodepth=%d lanes=%d batch_size=%d value_size=%d nr_objects=%d prepare_objects=%d write_objects=%d memory_replica_num=%d nof_replica_num=%d dfs_replica_num=%d verify=%s",
            self.args.scenario,
            self.args.io_api,
            self.args.numjobs,
            self.args.iodepth,
            self.lane_count,
            self.args.batch_size,
            self.args.value_size,
            self.args.nr_objects,
            self._prepare_budget(),
            self.args.write_objects,
            self.args.memory_replica_num,
            self.args.nof_replica_num,
            self.args.dfs_replica_num,
            self.args.verify,
        )

        phases: List[PhaseStats] = []
        if self.args.scenario == "verify_write":
            phases.append(
                self._run_fixed_write(
                    "write_verify",
                    self._write_budget(),
                    strict=True,
                    write_scope="prepared",
                )
            )
            self._phase_gap("verify_read")
            phases.append(
                self._run_read_phase(
                    "verify_read", verify=True, sequential=True, loop=False
                )
            )
            return phases

        if self.args.scenario == "fill":
            phases.append(
                self._run_fixed_write("fill_write", self._write_budget(), strict=False)
            )
            return phases

        if self.args.scenario == "write_perf":
            total_objects = self._write_budget()
            if self.args.runtime > 0:
                phases.append(self._run_time_based_write("write_perf", total_objects))
            else:
                phases.append(
                    self._run_fixed_write("write_perf", total_objects, strict=False)
                )
            return phases

        if self.args.scenario == "metadata_smoke":
            phases.append(self._metadata_smoke())
            return phases

        if self.args.scenario == "mixed_metadata":
            phases.append(self._mixed_metadata())
            return phases

        if self.args.scenario == "remove_perf":
            phases.append(
                self._run_fixed_write(
                    "prepare_write",
                    self._prepare_budget(),
                    strict=True,
                    write_scope="prepared",
                )
            )
            phases.append(self._remove_prepared())
            return phases

        if self.args.scenario == "replay":
            phases.append(self._replay())
            return phases

        if self.args.scenario == "read_perf":
            if self.args.prepare_mode == "local_disk":
                return [self._run_local_disk_read()]
            prepared = self._maybe_prepare_dataset()
            if prepared is not None:
                phases.append(prepared)
            phases.append(
                self._run_read_phase(
                    "read_perf",
                    verify=self.args.verify,
                    sequential=True,
                    loop=(self.args.runtime > 0),
                    runtime_sec=self.args.runtime,
                )
            )
            return phases

        prepared = self._maybe_prepare_dataset()
        if prepared is not None:
            phases.append(prepared)
        phases.append(self._run_mixed_phase("mixed_rw", self._write_budget()))
        return phases


def log_overall_summary(phases: List[PhaseStats]) -> None:
    overall = merge_stats("overall", phases)
    LOG.info("=== overall summary ===")
    log_phase_stats(overall)


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    setup_logging(args.log_level)
    runner: Optional[BenchmarkRunner] = None
    try:
        if args.scenario == "capabilities":
            report_capabilities(args)
            return 0
        runner = BenchmarkRunner(args)
        phases = runner.run()
        if phases:
            log_overall_summary(phases)
        runner.write_outputs(phases)
        if any(phase.verify_failures > 0 for phase in phases):
            return 20
        if args.verify and any(
            phase.misses > 0 for phase in phases if "read" in phase.name
        ):
            return 21
        if args.scenario in {
            "metadata_smoke",
            "mixed_metadata",
            "remove_perf",
            "replay",
        } and any(phase.failed_kvs > 0 for phase in phases):
            return 22
        return 0
    except KeyboardInterrupt:
        LOG.warning("benchmark interrupted")
        return 130
    except Exception as exc:  # pragma: no cover - CLI entry path
        LOG.exception("benchmark failed: %s", exc)
        return 1
    finally:
        if runner is not None:
            runner.close()


if __name__ == "__main__":
    raise SystemExit(main())
