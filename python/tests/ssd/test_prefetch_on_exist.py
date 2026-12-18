"""Python-binding test for SSD prefetch-on-exist (ExistOptions.prefetch_to_memory).

Companion to ``test_promotion_on_hit.py``: that test asserts reads promote
SSD-only objects after clearing the admission threshold; this test asserts
``is_exist`` with ``prefetch_to_memory=True`` triggers a best-effort
SSD->DRAM promotion immediately, without any read and without the
promotion-on-hit admission gates.

Test scenario:
  1. Push enough data to overflow DRAM, forcing eviction + offload to turn
     warm keys into LOCAL_DISK-only objects.
  2. Identify a LOCAL_DISK-only key from the replica descriptors
     (condition-polled, not a fixed sleep).
  3. Call ``is_exist(key, options)`` with ``prefetch_to_memory=True``.
  4. Poll ``batch_get_replica_desc`` until the key regains a COMPLETE
     MEMORY replica (prefetch runs on a bounded thread pool with batched
     metadata queries, so poll instead of relying on one fixed sleep).
  5. Assert a subsequent ``get`` returns bit-exact bytes.
  6. Negative control: ``is_exist`` without prefetch options must NOT
     promote (within a short observation window).

Prerequisites:
  - ``mooncake_master`` running with master config containing:
      ``--enable_offload=true``
      ``--offload_on_evict=true``
      ``--promotion_on_hit=false``   (prefetch bypasses promotion-on-hit;
          the negative control is only meaningful if reads themselves
          cannot promote)
      ``--root_fs_dir=<dir>``
  - ``MOONCAKE_OFFLOAD_FILE_STORAGE_PATH=<dir>`` set on the client side.
  - ``MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=2`` recommended on the
    client (so offload drains predictably in CI).
  - ``MOONCAKE_OFFLOAD_BUCKET_KEYS_LIMIT=10`` and
    ``MOONCAKE_OFFLOAD_BUCKET_SIZE_LIMIT_BYTES=10485760`` on the client.
"""

import os
import socket
import time
import unittest

from mooncake.store import ExistOptions, MooncakeDistributedStore

SEGMENT_SIZE = int(os.getenv("SEGMENT_SIZE_BYTES", str(32 * 1024 * 1024)))
LOCAL_BUFFER_SIZE = int(os.getenv("LOCAL_BUFFER_SIZE_BYTES", str(64 * 1024 * 1024)))

# Async prefetch runs on a bounded thread pool with batched read-only
# metadata queries; poll instead of relying on a single fixed sleep.
PREFETCH_WAIT_SECONDS = int(os.getenv("PREFETCH_WAIT_SECONDS", "15"))
EVICTION_WAIT_SECONDS = int(os.getenv("EVICTION_WAIT_SECONDS", "25"))
# How long the negative control observes that nothing got promoted. Must
# comfortably exceed the prefetch trigger+execute latency.
NEGATIVE_OBSERVE_SECONDS = float(os.getenv("NEGATIVE_OBSERVE_SECONDS", "5"))


def _prefetch_options(enabled: bool = True) -> ExistOptions:
    options = ExistOptions()
    options.prefetch_to_memory = enabled
    return options


def setup_store(store):
    """Dict-based setup so enable_ssd_prefetch and the throttle knobs are
    passed by name (positional setup() does not carry prefetch config)."""
    config = {
        "local_hostname": os.getenv("LOCAL_HOSTNAME", "127.0.0.1"),
        "metadata_server": os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
        "global_segment_size": str(SEGMENT_SIZE),
        "local_buffer_size": str(LOCAL_BUFFER_SIZE),
        "protocol": os.getenv("PROTOCOL", "tcp"),
        "rdma_devices": os.getenv("DEVICE_NAME", ""),
        "master_server_addr": os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
        "enable_ssd_offload": "true",
        "enable_ssd_prefetch": "true",
    }
    ssd_offload_path = os.getenv("MOONCAKE_OFFLOAD_FILE_STORAGE_PATH", "")
    if ssd_offload_path:
        config["ssd_offload_path"] = ssd_offload_path

    retcode = store.setup(config)
    if retcode:
        raise RuntimeError(f"Failed to setup store client. Return code: {retcode}")


def _replica_types(descs, key):
    """Return replica type tags ('MEMORY', 'LOCAL_DISK', 'DISK') for a key."""
    infos = descs.get(key) if isinstance(descs, dict) else None
    if infos is None:
        return []
    if not isinstance(infos, (list, tuple)):
        infos = [infos]
    tags = []
    for info in infos:
        if hasattr(info, "is_memory_replica") and info.is_memory_replica():
            tags.append("MEMORY")
        elif hasattr(info, "is_local_disk_replica") and info.is_local_disk_replica():
            tags.append("LOCAL_DISK")
        elif hasattr(info, "is_disk_replica") and info.is_disk_replica():
            tags.append("DISK")
        else:
            tags.append("UNKNOWN")
    return tags


# NOTE on the cold-key probe interval: batch_get_replica_desc goes through
# the normal (lease-granting) replica query, so every poll extends the read
# lease of every probed key, and leased objects cannot be evicted. That
# scan covers the whole key set, so its interval MUST be larger than the
# master's default_kv_lease_ttl (500 ms in the CI smoke). An interval at or
# below the lease TTL keeps every key leased forever and livelocks
# eviction+offload (observed 2026-09-20: 2034 eviction rounds, zero victims).
POLL_INTERVAL_SECONDS = float(os.getenv("PREFETCH_POLL_INTERVAL_SECONDS", "1.0"))


def _lease_seconds():
    return max(int(os.getenv("DEFAULT_KV_LEASE_TTL", "500")), 1) / 1000.0


def _memory_observe_interval():
    """Poll one key inside the read lease that promotion grants.

    A successful prefetch installs a MEMORY replica and leases it only for
    default_kv_lease_ttl. While the segment is still above the eviction
    high watermark, that replica is dropped as soon as the lease expires:
    an object that already has LOCAL_DISK is evictable immediately. The
    cold-key scan's 1s interval is longer than the lease, so the next look
    can miss the replica entirely. Prefetch will not try again inside the
    dedup TTL (30s), which is longer than PREFETCH_WAIT_SECONDS. Sampling
    only the promoted key, well inside the lease, both observes it and
    refreshes the lease until get(). It does not pin the other keys, so it
    does not livelock the cold-key scan.
    """
    return min(0.2, _lease_seconds() / 4.0)


def wait_until(cond, timeout_s, interval=None, desc=""):
    """Poll ``cond()`` (returns (ok, detail)) until ok or timeout."""
    if interval is None:
        interval = POLL_INTERVAL_SECONDS
    t0 = time.monotonic()
    while True:
        ok, detail = cond()
        if ok:
            return detail
        if time.monotonic() - t0 >= timeout_s:
            raise AssertionError(
                f"timeout ({timeout_s}s) waiting for {desc}; last={detail}"
            )
        time.sleep(interval)


class TestPrefetchOnExist(unittest.TestCase):
    """Behavioral contract of ExistOptions.prefetch_to_memory."""

    @classmethod
    def setUpClass(cls):
        # Integration test: it needs the live master that the smoke script
        # starts. The wheel CI runs this file with pytest and no services —
        # skip there instead of erroring at store setup.
        master = os.getenv("MASTER_SERVER", "127.0.0.1:50051")
        host, _, port = master.rpartition(":")
        try:
            with socket.create_connection((host or "127.0.0.1", int(port)), timeout=2):
                pass
        except OSError:
            raise unittest.SkipTest(
                f"needs the smoke-script master at {master} (run via run_ssd_offload_smoke.sh)"
            )
        cls.store = MooncakeDistributedStore()
        setup_store(cls.store)

    @classmethod
    def tearDownClass(cls):
        # Unmount this class's segment so it does not inflate the master's
        # capacity accounting for the rest of the run.
        if getattr(cls, "store", None) is not None:
            cls.store.close()
            cls.store = None

    def setUp(self):
        self._tracked_keys = []

    def tearDown(self):
        # Clear keys left by the previous test so the next test's puts overflow
        # the shared 32 MB segment with its own keys instead of only evicting
        # older keys from an earlier test and settling below the 0.90 watermark.
        # RemoveAll skips keys whose background offload replica is still
        # PROCESSING, so retry briefly until in-flight offloads settle.
        self.store.remove_all(force=True)
        if self._tracked_keys:
            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                remaining = self.store.batch_is_exist(self._tracked_keys)
                if not any(status == 1 for status in remaining):
                    break
                time.sleep(0.2)
                self.store.remove_all(force=True)

    def _make_cold_keys(self, tag, num_keys=96, value_size=1024 * 1024):
        """Overflow DRAM so eviction + offload leaves some keys
        LOCAL_DISK-only; returns {key: value} of successful puts."""
        timestamp = int(time.time() * 1000)
        keys = [f"prefetch_{tag}_{i}_{timestamp}" for i in range(num_keys)]
        self._tracked_keys.extend(keys)
        reference = {}
        # Admitting strictly more bytes than SEGMENT_SIZE guarantees by
        # pigeonhole that at least some of this test's own keys must leave DRAM.
        min_puts = min(num_keys, max((SEGMENT_SIZE // value_size) + 8, 1))
        pending = [(key, os.urandom(value_size)) for key in keys]
        deadline = time.monotonic() + EVICTION_WAIT_SECONDS
        while pending:
            next_pending = []
            for key, value in pending:
                # NO_AVAILABLE_HANDLE under pressure is expected while async
                # offload-on-evict is still flushing the previous batch to SSD.
                if self.store.put(key, value) == 0:
                    reference[key] = value
                else:
                    next_pending.append((key, value))
            if len(reference) >= min_puts or time.monotonic() >= deadline:
                break
            pending = next_pending
            time.sleep(0.2)
        self.assertGreater(
            len(reference), 0, "No PUTs succeeded - cannot run prefetch test"
        )
        return reference

    def _find_cold_key(self, candidates):
        """Poll until one of candidates is LOCAL_DISK-only."""
        # Let the leases granted by the put path / previous polls expire
        # before the first probe (they are refreshed by every probe).
        time.sleep(1.0)

        def _probe():
            descs = self.store.batch_get_replica_desc(list(candidates))
            type_hist = {}
            for key in candidates:
                types = _replica_types(descs, key)
                hist_key = ",".join(sorted(set(types))) if types else "MISSING"
                type_hist[hist_key] = type_hist.get(hist_key, 0) + 1
                if (
                    types
                    and all("MEMORY" not in t for t in types)
                    and any("LOCAL_DISK" in t for t in types)
                ):
                    return True, (key, type_hist)
            return False, type_hist

        return wait_until(
            _probe,
            EVICTION_WAIT_SECONDS,
            desc="a LOCAL_DISK-only key after eviction - is "
            "offload_on_evict=true and the segment small enough to overflow?",
        )

    def _has_memory_replica(self, key):
        types = _replica_types(self.store.batch_get_replica_desc([key]), key)
        return "MEMORY" in types

    def _mount_headroom(self):
        """Mount a second segment so promotion is not fighting a full DRAM.

        The cold key is identified while the 32MB segment is still at or
        above the 0.9 watermark. A promotion into that segment is the first
        object eviction can actually free, because it already has a
        LOCAL_DISK replica. Extra capacity pulls used_ratio under the
        watermark before the trigger, so the new replica is not reclaimed.
        close() unmounts it before the next test fills the original segment.
        """
        extra = MooncakeDistributedStore()
        config = {
            "local_hostname": os.getenv("LOCAL_HOSTNAME", "127.0.0.1"),
            "metadata_server": os.getenv("MC_METADATA_SERVER", "P2PHANDSHAKE"),
            "global_segment_size": str(64 * 1024 * 1024),
            "local_buffer_size": str(16 * 1024 * 1024),
            "protocol": os.getenv("PROTOCOL", "tcp"),
            "rdma_devices": os.getenv("DEVICE_NAME", ""),
            "master_server_addr": os.getenv("MASTER_SERVER", "127.0.0.1:50051"),
        }
        retcode = extra.setup(config)
        if retcode:
            extra.close()
            raise RuntimeError(
                f"Failed to mount prefetch headroom segment. Return code: {retcode}"
            )
        return extra

    def _wait_for_memory(self, cold_key, desc):
        def _promoted():
            types = _replica_types(
                self.store.batch_get_replica_desc([cold_key]), cold_key
            )
            return "MEMORY" in types, types

        return wait_until(
            _promoted,
            PREFETCH_WAIT_SECONDS,
            interval=_memory_observe_interval(),
            desc=desc,
        )

    def test_exist_with_prefetch_promotes_ssd_only_key(self):
        """is_exist(prefetch_to_memory=True) on a LOCAL_DISK-only key must
        start a promotion: the key gains a MEMORY replica without any read,
        and a subsequent get returns bit-exact bytes."""
        reference = self._make_cold_keys("promote")
        cold_key, type_hist = self._find_cold_key(list(reference.keys()))
        print(f"replica-type histogram: {type_hist}")
        expected = reference[cold_key]
        headroom = self._mount_headroom()
        try:
            self.assertEqual(self.store.is_exist(cold_key, _prefetch_options(True)), 1)
            self._wait_for_memory(
                cold_key,
                f"prefetch promotion of {cold_key} to a MEMORY replica",
            )
            got = self.store.get(cold_key)
            self.assertEqual(
                bytes(got), expected, "get after prefetch must be bit-exact"
            )
        finally:
            headroom.close()

    def test_get_kick_promotes_ssd_only_key(self):
        """A plain get() on a LOCAL_DISK-only key fires the demand-side kick:
        one promotion attempt with no exist probe and no waiting. The get
        itself returns from SSD (bit-exact), and the key must gain a MEMORY
        replica shortly after."""
        reference = self._make_cold_keys("kick")
        cold_key, type_hist = self._find_cold_key(list(reference.keys()))
        print(f"replica-type histogram: {type_hist}")
        expected = reference[cold_key]
        headroom = self._mount_headroom()
        try:
            # No is_exist probe at all: the get alone must trigger the promotion.
            got = self.store.get(cold_key)
            self.assertEqual(bytes(got), expected, "cold get must be bit-exact")
            self._wait_for_memory(
                cold_key,
                f"kick promotion of {cold_key} to a MEMORY replica",
            )
        finally:
            headroom.close()

    def test_exist_without_prefetch_does_not_promote(self):
        """Negative control: plain is_exist must not promote. Only
        meaningful when the master runs promotion_on_hit=false (reads
        cannot promote either)."""
        reference = self._make_cold_keys("control")
        cold_key, type_hist = self._find_cold_key(list(reference.keys()))
        print(f"replica-type histogram: {type_hist}")

        self.assertEqual(self.store.is_exist(cold_key), 1)
        self.assertEqual(self.store.is_exist(cold_key, _prefetch_options(False)), 1)

        deadline = time.monotonic() + NEGATIVE_OBSERVE_SECONDS
        while time.monotonic() < deadline:
            self.assertFalse(
                self._has_memory_replica(cold_key),
                f"{cold_key} gained a MEMORY replica without prefetch; "
                "is promotion_on_hit accidentally enabled on the master?",
            )
            time.sleep(0.5)


if __name__ == "__main__":
    unittest.main()
