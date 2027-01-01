"""Regression tests for MooncakeDistributedStore calls before setup() or after close()."""

import ctypes
import os
import subprocess
import sys
import unittest

INVALID_PARAMS = -600


def calls(addr, size):
    keys = ["k"]
    return {
        "get_buffer": (("k",), None),
        "batch_get_buffer": ((keys,), [None]),
        "remove": (("k",), INVALID_PARAMS),
        "remove_by_regex": (("k",), INVALID_PARAMS),
        "remove_all": ((), INVALID_PARAMS),
        "batch_remove": ((keys,), [INVALID_PARAMS]),
        "is_exist": (("k",), INVALID_PARAMS),
        "batch_is_exist": ((keys,), [INVALID_PARAMS]),
        "probe_key": (("k",), INVALID_PARAMS),
        "get_size": (("k",), INVALID_PARAMS),
        "register_buffer": ((addr, size), INVALID_PARAMS),
        "unregister_buffer": ((addr,), INVALID_PARAMS),
        "get_into": (("k", addr, size), INVALID_PARAMS),
        "get_into_ranges": (
            ([addr], [keys], [[[0]]], [[[0]]], [[[1]]]),
            [[[INVALID_PARAMS]]],
        ),
        "batch_get_into": ((keys, [addr], [size]), [INVALID_PARAMS]),
        "batch_get_into_multi_buffers": ((keys, [[addr]], [[size]]), [INVALID_PARAMS]),
        "put": (("k", b"v"), INVALID_PARAMS),
        "put_parts": (("k", b"v"), INVALID_PARAMS),
        "put_batch": ((keys, [b"v"]), INVALID_PARAMS),
        "batch_put_from": ((keys, [addr], [size]), [INVALID_PARAMS]),
        "get_hostname": ((), ""),
        "create_copy_task": (("k", ["seg"]), ((0, 0), INVALID_PARAMS)),
        "create_move_task": (("k", "src", "dst"), ((0, 0), INVALID_PARAMS)),
        "query_task": (((0, 0),), (None, INVALID_PARAMS)),
        "init_all": (("tcp", "", 16 << 20), INVALID_PARAMS),
        "alloc_from_mem_pool": ((64,), 0),
    }


def run_child(state, name):
    from mooncake.store import MooncakeDistributedStore

    store = MooncakeDistributedStore()
    if state == "after_close":
        store.close()
    buf = ctypes.create_string_buffer(64)
    args, expected = calls(ctypes.addressof(buf), ctypes.sizeof(buf))[name]
    result = getattr(store, name)(*args)
    assert result == expected, (name, result, expected)


class TestUninitializedStore(unittest.TestCase):
    def _run_cases(self, state):
        # Use a subprocess per call so that a regression that segfaults fails
        # this test without taking down the test runner.
        failures = []
        buf = ctypes.create_string_buffer(64)
        for name in calls(ctypes.addressof(buf), ctypes.sizeof(buf)):
            proc = subprocess.run(
                [
                    sys.executable,
                    os.path.abspath(__file__),
                    "--child",
                    state,
                    name,
                ],
                capture_output=True,
                text=True,
                timeout=60,
            )
            if proc.returncode != 0:
                failures.append(
                    f"{name}: exit code {proc.returncode}\n{proc.stdout}{proc.stderr}"
                )
        self.assertEqual(failures, [], "\n".join(failures))

    def test_calls_before_setup_return_failure(self):
        self._run_cases("before_setup")

    def test_calls_after_close_return_failure(self):
        self._run_cases("after_close")

    def test_close_without_setup_is_safe(self):
        from mooncake.store import MooncakeDistributedStore

        store = MooncakeDistributedStore()
        self.assertEqual(store.close(), 0)
        self.assertEqual(store.health_check(), 1)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--child":
        run_child(sys.argv[2], sys.argv[3])
    else:
        unittest.main()
