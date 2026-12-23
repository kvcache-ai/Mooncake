"""Unit tests for mooncake.allocator_tpu with a fake adapter and provider."""

import asyncio
import os
from pathlib import Path
import sys
import threading
import unittest
from unittest import mock

# In a checkout the integration module hasn't been installed into mooncake yet.
_integration = Path(__file__).resolve().parents[3] / "mooncake-integration"
if (_integration / "allocator_tpu.py").is_file():
    with mock.patch.object(sys, "path", [str(_integration), *sys.path]):
        import allocator_tpu as tpu
else:
    from mooncake import allocator_tpu as tpu


class FakeAdapterLib:
    """Mimics the adapter's ctypes surface; tracks ownership of handles."""

    def __init__(self):
        self.provider_path = None
        self.registered = {}  # fake_addr -> handle
        self.released = []
        self.next_fake_addr = 0x7F0000000000
        self.fail_handles = set()

    def mc_tpu_adapter_load_provider(self, path):
        self.provider_path = path.decode()
        return 0

    def mc_tpu_adapter_register(self, handle, fake_addr_ref, size_ref, device_ref):
        if handle in self.fail_handles:
            self.released.append(handle)  # adapter owns it even on failure
            return 1
        fake_addr = self.next_fake_addr
        self.next_fake_addr += 1 << 30
        self.registered[fake_addr] = handle
        fake_addr_ref._obj.value = fake_addr
        size_ref._obj.value = 4096 * handle
        device_ref._obj.value = handle % 4
        return 0

    def mc_tpu_adapter_unregister(self, fake_addr):
        if fake_addr not in self.registered:
            return 1
        self.released.append(self.registered.pop(fake_addr))
        return 0

    def mc_tpu_adapter_release_buffer(self, handle):
        self.released.append(handle)
        return 0


class FakeProvider:
    """Arrays are lists of handles, exported as-is."""

    def library_path(self):
        return "/fake/libprovider.so"

    def export_shards(self, array):
        return list(array)


class TpuTest(unittest.TestCase):
    def setUp(self):
        shards_patch = mock.patch.object(tpu, "_live_shards", {})
        shards_patch.start()
        self.addCleanup(shards_patch.stop)
        adapter_patch = mock.patch.object(tpu, "_adapter", None)
        adapter_patch.start()
        self.addCleanup(adapter_patch.stop)
        env_patch = mock.patch.dict(os.environ)
        env_patch.start()
        self.addCleanup(env_patch.stop)
        os.environ.pop(tpu.ADAPTER_LIB_ENV, None)

        self.lib = FakeAdapterLib()
        with mock.patch.object(tpu, "_load_adapter", return_value=self.lib):
            self.adapter = tpu.TpuAdapter("/fake/libmooncake_tpu_pjrt.so")
        self.provider = FakeProvider()

    def test_prepare_registers_every_shard_and_binds_provider(self):
        shards = tpu.prepare(
            [[1, 2], [3]], provider=self.provider, adapter=self.adapter
        )

        self.assertEqual(self.lib.provider_path, "/fake/libprovider.so")
        self.assertEqual([len(s) for s in shards], [2, 1])
        self.assertEqual(shards[0][1].size, 4096 * 2)
        self.assertEqual(shards[1][0].device, 3)
        self.assertEqual(sorted(self.lib.registered.values()), [1, 2, 3])

    def test_failure_unregisters_and_releases_everything(self):
        self.lib.fail_handles = {5}

        with self.assertRaises(RuntimeError):
            tpu.prepare(
                [[1, 2], [4, 5, 6, 7]], provider=self.provider, adapter=self.adapter
            )
        self.assertEqual(self.lib.registered, {})
        # 1, 2, 4 unregistered; 5 released by its failed register; 6, 7 never adopted.
        self.assertEqual(sorted(self.lib.released), [1, 2, 4, 5, 6, 7])

    def test_unregister(self):
        shards = tpu.prepare([[1, 2]], provider=self.provider, adapter=self.adapter)

        tpu.unregister(shards[0], adapter=self.adapter)
        self.assertEqual(self.lib.registered, {})
        with self.assertRaises(ValueError):
            tpu.unregister(shards[0], adapter=self.adapter)

    def test_stale_shard_cannot_unregister_reused_address(self):
        old = tpu.prepare([[1]], provider=self.provider, adapter=self.adapter)
        tpu.unregister(old)
        # mmap can reuse a range even for a buffer of the same size and device.
        addr = old[0][0].fake_addr
        self.lib.next_fake_addr = addr
        new = tpu.prepare([[1]], provider=self.provider, adapter=self.adapter)
        self.assertEqual(new[0][0].fake_addr, addr)

        with self.assertRaises(ValueError):
            tpu.unregister(old, adapter=self.adapter)
        self.assertEqual(self.lib.registered, {addr: 1})
        self.assertEqual(self.lib.released, [1])
        tpu.unregister(new)
        self.assertEqual(self.lib.released, [1, 1])

    def test_interrupted_unregister_can_be_retried(self):
        shards = tpu.prepare([[1]], provider=self.provider, adapter=self.adapter)
        with mock.patch.object(
            self.lib, "mc_tpu_adapter_unregister", side_effect=KeyboardInterrupt
        ), self.assertRaises(KeyboardInterrupt):
            tpu.unregister(shards)
        self.assertEqual(self.lib.released, [])
        tpu.unregister(shards)
        self.assertEqual(self.lib.released, [1])

    def test_interrupted_export_rolls_back_previous_shards(self):
        for error in (KeyboardInterrupt(), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__), mock.patch.object(
                self.provider, "export_shards", side_effect=[[1, 2], error]
            ):
                self.lib.released.clear()
                with self.assertRaises(type(error)) as raised:
                    tpu.prepare(
                        [[1, 2], [3]], provider=self.provider, adapter=self.adapter
                    )
                self.assertIs(raised.exception, error)
                self.assertEqual(self.lib.registered, {})
                self.assertCountEqual(self.lib.released, [1, 2])

    def test_interrupt_after_native_registration_releases_every_handle_once(self):
        register = self.lib.mc_tpu_adapter_register

        def interrupt_on_return(handle, *args):
            rc = register(handle, *args)
            if handle == 2:
                raise KeyboardInterrupt
            return rc

        with mock.patch.object(
            self.lib, "mc_tpu_adapter_register", side_effect=interrupt_on_return
        ), self.assertRaises(KeyboardInterrupt):
            tpu.prepare([[1, 2, 3]], provider=self.provider, adapter=self.adapter)
        self.assertEqual(self.lib.registered, {})
        self.assertCountEqual(self.lib.released, [1, 2, 3])

    def test_unregister_nested(self):
        shards = tpu.prepare(
            [[1, 2], [3]], provider=self.provider, adapter=self.adapter
        )

        tpu.unregister(shards, adapter=self.adapter)
        self.assertEqual(self.lib.registered, {})
        self.assertEqual(sorted(self.lib.released), [1, 2, 3])
        tpu.unregister([], adapter=self.adapter)
        tpu.unregister([[]], adapter=self.adapter)

    def test_register_with_engine_passes_fake_addrs_and_sizes(self):
        shards = tpu.prepare([[1], [2]], provider=self.provider, adapter=self.adapter)
        engine = mock.Mock()
        engine.batch_register_memory.return_value = 0

        tpu.register_with_engine(engine, shards)
        engine.batch_register_memory.assert_called_once_with(
            [shards[0][0].fake_addr, shards[1][0].fake_addr], [4096, 8192]
        )

    def test_register_with_engine_raises_on_error(self):
        shards = tpu.prepare([[1]], provider=self.provider, adapter=self.adapter)
        engine = mock.Mock()
        engine.batch_register_memory.return_value = -1

        with self.assertRaisesRegex(RuntimeError, "batch_register_memory"):
            tpu.register_with_engine(engine, shards)

    def test_register_with_engine_skips_empty(self):
        engine = mock.Mock()
        tpu.register_with_engine(engine, [[]])
        engine.batch_register_memory.assert_not_called()

    def test_get_adapter_rejects_a_different_configured_library(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {tpu.ADAPTER_LIB_ENV: "/somewhere/else.so"}
        ):
            with self.assertRaisesRegex(RuntimeError, "same library"):
                tpu.get_adapter("/fake/libmooncake_tpu_pjrt.so")

    def test_get_adapter_points_tent_at_the_loaded_file(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(tpu, "_load_adapter", return_value=self.lib):
            adapter = tpu.get_adapter("/fake/dir/libmooncake_tpu_pjrt.so")
            self.assertEqual(
                os.environ[tpu.ADAPTER_LIB_ENV], "/fake/dir/libmooncake_tpu_pjrt.so"
            )
            self.assertIs(tpu.get_adapter(), adapter)

    def test_get_adapter_preserves_bare_library_name_from_env(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {tpu.ADAPTER_LIB_ENV: "libmooncake_tpu_pjrt.so"}, clear=True
        ), mock.patch.object(
            tpu, "_load_adapter", return_value=self.lib
        ) as load_adapter:
            adapter = tpu.get_adapter()
            load_adapter.assert_called_once_with("libmooncake_tpu_pjrt.so")
            self.assertEqual(adapter.path, "libmooncake_tpu_pjrt.so")
            self.assertEqual(os.environ[tpu.ADAPTER_LIB_ENV], "libmooncake_tpu_pjrt.so")
            self.assertIs(tpu.get_adapter("libmooncake_tpu_pjrt.so"), adapter)
            with self.assertRaisesRegex(RuntimeError, "already loaded"):
                tpu.get_adapter("libother_tpu_pjrt.so")

    def test_get_adapter_preserves_bare_library_name_argument(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(
            tpu, "_load_adapter", return_value=self.lib
        ) as load_adapter:
            adapter = tpu.get_adapter("libmooncake_tpu_pjrt.so")
            load_adapter.assert_called_once_with("libmooncake_tpu_pjrt.so")
            self.assertEqual(adapter.path, "libmooncake_tpu_pjrt.so")
            self.assertEqual(os.environ[tpu.ADAPTER_LIB_ENV], "libmooncake_tpu_pjrt.so")

    def test_bare_library_name_rejects_mismatched_configured_env(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {tpu.ADAPTER_LIB_ENV: "libother_tpu_pjrt.so"}, clear=True
        ):
            with self.assertRaisesRegex(RuntimeError, "same library"):
                tpu.get_adapter("libmooncake_tpu_pjrt.so")

        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ,
            {tpu.ADAPTER_LIB_ENV: "/custom/libmooncake_tpu_pjrt.so"},
            clear=True,
        ):
            with self.assertRaisesRegex(RuntimeError, "same library"):
                tpu.get_adapter("libmooncake_tpu_pjrt.so")

        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {tpu.ADAPTER_LIB_ENV: "libmooncake_tpu_pjrt.so"}, clear=True
        ):
            with self.assertRaisesRegex(RuntimeError, "same library"):
                tpu.get_adapter(os.path.join(".", "libmooncake_tpu_pjrt.so"))

    def test_relative_path_with_separator_is_normalized_to_abspath(self):
        rel_path = os.path.join(".", "libmooncake_tpu_pjrt.so")
        expected = os.path.abspath(rel_path)
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(
            tpu, "_load_adapter", return_value=self.lib
        ) as load_adapter:
            adapter = tpu.get_adapter(rel_path)
            load_adapter.assert_called_once_with(expected)
            self.assertEqual(adapter.path, expected)
            self.assertEqual(os.environ[tpu.ADAPTER_LIB_ENV], expected)

    def test_prepare_explicit_real_adapter_binds_env_and_singleton(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(
            tpu, "_load_adapter", return_value=self.lib
        ) as load_adapter:
            adapter = tpu.TpuAdapter("/custom/libmooncake_tpu_pjrt.so")
            load_adapter.assert_called_once_with("/custom/libmooncake_tpu_pjrt.so")
            shards = tpu.prepare([[1]], provider=self.provider, adapter=adapter)
            self.assertEqual(len(shards), 1)
            self.assertEqual(
                os.environ[tpu.ADAPTER_LIB_ENV], "/custom/libmooncake_tpu_pjrt.so"
            )
            self.assertIs(tpu.get_adapter(), adapter)

    def test_prepare_explicit_real_adapter_with_bare_name_binds_env(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(
            tpu, "_load_adapter", return_value=self.lib
        ) as load_adapter:
            adapter = tpu.TpuAdapter("libmooncake_tpu_pjrt.so")
            load_adapter.assert_called_once_with("libmooncake_tpu_pjrt.so")
            tpu.prepare([[1]], provider=self.provider, adapter=adapter)
            self.assertEqual(adapter.path, "libmooncake_tpu_pjrt.so")
            self.assertEqual(os.environ[tpu.ADAPTER_LIB_ENV], "libmooncake_tpu_pjrt.so")
            self.assertIs(tpu.get_adapter(), adapter)

    def test_prepare_explicit_real_adapter_rejects_mismatched_env(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ,
            {tpu.ADAPTER_LIB_ENV: "/other/libmooncake_tpu_pjrt.so"},
            clear=True,
        ), mock.patch.object(tpu, "_load_adapter", return_value=self.lib):
            adapter = tpu.TpuAdapter("/custom/libmooncake_tpu_pjrt.so")
            with self.assertRaisesRegex(RuntimeError, "same library"):
                tpu.prepare([[1]], provider=self.provider, adapter=adapter)
            self.assertEqual(
                os.environ[tpu.ADAPTER_LIB_ENV], "/other/libmooncake_tpu_pjrt.so"
            )
            self.assertIsNone(tpu._adapter)
            self.assertIsNone(self.lib.provider_path)
            self.assertEqual(self.lib.registered, {})

    def test_prepare_explicit_real_adapter_rejects_mismatched_loaded_adapter(self):
        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(tpu, "_load_adapter", return_value=self.lib):
            first = tpu.get_adapter("/first/libmooncake_tpu_pjrt.so")
            second = tpu.TpuAdapter("/second/libmooncake_tpu_pjrt.so")
            with self.assertRaisesRegex(RuntimeError, "already loaded"):
                tpu.prepare([[1]], provider=self.provider, adapter=second)
            self.assertIs(tpu._adapter, first)
            self.assertEqual(
                os.environ[tpu.ADAPTER_LIB_ENV], "/first/libmooncake_tpu_pjrt.so"
            )
            self.assertIsNone(self.lib.provider_path)
            self.assertEqual(self.lib.registered, {})

    def test_get_adapter_concurrent_loads_once(self):
        entered = threading.Event()
        release = threading.Event()
        loaded_paths = []

        def slow_load(path):
            loaded_paths.append(path)
            if len(loaded_paths) == 1:
                entered.set()
                release.wait(timeout=5)
            return self.lib

        results = [None, None, None]
        errors = []

        def worker(idx, path):
            try:
                results[idx] = tpu.get_adapter(path)
            except BaseException as exc:  # pragma: no cover - surfaced below
                errors.append(exc)

        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(tpu, "_load_adapter", side_effect=slow_load):
            t1 = threading.Thread(
                target=worker, args=(0, "/fake/dir/libmooncake_tpu_pjrt.so")
            )
            t2 = threading.Thread(
                target=worker, args=(1, "/fake/dir/libmooncake_tpu_pjrt.so")
            )
            t3 = threading.Thread(target=worker, args=(2, None))
            t1.start()
            self.assertTrue(entered.wait(timeout=5))
            t2.start()
            t3.start()
            t2.join(timeout=0.05)
            self.assertTrue(t2.is_alive())
            release.set()
            for thread in (t1, t2, t3):
                thread.join(timeout=5)
                self.assertFalse(thread.is_alive())

            self.assertEqual(errors, [])
            self.assertEqual(loaded_paths, ["/fake/dir/libmooncake_tpu_pjrt.so"])
            self.assertIsNotNone(results[0])
            self.assertIs(results[1], results[0])
            self.assertIs(results[2], results[0])
            self.assertEqual(
                os.environ[tpu.ADAPTER_LIB_ENV], "/fake/dir/libmooncake_tpu_pjrt.so"
            )

    def test_get_adapter_concurrent_rejects_different_path(self):
        entered = threading.Event()
        release = threading.Event()
        loaded_paths = []

        def slow_load(path):
            loaded_paths.append(path)
            if len(loaded_paths) == 1:
                entered.set()
                release.wait(timeout=5)
            return self.lib

        first_result = []
        second_error = []

        def load_first():
            first_result.append(tpu.get_adapter("/fake/a.so"))

        def load_second():
            try:
                tpu.get_adapter("/fake/b.so")
            except RuntimeError as exc:
                second_error.append(exc)

        with mock.patch.object(tpu, "_adapter", None), mock.patch.dict(
            os.environ, {}, clear=True
        ), mock.patch.object(tpu, "_load_adapter", side_effect=slow_load):
            t1 = threading.Thread(target=load_first)
            t2 = threading.Thread(target=load_second)
            t1.start()
            self.assertTrue(entered.wait(timeout=5))
            t2.start()
            t2.join(timeout=0.05)
            self.assertTrue(t2.is_alive())
            release.set()
            t1.join(timeout=5)
            t2.join(timeout=5)
            self.assertFalse(t1.is_alive())
            self.assertFalse(t2.is_alive())

            self.assertEqual(loaded_paths, ["/fake/a.so"])
            self.assertEqual(len(first_result), 1)
            self.assertEqual(first_result[0].path, "/fake/a.so")
            self.assertEqual(len(second_error), 1)
            self.assertRegex(str(second_error[0]), "already loaded")
            self.assertEqual(os.environ[tpu.ADAPTER_LIB_ENV], "/fake/a.so")

    def test_missing_default_provider_has_actionable_error(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.dict(
            "sys.modules", {"tpu_sync": None}
        ):
            with self.assertRaisesRegex(
                ImportError,
                r"tpu_sync\.solutions\.mooncake\.torch\.mooncake_provider",
            ):
                tpu.prepare([[1]], adapter=self.adapter)

    def test_framework_selects_tpu_sync_provider(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            tpu.importlib, "import_module", return_value=self.provider
        ) as import_module:
            tpu.prepare([[1]], adapter=self.adapter)
            import_module.assert_called_with(
                "tpu_sync.solutions.mooncake.torch.mooncake_provider"
            )

            tpu.prepare([[1]], framework="jax", adapter=self.adapter)
            import_module.assert_called_with(
                "tpu_sync.solutions.mooncake.jax.mooncake_provider"
            )

        with mock.patch.dict(
            os.environ, {tpu.FRAMEWORK_ENV: "jax"}, clear=True
        ), mock.patch.object(
            tpu.importlib, "import_module", return_value=self.provider
        ) as import_module:
            tpu.prepare([[1]], adapter=self.adapter)
            import_module.assert_called_with(
                "tpu_sync.solutions.mooncake.jax.mooncake_provider"
            )
            tpu.prepare([[1]], framework="torch", adapter=self.adapter)
            import_module.assert_called_with(
                "tpu_sync.solutions.mooncake.torch.mooncake_provider"
            )

    def test_framework_blank_env_falls_back_to_default(self):
        for value in ("", "   "):
            with self.subTest(value=value), mock.patch.dict(
                os.environ, {tpu.FRAMEWORK_ENV: value}, clear=True
            ), mock.patch.object(
                tpu.importlib, "import_module", return_value=self.provider
            ) as import_module:
                tpu.prepare([[1]], adapter=self.adapter)
                import_module.assert_called_once_with(
                    "tpu_sync.solutions.mooncake.torch.mooncake_provider"
                )

    def test_framework_validation(self):
        for value in ("flax", "   "):
            with self.subTest(value=value), self.assertRaisesRegex(
                ValueError, "unsupported TPU framework"
            ):
                tpu.prepare([[1]], framework=value, adapter=self.adapter)
        with self.assertRaisesRegex(ValueError, "not both"):
            tpu.prepare(
                [[1]],
                provider=self.provider,
                framework="torch",
                adapter=self.adapter,
            )

    def test_default_adapter_path_is_next_to_the_module(self):
        self.assertEqual(
            os.path.dirname(tpu.default_adapter_path()),
            os.path.dirname(os.path.abspath(tpu.__file__)),
        )


if __name__ == "__main__":
    unittest.main()
