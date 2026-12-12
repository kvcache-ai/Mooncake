import ctypes
import json
import os
import tempfile
import unittest

import _store
import engine as mc_engine
import tent


def _write_loopback_tent_config(directory: str, name: str) -> str:
    cfg = {
        "metadata_type": "p2p",
        "rpc_server_address": "127.0.0.1",
        "rpc_server_port": 0,
        "transports": {
            "rdma": {"enable": False},
            "tcp": {"enable": True},
            "gds": {"enable": False},
            "shm": {"enable": False},
            "nvlink": {"enable": False},
            "mnnvl": {"enable": False},
        },
    }
    path = os.path.join(directory, f"{name}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(cfg, f)
    return path


class StoreTentEngineReuseTest(unittest.TestCase):
    def test_positional_and_dict_setup_reuse_native_tent_engine(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = _write_loopback_tent_config(tmpdir, "tent_single")
            tent_engine = tent.TransferEngine(cfg_path)
            self.assertTrue(tent_engine.available())
            seg_name = tent_engine.get_segment_name()
            self.assertTrue(seg_name)

            # 1) Positional setup() with embedded master + native tent.TransferEngine.
            store_pos = _store.MooncakeDistributedStore()
            rc = store_pos.setup(
                seg_name,
                "P2PHANDSHAKE",
                32 * 1024 * 1024,
                16 * 1024 * 1024,
                "tcp",
                "",
                "",
                tent_engine,
                enable_embedded_master=True,
            )
            self.assertEqual(rc, 0)

            payload = b"positional-tent-reuse-payload"
            self.assertEqual(store_pos.put("k_pos", payload), 0)
            self.assertEqual(store_pos.get("k_pos"), payload)

            # Shared buffer registration: pre-register directly on tent_engine,
            # also register/unregister through Store, then close Store.
            buf = (ctypes.c_char * 4096)()
            buf_addr = ctypes.addressof(buf)
            tent_engine.register_local_memory(buf_addr, 4096)
            self.assertEqual(store_pos.register_buffer(buf_addr, 4096), 0)
            nbytes = store_pos.get_into("k_pos", buf_addr, 4096)
            self.assertEqual(nbytes, len(payload))
            self.assertEqual(bytes(buf[:nbytes]), payload)
            self.assertEqual(store_pos.unregister_buffer(buf_addr), 0)
            self.assertEqual(store_pos.close(), 0)

            # Injected TENT engine must survive Store teardown and retain its
            # own memory registration reference.
            self.assertTrue(tent_engine.available())
            tent_engine.unregister_local_memory(buf_addr, 4096)

            # 2) Dict-config setup(config, engine=tent_engine) with empty metadata_server.
            store_dict = _store.MooncakeDistributedStore()
            rc = store_dict.setup(
                {
                    "local_hostname": seg_name,
                    "global_segment_size": 32 * 1024 * 1024,
                    "local_buffer_size": 16 * 1024 * 1024,
                    "protocol": "tcp",
                    "enable_embedded_master": True,
                },
                engine=tent_engine,
            )
            self.assertEqual(rc, 0)
            payload2 = b"dict-tent-reuse-payload"
            self.assertEqual(store_dict.put("k_dict", payload2), 0)
            self.assertEqual(store_dict.get("k_dict"), payload2)
            self.assertEqual(store_dict.close(), 0)
            self.assertTrue(tent_engine.available())

    def test_dict_setup_reuses_classic_transfer_engine(self):
        te = mc_engine.TransferEngine()
        self.assertEqual(te.initialize("127.0.0.1:0", "P2PHANDSHAKE", "tcp", ""), 0)
        te_endpoint = f"127.0.0.1:{te.get_rpc_port()}"

        store = _store.MooncakeDistributedStore()
        rc = store.setup(
            {
                "local_hostname": te_endpoint,
                "global_segment_size": 32 * 1024 * 1024,
                "local_buffer_size": 16 * 1024 * 1024,
                "protocol": "tcp",
                "enable_embedded_master": True,
            },
            engine=te.get_engine(),
        )
        self.assertEqual(rc, 0)
        payload = b"classic-dict-reuse-payload"
        self.assertEqual(store.put("k_classic", payload), 0)
        self.assertEqual(store.get("k_classic"), payload)
        self.assertEqual(store.close(), 0)

    def test_invalid_engine_and_unavailable_tent_rejected(self):
        store = _store.MooncakeDistributedStore()
        with self.assertRaises(TypeError):
            store.setup(
                {
                    "local_hostname": "127.0.0.1:0",
                    "metadata_server": "P2PHANDSHAKE",
                    "enable_embedded_master": True,
                },
                engine=12345,
            )

        class _FakeCapsuleProvider:
            def __mooncake_tent_engine_capsule__(self):
                return "not-a-capsule"

        with self.assertRaises(TypeError):
            store.setup(
                {
                    "local_hostname": "127.0.0.1:0",
                    "metadata_server": "P2PHANDSHAKE",
                    "enable_embedded_master": True,
                },
                engine=_FakeCapsuleProvider(),
            )

        bad_tent = tent.TransferEngine("/nonexistent/tent_missing.json")
        self.assertFalse(bad_tent.available())
        rc = store.setup(
            {
                "local_hostname": "127.0.0.1:0",
                "metadata_server": "P2PHANDSHAKE",
                "enable_embedded_master": True,
            },
            engine=bad_tent,
        )
        self.assertNotEqual(rc, 0)


if __name__ == "__main__":
    unittest.main()
