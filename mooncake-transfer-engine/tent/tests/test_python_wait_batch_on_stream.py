import contextlib
import ctypes
import json
import os
import tempfile
import unittest
from pathlib import Path
from typing import Iterator

import tent

FAKE_NONZERO_PTR = 0x1000
ISOLATED_ENV_VARS = (
    "MC_TENT_CONF",
    "MC_FORCE_TCP",
    "MC_ENABLE_MNNVL",
    "MC_MNNVL_EGM",
    "MC_MNNVL_REQUIRE_FABRIC",
    "MC_MNNVL_SYNC_MODE",
    "MC_MNNVL_COMPLETION_EVENT_POOL",
)


@contextlib.contextmanager
def isolated_tent_env() -> Iterator[None]:
    saved = {k: os.environ.pop(k) for k in ISOLATED_ENV_VARS if k in os.environ}
    try:
        yield
    finally:
        for k in ISOLATED_ENV_VARS:
            os.environ.pop(k, None)
        os.environ.update(saved)


def write_config(directory: str, name: str) -> str:
    config = Path(directory) / name
    config.write_text(
        json.dumps(
            {
                "metadata_type": "p2p",
                "rpc_server_hostname": "127.0.0.1",
                "rpc_server_port": 0,
                "transports": {
                    "tcp": {"enable": True},
                    "hp_tcp": {"enable": False},
                    "rdma": {"enable": False},
                    "shm": {"enable": False},
                    "nvlink": {"enable": False},
                    "mnnvl": {
                        "enable": False,
                        "egm": False,
                        "require_fabric": False,
                    },
                },
            }
        )
    )
    return str(config)


class PythonWaitBatchOnStreamTest(unittest.TestCase):
    def test_request_producer_event_round_trip(self) -> None:
        default_req = tent.Request()
        self.assertEqual(default_req.producer_event, 0)

        req = tent.Request(
            opcode=tent.OpCode.WRITE,
            source=0x2000,
            target_id=1,
            target_offset=0x3000,
            length=64,
            producer_event=FAKE_NONZERO_PTR,
        )
        self.assertEqual(req.producer_event, FAKE_NONZERO_PTR)

        req.producer_event = 0x4000
        self.assertEqual(req.producer_event, 0x4000)

        with self.assertRaises(TypeError):
            req.producer_event = -1

        with self.assertRaises(TypeError):
            tent.Request(
                opcode=tent.OpCode.WRITE,
                source=0x2000,
                target_id=1,
                target_offset=0x3000,
                length=64,
                producer_event=-1,
            )

    def test_tcp_guards_and_unsupported_transport(self) -> None:
        with isolated_tent_env(), tempfile.TemporaryDirectory() as directory:
            server = tent.TransferEngine(write_config(directory, "server.json"))
            client = tent.TransferEngine(write_config(directory, "client.json"))
            buffer_size = 4096
            payload = b"tent-py-wait-batch-on-stream"
            server_addr = server.allocate_local_memory(buffer_size)
            client_addr = client.allocate_local_memory(buffer_size)
            server.register_local_memory(server_addr, buffer_size)
            client.register_local_memory(client_addr, buffer_size)
            segment = 0
            try:
                ctypes.memmove(client_addr, payload, len(payload))
                segment = client.open_segment(server.get_segment_name())
                server_base = client.get_segment_info(segment).buffers[0].base

                # Non-zero producer_event fails closed on TCP transport.
                with client.allocate_batch_guard(1) as bad_batch:
                    with self.assertRaises(tent.InvalidArgumentError):
                        client.submit_transfer(
                            bad_batch,
                            [
                                tent.Request(
                                    opcode=tent.OpCode.WRITE,
                                    source=client_addr,
                                    target_id=segment,
                                    target_offset=server_base,
                                    length=len(payload),
                                    transport_hint=tent.TransportType.TCP,
                                    producer_event=FAKE_NONZERO_PTR,
                                )
                            ],
                        )

                # Invalid batch ID and negative stream pointers are rejected.
                with self.assertRaises(tent.InvalidArgumentError):
                    client.wait_batch_on_stream(0, FAKE_NONZERO_PTR)
                with self.assertRaises(TypeError):
                    client.wait_batch_on_stream(0, -1)

                with client.allocate_batch_guard(1) as batch_id:
                    submitted = False
                    drained = False
                    try:
                        client.submit_transfer(
                            batch_id,
                            [
                                tent.Request(
                                    opcode=tent.OpCode.WRITE,
                                    source=client_addr,
                                    target_id=segment,
                                    target_offset=server_base,
                                    length=len(payload),
                                    transport_hint=tent.TransportType.TCP,
                                )
                            ],
                        )
                        submitted = True
                        # Default stream (0) raises InvalidArgumentError without sealing.
                        with self.assertRaises(tent.InvalidArgumentError):
                            client.wait_batch_on_stream(batch_id, 0)
                        # TCP transport does not support stream wait -> NotImplementedError.
                        with self.assertRaises(tent.NotImplementedError):
                            client.wait_batch_on_stream(batch_id, FAKE_NONZERO_PTR)

                        # Preflight failures must leave the batch waitable on the host.
                        statuses = client.wait_transfer(batch_id, timeout_ms=0)
                        drained = True
                        self.assertEqual(len(statuses), 1)
                        self.assertEqual(
                            statuses[0].state, tent.TransferStatusEnum.COMPLETED
                        )
                        self.assertEqual(
                            ctypes.string_at(server_addr, len(payload)), payload
                        )
                    finally:
                        if submitted and not drained:
                            client.wait_transfer(batch_id, timeout_ms=0)
            finally:
                if segment:
                    client.close_segment(segment)
                client.unregister_local_memory(client_addr, buffer_size)
                server.unregister_local_memory(server_addr, buffer_size)
                client.free_local_memory(client_addr)
                server.free_local_memory(server_addr)


if __name__ == "__main__":
    unittest.main()
