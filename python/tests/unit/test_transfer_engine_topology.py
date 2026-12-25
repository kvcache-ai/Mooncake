import ctypes
import json
from contextlib import ExitStack

import pytest


def test_get_local_topology_accepts_default_device():
    engine = pytest.importorskip("mooncake.engine").TransferEngine()
    default = json.loads(engine.get_local_topology())
    assert json.loads(engine.get_local_topology(device_name=None)) == default
    assert json.loads(engine.get_local_topology("")) == default


@pytest.mark.parametrize("force_shm", [False, True])
def test_explicit_tcp_ignores_rdma_device_filter(tmp_path, monkeypatch, force_shm):
    for name in (
        "MC_FORCE_TCP",
        "MC_FORCE_SHM",
        "MC_FORCE_HCA",
        "MC_USE_TENT",
        "MC_USE_TEV1",
    ):
        monkeypatch.delenv(name, raising=False)
    if force_shm:
        monkeypatch.setenv("MC_FORCE_SHM", "1")
    # Discovery would reject the filter before installing any transport.
    topology = tmp_path / "topology.json"
    topology.write_text(json.dumps({"cpu:0": [["mlx5_0"], []]}))
    monkeypatch.setenv("MC_CUSTOM_TOPO_JSON", str(topology))

    engine = pytest.importorskip("mooncake.engine")
    source, target = engine.TransferEngine(), engine.TransferEngine()
    args = ("127.0.0.1", "P2PHANDSHAKE", "tcp", "mlx5_absent")
    assert source.initialize(*args) == 0
    assert target.initialize_ext(*args, "") == 0

    src = ctypes.create_string_buffer(b"explicit tcp")
    size = ctypes.sizeof(src)
    dst = ctypes.create_string_buffer(size)
    with ExitStack() as cleanup:
        for peer, buf in ((source, src), (target, dst)):
            assert peer.register_memory(ctypes.addressof(buf), size) == 0
            cleanup.callback(peer.unregister_memory, ctypes.addressof(buf))
        endpoint = f"127.0.0.1:{target.get_rpc_port()}"
        if force_shm and not engine.SUPPORT_MULTI_PROTOCOL:
            # Exclusive SHM must not export ordinary host memory over TCP.
            assert source.get_first_buffer_address(endpoint) == 0
            return
        assert (
            source.transfer_sync_write(
                endpoint, ctypes.addressof(src), ctypes.addressof(dst), size
            )
            == 0
        )
        assert dst.raw == src.raw
