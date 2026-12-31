from datetime import timedelta
import os
import threading
import unittest

import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from mooncake import pg
from pg_test_utils import (
    MooncakePGCPUBackendTestCase,
    MooncakePGCUDABackendTestCase,
    MooncakePGWorkerContext,
    MooncakePGXPUBackendTestCase,
    resolve_device_filters,
    wait_until,
    xpu_runtime_available,
)


def _ring_send_recv_worker(
    ctx: MooncakePGWorkerContext,
) -> None:
    device = ctx.init_group()
    send_tensor = torch.tensor([ctx.rank], dtype=torch.int64, device=device)
    recv_tensor = torch.empty_like(send_tensor)
    dst = (ctx.rank + 1) % ctx.world_size
    src = (ctx.rank - 1 + ctx.world_size) % ctx.world_size
    ops = [
        dist.P2POp(op=dist.isend, tensor=send_tensor, peer=dst),
        dist.P2POp(op=dist.irecv, tensor=recv_tensor, peer=src),
    ]
    works = dist.batch_isend_irecv(ops)
    for work in works:
        work.wait()
    ctx.synchronize()
    ctx.record_result({"value": int(recv_tensor.cpu().item())})


def _direct_and_batch_send_recv_worker(
    ctx: MooncakePGWorkerContext,
) -> None:
    if ctx.world_size != 2:
        raise AssertionError("direct send/recv smoke expects world_size=2")
    device = ctx.init_group()
    peer = 1 - ctx.rank
    if ctx.rank == 0:
        direct = torch.tensor([12], dtype=torch.int32, device=device)
        dist.send(direct, dst=peer)
        batch = torch.tensor([1200], dtype=torch.int32, device=device)
        requests = dist.batch_isend_irecv([dist.P2POp(dist.isend, batch, peer=peer)])
        for request in requests:
            request.wait()
        value = {"direct": int(direct.cpu().item()), "batch": int(batch.cpu().item())}
    else:
        direct = torch.empty(1, dtype=torch.int32, device=device)
        dist.recv(direct, src=peer)
        batch = torch.empty(1, dtype=torch.int32, device=device)
        requests = dist.batch_isend_irecv([dist.P2POp(dist.irecv, batch, peer=peer)])
        for request in requests:
            request.wait()
        value = {"direct": int(direct.cpu().item()), "batch": int(batch.cpu().item())}
    ctx.synchronize()
    ctx.record_result(value)


def _chunked_send_recv_worker(ctx: MooncakePGWorkerContext) -> None:
    if ctx.world_size != 2:
        raise AssertionError("chunked P2P test expects world_size=2")
    os.environ["MOONCAKE_P2P_CHUNK_SIZE"] = str(1 << 16)
    device = ctx.init_group()
    payload = torch.full((1 << 24,), ctx.rank, dtype=torch.uint8, device=device)
    if ctx.rank == 0:
        dist.send(payload, dst=1)
        value = "sent"
    else:
        dist.recv(payload, src=0)
        if not torch.all(payload == 0).item():
            raise AssertionError("long P2P payload was corrupted")
        value = "received"
    ctx.synchronize()
    ctx.record_result({"value": value})


def _queued_send_progress_worker(ctx: MooncakePGWorkerContext) -> None:
    if ctx.world_size != 2:
        raise AssertionError("queued-send P2P test expects world_size=2")
    os.environ["MOONCAKE_P2P_CHUNK_SIZE"] = str(1 << 16)
    device = ctx.init_group()

    # Allocate and rendezvous first, under the default 10 s timeout, so process
    # startup skew and first-op connection setup stay out of the timed window.
    ready = torch.ones((1,), dtype=torch.uint8, device=device)
    if ctx.rank == 0:
        large = torch.full((1 << 30,), 0x5A, dtype=torch.uint8, device=device)
        small = torch.full((1 << 20,), 0xA5, dtype=torch.uint8, device=device)
        dist.recv(ready, src=1)
    else:
        large = torch.zeros((1 << 30,), dtype=torch.uint8, device=device)
        small = torch.zeros((1 << 20,), dtype=torch.uint8, device=device)
        dist.send(ready, dst=0)

    # 200 ms stays far below the multi-second 1 GiB transfer, so a send that
    # stops reporting progress (the #4496 regression) is still caught.
    pg.set_p2p_timeout_us(200_000)

    if ctx.rank == 0:
        large_work = dist.isend(large, dst=1)
        small_work = dist.isend(small, dst=1)
        large_work.wait()
        small_work.wait()
        if not pg.get_local_success(large_work) or not pg.get_local_success(small_work):
            raise AssertionError(
                "queued sends failed locally: no-progress timeout fired"
            )
        value = "sent"
    else:
        dist.recv(large, src=0)
        dist.recv(small, src=0)
        large_ok = torch.all(large == 0x5A).item()
        small_ok = torch.all(small == 0xA5).item()
        if not large_ok or not small_ok:
            raise AssertionError(
                f"queued sends corrupted: large_ok={large_ok}, small_ok={small_ok}"
            )
        value = {"large_ok": large_ok, "small_ok": small_ok}

    ctx.synchronize()
    ctx.record_result({"value": value})


def _ordering_worker(
    ctx: MooncakePGWorkerContext,
) -> None:
    device = ctx.init_group()
    if ctx.rank >= 2:
        ctx.record_result({"value": "skip"})
        return

    num_msgs = 4
    if ctx.rank == 0:
        send_tensors = [
            torch.tensor([i], dtype=torch.int64, device=device) for i in range(num_msgs)
        ]
        ops = [dist.P2POp(op=dist.isend, tensor=t, peer=1) for t in send_tensors]
        works = dist.batch_isend_irecv(ops)
        for work in works:
            work.wait()
        value = "ok"
    else:
        recv_tensors = [
            torch.empty(1, dtype=torch.int64, device=device) for _ in range(num_msgs)
        ]
        ops = [dist.P2POp(op=dist.irecv, tensor=t, peer=0) for t in recv_tensors]
        works = dist.batch_isend_irecv(ops)
        for work in works:
            work.wait()
        value = [int(t.cpu().item()) for t in recv_tensors]
    ctx.synchronize()
    ctx.record_result({"value": value})


def _multiple_senders_worker(
    ctx: MooncakePGWorkerContext,
) -> None:
    device = ctx.init_group()
    if ctx.rank == 0:
        send_tensor = torch.tensor([100], dtype=torch.int64, device=device)
        recv_tensor = torch.empty(1, dtype=torch.int64, device=device)
        ops = [
            dist.P2POp(op=dist.isend, tensor=send_tensor, peer=1),
            dist.P2POp(op=dist.irecv, tensor=recv_tensor, peer=1),
        ]
        works = dist.batch_isend_irecv(ops)
        for work in works:
            work.wait()
        value = int(recv_tensor.cpu().item())
    elif ctx.rank == 1:
        recv_from_0 = torch.empty(1, dtype=torch.int64, device=device)
        recv_from_2 = torch.empty(1, dtype=torch.int64, device=device)
        send_tensor = torch.tensor([101], dtype=torch.int64, device=device)
        ops = [
            dist.P2POp(op=dist.irecv, tensor=recv_from_0, peer=0),
            dist.P2POp(op=dist.irecv, tensor=recv_from_2, peer=2),
            dist.P2POp(op=dist.isend, tensor=send_tensor, peer=0),
        ]
        works = dist.batch_isend_irecv(ops)
        for work in works:
            work.wait()
        value = [int(recv_from_0.cpu().item()), int(recv_from_2.cpu().item())]
    elif ctx.rank == 2:
        send_tensor = torch.tensor([200], dtype=torch.int64, device=device)
        works = dist.batch_isend_irecv(
            [dist.P2POp(op=dist.isend, tensor=send_tensor, peer=1)]
        )
        for work in works:
            work.wait()
        value = "ok"
    else:
        value = "skip"
    ctx.synchronize()
    ctx.record_result({"value": value})


BROKEN_RANK = 1


def _p2p_fault_detection_worker(
    ctx: MooncakePGWorkerContext,
    broken_exited,
) -> None:
    """P2P fault tolerance: 2 rounds of all-to-all.
    Round 1: all healthy -> failedRanks = 0s.
    Round 2: rank 1 exited -> peer's failedRanks[1] = 1
    """

    def p2p_all_to_all(ctx, device):
        """All-to-all P2P send/recv. Returns work handles."""
        ops = []
        for p in range(ctx.world_size):
            if p == ctx.rank:
                continue
            s = torch.tensor([ctx.rank], dtype=torch.int64, device=device)
            r = torch.empty_like(s)
            ops.append(dist.P2POp(op=dist.isend, tensor=s, peer=p))
            ops.append(dist.P2POp(op=dist.irecv, tensor=r, peer=p))
        return dist.batch_isend_irecv(ops)

    device = ctx.init_group()
    backend = ctx.get_backend()

    # Round 1: all healthy
    works = p2p_all_to_all(ctx, device)
    for w in works:
        w.wait()
    ctx.synchronize()
    for w in works:
        assert pg.get_local_success(
            w
        ), f"rank {ctx.rank} round 1: all P2P ops should succeed locally"
        failed_ranks_hint = pg.get_failed_ranks_hint(w)
        assert (
            failed_ranks_hint.cpu().tolist() == [0] * ctx.world_size
        ), f"rank {ctx.rank} round 1: failed_ranks_hint={failed_ranks_hint.cpu().tolist()}"

    if ctx.rank == BROKEN_RANK:
        ctx.record_result({"role": "broken"})
        broken_exited.set()
        os._exit(0)

    broken_exited.wait()

    # Round 2: BROKEN_RANK is dead
    works = p2p_all_to_all(ctx, device)
    for w in works:
        w.wait()

    normal_failed_ranks_hint = [0] * ctx.world_size
    broken_peer_failed_ranks_hint = [0] * ctx.world_size
    broken_peer_failed_ranks_hint[BROKEN_RANK] = 1
    peers = [p for p in range(ctx.world_size) if p != ctx.rank]
    for w, peer in zip(works, [p for p in peers for _ in range(2)]):
        failed_ranks_hint = pg.get_failed_ranks_hint(w)
        expected = (
            broken_peer_failed_ranks_hint
            if peer == BROKEN_RANK
            else normal_failed_ranks_hint
        )
        assert failed_ranks_hint.cpu().tolist() == expected
        if peer == BROKEN_RANK:
            assert not pg.get_local_success(
                w
            ), f"rank {ctx.rank} round 2: P2P with broken peer should fail locally"

    expected_active_ranks = [1] * ctx.world_size
    expected_active_ranks[BROKEN_RANK] = 0
    active_ranks = pg.get_active_ranks(backend).cpu().tolist()
    assert active_ranks == expected_active_ranks, (
        "auto_sync_on_failure should apply the group view before "
        f"failed P2P completion, got active_ranks={active_ranks}"
    )

    ctx.record_result({"role": "survivor"})


def _p2p_work_timeout_and_post_release_worker(
    ctx: MooncakePGWorkerContext, allow_send
) -> None:
    dev = ctx.init_group()
    if ctx.rank == 0:
        assert allow_send.wait(timeout=10.0)
        w = dist.isend(torch.tensor([10, 20, 30, 40], dtype=torch.int64, device=dev), 1)
        wait_until(w.is_completed, timeout_s=10.0, poll_interval_s=0.001)
        assert w.is_completed() and w.is_success() and w.wait()
        assert pg.get_local_success(w)
        ctx.record_result({"value": "sent"})
        return

    view = torch.zeros((4, 2), dtype=torch.int64, device=dev)[:, 0]
    work = dist.irecv(view, src=0)
    assert not work.wait(timedelta(milliseconds=20))
    assert not (work.is_completed() or work.is_success() or pg.get_local_success(work))
    allow_send.set()
    barrier, results, errs = threading.Barrier(4), [], []

    def _poll() -> None:
        try:
            barrier.wait(timeout=10.0)
            results.append((work.wait(), work.is_completed(), work.is_success()))
        except BaseException as exc:
            errs.append(exc)

    threads = [threading.Thread(target=_poll) for _ in range(4)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=10.0)
    assert not errs and results == [(True, True, True)] * 4
    assert pg.get_local_success(work)
    assert pg.get_failed_ranks_hint(work).cpu().tolist() == [0, 0]
    ctx.synchronize()
    ctx.record_result({"value": view.cpu().tolist()})


class _P2PMixin:
    world_size = 4

    def test_ring_send_recv(self) -> None:
        rows = self.spawn_backend_and_collect(_ring_send_recv_worker)
        self.assert_all_ok(rows)
        for row in rows:
            expected = (row["rank"] - 1 + self.world_size) % self.world_size
            self.assertEqual(row["value"], expected)

    def test_direct_and_batch_send_recv(self) -> None:
        rows = self.spawn_backend_and_collect(
            _direct_and_batch_send_recv_worker,
            world_size=2,
            nprocs=2,
        )
        self.assert_all_ok(rows)
        for row in rows:
            self.assertEqual(row["direct"], 12)
            self.assertEqual(row["batch"], 1200)

    def test_ordering_between_two_ranks(self) -> None:
        rows = self.spawn_backend_and_collect(_ordering_worker)
        self.assert_all_ok(rows)
        rank1 = next(row for row in rows if row["rank"] == 1)
        self.assertEqual(rank1["value"], list(range(4)))

    def test_p2p_fault_detection(self) -> None:
        """Test P2P fault detection: failedRanks and activeRanks on P2P failure."""
        spawn_ctx = mp.get_context("spawn")
        broken_exited = spawn_ctx.Event()

        rows = self.spawn_backend_and_collect(
            _p2p_fault_detection_worker,
            broken_exited,
            world_size=3,
            nprocs=3,
            timeout_s=75.0,
        )

        self.assert_all_ok(rows)

        survivor_rows = [r for r in rows if r.get("role") == "survivor"]
        broken_rows = [r for r in rows if r.get("role") == "broken"]
        self.assertEqual(len(survivor_rows), 2)
        self.assertGreaterEqual(len(broken_rows), 1)

    def test_multiple_senders_to_same_receiver(self) -> None:
        if self.world_size < 3:
            self.skipTest("multiple-sender P2P coverage requires at least 3 ranks")
        rows = self.spawn_backend_and_collect(_multiple_senders_worker)
        self.assert_all_ok(rows)
        rank0 = next(row for row in rows if row["rank"] == 0)
        rank1 = next(row for row in rows if row["rank"] == 1)
        rank2 = next(row for row in rows if row["rank"] == 2)
        self.assertEqual(rank0["value"], 101)
        self.assertIn(100, rank1["value"])
        self.assertIn(200, rank1["value"])
        self.assertEqual(len(rank1["value"]), 2)
        self.assertEqual(rank2["value"], "ok")

    def test_chunked_send_recv(self) -> None:
        rows = self.spawn_backend_and_collect(
            _chunked_send_recv_worker,
            world_size=2,
            nprocs=2,
            timeout_s=120.0,
        )
        self.assert_all_ok(rows)
        self.assertEqual({row["value"] for row in rows}, {"sent", "received"})

    def test_queued_send_progress_does_not_timeout(self) -> None:
        device_filters = resolve_device_filters(self.device_filters)
        if device_filters is None:
            device_filters = sorted(
                os.listdir("/sys/class/infiniband")
                if os.path.isdir("/sys/class/infiniband")
                else []
            )
        if not device_filters:
            self.skipTest("queued-send timeout regression requires an RDMA device")
        rows = self.spawn_backend_and_collect(
            _queued_send_progress_worker,
            device_filters=device_filters[:1],
            world_size=2,
            nprocs=2,
            timeout_s=180.0,
        )
        self.assert_all_ok(rows)
        receiver = next(row for row in rows if row["rank"] == 1)
        self.assertEqual(receiver["value"], {"large_ok": True, "small_ok": True})

    def test_p2p_work_timeout_and_post_release_queries(self) -> None:
        rows = self.spawn_backend_and_collect(
            _p2p_work_timeout_and_post_release_worker,
            mp.get_context("spawn").Event(),
            world_size=2,
            nprocs=2,
        )
        self.assert_all_ok(rows)
        self.assertEqual(
            next(r for r in rows if r["rank"] == 1)["value"], [10, 20, 30, 40]
        )


class TestMooncakePGP2PCPU(_P2PMixin, MooncakePGCPUBackendTestCase):
    pass


class TestMooncakePGP2PCUDA(_P2PMixin, MooncakePGCUDABackendTestCase):
    @classmethod
    def configure_for_cuda_device_count(cls, device_count: int) -> None:
        if device_count < 2:
            return
        cls.world_size = min(device_count, 4)


class TestMooncakePGP2PXPU(_P2PMixin, MooncakePGXPUBackendTestCase):
    world_size = 2

    def test_p2p_fault_detection(self) -> None:
        # The test spawns three ranks whatever the class's world size is.
        if not xpu_runtime_available(3):
            self.skipTest("P2P fault detection requires 3 visible XPU devices")
        super().test_p2p_fault_detection()


if __name__ == "__main__":
    unittest.main()
