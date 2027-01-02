#!/usr/bin/env python3
"""Run SGLang E/P/D against a real Mooncake Store on three CUDA GPUs.

Requires SGLang, Mooncake, sglang-router, and a local multimodal model.
Run with Python, --model pointing to Qwen3.5-0.8B, and --output to a new directory.
"""

import argparse
import base64
from contextlib import ExitStack
import io
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import time

ROLE = os.getenv("EPD_CACHE_TEST_ROLE")
HOST = "127.0.0.1"


def record(event, **fields):
    with Path(os.environ["EPD_CACHE_TEST_EVENTS"]).open("a") as stream:
        print(json.dumps(dict(event=event, pid=os.getpid(), **fields)), file=stream)


def save_embedding(name, tensor):
    import torch

    path = Path(os.environ["EPD_CACHE_TEST_EVENTS"]).with_suffix(
        f".{name}.{os.getpid()}.{time.monotonic_ns()}.pt"
    )
    torch.save(tensor.detach().contiguous().cpu(), path)
    return str(path)


def observe():
    if ROLE == "prefill":
        from sglang.srt.disaggregation.encoder.receiver import WaitingMMRequestBase

        assemble = WaitingMMRequestBase._finish_assemble

        def observe_assemble(self, embeddings):
            assemble(self, embeddings)
            for modality, tensor in embeddings.items():
                if modality.name == "IMAGE":
                    record("prefill", tensor=save_embedding("prefill", tensor))

        WaitingMMRequestBase._finish_assemble = observe_assemble
    elif ROLE == "encoder":
        from msgspec.structs import replace

        from sglang.srt.disaggregation.encoder.server import MMEncoder
        from sglang.srt.mem_cache.storage.mooncake_store.mooncake_embedding_store import (
            MooncakeEmbeddingStore,
        )

        compute = MMEncoder._compute_embedding

        async def observe_compute(self, ctx, **kwargs):
            if ctx.is_health_check:
                return await compute(self, ctx, **kwargs)

            def observe_forward(items):
                result = ctx.get_feature_fn(items)
                record(
                    "vision_forward",
                    image_count=sum(len(item.image_grid_thw) for item in items),
                    tensor=save_embedding("vision", result),
                )
                return result

            record(
                "encoder_input",
                keys=ctx.str_mm_hashes,
                token_counts=list(ctx.preprocess_result.token_counts),
            )
            return await compute(
                self, replace(ctx, get_feature_fn=observe_forward), **kwargs
            )

        MMEncoder._compute_embedding = observe_compute

        get = MooncakeEmbeddingStore.batch_get_into_multi_buffers

        def observe_get(self, hashes, ptrs, sizes):
            result = get(self, hashes, ptrs, sizes)
            record("store_get", keys=hashes, success=result)
            return result

        MooncakeEmbeddingStore.batch_get_into_multi_buffers = observe_get


def stop(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


def wait_until(predicate, description, processes=(), timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for name, process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"{name} exited with status {process.returncode}")
        result = predicate()
        if result:
            return result
        time.sleep(0.25)
    raise TimeoutError(f"Timed out waiting for {description}")


def run_test(args):
    import requests
    import torch
    from mooncake.store import MooncakeDistributedStore
    from PIL import Image

    output = args.output.resolve()
    output.mkdir(parents=True)
    with ExitStack() as sockets:
        ports = []
        for _ in range(9):
            sock = sockets.enter_context(socket.socket())
            sock.bind((HOST, 0))
            ports.append(sock.getsockname()[1])
    (
        master_port,
        metadata_port,
        metrics_port,
        encoder_port,
        p_port,
        d_port,
        boot_port,
        router_port,
        encoder_bootstrap_port,
    ) = ports

    def addr(port):
        return f"{HOST}:{port}"

    def url(port):
        return f"http://{addr(port)}"

    metadata = f"{url(metadata_port)}/metadata"
    store_address = addr(master_port)
    config = output / "store.json"
    config.write_text(
        json.dumps(
            dict(
                local_hostname=HOST,
                metadata_server=metadata,
                master_server_address=store_address,
                global_segment_size=0,
                protocol="tcp",
                device_name="",
            )
        )
    )
    gpus = os.environ.get("CUDA_VISIBLE_DEVICES", "").split(",")
    if len(gpus) != 3 or len(set(gpus)) != 3:
        raise ValueError("Set CUDA_VISIBLE_DEVICES to exactly three allocated GPU IDs")
    env = {
        **os.environ,
        "SGLANG_HICACHE_MOONCAKE_CONFIG_PATH": str(config),
        "SGLANG_HICACHE_MOONCAKE_REUSE_TE": "0",
        "MC_FORCE_TCP": "1",
    }

    def start(stack, name, command, device="", role=""):
        with (output / f"{name}.log").open("w") as log:
            process = subprocess.Popen(
                command,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                env={
                    **env,
                    "CUDA_VISIBLE_DEVICES": device,
                    "EPD_CACHE_TEST_ROLE": role,
                    "EPD_CACHE_TEST_EVENTS": str(output / f"{name}.jsonl"),
                },
            )
        stack.callback(stop, process)
        print(f"Started {name} (PID {process.pid})", flush=True)
        return name, process

    model_args = [
        "--model-path",
        args.model,
        "--served-model-name",
        "epd-cache-test",
        "--host",
        HOST,
        "--tp",
        "1",
        "--dtype",
        "bfloat16",
        "--context-length",
        "2048",
        "--max-total-tokens",
        "4096",
        "--max-running-requests",
        "4",
        "--disable-decode-cuda-graph",
        "--disable-prefill-cuda-graph",
        "--disable-radix-cache",
        "--skip-server-warmup",
        "--mem-fraction-static",
        "0.4",
        "--attention-backend",
        "triton",
    ]

    def serve(stack, name, role, port, device, flags):
        return start(
            stack,
            name,
            [
                sys.executable,
                str(Path(__file__).resolve()),
                *model_args,
                "--port",
                str(port),
                *flags,
            ],
            device,
            role,
        )

    def events(name, kind):
        path = output / f"{name}.jsonl"
        if not path.exists():
            return []
        return [
            e
            for line in path.read_text().splitlines()
            if (e := json.loads(line))["event"] == kind
        ]

    def one(name, kind):
        entries = events(name, kind)
        if len(entries) != 1:
            raise AssertionError(f"{name}: expected one {kind}, observed {entries}")
        return entries[0]

    def health(port):
        try:
            return requests.get(f"{url(port)}/health", timeout=1).ok
        except requests.RequestException:
            return False

    def register_encoder():
        response = requests.post(
            f"{url(encoder_bootstrap_port)}/register_encoder_url",
            json={"url": url(encoder_port)},
            timeout=4,
        )
        response.raise_for_status()

    def master_listening():
        try:
            with socket.create_connection((HOST, master_port), timeout=1):
                return True
        except OSError:
            return False

    def image(color):
        buf = io.BytesIO()
        Image.new("RGB", (112, 112), color).save(buf, "PNG")
        return {
            "type": "image_url",
            "image_url": {
                "url": "data:image/png;base64,"
                + base64.b64encode(buf.getvalue()).decode()
            },
        }

    x, y = image("red"), image("blue")

    def request(label, images, running):
        response = requests.post(
            f"{url(router_port)}/v1/chat/completions",
            json=dict(
                model="epd-cache-test",
                messages=[
                    {
                        "role": "user",
                        "content": [
                            *images,
                            {"type": "text", "text": "List the image colors in order."},
                        ],
                    }
                ],
                temperature=0,
                max_tokens=16,
                chat_template_kwargs={"enable_thinking": False},
            ),
            timeout=180,
        )
        (output / f"{label}.response.json").write_text(response.text)
        response.raise_for_status()
        data = response.json()
        message = data["choices"][0]["message"]["content"]
        assert message, data
        for name, process in running:
            assert process.poll() is None, f"{name} exited during {label}"
        return (
            message,
            data["usage"]["prompt_tokens"],
            data["choices"][0]["finish_reason"],
        )

    epd_flags = ["--encoder-transfer-backend", "zmq_to_scheduler"]
    pd_flags = [
        "--disaggregation-transfer-backend",
        "mooncake",
        "--disaggregation-bootstrap-port",
        str(boot_port),
    ]
    with ExitStack() as cluster:
        master = shutil.which(args.master) or args.master
        store_process = start(
            cluster,
            "master",
            [
                master,
                f"--rpc_port={master_port}",
                f"--rpc_address={HOST}",
                "--enable_http_metadata_server=true",
                f"--http_metadata_server_host={HOST}",
                f"--http_metadata_server_port={metadata_port}",
                f"--metrics_port={metrics_port}",
            ],
        )
        wait_until(master_listening, "Mooncake Master", [store_process])
        store = MooncakeDistributedStore()
        cluster.callback(store.close)
        assert (
            store.setup(HOST, metadata, 256 << 20, 16 << 20, "tcp", "", store_address)
            == 0
        )

        with ExitStack() as cold:
            cold_e = serve(
                cold,
                "cold",
                "encoder",
                encoder_port,
                gpus[0],
                ["--encoder-only", *epd_flags],
            )
            prefill = serve(
                cluster,
                "prefill",
                "prefill",
                p_port,
                gpus[1],
                [
                    "--language-only",
                    "--encoder-urls",
                    url(encoder_port),
                    "--encoder-bootstrap-port",
                    str(encoder_bootstrap_port),
                    *epd_flags,
                    "--disaggregation-mode",
                    "prefill",
                    *pd_flags,
                ],
            )
            decode = serve(
                cluster,
                "decode",
                "decode",
                d_port,
                gpus[2],
                ["--disaggregation-mode", "decode", *pd_flags],
            )
            running = [store_process, prefill, decode]
            for name, process, port in [
                (*cold_e, encoder_port),
                (*prefill, p_port),
                (*decode, d_port),
            ]:
                wait_until(lambda: health(port), name, [*running, (name, process)])
            router = start(
                cluster,
                "router",
                [
                    sys.executable,
                    "-m",
                    "sglang_router.launch_router",
                    "--pd-disaggregation",
                    "--mini-lb",
                    "--prefill",
                    url(p_port),
                    str(boot_port),
                    "--decode",
                    url(d_port),
                    "--host",
                    HOST,
                    "--port",
                    str(router_port),
                ],
            )
            running.append(router)
            wait_until(lambda: health(router_port), "router", running)
            cold_result = request("cold", [x, y], [*running, cold_e])

        with ExitStack() as warm:
            a = serve(
                warm,
                "encoder-a",
                "encoder",
                encoder_port,
                gpus[0],
                ["--encoder-only", *epd_flags, "--enable-mm-global-cache"],
            )
            wait_until(lambda: health(encoder_port), "encoder A", [*running, a])
            register_encoder()
            request("warm-x", [x], [*running, a])
            (key_x,) = one("encoder-a", "encoder_input")["keys"]
            wait_until(
                lambda: store.is_exist(f"emb_{key_x}") == 1,
                "X visible from an independent Store client",
                [*running, a],
            )
            print(f"Store made X visible after encoder A ran: {key_x}", flush=True)

        assert store.is_exist(f"emb_{key_x}") == 1, "X was lost when encoder A exited"
        b = serve(
            cluster,
            "encoder-b",
            "encoder",
            encoder_port,
            gpus[0],
            ["--encoder-only", *epd_flags, "--enable-mm-global-cache"],
        )
        wait_until(lambda: health(encoder_port), "fresh encoder B", [*running, b])
        register_encoder()
        warm_result = request("cached-xy", [x, y], [*running, b])

        assert one("cold", "encoder_input")["keys"] is None
        assert events("cold", "store_get") == []
        assert one("cold", "vision_forward")["image_count"] == 2
        assert one("encoder-a", "vision_forward")["image_count"] == 1
        assert events("encoder-a", "store_get") == []
        mixed = one("encoder-b", "encoder_input")
        assert mixed["keys"][0] == key_x and len(set(mixed["keys"])) == 2, mixed
        read = one("encoder-b", "store_get")
        assert read["keys"] == [key_x] and read["success"] == [True], read
        assert read["pid"] != one("encoder-a", "encoder_input")["pid"]
        assert one("encoder-b", "vision_forward")["image_count"] == 1
        received = events("prefill", "prefill")
        assert len(received) == 3, received

        def load(entry):
            return torch.load(entry["tensor"], weights_only=True)

        cold_xy, warm_x, cached_xy = map(load, received)
        x_rows, y_rows = mixed["token_counts"]
        assert cold_xy.shape == cached_xy.shape
        assert cached_xy.shape[0] == x_rows + y_rows
        cached_x, cached_y = cached_xy.split([x_rows, y_rows])
        torch.testing.assert_close(cached_x, warm_x, rtol=0, atol=0)
        encoded_y = load(one("encoder-b", "vision_forward")).reshape_as(cached_y)
        torch.testing.assert_close(cached_y, encoded_y, rtol=0, atol=0)
        assert not torch.equal(cached_x, cached_y), "images need distinct embeddings"
        # A fused two-image forward and single-image forwards can round differently.
        torch.testing.assert_close(
            cached_xy.float(), cold_xy.float(), rtol=0.02, atol=0.04
        )
        assert warm_result == cold_result, (warm_result, cold_result)

        summary = dict(
            cold_encoded_images=2,
            warm_a_encoded_images=1,
            b_encoded_images=1,
            a_pid=a[1].pid,
            b_pid=b[1].pid,
            x_store_key=key_x,
            prefill_x_rows=x_rows,
            prefill_y_rows=y_rows,
            cold_max_abs_delta=(cold_xy.float() - cached_xy.float()).abs().max().item(),
            cold_and_cached_result=list(cold_result),
        )
        (output / "result.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(json.dumps(summary, indent=2), flush=True)


if ROLE and __name__ in {"__main__", "__mp_main__"}:
    observe()

if __name__ == "__main__":
    if ROLE:
        from sglang.launch_server import run_server
        from sglang.srt.plugins import load_plugins
        from sglang.srt.server_args import prepare_server_args

        load_plugins()
        run_server(prepare_server_args(sys.argv[1:]))
    else:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--model", required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--master", default="mooncake_master")
        run_test(parser.parse_args())
