"""
This test case is from the sglang community: https://github.com/sgl-project/sglang/blob/main/test/srt/hicache/test_hicache_storage_mooncake_backend.py
However, it overrides the mem-fraction-static parameter setting of HiCacheStorageBaseMixin, changing it from 0.6 to 0.8

Benchmark tests for HiCache Storage with Mooncake backend.
Usage:
    python3 -m pytest test/srt/hicache/test_hicache_storage_mooncake_backend.py -v
"""

import os
import socket
import subprocess
import sys
import time
import unittest

import requests
from test_hicache_storage_file_backend import HiCacheStorageBaseMixin

from sglang.test.test_utils import (
    DEFAULT_MLA_MODEL_NAME_FOR_TEST,
    CustomTestCase,
    find_available_port,
    is_in_ci,
)

ROCM_MHA_MODEL_NAME_FOR_TEST = "Qwen/Qwen3-8B"


class HiCacheStorageMooncakeBackendBaseMixin(HiCacheStorageBaseMixin):
    """Base mixin class with common setup and utilities"""

    # Default port ranges for Mooncake services - can be overridden in subclasses
    mooncake_master_port_base = 50051
    mooncake_metadata_port_base = 8080

    @staticmethod
    def _store_backend():
        return os.getenv("MOONCAKE_STORE_BACKEND", "centralized")

    @classmethod
    def _get_model_name(cls):
        if os.getenv("CI_ACCELERATOR") == "rocm":
            return ROCM_MHA_MODEL_NAME_FOR_TEST
        return super()._get_model_name()

    @classmethod
    def setUpClass(cls):
        """Prepare the selected Store before launching SGLang."""
        cls.mooncake_master_port = find_available_port(
            HiCacheStorageMooncakeBackendBaseMixin.mooncake_master_port_base
        )
        cls._start_mooncake_services()
        super().setUpClass()

    @classmethod
    def tearDownClass(cls):
        """Stop SGLang before its Store services."""
        super().tearDownClass()
        cls._stop_mooncake_services()

    @classmethod
    def _start_mooncake_services(cls):
        handlers = {
            "centralized": cls._start_mooncake_services_centralized,
            "rs": cls._start_mooncake_services_rs,
            "p2p": cls._start_mooncake_services_p2p,
        }
        handlers[cls._store_backend()]()

    @classmethod
    def _start_mooncake_services_rs(cls):
        cls.mooncake_metadata_port = cls.mooncake_master_port
        print(
            f"Starting Store-RS Redis metadata on port {cls.mooncake_master_port}"
        )
        cls.redis_service_process = subprocess.Popen(
            [
                "redis-server",
                "--bind",
                "127.0.0.1",
                "--port",
                str(cls.mooncake_master_port),
                "--save",
                "",
                "--appendonly",
                "no",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            preexec_fn=os.setsid,
        )
        cls._wait_for_redis_ready()

    @classmethod
    def _start_http_metadata(cls):
        cls.mooncake_metadata_port = find_available_port(
            HiCacheStorageMooncakeBackendBaseMixin.mooncake_metadata_port_base
        )
        print("Starting Mooncake services...")
        print(
            f"Using master port: {cls.mooncake_master_port}, metadata port: {cls.mooncake_metadata_port}"
        )

        # The metadata service is bound to loopback on purpose: it refuses an
        # unauthenticated non-loopback bind (mooncake #4472), and every client
        # used by this test runs on the same host. Child output is inherited so
        # a failed launch shows up in the CI log instead of being swallowed by
        # an unread pipe.
        cls.metadata_service_process = cls._spawn_service(
            "metadata",
            [
                sys.executable,
                "-m",
                "mooncake.http_metadata_server",
                "--host",
                "127.0.0.1",
                "--port",
                str(cls.mooncake_metadata_port),
            ],
        )

    @classmethod
    def _start_mooncake_services_centralized(cls):
        cls._start_http_metadata()
        cls.master_service_process = cls._spawn_service(
            "master",
            ["mooncake_master", "--port", str(cls.mooncake_master_port)],
        )

        cls._wait_for_metadata_and_master()

    @classmethod
    def _start_mooncake_services_p2p(cls):
        """Start the services shared by all SGLang standalone Dummy clients."""
        cls.process = None
        cls._start_http_metadata()
        cls.master_service_process = cls._spawn_service(
            "P2P master",
            [
                "mooncake_p2p_master",
                "--client_ttl=60",
                "--rpc_address=127.0.0.1",
                f"--rpc_port={cls.mooncake_master_port}",
                "--metrics_port=0",
                "--enable_metric_reporting=false",
                "--enable_ha=false",
            ],
        )
        cls._wait_for_metadata_and_master()

        cls.mooncake_real_port = find_available_port(cls.mooncake_master_port + 1)
        metadata_url = f"http://127.0.0.1:{cls.mooncake_metadata_port}/metadata"
        # One 4 GiB DRAM tier for the standalone Real.
        tier_config = (
            '{"tiers":[{"type":"DRAM","capacity":4294967296,'
            '"priority":100,"allocator_type":"OFFSET"}]}'
        )
        cls.real_service_process = cls._spawn_service(
            "P2P Real",
            [
                "mooncake_p2p_client",
                "--host=127.0.0.1",
                f"--metadata_server={metadata_url}",
                "--protocol=tcp",
                "--client_rpc_port=0",
                f"--master_server_address=127.0.0.1:{cls.mooncake_master_port}",
                f"--port={cls.mooncake_real_port}",
                f"--tiered_backend_config={tier_config}",
                "--enable_http_server=false",
                "--enable_client_metric_collection=false",
                "--async_sender_thread_count=0",
                "--te_async_poll_worker_num=2",
            ],
        )
        cls._wait_for_p2p_real(cls.real_service_process)

    @classmethod
    def _spawn_service(cls, name, command):
        """Start a Mooncake service process, returning None if it cannot be spawned"""
        try:
            process = subprocess.Popen(
                command,
                preexec_fn=os.setsid,  # Create new process group
            )
        except (FileNotFoundError, subprocess.SubprocessError) as e:
            print(f"Warning: Could not start Mooncake {name} service: {e}")
            return None
        print(f"Mooncake {name} service started (pid={process.pid})")
        return process

    @classmethod
    def _wait_for_redis_ready(cls, timeout: int = 60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if cls.redis_service_process.poll() is not None:
                stdout, stderr = cls.redis_service_process.communicate()
                raise RuntimeError(
                    "Store-RS Redis metadata exited before becoming ready: "
                    f"stdout={stdout.decode(errors='replace')} "
                    f"stderr={stderr.decode(errors='replace')}"
                )
            probe = subprocess.run(
                [
                    "redis-cli",
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(cls.mooncake_master_port),
                    "PING",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            if probe.returncode == 0 and probe.stdout.strip() == "PONG":
                print("Store-RS Redis metadata is ready")
                return True
            time.sleep(0.2)
        raise RuntimeError("Store-RS Redis metadata did not become ready")

    @classmethod
    def _wait_for_metadata_and_master(cls, timeout: int = 60):
        print("Waiting for Mooncake services to be ready...")

        deadline = time.time() + timeout
        metadata_ready = False
        master_ready = False

        while time.time() < deadline:
            cls._ensure_service_running("metadata", cls.metadata_service_process)
            cls._ensure_service_running("master", cls.master_service_process)

            if not metadata_ready and cls._probe_metadata_endpoint():
                metadata_ready = True
                print("Mooncake metadata service is ready")

            if not master_ready and cls._probe_tcp_port(cls.mooncake_master_port):
                master_ready = True
                print("Mooncake master service is ready")

            # Both services should be ready
            if metadata_ready and master_ready:
                print("Mooncake metadata and master services are ready")
                return True

            time.sleep(1)

        raise RuntimeError(
            f"Mooncake services were not ready within {timeout}s "
            f"(metadata port {cls.mooncake_metadata_port}: "
            f"{'ready' if metadata_ready else 'not ready'}, "
            f"master port {cls.mooncake_master_port}: "
            f"{'ready' if master_ready else 'not ready'})"
        )

    @classmethod
    def _wait_for_p2p_real(cls, process, timeout=60):
        port = cls.mooncake_real_port
        # Linux prefixes the literal '@' in Real's abstract socket name with '@'.
        socket_name = f"@@mooncake_client_{port}.sock"
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            cls._ensure_service_running("metadata", cls.metadata_service_process)
            cls._ensure_service_running("P2P master", cls.master_service_process)
            cls._ensure_service_running("P2P Real", process)
            # Inspect the listener without sending an invalid FD registration.
            with open("/proc/net/unix", encoding="utf-8") as sockets:
                unix_ready = any(
                    len(fields) == 8
                    and fields[7] == socket_name
                    and fields[3] == "00010000"  # SO_ACCEPTCON
                    for fields in map(str.split, sockets)
                )
            if unix_ready and cls._probe_tcp_port(port):
                print(f"P2P Real ready at 127.0.0.1:{port} and {socket_name}")
                return
            time.sleep(0.2)
        raise RuntimeError(
            f"P2P Real (pid={process.pid}) not ready on port {port} "
            f"and {socket_name} within {timeout}s"
        )

    @staticmethod
    def _ensure_service_running(name, process):
        """Raise if a Mooncake service process has already exited"""
        if process is None:
            raise RuntimeError(f"Mooncake {name} service was never started")
        return_code = process.poll()
        if return_code is not None:
            raise RuntimeError(
                f"Mooncake {name} service exited with code {return_code} before "
                "it became ready; check the service output above"
            )

    @classmethod
    def _probe_metadata_endpoint(cls) -> bool:
        """Return True once the metadata service answers requests"""
        # Any HTTP status means the listener is up: a missing key is answered
        # with 400/404 and a token-protected server with 401.
        url = (
            f"http://127.0.0.1:{cls.mooncake_metadata_port}"
            "/metadata?key=__hicache_probe__"
        )
        try:
            requests.get(url, timeout=2)
        except (requests.RequestException, ConnectionError):
            # Service might not be fully started yet
            return False
        return True

    @classmethod
    def _probe_tcp_port(cls, port: int, host: str = "127.0.0.1") -> bool:
        """Return True when something accepts connections on host:port"""
        try:
            with socket.create_connection((host, port), timeout=2):
                return True
        except OSError:
            return False

    @classmethod
    def _stop_mooncake_services(cls):
        handlers = {
            "centralized": cls._stop_mooncake_services_centralized,
            "rs": cls._stop_mooncake_services_rs,
            "p2p": cls._stop_mooncake_services_p2p,
        }
        handlers[cls._store_backend()]()

    @classmethod
    def _stop_mooncake_services_rs(cls):
        process = getattr(cls, "redis_service_process", None)
        if process is not None and process.poll() is None:
            try:
                os.killpg(os.getpgid(process.pid), 9)
                process.wait(timeout=5)
            except (ProcessLookupError, subprocess.TimeoutExpired, OSError) as e:
                print(f"Warning: Could not stop Store-RS Redis metadata: {e}")

    @classmethod
    def _stop_mooncake_services_centralized(cls):
        cls._stop_service_processes("metadata", "master")

    @classmethod
    def _stop_mooncake_services_p2p(cls):
        cls._stop_service_processes("real", "master", "metadata")

    @classmethod
    def _stop_service_processes(cls, *names):
        print("Stopping Mooncake services...")

        for name in names:
            process = getattr(cls, f"{name}_service_process", None)
            if process is None:
                continue
            if process.poll() is not None:
                # Already gone, e.g. it exited during readiness detection.
                print(f"Mooncake {name} service already exited")
                continue
            try:
                os.killpg(os.getpgid(process.pid), 9)
                process.wait(timeout=5)
                print(f"Mooncake {name} service stopped")
            except (ProcessLookupError, subprocess.TimeoutExpired, OSError) as e:
                print(f"Warning: Could not stop Mooncake {name} service: {e}")

    @classmethod
    def _get_additional_server_args_and_env(cls):
        """Get additional server arguments specific to configuration - override in subclasses"""

        server_args = {
            "--tp-size": 2,
            "--hicache-ratio": 2,
            "--hicache-storage-backend": "mooncake",
            "--mem-fraction-static": 0.8,
        }

        worker_configs = {
            "centralized": cls._worker_config_centralized,
            "rs": cls._worker_config_rs,
            "p2p": cls._worker_config_p2p,
        }
        env_vars = worker_configs[cls._store_backend()](server_args)
        return server_args, env_vars

    @classmethod
    def _worker_config_centralized(cls, _server_args):
        # Configure the centralized Store with dynamic ports.
        return {
            "MOONCAKE_MASTER": f"127.0.0.1:{cls.mooncake_master_port}",
            "MOONCAKE_PROTOCOL": "tcp",
            "MC_MS_AUTO_DISC": "0",
            "MOONCAKE_DEVICE": "",
            "MOONCAKE_TE_META_DATA_SERVER": f"http://127.0.0.1:{cls.mooncake_metadata_port}/metadata",
            "MOONCAKE_GLOBAL_SEGMENT_SIZE": "4294967296",  # 4 GiB
        }

    @classmethod
    def _worker_config_rs(cls, _server_args):
        redis_url = f"redis://127.0.0.1:{cls.mooncake_master_port}/0"
        return {
            "MOONCAKE_STORE_BACKEND": "rs",
            # SGLang passes these two values to the compatibility setup API.
            # Store-RS interprets them as its data-plane and routing metadata.
            "MOONCAKE_MASTER": redis_url,
            "MOONCAKE_TE_META_DATA_SERVER": redis_url,
            "MOONCAKE_CHECK_SERVER": "false",
            "MOONCAKE_PROTOCOL": "rdma",
            "MOONCAKE_DEVICE": os.getenv("MOONCAKE_TRANSFER_DEVICE", ""),
            "MOONCAKE_GLOBAL_SEGMENT_SIZE": "1073741824",  # 1 GiB
            "MC_STORE_RS_METADATA_URL": redis_url,
            "MC_STORE_RS_TRANSPORT_METADATA_URL": redis_url,
            # The T-One runner already selects Classic TE or TENT with
            # MC_USE_TENT. Store-RS uses its own backend name internally,
            # so derive it here instead of exposing a second CI selector.
            "MC_STORE_RS_TRANSPORT_BACKEND": (
                "tent" if os.getenv("MC_USE_TENT") == "1" else "classic-te"
            ),
            "MC_STORE_RS_ROUTE_CONTROL": "embedded-wrh",
            "MC_STORE_RS_REPLICA_COUNT": "1",
        }

    @classmethod
    def _worker_config_p2p(cls, server_args):
        real_address = f"127.0.0.1:{cls.mooncake_real_port}"
        # The parent supplies an inline JSON object. Keep its fields and append
        # the fixture overrides last so SGLang uses this Real.
        extra_arg = "--hicache-storage-backend-extra-config"
        base_config = cls._get_base_server_args().get(extra_arg, "{}")
        prefix = base_config.rstrip().removesuffix("}").strip()
        separator = "" if prefix == "{" else ","
        server_args[extra_arg] = (
            f'{prefix}{separator}"standalone_storage":true,"check_server":false,'
            f'"client_server_address":"{real_address}"}}'
        )
        return {
            "MOONCAKE_STORE_BACKEND": "p2p",
            "MOONCAKE_STANDALONE_STORAGE": "true",
            "MOONCAKE_CLIENT": real_address,
            "MOONCAKE_CHECK_SERVER": "false",
        }


'''
# Same as #10131, layer first layout test TODO(mateng): will make it work
class TestMooncakeBackendLayerFirstLayout(
    HiCacheStorageMooncakeBackendBaseMixin, CustomTestCase
):
    """Layer first layout tests for HiCache-Mooncake backend"""

    @classmethod
    def _get_additional_server_args_and_env(cls):
        """Get additional server arguments specific to configuration - override in subclasses"""
        server_args, env_vars = super()._get_additional_server_args_and_env()
        server_args["--hicache-mem-layout"] = "layer_first"
        server_args["--hicache-io-backend"] = "direct"
        return server_args, env_vars
'''


@unittest.skipIf(is_in_ci(), "To reduce the CI execution time.")
class TestMooncakeBackendPageFirstLayout(
    HiCacheStorageMooncakeBackendBaseMixin, CustomTestCase
):
    """Page first layout tests for HiCache-Mooncake backend"""

    @classmethod
    def _get_additional_server_args_and_env(cls):
        """Get additional server arguments specific to configuration - override in subclasses"""
        server_args, env_vars = super()._get_additional_server_args_and_env()
        server_args["--hicache-mem-layout"] = "page_first"
        return server_args, env_vars


class TestMooncakeBackendMLAModel(
    HiCacheStorageMooncakeBackendBaseMixin, CustomTestCase
):
    """MLA Model tests for HiCache-Mooncake backend"""

    @classmethod
    def _get_model_name(cls):
        """Use MLA model for testing"""
        return DEFAULT_MLA_MODEL_NAME_FOR_TEST

    @classmethod
    def _get_additional_server_args_and_env(cls):
        """Get additional server arguments specific to configuration - override in subclasses"""
        server_args, env_vars = super()._get_additional_server_args_and_env()
        server_args["--hicache-mem-layout"] = "page_first"
        server_args["--tp-size"] = 2
        # Keep arena coverage explicit in the self-hosted integration suite.
        env_vars.pop("MC_DISABLE_MMAP_ARENA", None)
        env_vars["MC_MMAP_ARENA_POOL_SIZE"] = "8gb"
        return server_args, env_vars


class TestMooncakeBackendAccuracy(
    HiCacheStorageMooncakeBackendBaseMixin, CustomTestCase
):
    """Accuracy tests for HiCache-Mooncake backend"""

    @classmethod
    def _get_additional_server_args_and_env(cls):
        """Get additional server arguments specific to configuration - override in subclasses"""
        server_args, env_vars = super()._get_additional_server_args_and_env()
        server_args["--hicache-ratio"] = 1.5
        server_args["--tp-size"] = 2
        server_args["--hicache-mem-layout"] = "page_first_direct"
        server_args["--hicache-io-backend"] = "direct"
        # Explicitly cover the allocator-disabled fallback path as part of the
        # self-hosted HiCache integration suite.
        env_vars.pop("MC_MMAP_ARENA_POOL_SIZE", None)
        env_vars["MC_DISABLE_MMAP_ARENA"] = "1"
        return server_args, env_vars

    def test_eval_accuracy(self):
        """Test eval accuracy with cache persistence across cache flushes"""
        if os.getenv("CI_ACCELERATOR") != "rocm":
            from test_hicache_storage_file_backend import run_eval_accuracy_test

            run_eval_accuracy_test(self)
            return

        # Qwen3 can spend the upstream 512-token budget entirely in its
        # thinking trace, leaving no final GSM8K answer. Give ROCm CI enough
        # room to finish the answer so this remains a cache-accuracy test rather
        # than a reasoning-length lottery.
        from types import SimpleNamespace

        from sglang.test.run_eval import run_eval

        args = SimpleNamespace(
            base_url=f"http://{self.base_host}:{self.base_port}",
            eval_name="gsm8k",
            api="completion",
            max_tokens=2048,
            num_examples=200,
            num_threads=64,
        )
        metrics_initial = run_eval(args)
        self.flush_cache()
        metrics_cached = run_eval(args)

        accuracy_diff = abs(metrics_initial["score"] - metrics_cached["score"])
        print(f"Accuracy difference: {accuracy_diff:.4f}")
        self.assertGreater(
            metrics_initial["score"], 0.6, "Initial accuracy should be reasonable"
        )
        self.assertGreater(
            metrics_cached["score"], 0.6, "Cached accuracy should be reasonable"
        )
        self.assertLess(
            accuracy_diff,
            0.03,
            "Accuracy should be consistent between cache states",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
