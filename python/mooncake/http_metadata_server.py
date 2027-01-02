#!/usr/bin/env python3
"""
HTTP Metadata Server for Mooncake.

This module provides a simple HTTP server for storing and retrieving metadata
used by Mooncake. It can be used as an alternative to etcd for metadata storage.
"""

import argparse
import asyncio
import hmac
import ipaddress
import logging
import os
import signal
import sys
import threading
from enum import Enum
from time import sleep

from aiohttp import web


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{name} must be a positive integer, got {raw!r}")
    return value


def _is_loopback(host: str) -> bool:
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


class KVPoll(Enum):
    """Status of the KV server."""

    Failed = 0
    Bootstrapping = 1
    WaitingForInput = 2
    Transferring = 3
    Success = 4


class KVBootstrapServer:
    """HTTP server for storing and retrieving metadata."""

    def __init__(self, port: int, host: str = "0.0.0.0"):
        """Initialize the server.

        Args:
            port: Port to listen on
            host: Host to bind to (default: 0.0.0.0)
        """
        self.port = port
        self.host = host
        self.max_body_bytes = _int_env("MC_METADATA_MAX_BODY_BYTES", 1 << 20)
        self.max_concurrent_puts = _int_env("MC_METADATA_MAX_CONCURRENT_PUTS", 8)
        self.app = web.Application(client_max_size=self.max_body_bytes)
        self.store = dict()
        self.lock = asyncio.Lock()
        self._put_slots = asyncio.Semaphore(self.max_concurrent_puts)
        # Shared-token authentication (#4444). Both this server and every
        # engine's HTTPStoragePlugin read the same env. Unset is only
        # tolerated on loopback binds or with an explicit insecure opt-in;
        # run() refuses anything else.
        self.auth_token = os.environ.get("MC_METADATA_HTTP_TOKEN") or None
        self._auth_token_bytes = (
            self.auth_token.encode("utf-8") if self.auth_token is not None else None
        )
        # Store quotas account for key and value payload bytes. A separate
        # semaphore bounds concurrent request-body reads so parallel PUTs
        # cannot multiply the per-body memory cap without bound.
        self.max_keys = _int_env("MC_METADATA_MAX_KEYS", 65536)
        self.max_total_bytes = _int_env("MC_METADATA_MAX_TOTAL_BYTES", 1 << 30)
        self._total_bytes = 0
        self._state_lock = threading.Lock()
        self._closed = False
        self._loop = None
        self._stop_event = None
        self._runner = None
        self.thread = None
        self._setup_routes()

    @staticmethod
    def _insecure_opted_in() -> bool:
        return os.environ.get("MC_METADATA_HTTP_ALLOW_INSECURE", "").lower() in (
            "1",
            "true",
            "yes",
        )

    def run(self):
        """Start the server in a background thread.

        Refuses to start when bound to a non-loopback address with no
        authentication token: that combination serves unauthenticated
        GET/PUT/DELETE to the network. Set MC_METADATA_HTTP_TOKEN, bind a
        loopback address, or export MC_METADATA_HTTP_ALLOW_INSECURE=1 to
        keep the legacy open behavior.
        """
        if (
            self.auth_token is None
            and not _is_loopback(self.host)
            and not self._insecure_opted_in()
        ):
            raise RuntimeError(
                f"HTTP Metadata Server refuses to bind {self.host}:{self.port} "
                "without an authentication token: anyone who can reach this "
                "port could read and rewrite cluster metadata. Set "
                "MC_METADATA_HTTP_TOKEN here and on every engine, bind a "
                "loopback address, or export MC_METADATA_HTTP_ALLOW_INSECURE=1 "
                "to keep the legacy open behavior."
            )
        with self._state_lock:
            if self._closed:
                raise RuntimeError("HTTP Metadata Server is already closed")
            if self.thread is not None and self.thread.is_alive():
                return self.thread
            self.thread = threading.Thread(target=self._run_server, daemon=True)
            self.thread.start()
        logging.info(f"HTTP Metadata Server started on {self.host}:{self.port}")
        if self.auth_token is None and not _is_loopback(self.host):
            logging.warning(
                f"HTTP Metadata Server is bound to {self.host} with no "
                "authentication token (MC_METADATA_HTTP_ALLOW_INSECURE "
                "opt-in): anyone who can reach this port can read and "
                "rewrite cluster metadata. Set MC_METADATA_HTTP_TOKEN here "
                "and on every engine."
            )
        return self.thread

    def _token_ok(self, request: web.Request) -> bool:
        header = request.headers.get("Authorization", "")
        scheme, _, presented = header.partition(" ")
        if scheme.lower() != "bearer" or not presented:
            return False
        return hmac.compare_digest(presented.encode(), self._auth_token_bytes)

    def _setup_routes(self):
        """Set up the HTTP routes."""
        self.app.router.add_route("*", "/metadata", self._handle_metadata)

    async def _handle_metadata(self, request: web.Request):
        """Handle metadata requests."""
        if self._auth_token_bytes is not None and not self._token_ok(request):
            return web.Response(
                text="unauthorized", status=401, content_type="application/json"
            )

        key = request.query.get("key", "").strip()
        if not key:
            return web.Response(
                text="metadata key is required",
                status=400,
                content_type="application/json",
            )

        if request.method == "GET":
            return await self._handle_get(key)
        elif request.method == "PUT":
            if (
                request.content_length is not None
                and request.content_length > self.max_body_bytes
            ):
                return web.Response(
                    text="request body too large",
                    status=413,
                    content_type="application/json",
                )
            return await self._handle_put(key, request)
        elif request.method == "DELETE":
            return await self._handle_delete(key)
        return web.Response(
            text="Method not allowed", status=405, content_type="application/json"
        )

    async def _handle_get(self, key):
        """Handle GET requests."""
        # Single-threaded asyncio event loop: synchronous dict lookup has no
        # suspension points and is atomic with respect to PUT/DELETE commits.
        value = self.store.get(key)
        if value is None:
            return web.Response(
                text="metadata not found", status=404, content_type="application/json"
            )
        return web.Response(body=value, status=200, content_type="application/json")

    @staticmethod
    def _entry_bytes(key: str, value: bytes) -> int:
        return len(key.encode("utf-8")) + len(value)

    async def _handle_put(self, key, request):
        """Handle PUT requests."""
        async with self._put_slots:
            data = await request.read()
        if len(data) > self.max_body_bytes:
            return web.Response(
                text="request body too large",
                status=413,
                content_type="application/json",
            )
        # No await points below: check-and-commit executes atomically on the
        # single asyncio event-loop thread without extra lock overhead.
        if "rpc_meta" in key and key in self.store:
            # Re-publishing the same rpc_meta value is idempotent; only a
            # conflicting value is rejected. Mirrors the C++ metadata server
            # fix in #2311.
            if self.store[key] == data:
                return web.Response(
                    text="metadata unchanged",
                    status=200,
                    content_type="application/json",
                )
            return web.Response(
                text="Duplicate rpc_meta key not allowed",
                status=400,
                content_type="application/json",
            )
        old = self.store.get(key)
        if old is None and len(self.store) >= self.max_keys:
            return web.Response(
                text="metadata key budget exhausted",
                status=507,
                content_type="application/json",
            )
        if old == data:
            return web.Response(
                text="metadata updated", status=200, content_type="application/json"
            )
        key_bytes = len(key.encode("utf-8"))
        new_total = (
            self._total_bytes
            - (key_bytes + len(old) if old is not None else 0)
            + key_bytes
            + len(data)
        )
        if new_total > self.max_total_bytes:
            return web.Response(
                text="metadata size budget exhausted",
                status=507,
                content_type="application/json",
            )
        self.store[key] = data
        self._total_bytes = new_total
        return web.Response(
            text="metadata updated", status=200, content_type="application/json"
        )

    async def _handle_delete(self, key):
        """Handle DELETE requests."""
        # No await points: lookup, accounting, and deletion execute atomically
        # on the single asyncio event-loop thread.
        value = self.store.get(key)
        if value is None:
            return web.Response(
                text="metadata not found",
                status=404,
                content_type="application/json",
            )
        self._total_bytes -= len(key.encode("utf-8")) + len(value)
        del self.store[key]
        return web.Response(
            text="metadata deleted", status=200, content_type="application/json"
        )

    async def _serve(self):
        """Run aiohttp setup, serve until stop_event is set, and clean up."""
        with self._state_lock:
            if self._closed:
                return
        runner = web.AppRunner(self.app)
        with self._state_lock:
            if self._closed:
                return
            self._runner = runner
        try:
            await runner.setup()
            if self._closed:
                return
            site = web.TCPSite(runner, host=self.host, port=self.port)
            await site.start()
            if self._closed:
                return
            stop_event = self._stop_event
            if stop_event is not None:
                await stop_event.wait()
        finally:
            await runner.cleanup()
            with self._state_lock:
                if self._runner is runner:
                    self._runner = None

    def _run_server(self):
        """Run the server in the current thread."""
        loop = asyncio.new_event_loop()
        stop_event = asyncio.Event()
        with self._state_lock:
            if self._closed:
                loop.close()
                return
            self._loop = loop
            self._stop_event = stop_event
        try:
            asyncio.set_event_loop(loop)
            loop.run_until_complete(self._serve())
        except Exception as e:
            logging.error(f"Server error: {str(e)}")
        finally:
            with self._state_lock:
                if self._loop is loop:
                    self._loop = None
                if self._stop_event is stop_event:
                    self._stop_event = None
            loop.close()

    def close(self):
        """Shutdown the server."""
        with self._state_lock:
            self._closed = True
            loop = self._loop
            stop_event = self._stop_event
            thread = self.thread

        if loop is not None and stop_event is not None:
            logging.info("Stopping server loop...")
            try:
                loop.call_soon_threadsafe(stop_event.set)
            except RuntimeError:
                pass

        if (
            thread is not None
            and thread.is_alive()
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=5)
            if thread.is_alive():
                logging.warning("Server thread did not stop within timeout")
            else:
                logging.info("Server thread stopped")

    def poll(self) -> KVPoll:
        """Poll the server status."""
        if self.thread is None:
            return KVPoll.Failed
        if not self.thread.is_alive():
            return KVPoll.Failed
        return KVPoll.Success


def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="HTTP Metadata Server for Mooncake",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--port", type=int, default=8080, help="Port to listen on")
    parser.add_argument("--host", type=str, default="0.0.0.0", help="Host to bind to")
    parser.add_argument(
        "--log-level",
        type=str,
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        default="INFO",
        help="Logging level",
    )
    return parser.parse_args()


def main():
    """Main entry point for the mooncake_http_metadata_server command."""
    args = parse_args()

    # Configure logging
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Create and start the server
    server = KVBootstrapServer(port=args.port, host=args.host)
    server.run()

    # Handle graceful shutdown
    def signal_handler(sig, frame):
        logging.info("Shutting down...")
        server.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    # Keep the main thread alive
    try:
        while True:
            sleep(1)
    except KeyboardInterrupt:
        server.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
