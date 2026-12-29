# The proxy-loading helpers follow mooncake-wheel/tests/test_vllm_v1_proxy_server.py
# from #6307.
import asyncio
import importlib.util
import unittest
from pathlib import Path

try:
    import fastapi  # noqa: F401
    import httpx  # noqa: F401

    HAVE_PROXY_DEPS = True
except ImportError:
    HAVE_PROXY_DEPS = False

PROXY = Path(__file__).resolve().parents[1] / "mooncake" / "vllm_v1_proxy_server.py"


def _load_proxy():
    spec = importlib.util.spec_from_file_location("vllm_v1_proxy_server", PROXY)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _Request:
    app = None

    def __init__(self, body):
        self._body = body

    async def json(self):
        return dict(self._body)


class _PrefillResponse:
    def __init__(self, body):
        self._body = body

    def json(self):
        return self._body

    async def aclose(self):
        pass


PREFILL_PARAMS = {
    "do_remote_prefill": True,
    "remote_host": "10.0.0.2",
    "remote_port": 6557,
    "remote_request_id": "cmpl-x-0",
}


@unittest.skipUnless(HAVE_PROXY_DEPS, "fastapi and httpx are not installed")
class TestMultiSequenceRequests(unittest.TestCase):
    """A prefill response carries one kv_transfer_params (the first
    sequence's), so a request that vLLM serves as several sequences must not
    be handed to the decoder with it."""

    def _route(self, api, body):
        proxy = _load_proxy()
        prefilled, decoded = [], []

        async def send_request_to_service(client_info, api, req_data, request_id):
            prefilled.append(req_data)
            return _PrefillResponse({"kv_transfer_params": dict(PREFILL_PARAMS)})

        async def stream_service_response(client_info, api, req_data, request_id):
            decoded.append(req_data)
            yield b"{}"

        proxy.send_request_to_service = send_request_to_service
        proxy.stream_service_response = stream_service_response
        proxy.get_next_client = lambda app, service_type: {"id": 0}

        async def run():
            response = await proxy._handle_completions(api, _Request(body))
            async for _ in response.body_iterator:
                pass

        asyncio.run(run())
        self.assertEqual(len(decoded), 1)
        return prefilled, decoded[0]

    def test_single_sequence_is_disaggregated(self):
        for api, body in (
            ("/completions", {"prompt": "hi"}),
            ("/completions", {"prompt": [1, 2, 3]}),
            ("/completions", {"prompt": ["hi"]}),
            ("/completions", {"prompt": "hi", "n": 1}),
            ("/completions", {"prompt": "", "prompt_embeds": "AAAA"}),
            ("/chat/completions", {"messages": [{"role": "user", "content": "hi"}]}),
        ):
            with self.subTest(api=api, body=body):
                prefilled, decode = self._route(api, body)
                self.assertEqual(len(prefilled), 1)
                self.assertEqual(decode["kv_transfer_params"], PREFILL_PARAMS)

    def test_several_sequences_skip_the_prefiller(self):
        for api, body in (
            ("/completions", {"prompt": ["hi", "hello there"]}),
            ("/completions", {"prompt": [[1, 2, 3], [4, 5]]}),
            ("/completions", {"prompt": "hi", "n": 2}),
            ("/completions", {"prompt": "hi", "n": "2"}),
            ("/completions", {"prompt": "hi", "prompt_embeds": "AAAA"}),
            (
                "/chat/completions",
                {"messages": [{"role": "user", "content": "hi"}], "n": 3},
            ),
        ):
            with self.subTest(api=api, body=body):
                prefilled, decode = self._route(api, body)
                self.assertEqual(prefilled, [])
                self.assertNotIn("kv_transfer_params", decode)
                self.assertEqual(decode.get("prompt"), body.get("prompt"))

    def test_client_kv_transfer_params_dropped_without_prefill(self):
        body = {
            "prompt": ["hi", "hello there"],
            "kv_transfer_params": {"remote_host": "127.0.0.1", "remote_port": 7777},
        }
        prefilled, decode = self._route("/completions", body)
        self.assertEqual(prefilled, [])
        self.assertNotIn("kv_transfer_params", decode)


if __name__ == "__main__":
    unittest.main()
