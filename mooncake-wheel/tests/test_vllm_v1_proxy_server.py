import asyncio
import importlib.util
import unittest
from pathlib import Path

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


class TestKvTransferParamsToDecode(unittest.TestCase):
    """The decode leg gets the prefiller's kv_transfer_params, never the client's."""

    def _decode_request(self, prefill_body):
        proxy = _load_proxy()
        sent = []

        async def send_request_to_service(client_info, api, req_data, request_id):
            return _PrefillResponse(prefill_body)

        async def stream_service_response(client_info, api, req_data, request_id):
            sent.append(req_data)
            yield b"{}"

        proxy.send_request_to_service = send_request_to_service
        proxy.stream_service_response = stream_service_response
        proxy.get_next_client = lambda app, service_type: {"id": 0}
        client_params = {"remote_host": "127.0.0.1", "remote_port": 7777}

        async def run():
            response = await proxy._handle_completions(
                "/completions",
                _Request({"prompt": "hi", "kv_transfer_params": client_params}),
            )
            async for _ in response.body_iterator:
                pass

        asyncio.run(run())
        self.assertEqual(len(sent), 1)
        return sent[0]

    def test_prefiller_params_replace_the_clients(self):
        params = {"remote_host": "10.0.0.2", "remote_port": 5555}
        decode = self._decode_request({"kv_transfer_params": params})
        self.assertEqual(decode["kv_transfer_params"], params)

    def test_empty_prefill_params_drop_the_clients(self):
        for body in ({"kv_transfer_params": {}}, {}):
            with self.subTest(body=body):
                decode = self._decode_request(body)
                self.assertNotIn("kv_transfer_params", decode)


if __name__ == "__main__":
    unittest.main()
