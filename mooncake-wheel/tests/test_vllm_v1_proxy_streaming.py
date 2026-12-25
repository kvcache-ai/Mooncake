#!/usr/bin/env python3
"""Tests for the disaggregated prefill proxy response content types.

When the caller asks for `stream: true`, the decode service answers with
server-sent events, so the proxied response must be labelled
`text/event-stream`; non-streaming responses stay `application/json`.
"""

import sys
import types
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "mooncake"))

import vllm_v1_proxy_server as proxy  # noqa: E402


class _FakePrefillResponse:
    def json(self):
        return {"kv_transfer_params": {"mock": True}}

    async def aclose(self):
        return None


async def _fake_send_request_to_service(client_info, endpoint, req_data, request_id):
    return _FakePrefillResponse()


_SSE_CHUNKS = [b'data: {"choices": []}\n\n', b"data: [DONE]\n\n"]


async def _fake_stream_service_response(client_info, endpoint, req_data, request_id):
    for chunk in _SSE_CHUNKS:
        yield chunk


def _post(body: dict) -> dict:
    from fastapi.testclient import TestClient

    proxy.global_args = types.SimpleNamespace(
        prefiller_instances=[("localhost", 8100)],
        decoder_instances=[("localhost", 8200)],
    )
    with mock.patch.object(
        proxy, "send_request_to_service", _fake_send_request_to_service
    ), mock.patch.object(
        proxy, "stream_service_response", _fake_stream_service_response
    ):
        with TestClient(proxy.app) as client:
            resp = client.post("/v1/completions", json=body)
    return resp


class TestProxyContentType(unittest.TestCase):
    def test_streaming_request_yields_event_stream_content_type(self):
        resp = _post({"model": "mock", "prompt": "hi", "stream": True})
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(
            resp.headers["content-type"].startswith("text/event-stream"),
            f"unexpected content-type: {resp.headers['content-type']}",
        )

    def test_non_streaming_request_yields_json_content_type(self):
        resp = _post({"model": "mock", "prompt": "hi"})
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(
            resp.headers["content-type"].startswith("application/json"),
            f"unexpected content-type: {resp.headers['content-type']}",
        )


if __name__ == "__main__":
    unittest.main()
