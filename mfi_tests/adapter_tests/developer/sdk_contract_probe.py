"""Executable offline probe against the installed SDK, with only mock HTTP transports."""

import asyncio
import faulthandler
import json
import os
import socket
import sys
from pathlib import Path

import httpx
from google import genai
from google.auth.credentials import AnonymousCredentials

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from developer import sdk_runner as developer
from gcp import sdk_runner as vertex
from gemini.sdk_common import invoke


def forbid_network(*args, **kwargs):
    raise AssertionError("Offline SDK probe attempted DNS/network access")


socket.getaddrinfo = forbid_network
faulthandler.dump_traceback_later(8)


async def check(case):
    adapter = developer if case["backend"] == "gemini_developer_api" else vertex
    payload = case["payload"]
    requests = []
    clients = []
    original = genai.Client

    def transport(request):
        requests.append(request)
        if case.get("transport_error"):
            error = (
                httpx.ReadTimeout if case["transport_error"] == "timeout" else httpx.ConnectError
            )
            raise error("SECRET SOURCE BODY AND KEY MUST NOT ESCAPE", request=request)
        return httpx.Response(case.get("status", 200), json=case["response"])

    def client(**kwargs):
        options = kwargs["http_options"]
        assert options.retry_options.attempts == 1
        assert options.timeout == payload["request"]["timeout_seconds"] * 1000
        assert options.client_args["trust_env"] is False
        kwargs["http_options"] = options.model_copy(
            update={
                "httpx_client": httpx.Client(
                    transport=httpx.MockTransport(transport), trust_env=False
                ),
                "httpx_async_client": httpx.AsyncClient(
                    transport=httpx.MockTransport(transport), trust_env=False
                ),
            }
        )
        if adapter is developer:
            assert kwargs["vertexai"] is False
            assert kwargs["api_key"] == "synthetic-selected-key"
            assert "project" not in kwargs and "location" not in kwargs
        else:
            assert kwargs["vertexai"] is True and kwargs["project"] == "synthetic-project"
            assert "api_key" not in kwargs
            kwargs["credentials"] = AnonymousCredentials()
            kwargs["credentials"].token = "synthetic-access-token"
        result = original(**kwargs)
        # The SDK leaves injected HTTP clients caller-owned. Track both close
        # calls and close those test-owned transports in the wrappers.
        api = result._api_client
        sync_close, async_close = api.close, api.aclose

        def close():
            sync_close()
            api._httpx_client.close()

        async def aclose():
            await async_close()
            await api._async_httpx_client.aclose()

        api.close, api.aclose = close, aclose
        clients.append(result)
        return result

    genai.Client = client
    result = await invoke(
        payload,
        adapter.create_client,
        adapter.schema_config,
        adapter.count_envelope,
        case["backend"],
    )
    assert len(requests) == (0 if case.get("invalid_schema") else 1), result
    for request in requests:
        url = str(request.url)
        if adapter is developer:
            assert request.url.host == "generativelanguage.googleapis.com"
            assert request.headers["x-goog-api-key"] == "synthetic-selected-key"
            assert "projects/" not in url
        else:
            assert request.url.host.endswith("aiplatform.googleapis.com")
            assert "projects/synthetic-project" in url
        assert "synthetic-selected-key" not in url
        body = json.loads(request.content)
        if payload["mode"] == "generate":
            config = body["generationConfig"]
            assert config["temperature"] == 1
            assert config["maxOutputTokens"] == 256
            assert (
                config["thinkingConfig"].get(
                    "thinkingLevel", config["thinkingConfig"].get("thinking_level")
                )
                == "LOW"
            ), config["thinkingConfig"]
            assert config["responseMimeType"] == "application/json"
            assert ("responseJsonSchema" in config) == (adapter is developer)
            assert ("responseSchema" in config) == (adapter is vertex)
            assert body["contents"][0]["parts"][0]["text"] == payload["request"]["input_text"]
            assert (
                body["systemInstruction"]["parts"][0]["text"] == payload["request"]["instructions"]
            )
        else:
            # SDK count uses contents or generateContentRequest, depending on backend.
            assert "provider_response_schema" in json.dumps(body)
            assert "Synthetic instructions" in json.dumps(body)
    for value in clients:
        assert value._api_client._httpx_client.is_closed
        assert value._api_client._async_httpx_client.is_closed
    faulthandler.cancel_dump_traceback_later()
    print(json.dumps(result))


if __name__ == "__main__":
    # Deliberately polluted selectors/keys must not change the explicit Developer client.
    os.environ.update(
        GEMINI_API_KEY="synthetic-selected-key",
        GOOGLE_API_KEY="wrong-key",
        GOOGLE_CLOUD_PROJECT="ignored-project",
        GOOGLE_CLOUD_LOCATION="ignored-location",
        GOOGLE_GENAI_USE_VERTEXAI="true",
        GOOGLE_GENAI_USE_ENTERPRISE="true",
    )
    asyncio.run(check(json.load(sys.stdin)))
