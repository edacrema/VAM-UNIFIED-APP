"""Execute the adapter-selected runner as __main__ with offline SDK transports."""

import runpy
import socket
import sys

import httpx
from google import genai
from google.auth.credentials import AnonymousCredentials


def forbidden(*args, **kwargs):
    raise AssertionError("Runner probe attempted network access")


socket.getaddrinfo = forbidden
original = genai.Client


def transport(request):
    if "countTokens" in str(request.url):
        return httpx.Response(200, json={"totalTokens": 42})
    return httpx.Response(
        200,
        json={
            "candidates": [
                {"content": {"parts": [{"text": '{"ok":true}'}]}, "finishReason": "STOP"}
            ],
            "usageMetadata": {"promptTokenCount": 11, "candidatesTokenCount": 7},
        },
    )


def client(**kwargs):
    options = kwargs["http_options"]
    assert options.retry_options.attempts == 1
    kwargs["http_options"] = options.model_copy(
        update={
            "httpx_client": httpx.Client(transport=httpx.MockTransport(transport), trust_env=False),
            "httpx_async_client": httpx.AsyncClient(
                transport=httpx.MockTransport(transport), trust_env=False
            ),
        }
    )
    if kwargs.get("vertexai"):
        kwargs["credentials"] = AnonymousCredentials()
        kwargs["credentials"].token = "synthetic-token"
    result = original(**kwargs)
    api = result._api_client
    close, aclose = api.close, api.aclose

    def close_transports():
        close()
        api._httpx_client.close()

    async def aclose_transports():
        await aclose()
        await api._async_httpx_client.aclose()

    api.close, api.aclose = close_transports, aclose_transports
    return result


genai.Client = client
runpy.run_path(sys.argv[1], run_name="__main__")
