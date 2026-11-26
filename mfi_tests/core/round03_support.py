"""Explicit synthetic HTTP responses; every storage/execution adapter is production."""

import json
import os
from dataclasses import replace
from pathlib import Path

import httpx

from app.bootstrap import compose
from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.config import Settings

TEXT = "Market supplies were interrupted in South Sudan during January. Prices increased."


def dependencies(root):
    root = Path(root)
    deps = compose(Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)}))

    def response(request):
        provider = "reliefweb" if request.url.host == "api.reliefweb.int" else "seerist"
        mode = json.loads((root / "scenario.json").read_text()).get(provider, "ok")
        with (root / "http-calls.jsonl").open("a", encoding="utf-8") as log:
            log.write(
                json.dumps(
                    {
                        "provider": provider,
                        "url": str(request.url),
                        "body": request.content.decode(),
                    }
                )
                + "\n"
            )
            log.flush()
            os.fsync(log.fileno())
        if mode == "failed":
            return httpx.Response(503, text="SANITIZED synthetic failure")
        if mode == "timeout":
            raise httpx.ReadTimeout("synthetic", request=request)
        if mode == "empty":
            return httpx.Response(
                200,
                json={"data": [], "totalCount": 0}
                if provider == "reliefweb"
                else {
                    "data": [],
                    "meta": {"total": 0, "page": 1, "perPage": 8, "hasMore": False},
                },
            )
        body = "" if mode == "metadata" else TEXT
        if provider == "reliefweb":
            data = {
                "data": [
                    {
                        "id": "rw-1",
                        "fields": {
                            "title": "Market update",
                            "url": "https://synthetic.test/shared",
                            "body": body,
                            "date": {"original": "2026-01-12"},
                        },
                    }
                ],
                "totalCount": 1,
            }
        else:
            data = {
                "data": [
                    {
                        "id": "sr-1",
                        "type": "Analysis",
                        "title": "Market update",
                        "body": body,
                        "sources": [],
                        "publishedAt": "2026-01-12T00:00:00Z",
                    }
                ],
                "meta": {"total": 1, "page": 1, "perPage": 8, "hasMore": False},
            }
        return httpx.Response(200, json=data)

    transport = httpx.MockTransport(response)
    configured = replace(
        deps,
        sources={
            "reliefweb": ReliefWebRetriever(
                "synthetic-approved-app", transport=transport, policy=SOURCE_POLICY
            ),
            "seerist": SeeristRetriever("synthetic-key", transport=transport, policy=SOURCE_POLICY),
        },
    )
    model_modes = json.loads((root / "scenario.json").read_text()).get("model")
    if model_modes:
        from draft_model import DraftModel

        configured = replace(configured, model=DraftModel(model_modes, root=root))
    return configured


def scenario(root, **values):
    (Path(root) / "scenario.json").write_text(json.dumps(values))


def calls(root, provider=None):
    path = Path(root) / "http-calls.jsonl"
    values = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    return [v for v in values if provider is None or v["provider"] == provider]
