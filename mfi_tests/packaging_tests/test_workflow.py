"""Reuse exact historical HTTP journey assertions through the packaged VAM host."""

import execution_support
import httpx
from support import load_workflow_helpers, server_process, user_token


def test_packaged_vam_workflow(executed, tmp_path, monkeypatch):
    load_workflow_helpers()
    import test_workflow_http as historical

    monkeypatch.setattr(execution_support, "server_process", server_process)
    original = httpx.Client

    class ProductClient(original):
        def __init__(self, *args, **kwargs):
            if kwargs.get("base_url"):
                kwargs["headers"] = {
                    **kwargs.get("headers", {}),
                    "Authorization": user_token(tmp_path),
                }
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", ProductClient)
    historical.test_http_dispatch_full_workflow_all_producers_and_duplicate_delivery(
        executed, tmp_path
    )
