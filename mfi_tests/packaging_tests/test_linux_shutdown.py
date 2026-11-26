"""Platform-window fault injection; production PID1 is verified separately."""

import json
import multiprocessing.process
import os
import signal
import time

import execution_support
import httpx
import pytest
from support import load_workflow_helpers, server_process, user_token


@pytest.mark.skipif(os.name != "posix", reason="Linux signal contract")
@pytest.mark.parametrize("boundary", ["model_response", "response_saved"])
def test_term_then_platform_kill_preserves_recovery(executed, tmp_path, monkeypatch, boundary):
    load_workflow_helpers()
    from test_http_crash import test_crash_worker_before_ack

    monkeypatch.setattr(execution_support, "server_process", server_process)
    original_client = httpx.Client

    class ProductClient(original_client):
        def __init__(self, *args, **kwargs):
            if kwargs.get("base_url"):
                kwargs["headers"] = {
                    **kwargs.get("headers", {}),
                    "Authorization": user_token(tmp_path),
                }
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(httpx, "Client", ProductClient)
    original_kill = multiprocessing.process.BaseProcess.kill
    events = []

    def platform_window(process):
        started = time.monotonic()
        os.kill(process.pid, signal.SIGTERM)
        process.join(9)
        forced = process.is_alive()
        if forced:
            original_kill(process)
        process.join(0.5)
        elapsed = time.monotonic() - started
        assert not process.is_alive() and elapsed < 10
        events.append(
            {
                "pid": process.pid,
                "term_then_kill": forced,
                "seconds": elapsed,
                "exitcode": process.exitcode,
            }
        )

    monkeypatch.setattr(multiprocessing.process.BaseProcess, "kill", platform_window)
    test_crash_worker_before_ack(executed, tmp_path, boundary)
    assert len(events) == 1 and events[0]["term_then_kill"]
    (tmp_path / "platform-shutdown.json").write_text(json.dumps(events, indent=2) + "\n")
