import json
import logging
from unittest.mock import Mock

import pytest
from execution_support import identity, keys, token
from fastapi.testclient import TestClient

from app.execution_http import create_private_app


@pytest.fixture
def scheduler(tmp_path):
    keys(tmp_path)
    auth = identity(tmp_path, "reconciler")
    reconciler = Mock(spec=["run_batch"])
    reconciler.run_batch.return_value = {"sent": 1}
    with TestClient(
        create_private_app(identity=auth, reconciler=reconciler, close=auth.close)
    ) as client:
        yield client, token(tmp_path, "reconciler"), reconciler


@pytest.mark.parametrize(
    ("payload", "content_type"),
    [
        (b'{"version":1}', "application/json"),
        (b'{\n  "version": 1\n}\n', "application/json; charset=utf-8"),
        (b'{ "version" : 1 }', "Application/JSON ; charset=utf-8"),
    ],
)
def test_scheduler_json_dispatches_one_batch(scheduler, payload, content_type):
    client, signed, reconciler = scheduler
    response = client.post(
        "/reconcile",
        content=payload,
        headers={"Authorization": signed, "Content-Type": content_type},
    )
    assert response.status_code == 200
    assert response.json() == {"sent": 1}
    reconciler.run_batch.assert_called_once_with()


@pytest.mark.parametrize(
    ("payload", "content_type", "status", "reason"),
    [
        (b'{"version":1}', None, 400, "invalid_content_type"),
        (b'{"version":1}', "text/plain", 400, "invalid_content_type"),
        (b"not-json", "application/json", 400, "invalid_message"),
        (b"{}", "application/json", 400, "invalid_message"),
        (b'{"version":2}', "application/json", 400, "invalid_message"),
        (b'{"version":"1"}', "application/json", 400, "invalid_message"),
        (b'{"version":true}', "application/json", 400, "invalid_message"),
        (b'{"version":1.0}', "application/json", 400, "invalid_message"),
        (b'{"version":1,"version":1}', "application/json", 400, "invalid_message"),
        (b'[["version",1]]', "application/json", 400, "invalid_message"),
        (b'{"version":1,"extra":"PRIVATE_SENTINEL"}', "application/json", 400, "invalid_message"),
        (b" " * 1025, "application/json", 413, "message_too_large"),
    ],
)
def test_scheduler_rejection_is_visible_without_logging_input(
    scheduler, caplog, payload, content_type, status, reason
):
    client, signed, reconciler = scheduler
    headers = {"Authorization": signed}
    if content_type:
        headers["Content-Type"] = content_type
    with caplog.at_level(logging.WARNING, logger="mfi.execution"):
        response = client.post("/reconcile", content=payload, headers=headers)
    assert response.status_code == status
    assert response.json() == {"code": reason}
    reconciler.run_batch.assert_not_called()
    events = [json.loads(r.getMessage()) for r in caplog.records if r.name == "mfi.execution"]
    assert len(events) == 1
    assert events[0]["event"] == "delivery_response"
    assert (events[0]["status"], events[0]["reason"]) == (status, reason)
    assert "PRIVATE_SENTINEL" not in caplog.text
    assert signed not in caplog.text
