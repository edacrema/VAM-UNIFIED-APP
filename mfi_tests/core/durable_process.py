"""Subprocess fault boundary: parent terminates this process after the marker is fsynced."""

import json
import sys
import time
from pathlib import Path

from durable_graph import run
from durable_support import SESSION, UNIT, command, dependencies
from subprocess_support import publish_boundary

from app.services.mfi_drafter.revisions import commit_editor

root, action, fault = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
deps = dependencies(root)


def boundary(name):
    if fault == name:
        publish_boundary(root, name)
        while True:
            time.sleep(0.05)


if action == "confirm":
    result = commit_editor(
        deps.repository, SESSION, UNIT, command(deps, confirm=True), confirm=True
    )
    (root / "confirmed.json").write_text(json.dumps(result), encoding="utf-8")
    boundary("confirmation_committed")
else:
    deps.executor.handlers.update(
        draft=lambda ctx: run(deps, ctx, root, boundary),
        confirm=lambda ctx: run(deps, ctx, root, boundary),
    )
    boundary("intent_committed")
    # Allow real SQLite/artifact/checkpoint I/O to reach the intended fault
    # boundary even when browser/render verification is running concurrently.
    # Dedicated expired-owner tests still use their explicit short leases.
    deps.executor.run_once(lease_seconds=5)
    boundary("human_review")
