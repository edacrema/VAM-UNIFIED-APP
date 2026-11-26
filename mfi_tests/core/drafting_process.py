"""Actual production worker in a fresh process with explicit controlled externals."""

import argparse
import os
import time
from dataclasses import replace
from pathlib import Path

from draft_model import DraftModel
from round03_support import dependencies
from subprocess_support import publish_boundary

from app.services.mfi_drafter.operation_runtime import OperationContext
from app.services.mfi_drafter.worker import register

parser = argparse.ArgumentParser()
parser.add_argument("root")
parser.add_argument("--boundary", default="")
args = parser.parse_args()
root = Path(args.root)
deps = replace(dependencies(root), model=DraftModel(root=root))


def pause(name):
    if name == args.boundary:
        publish_boundary(root, name)
        release = Path(os.environ["MFI_QA_BOUNDARY_FILE"]).with_suffix(".release")
        while not release.exists():
            time.sleep(0.05)


original = OperationContext.publish


def publish(self, callback):
    result = original(self, callback)
    with deps.repository.transaction() as tx:
        calls = tx.scan("draft_calls", session_id=self.session_id)
        results = tx.get("operation_results", self.operation_id)
    if any(c["status"] == "received" for c in calls):
        pause("response_saved")
    if results:
        pause("revision_published")
    return result


OperationContext.publish = publish

original_put = deps.artifacts.put_immutable


def put(content, mime_type):
    ref = original_put(content, mime_type)
    if mime_type == "application/json":
        try:
            import json

            value = json.loads(content)
            if "finish_reason" in value and "text" in value:
                pause("response_bytes")
        except (ValueError, TypeError):
            pass
    return ref


deps.artifacts.put_immutable = put
deps.model.before_return = lambda: pause("unreturned_call")
register(deps)
deps.executor.run_once()
pause("review_interrupt")
