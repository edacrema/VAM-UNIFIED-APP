"""Actual native worker fault injection, never imported by production startup."""

import argparse
import json
import time
from pathlib import Path

from round03_support import dependencies
from subprocess_support import publish_boundary

from app.services.mfi_drafter.operation_runtime import OperationContext
from app.services.mfi_drafter.worker import register

parser = argparse.ArgumentParser()
parser.add_argument("root")
parser.add_argument("--boundary", default="")
args = parser.parse_args()
root = Path(args.root)
deps = dependencies(root)


def pause(name):
    if name == args.boundary:
        publish_boundary(root, name)
        while True:
            time.sleep(0.05)


original_put = deps.artifacts.put_immutable


def put(content, mime_type):
    ref = original_put(content, mime_type)
    if mime_type == "application/json" and json.loads(content).get("block_version"):
        pause("blocks_written")
    if "wordprocessingml" in mime_type:
        pause("docx_written")
    return ref


original_publish = OperationContext.publish


def publish(self, callback):
    result = original_publish(self, callback)
    op = deps.repository.read("operations", self.operation_id)
    if op["kind"] == "assemble" and deps.repository.read(
        "report_snapshots", op["report_snapshot_id"]
    ):
        pause("snapshot_published")
    if deps.repository.read("report_export_bytes", op["report_job_id"]):
        pause("export_staged")
    if deps.repository.read("report_exports", op["report_job_id"]):
        pause("export_published")
    return result


deps.artifacts.put_immutable = put
OperationContext.publish = publish
register(deps)
deps.executor.run_once()
