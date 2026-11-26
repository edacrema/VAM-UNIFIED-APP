"""Subprocess fault driver for the actual production preparation graph."""

import argparse
import time
from pathlib import Path

from round03_support import dependencies
from subprocess_support import publish_boundary

from app.services.mfi_drafter.operation_runtime import OperationContext
from app.services.mfi_drafter.worker import register


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("root")
    parser.add_argument("--boundary", default="")
    args = parser.parse_args()
    root = Path(args.root)
    deps = dependencies(root)
    original = OperationContext.publish

    def pause(name):
        if name == args.boundary:
            publish_boundary(root, name)
            while True:
                time.sleep(0.05)

    def publish(self, callback):
        before = deps.repository.read("source_state", self.session_id)
        result = original(self, callback)
        with deps.repository.transaction() as tx:
            session = tx.get("sessions", self.session_id)
        if session.get("evidence_version_id"):
            pause("manifest_saved")
        after = deps.repository.read("source_state", self.session_id)
        if after and len(after["outcomes"]) == 1 and (not before or not before["outcomes"]):
            pause("provider_saved")
        return result

    OperationContext.publish = publish
    original_put = deps.artifacts.put_immutable

    def put(content, mime_type):
        ref = original_put(content, mime_type)
        if mime_type == "text/plain":
            pause("article_written")
        return ref

    deps.artifacts.put_immutable = put
    register(deps)
    deps.executor.run_once()
    pause("source_interrupt")


if __name__ == "__main__":
    main()
