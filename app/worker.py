"""Run separately: LOCAL_MODE=true python -m app.worker [--once]."""

import argparse
import json
import logging
import os
import signal
from pathlib import Path

from app.bootstrap import bootstrap
from app.services.mfi_drafter.worker import local_worker, register


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--ready-file", type=Path, help="Optional fresh process readiness receipt")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    deps = bootstrap().dependencies
    register(deps)
    worker = local_worker(deps)
    signal.signal(signal.SIGINT, lambda *_: worker.stop())
    signal.signal(signal.SIGTERM, lambda *_: worker.stop())
    if args.ready_file:
        # A supervisor supplies a fresh path. This is process readiness, not operation success.
        with args.ready_file.open("x", encoding="utf-8") as receipt:
            json.dump({"pid": os.getpid(), "status": "ready"}, receipt)
            receipt.flush()
            os.fsync(receipt.fileno())
    if args.once:
        worker.run_once()
    else:
        worker.run()


if __name__ == "__main__":
    main()
