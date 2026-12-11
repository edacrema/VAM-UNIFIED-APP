"""Run separately: LOCAL_MODE=true python -m app.worker [--once] [--service mfi]."""

import argparse
import json
import logging
import os
import signal
from pathlib import Path

from app.bootstrap import bootstrap
from app.hitl_runtime import (
    compose_local_service,
    get_hitl_spec,
    registered_hitl_specs,
)
from app.shared.infrastructure.execution import LocalWorkerControl
from app.shared.infrastructure.local.executor import MultiServiceLocalWorker


def _prepare_executor(spec, settings):
    deps = compose_local_service(spec, settings)
    if not isinstance(deps.executor, LocalWorkerControl):
        raise TypeError("Local worker requires a local polling executor")
    deps.executor.handlers.update(spec.build_handlers(deps))
    return deps.executor


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument("--ready-file", type=Path, help="Optional fresh process readiness receipt")
    parser.add_argument(
        "--service",
        action="append",
        dest="services",
        help="Registered HITL service id to poll (repeatable; defaults to all registered services)",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    specs = (
        list(registered_hitl_specs().values())
        if not args.services or "all" in args.services
        else [get_hitl_spec(name) for name in args.services]
    )
    base_app = bootstrap() if specs[0].service_id == "mfi" else bootstrap(spec=specs[0])
    first_executor = base_app.dependencies.executor
    if not isinstance(first_executor, LocalWorkerControl):
        raise TypeError("Local worker requires a local polling executor")
    first_executor.handlers.update(specs[0].build_handlers(base_app.dependencies))
    executors = [first_executor, *(_prepare_executor(s, base_app.settings) for s in specs[1:])]
    worker = executors[0] if len(executors) == 1 else MultiServiceLocalWorker(executors)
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
