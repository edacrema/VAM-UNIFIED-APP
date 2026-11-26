"""Explicit QA application. Synthetic providers, real API/storage, separate worker."""

import argparse
import json
import os
import time
from dataclasses import replace
from pathlib import Path

from draft_model import DraftModel
from round03_support import dependencies, scenario

from app.api import create_app
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.config import Settings


class LiveScenarioModel(DraftModel):
    def generate(self, request):
        config = json.loads((self.root / "scenario.json").read_text())
        path = self.root / "draft-model-calls.jsonl"
        index = len(path.read_text().splitlines()) if path.exists() else 0
        modes = tuple(config.get("draft", ["valid"]))
        self.modes = (modes[min(index, len(modes) - 1)],)
        delay = config.get("draft_delay", 0)
        if delay:
            time.sleep(min(delay, 5))
        return super().generate(request)


def configure(root):
    return replace(dependencies(root), model=LiveScenarioModel(root=root))


def application():
    root = Path(os.environ["MFI_QA_DATA"])
    root.mkdir(parents=True, exist_ok=True)
    if not (root / "scenario.json").exists():
        scenario(root, model=["valid"], draft=["valid"])
    deps = configure(root)
    app = create_app(
        Settings.from_environment(
            {
                "LOCAL_MODE": "true",
                "LOCAL_DATA_DIR": str(root),
                "FRONTEND_ORIGIN": os.environ.get("MFI_QA_ORIGIN", "http://127.0.0.1:5173"),
            }
        ),
        deps,
    )

    @app.put("/qa/scenario")
    def control(body: dict):
        scenario(root, **body)
        return {"explicit_test_only": True}

    @app.get("/qa/records/{session_id}")
    def records(session_id: str):
        with deps.repository.transaction() as tx:
            return {
                "confirmations": tx.scan("confirmations", session_id=session_id),
                "operations": tx.scan("operations", session_id=session_id),
                "calls": tx.scan("draft_calls", session_id=session_id),
                "actions": tx.scan("review_actions", session_id=session_id),
                "packages": tx.scan("draft_packages", session_id=session_id),
                "snapshots": tx.scan("report_snapshots", session_id=session_id),
                "exports": tx.scan("report_exports", session_id=session_id),
            }

    @app.get("/qa/runtime")
    def runtime():
        return {"pid": os.getpid()}

    @app.post("/qa/restart")
    def restart():
        # Only the task-owned browser runner watches this file.
        (root.parent / "restart").write_text("restart owned API and worker")
        return {"accepted": True}

    return app


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=["api", "worker"])
    parser.add_argument("root")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--ready-file", type=Path)
    args = parser.parse_args()
    os.environ["MFI_QA_DATA"] = str(Path(args.root).resolve())
    if args.kind == "api":
        import uvicorn

        uvicorn.run(application(), host="127.0.0.1", port=args.port)
    else:
        deps = configure(Path(args.root))
        register(deps)
        export_handler = deps.executor.handlers["export"]

        def export(context):
            config = json.loads((Path(args.root) / "scenario.json").read_text())
            if config.get("export_failure"):
                raise ValueError("Controlled DOCX rendering failure")
            return export_handler(context)

        deps.executor.handlers["export"] = export
        if args.ready_file:
            with args.ready_file.open("x", encoding="utf-8") as receipt:
                json.dump({"pid": os.getpid(), "status": "ready"}, receipt)
                receipt.flush()
                os.fsync(receipt.fileno())
        deps.executor.run()


if __name__ == "__main__":
    main()
