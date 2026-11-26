"""Export/check the exact API and stored-record schema without starting adapters."""

import argparse
import json
import sys
from pathlib import Path
from unittest.mock import create_autospec

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Standalone root command resolves the independently runnable backend first.
from app.services.mfi_drafter.storage_policy import SessionRepository
from app.services.mfi_drafter.http import (
    MfiHttpConfig,
    canonical_openapi,
    create_mfi_app,
)
from app.shared.infrastructure.execution import OperationExecutor
from app.services.mfi_drafter.runtime import MfiRuntime
from app.shared.persistence.ports import (
    ArtifactStore,
    CheckpointFactory,
)


def schema_only(port):
    """Explicit test double: schema construction must not access infrastructure."""
    value = create_autospec(port, instance=True, spec_set=True)
    for name in dir(port):
        if not name.startswith("_") and callable(getattr(port, name)):
            getattr(value, name).side_effect = AssertionError(
                "OpenAPI export accessed " + name
            )
    return value


parser = argparse.ArgumentParser()
parser.add_argument("--check", action="store_true")
args = parser.parse_args()
schema = canonical_openapi(
    create_mfi_app(
        MfiRuntime(
            sources={},
            **{
                name: schema_only(port)
                for name, port in {
                    "repository": SessionRepository,
                    "artifacts": ArtifactStore,
                    "checkpoints": CheckpointFactory,
                    "executor": OperationExecutor,
                }.items()
            },
        ),
        MfiHttpConfig(runtime_mode="local", frontend_origin=None),
    )
)
payload = json.dumps(schema, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
path = ROOT / "contracts/openapi-v1.json"
if args.check:
    if not path.exists() or path.read_text(encoding="utf-8") != payload:
        raise SystemExit("OpenAPI drift: run scripts/export_contracts.py")
    print("OpenAPI matches the application and domain catalog")
else:
    path.write_text(payload, encoding="utf-8", newline="\n")
    print(path)
