"""Export/check the exact API and stored-record schema without starting adapters."""

import argparse
import json
import sys
from pathlib import Path
from unittest.mock import create_autospec

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

# Standalone root command resolves the independently runnable backend first.
from app.services.market_monitor.hitl.http import (
    MarketBulletinHttpConfig,
    create_market_bulletin_app,
)
from app.services.market_monitor.hitl.http import (
    canonical_openapi as canonical_market_bulletin_openapi,
)
from app.services.market_monitor.hitl.ports import (
    BasketStorePort,
    FxFallbackPort,
    PriceDataPort,
)
from app.services.market_monitor.hitl.runtime import (
    MarketBulletinRuntime,
)
from app.services.market_monitor.hitl.storage_policy import (
    SessionRepository as MarketBulletinSessionRepository,
)
from app.services.mfi_drafter.http import (
    MfiHttpConfig,
    canonical_openapi,
    create_mfi_app,
)
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.storage_policy import SessionRepository
from app.services.seasonal_outlook.http import (
    SeasonalHttpConfig,
    create_seasonal_outlook_app,
)
from app.services.seasonal_outlook.http import (
    canonical_openapi as canonical_seasonal_outlook_openapi,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.services.seasonal_outlook.storage_policy import (
    SessionRepository as SeasonalSessionRepository,
)
from app.shared.infrastructure.execution import OperationExecutor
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

mfi_schema = canonical_openapi(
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
mfi_payload = json.dumps(mfi_schema, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
mfi_path = ROOT / "contracts/openapi-v1.json"

mb_schema = canonical_market_bulletin_openapi(
    create_market_bulletin_app(
        MarketBulletinRuntime(
            sources={},
            **{
                name: schema_only(port)
                for name, port in {
                    "repository": MarketBulletinSessionRepository,
                    "artifacts": ArtifactStore,
                    "checkpoints": CheckpointFactory,
                    "executor": OperationExecutor,
                    "price_data": PriceDataPort,
                    "baskets": BasketStorePort,
                    "fx_fallback": FxFallbackPort,
                }.items()
            },
        ),
        MarketBulletinHttpConfig(runtime_mode="local", frontend_origin=None),
    )
)
mb_payload = json.dumps(mb_schema, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
mb_path = ROOT / "contracts/market-bulletin-openapi-v1.json"

so_schema = canonical_seasonal_outlook_openapi(
    create_seasonal_outlook_app(
        SeasonalRuntime(
            sources={},
            **{
                name: schema_only(port)
                for name, port in {
                    "repository": SeasonalSessionRepository,
                    "artifacts": ArtifactStore,
                    "checkpoints": CheckpointFactory,
                    "executor": OperationExecutor,
                }.items()
            },
        ),
        SeasonalHttpConfig(runtime_mode="local", frontend_origin=None),
    )
)
so_payload = json.dumps(so_schema, indent=2, ensure_ascii=False, sort_keys=True) + "\n"
so_path = ROOT / "contracts/seasonal-outlook-openapi-v1.json"

contracts = (
    (mfi_path, mfi_payload),
    (mb_path, mb_payload),
    (so_path, so_payload),
)

if args.check:
    for path, payload in contracts:
        if not path.exists() or path.read_text(encoding="utf-8") != payload:
            raise SystemExit(f"OpenAPI drift in {path.name}: run scripts/export_contracts.py")
    print("OpenAPI matches the application and domain catalog")
else:
    for path, payload in contracts:
        if not path.exists() or path.read_text(encoding="utf-8") != payload:
            path.write_text(payload, encoding="utf-8", newline="\n")
        print(path)
