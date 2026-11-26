"""Explicit synthetic phase-5 API/worker harness; PostgreSQL is mandatory."""

import argparse
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "mfi_tests/core")]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=["migrate", "api", "worker"])
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--port", type=int, default=8055)
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    os.environ["PYTHON_DOTENV_DISABLED"] = "1"
    from cloud_support import persistence, runtime
    if args.kind == "migrate":
        stores = persistence(args.root, args.schema, migrate=True)
        stores.close()
        return
    from app.services.mfi_drafter.worker import register
    deps, stores = runtime(args.root, args.schema)
    if args.kind == "worker":
        try:
            register(deps)
            deps.executor.run_once() if args.once else deps.executor.run()
        finally:
            stores.close()
    else:
        import uvicorn
        from fastapi import FastAPI
        from app.services.mfi_drafter.http import create_mfi_app, MfiHttpConfig, mount_mfi

        @asynccontextmanager
        async def lifespan(app):
            try:
                yield
            finally:
                stores.close()
        host = FastAPI(lifespan=lifespan)
        # HTTP's historical mode describes the local process harness; adapters
        # are explicitly injected above, never selected from this display field.
        mount_mfi(host, create_mfi_app(deps, MfiHttpConfig(runtime_mode="local", frontend_origin="http://127.0.0.1:5173")))
        uvicorn.run(host, host="127.0.0.1", port=args.port)


if __name__ == "__main__":
    main()
