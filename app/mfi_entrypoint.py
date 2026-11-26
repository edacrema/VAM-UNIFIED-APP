"""Packaged role commands. No dotenv, credential discovery or DDL during imports."""

import argparse
import json
import os


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "role",
        choices=["api", "vam-api", "legacy-api", "worker", "reconciler", "migrate", "preflight"],
    )
    args = parser.parse_args()
    environment = dict(os.environ)
    if args.role in {"migrate", "preflight"}:
        from app.mfi_migrate import database_command

        database_command(environment, migrate=args.role == "migrate")
        print(json.dumps({"status": "passed", "role": args.role}))
        return
    from app.mfi_host import build_packaged_app

    if args.role == "legacy-api":
        from app.shared.config import configure_logging

        os.environ["MFI_ENABLED"] = "false"
        configure_logging()
        from app.api import app
    elif args.role == "vam-api":
        from app.shared.config import configure_logging

        configure_logging()
        from app.api import app

        if not hasattr(app.state, "mfi_gateway"):
            raise ValueError("vam-api requires the verified assembled VAM tree")
    else:
        app = build_packaged_app(args.role, environment)
    port = int(environment.get("PORT", "8080"))
    if not 1 <= port <= 65535:
        raise ValueError("Invalid PORT")
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=port,
        workers=1,
        proxy_headers=False,
        timeout_keep_alive=5,
        timeout_graceful_shutdown=8,
        access_log=False,
    )


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        # Never print DSNs, tokens or raw driver exceptions at startup.
        print(
            json.dumps({"status": "failed", "code": "startup_failed", "type": type(error).__name__})
        )
        raise SystemExit(2) from None
