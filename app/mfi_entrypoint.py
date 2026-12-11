"""Packaged role commands. No dotenv, credential discovery or DDL during imports."""

import argparse
import json
import os


def main(argv=None, env=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "role",
        choices=["api", "vam-api", "legacy-api", "worker", "reconciler", "migrate", "preflight"],
    )
    parser.add_argument(
        "--service",
        default="mfi",
        help=(
            "Registered HITL service id for standalone api/worker/reconciler/migrate/preflight "
            "roles (or 'all' for migrate/preflight)"
        ),
    )
    args = parser.parse_args(argv)
    environment = dict(os.environ) if env is None else dict(env)
    from app.hitl_runtime import get_hitl_spec, registered_hitl_specs

    if args.role in {"migrate", "preflight"} and args.service == "all":
        from app.mfi_migrate import database_command
        from app.shared.infrastructure.env import service_env

        is_migrate = args.role == "migrate"
        dsn_key = "MIGRATION_DSN" if is_migrate else "POSTGRES_DSN"
        configured_specs = [
            candidate
            for candidate in registered_hitl_specs().values()
            if service_env(environment, candidate.env_prefix, dsn_key).strip()
            and service_env(environment, candidate.env_prefix, "POSTGRES_SCHEMA").strip()
        ]
        if not configured_specs:
            raise ValueError(
                f"No HITL services configured with explicit {dsn_key} and POSTGRES_SCHEMA"
            )
        for candidate in configured_specs:
            database_command(environment, migrate=is_migrate, spec=candidate)
        print(
            json.dumps(
                {
                    "status": "passed",
                    "role": args.role,
                    "services": [candidate.service_id for candidate in configured_specs],
                }
            )
        )
        return

    spec = get_hitl_spec(args.service)
    if args.role in {"migrate", "preflight"}:
        from app.mfi_migrate import database_command

        database_command(environment, migrate=args.role == "migrate", spec=spec)
        print(json.dumps({"status": "passed", "role": args.role, "service": spec.service_id}))
        return
    from app.mfi_host import build_packaged_app

    if args.role == "legacy-api":
        from app.shared.config import configure_logging

        os.environ["MFI_ENABLED"] = "false"
        os.environ["MB_ENABLED"] = "false"
        os.environ["SO_ENABLED"] = "false"
        configure_logging()
        from app.api import app
    elif args.role == "vam-api":
        from app.shared.config import configure_logging

        configure_logging()
        from app.api import app

        if not (
            hasattr(app.state, "mfi_gateway")
            and hasattr(app.state, "mb_gateway")
            and hasattr(app.state, "so_gateway")
        ):
            raise ValueError("vam-api requires the verified assembled VAM tree")
    else:
        app = build_packaged_app(args.role, environment, spec=spec)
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
    except Exception as error:  # noqa: BLE001
        # Never print DSNs, tokens or raw driver exceptions at startup.
        print(
            json.dumps({"status": "failed", "code": "startup_failed", "type": type(error).__name__})
        )
        raise SystemExit(2) from None
