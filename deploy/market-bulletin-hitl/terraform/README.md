# Declarative Terraform Module — Market Bulletin HITL 2.0

Declarative Cloud Run v2, Cloud Tasks, Cloud Scheduler, Migration Job, and IAM definitions for Market Bulletin Drafter 2.0 (`--service market_bulletin`).

- **Services**: `${var.name_prefix}-api`, `${var.name_prefix}-worker`, `${var.name_prefix}-reconciler`
- **Queue & Reconciler**: `${var.name_prefix}-execution` Cloud Tasks queue (max 5 attempts) and paused `${var.name_prefix}-reconcile` Cloud Scheduler job (`attempt_deadline = "300s"`).
- **Migration Job**: `${var.name_prefix}-migration` running `["migrate", "--service", "market_bulletin"]` with `MB_MIGRATION_DSN`.
- **Market Data Secrets**: Secret Manager `roles/secretmanager.secretAccessor` bindings for `runtime_dsn_secret`, `seerist_secret`, `price_cache_dsn_secret`, `wfp_api_key_secret`, `wfp_api_secret_secret`, and optional `te_api_key_secret`.

Validate offline only (`fmt`, `init -backend=false`, `validate`, `test`); never store raw secret values in `.tf` files or state.
