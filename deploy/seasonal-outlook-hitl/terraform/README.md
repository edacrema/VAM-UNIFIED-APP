# Declarative Terraform Module — Seasonal Outlook HITL 2.0

Declarative Cloud Run v2, Cloud Tasks, Cloud Scheduler, Migration Job, and IAM definitions for Seasonal Outlook Drafter 2.0 (`--service seasonal_outlook`).

- **Services**: `${var.name_prefix}-api`, `${var.name_prefix}-worker` (`1785s` timeout, `4Gi` RAM, `2` CPU, concurrency `1`, TCP startup probe only), and `${var.name_prefix}-reconciler` (`300s` timeout, `2Gi` RAM, `1` CPU, concurrency `1`).
- **Queue & Reconciler**: `${var.name_prefix}-execution` Cloud Tasks queue (max 5 attempts, `max_retry_duration = "7200s"` for 30-minute multimodal tasks) and paused `${var.name_prefix}-reconcile` Cloud Scheduler job (`attempt_deadline = "300s"`).
- **Migration Job**: `${var.name_prefix}-migration` running `["migrate", "--service", "seasonal_outlook"]` with `SO_MIGRATION_DSN`.
- **Secrets**: Least-privilege `roles/secretmanager.secretAccessor` bindings for `runtime_dsn_secret` (runtime roles) and `migration_dsn_secret` (migration job) only — no external article or price-cache secrets.

Validate offline only (`fmt`, `init -backend=false`, `validate`, `test`); never store raw secret values in `.tf` files or state.
