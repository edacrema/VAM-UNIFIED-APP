# HITL Seasonal Outlook 2.0 — Cloud Run Packaging & Deployment Contract

Declarative runtime configuration and Terraform specifications for **Seasonal Outlook Drafter 2.0** (`/api/v1/seasonal-outlook/*`), isolated from MFI Drafter 2.0 (`deploy/mfi-hitl/`), Market Bulletin Drafter 2.0 (`deploy/market-bulletin-hitl/`), and legacy Firestore/price-cache infrastructure.

## 1. Execution & Shutdown Budget Invariants (30-Minute Envelope)

- **Worker Concurrency & Sizing**: `processes = 1`, `max_instance_request_concurrency = 1`, `memory = "4Gi"`, `cpu = "2"` (`cpu_idle = true`) to support interleaved multimodal climate map extraction (up to 12 high-resolution maps) and snapshot-bound DOCX / audit ZIP export generation.
- **Timeouts**:
  - Application delivery budget: **1750s** (`DELIVERY_BUDGET_SECONDS = 1750`; multi-stage runs exceeding 30 minutes resume idempotently from persisted `stage_receipts`).
  - Default operation lease: **1860s** (`DEFAULT_LEASE_SECONDS = 1860`).
  - Cloud Run `worker` request timeout: **1785s** (`HOST_TIMEOUT_SECONDS = 1785`).
  - Cloud Tasks task `dispatchDeadline`: **1800s** (`TASK_DISPATCH_DEADLINE_SECONDS = 1800`).
  - Cloud Tasks queue `retry_config`: `max_attempts = 5`, `min_backoff = "1s"`, `max_backoff = "60s"`, `max_doublings = 6`, `max_retry_duration = "7200s"` (or `"0s"` / unlimited — **never** cap `max_retry_duration` at `"360s"`, or 30-minute attempts cannot retry).
  - Cloud Run `reconciler` request timeout: **300s** (`max_instance_request_concurrency = 1`, `memory = "2Gi"`, `cpu = "1"`); Cloud Scheduler `attempt_deadline = "300s"`.
- **PID 1 Process-Group Supervision (`app.mfi_supervisor`)**:
  - Uvicorn keep-alive: **5s**; Uvicorn graceful shutdown: **8s**.
  - `python -m app.mfi_supervisor <role> --service seasonal_outlook` signals the entire process group on `SIGTERM`, escalates to `SIGKILL` at **9s**, and reaps orphaned model SDK descendants within **0.5s** inside Cloud Run's documented **10s** `SIGTERM`-to-`SIGKILL` window.
- **Health Probes**:
  - Startup probe: **TCP only** on port `8080` after FastAPI lifespan startup.
  - HTTP liveness probes are intentionally omitted on synchronous `worker` and `reconciler` roles so long multimodal vision/report executions never trigger liveness restarts.

## 2. Physical Persistence & Identity Isolation

- **PostgreSQL Schema (`SO_POSTGRES_SCHEMA`)**:
  - Dedicated schema (`so_dedicated`) plus deterministic checkpoint schemas `so_dedicated_cp1_<hash>` for `so-preparation-v1` and `so-full-review-v1`.
  - Physically disjoint from `mfi_*`, `mb_*`, and `price_cache` schemas.
  - Owner DDL runs exclusively via `SO_MIGRATION_DSN` in the migration Cloud Run Job (`args = ["migrate", "--service", "seasonal_outlook"]`). When `SO_RUNTIME_DB_USER` is set, migration grants least-privilege `USAGE` / DML / sequence permissions to the runtime role without granting DDL.
- **GCS Object Store (`SO_ARTIFACT_BUCKET` + `SO_ARTIFACT_PREFIX`)**:
  - Dedicated prefix (`seasonal-outlook/prod` or `seasonal-outlook/<env>`) storing content-addressed `so:sha256:<hex>` immutable blobs verified before acquiring SQL writer locks.
- **No External Article or Price-Cache Secrets**:
  - Seasonal Outlook uses `source_policy = None` (evidence is extracted solely from analyst-uploaded climate maps). Standalone `vam-so-v2` roles do **not** receive `RELIEFWEB_APPNAME`, `SEERIST_API_KEY`, `PRICE_CACHE_*`, `WFP_V2_*`, or `TE_API_KEY`.
- **Six Distinct Service Accounts**:
  - `api`, `worker`, `reconciler`, `migration`, `delivery` (Cloud Tasks -> Worker OIDC), and `scheduler` (Cloud Scheduler -> Reconciler OIDC with distinct audience).
  - Default API access policy is `deny-all-v1`; `public-shared-v1` is rejected by Terraform preconditions whenever `api_role = "vam-api"`.

## 3. Static Terraform Validation (Offline Mock Provider)

Run static validation and mock-provider plan tests without cloud credentials or remote state:

```powershell
terraform -chdir=deploy/seasonal-outlook-hitl/terraform fmt -check
terraform -chdir=deploy/seasonal-outlook-hitl/terraform init -backend=false
terraform -chdir=deploy/seasonal-outlook-hitl/terraform validate
terraform -chdir=deploy/seasonal-outlook-hitl/terraform test
```

## 4. Unified Cloud Build Rollout (`deploy/vam-unified-v2/cloudbuild.yaml`)

`deploy/vam-unified-v2/cloudbuild.yaml` verifies `mfi_gateway`, `mb_gateway`, and `so_gateway` during `smoke-backend`. Setting substitution `_SO_DEPLOY_ENABLED=true` (with `_SO_NAME_PREFIX=vam-so-v2`) executes `${_SO_NAME_PREFIX}-migration`, updates `${_SO_NAME_PREFIX}-worker` and `${_SO_NAME_PREFIX}-reconciler` to the pinned image digest, and probes `${_API_BASE_URL}/api/v1/seasonal-outlook/health` post-deploy.
