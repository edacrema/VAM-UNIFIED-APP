# HITL Market Bulletin 2.0 — Cloud Run Packaging & Deployment Contract

Declarative runtime configuration and Terraform specifications for **Market Bulletin Drafter 2.0** (`/api/v1/market-bulletin/*`), isolated from MFI Drafter 2.0 (`deploy/mfi-hitl/`) and from `price_cache` storage.

## 1. Execution & Shutdown Budget Invariants

- **Worker Concurrency**: `processes = 1`, `max_instance_request_concurrency = 1`.
- **Timeouts**:
  - Application execution budget: **280s** (including bounded DataBridges backfill in `prepare_analysis` and subprocess Matplotlib chart rendering in `charts`).
  - Cloud Run `worker` & `reconciler` request timeout: **295s**.
  - Cloud Tasks dispatch deadline & Cloud Scheduler attempt deadline: **300s**.
- **PID 1 Process-Group Supervision (`app.mfi_supervisor`)**:
  - Uvicorn keep-alive: **5s**; Uvicorn graceful shutdown: **8s**.
  - `python -m app.mfi_supervisor <role> --service market_bulletin` signals the entire process group on `SIGTERM`, escalates to `SIGKILL` at **9s**, and reaps orphaned chart/SDK descendants within **0.5s** inside Cloud Run's documented **10s** `SIGTERM`-to-`SIGKILL` window.
- **Health Probes**:
  - Startup probe: **TCP only** on port `8080` after FastAPI lifespan startup.
  - HTTP liveness probes are intentionally omitted on synchronous `worker` and `reconciler` roles so long graph executions never trigger liveness restarts.

## 2. Physical Persistence & Identity Isolation

- **PostgreSQL Schema (`MB_POSTGRES_SCHEMA`)**:
  - Dedicated schema (e.g., `mb_dedicated`) plus deterministic checkpoint schemas `mb_dedicated_cp1_<hash>` for `mb-preparation-v1` and `mb-full-review-v1`.
  - Physically disjoint from `mfi_*` schemas and from `price_cache` tables.
  - Owner DDL runs exclusively via `MB_MIGRATION_DSN` in the migration Cloud Run Job (`args = ["migrate", "--service", "market_bulletin"]`, or `--service all` when migrating multiple configured HITL schemas in one command). When `MB_RUNTIME_DB_USER` is set, migration grants least-privilege `USAGE` / DML / sequence permissions to the runtime role without granting DDL.
- **GCS Object Store (`MB_ARTIFACT_BUCKET` + `MB_ARTIFACT_PREFIX`)**:
  - Dedicated prefix (`market-bulletin/prod` or `market-bulletin/<env>`) storing content-addressed `mb:sha256:<hex>` immutable blobs verified before acquiring SQL writer locks.
- **Six Distinct Service Accounts**:
  - `api`, `worker`, `reconciler`, `migration`, `delivery` (Cloud Tasks -> Worker OIDC), and `scheduler` (Cloud Scheduler -> Reconciler OIDC with distinct audience).
  - Default API access policy is `deny-all-v1`; `public-shared-v1` is rejected by Terraform preconditions whenever `api_role = "vam-api"`.

## 3. Static Terraform Validation (Offline Mock Provider)

Run static validation and mock-provider plan tests without cloud credentials or remote state:

```powershell
terraform -chdir=deploy/market-bulletin-hitl/terraform fmt -check
terraform -chdir=deploy/market-bulletin-hitl/terraform init -backend=false
terraform -chdir=deploy/market-bulletin-hitl/terraform validate
terraform -chdir=deploy/market-bulletin-hitl/terraform test
```

## 4. Unified Cloud Build Rollout (`deploy/vam-unified-v2/cloudbuild.yaml`)

`deploy/vam-unified-v2/cloudbuild.yaml` verifies both `mfi_gateway` and `mb_gateway` during `smoke-backend`. Setting substitution `_MB_DEPLOY_ENABLED=true` (with `_MB_NAME_PREFIX=vam-mb-v2`) executes `${_MB_NAME_PREFIX}-migration`, updates `${_MB_NAME_PREFIX}-worker` and `${_MB_NAME_PREFIX}-reconciler` to the pinned image digest, and probes `${_API_BASE_URL}/api/v1/market-bulletin/health` post-deploy.
