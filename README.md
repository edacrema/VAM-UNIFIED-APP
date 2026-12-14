# VAM LLM (`main_hitl`)

LLM-powered report drafting workspace for WFP VAM (Vulnerability Analysis and Mapping)
officers: turns validated market and food security data into structured, reviewable
analytical reports.

## Services in This Repository

| Service | Workflow Model | Primary Inputs |
|---|---|---|
| **Price Bulletin Drafter 2.0** (Market Bulletin) | HITL 2.0 durable outbox/worker workflow (`/api/v1/market-bulletin/*`) with zero-LLM analytical preparation, configurable Primary & Second Food Baskets, sequential multilingual (`en`, `fr`, `es`) analyst review, dependency invalidation, and snapshot-bound `.docx` export | Cached DataBridges price series (`price_cache`), ReliefWeb & Seerist context |
| **MFI Drafter 2.0** (Human-in-the-Loop) | HITL 2.0 durable outbox/worker workflow (`/api/v1/mfi/*`) with frozen evidence, sequential section-by-section analyst review, inline `[S1]` citations, dependency invalidation, and zero-LLM `.docx` snapshot export | DataBridges-processed MFI survey CSV |
| **Seasonal Outlook Drafter 2.0** (Human-in-the-Loop) | HITL 2.0 durable outbox/worker workflow (`/api/v1/seasonal-outlook/*`) with multimodal map extraction, side-by-side map/evidence verification, mechanical version diffing, sequential review, and Word + audit `.zip` export | 1–12 regional climate forecast maps (PNG, JPEG, WebP) |

### What Lives Elsewhere (`MarketAIssist`)

Dataset cleaning and validation *before* a DataBridges upload (**MFI Dataset Validator**
and **Price Data Validator**) live in a separate repository:

- <https://github.com/WFP-VAM/MarketAIssist>

---

## Unified Architecture (`main_hitl`)

- **Unified React / TypeScript / Vite Frontend (`frontend/`):** Replaces the retired
  Streamlit UI completely with a shared HITL workspace across the **VAM-LLM Hub** (`/`),
  **Price Bulletin** (`/price-bulletin`), **MFI Drafter 2.0** (`/mfi`, `/mfi/sessions/:id`,
  `/sessions/:id`), **Seasonal Outlook** (`/seasonal-outlook`, `/seasonal-outlook/sessions/:id`),
  **Tester Onboarding** (`/onboarding`), and **How to Use the Tools** (`/guide`).
- **Insulated HITL 2.0 Drafter Backends (`app/services/{market_monitor,mfi_drafter,seasonal_outlook}/`):**
  All three drafters share `app/hitl_runtime.py` and `app/mfi_host.py`, mounting onto
  `main:app` via `configure_optional_mfi`, `configure_optional_market_bulletin`, and
  `configure_optional_seasonal_outlook`. Retired v1 HTTP prefixes (`/mfi-drafter/*`,
  `/market-monitor/*`, `/seasonal-outlook/*`) return `410 Gone`. Static AST architecture
  rules (`scripts/check_architecture.py`) enforce bidirectional service insulation and
  forbid Streamlit, direct I/O/SQL clients in domain code, or vendor SDK leaks.
- **Shared HITL Persistence & Worker Foundation (`app/shared/persistence/`, `app/shared/infrastructure/`):**
  Platform-neutral SQLite (local) and PostgreSQL + GCS + Cloud Tasks (Cloud Run) runtime
  shared across all three drafters in isolated schemas.

---

## Running Locally

### 1. Python Backend (`uv` / Python 3.12)

```sh
uv sync
copy .env.example .env
```

Start the unified FastAPI API in local mode (`LOCAL_MODE=true` enables local SQLite +
filesystem storage for all three HITL 2.0 drafters):

```sh
# Terminal 1 — Unified FastAPI host (port 8000)
LOCAL_MODE=true uv run uvicorn main:app --host 127.0.0.1 --port 8000

# Terminal 2 — Multi-service HITL 2.0 local background worker
LOCAL_MODE=true uv run python -m app.worker
```

### 2. Unified React Frontend (Node 24.13.x)

```sh
cd frontend
npm ci
npm run dev
```

Open `http://127.0.0.1:5173`. By default `VITE_API_BASE_URL` points to
`http://127.0.0.1:8000` (optional per-service base URL overrides support split Cloud Run
deployments).

---

## Verification & Test Suites

```sh
# Static architecture & contract gates
python scripts/check_architecture.py
python scripts/export_contracts.py --check
python scripts/build_contract_fixtures.py --check

# Unified backend test suite (Market Bulletin 2.0, Price Cache, Seasonal Outlook 2.0, guards)
python -m pytest tests -q

# Isolated MFI Drafter 2.0 backend suites
python -m pytest mfi_tests/access_tests -q
python -m pytest mfi_tests/adapter_tests/providers -q
python -m pytest mfi_tests/core -q

# Frontend typecheck, lint, contracts, unit tests, and production bundle
npm --prefix frontend run contracts:check
npm --prefix frontend run typecheck
npm --prefix frontend run lint
npm --prefix frontend run test
npm --prefix frontend run build
```

---

## Repository Layout

- `main.py` & `app/api.py` — Unified FastAPI entry point (`main:app`) + standalone MFI `create_app` factory.
- `app/hitl_runtime.py`, `app/mfi_host.py`, & `app/mfi_entrypoint.py` — Unified HITL 2.0 service registry, optional mounting (`LOCAL_MODE` / Cloud Run `*_ENABLED`), legacy `410 Gone` tombstones, and Cloud Run role dispatcher (`api`, `worker`, `reconciler`).
- `app/services/market_monitor/` & `app/services/price_cache/` — Market Bulletin Drafter 2.0 (HITL) domain/HTTP/worker package and DataBridges SQLite/PostgreSQL price cache.
- `app/services/mfi_drafter/` — MFI Drafter 2.0 Human-in-the-Loop domain, sequential drafting/review units, and deterministic DOCX assembly.
- `app/services/seasonal_outlook/` — Seasonal Outlook Drafter 2.0 Human-in-the-Loop domain, map extraction, evidence diffing, and Word/ZIP exports.
- `app/shared/` — Shared persistence/outbox/provider/market-data infrastructure (`persistence/`, `infrastructure/`), neutral LLM contracts/diagnostics (`llm/`), article context (`context/articles/`), document blocks and rich-text DOCX rendering (`documents/`), country ISO3 resolution (`countries.py`), and process setup (`config.py`).
- `frontend/` — Unified React 19 + TypeScript + TipTap + Vite single-page application and Playwright browser tests.
- `contracts/` & `config/` — Canonical OpenAPI/editor schemas and provider configuration manifests.
- `deploy/` — Cloud Run / Cloud Build / Terraform deployment manifests (`vam-unified-v2/`, `mfi-hitl/`, `market-bulletin-hitl/`, `seasonal-outlook-hitl/`).
- `tests/` & `mfi_tests/` — Unified backend test suites and isolated MFI 2.0 verification suites.
