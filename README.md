# VAM LLM (`main_hitl`)

LLM-powered report drafting workspace for WFP VAM (Vulnerability Analysis and Mapping)
officers: turns validated market and food security data into structured, reviewable
analytical reports.

## Services in This Repository

| Service | Workflow Model | Primary Inputs |
|---|---|---|
| **Price Bulletin Drafter** (Market Monitor) | Asynchronous LangGraph pipeline with configurable Primary & Second Food Baskets, Red-Team QA, and multilingual `.docx` delivery | Cached DataBridges price series (`price_cache`), ReliefWeb & Seerist context |
| **MFI Drafter 2.0** (Human-in-the-Loop) | Durable outbox/worker architecture with frozen evidence, sequential section-by-section analyst review, inline `[S1]` citations, dependency invalidation, and zero-LLM `.docx` snapshot export | DataBridges-processed MFI survey CSV |
| **Seasonal Outlook Drafter** | Phase-based extraction, side-by-side map/evidence verification, mechanical version diffing, explicit analyst confirmation, and Word + audit `.zip` delivery | 1–12 regional climate forecast maps (PNG, JPEG, WebP) |

### What Lives Elsewhere (`MarketAIssist`)

Dataset cleaning and validation *before* a DataBridges upload (**MFI Dataset Validator**
and **Price Data Validator**) live in a separate repository:

- <https://github.com/WFP-VAM/MarketAIssist>

---

## Unified Architecture (`main_hitl`)

- **Unified React / TypeScript / Vite Frontend (`frontend/`):** Replaces the retired
  Streamlit UI completely while preserving MFI Drafter 2.0's clean analyst visual
  design across the **VAM-LLM Hub** (`/`), **Price Bulletin** (`/price-bulletin`),
  **MFI Drafter 2.0** (`/mfi`, `/mfi/sessions/:id`, `/sessions/:id`), **Seasonal Outlook**
  (`/seasonal-outlook`, `/seasonal-outlook/runs/:id`), **Tester Onboarding**
  (`/onboarding`), and **How to Use the Tools** (`/guide`).
- **Insulated MFI 2.0 Backend (`app/services/mfi_drafter/`, `app/mfi_host.py`):**
  Mounted onto `main:app` strictly via `configure_optional_mfi(app, None)` with zero
  runtime coupling to `market_monitor`, `price_cache`, or `seasonal_outlook`. Static
  AST architecture rules (`scripts/check_architecture.py`) enforce bidirectional
  service insulation and forbid Streamlit or vendor SDK leaks.
- **Shared HITL Persistence & Worker Foundation (`app/shared/persistence/`, `app/shared/infrastructure/`):**
  Ready for upcoming HITL evolutions of Price Bulletin and Seasonal Outlook in their
  own database schemas without reorganizing the repository.

---

## Running Locally

### 1. Python Backend (`uv` / Python 3.12)

```sh
uv sync
copy .env.example .env
```

Start the unified FastAPI API in local mode (`LOCAL_MODE=true` enables local SQLite +
filesystem storage for MFI Drafter 2.0 alongside `/market-monitor/*` and `/seasonal-outlook/*`):

```sh
# Terminal 1 — Unified FastAPI host (port 8000)
LOCAL_MODE=true uv run uvicorn main:app --host 127.0.0.1 --port 8000

# Terminal 2 — MFI 2.0 local background worker
LOCAL_MODE=true uv run python -m app.worker
```

### 2. Unified React Frontend (Node 24.13.x)

```sh
cd frontend
npm ci
npm run dev
```

Open `http://127.0.0.1:5173`. By default `VITE_API_BASE_URL` points to
`http://127.0.0.1:8000` (optional `VITE_MFI_API_BASE_URL` and `VITE_VAM_API_BASE_URL`
overrides support split Cloud Run deployments).

---

## Verification & Test Suites

```sh
# Static architecture & contract gates
python scripts/check_architecture.py
python scripts/export_contracts.py --check
python scripts/build_contract_fixtures.py --check

# Preserved VAM backend suite (Market Monitor, Price Cache, Seasonal Outlook, split guards)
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
- `app/mfi_host.py` & `app/mfi_entrypoint.py` — Optional MFI mounting (`LOCAL_MODE` / Cloud Run `MFI_ENABLED`) and role dispatcher (`api`, `worker`, `reconciler`, `legacy-api`).
- `app/services/market_monitor/` & `app/services/price_cache/` — Price Bulletin Drafter and DataBridges SQLite/PostgreSQL cache.
- `app/services/mfi_drafter/` — MFI Drafter 2.0 Human-in-the-Loop domain, sequential drafting/review units, and deterministic DOCX assembly.
- `app/services/seasonal_outlook/` — Seasonal Outlook Drafter phases, map inspection, evidence diffing, and Word/ZIP exports.
- `app/shared/` — Shared persistence/outbox/provider infrastructure (`persistence/`, `infrastructure/`), VAM v1 LLM/runs layer (`llm/`, `runs/`), news context (`context/`), document blocks (`documents/`), and country ISO3 resolution (`countries.py`).
- `frontend/` — Unified React 19 + TypeScript + TipTap + Vite single-page application and Playwright browser tests.
- `contracts/` & `config/` — Canonical OpenAPI/editor schemas and provider configuration manifests.
- `deploy/mfi-hitl/` & `deploy/seasonal-outlook/` — Cloud Run / Cloud Build / Terraform deployment manifests.
- `tests/` & `mfi_tests/` — Preserved VAM test suite and isolated MFI 2.0 verification suites.
