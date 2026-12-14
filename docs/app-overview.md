# VAM LLM — Architecture Overview (`main_hitl`)

## Mission & Scope

VAM LLM assists WFP Vulnerability Analysis and Mapping (VAM) analysts in Country
Offices and HQ with evidence-grounded, Human-in-the-Loop (HITL 2.0) analytical report
drafting across three domains:

1. **Price Bulletin Drafter 2.0 (Market Bulletin)** — Monthly country market bulletins (`app/services/market_monitor/`) backed by cached DataBridges commodity series (`app/services/price_cache/` via `app/shared/infrastructure/market_data/`), configurable Primary and Second Food Baskets, zero-LLM analytical preparation, sequential multilingual (`en`, `fr`, `es`) analyst review, dependency invalidation, and snapshot-bound Word export.
2. **MFI Drafter 2.0 (Human-in-the-Loop)** — Full Market Functionality Index assessments (`app/services/mfi_drafter/`) from processed MFI survey CSVs, built on frozen numerical/contextual evidence, durable background operations, sequential unit-by-unit analyst editing and confirmation, upstream dependency tracking, and deterministic `.docx` snapshot rendering.
3. **Seasonal Outlook Drafter 2.0 (Human-in-the-Loop)** — Regional climate and food-security outlooks (`app/services/seasonal_outlook/`) from uploaded forecast maps, featuring structured multimodal extraction, a mandatory analyst verification/revision gate with mechanical version diffs, sequential review, and traceable Word + audit `.zip` packages.

Dataset cleaning and pre-upload validation (**MFI Dataset Validator** and **Price Data Validator**) belong to the separate **MarketAIssist** repository (<https://github.com/WFP-VAM/MarketAIssist>).

---

## High-Level Architecture

```
                 +----------------------------------------------------+
                 |     Unified React / TypeScript SPA (frontend/)     |
                 |  Hub (/) · Price Bulletin · MFI 2.0 · Seasonal     |
                 |  Tester Onboarding (/onboarding) · Guide (/guide)  |
                 +-------------------------+--------------------------+
                                           |
                       VITE_API_BASE_URL (or per-service overrides)
                                           v
                 +----------------------------------------------------+
                 |     Unified FastAPI Host (main.py / app/api.py)    |
                 |  /api/v1/market-bulletin/*  /api/v1/mfi/*          |
                 |  /api/v1/seasonal-outlook/*                        |
                 |  (legacy /market-monitor/*, /mfi-drafter/*,        |
                 |   /seasonal-outlook/* return 410 Gone)             |
                 +---------+------------------+---------------+-------+
                           |                  |               |
                           v                  v               v
                   Market Bulletin 2.0     MFI 2.0      Seasonal Outlook 2.0
                   (+ Price Cache via     (stateless    (stateless HTTP +
                    market_data bridge)    HTTP +        durable outbox/
                                           outbox)       worker)
```

### Strict Backend Insulation

- All three drafters (`app/services/market_monitor/`, `app/services/mfi_drafter/`, `app/services/seasonal_outlook/`) share `app/shared/persistence/` (SQLite locally, PostgreSQL + GCS + Cloud Tasks in Cloud Run) and `app/shared/infrastructure/` (neutral `ModelProvider` and `market_data` adapters).
- Static AST guards in `scripts/check_architecture.py` enforce that no drafter domain module imports direct HTTP/SQL clients, vendor SDKs, sibling drafters, or retired v1 modules.
- **Deployment Flexibility:**
  - **Local development (`LOCAL_MODE=true`):** One `uvicorn main:app` process plus `python -m app.worker` serves all three HITL 2.0 drafters locally behind `VITE_API_BASE_URL=http://127.0.0.1:8000`.
  - **Cloud Run (`deploy/vam-unified-v2/cloudbuild.yaml`):** Stateless API, worker, reconciler, and migration containers scale per service (`MFI`, `MB`, `SO`) in dedicated PostgreSQL schemas while sharing a single backend image.
