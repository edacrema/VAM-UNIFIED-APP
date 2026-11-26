# VAM LLM — Architecture Overview (`main_hitl`)

## Mission & Scope

VAM LLM assists WFP Vulnerability Analysis and Mapping (VAM) analysts in Country
Offices and HQ with evidence-grounded analytical report drafting across three domains:

1. **Price Bulletin Drafter (Market Monitor)** — Monthly country market bulletins backed by cached DataBridges commodity series, configurable Primary and Second Food Baskets, contextual news retrieval, Red-Team QA, and multilingual Word export (`en`, `fr`, `es`).
2. **MFI Drafter 2.0 (Human-in-the-Loop)** — Full Market Functionality Index assessments from processed MFI survey CSVs, built on frozen numerical/contextual evidence, durable background operations, sequential unit-by-unit analyst editing and confirmation, upstream dependency tracking, and deterministic `.docx` snapshot rendering.
3. **Seasonal Outlook Drafter** — Regional climate and food-security outlooks from uploaded forecast maps, featuring structured multimodal extraction, a mandatory analyst verification/revision gate with mechanical version diffs, and traceable Word + audit `.zip` packages.

Dataset cleaning and pre-upload validation (**MFI Dataset Validator** and **Price Data Validator**) belong to the separate **MarketAIssist** repository (<https://github.com/WFP-VAM/MarketAIssist>).

---

## High-Level Architecture

```
                 +----------------------------------------------------+
                 |     Unified React / TypeScript SPA (frontend/)     |
                 |  Hub (/) · Price Bulletin · MFI 2.0 · Seasonal     |
                 |  Tester Onboarding (/onboarding) · Guide (/guide)  |
                 +---------------+--------------------+---------------+
                                 |                    |
          VITE_VAM_API_BASE_URL  |                    |  VITE_MFI_API_BASE_URL
          (or VITE_API_BASE_URL) |                    |  (or VITE_API_BASE_URL)
                                 v                    v
                 +----------------------------------------------------+
                 |            FastAPI Host (main.py / app/api.py)     |
                 |  /market-monitor/*   /seasonal-outlook/*           |
                 |  + configure_optional_mfi -> /api/v1/mfi/*         |
                 +---------+------------------+---------------+-------+
                           |                  |               |
                           v                  v               v
                    Market Monitor    Seasonal Outlook   MFI Drafter 2.0
                    + Price Cache     (phase runner +    (stateless HTTP +
                    (thread runs)      Firestore/GCS)     durable outbox/worker)
```

### Strict Backend Insulation

- **MFI Drafter 2.0** uses `app/shared/persistence/` (SQLite locally, PostgreSQL + GCS + Cloud Tasks in Cloud Run) and `app/shared/infrastructure/` (neutral `ModelProvider` adapters). It never imports `app/shared/llm/{client,vertex,settings,tracing}`, `app/shared/runs/`, or sibling service packages.
- **Price Bulletin** and **Seasonal Outlook** retain their existing FastAPI routers, schemas, prompts, and run stores untouched while Streamlit (`Home.py`, `pages/*`, `streamlit_shared.py`, `app/streamlit_backend/*`, `ui.py`) has been completely retired.
- **Deployment Flexibility:**
  - **Local development (`LOCAL_MODE=true`):** One `uvicorn main:app` process plus `python -m app.worker` serves all three drafters locally behind `VITE_API_BASE_URL=http://127.0.0.1:8000`.
  - **Cloud Run transition:** Stateless MFI 2.0 containers (`MFI_PROCESS_ROLE=api|worker|reconciler` via `deploy/mfi-hitl/Dockerfile`) scale independently from the thread-based VAM API (`MFI_PROCESS_ROLE=legacy-api` with `MFI_ENABLED=false`), while the static Nginx SPA connects to both via `VITE_MFI_API_BASE_URL` and `VITE_VAM_API_BASE_URL`.
  - **Future HITL Roadmap:** Because all three drafters live under one `app/` tree, upcoming HITL rewrites of Price Bulletin and Seasonal Outlook can directly adopt `app/shared/persistence/` and `app/shared/infrastructure/` in dedicated database schemas.
