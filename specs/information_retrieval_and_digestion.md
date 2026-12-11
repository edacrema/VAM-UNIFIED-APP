# Information Retrieval, Context Digestion & Caching Architecture Specification

**Status:** Implemented (Price Bulletin Integrated Context + MFI Drafter 2.0 + Seasonal Outlook)  
**Branch:** `main_hitl`  
**Scope:** `app/shared/context/`, `app/services/market_monitor/`, `app/services/mfi_drafter/`, `app/services/seasonal_outlook/`, `app/services/price_cache/`, `app/shared/llm/`, and `app/shared/infrastructure/providers/`  
**Runtime Context:** Currently deployed and tested on **GCP (Vertex AI / Gemini + Cloud SQL)**; target production environment is **AWS (Amazon Bedrock Converse + Amazon Bedrock Knowledge Base / S3 for ReliefWeb + Amazon RDS PostgreSQL + Amazon ECS)**.

---

## 1. Cross-Drafter Overview

`VAM-UNIFIED-APP` hosts three report drafters with distinct evidence profiles and context-digestion contracts:

| Dimension | Price Bulletin (`market_monitor`) | MFI Drafter 2.0 (`mfi_drafter`) | Seasonal Outlook (`seasonal_outlook`) |
| :--- | :--- | :--- | :--- |
| **External text sources** | ReliefWeb API v2 + Seerist Content Search v2 | ReliefWeb API v2 + Seerist Content Search v2 | **None** (uploaded climate maps + static calendar only) |
| **Retriever package** | `app/shared/context/retrievers.py` + `news.py` | `app/shared/context/articles/retrievers.py` + `models.py` | N/A |
| **Per-provider limit** | `8` docs / provider (up to `16` total) | `8` docs / provider (up to `16` total) | Up to 12 uploaded map images |
| **Date window** | 2-month window (`prev_month_start` .. `report_month_end`) | Assessment data-collection window (`start` .. `end`) | Report cutoff date + regional rainy calendar |
| **Pre-summarization LLM step?** | **None** (`event_mapper` retired) | **None** (`mfi-preparation-v2` / `preanalysis-v1` retired) | Multimodal map extraction/review/refinement (images only) |
| **Digestion strategy** | Direct full-text (`body`) injection into all 4 optional modules, `narrative_drafter`, and `red_team`; quantitative-only `trend_analyst`; post-narrative `highlights_drafter` | Direct full-text (`body`) injection (`integrated-drafting-v1`) into every unit draft and analyst rewrite; `executive_summary` restricted to confirmed body | Confirmed structured climate signals only; external facts strictly forbidden |
| **Size / budget policy** | `12,000` chars/article cap + graceful `120,000`-char water-filling total-pack budget (provider-interleaved; never fails closed) | Untruncated bodies (`1,000,000`-char safety guard); fails closed (`draft_input_budget_exceeded`) above `240,000` total prompt chars/tokens | Per-image `30 MB` / `45 MP` and `50 MB` combined limits |
| **Citation enforcement** | Deterministic inline `[S#]` validation rejecting unknown or `metadata_only` labels across modules, narrative, and highlights; `REFERENCES` auto-filtered to cited labels | Structured canonical `citation` atoms validated against frozen `EvidenceManifest.citations`; `References` auto-filtered to inline-cited `source_id`s | Evidence-alias IDs bound to extracted map signals |
| **Review / QA model** | Automated `red_team` QA + up to 3 targeted correction loops | Sequential unit-by-unit **Human-in-the-Loop (HITL)** editing & confirmation | Mandatory analyst evidence verification gate between extract and report phases |
| **Languages** | `en`, `fr`, `es` (hash-locked templates in `prompt_templates/manifest.json`) | `en` (British/UN English) | `en` |

---

## 2. External Source Retrieval Contracts & Protection Boundaries

### 2.1 ReliefWeb API v2 (`https://api.reliefweb.int/v2/reports`)

- **Fields requested:** `["title", "url", "source", "date.created", "date.original", "body"]` (with `appname` authentication via `RELIEFWEB_APPNAME`).
- **What `body` actually contains:** ReliefWeb stores downloadable PDFs in a separate `file` attachment field (which neither drafter downloads). Per ReliefWeb API v2 documentation, `fields["body"]` is the **webpage text visible on `reliefweb.int` without downloading the PDF**—an editorial/executive summary for PDF-backed reports (WFP bulletins, FEWS NET outlooks, IPC briefs, OCHA reports), or full web-only article text when no PDF is attached.
- **Why `headline.summary` is not used as primary text:** ReliefWeb's `headline` object (`headline.title`, `headline.summary`) is only populated on the small subset of reports editorially promoted as ReliefWeb Headlines, making it too sparse for general country retrieval.
- **Metadata & quality normalization:**
  - `source`: multi-org `fields["source"]` (`name` / `shortname`) joined with `", "` (fallback `"ReliefWeb"`).
  - `published_date`: `date.original` preferred over `date.created`, normalized to `YYYY-MM-DD` (displayed as `YYYY` in UI/DOCX).
  - Empty `body`: marked `quality="metadata_only"`, `content=""`, `content_kind="none"`—never populated with `title` and never eligible to substantiate textual claims or inline `[S#]` citations.

### 2.2 Seerist Content Search v2 (`https://api.platform.seerist.com/content/analysis/search`)

- **Request contract:** `POST` with Bearer `SEERIST_API_KEY`, `format=full`, `sortBy=publishedAt`, `sortOrder=desc`, ISO-2 country filter (`locations.countries`), and tiered OR keyword queries (`economy + topics`, `focus`, broad fallback). Only `type == "Analysis"` records are accepted.
- **Text extraction:** Prefers `plain(row.get("body"))` (`content_kind="body"`). Falls back to Seerist's API-provided `plain(row.get("summary"))` (`content_kind="summary"`) only when `body` is empty. If both are empty, marked `quality="metadata_only"`, `content_kind="none"`.
- **Metadata & deep-link construction:**
  - `source`: `"Seerist"` or `"Seerist / <provider>"` via `seerist_source_label(row.get("provider"))`.
  - `published_date`: `publishedAt` normalized to `YYYY-MM-DD` (displayed as full `YYYY-MM-DD` in UI/DOCX).
  - `url`: top-level `row.get("url")` if valid HTTP(S), otherwise `https://app.seerist.com/content/{encoded_id}` (`url_generated=True`). Cited third-party news links in `row["sources"]` are never used as the Seerist document URL.
- **Deduplication (`material_key`):** Content-first SHA-256 (`sha256("text:" + content)`), falling back to canonical non-generated URL and then metadata identity. Generated Seerist permalinks never override content-hash deduplication, so identical/syndicated reports share one `material_key` and are never treated as independent corroboration.

### 2.3 Hard Content-Protection Invariant (Seerist Licensing & Metadata Minimization)

In compliance with [source_metadata_boundary_and_seerist_protection.md](source_metadata_boundary_and_seerist_protection.md):

- **Server-side only:** Full article bodies (`content` / `untrusted_article_text`), `material_key`, `quality`, `content_kind`, `provider_document_id`, and `retriever_traces` exist **strictly server-side** for LLM grounding.
- **Public HTTP / UI / DOCX boundary:** Only `PUBLIC_SOURCE_FIELDS` (`source_id`, `label`, `provider`, `title`, `source`, `published_date`, `url`) cross API boundaries. `service.py` strips `documents`, `seerist_documents`, `reliefweb_documents`, and `retriever_traces` before persisting or returning Market Monitor results; MFI enforces a strict allowlist on `/artifacts/{id}` (returning `404` for article blobs and LLM request/response payloads).
- **Red-Team QA protection:** `red_team` templates (`en`/`fr`/`es`) explicitly prohibit copying verbatim excerpts or sentences from `CONTEXTUAL SOURCES` into user-facing `skeptic_flags` (`claim`, `details`, `recommendation`); flags reference only `[S#]` labels and concise paraphrased descriptions.

---

## 3. Information Digestion Architecture

### 3.1 Price Bulletin (`app/services/market_monitor/`) — Integrated Context Pipeline (`Option A`)

```mermaid
flowchart LR
    DA[data_agent] --> GD[graph_designer]
    GD --> NR["news_retrieval<br/>(≤8 ReliefWeb + ≤8 Seerist,<br/>12k chars/doc)"]
    NR --> TA["trend_analyst<br/>(quantitative-only:<br/>stats + baskets + FX)"]
    TA --> MO["module_orchestrator<br/>(exchange_rate, fuel_energy,<br/>livestock, labour + source pack)"]
    MO --> ND["narrative_drafter<br/>(stats + baskets + trend +<br/>modules + source pack)"]
    ND --> HD["highlights_drafter<br/>(drafted narrative + modules +<br/>stats + baskets + FX)"]
    HD --> RT["red_team<br/>(stats + baskets + trend +<br/>source pack + draft)"]
    RT -->|high/medium flags & attempts < 3| PC[prepare_correction]
    PC --> MO
    RT -->|pass / advisory / max attempts| END((END))
```

1. **Retrieval (`nodes/news_retrieval.py`):**
   - Queries ReliefWeb (`limit=8`) and Seerist (`limit=8`) over `[prev_month_start, report_month_end]`.
   - `gather_context()` (`app/shared/context/news.py`) deduplicates across providers, assigns stable `S1..Sn` labels, tracks `quality` (`full_text` vs. `metadata_only`), `content_kind`, and `material_key`, and never replaces empty bodies with titles.
2. **Deterministic Source-Pack Builder (`source_context.py`):**
   - `build_prompt_source_pack(documents, per_article_chars=12_000, total_budget_chars=120_000)` produces a frozen `SourcePack`:
     - Strips internal identifiers (`source_id`, `provider_document_id`, `doc_id`).
     - **Provider interleaving:** alternates ReliefWeb and Seerist entries (`RW1, SR1, RW2, SR2, ...`) so neither provider is starved.
     - **Water-filling budget:** if total characters across `full_text` entries exceed `120,000`, computes the largest uniform per-article ceiling `cap` satisfying `sum(min(len(text), cap)) <= 120_000`. Shorter Seerist analyses stay 100% untouched while only the longest articles are trimmed evenly (`"truncated": true`), ensuring runs never fail closed on oversized web-only HTML reports.
     - Marks `metadata_only` entries with `untrusted_article_text: null` and excludes them from `usable_labels`.
     - Serializes into a **byte-identical, language-neutral leading block** (`prefix_block`) with explicit untrusted-data framing.
3. **Quantitative-Only Trend Analysis (`nodes/trend_analyst.py`):**
   - Runs strictly on `data_statistics`, `basket_context`, and `exchange_rate_data`—no raw articles and no `events`.
   - Produces a clean quantitative analytical spine (`trajectory`, `key_market_drivers`, `commodity_analysis`, `regional_analysis`, `basket_analysis`, `outlook`) that cannot inject stale or hallucinated contextual claims into downstream QA correction rounds.
4. **Source-Aware Optional Modules (`modules.py`) & Core Narrative (`nodes/narrative_drafter.py`):**
   - All 4 enabled optional modules (`exchange_rate`, `fuel_energy`, `livestock_animal_products`, `labour_market`) and `narrative_drafter` receive `prefix_parts=[source_pack.prefix_block]` as `LLMRequest.parts[0]` ahead of their task prompt (`LLMRequest.parts[1]`).
   - `narrative_drafter` also receives authoritative `data_statistics_json` alongside `basket_context_json`, `trend_json`, and `module_sections_json`.
   - **Authority hierarchy enforced in prompts (`en`/`fr`/`es`):**
     - `data_statistics`, `basket_context`, and `exchange_rate_data` are authoritative for numbers.
     - `CONTEXTUAL SOURCES` (`quality="full_text"`) are authoritative for contextual narratives, dates, geography, and inline `[S#]` citations; drafters are instructed to actively mine the documents to explain *why* quantitative movements occurred while respecting quantitative ground truth on conflicts.
     - `trend_analysis` serves as the shared quantitative spine, not an independent numeric or contextual authority.
   - **Deterministic citation validation:** `validate_inline_citations()` rejects any output citing an unknown label or a `metadata_only` entry before accepting the model response.
5. **Post-Narrative Highlights (`nodes/highlights_drafter.py`):**
   - Runs **after** `narrative_drafter`, receiving drafted `narrative_sections_json` and `module_sections_json` plus authoritative `formatted_stats_json`, `basket_context_json`, `exchange_data_json`, and `trend_json` (no raw articles).
   - `validate_inline_citations()` restricts `HIGHLIGHTS` to `[S#]` labels already cited in the drafted body/module sections.
   - Recomputes `sections["REFERENCES"]` across all sections and modules via `cited_market_monitor_references()`.
6. **Source-Aware Red Team QA & Targeted Corrections (`nodes/red_team.py`, `qa.py`):**
   - Receives `prefix_parts=[source_pack.prefix_block]` alongside quantitative ground truth, `basket_context`, `trend_analysis`, and `draft_text`.
   - **Severity policy:**
     - `high` / `medium` (triggers correction loop, up to `MAX_CORRECTION_ATTEMPTS = 3`): numerical/basket/localization errors, `citation_error`, `unsupported_context_claim`, `context_data_conflict`.
     - `low` (advisory only, never forces a correction pass): `missed_context_explanation` (normalized defensively to `"low"` in `qa._normalized_qa_flags()`).
   - **Synchronized `HIGHLIGHTS` refresh:** Whenever `_correction_targets()` selects any optional module or core narrative section, `"HIGHLIGHTS"` is automatically appended at the end of the target list so `HIGHLIGHTS` stays aligned with revised body text.

### 3.2 MFI Drafter 2.0 (`app/services/mfi_drafter/`)

- Sequential `context_retrieval` fetches up to 8 ReliefWeb + 8 Seerist articles and persists full UTF-8 bodies as immutable `text/plain` artifacts (`ArtifactStore`) verified by SHA-256.
- Preparation (`mfi-preparation-v3`) freezes `EvidenceManifest` with `context_policy="integrated-drafting-v1"` and `findings=()`.
- `drafting.assemble()` embeds every verified `full_text` article into `DraftInput.sources[].untrusted_article_text` for each unit (`dimension`, `market`, `country_context`, `executive_summary`) and analyst rewrite, enforcing a `240,000`-char/token fail-closed budget (`DraftConfiguration`) and strict canonical citation-atom validation.
- Every unit passes through analyst HITL review/edit/confirmation; `executive_summary` synthesizes only confirmed body revisions and cannot introduce new findings from the source catalog.

### 3.3 Seasonal Outlook (`app/services/seasonal_outlook/`)

- Ingests analyst-uploaded climate/forecast maps and built-in seasonal calendars only (`extract → review → refinement` → mandatory analyst gate → `draft → report_review → redraft → export`). External news/articles are deliberately excluded.

---

## 4. Caching Architecture (Current GCP Runtime & Target AWS Production)

Caching in `VAM-UNIFIED-APP` operates across **two distinct layers** with different lifecycles, data-governance rules, and cloud implementations.

### 4.1 Layer 1 — Persistent Data Cache & External Article Storage Boundaries

#### Quantitative Price Data Cache (`app/services/price_cache/`)

- **What is cached:** WFP DataBridges monthly commodity prices, markets, commodities, units, currencies, and Country Office food-basket definitions.
- **Storage engine:** Application-owned relational database configured via `PRICE_CACHE_BACKEND` (`sqlite` locally; `postgres` in cloud environments) and `PRICE_CACHE_DATABASE_URL` (`app/services/price_cache/config.py`).
  - **Current GCP runtime:** Google Cloud SQL for PostgreSQL + scheduled refresh worker (`app/services/price_cache/refresh_worker.py`).
  - **Target AWS production:** **Amazon RDS for PostgreSQL** (using the exact same `PRICE_CACHE_BACKEND=postgres` + `PRICE_CACHE_DATABASE_URL` configuration, zero SQL/migration changes) + **Amazon ECS Scheduled Task** (triggered via Amazon EventBridge) executing `refresh_worker.py` with PostgreSQL advisory/row refresh locking (`refresh_lock_timeout_minutes=30`, retaining `retain_versions=3` snapshots with drop-ratio safety checks).

#### External Article Persistence — Strict Governance Split (Seerist vs. ReliefWeb)

External context providers have fundamentally different licensing and data-residency boundaries and are therefore handled asymmetrically on target AWS production:

- **Seerist Commercial Intelligence — Never Cached Cross-User / Never in Shared KB (GCP & AWS):**
  - Per [source_metadata_boundary_and_seerist_protection.md](source_metadata_boundary_and_seerist_protection.md), commercial Seerist articles must **never** be ingested into a shared cross-user Amazon Bedrock Knowledge Base, shared S3 repository, or cross-run cache.
  - Seerist remains **live per-run** on both GCP and AWS (`SeeristRetriever` → `api.platform.seerist.com`): Price Bulletin holds retrieved bodies in ephemeral in-memory graph state only (stripped before persisting/returning `result`); MFI HITL stores immutable session-scoped private artifacts strictly for durable HITL reproducibility (inaccessible via public endpoints).
- **ReliefWeb Public Humanitarian Reports — Live API on GCP Today; AWS Bedrock Knowledge Base + S3 Repository in Target AWS Production:**
  - **Current GCP runtime:** Both drafters query `api.reliefweb.int/v2/reports` live per run (`limit=8`, filtering on `country` and `date.created`, and normalizing `published_date` from `date.original or date.created`), which is lightweight (~1–3s total) and avoids maintaining a throwaway GCP index ahead of AWS migration.
  - **Target AWS production (Bedrock Knowledge Base + S3):** Because ReliefWeb is open public humanitarian data, target AWS production may replace live per-run ReliefWeb API calls with a shared **Amazon S3 + Amazon Bedrock Knowledge Base** repository serving both Price Bulletin and MFI Drafter 2.0, subject to the following ingestion and retrieval contract:
    1. **Text scope & empty-body (`metadata_only`) exclusion:** Store `fields.body` verbatim as cleaned plain text (full length, no pre-summarization, no ingestion-time truncation, no PDF download or extraction). **Exclude empty-body records from KB indexing:** if `fields.body` is empty after stripping HTML/whitespace (common on PDF-only infographics; optionally fall back to `fields.headline.summary` if non-empty), omit the report from the KB rather than indexing title-only entries. Both drafters prohibit citing `metadata_only` items, so skipping them prevents uncitable records from displacing text-bearing reports in top-K retrieval slots.
    2. **Full-article / parent-document retrieval (mandatory — do not pass chunk fragments to drafters):** Both Price Bulletin and MFI Drafter 2.0 require **complete, unchunked article bodies** (`untrusted_article_text`, up to `8` ReliefWeb docs per run, whole-body `material_key` SHA-256 deduplication, full date/geographic framing, with Price Bulletin applying its `12,000`-char/doc + `120,000`-char water-filling pack cap at prompt-assembly time). Because default Bedrock KB vector chunking returns ~300-token excerpts, the AWS ReliefWeb retriever adapter must use **parent-document retrieval**: run Bedrock KB `Retrieve` (semantic/hybrid search filtered by `iso3` + `date_num`) to rank and select up to `8` distinct `doc_id`s, then load each selected report's **complete `fields.body` text from S3**. If Bedrock KB `NO_CHUNKING` is configured instead, S3 must remain the full-text source of truth and ingestion must guard against embedding-model token ceilings (e.g., Amazon Titan Text Embeddings v2's `8,192`-token limit) on occasional long web-only HTML reports.
    3. **Metadata schema contract:**
       - `doc_id` (string): ReliefWeb report ID.
       - `title` (string): plain-text report title.
       - `url` (string): canonical HTTP(S) `reliefweb.int` report URL.
       - `source` (string): normalized multi-organization label from `fields.source` (`name` fallback `shortname`, deduplicated, joined with `", "`, fallback `"ReliefWeb"`, matching `reliefweb_source_label()` in [models.py](../app/shared/context/articles/models.py#L58-L70)).
       - `date` (`YYYY-MM-DD` string) & `date_num` (`YYYYMMDD` integer): derived from `date.original` with fallback to `date.created`, used for drafter date-window filtering. Use `date.created` strictly as the **incremental ingestion watermark** so late-posted reports are never missed while preventing retroactively uploaded historical reports from polluting current bulletins (and matching displayed `published_date` + Seerist `publishedAt`). Optionally store `date_created` as audit metadata.
       - `iso3` (uppercase ISO3 string list): **all** countries listed in `fields.country` (normalized to uppercase, e.g. `["COD", "BDI"]`), matching the live API `{"field": "country", "value": country}` filter so regional bulletins and cross-border shock reports (e.g., DRC–Burundi) are not dropped.
       - `primary_iso3` (single uppercase ISO3 string) & `country_count` (integer): stored alongside `iso3` so drafters can prioritize primary-country reports and optionally filter out broad multi-region/global roundups (e.g., `country_count <= 10`–`15`).
       - **ISO3 normalization edge case (`PSG` / `PSW` → `PSE`):** [countries.py](../app/shared/countries.py) uses WFP/DataBridges pseudo-ISO3 codes `"PSG"` (Gaza Strip) and `"PSW"` (West Bank), whereas ReliefWeb API returns lowercase `"pse"`. Normalize KB `iso3` / `primary_iso3` to uppercase ISO-3166-1 alpha-3 (`"PSE"`) and map `PSG`/`PSW` → `PSE` in the AWS ReliefWeb retriever adapter.
       - `language` (optional string list from `fields.language[].code`, e.g., `["en"]`, `["fr"]`, `["es"]`): recommended for future language-aware ranking in multilingual (`en`/`fr`/`es`) Price Bulletins.
    4. **Initial backfill & incremental sync:** Backfill **24 months** on initial load (covering Price Bulletin YoY/retrospective runs and MFI survey datasets collected 6–18+ months prior; dropping ~30–35% empty-body infographics keeps per-country volume compact), followed by idempotent incremental sync watermarked on `date.created` keyed by `doc_id`.

### 4.2 Layer 2 — LLM Prompt / Prefix Caching: Current GCP Runtime (`VertexProvider`)

- **Active runtime (`app/shared/llm/vertex.py`):** Market Monitor and Seasonal Outlook currently invoke Gemini models on Vertex AI via `google-genai` (`VertexProvider`).
- **How our design caches today on GCP without GCP lock-in:**
  - Every source-reading call in Price Bulletin (up to 4 optional modules + `narrative_drafter` + `red_team` + up to 3 QA retries = **6 to 20+ calls sharing the same ~10k–30k-token source pack**) sends:
    ```python
    LLMRequest(parts=[source_pack.prefix_block, rendered_task_prompt], system=None)
    ```
  - Because `parts[0]` (`source_pack.prefix_block`) is **byte-identical, deterministic, and language-neutral** across all modules, `narrative_drafter`, `red_team`, and retries—and precedes every node-specific instruction—Vertex AI / Gemini's **automatic implicit prefix caching** can reuse the KV prefix across calls within the same run with zero extra API calls or cache-TTL management.
  - `vertex.py` (`usage_from()`) records `cached_content_token_count` as `usage["cached_tokens"]` whenever Vertex reports cached tokens, surfacing real hit rates in `llm_diagnostics` and `app.llm_trace` structured logs.
  - **Deliberate non-goal:** We do **not** implement GCP-specific explicit cache lifecycle APIs (`client.caches.create` / `cached_content` resource handles), avoiding throwaway GCP infrastructure code ahead of the AWS migration.

### 4.3 Layer 3 — Target Production LLM Prompt Caching on AWS (`Amazon Bedrock Converse`)

Production deployment targets **AWS (Amazon ECS + Amazon Bedrock Converse)**, building on the cloud-neutral transport already implemented in [bedrock.py](../app/shared/infrastructure/providers/bedrock.py).

#### How Amazon Bedrock Converse Prompt Caching Works
- **Mechanism:** Explicit checkpoint blocks `{"cachePoint": {"type": "default"}}` inserted into `system` and/or `messages[].content` (and `toolConfig` where supported).
- **Strict prefix order:** Bedrock hashes the request prefix in strict order: `toolConfig → system → messages`. Any byte difference *before* a `cachePoint` invalidates the cache for everything after it.
- **Thresholds & TTL:** Requires a model-family minimum prefix size (typically **1,024–2,048 tokens**, depending on Anthropic Claude vs. Amazon Nova models on Bedrock—easily satisfied by a 40–120 KB ReliefWeb + Seerist source pack of ~10k–30k tokens). Cache entries have an ephemeral **~5-minute TTL** (refreshed on each cache hit), which matches both a 1–3 minute Price Bulletin execution and active MFI HITL drafting bursts.
- **Cost & latency impact:** First call incurs `cacheWriteInputTokens`; subsequent hits within TTL bill as `cacheReadInputTokens` (typically up to ~90% discount on cached input tokens for supported Claude/Nova models) and reduce time-to-first-token (TTFT).

#### Price Bulletin (`market_monitor`) on AWS Bedrock — Achieving Cross-Node Cache Hits

A critical subtlety when migrating Market Monitor from `VertexProvider` to `BedrockConverseTransport`:

| Prompt layout on Bedrock Converse | Same-node QA retry hit? | Cross-node hit (`modules → narrative → red_team`)? |
| :--- | :---: | :---: |
| Node-specific `system` prompt + `cachePoint` in `messages` | Yes | **No** (different `system` prefix breaks hash before `messages`) |
| Different `toolConfig` schemas per node + `cachePoint` in `messages` | Yes | **No** (`toolConfig` precedes `system`/`messages` in hash) |
| **Shared invariant `system` (or empty `system`) + uniform structured-output mode (`prompt_json`/`json_object` or uniform envelope) + `messages[0].content = [{"text": source_pack.prefix_block}, {"cachePoint": {"type": "default"}}, {"text": task_prompt}]`** | **Yes** | **Yes — all 4 optional modules, `narrative_drafter`, `red_team`, and all QA retries share 1 cached source write!** |

- Because our implementation already isolates `parts = [source_pack.prefix_block, task_prompt]` with `system = None`, porting Market Monitor onto `BedrockConverseTransport` requires **zero changes to prompt templates or `source_context.py`**—only mapping `parts[0]` followed by `{"cachePoint": {"type": "default"}}` and `parts[1]` inside the Bedrock transport adapter when `BEDROCK_PROMPT_CACHE=true` (and keeping `system` empty/invariant and structured output mode uniform across the source-reading calls).

#### MFI Drafter 2.0 (`mfi_drafter`) on AWS Bedrock

- **Already implemented:** `BedrockConverseProvider` ([bedrock.py](../app/shared/infrastructure/providers/bedrock.py#L228-L230), [L471](../app/shared/infrastructure/providers/bedrock.py#L471)) supports `MFI_BEDROCK_PROMPT_CACHE=true`, which currently places `{"cachePoint": {"type": "default"}}` after `system_blocks` (caching MFI's analytical, style, recommendation, and integrated-context policies across units).
- **Recommended AWS upgrade for MFI full-text articles:** Extend `BedrockConverseProvider._build_wire()` (using the already-supported `user_parts` parameter on `BedrockConverseTransport.build_converse_request()`) to emit two `user_parts` blocks when `prompt_cache=True`:
  1. `{"text": frozen_sources_catalog_json}` + `{"cachePoint": {"type": "default"}}` (identical across all ~20–26 units and rewrites of a session), followed by
  2. `{"text": unit_specific_payload_json}` (unit quantitative evidence, confirmed earlier narrative, rewrite comment).
  *(Note: keep `DraftInput` serialization and locked prompt-baseline hashes unchanged when `MFI_BEDROCK_PROMPT_CACHE` is off or on non-Bedrock backends.)*

#### AWS Observability & Security Guarantees
- **Telemetry extension for AWS rollout:** Extend `BedrockConverseTransport.generate()` (`app/shared/infrastructure/providers/bedrock.py`, lines 405–421) and `TransportResult` / `LLMResponse.usage` to capture Bedrock's `usage.get("cacheReadInputTokens")` and `usage.get("cacheWriteInputTokens")` alongside `inputTokens`/`outputTokens`, logging them via `app/shared/llm/tracing.py` without exposing any prompt text.
- **Data governance & Seerist compliance on AWS:** Amazon Bedrock prompt caches are strictly scoped to the AWS account and region, stored ephemerally in memory (~5-minute TTL), never shared across tenants, and never used for foundation-model training—preserving all Seerist licensing and non-redistribution guarantees.

---

## 5. GCP-to-AWS Migration Checklist (Retrieval, Digestion & Caching)

1. **No drafter-logic rewrite required:** `source_context.py`, quantitative `trend_analyst`, post-narrative `highlights_drafter`, deterministic `[S#]` validators, MFI `EvidenceManifest` / HITL drafting flow, `SeeristRetriever`, and `en`/`fr`/`es` templates are 100% cloud-neutral.
2. **Swap ReliefWeb retriever to AWS Bedrock Knowledge Base + S3 (keep Seerist live):** Implement an AWS ReliefWeb retriever adapter backed by the Section 4.1 Bedrock Knowledge Base + S3 repository using **parent-document retrieval** (rank top-8 distinct `doc_id`s via KB `Retrieve` filtered on `iso3` + `date_num`, fetch complete `fields.body` from S3, apply `PSG`/`PSW` → `PSE` mapping). Keep `SeeristRetriever` live per-run/per-session and never ingest Seerist data into the shared KB.
3. **Swap Layer 1 (`price_cache`):** Point `PRICE_CACHE_BACKEND=postgres` and `PRICE_CACHE_DATABASE_URL` to Amazon RDS PostgreSQL; schedule `refresh_worker.py` via Amazon ECS Scheduled Tasks / EventBridge.
4. **Swap Layer 2 → Layer 3 (`LLMProvider`):** Wire Market Monitor's `LLMClient` provider seam (`app/shared/llm/`) to `BedrockConverseTransport` (already in `app/shared/infrastructure/providers/bedrock.py`), mapping `request.parts[0]` (`source_pack.prefix_block`) + `{"cachePoint": {"type": "default"}}` + `request.parts[1]` (`task_prompt`) with invariant `system`/output config for cross-node cache hits.
5. **Enable Bedrock cache telemetry:** Capture `cacheReadInputTokens` and `cacheWriteInputTokens` in `BedrockConverseTransport.generate()` and verify hit rates across a multi-module Price Bulletin run and an MFI HITL drafting session in AWS staging.
6. **Secrets, IAM & VPC egress:** Move `SEERIST_API_KEY` and `PRICE_CACHE_DATABASE_URL` to AWS Secrets Manager / Parameter Store (and move `RELIEFWEB_APPNAME` to the scheduled AWS ReliefWeb ingestion job once switched to the KB). Ensure ECS drafter tasks allow outbound HTTPS to `api.platform.seerist.com` (and `api.reliefweb.int` if live fallback is retained), VPC endpoint access to `bedrock-runtime.<region>.amazonaws.com` and `bedrock-agent-runtime.<region>.amazonaws.com`, and read-only IAM access to the ReliefWeb Knowledge Base and S3 full-text bucket.
