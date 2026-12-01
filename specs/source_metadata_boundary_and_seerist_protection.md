# Source Metadata Boundary & Seerist Content Protection Specification

**Status:** Implemented & Verified (Phase 4)  
**Branch:** `main_hitl`  
**Scope:** Repository-wide across `VAM-UNIFIED-APP` (`mfi_drafter`, `market_monitor`, `shared/context`, `shared/runs`, `shared/documents`, OpenAPI/TypeScript contracts, and React frontend)

---

## 1. Problem Statement & Licensing / Security Boundary

`VAM-UNIFIED-APP` ingests external contextual intelligence from two classes of third-party providers to ground LLM drafting, rewriting, and analytical workflows:

1. **Open / Freely Accessible Humanitarian Sources (`ReliefWeb`)**:
   - Publicly accessible reports retrieved from `https://api.reliefweb.int/v2/reports`.
   - Users should consult full reports directly on ReliefWeb via clickable external links rather than reading re-hosted extractions inside the application UI.
   - **Permitted public exposure**: opaque `source_id`, citation `label` (e.g., `S1`), `provider` (`"reliefweb"`), `title`, publishing organization `source`, `published_date` (rendered as **year `YYYY`** in UI cards and report `References`), and clickable `url`.

2. **Restricted Commercial Intelligence (`Seerist`)**:
   - Retrieved via organizational API credentials (`https://api.platform.seerist.com`).
   - While internal AI agents are licensed to process full Seerist `Analysis` text server-side for drafting, rewriting, and event extraction, **user access to Seerist content is governed by a limited number of named Seerist web-platform accounts**.
   - **Hard security & licensing invariant**: The backend **must never** transmit Seerist article bodies, summaries, excerpts, or verbatim extracted quotes to the frontend—neither directly in API payloads nor indirectly via `/articles` routes, generic `/artifacts/{id}` downloads, persisted LLM prompt/request JSON blobs (`untrusted_article_text`), live-run polling metadata (`live_outputs` / `retriever_traces`), `ContextFinding.supporting_passages`, or user-facing `limitations` diagnostics.
   - **Permitted public exposure**: opaque `source_id`, citation `label` (e.g., `S2`), `provider` (`"seerist"`), `title`, platform/partner `source` (`"Seerist"` or `"Seerist / <provider>"`), `published_date` (rendered as **full date `YYYY-MM-DD`** in UI cards and report `References`), and clickable Seerist web-app deep link `url` (`https://app.seerist.com/content/{id}`). Authenticated Seerist seat holders can open the report directly; users without an account are gated by Seerist's own login wall.

3. **Strict Source Metadata Minimization ("No Other Source Information")**:
   - Across **all** externally retrieved sources (both ReliefWeb and Seerist), no internal provenance, extraction diagnostics, or storage metadata may cross the backend-to-frontend HTTP boundary or appear in exported DOCX files.
   - Specifically forbidden in public HTTP responses and rendered outputs:
     - Extracted text: `content`, `body`, `summary`, `excerpt`, `untrusted_article_text`, `supporting_passages`, `quote`, `locator`
     - Storage pointers & digests: `article` (`ArtifactRef`), `sha256`, `size`, `material_key`, `duplicate_source_ids`
     - Provider/retrieval internals: `provider_document_id`, `doc_id` (containing raw provider IDs), `retrieved_at`, `event_period`, `quality`, `quality_limitations`, `configuration`, `request_scope`, `retriever_traces`
     - Internal UUIDs printed in human-readable documents: `Source ID: <uuid>` lines in report previews and DOCX exports

4. **User-Supplied Input Carve-Out**:
   - Files and text supplied by the analyst themselves—such as uploaded MFI survey CSVs (`/api/v1/mfi/validate-csv`) and uploaded forecast map images or analyst notes in **Seasonal Outlook** (`/seasonal-outlook/runs/{id}/maps`)—are user inputs rather than backend-retrieved external news/context sources and remain fully functional.

5. **Active Development Branch Policy (`main_hitl`)**:
   - Local/dev session data on `main_hitl` is disposable. Wire contracts and schemas are simplified cleanly in place rather than carrying legacy compatibility shims, **while strictly preserving** locked LLM prompt baselines (`contracts/prompt-baseline-4b-v1.json`, `contracts/refactor-baseline-v1.json["requests"]`), Market Monitor localized prompt template hashes (`app/services/market_monitor/prompt_templates/manifest.json`), analytical calculation invariants, and static architecture rules (`scripts/check_architecture.py`).

---

## 2. Exhaustive Codebase Audit & Inventory

### 2.1 Service-Level Impact Summary

| Service / Package | External Text Sources? | Current Leakage / Gap Summary | Action Required |
| :--- | :--- | :--- | :--- |
| **MFI HITL Drafter** (`app/services/mfi_drafter/`, `frontend/src/features/mfi-drafter/`) | Yes (`ReliefWebRetriever`, `SeeristRetriever` v2 via `app/shared/context/articles/`) | Exposes full article bodies via `/articles/{id}` and `/artifacts/{id}`; exposes `untrusted_article_text` via published `draft_packages`/`draft_calls` request artifacts; exposes `SourceRecord` internals & `configuration` on `/sources` and `/evidence`; exposes `ContextFinding`/`supporting_passages` on `/evidence` and `/context`; appends per-article `quality_limitations` to `limitations`; dumps uncited sources and `Source ID: <uuid>` into report preview & DOCX; `SeeristRetriever` returns `url=None` and ignores `provider`; `ReliefWebRetriever` ignores `fields["source"]`. | Full retriever, schema, route removal, sanitization, artifact allowlist, report `References` filtering, DOCX, OpenAPI, and UI update. |
| **Market Monitor / Price Bulletin** (`app/services/market_monitor/`, `frontend/src/features/price-bulletin/`) | Yes (`ReliefWebRetriever`, `SeeristRetriever` via `app/shared/context/retrievers.py` & `news.py`) | **Legacy Hyperion alert**: `app/shared/context/retrievers.py` `SeeristRetriever` still calls legacy Hyperion `GET https://app.seerist.com/hyperionapi/v1/wod` (`x-api-key`, `aoiId`, `url=""`) instead of Seerist v2! `ReliefWebRetriever` omits `date.original` and hardcodes `source="ReliefWeb"`. `live_document_sections` registers downloadable `.json`/`.txt` full-body artifacts and emits 320-char `excerpt`s in `live_outputs`. `router.py` leaks `retriever_traces` in `status` metadata; `service.py` leaves `documents` and `retriever_traces` in stored `result`. `document_references` exposes `doc_id` (`seerist_<id>`) and dumps uncited sources. | Migrate shared `SeeristRetriever` to Seerist v2; parse ReliefWeb `source` & `date.original`; strip `excerpt` & document artifacts from `live_outputs`; allowlist `/artifacts/{run_id}/{artifact_id}`; sanitize `status`/`result`/`document_references`/`events`; filter & format `References` in preview and DOCX. |
| **Shared Context, Runs & Documents** (`app/shared/context/`, `app/shared/runs/`, `app/shared/documents/`) | Yes (shared by MFI HITL & Market Monitor) | `Article` lacks `source` and `url_generated`; `material_key` prioritizes `url` over `content`; `live_outputs.py` creates downloadable text/JSON blobs for context docs; `rich_text/docx.py` prints `Source ID: <uuid>`; `documents/docx.py` prints `[doc_id] source (date) title` with plain unlinked URL. | Update shared normalization, URL builders, content-first `material_key`, sanitized live-document items, and unified reference formatting across both DOCX renderers. |
| **Price Cache** (`app/services/price_cache/`) | No (WFP DataBridges numeric series only) | None. | No changes required. |
| **Seasonal Outlook** (`app/services/seasonal_outlook/`, `frontend/src/features/seasonal-outlook/`) | No (analyst-uploaded map images & notes only) | None (`api.py` `_public()` already strips internal `gs://` `uri` fields). | No changes required; user uploads remain intact. |

---

### 2.2 Complete Endpoint, Stream, Exporter & Indirect Leakage Inventory

#### A. MFI HITL HTTP Endpoints (`/api/v1/mfi` & `/api/v1/proof`)

| Method & Path | Current Response Model | Current Leakage / Violation | Target Disposition |
| :--- | :--- | :--- | :--- |
| `GET /sessions/{session_id}/articles` | `ArticleList` | Exposes `SourceRecord` (`article` `ArtifactRef`, `provider_document_id`, `retrieved_at`, `quality`, `quality_limitations`, `material_key`). | **Remove route (`404`)**; delete `ArticleList` from OpenAPI. |
| `GET /sessions/{session_id}/articles/{source_id}` | `ArticleDetail` | Directly returns decoded UTF-8 `content` (full Seerist/ReliefWeb text), `SourceRecord`, and `duplicate_source_ids`. | **Remove route (`404`)**; delete `ArticleDetail` from OpenAPI. |
| `GET /sessions/{session_id}/sources` | `SourceState` | `outcomes[].sources` exposes full `SourceRecord`; `outcomes[].configuration` exposes provider query settings & endpoint metadata. | Return sanitized `PublicSourceState` (`outcomes: tuple[PublicSourceOutcome, ...]`, `sources: tuple[PublicSource, ...]`, no `configuration`). |
| `GET /sessions/{session_id}/evidence` | `EvidenceManifest` | Exposes `source_outcomes` (`SourceRecord` + `configuration`), `findings` (`ContextFinding` with verbatim `supporting_passages[].quote`), `context_analysis` `ArtifactRef`, and `preparation_artifacts` (which includes every `source.article` `ArtifactRef`!). | Return sanitized `PublicEvidenceManifest` (`source_outcomes: tuple[PublicSourceOutcome, ...]`, enriched `citations: tuple[SourceCitation, ...]`; omit `findings`, `context_analysis`, `preparation_artifacts`). |
| `GET /sessions/{session_id}/evidence/relevance` | `RelevanceView` | `RelevanceMapping` includes `finding_ids` and `artifact_ids` (`profile` ref). | Return sanitized `PublicRelevanceView` (`unit_id`, `source_ids`, `figure_ids`, and only allowlisted visual/numerical `artifact_ids`). |
| `GET /sessions/{session_id}/context` | `ContextStatus` | Exposes `plan` `ArtifactRef`, `result` `ArtifactRef`, and `result_summary` (`ContextResult` containing `configuration` and `findings` with `supporting_passages`). | Return sanitized `PublicContextStatus` (`session_id`, `revision`, `status`, `failure_code` only). |
| `GET /sessions/{session_id}/operations` & `/operations/{operation_id}` | `SessionOperations` / `Operation` | Exposes `input_artifacts`, `output_artifacts` (LLM response artifact refs), `ownership_token`, `model_call_ids`. | Return sanitized `PublicSessionOperations` / `PublicOperation` (omit `input_artifacts`, `output_artifacts`, `ownership_token`, `model_call_ids`). |
| `GET /sessions/{session_id}` & `GET /sessions` | `ReportSession` / `SessionList` | `session.limitations` includes per-article `<Title>: Provider summary only...` / `<Title>: No usable article body returned` strings from `workspace.integrated_context`. | Keep `ReportSession` schema; stop appending per-article `quality_limitations` to user-facing `limitations` in `workspace.integrated_context`. |
| `GET /sessions/{session_id}/reports` & `/reports/{snapshot_id}` | `ReportStatus` / `ReportPreview` | `citations` and `ReportReference` blocks include uncited retrieved sources; `active_operation`/`retry_operations` expose raw `Operation`; `ReportReference` lacks `source`/`published_date`/`provider`. | Filter `ReportInputs.citations`, `ReportSnapshot.citations`, and `ReportReference` blocks to **inline-cited `source_id`s only**; project `PublicOperation` and sanitized `PublicReportInputs` / `PublicReportSnapshot`. |
| `GET /sessions/{session_id}/exports/{export_id}/download` | Binary `.docx` | `report_docx.py` prints `\nSource ID: <uuid>` and omits `source` + `(YYYY / YYYY-MM-DD)` on references; includes uncited references. | Render only inline-cited references as `[label] title — source (YYYY \| YYYY-MM-DD)` + clickable `url`; remove `Source ID` line. |
| `GET /sessions/{session_id}/artifacts/{artifact_id}` | Binary artifact | Serves **any** artifact published in `"artifacts"` collection—including `source.article` (`text/plain` Seerist/ReliefWeb full text!), `draft_packages.request` & `draft_calls.request` JSON (containing `untrusted_article_text`!), and `draft_calls.response` JSON! | Enforce **strict session-scoped allowlist** (ready chart `image`, ready chart `input_data`, `numerical_tables` CSV/JSON, and verified `report_exports` DOCX). Return **`404`** for all other artifacts. |
| `POST /proof/round-trip` & `POST /proof/docx` | `ProofResult` / Binary `.docx` | `rich_text/docx.py` prints `\nSource ID: <uuid>` and lacks `source` + date formatting. | Update `SourceCitation` & `rich_text/docx.py` to render `[label] title — source (YYYY \| YYYY-MM-DD)` + clickable `url` and omit `Source ID`. |

#### B. Market Monitor HTTP Endpoints, Live Streams & Exporters (`/market-monitor`)

| Surface | File(s) | Current Leakage / Violation | Target Disposition |
| :--- | :--- | :--- | :--- |
| `GET /market-monitor/status/{run_id}` (`metadata.live_outputs`) | `router.py`, `news.py`, `live_outputs.py` | `create_document_previews_with_artifacts` registers `.json` & `.txt` full-body run artifacts and emits `excerpt` (320 chars of body), `doc_id` (`seerist_<id>`), `download_json_path`, and `download_text_path`. | Replace with `build_public_document_items`: register **zero** document artifacts; emit only `{source_id, label, provider, title, source, published_date, url}`. |
| `GET /market-monitor/status/{run_id}` (`metadata.retriever_traces`) | `router.py` (L351–355) | Copies `retriever_traces` (`queries`, `request_url`, `aoi_id`, `samples` with `doc_id`) into public `run.metadata`. | Do **not** copy `retriever_traces` into `run.metadata` (keep high-level `news_counts` and user-facing `warnings` only). |
| `POST /market-monitor/generate` & `GET /market-monitor/result/{run_id}` | `service.py`, `router.py`, `schemas.py` | `service.py` pops `seerist_documents` and `reliefweb_documents` but leaves `documents` (full text) and `retriever_traces` in persisted `run.result`; `document_references` exposes `doc_id` (`rw_*` / `seerist_*`) and lacks `source_id`, `label`, `provider`, `published_date`; `events[].source_ids` exposes `seerist_<id>`. | Pop `documents` and `retriever_traces` before persisting `run.result`; use opaque `source_id` + `label` (`S1..Sn`) in `document_references` and `events[].source_ids`; sanitize `document_references` to Allowed Public Source Payload. |
| `GET /market-monitor/artifacts/{run_id}/{artifact_id}` | `router.py` (L611–621) | Serves any artifact attached to `run_id` without checking artifact category. | Allowlist **only** quantitative table artifacts (`databridges` price-data CSV/JSON); return **`404`** for any other artifact. |
| Final Report `References` (`report_blocks.py`, `narrative_drafter.py`, `documents/docx.py`) | `report_blocks.py`, `narrative_drafter.py`, `shared/documents/docx.py` | Dumps all retrieved `document_references` even when uncited; formats as `[doc_id] source (YYYY-MM-DD) title` with unlinked URL paragraph. | Include **only** references cited inline (`[S#]`) in final report prose; format as `[label] title — source (YYYY \| YYYY-MM-DD)` + clickable hyperlink `url` in both `ReportBlocksViewer` and `render_docx`. |

#### C. Frontend Views Across `VAM-UNIFIED-APP`

| File | Current Behavior | Target Behavior |
| :--- | :--- | :--- |
| `frontend/src/features/mfi-drafter/EvidencePanel.tsx` | Renders 3 tabs (`Charts and values`, `Articles`, `Context findings`); fetches `GET .../articles/{id}` on source/citation click; displays full `article.content`, `retrieved_at`, `quality`, `quality_limitations`, and verbatim `supporting_passages[].quote`. | Render 2 tabs (`Charts and values`, `Sources`); remove `Context findings` tab and `/articles/{id}` fetch; render source cards with `[label] title`, `source · YYYY` (ReliefWeb) or `source · YYYY-MM-DD` (Seerist), and clickable `Open source` link; clicking inline `[S1]` switches to `Sources` tab, scrolls/focuses and highlights the matching card & link. |
| `frontend/src/features/mfi-drafter/ReportPanel.tsx` | Renders `[label] title`, `url`, and `<small>Source ID: {source_id}</small>`. | Render `[label] title — source (YYYY \| YYYY-MM-DD)` + clickable `url`; remove `Source ID` line. |
| `frontend/src/features/mfi-drafter/EditorProof.tsx` | Displays `<p className="source-id">{source.source_id}</p>`. | Display `[label] · title`, `source · YYYY \| YYYY-MM-DD`, and `Open original source`; remove raw `source_id` display. |
| `frontend/src/shared-ui/LiveOutputsPanel.tsx` | Renders `doc.doc_id`, `doc.excerpt`, `Download JSON`, and `Download TXT` buttons. | Render `[label] title` (or `title`), `source · YYYY` (ReliefWeb) or `source · YYYY-MM-DD` (Seerist), and clickable `Open source` link (`doc.url`); remove excerpts, `doc_id`, and download buttons for document sections. |
| `frontend/src/shared-ui/ReportBlocksViewer.tsx` | Renders `title (source, date)` without `[label]` or year-vs-date distinction. | Render `[label] title — source (YYYY \| YYYY-MM-DD)` followed by clickable `url`. |

---

## 3. Architecture & Trust-Boundary Data Flow

```mermaid
flowchart LR
    subgraph External["External APIs"]
        RW["ReliefWeb API v2<br/>api.reliefweb.int/v2/reports"]
        SR["Seerist Content API v2<br/>api.platform.seerist.com/content/analysis/search"]
    end

    subgraph Trusted["Backend Server-Side Trusted Zone (Never Exposed to Browser)"]
        RET["Retrievers & Normalization<br/>- Parse ReliefWeb fields.source & date.original<br/>- Synthesize https://app.seerist.com/content/{id}<br/>- Map Seerist / &lt;provider&gt;<br/>- Content-first material_key dedup"]
        STORE["Internal Persistence & ArtifactStore<br/>- Immutable article text/plain blobs<br/>- SourceRecord (quality, material_key, article ref)<br/>- DraftInput / ModelRequest JSON (untrusted_article_text)<br/>- Market Monitor state['documents'] & retriever_traces"]
        LLM["Internal LLM Workflows<br/>- MFI draft_unit / rewrite_unit<br/>- Market Monitor event_mapper / trend / drafters"]
    end

    subgraph Gate["Sanitization & Allowlist Boundary"]
        PROJ["Public Wire Projectors<br/>Allowed Public Source Payload ONLY:<br/>source_id, label, provider, title,<br/>source, published_date, url"]
        ALLOW["Artifact Download Allowlist<br/>200 OK: chart PNG, chart input JSON,<br/>numerical CSV/JSON tables, report DOCX<br/>404 Not Found: articles, LLM requests/responses"]
        CITE["Inline Citation Filter<br/>References include ONLY<br/>inline-cited [S#] sources"]
    end

    subgraph Public["Frontend UI & Exported Reports"]
        WS["Workspace / Live Run Views<br/>All retrieved sources:<br/>[S#] Title · Source · YYYY or YYYY-MM-DD<br/>+ Open source link"]
        REP["Final Report Preview & DOCX<br/>Cited References only:<br/>[S#] Title — Source (YYYY or YYYY-MM-DD)<br/>https://..."]
    end

    RW --> RET
    SR --> RET
    RET --> STORE
    STORE --> LLM
    LLM --> STORE
    STORE --> PROJ
    STORE --> ALLOW
    STORE --> CITE
    PROJ --> WS
    CITE --> REP
    ALLOW --> WS
    ALLOW --> REP
```

---

## 4. Exact Retriever, URL, Label, and Deduplication Rules

### 4.1 ReliefWeb (`https://api.reliefweb.int/v2/reports`)
Applied identically in both `app/shared/context/articles/retrievers.py` (MFI HITL) and `app/shared/context/retrievers.py` (Market Monitor):

1. **Requested fields**:
   ```json
   {"include": ["title", "url", "source", "date.created", "date.original", "body"]}
   ```
2. **Publisher string (`source`)**:
   - Parse `fields.get("source")` (ReliefWeb v2 array of organization objects `{name, shortname, ...}`):
     - For each dict entry, extract `plain(entry.get("name")) or plain(entry.get("shortname"))`.
     - Deduplicate non-empty names in appearance order and join with `", "` (e.g., `"WFP, FAO"` or `"OCHA"`).
     - Fallback to `"ReliefWeb"` when `fields["source"]` is absent or yields no non-empty name.
3. **Publication date (`published_date`)**:
   - Resolve `dates.get("original") or dates.get("created") or fields.get("date.original") or fields.get("date.created")`, normalized to ISO `YYYY-MM-DD` (or `None` if absent/unparseable).
4. **Display formatting**:
   - Formatted as **4-digit year (`YYYY`, i.e., `published_date[:4]`)** in UI source cards and report/DOCX `References` (omitted cleanly if `published_date` is `null`).
5. **Body retention**:
   - `plain(fields.get("body"))` is retained strictly server-side (`ArtifactStore` in MFI HITL; transient graph state in Market Monitor).

### 4.2 Seerist (`https://api.platform.seerist.com/content/analysis/search`)
1. **Migration of Shared / Market Monitor `SeeristRetriever` (`app/shared/context/retrievers.py`)**:
   - Replace legacy Hyperion (`GET https://app.seerist.com/hyperionapi/v1/wod` with `x-api-key` and `aoiId`) with **Seerist Content Search v2**:
     - Endpoint: `POST https://api.platform.seerist.com/content/analysis/search`
     - Query params: `format=full`, `page=<1-based>`, `perPage=<bounded>`, `sortBy=publishedAt`, `sortOrder=desc`
     - Headers: `Authorization: Bearer <SEERIST_API_KEY>`
     - Body:
       ```json
       {
         "locations": {"countries": ["<ISO2>"]},
         "publishedAt": {
           "from": "<YYYY-MM-DD>T00:00:00.000Z",
           "to": "<YYYY-MM-DD>T23:59:59.999Z"
         },
         "keywords": "\"market\" \"prices\" ...",
         "keywordOperator": "OR"
       }
       ```
       *(When a query's term tuple/string is empty, omit `keywords` and `keywordOperator`.)*
     - Preserve country mapping (`ISO3_TO_ISO2`, `"Gaza Strip" -> "PS"`, `"West Bank"` unmapped graceful skip) and Market Monitor's non-fatal trace/fallback contract (`fetch`, `fetch_batch`, `last_trace`).
2. **Web-App Deep Link Construction (`url`)**:
   - In `@seerist/public-api` v4.50.2, `AnalysisContent` has no top-level `url` (`row["sources"][].url` are cited third-party news links and **must never** be used as the Seerist document URL).
   - Shared helper `seerist_content_url(document_id: str) -> str` in `app/shared/context/articles/models.py`:
     ```python
     def seerist_content_url(document_id: str) -> str:
         encoded = urllib.parse.quote(str(document_id).strip(), safe="-")
         if not encoded:
             raise ValueError("Missing Seerist document identity")
         return f"https://app.seerist.com/content/{encoded}"
     ```
   - Resolution rule: `explicit_url = safe_url(row.get("url"))`; if `explicit_url` is present, use `explicit_url` with `url_generated=False`; otherwise construct `seerist_content_url(identity)` with `url_generated=True`.
3. **Platform / Partner Label (`source`)**:
   - Shared helper `seerist_source_label(provider_value: Any) -> str`:
     - Extract `name = plain(provider_value)`.
     - If `not name` or `name.casefold() == "seerist"`, return `"Seerist"`.
     - If `name.casefold().startswith("seerist /")`, normalize spacing and return `"Seerist / " + name.split("/", 1)[1].strip()`.
     - Otherwise return `f"Seerist / {name}"` (e.g., `"Seerist / Control Risks"`).
4. **Publication Date (`published_date`)**:
   - Parse `row.get("publishedAt")` to ISO `YYYY-MM-DD` (`None` if absent).
   - Display formatting: formatted as **full date (`YYYY-MM-DD`)** in UI source cards and report/DOCX `References`.
5. **Internal Deduplication (`material_key`)**:
   - Generated `https://app.seerist.com/content/{id}` URLs are per-record platform permalinks and **must never** override content-hash deduplication.
   - Updated `Article` (`app/shared/context/articles/models.py`):
     ```python
     @dataclass(frozen=True)
     class Article:
         document_id: str
         title: str
         content: str = ""
         url: str | None = None
         published_date: date | None = None
         event_start: date | None = None
         event_end: date | None = None
         content_kind: str = "body"
         source: str = ""
         url_generated: bool = False

         @property
         def canonical_url(self) -> str | None:
             if not self.url or self.url_generated:
                 return None
             parsed = urlsplit(self.url)
             return urlunsplit((parsed.scheme.lower(), parsed.netloc.lower(), parsed.path, parsed.query, ""))

         @property
         def material_key(self) -> str:
             if self.content:
                 key = "text:" + self.content
             elif self.canonical_url:
                 key = self.canonical_url
             else:
                 key = "metadata:" + self.document_id
             return hashlib.sha256(key.encode("utf-8")).hexdigest()
     ```
   - `deduplicate(articles)` drops any subsequent record matching an already-seen `document_id`, `material_key`, or non-null `canonical_url`.
   - Two Seerist records with different IDs and identical bodies—or a report syndicated across ReliefWeb and Seerist with identical normalized text—produce the **exact same `material_key = sha256("text:" + content)`**, preserving duplicate-material awareness inside LLM drafting prompts.
   - `gather_context` (`app/shared/context/news.py`) applies the same content-hash + canonical non-generated URL deduplication across ReliefWeb and Seerist documents.

---

## 5. Exact Wire Schemas (Before vs. After) & Boundary Rules

### 5.1 Canonical Allowed Public Source Payload
Every source object or citation crossing any HTTP endpoint to the frontend contains **at most** the following fields (plus `schema_version: "1"` where MFI `Record` models apply):

```json
{
  "source_id": "10000000-0000-4000-8000-000000000001",
  "label": "S1",
  "provider": "seerist",
  "title": "East Africa Supply Corridor Disruptions",
  "source": "Seerist / Control Risks",
  "published_date": "2026-01-12",
  "url": "https://app.seerist.com/content/8f9c2d10-4b3a-4e2d-9a1c-0123456789ab"
}
```

| Field | Type | Presence | Notes |
| :--- | :--- | :--- | :--- |
| `source_id` | `UUID` | Always | Opaque session/run-scoped UUID5; never embeds raw `provider_document_id`. |
| `label` | `string \| null` (`^S[1-9][0-9]*$`) | Assigned (`"S1"`, `"S2"`, ...) | Present on all frozen citations, Market Monitor sources, and pre-freeze retrieved MFI sources. |
| `provider` | `"reliefweb" \| "seerist"` | Always | Drives `YYYY` (ReliefWeb) vs. `YYYY-MM-DD` (Seerist) date formatting. |
| `title` | `string` | Always | Plain-text normalized document title (`1..1000` chars). |
| `source` | `string` | Always | Publisher org(s) for ReliefWeb; `"Seerist"` or `"Seerist / <provider>"` for Seerist. |
| `published_date` | `YYYY-MM-DD \| null` | Nullable | ISO date when known; `null` when absent. |
| `url` | `https://... \| null` | Nullable | Validated HTTP(S) link (`https://app.seerist.com/content/{id}` for Seerist v2). |

---

### 5.2 MFI HITL Wire Contract Changes (`/api/v1/mfi` & `/api/v1/proof`)

#### 1. Removed Endpoints (`404 Not Found`)
- `GET /api/v1/mfi/sessions/{session_id}/articles` — **Removed**
- `GET /api/v1/mfi/sessions/{session_id}/articles/{source_id}` — **Removed**

#### 2. `SourceCitation` (`app/shared/documents/rich_text/schema.py`)
Used by `ProofRequest`, `PublicEvidenceManifest.citations`, `PublicReportInputs.citations`, `PublicReportSnapshot.citations`, and `ReportReference.source`:
- **Before**:
  `{ schema_version, source_id, label, title, url }`
- **After**:
  `{ schema_version, source_id, label, provider, title, source, published_date, url }`
  *(Note: Internal LLM prompt assembly in `drafting.py` projects `PromptSourceCitation` `{schema_version, source_id, label, title, url}` and `PromptSourceRecord` when serializing `DraftInput` into `ModelRequest.input_text` so all 40 locked prompt-baseline hashes in `contracts/prompt-baseline-4b-v1.json` and `contracts/refactor-baseline-v1.json["requests"]` remain 100% unchanged.)*

#### 3. `GET /api/v1/mfi/sessions/{session_id}/sources` (`PublicSourceState`)
- **Before (`SourceState`)**:
  - `outcomes[]` contained `request_scope`, `attempt_id`, `configuration` (endpoint, pagination, query policy), and `sources: SourceRecord[]` (`provider_document_id`, `retrieved_at`, `event_period`, `quality`, `article: ArtifactRef`, `material_key`, `quality_limitations`).
- **After (`PublicSourceState`)**:
  ```python
  class PublicSource(Record):
      source_id: UUID
      label: str | None = Field(default=None, pattern=r"^S[1-9][0-9]*$")
      provider: Literal["seerist", "reliefweb"]
      title: Nonempty
      source: Nonempty
      published_date: date | None = None
      url: SafeUrl | None = None

  class PublicSourceOutcome(Record):
      outcome_id: UUID
      revision: RevisionNumber
      provider: Literal["seerist", "reliefweb"]
      status: Literal["succeeded", "no_results", "failed"]
      attempt: int = Field(ge=1)
      completed_at: AwareDatetime
      sources: tuple[PublicSource, ...] = ()
      diagnostic_code: str | None = None

  class PublicSourceState(Record):
      session_id: UUID
      revision: RevisionNumber = 0
      outcomes: tuple[PublicSourceOutcome, ...] = ()
      acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
      retry_providers: tuple[str, ...] = ()
      resume_operation_id: UUID | None = None
      decision: str | None = None
      assessment_only: bool = False
  ```

#### 4. `GET /api/v1/mfi/sessions/{session_id}/evidence` (`PublicEvidenceManifest`)
- **Before (`EvidenceManifest`)**:
  Exposed internal `source_outcomes: SourceOutcome[]`, `findings: ContextFinding[]` (with `supporting_passages[].quote`), `context_analysis: ArtifactRef | None`, and `preparation_artifacts: ArtifactRef[]` (containing `source.article` refs).
- **After (`PublicEvidenceManifest`)**:
  ```python
  class PublicRelevanceMapping(Record):
      unit_id: UUID
      source_ids: tuple[UUID, ...] = ()
      figure_ids: tuple[str, ...] = ()
      artifact_ids: tuple[UUID, ...] = ()  # Allowlisted figure/table artifact IDs only

  class PublicEvidenceManifest(Record):
      evidence_version_id: UUID
      session_id: UUID
      created_at: AwareDatetime
      input_sha256: Sha256
      analytical_version: Nonempty
      source_outcomes: tuple[PublicSourceOutcome, ...]
      figures: tuple[FigureEvidence, ...] = ()
      numerical_tables: tuple[ArtifactRef, ...] = ()
      relevance: tuple[PublicRelevanceMapping, ...] = ()
      preparation: PreparationChecks
      acknowledged_failures: tuple[AcknowledgedFailure, ...] = ()
      citations: tuple[SourceCitation, ...] = ()
      limitations: tuple[str, ...] = ()
      context_policy: Literal["preanalysis-v1", "integrated-drafting-v1"] = "integrated-drafting-v1"
      unit_plan: tuple[ReviewUnit, ...] = ()
  ```

#### 5. `GET /api/v1/mfi/sessions/{session_id}/evidence/relevance` (`PublicRelevanceView`)
- **Before**: `mappings: tuple[RelevanceMapping, ...]` (included `finding_ids` and non-allowlisted `profile` `artifact_id`).
- **After**: `mappings: tuple[PublicRelevanceMapping, ...]` (omits `finding_ids`; `artifact_ids` restricted to allowlisted numerical tables and ready figure image/input_data artifacts).

#### 6. `GET /api/v1/mfi/sessions/{session_id}/context` (`PublicContextStatus`)
- **Before (`ContextStatus`)**: Included `plan: ArtifactRef | None`, `result: ArtifactRef | None`, `completed_batch_ids`, `result_summary: ContextResult | None` (containing `configuration` and `findings` with verbatim quotes).
- **After (`PublicContextStatus`)**:
  ```python
  class PublicContextStatus(Record):
      session_id: UUID
      revision: RevisionNumber = 0
      status: Literal[
          "pending", "running", "succeeded", "limited", "failed", "unavailable", "integrated_drafting"
      ] = "pending"
      failure_code: str | None = None
  ```

#### 7. `GET /api/v1/mfi/sessions/{session_id}/operations` & `/operations/{operation_id}` (`PublicOperation`)
- **Before (`Operation`)**: Included `input_artifacts: tuple[ArtifactRef, ...]`, `output_artifacts: tuple[ArtifactRef, ...]`, `ownership_token`, `model_call_ids`.
- **After (`PublicOperation`)**: Retains lifecycle, revision, retry lineage, snapshot/unit pointers, and sanitized `failure_class` / `failure_diagnostic`; **omits** `input_artifacts`, `output_artifacts`, `ownership_token`, and `model_call_ids`. Also used for `active_operation` and `retry_operations` on `PublicReportStatus`.

#### 8. `GET /api/v1/mfi/sessions/{session_id}/preparation` (`PublicAnalyticalPreparation`)
- **Before (`AnalyticalPreparation`)**: Exposed internal `loaded_input`, `profile`, `figure_jobs`, `selected_units`, `annex`, `annex_coverage`, and `figures[].metadata` `ArtifactRef`s alongside user-facing `figures` (`image`, `input_data`) and `numerical_tables`.
- **After (`PublicAnalyticalPreparation`)**: Keeps `session_id`, `revision`, `input_sha256`, `status`, `analysis`, `numerical_tables`, `figures` (with `image`, `input_data`, `dimension_ids`, `market_keys`, `unit_ids`, `units`, `coverage`, `reason`—omitting internal `metadata` `ArtifactRef`), `diagnostics`, `retrieval`, `context_analysis`, `frozen_evidence_ready`, `graph_namespace`.

#### 9. Limitation Notes Sanitization (`app/services/mfi_drafter/workspace.py`)
- **Before**: `integrated_context` appended `f"{article.title}: {item}"` for every entry in `article.quality_limitations` (e.g., `"<Seerist Title>: Provider summary only; full article body unavailable"`).
- **After**: Per-article extraction diagnostics are **never** added to `PreparedContext.limitations`, `EvidenceManifest.limitations`, `ReportSession.limitations`, or assembled `ReportDocument` notes. Only high-level provider outcomes (`"<provider>: <diagnostic_code>; continued by analyst decision"`) and session-level `"No usable article text; draft from assessment evidence only"` are emitted.

---

### 5.3 Market Monitor Wire Contract Changes (`/market-monitor`)

1. **Public Source Object (`DocumentReference`)**:
   Used in `GenerateReportOutput.document_references`, `ReportBlock(type="references").references`, and `metadata.live_outputs["seerist" | "reliefweb"].documents`:
   ```python
   class PublicSourceReference(BaseModel):
       source_id: UUID
       label: str  # "S1", "S2", ...
       provider: Literal["reliefweb", "seerist"]
       title: str
       source: str
       published_date: Optional[str] = None  # "YYYY-MM-DD" or None
       url: Optional[str] = None
   ```
2. **Live Outputs (`GET /market-monitor/status/{run_id}`)**:
   - `metadata.live_outputs["seerist"]` and `metadata.live_outputs["reliefweb"]` emit `documents: list[PublicSourceReference]` — **no `excerpt`, no `doc_id`, no `download_json_path`, no `download_text_path`, and zero registered run artifacts for documents**.
   - `metadata` no longer includes `retriever_traces`.
3. **Completed Run Result (`POST /market-monitor/generate` & `GET /market-monitor/result/{run_id}`)**:
   - `service.py` pops `"databridges_rows"`, `"seerist_documents"`, `"reliefweb_documents"`, `"documents"`, and `"retriever_traces"` before returning and before `set_run_completed`.
   - `events[].source_ids` uses assigned citation labels (`["S1"]`) rather than raw `seerist_<provider_id>` / `rw_<provider_id>` strings.
   - `document_references` contains sanitized `PublicSourceReference` dicts for all retrieved run sources (matching workspace visibility), while `ReportBlock(type="references")` and `report_draft_sections["REFERENCES"]` include **only inline-cited sources** (see §5.5).

---

### 5.4 Artifact Download Endpoint Allowlists

1. **MFI HITL (`GET /api/v1/mfi/sessions/{session_id}/artifacts/{artifact_id}`)**:
   `service.get_artifact(session_id, artifact_id, deps)` computes the session's explicit allowlist of user-facing visual/numerical `artifact_id`s from domain authority:
   - `f.image.artifact_id` and `f.input_data.artifact_id` for ready figures in `preparation` (`AnalyticalPreparation.figures`) and, when frozen, `evidence` (`EvidenceManifest.figures`).
   - `t.artifact.artifact_id` for downloadable numerical tables in `preparation` (`AnalyticalPreparation.numerical_tables`) and `evidence` (`EvidenceManifest.numerical_tables`).
   - `e.artifact.artifact_id` for verified DOCX report exports in `report_exports` belonging to `session_id`.
   - **Everything else returns `404` (`record_not_found`)**, including:
     - Stored `source.article` `text/plain` blobs (both accepted and recoverable partial-page blobs)
     - Persisted `draft_packages` and `draft_calls` `ModelRequest` JSON blobs (which embed `untrusted_article_text`)
     - Persisted `draft_calls` / `draft_candidates` LLM response JSON blobs
     - Legacy `context_plans`, `context_results`, `context_calls` blobs
     - Internal `profile`, `annex`, `figure_jobs`, `selected_units`, `figure.metadata`, `report_blocks`, `revisions.document_artifact`, `review_actions.submitted_artifact`
   - *(Note: Internal calls to `publish_artifact` for `ArtifactScope` transaction pre-verification in PostgreSQL remain intact internally; the allowlist is enforced strictly at `service.get_artifact`.)*

2. **Market Monitor (`GET /market-monitor/artifacts/{run_id}/{artifact_id}`)**:
   - Explicitly allowlists only quantitative table artifacts (`mime_type in {"text/csv", "application/json"}` whose `file_name` starts with `market-monitor-price-data-`).
   - Any other artifact ID (including any hypothetical or legacy document `.txt`/`.json` artifact) returns **`404`**.

---

### 5.5 Citation & `References` Inclusion and Formatting Rules

1. **Workspace / Evidence Panel / Live Run Views (All Retrieved Sources)**:
   - **MFI HITL `EvidencePanel.tsx` (`Sources` tab)**:
     - Shows all retrieved sources (filtered by active section's `mapping.source_ids` when `All evidence` is unchecked, or all session sources when `All evidence` is checked).
     - Displays:
       - Heading/title: `[label] title` (or `title` if unfrozen without label, though `PublicSourceState` deterministically assigns `S1..Sn` in provider/source order matching freeze order).
       - Metadata line: `{source} · {YYYY}` when `provider === "reliefweb"` and `published_date` is present; `{source} · {YYYY-MM-DD}` when `provider === "seerist"` and `published_date` is present; `{source}` when `published_date` is `null`.
       - External link: `<a href={url} target="_blank" rel="noopener noreferrer">Open source</a>` when `url` is non-null.
     - Clicking `[S1]` in `SectionEditor` sets `selectedSource`, switches `EvidencePanel` to the `Sources` tab, scrolls/focuses the matching source card (`data-source-card={source_id}`), applies an active visual highlight class, and focuses its external link (`Open source`) — **making zero `/articles/{id}` network requests**.
     - The obsolete `"Context findings"` tab is removed completely.
   - **Market Monitor `LiveOutputsPanel.tsx`**:
     - Shows all retrieved Seerist and ReliefWeb sources in their respective live-output sections as clean cards displaying `[label] title`, `{source} · {YYYY}` (ReliefWeb) or `{source} · {YYYY-MM-DD}` (Seerist), and clickable `Open source` link (`url`), with **no excerpts and no JSON/TXT download buttons**.

2. **Final Assembled Report Preview & DOCX `References` Section (Inline-Cited Sources Only)**:
   - **Inclusion rule**: Only sources **actually cited inline** in the final/confirmed report text are included in `References` (and in `ReportSnapshot.citations` / `ReportInputs.citations`). If zero sources are cited inline, the `References` heading and section are omitted cleanly.
   - **Label stability rule (MFI HITL) — Stable Frozen Labels (`S#`)**:
     - During HITL review, the analyst reviews, edits, and explicitly confirms sections containing inline `[S#]` citation atoms (e.g., `[S2]`, `[S4]`) bound to `EvidenceManifest.citations`.
     - At report assembly (`assemble_report.py`), `cited_ids` is computed as the union of `codec.source_ids(document)` across all confirmed units in document order.
     - `ReportInputs.citations`, `ReportSnapshot.citations`, and `ReportReference` blocks retain the subset `[c for c in evidence.citations if c.source_id in cited_ids]` **preserving their frozen labels (`S2`, `S4`) without renumbering**.
     - *Rationale*: Renumbering `[S4] -> [S1]` post-confirmation would cause the assembled report to display different `[S#]` labels than the confirmed HITL sections and workspace `Sources` panel, and would break analyst cross-referencing when reopening a section. Frozen `S#` labels keep inline `[S#]` links, HTML `#report-source-<source_id>` anchors, DOCX `source_<source_id.hex>` bookmarks, and HITL section editors 100% consistent.
   - **Market Monitor inline citation matching**:
     - `narrative_drafter.py` and `build_market_monitor_report_blocks` scan all rendered narrative and module sections (`HIGHLIGHTS`, `MARKET_OVERVIEW`, `COMMODITY_ANALYSIS`, `REGIONAL_HIGHLIGHTS`, and `module_sections`) for inline `\[(?P<label>S[1-9][0-9]*)\]` tokens and retain only matching references in `sections["REFERENCES"]` and `ReportBlock(type="references")`.
     - *(Note: Market Monitor's localized prompt templates in `prompt_templates/{en,fr,es}/*.txt` are hash-locked by `manifest.json` and currently synthesize contextual events without emitting `[S#]` tokens in prose; consequently, uncited retrieved documents are never dumped into `References`, while remaining accessible in the run's `LiveOutputsPanel` and `document_references` metadata.)*
   - **Reference Display Format (Web Preview & DOCX across MFI HITL, Editor Proof, and Market Monitor)**:
     - Reference line:
       - With date: `[{label}] {title} — {source} ({YYYY or YYYY-MM-DD})`
       - Without date (`published_date` is `null`): `[{label}] {title} — {source}`
       - Where date is `published_date[:4]` (`YYYY`) when `provider == "reliefweb"` and `published_date` (`YYYY-MM-DD`) when `provider == "seerist"`.
     - Followed on the next line (or link run) by the clickable hyperlink `url` (`<a href={url} target="_blank" rel="noopener noreferrer">{url}</a>` in HTML; Word external `w:hyperlink` relationship in `report_docx.py`, `rich_text/docx.py`, and `shared/documents/docx.py`).
     - **Never** render `Source ID: <uuid>` in any web preview or DOCX file.

---

## 6. Architecture Guardrails (`scripts/check_architecture.py`)

- `scripts/check_architecture.py` (`inspect_frontend`) already forbids `seerist.com`, `api.reliefweb.int`, and `SEERIST_*` secret names anywhere under `frontend/src/**/*.{ts,tsx,js}`.
- All `https://app.seerist.com/content/{id}` and ReliefWeb URLs are constructed and validated strictly on the backend and passed to the frontend exclusively as data in `url` fields.
- Date formatting in the frontend branches solely on `provider === "reliefweb" ? published_date.slice(0, 4) : published_date` (never inspecting URL hostnames for `seerist.com` or `reliefweb.int`).

---

## 7. Acceptance Criteria & Automated Security / Regression Test Matrix

| ID | Category | Test Target | Assertions |
| :--- | :--- | :--- | :--- |
| **AC-1** | ReliefWeb Retriever | `mfi_tests/core/test_sources.py`, `tests/test_seerist_retrieval.py` | Requests `["title", "url", "source", "date.created", "date.original", "body"]`; parses `fields["source"]` multi-org `{name, shortname}` into comma-joined `source` with `"ReliefWeb"` fallback; prefers `date.original` over `date.created`; retains `body` server-side only. |
| **AC-2** | Seerist v2 Retriever & Deep Link | `mfi_tests/core/test_seerist.py`, `tests/test_seerist_retrieval.py` | Both MFI and shared/Market Monitor retrievers call `POST https://api.platform.seerist.com/content/analysis/search` with Bearer auth; construct `https://app.seerist.com/content/{url_encoded_id}` when top-level `url` is absent; never use `row["sources"][].url`; map `provider` to `"Seerist"` or `"Seerist / <provider>"`; parse `publishedAt` to `YYYY-MM-DD`. |
| **AC-3** | Content-Hash Deduplication | `mfi_tests/core/test_seerist.py`, `mfi_tests/core/test_round03_edges.py`, `tests/test_seerist_retrieval.py` | Generated `https://app.seerist.com/content/{id}` URLs (`url_generated=True`) do not override `"text:" + content` hashing; duplicate bodies across distinct Seerist IDs or syndicated across ReliefWeb + Seerist produce identical `material_key`s internally for LLM prompts. |
| **AC-4** | MFI HITL End-to-End Leak Prevention | `mfi_tests/core/test_source_boundary_leaks.py` *(new)* | Seeds distinct sentinel strings (`SEERIST_SECRET_BODY_SENTINEL`, `SEERIST_SECRET_SUMMARY_SENTINEL`, `RELIEFWEB_BODY_SENTINEL`) and sweeps **every** read endpoint (`/sessions`, `/sessions/{id}`, `/preparation`, `/analysis`, `/figures`, `/sources`, `/evidence`, `/evidence/relevance`, `/context`, `/unit-plan`, `/units/{uid}`, `/operations`, `/operations/{oid}`, `/reports`, `/reports/{sid}`, `/exports/{eid}/download`) plus `/articles` (`404`), `/articles/{source_id}` (`404`), and `/artifacts/{id}` across every stored blob ID (asserting `200` only for chart PNGs, chart input JSONs, numerical CSV/JSON tables, and DOCX exports, and `404` for article blobs and LLM request/response JSON blobs). Verifies zero sentinel strings and zero forbidden keys (`article`, `provider_document_id`, `material_key`, `quality`, `quality_limitations`, `retrieved_at`, `event_period`, `supporting_passages`, `untrusted_article_text`, `Source ID:`) in any response or DOCX XML, while verifying `model.requests` still receives full `untrusted_article_text` and `material_key`. |
| **AC-5** | Market Monitor End-to-End Leak Prevention | `tests/test_live_async_visibility.py`, `tests/test_seerist_retrieval.py` | Verifies `/market-monitor/generate`, `/generate-async`, `/status/{run_id}`, `/result/{run_id}`, `/export-docx/{run_id}`, and `/artifacts/{run_id}/{artifact_id}` never expose Seerist/ReliefWeb body text, `excerpt`, `retriever_traces`, `doc_id`, or downloadable document `.json`/`.txt` artifacts (`404`), while `databridges` price-data CSV/JSON downloads remain `200`. |
| **AC-6** | Citations & `References` Filtering / Formatting | `mfi_tests/core/test_reports.py`, `mfi_tests/core/test_documents.py`, `tests/test_market_monitor_dispatcher_language.py` | Uncited retrieved sources are excluded from assembled report `References` and DOCX; inline-cited sources retain stable `[S#]` labels and working internal anchors/bookmarks; references format as `[S#] Title — Source (YYYY)` for ReliefWeb and `[S#] Title — Source (YYYY-MM-DD)` for Seerist with clickable external `url` and zero `Source ID:` text. |
| **AC-7** | Prompt, Contract & Architecture Gates | `scripts/check_architecture.py`, `scripts/export_contracts.py --check`, `scripts/build_contract_fixtures.py --check`, `scripts/check_refactor_baseline.py --check`, `mfi_tests/core/test_prompt_compatibility.py`, `npm run contracts:check`, `npm run typecheck`, `npm run lint`, `npm test` | Zero frontend provider URL hardcoding; OpenAPI & generated TypeScript types synchronized; all 40 LLM prompt baseline snapshots (`prompt-baseline-4b-v1.json`) and Market Monitor prompt manifest hashes (`assert_prompt_manifest_valid()`) pass unchanged. |
| **AC-8** | Frontend Workspace & Citation UX | `frontend/tests/client.test.ts`, `frontend/tests/price-bulletin.test.ts`, `frontend/tests/source-format.test.ts`, `frontend/tests/browser/workspace.spec.ts`, `frontend/tests/browser/full-review.spec.ts` | `Context findings` tab absent; `Sources` tab renders `[label] title`, `source · YYYY \| YYYY-MM-DD`, and `Open source`; clicking `[S1]` in editor highlights and focuses the source card without calling `/articles/*`; `LiveOutputsPanel` renders clean source metadata + link without excerpts or document download buttons. |

---

## 8. Implementation & Verification Results (Phase 4)

All specification requirements, contract synchronizations, architecture checks, and automated leak/regression suites have been implemented and verified on branch `main_hitl`:

| Verification Gate | Command | Result |
| :--- | :--- | :--- |
| **Architecture & Frontend Boundary** | `uv run --no-sync python scripts/check_architecture.py` | **Passed** (`Architecture boundaries passed` — zero forbidden service imports and zero hardcoded provider URLs/secrets in `frontend/src/`) |
| **OpenAPI Schema Sync** | `uv run --no-sync python scripts/export_contracts.py --check` | **Passed** (`OpenAPI matches the application and domain catalog`; `/articles` and `/articles/{source_id}` removed; public `Public*` response models exported) |
| **Shared Contract Fixtures** | `uv run --no-sync python scripts/build_contract_fixtures.py --check` | **Passed** (`Shared contract fixtures match`) |
| **MFI Prompt & Refactor Baseline** | `uv run --no-sync python scripts/check_refactor_baseline.py --check` | **Passed** (`Refactor baseline verified: 40 draft/repair requests, API anchors and persistent identities` — all 40 LLM prompt SHA-256 digests unchanged) |
| **VAM / Market Monitor / Seasonal Suite** | `uv run --no-sync python -m pytest tests -q` | **Passed** (`397 passed, 3 skipped, 0 failed` — includes Seerist v2 migration, ReliefWeb org/date parsing, live output sanitization, artifact allowlist, and Market Monitor localized DOCX reference tests) |
| **MFI HITL Core & End-to-End Leak Suite** | `uv run --no-sync python -m pytest mfi_tests/core -q` | **Passed** (`759 passed, 24 skipped, 0 failed` — includes `test_source_boundary_leaks.py` sweeping all HTTP routes, DOCX XML/relationships, and every `.blob` artifact on disk) |
| **MFI Access Suite** | `uv run --no-sync python -m pytest mfi_tests/access_tests -q` | **Passed** (`15 passed, 0 failed`) |
| **Frontend Contracts, Types, Lint & Format** | `npm run contracts:check && npm run typecheck && npm run lint && npm run format:check` | **Passed** (0 TypeScript errors, 0 ESLint issues, Prettier clean) |
| **Frontend Unit Tests & Production Build** | `npm test && npm run build` | **Passed** (`6 passed (6), 25 passed (25)` Vitest tests including `source-format.test.ts`; Vite production bundle built cleanly) |
