# Version 1 contract

`openapi-v1.json` is generated from the FastAPI application, including the complete
stored-record catalog. `frontend/src/api/generated.ts` is generated from that exact
file with openapi-typescript. Neither is edited by hand. `fixtures/` contains only
synthetic content shared by backend and frontend checks.

From the root:

```powershell
backend/.venv/Scripts/python scripts/export_contracts.py
```

Then from `frontend/`: `npm run contracts:generate`. Check drift with
`backend/.venv/Scripts/python scripts/export_contracts.py --check` from the root,
and `npm run contracts:check` from `frontend/`.

Run `backend/.venv/Scripts/python scripts/build_contract_fixtures.py` from the
root to regenerate the representative request/response JSON and its literal
TypeScript consumers. Append `--check` to detect drift. Pytest validates every
shared payload; `npm run typecheck` checks the same payloads with generated types.

## HTTP semantics

Production routes under `/api/v1/mfi` declare implementation status individually.
Round 2 implements `validateCsv`, `createSession`, `listSessions`, `getSession`,
`getPreparation`, `getAnalysis`, `listFigures`, `getOperation`, `retryOperation`
and `getArtifact`. CSV input is multipart with a request UUID, limited to 10 MiB;
validation returns a retained validation ID and exact input hash. Session creation
accepts that pair and durably queues preparation. Lists cap pages at 100 records;
artifact downloads require a matching session association and verified bytes.

Round 3 implements `sourceDecision`, `continuePreparation`, `getSources`,
`listArticles`, `getArticle`, `getContext`, `getEvidence`, `getUnitPlan` and
`getRelevance`, each marked `x-round: 3`. Source status and bounded article reads
work before freezing, including during the real source-decision interrupt.
Article detail returns stored plain content, quality, provenance and material
aliases. Source decisions validate exact failed outcome revisions inside the
ledger transaction. Continuation accepts an idle unfrozen analytical session;
opening or reading never schedules work.

Evidence returns the genuine immutable manifest. Before freezing it returns 409
`evidence_not_frozen`; unknown sessions return 404. `/unit-plan` returns pending
units and `/evidence/relevance` filters by dimension ID, market key or unit UUID
without mutating the manifest. `/context` reports plan/result status, failures and
coverage. Integrity failures return structured 503 instead of saved/ready claims.
Review-unit detail, save/confirm, rewrite, reopen and report export remain
`x-implementation-status: not_implemented` and return **501** for valid requests.
Invalid UUIDs/commands/documents return structured **422**. Editor endpoints are
still stateless proof operations; a pending unit plan is not generated report text.

The additive `AnalyticalPreparation` record carries authoritative profile,
selected-unit inputs, figures, seven numerical downloads, annex/coverage artifact
references and configuration/diagnostics. Each figure has explicit status, source
data, metadata, coverage and dimension/market/unit mappings. After success the
operation was `succeeded`, preparation `partial`, and session
`preparation_incomplete` in Round 2. Those records/literals remain readable and
their `mfi-preparation-v1` checkpoint history is retained. Explicit continuation
switches to `mfi-preparation-v2` with original input/analysis/figures/annex reused.
New sessions use v2. Retrieval/context now have typed pending, active, limited,
successful and failed/unavailable states. A missing model with usable articles
is accurately incomplete, not a no-article result. After verified context and the
strict barrier, preparation is `ready` and `frozen_evidence_ready=true`, while the
idle session is `ready_for_drafting`, without active unit, draft or auto-dispatch.
EvidenceManifest retains its validators and adds context result, preparation
artifacts and unit plan plus unit/artifact-reference validation. Source outcomes
add attempt UUID/configuration; sources add material keys and quality limitations.
The complete request/settings/coverage/call records are in the OpenAPI catalog.
Regenerate clients for additive enum/state/record changes. Domain table schema and
document codec remain version 1; older code can require a matching-code backup
rollback. Operations retain revision/external-start tracking; CSV previews retain
warnings and excluded-market counts.

Mutations carry a UUID request ID and expected session revision; unit mutations
also carry expected unit revision. Confirm/rewrite carry the exact current editor
document, evidence version and narrative dependency vector. Save changes working
text only. Reopen names the prior immutable confirmed revision. Source decisions
acknowledge exact failed outcome IDs/revisions. Retry names the failed attempt;
uncertain model outcomes remain explicit. Export names a completed snapshot.

P03 persists an idempotency ledger keyed by `(session_id, request_id)` and a
canonical intent hash, including API version, action, route target and command
body. Same ID/hash returns the original accepted domain outcome
and operation identity without another advance. Same ID/different payload returns
409 `idempotency_conflict`; different stale requests return 409 with latest revisions.
Store, confirmation event and successor intent are one domain transaction.
Checkpoints reconcile to that transaction; they cannot approve narrative text.
The confirmation validator requires `current_dependencies`, read from domain
authority in the same transaction: matching client/unit snapshots alone do not
prove that upstream revisions are still current. Creation needs a separate global
request-ID namespace before a session ID exists; that mapping is durable. CSV
validation has its own global namespace. No retained input/session expires.
Explicit retry creates a new operation ID and incremented attempt with `retry_of`;
it does not erase failed history. Successful analytical outputs are reused.
See `../specs/p03-persistence.md` for schema/transaction compatibility and
`../specs/round-02-handover.md` for the genuine process-restart evidence.

Normalized errors are `{schema_version, error: {code, message, request_id,
retryable, issues, latest_session_revision, latest_unit_revision,
implementation_phase}}`. Infrastructure failure is 503; model/storage failures
are not CSV validation errors. Validation replies omit rejected input values.
No automatic retries by this proof client. Future operation polling runs only
while operations are pending/running, not during human pauses.

## Document and identity rules

Opaque UUIDs identify sessions, units, sources, evidence, revisions, operations,
requests and snapshots. Market keys come from the retained identity module;
display labels never create identity. UTC-aware timestamps preserve unknown dates
as null. Domain records, document codec and API each have explicit version 1.

Canonical v1 supports paragraphs, heading levels 2/3, bold/italic text, HTTP(S)
links, citation atoms, and ordered/bullet lists up to three levels. Lists preserve
start values. Unsupported structures/marks, unknown properties, unsafe links and
unknown citations are rejected. Pasted HTML in the editor is normalized to plain
text with an explicit notice; raw HTML is never stored or executed. Unit titles
belong to the outline, outside the editable document.

Normalization merges adjacent equivalent text runs and orders marks; it never
trims wording or normalizes Unicode characters. SHA-256 covers UTF-8 JSON with
sorted keys, explicit defaults and compact separators. Rich text is authoritative;
plain/Markdown and typed report blocks are deterministic projections. Citation
tokens in prompt text use `[@source:UUID]`. DOCX uses frozen labels and internal
bookmarks, with source UUIDs and original links in references. Supported formatting
must never be flattened to make export easier.

`/api/v1/proof/round-trip` serializes/reloads and projects a submitted document.
`/api/v1/proof/docx` returns a real conversion sample. Both are stateless and create
no production session, report snapshot or durable confirmation. The editor uses a
clearly labelled browser sessionStorage harness for demonstration only. These do
not establish P03 restart, command ledger, exactly-once or autosave guarantees.

## Round 4 HTTP capability changes

`startDrafting`, `getUnit`, `saveDraft`, `confirmUnit`, and `listOperations` are
implemented with `x-round: 4`. The drafting start command is a short accepted 202
operation, with expected session revision and max_units 1/2. It is the explicit
continuation of idle frozen Round 3 sessions; no read triggers work. `getUnitPlan`
now projects mutable domain units while `/evidence` retains the immutable pending
preparation snapshot. `/operations` lists at most 100 records per page with a
cursor; single-operation reads/retry remain available.

Unit detail includes the stable current review ID and verified canonical working/
confirmed revisions. Production save/confirm requires that review ID in addition
to expected session/unit revisions. Confirm adds exact evidence/dependency identity
and exact visible document. Working saves do not invoke the graph. Confirmation
uses the sole existing atomic commit; reconciliation queues only eligible successor
work. Duplicate ID/intent replays one accepted result; changed or stale actions
conflict. Referenced bytes are verified on replay and read.

Additive records include optional report title/document artifact/model location,
deadline and SDK-attempt settings, plus `slice_complete`. It denotes an incomplete
report with future units still pending; it is never a completed report snapshot.
Rewrite/reopen/export remain 501. `/proof/*` remains stateless, and its UI is now
at `/proof`; production session URLs use `/sessions/{UUID}` and backend authority.

The centralized production client bounds requests, polls only accepted/running work
(or reconnecting failed reads), fetches authority after a lost command response and
replays the same request identity. It never retries a paid operation implicitly.
Ordered autosaves retain local edit generations; an older response cannot label
newer text Saved. Confirm freezes the visible document, cancels its debounce, waits
for any prior save and submits the captured current content. Conflicts/errors keep
local text visible and require deliberate revision recovery.


## Round 5 additions

`continueFullReview`, `rewriteUnit` and `reopenUnit` are implemented (`x-round: 5`).
Full entry is an explicit revision-checked command, never a side effect of reads.
`SaveDraft` now stores a separate comment; `RewriteUnit` requires a nonblank comment
and exact visible document plus review/evidence/dependency identity. `ReopenUnit`
requires the confirmed target identity and, at review, the exact suspended review
payload. `UnitDetail.history` provides verified immutable rich-text revisions.
`review_complete` describes a current completed review queue, without a P11 snapshot.

New additive fields retain read defaults for old records: `review_policy`,
`working_comment`, `summary_refresh_required`, and operation `review_action_id`.
Typed resume actions distinguish confirmation, rewrite and reopen. New checkpoint
namespace `mfi-full-review-v1` keeps old preparation and slice history intact.
Only `revisions.commit_editor` confirms content. Equivalent canonical content keeps
its confirmed revision identity while a new event records current dependency approval.
Changed content invalidates recorded dependents and the summary in that transaction.

See [P09/P10 protocol](../specs/p09-p10-review.md) for full continuation, legacy failure
boundaries, retry lineage, summary freshness and suspended-review semantics. Generate
OpenAPI and fixtures with the existing scripts before regenerating TypeScript; do not
edit generated consumers. Export remains an explicit P11 501.


## Round 6 additions

Production `assembleReport`, `getReports`, `getReportPreview`, `exportReport` and
`downloadReport` are implemented with `x-round: 6`. `ExportRequest` remains bound
to `report_snapshot_id`. `ReportInputs` captures exact accepted confirmation events,
canonical hashes, dependencies and frozen analytical/figure/annex provenance.
`ReportSnapshot` links immutable inputs to `mfi-report-blocks-v1`; later exports are
separate immutable records. The legacy snapshot `exports` field is retained for
compatibility and is not rewritten. Current/historical status is derived by the backend.

`review_complete` means review finished; `assembling` means accepted output work;
`completed` requires an assembled current snapshot. Export status stays in its
operation record. Failure preserves the accepted snapshot, exposes explicit retry
lineage, and never requests new prose. Unavailable exported bytes are excluded from
verified download links while the preview remains available. All mutations use the
existing request ledger and relevant revision checks. Reads never dispatch or migrate.

The full/slice/preparation graph histories are unchanged. Deterministic output uses
the existing worker queue without an incompatible checkpoint topology. New fields
have backward-read defaults; backup/rollback requires the coherent code/locks,
domain/checkpoint databases and artifact bundle. See
[the P11 protocol](../specs/p11-report-output.md) for eligibility, publication fencing,
reopen races, typed blocks, pagination and exact retry/download behavior. Historical
501 descriptions above describe their named earlier rounds only.
