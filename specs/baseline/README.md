# Round 1 source baseline

Recorded 8 October 2026. Reference `edacrema/VAM-UNIFIED-APP`, branch
`VAM-LLM-Sep2026`, commit `0c143c40281155e2be54725848508d9ab2d9de48`.
The local `../VAM LLM` checkout matched this identity and was clean. It is read-only.
The similarly named `UNIFIED APP` folder is not the reference.

The MVP originally contained only `specs/`; Git resolved to the ancestor `vam-llm`
repository, which has unrelated modifications. An independent nested repository
was initialized on `codex/round-01`; no ancestor index or configuration was changed.
No remote is configured, created or pushed.

## Controlling documents before implementation

| Document | Version | SHA-256 |
| --- | --- | --- |
| MFI Drafter 2.0 - specs.html | 0.2, 8 October 2026 (footer still says 0.1) | `e13dacdf0862080ba3901be448c671ca7257a077ee981d55da53c6bc8cf1da11` |
| MFI Drafter 2.0 - implementation plan.html | Companion to specification 0.2, 8 October 2026 | `85dc1f28e7006229b8a1e43ecdcf6343abc8f3a8debcefc9d7a8bcef96f9f8fb` |

The complete documents were read. Later edits to the plan update status only.

## Requirements and boundaries

C01 complete review units; C02 sequential calls; C03 human confirmation;
C04 preparation first; C05 accessible evidence; C06 explicit source failure decision;
C07 separate country context and last summary; C08 reopen and re-review;
C09 independent HTTP frontend/backend; C10 service and one-file-per-node layout;
C11 shared infrastructure and GCP boundary; C12 private single analyst;
C13 reviewed GCP resource reuse; C14 separate rewrite comment;
C15 fresh summary after body changes; C16 frozen read-only evidence;
C17 simple rich text; C18 configurable current Gemini default;
C19 explicit local/GCP mode; C20 real providers locally;
C21 no automatic expiry; C22 local verification before manual cloud upload.

A01 preparation gate; A02 sequential calls; A03 unit prompts; A04 save is not Confirm;
A05 exact edited content; A06 rewrite input; A07 rewrite failure preservation;
A08 explicit source decision; A09 empty/metadata-only distinction; A10 evidence access;
A11 durable resume; A12 duplicate/stale commands; A13 commit/dispatch recovery;
A14 dependency invalidation; A15 fresh last summary; A16 DOCX fidelity;
A17 analytical parity; A18 provider boundary; A19 HTTP separation;
A20 accessibility; A21 live analyst quality. Round 1 establishes contracts/proofs
for A05/A12/A16/A18/A19/A20 and a reference baseline for A17, not full acceptance.

No collaboration, evidence mutation, other drafters, Streamlit, AWS adapter,
live provider calls, cloud provisioning or deployment belongs to this round.
P03 owns real SQLite records/checkpoints/files and recoverable execution. P04
owns analytical transfer. P07 owns Gemini. P13 owns cloud infrastructure choices.

## Transfer inventory

`transfer-manifest.json` is generated from the pinned export by
`scripts/baseline/inventory.py`. Each candidate has its exact source hash,
destination, phase, retained responsibility, direct imports, local transitive
dependency closure, assets and discovered Google dependencies. This is an
inventory for selective extraction, not permission to copy every candidate whole.

Preserve analytical modules and their relative organization at P04. In particular,
`analysis`, `facts`, `methodology`, `data_loader`, `input_validation`, `identity`,
`coverage`, `table_projection`, `visualization`, `map_basemap`, `map_rendering`,
`render_worker` and the analytical parts of `schemas` form the numerical contract.
Review schema merges: the new session models must coexist with retained analytical
types, not replace them. Preserve basemap compressed bytes and manifest together.

`sections.py` currently imports legacy runtime and splits family calls: reuse
section ordering/projections, replace scheduling with the sequential queue.
`nodes/draft.py`, `review.py`, `correct.py`, `executive_summary.py` contribute
validation/prompt rules only; they become single-unit draft/rewrite plus separate
country/summary nodes. Do not transfer the old graph, service, router or runtime
wholesale. `compatibility.py`, `features.py`, `contracts.py`, `reliable_contracts.py`
need selective extraction of analytical versioning/fingerprints, not legacy release
flags or public response aliases. The old UI has no backend destination.

`shared/llm/{vertex,settings,profiles,errors,tracing}.py`, `shared/cloud.py`,
`shared/config.py` and `shared/runs/store.py` mix neutral and vendor responsibilities.
Extract Google configuration, credentials, physical model profiles, SDK errors,
object/record adapters and trace exporters into `backend/app/shared/cloud/gcp/`.
Neutral protocols/client/usage/operation records stay in `shared/`. Replace legacy
memory/default run stores and background launchers at P03/P13. Retrieval clients
remain neutral HTTP clients; provider secret lookup must not leak into them.

## Test dispositions after assertion inspection

`test-assertions.json` records function names, source lines and extracted assertions
from 171 test functions, including mixed files. Exception assertions also require
the source context; the inventory is a navigation aid, not a copied test suite.

| Reference tests | Disposition and preserved assertions |
| --- | --- |
| analysis, methodology, identity | Retain: unweighted linear quartiles, tie ranks, strict market cap, authoritative formulas/registry, Unicode identity collisions, input immutability. |
| csv_validation, reliable_inputs | Retain loader/metadata/identity assertions; adapt legacy override API assertions to corrected CSV setup. Distinguish missing, invalid and not applicable. |
| coverage, r1_evidence_classification, r2_aggregation_metadata | Retain: visible coverage, optional/required evidence, denominator and population semantics. |
| r0_synthetic | Retain independent score/selection oracle, full metric population and injected defects. |
| response_resume | Retain entirely: actual assertion is country-renaming identity plus equal numerical results; it does not test graph resume. |
| benchmark_regression | Retain when private files exist. Missing files are unavailable/skipped, not passed. |
| r5_visualizations, map, reliable_rendering | Retain figure values, coordinate identity, deterministic callouts and worker isolation; adapt execution plumbing. |
| r6_table_projections | Retain full-precision JSON/six CSV projections; replace Streamlit download-button assertions. |
| context, r7_context_and_evidence, seerist_retrieval | Adapt query/dedup/order/provenance and empty outcomes; replace title-as-full-text, optional failure continuation and old status aggregation. |
| light_workflow | Retain analytical coverage, report blocks, annex text and country/Unicode numerical invariants. Replace 5/6/7 calls, parallel charts/drafts, automatic review/correction, group splitting and missing resume endpoints. |
| light_runtime | Adapt bounded retry, timeout, token budgeting, response validation and trace lineage per unit; replace family repair/group protocol and fixed prompt hashes. |
| drafter_ui, r8_layout_density | Replace widgets/Streamlit rendering with React browser tests. Retain visible metadata errors, limitations, evidence order and text. Replace no-recovery controls and automated QA labels. |
| phase3, phase4, typed_propagation | Adapt neutral metadata/fail-closed principles; replace source-string checks, old release flags, Cloud Run settings in domain types and dispatcher parity. |
| scripts/check_mfi_reliable.py | Replace runner; do not copy aggregate legacy suite. |

## Reproduction and evidence

Run `powershell -ExecutionPolicy Bypass -File scripts/baseline/run.ps1` from the MVP.
Requires Python 3.12 and uv. The export is made with `git archive` at the pinned
commit. `--noconftest` deliberately excludes the reference's unrelated autouse
memory-store/background-executor fixtures. Selected assertions run unchanged.
Dependencies are hash-locked in `scripts/baseline/requirements.lock`.

Generated results live under ignored `qa/p00/`: JUnit and text results, complete
synthetic analytical profile, CSV, selected units, chart input jobs, report blocks,
coverage and document text. No private contents are copied or committed.
See `results.json` for actual outcomes and checksums after execution.

## Round 2 transfer and parity

`round-02-transfer.json` records the 36 selectively transferred source files and
their pinned source hashes. `scripts/port_round02.py` is the initial transfer tool;
it refuses overwrites. Follow-up adaptations isolate analytical schemas, remove
obsolete Streamlit/Docker/legacy-provider assertions, route private fixtures to
their original read-only location, and apply mechanical Ruff formatting/import
updates. No methodology, scoring or selection change is intended.

`round-02-parity.json` records exact P00 DataFrame semantics for three outputs and
all 12 byte-identical CSV-path reference/MVP outputs. The original P00 fixture was
built directly as a DataFrame; reloading CSV changes some floating-point
representations even inside the pinned reference. We compare each input path
exactly. There is no numerical tolerance. Canonical JSON hashes normalize object
ordering, tuple/list JSON representation and platform line endings only.
The production preparation integration test checks these committed expected hashes
without depending on ignored QA files. Reproducing the independent capture still
requires the pinned export/P00 files; see `../round-02-handover.md`.

## Round 3 sources, context and readiness

`round-03-transfer.json` records four reviewed pinned source hashes, retained
query/order/provenance behavior and deliberate replacements for optional failure,
title-as-body, truncation and legacy workflow assumptions. Context is newly
implemented against the approved typed evidence contract and neutral model port.
`round-03-results.json` records final controlled gates (486 backend passes and
23 unavailable-private-fixture skips), unchanged product/reference identity and
retained exact analytical assertions. Earlier Round 1/2 records remain intact.
Synthetic HTTP/model responses are explicitly injected; SQLite, immutable bytes,
checkpoints, worker and ownership recovery use production implementations.
See `../round-03-handover.md` for commands, failures retained in QA and P07 scope.

## Round 4 review slice and workspace

`round-04-transfer.json` records pinned prompt/methodology/draft guidance hashes,
deliberate workflow replacements and hashes of the focused implementation files.
New implementation code is not presented as an exact legacy copy.
`round-04-results.json` records completed controlled gates, actual browser evidence,
retained failures, unchanged exact numerical parity and the accurately incomplete
required P07.09 live gate. Controlled workflow checks and real narrative acceptance
are separate. SDK tests use an optional isolated hash-locked runtime; core packages
remain free of Google SDKs. See `../round-04-handover.md` for commands, compatibility,
recovery, remaining limitations and P09 entry conditions. Earlier records are preserved.
