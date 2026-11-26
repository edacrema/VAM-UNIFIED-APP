# Local Gemini Developer API

Local execution (`LOCAL_MODE=true`, `MFI_MODEL_PROVIDER=gemini`) selects this
adapter in the common API/worker composition root. Prompts leave the machine for
Gemini Developer API. SQLite, checkpoints, artifacts and the separate worker stay
local. No GCP project, gcloud, ADC, service account or region is needed. Existing
Vertex variables do not select another service. There is no fallback.

## Private configuration

Edit only `backend/.env` in this checkout. Never paste the key in chat or put it
in frontend files, VITE variables, command arguments or source control:

```dotenv
LOCAL_MODE=true
MFI_MODEL_PROVIDER=gemini
GEMINI_API_KEY=<insert AI Studio key privately>
GEMINI_PYTHON=<absolute path to isolated SDK Python>
GEMINI_MODEL=gemini-3.1-pro-preview
```

`GEMINI_API_KEY` is the only accepted key variable. `GOOGLE_API_KEY` is ignored,
even when the documented key is missing/blank. Process environment overrides
the single `backend/.env`; interpolation is disabled, so `${...}` stays literal.
API and worker must both restart after edits. Preserve source settings and data
paths. No ancestor or adapter `.env` is loaded. Leave existing GCP configuration
intact for separate Vertex use.

Both drafting profiles (`DRAFT`, `REWRITE`) support
`GEMINI_{PROFILE}_MODEL`, `GEMINI_{PROFILE}_TEMPERATURE` and
`GEMINI_{PROFILE}_THINKING_LEVEL`. Defaults are the model above, temperature 1.0,
thinking low. Low/medium/high are accepted; invalid IDs/settings fail explicitly.
Syntax validation does not establish model access for your account. An unset
`MFI_MODEL_PROVIDER` composes no model and makes no remote calls; it is useful for
explicitly injected controlled tests, not a fake production provider.

## Isolated runtime (Python 3.12)

Reuse an existing runtime if its metadata matches `google-genai==1.75.0`.
The shared optional lock remains at its original GCP path for compatibility.
From `backend/`, for a new runtime only:

```powershell
uv venv ../qa/p07/gemini-runtime --python .venv/Scripts/python.exe
uv pip install --python ../qa/p07/gemini-runtime/Scripts/python.exe --require-hashes -r app/shared/infrastructure/gcp/requirements.lock
```

Never install that lock into `backend/.venv`: its dependencies conflict with
core/LangGraph. No SDK upgrade is needed. `GEMINI_PYTHON` may point to another
isolated runtime; `qa/p07` is an example, not a discovery rule. The preflight reads
package metadata without importing Google or contacting any service.

## Start, stop, resume

From the repository root:

```powershell
backend/.venv/Scripts/python scripts/local_mvp.py preflight
backend/.venv/Scripts/python scripts/local_mvp.py start --run-root qa/round7/developer-local-01
# Another terminal: only this run's owned processes are stopped.
backend/.venv/Scripts/python scripts/local_mvp.py stop --run-root qa/round7/developer-local-01
```

Default URLs are frontend `http://127.0.0.1:5177`, API `http://127.0.0.1:8027`.
Every start needs a fresh run root. To open the retained store after privately
configuring the key, use this explicit alternative:

```powershell
backend/.venv/Scripts/python scripts/local_mvp.py start --run-root qa/round7/developer-resume-01 --data-root qa/round7/live-gaza-02/data --resume
```

Check there are no pending/running operations before opening a retained store;
the worker processes durable accepted intent. Startup readiness and the offline
preflight do not verify authentication or successful generation. They issue zero
model/source calls. API and worker manual commands in the root README use the
same composition and file. Node receives only an OS environment allowlist and the
local backend URL from the launcher, with no model/source key.

## Calls, errors, history

The distinct client passes `vertexai=False`, the selected key, fixed Developer
endpoint and `v1beta` explicitly. SDK 1.75.0 supports `response_json_schema` and
thinking levels. Shared code runs count/generate, closes clients and enforces a
hard subprocess deadline. Windows uses base CPython with isolated site-packages,
avoiding an orphan venv redirector. Each SDK call has one attempt; quota stops the
operation. Existing bounded application repair/recovery rules remain in force.

`gemini-json-bounded-v1` expands local references and limits nested lists to three
levels. Unlike native Vertex schemas it uses JSON null alternatives, numeric
enums and additionalProperties=false. Required fields and empty-only arrays are
retained; positive array maxima and unsupported string constraints stay in full
application validation. UUIDs receive guidance; dates retain their format.
Count includes the original request plus the actual provider grammar. Original
schemas, input budgets, citations, locators, markets, scores and coverage checks
remain authoritative. Never infer successful server grammar acceptance from an
offline serializer test.

New calls record API backend/version, SDK version, profile, model, schema version,
settings and timeout. Old records keep their original fields and missing backend
remains unknown; no retroactive relabelling or migration occurs. Accepted old
batches/responses are reused before any new generation; a mixed preparation keeps
its per-call provenance. Explicit retries retain prior calls, sources and results.

Sanitized diagnostics identify configuration/count/generate, HTTP status when
available, a closed error category and not-sent/rejected/unknown outcome. Raw
provider bodies/headers are never persisted or returned. Check configuration for
missing key/runtime; check access for 401/403/404; inspect request/schema diagnosis
for 400; wait for quota/capacity before explicit retry on 429. Transport/deadline
failure may have an uncertain remote outcome. Developer API does not guarantee
free access, unlimited quota or disappearance of the previous Vertex 400/429.

Run offline suites through `scripts/check_mvp.py provider` and the core gates;
private environment loading is disabled and inherited provider variables cleared.
Provider tests use synthetic HTTP transports against the installed SDK. They are
not live acceptance. See the [migration record](../../../../../specs/local-gemini-developer-api.md)
for actual checks and the pending bounded remote trial.

Vertex remains available through `app.shared.infrastructure.gcp.llm.GeminiProvider` and
its separate [preflight/runbook](../gcp/README.md). `LOCAL_MODE=false` still fails
explicitly until P13 infrastructure exists. P13–P15 and deployment are unchanged.
