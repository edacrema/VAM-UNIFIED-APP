# Vertex AI model adapter (retained cloud path)

Updated 22 October 2026. Local production now uses the separate
[Gemini Developer API adapter](../developer/README.md), with `GEMINI_API_KEY`.
This package retains the Vertex client and GCP settings for direct adapter use
and future cloud composition. `LOCAL_MODE=false` still fails explicitly until
P13 infrastructure is implemented. No deployment is provided.

The dependency lock at this path is shared by both isolated Gemini runners.
Session 2 moved it from `shared/cloud/gcp` without changing its bytes; generated
comments in the lock still record its original compilation command. Use the new
paths below for installation. Core imports no SDK.

## Install without changing core packages

Run the core setup first from `backend/`: `uv sync --locked`. The Google SDK's
Tenacity range conflicts with the pinned core/LangGraph environment. **Do not**
install this provider lock into `backend/.venv` or relax the core lock.

Create an isolated runtime in a private/ignored directory, then install only its
hash-locked provider packages (paths below are examples within this repository):

```powershell
New-Item -ItemType Directory -Force ../qa/p07 | Out-Null
$env:UV_CACHE_DIR = Join-Path (Resolve-Path ..).Path 'qa/uv-cache'
uv venv ../qa/p07/gemini-runtime --python .venv/Scripts/python.exe
uv pip install --python ../qa/p07/gemini-runtime/Scripts/python.exe --require-hashes -r app/shared/infrastructure/gcp/requirements.lock
$env:GEMINI_PYTHON = Join-Path (Resolve-Path ..).Path 'qa/p07/gemini-runtime/Scripts/python.exe'
$env:MFI_MODEL_PROVIDER = 'gemini'
$env:VERTEX_LOCATION = 'global'
# Configure VERTEX_PROJECT_ID securely if existing ADC has no project/quota project.
# Existing ADC or GOOGLE_APPLICATION_CREDENTIALS supplies authentication.
```

For a future GCP composition, keep these settings in the shared `backend/.env`;
API and worker load that file at startup. Local mode ignores the Vertex settings
and still requires the separate Developer API key. Existing process
environment variables override file values. Use absolute SDK/credential-file paths
and restart both processes after edits. The GCP `.env.example` is documentation,
not a second automatically loaded file. Put no credentials in source control,
frontend configuration or ordinary chat. Core `uv sync --locked` remains safe:
its environment contains no Google packages. Vertex code/settings/tests stay in this GCP subtree; common SDK/process code
is in `../gemini`, and the local adapter is in `../developer`.

`requirements.in` selects Google Gen AI 1.x; `requirements.lock` resolves
`google-genai==1.75.0` and every transitive hash. Regenerate deliberately with
`uv pip compile ... --generate-hashes`; preserve this exact tested lock for rollback.
The core/backend and frontend lockfiles were not changed.

## Port behavior

`GeminiProvider` implements neutral describe/count/generate. It launches
`sdk_runner.py` with JSON stdin/stdout and a hard parent-process timeout. On Windows
it runs the isolated runtime's base CPython directly with `-S` and only the SDK
site-packages, avoiding a venv redirector between the parent and the SDK process.
The child is terminated on timeout; the provider-side outcome can remain uncertain.
No long-lived orphan call or unbounded credential/SDK work owns the model slot.

The runner uses Vertex, `HttpRetryOptions(attempts=1)`, request-specific millisecond
HTTP timeout, one candidate, JSON schema output and disabled automatic function
calling. Token counting receives the complete original neutral request envelope plus the
actual projected provider response grammar.
Generation uses the instructions/input/schema individually. Output usage includes
reported thinking tokens in the bounded output total. Missing output/count/settings,
auth/configuration/unavailable model, quota, transport and timeout failures normalize
to neutral codes. No raw SDK error body, project identity or credential is returned.

Round 5 uses `mfi_rewrite` for accepted single-section text/comment rewrites.
Separate `mfi_draft` and `mfi_rewrite` profiles default to
`gemini-3.1-pro-preview`, `global`, temperature 1.0 and low thinking level. Each
logical task has an explicit `GEMINI_{DRAFT,REWRITE}_THINKING_LEVEL` override
(low/medium/high); low fits the existing bounded smoke policy. Model/temperature overrides are
explicit variables listed in `.env.example`; unavailable defaults are never replaced.
New calls explicitly record `api_backend=vertex_ai` and `api_version=v1beta1`.
Effective SDK version, model, region, temperature, output cap, deadline and SDK
attempt count, reasoning effort and response schema projection version are
recorded on model calls. The last two are optional neutral snapshot fields; older
records remain readable without them. Rewrite orchestration remains P09.

## Vertex schema and historical live gate (13 October)

The runner uses native Vertex `response_schema` rather than forwarding the full
Pydantic JSON Schema to `response_json_schema`. `response_schema.py` resolves
local definitions, requires all declared fields, maps null alternatives, preserves
string tags/integer ranges and nonempty list constraints, and limits recursive
lists to three levels. UUID/date format guidance is explicit. Unsupported string
constraints and annotations are omitted only from the provider grammar. The
original schema, evidence references and full application validation still decide
acceptance. The projection does not mutate its input. `vertex-subset-v3` preserves
empty-only arrays when a context batch contains no full market names, while
positive upper bounds remain in application validation rather than expanding the
provider grammar. This avoids the large array limits introduced in v2, which was
followed by a live HTTP 400 during generation. Historical calls retain their
original projection metadata. Counting includes both the original request and
projected grammar.

The 13 October bounded live gate passed using production source/model clients,
local storage and a separate worker. The synthetic South Sudan two-market
January 2026 assessment retrieved eight ReliefWeb reports (seven usable API
bodies and one metadata-only entry) and two full-text Seerist Analysis reports.
Four context batches covered all nine usable texts, producing two accepted findings
with three validated verbatim passages. Both sources succeeded; no Continue was
invented. Failed schema/passage/quota attempts and explicit retries remain recorded.
Earlier accepted batches were reused, and frozen evidence was never overwritten.

Gemini generated Assortment and Availability. The live browser saved/restored an
edit and confirmed exact visible wording plus bold formatting. The successor's
prompt contained that accepted revision and its dependency hash; the second
section reached review. Successful draft calls used 14,434/308 and 19,820/515
input/output tokens with SDK latencies of 8.640 and 10.437 seconds. Each operation
used one successful generation attempt; earlier failed operations remain separate.
Settings: the inherited model/global/temperature defaults, low reasoning,
4,096 output tokens, 60-second call deadline and one SDK attempt. The operation
lease remains 300 seconds and the two-attempt application ceiling is unchanged.
A count-only availability probe also passed (86 tokens, 11.656 seconds including
SDK/settings startup); it is not substituted for the real narrative gate.

Nine provider tests and the complete backend/browser gates passed; see
[the handover](../../../../../specs/round-04-handover.md) and sanitized
[results](../../../../../specs/baseline/round-04-results.json). Historical
12 October missing-credential/timeout attempts and the earlier schema-only
session remain retained. Context structure/quotes do not certify entailment or
date precision: month-level wording produced inferred event-day bounds, reserved
for P12/P15 semantic acceptance. This smoke is not a complete report or analyst
acceptance. Do not broaden it into a benchmark, provision infrastructure or deploy.

At completion, source credential fields in the shared private `backend/.env`
were blank again; existing snapshots supported the test. The user subsequently
restored `SEERIST_API_KEY` and `RELIEFWEB_APPNAME` on 13 October. A follow-up verified
both fields and model settings are present without displaying values. API/worker
load this configuration at their next startup; no additional external call was
needed for this presence check. No credential values or raw article/prompt bodies
are published. Seerist uses Bearer API-key authentication at
`https://api.platform.seerist.com/content/analysis/search`; an existing username
entry is not sent. See [the source protocol](../../../../../specs/p05-sources.md).

Official references checked on 13 October 2026:

- [Google model documentation](https://docs.cloud.google.com/vertex-ai/generative-ai/docs/models/gemini/3-1-pro): selected preview model/global region and inherited temperature.
- [Structured output](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/capabilities/control-generated-output): supported native schema subset and schema-complexity errors.
- [Thinking levels](https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/thinking): selected model's low/medium/high reasoning controls.
- [Google SDK documentation](https://googleapis.github.io/python-genai/): count/generate and HTTP options; [retry implementation](https://github.com/googleapis/python-genai/blob/main/google/genai/_api_client.py) counts the initial request as an attempt.
- [ReliefWeb documentation](https://apidoc.reliefweb.int/) and [Seerist documentation](https://scry.platform.seerist.com/docs#introduction): current source contracts, also verified by bounded real calls.

Raw source bodies, synthetic assessment captures, prompts and data bundles remain
in ignored local storage. The isolated SDK lock and core/frontend locks are unchanged
by this completion; no Google package was installed into the core environment.

## Separate Vertex preflight and historical Round 7 observation

Run `.venv/Scripts/python -m app.preflight --backend vertex` from `backend/` for the separate Vertex presence
check. The production local launcher uses Developer API preflight instead. This loads the same private environment as the
API/worker, honors process overrides, and prints presence/validity booleans only.
The provider-specific inspection lives in `preflight.py` in this directory;
it imports no Google SDK and makes no network calls. File presence does not
establish authentication, model availability, source access or successful calls.

The following retains the original 14 October observation, superseded by the
[20 October P12 acceptance](../../../../../specs/p12-live-acceptance.md).
The initial 14 October inspection found source fields blank and model selection/
runtime settings absent. This is a newer observation than the 13 October presence
check above. The user will restore the private configuration before the full
trial. The full live trial remains pending; the bounded Round 4 trial is historical
evidence only. Follow [P12 local acceptance](../../../../../specs/p12-local-acceptance.md)
for isolated startup, explicit analyst review and measurements. Keep the isolated
SDK lock separate from the core environment.
