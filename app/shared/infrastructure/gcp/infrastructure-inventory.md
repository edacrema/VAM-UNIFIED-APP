# Documented reference infrastructure and deferred decisions

Read-only inventory at reference commit `0c143c40281155e2be54725848508d9ab2d9de48`.
No resource existence/access was queried, and no identities, secrets, permissions or
cloud resources were changed. Documentation is evidence of design, not proof of
the current deployed configuration. No private resource names are recorded here.

| Reference source | Documented behavior | MVP disposition |
| --- | --- | --- |
| `app/shared/cloud.py` | Cached Firestore/Storage clients and GCS URI parsing | Extract here in P13; public contracts use opaque artifact IDs. |
| `app/shared/runs/store.py`, `specs/shared_layer_rationalization.md` | Transactional record mutation, create-only artifact objects; legacy memory default | Replace default; SQLite in P03, selected cloud records in P13. Not a LangGraph checkpointer. |
| `app/shared/llm/vertex.py`, `profiles.py`, `settings.py` | Gemini via Vertex, SDK retries disabled, profiles/settings, bounded client attempts | P07 model adapter here. Initial baseline model `gemini-3.1-pro-preview`, location `global`, temperature 1.0; verify availability then. |
| `app/shared/config.py` | Environment/project discovery, including ADC | Move provider settings and credential discovery here. No discovery for Round 1 health/editor. |
| `app/shared/llm/tracing.py`, `specs/llm_trace_gcs_lifecycle.json` | Structured tracing, optional private payload capture, lifecycle example | Separate neutral telemetry from provider exporter; review retention policy compatibility before reuse. |
| `cloudbuild.yaml`, `Dockerfile`, `start.sh`, `specs/coherence_refactor_plan.md` | Cloud Run web service, background execution and CPU lifecycle assumptions | Deployment files here only, P14 after local acceptance. No deployment copied now. |
| `deploy/seasonal-outlook/` documentation | Firestore/GCS/IAM/signing concepts for another service | Background inventory only; not authorization to transfer resource definitions. |

D05: select compatible durable cloud records and supported LangGraph checkpoints;
prove restart and domain/checkpoint reconciliation. D06: select recoverable dispatch,
ownership, fencing and worker lifecycle. D07: review existing private frontend/API/
artifact access. Existing TTL/object lifecycle policies must be checked against no
automatic expiry. Cloud SQL mentioned in historical multi-service docs is not an
MFI infrastructure choice. No new database, task queue, service or bucket is assumed.

These decisions do not block the local P00–P02 foundation. GCP mode will fail
explicitly until its adapters are implemented/configured. Local mode retains the
real Gemini/source requirement; no simulated provider will be selected implicitly.
