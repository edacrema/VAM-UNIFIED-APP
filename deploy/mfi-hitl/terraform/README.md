# Declarative configuration only

Nothing in phase 7 applies this module. There is no deployment CI, backend,
provisioning script, secret value, automatic DDL at replica startup or data cleanup.

Future creations: three Cloud Run services, an unexecuted migration Job, dedicated
Cloud Tasks queue, initially paused Scheduler job, and explicit IAM bindings.
Existing mandatory references: project/number/region, six separate identities,
dedicated Cloud SQL database/instance and roles, GCS bucket, secret names/versions,
VPC connector, Vertex project/model and frontend origin. Price Cache is never reused.

The default product policy remains deny-all-v1. The explicitly approved test
mode is access_policy=public-shared-v1 with api_role=api: all human sessions are
shared without login. The module rejects this mode for the assembled VAM host.
Only API invokers may include allUsers, and only with that explicit policy.
Worker/reconciler OIDC and their distinct IAM bindings remain unchanged.
An empty API invoker set does not by itself enable anonymous Cloud Run access.
See the phase-8 shared-test runbook for the user-operated Console path and
organization-policy checks; no Terraform operation against GCP is authorized.

Run only fmt, init -backend=false, validate, test with the mock provider in tests/.
Do not run real plan/refresh/apply/import/destroy or configure remote state.
Mock test uses command=plan solely against Terraform's mock provider.
Validation does not demonstrate IAM, network, quotas, costs or a deployment.

Runtime DSN must use a dedicated role with no DDL. Owner DSN belongs only to the
explicit migration command/Job. No secret contents enter Terraform configuration
or state. Supply secret references already created through a separately authorized
process. Provisioning of SQL/GCS and enabling APIs are intentionally not included.

Cloud Run request timeout 295s; task deadline 300s is set in each task's REST body.
Worker domain budget remains 280s and historical local lease 300s.
Uvicorn keep-alive 5s is idle connection handling, not request duration.
Uvicorn grace 8s and Linux supervisor hard group stop by 9s fit within the
documented 10s Cloud Run SIGTERM/SIGKILL window. Recovery still depends on SQL
fences and reconciler; never rely on an in-flight model call finishing during drain.
Startup uses TCP after lifespan. HTTP liveness is deliberately absent for synchronous
worker/reconciler routes. A long graph cannot trigger repeated liveness restarts.

Cloud Scheduler cron has minute granularity: one minute replaces the phase-6
30-second recommendation. Delivery/reconciler identities and audiences are distinct.
URLs are explicit inputs to avoid a circular Cloud Run URI/environment dependency;
validate exact deployed URLs in phase 8 before activating the scheduler.

Rollback: stop dispatch and drain/fence workers, then select previous code image.
Do not delete or downgrade databases, objects, outbox or saved sessions. The
overlay baseline and immutable legacy data are independent of this module.

