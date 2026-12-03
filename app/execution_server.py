"""Explicit server composition; no discovery, fallback or remote calls on import.

Hosts pass model/source providers and credential callables they own. The production
factory constructs real GCS/Cloud Tasks transports. Tests inject transports through
compose_execution, never through environment-driven bypasses.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import FastAPI

from app.execution_http import create_private_app
from app.services.mfi_drafter.dispatch import MfiDelivery, MfiReconciler
from app.services.mfi_drafter.http import MfiHttpConfig, create_mfi_app, mount_mfi
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.services.mfi_drafter.worker import build_handlers
from app.shared.infrastructure.dispatch import https_url
from app.shared.infrastructure.factory import (
    compose_prototype_persistence,
    execution_identity,
    execution_tasks_config,
    execution_transports,
)
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.postgres.outbox import PostgresOutbox

NAMESPACES = (
    "mfi-preparation-v1",
    "mfi-preparation-v3",
    "mfi-review-slice-v1",
    "mfi-full-review-v1",
)


class Execution:
    def __init__(self, persistence, tasks, runtime, outbox):
        self.persistence, self.tasks, self.runtime, self.outbox = (
            persistence,
            tasks,
            runtime,
            outbox,
        )
        self.delivery = MfiDelivery(runtime, outbox, build_handlers(runtime))
        self.reconciler = MfiReconciler(self.delivery, tasks)
        self.identities = []
        self.closed = False

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            for identity in self.identities:
                identity.close()
        finally:
            try:
                self.tasks.close()
            finally:
                self.persistence.close()


def compose_execution(
    config,
    object_transport,
    tasks,
    *,
    model,
    sources,
    migrate=False,
    telemetry=None,
    cache_ttl_seconds: float = 0.0,
    cache_max_bytes: int = 0,
):
    if model is None or set(sources) != {"reliefweb", "seerist"}:
        raise ValueError("Explicit model and both source providers required")
    persistence = None
    try:
        persistence = compose_prototype_persistence(
            config,
            object_transport,
            storage_policy=STORAGE_POLICY,
            checkpoint_policy=CHECKPOINT_POLICY,
            namespaces=NAMESPACES,
            migrate=migrate,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_max_bytes=cache_max_bytes,
        )
        outbox = PostgresOutbox(persistence.repository, migrate=migrate)
        runtime = MfiRuntime(
            repository=persistence.repository,
            artifacts=persistence.artifacts,
            checkpoints=persistence.checkpoints,
            executor=outbox,
            model=model,
            sources=sources,
            telemetry=telemetry,
        )
        return Execution(persistence, tasks, runtime, outbox)
    except BaseException:
        if persistence:
            persistence.close()
        tasks.close()
        raise


@dataclass(frozen=True)
class ServerConfig:
    database: PostgresConfig
    tasks: object
    bucket: str
    artifact_prefix: str
    worker_subject: str
    reconciler_email: str
    reconciler_subject: str
    reconciler_audience: str
    frontend_origin: str
    host_timeout: int = 295
    shutdown_grace: int = 8
    concurrency: int = 1
    artifact_cache_ttl_seconds: float = 0.0
    artifact_cache_max_bytes: int = 0
    immediate_dispatch: bool = False

    @classmethod
    def from_environment(cls, environment):
        """Only the supplied server mapping; never load .env or select credentials."""
        required = (
            "MFI_POSTGRES_DSN",
            "MFI_POSTGRES_SCHEMA",
            "MFI_TASKS_PROJECT",
            "MFI_TASKS_REGION",
            "MFI_TASKS_QUEUE",
            "MFI_WORKER_URL",
            "MFI_WORKER_EMAIL",
            "MFI_WORKER_AUDIENCE",
            "MFI_WORKER_SUBJECT",
            "MFI_RECONCILER_EMAIL",
            "MFI_RECONCILER_SUBJECT",
            "MFI_RECONCILER_AUDIENCE",
            "MFI_ARTIFACT_BUCKET",
            "MFI_ARTIFACT_PREFIX",
            "FRONTEND_ORIGIN",
        )
        if any(not environment.get(key) for key in required):
            raise ValueError("Incomplete explicit execution server configuration")
        raw_dispatch = environment.get("MFI_IMMEDIATE_DISPATCH", "false")
        if raw_dispatch not in {"true", "false"}:
            raise ValueError("MFI_IMMEDIATE_DISPATCH must be true or false")
        return cls(
            database=PostgresConfig(
                environment["MFI_POSTGRES_DSN"], environment["MFI_POSTGRES_SCHEMA"]
            ),
            tasks=execution_tasks_config(
                environment["MFI_TASKS_PROJECT"],
                environment["MFI_TASKS_REGION"],
                environment["MFI_TASKS_QUEUE"],
                environment["MFI_WORKER_URL"],
                environment["MFI_WORKER_EMAIL"],
                environment["MFI_WORKER_AUDIENCE"],
            ),
            bucket=environment["MFI_ARTIFACT_BUCKET"],
            artifact_prefix=environment["MFI_ARTIFACT_PREFIX"],
            worker_subject=environment["MFI_WORKER_SUBJECT"],
            reconciler_email=environment["MFI_RECONCILER_EMAIL"],
            reconciler_subject=environment["MFI_RECONCILER_SUBJECT"],
            reconciler_audience=environment["MFI_RECONCILER_AUDIENCE"],
            frontend_origin=environment["FRONTEND_ORIGIN"],
            artifact_cache_ttl_seconds=float(
                environment.get("MFI_ARTIFACT_CACHE_TTL_SECONDS", "0")
            ),
            artifact_cache_max_bytes=int(environment.get("MFI_ARTIFACT_CACHE_MAX_BYTES", "0")),
            immediate_dispatch=raw_dispatch == "true",
        )

    def __post_init__(self):
        if (self.host_timeout, self.shutdown_grace, self.concurrency) != (295, 8, 1):
            raise ValueError("Unsupported worker time/concurrency contract")
        if self.artifact_cache_ttl_seconds < 0 or self.artifact_cache_max_bytes < 0:
            raise ValueError("Invalid artifact cache bounds")
        if (
            self.reconciler_email == self.tasks.service_account
            or self.reconciler_subject == self.worker_subject
        ):
            raise ValueError("Worker and reconciler must use distinct identities")
        if self.reconciler_audience == self.tasks.audience:
            raise ValueError("Worker and reconciler must use distinct audiences")
        # Validate without constructing clients or discovering credentials.
        from app.shared.infrastructure.config import Settings

        Settings.from_environment({"LOCAL_MODE": "false", "FRONTEND_ORIGIN": self.frontend_origin})
        https_url(self.reconciler_audience)
        if not self.worker_subject.isdecimal() or not self.reconciler_subject.isdecimal():
            raise ValueError("Explicit numeric machine subjects required")


def create_server(
    config: ServerConfig, *, role, storage_token, tasks_token, model, sources, migrate=False
):
    if role not in {"api", "worker", "reconciler"}:
        raise ValueError("Unknown server role")
    objects, tasks = execution_transports(config, storage_token, tasks_token)
    execution = compose_execution(
        config.database,
        objects,
        tasks,
        model=model,
        sources=sources,
        migrate=migrate,
        cache_ttl_seconds=config.artifact_cache_ttl_seconds,
        cache_max_bytes=config.artifact_cache_max_bytes,
    )
    try:
        if role == "api":
            return public_app(
                execution,
                config.frontend_origin,
                runtime_mode="gcp",
                immediate_dispatch=config.immediate_dispatch,
            )
        identity = execution_identity(
            config.tasks.audience if role == "worker" else config.reconciler_audience,
            config.tasks.service_account if role == "worker" else config.reconciler_email,
            config.worker_subject if role == "worker" else config.reconciler_subject,
        )
        execution.identities.append(identity)
        return create_private_app(
            identity=identity,
            delivery=execution.delivery if role == "worker" else None,
            reconciler=execution.reconciler if role == "reconciler" else None,
            close=execution.close,
        )
    except BaseException:
        execution.close()
        raise


class _PostCommitFlush:
    """Best-effort post-commit outbox flush; reconciler cron remains authoritative backup."""

    def __init__(self, app, trigger):
        self.app = app
        self.trigger = trigger

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("method") != "POST":
            return await self.app(scope, receive, send)
        path = scope.get("path", "")
        if not path.startswith(("/mfi/", "/api/v1/mfi/")) or path.endswith("/validate-csv"):
            return await self.app(scope, receive, send)
        status_code = 0

        async def wrapped_send(message):
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message.get("status", 0)
            await send(message)

        await self.app(scope, receive, wrapped_send)
        if status_code in (200, 202):
            self.trigger()


def public_app(execution, origin, *, runtime_mode="local", immediate_dispatch=False):
    flush_pool: ThreadPoolExecutor | None = None

    def _flush():
        try:
            execution.reconciler.run_batch(limit=5)
        except Exception as exc:  # noqa: BLE001
            # Never surface post-commit dispatch errors to HTTP callers; reconciler retries.
            _ = exc

    def _trigger():
        if flush_pool is not None and not execution.closed:
            try:
                flush_pool.submit(_flush)
            except RuntimeError:
                pass

    @asynccontextmanager
    async def lifespan(app):
        nonlocal flush_pool
        if immediate_dispatch:
            flush_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="mfi-outbox-flush")
        try:
            yield
        finally:
            if flush_pool is not None:
                flush_pool.shutdown(wait=True, cancel_futures=True)
                flush_pool = None
            execution.close()

    host = FastAPI(lifespan=lifespan)
    service = create_mfi_app(execution.runtime, MfiHttpConfig(runtime_mode, origin))
    if immediate_dispatch:
        service.add_middleware(_PostCommitFlush, trigger=_trigger)
    mount_mfi(host, service)
    host.state.mfi_http = service
    return host
