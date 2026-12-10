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
from app.hitl_runtime import MFI_NAMESPACES, HitlServiceSpec, mfi_service_spec
from app.shared.infrastructure.dispatch import https_url
from app.shared.infrastructure.env import service_env, validate_env_prefix
from app.shared.infrastructure.factory import (
    compose_prototype_persistence,
    execution_identity,
    execution_tasks_config,
    execution_transports,
)
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.postgres.outbox import PostgresOutbox

NAMESPACES = MFI_NAMESPACES


class Execution:
    def __init__(
        self,
        persistence,
        tasks,
        runtime,
        outbox,
        *,
        spec: HitlServiceSpec | None = None,
    ):
        active_spec = spec or mfi_service_spec()
        self.spec = active_spec
        self.persistence, self.tasks, self.runtime, self.outbox = (
            persistence,
            tasks,
            runtime,
            outbox,
        )
        self.delivery = active_spec.create_delivery(
            runtime, outbox, active_spec.build_handlers(runtime)
        )
        self.reconciler = active_spec.create_reconciler(self.delivery, tasks)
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
    spec: HitlServiceSpec | None = None,
):
    if model is None or set(sources) != {"reliefweb", "seerist"}:
        raise ValueError("Explicit model and both source providers required")
    active_spec = spec or mfi_service_spec()
    persistence = None
    try:
        persistence = compose_prototype_persistence(
            config,
            object_transport,
            storage_policy=active_spec.storage_policy,
            checkpoint_policy=active_spec.checkpoint_policy,
            namespaces=active_spec.namespaces,
            migrate=migrate,
            cache_ttl_seconds=cache_ttl_seconds,
            cache_max_bytes=cache_max_bytes,
            artifact_id_prefix=active_spec.artifact_id_prefix,
        )
        outbox = PostgresOutbox(persistence.repository, migrate=migrate)
        runtime = active_spec.build_runtime(
            repository=persistence.repository,
            artifacts=persistence.artifacts,
            checkpoints=persistence.checkpoints,
            executor=outbox,
            model=model,
            sources=sources,
            telemetry=telemetry,
        )
        return Execution(persistence, tasks, runtime, outbox, spec=active_spec)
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
    def from_environment(cls, environment, *, env_prefix: str = "MFI"):
        """Only the supplied server mapping; never load .env or select credentials."""
        prefix = validate_env_prefix(env_prefix)
        service_keys = (
            "POSTGRES_DSN",
            "POSTGRES_SCHEMA",
            "TASKS_PROJECT",
            "TASKS_REGION",
            "TASKS_QUEUE",
            "WORKER_URL",
            "WORKER_EMAIL",
            "WORKER_AUDIENCE",
            "WORKER_SUBJECT",
            "RECONCILER_EMAIL",
            "RECONCILER_SUBJECT",
            "RECONCILER_AUDIENCE",
            "ARTIFACT_BUCKET",
            "ARTIFACT_PREFIX",
        )
        if not environment.get("FRONTEND_ORIGIN") or any(
            not service_env(environment, prefix, key) for key in service_keys
        ):
            raise ValueError("Incomplete explicit execution server configuration")
        raw_dispatch = service_env(environment, prefix, "IMMEDIATE_DISPATCH", "false")
        if raw_dispatch not in {"true", "false"}:
            raise ValueError(f"{prefix}_IMMEDIATE_DISPATCH must be true or false")
        return cls(
            database=PostgresConfig(
                service_env(environment, prefix, "POSTGRES_DSN"),
                service_env(environment, prefix, "POSTGRES_SCHEMA"),
            ),
            tasks=execution_tasks_config(
                service_env(environment, prefix, "TASKS_PROJECT"),
                service_env(environment, prefix, "TASKS_REGION"),
                service_env(environment, prefix, "TASKS_QUEUE"),
                service_env(environment, prefix, "WORKER_URL"),
                service_env(environment, prefix, "WORKER_EMAIL"),
                service_env(environment, prefix, "WORKER_AUDIENCE"),
            ),
            bucket=service_env(environment, prefix, "ARTIFACT_BUCKET"),
            artifact_prefix=service_env(environment, prefix, "ARTIFACT_PREFIX"),
            worker_subject=service_env(environment, prefix, "WORKER_SUBJECT"),
            reconciler_email=service_env(environment, prefix, "RECONCILER_EMAIL"),
            reconciler_subject=service_env(environment, prefix, "RECONCILER_SUBJECT"),
            reconciler_audience=service_env(environment, prefix, "RECONCILER_AUDIENCE"),
            frontend_origin=environment["FRONTEND_ORIGIN"],
            artifact_cache_ttl_seconds=float(
                service_env(environment, prefix, "ARTIFACT_CACHE_TTL_SECONDS", "0")
            ),
            artifact_cache_max_bytes=int(
                service_env(environment, prefix, "ARTIFACT_CACHE_MAX_BYTES", "0")
            ),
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
    config: ServerConfig,
    *,
    role,
    storage_token,
    tasks_token,
    model,
    sources,
    migrate=False,
    spec: HitlServiceSpec | None = None,
):
    if role not in {"api", "worker", "reconciler"}:
        raise ValueError("Unknown server role")
    active_spec = spec or mfi_service_spec()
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
        spec=active_spec,
    )
    try:
        if role == "api":
            return public_app(
                execution,
                config.frontend_origin,
                runtime_mode="gcp",
                immediate_dispatch=config.immediate_dispatch,
                spec=active_spec,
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

    def __init__(
        self,
        app,
        trigger,
        *,
        path_prefixes: tuple[str, ...] = ("/mfi/", "/api/v1/mfi/"),
        excluded_suffixes: tuple[str, ...] = ("/validate-csv",),
    ):
        self.app = app
        self.trigger = trigger
        self.path_prefixes = path_prefixes
        self.excluded_suffixes = excluded_suffixes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("method") != "POST":
            return await self.app(scope, receive, send)
        path = scope.get("path", "")
        if not path.startswith(self.path_prefixes) or (
            self.excluded_suffixes and path.endswith(self.excluded_suffixes)
        ):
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


def public_app(
    execution,
    origin,
    *,
    runtime_mode="local",
    immediate_dispatch=False,
    spec: HitlServiceSpec | None = None,
):
    active_spec = spec or getattr(execution, "spec", None) or mfi_service_spec()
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
            flush_pool = ThreadPoolExecutor(
                max_workers=1,
                thread_name_prefix=f"{active_spec.service_id}-outbox-flush",
            )
        try:
            yield
        finally:
            if flush_pool is not None:
                flush_pool.shutdown(wait=True, cancel_futures=True)
                flush_pool = None
            execution.close()

    host = FastAPI(lifespan=lifespan)
    service = active_spec.create_http_service(execution.runtime, runtime_mode, origin)
    if immediate_dispatch:
        service.add_middleware(
            _PostCommitFlush,
            trigger=_trigger,
            path_prefixes=active_spec.flush_path_prefixes,
            excluded_suffixes=active_spec.flush_excluded_suffixes,
        )
    active_spec.mount_http_service(host, service)
    setattr(host.state, active_spec.state_attr, service)
    return host
