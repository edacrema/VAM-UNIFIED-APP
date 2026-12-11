"""Explicit server composition; no discovery, fallback or remote calls on import.

Hosts pass model/source providers and credential callables they own. The shared
infrastructure factory constructs platform object and task transports. Tests inject
transports through compose_execution, never through environment-driven bypasses.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.execution_http import create_private_app
from app.hitl_runtime import MFI_NAMESPACES, HitlServiceSpec, mfi_service_spec
from app.shared.infrastructure.factory import (
    ServerConfig,
    compose_prototype_persistence,
    execution_identity,
    execution_transports,
)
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
    active_spec = spec or mfi_service_spec()
    if model is None:
        raise ValueError("Explicit model and both source providers required")
    if active_spec.source_policy is not None and set(sources) != {"reliefweb", "seerist"}:
        raise ValueError("Explicit model and both source providers required")
    if active_spec.source_policy is None and sources:
        raise ValueError("Service forbids external article source providers")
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


def create_server(
    config: ServerConfig,
    *,
    role,
    storage_token=None,
    tasks_token=None,
    model,
    sources,
    migrate=False,
    spec: HitlServiceSpec | None = None,
):
    if role not in {"api", "worker", "reconciler"}:
        raise ValueError("Unknown server role")
    active_spec = spec or mfi_service_spec()
    task_deadline = getattr(getattr(config, "tasks", None), "dispatch_deadline", None)
    if (
        config.host_timeout != active_spec.host_timeout_seconds
        or active_spec.delivery_budget_seconds >= config.host_timeout
        or (
            task_deadline is not None
            and (
                task_deadline != active_spec.task_dispatch_deadline_seconds
                or not (config.host_timeout < task_deadline <= 1800)
            )
        )
    ):
        raise ValueError("Server timing configuration does not match HITL service contract")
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
                runtime_mode=getattr(config, "runtime_mode", "gcp"),
                immediate_dispatch=config.immediate_dispatch,
                spec=active_spec,
            )
        audience, principal, subject = config.role_identity_claims(role)
        identity = execution_identity(audience, principal, subject)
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
