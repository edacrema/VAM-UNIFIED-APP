"""Application composition, with explicit dependency injection for tests."""

from dataclasses import dataclass, replace
from typing import Any

from app.environment import load_environment
from app.hitl_runtime import HitlServiceSpec, compose_local_service, mfi_service_spec
from app.services.mfi_drafter.runtime import MfiRuntime
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.factory import compose_prototype_persistence
from app.shared.infrastructure.local.executor import LocalExecutor


def compose(settings: Settings, *, spec: HitlServiceSpec | None = None) -> Any:
    return compose_local_service(spec or mfi_service_spec(), settings)


def compose_persistence_prototype(
    config,
    transport,
    *,
    model,
    sources,
    migrate=False,
    spec: HitlServiceSpec | None = None,
):
    """Explicit phase-5 wiring; caller owns resources and injected providers.

    No environment discovery, dispatch cloud, or simulated provider fallback.
    Returned persistence.close() is idempotent and must be called by the host.
    """
    active_spec = spec or mfi_service_spec()
    persistence = compose_prototype_persistence(
        config,
        transport,
        storage_policy=active_spec.storage_policy,
        checkpoint_policy=active_spec.checkpoint_policy,
        namespaces=active_spec.namespaces,
        migrate=migrate,
        artifact_id_prefix=active_spec.artifact_id_prefix,
    )
    queue = active_spec.create_queue(persistence.repository)
    runtime = active_spec.build_runtime(
        repository=persistence.repository,
        artifacts=persistence.artifacts,
        checkpoints=persistence.checkpoints,
        executor=LocalExecutor(
            queue,
            queue.submit,
            logger_name=active_spec.worker_logger_name,
            default_lease_seconds=active_spec.default_lease_seconds,
        ),
        sources=sources,
        model=model,
    )
    try:
        runtime.executor.recover_pending()
    except BaseException:
        persistence.close()
        raise
    return runtime, persistence


@dataclass(frozen=True)
class Application:
    settings: Settings
    dependencies: MfiRuntime


def bootstrap(
    settings: Settings | None = None,
    dependencies: Any | None = None,
    *,
    spec: HitlServiceSpec | None = None,
) -> Application:
    active_spec = spec or mfi_service_spec()
    if settings is None:
        backend_directory = load_environment()
        configured = Settings.from_environment(env_prefix=active_spec.env_prefix)
        if not configured.local_data_dir.is_absolute():
            configured = replace(
                configured,
                local_data_dir=(backend_directory / configured.local_data_dir).resolve(),
            )
    else:
        # Explicit settings/dependencies remain independent of private local files.
        configured = settings
    return Application(
        configured,
        dependencies if dependencies is not None else compose(configured, spec=active_spec),
    )
