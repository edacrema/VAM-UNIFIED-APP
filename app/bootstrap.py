"""Application composition, with explicit dependency injection for tests."""

from dataclasses import dataclass, replace

from app.environment import load_environment
from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
from app.services.mfi_drafter.operation_runtime import MfiOperationQueue
from app.services.mfi_drafter.runtime import MfiRuntime
from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.factory import compose_infrastructure, compose_prototype_persistence
from app.shared.infrastructure.local.executor import LocalExecutor


def compose(settings: Settings) -> MfiRuntime:
    infrastructure = compose_infrastructure(
        settings,
        storage_policy=STORAGE_POLICY,
        source_policy=SOURCE_POLICY,
        model_profiles=MODEL_PROFILES,
        checkpoint_policy=CHECKPOINT_POLICY,
    )
    queue = MfiOperationQueue(infrastructure.repository)
    executor = LocalExecutor(queue, queue.submit)
    runtime = MfiRuntime(
        repository=infrastructure.repository,
        artifacts=infrastructure.artifacts,
        checkpoints=infrastructure.checkpoints,
        executor=executor,
        sources=infrastructure.sources,
        model=infrastructure.model,
        telemetry=infrastructure.telemetry,
    )
    executor.recover_pending()
    return runtime


def compose_persistence_prototype(config, transport, *, model, sources, migrate=False):
    """Explicit phase-5 wiring; caller owns resources and injected providers.

    No environment discovery, dispatch cloud, or simulated provider fallback.
    Returned persistence.close() is idempotent and must be called by the host.
    """
    persistence = compose_prototype_persistence(
        config,
        transport,
        storage_policy=STORAGE_POLICY,
        checkpoint_policy=CHECKPOINT_POLICY,
        namespaces=(
            "mfi-preparation-v1",
            "mfi-preparation-v3",
            "mfi-review-slice-v1",
            "mfi-full-review-v1",
        ),
        migrate=migrate,
    )
    queue = MfiOperationQueue(persistence.repository)
    runtime = MfiRuntime(
        repository=persistence.repository,
        artifacts=persistence.artifacts,
        checkpoints=persistence.checkpoints,
        executor=LocalExecutor(queue, queue.submit),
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
    settings: Settings | None = None, dependencies: MfiRuntime | None = None
) -> Application:
    if settings is None:
        backend_directory = load_environment()
        configured = Settings.from_environment()
        if not configured.local_data_dir.is_absolute():
            configured = replace(
                configured,
                local_data_dir=(backend_directory / configured.local_data_dir).resolve(),
            )
    else:
        # Explicit settings/dependencies remain independent of private local files.
        configured = settings
    return Application(
        configured, dependencies if dependencies is not None else compose(configured)
    )
