"""Resolve runtime infrastructure only at the composition root."""

from collections.abc import Mapping
from dataclasses import dataclass

from app.shared.context.articles.models import SearchPolicy
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.providers.registry import (
    REGISTERED_PROVIDERS as REGISTERED_PROVIDERS,
)
from app.shared.infrastructure.providers.registry import (
    create_model_provider as create_model_provider,
)
from app.shared.infrastructure.providers.registry import inspect_model_provider
from app.shared.infrastructure.telemetry import Telemetry
from app.shared.llm.structured_types import ModelProvider
from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy
from app.shared.persistence.ports import ArtifactStore, CheckpointFactory, Repository


@dataclass(frozen=True)
class Infrastructure:
    repository: Repository
    artifacts: ArtifactStore
    checkpoints: CheckpointFactory
    sources: dict
    model: ModelProvider | None = None
    telemetry: Telemetry | None = None


def compose_prototype_persistence(
    config,
    transport,
    *,
    storage_policy,
    checkpoint_policy,
    namespaces,
    migrate=False,
    cache_ttl_seconds: float = 0.0,
    cache_max_bytes: int = 0,
    artifact_id_prefix: str = "mfi",
):
    from app.shared.infrastructure.gcp.prototype import PrototypePersistence

    return PrototypePersistence(
        config,
        transport,
        storage_policy=storage_policy,
        checkpoint_policy=checkpoint_policy,
        namespaces=namespaces,
        migrate=migrate,
        cache_ttl_seconds=cache_ttl_seconds,
        cache_max_bytes=cache_max_bytes,
        artifact_id_prefix=artifact_id_prefix,
    )


def inspect_model_configuration(
    *,
    profiles: Mapping[str, str],
    backend: str = "developer",
    provider: str | None = None,
    env_prefix: str = "MFI",
):
    selected = provider if provider is not None else backend
    return inspect_model_provider(selected, profiles=profiles, env_prefix=env_prefix)


def execution_tasks_config(*args, **kwargs):
    from app.shared.infrastructure.gcp.tasks import TasksConfig

    return TasksConfig(*args, **kwargs)


def execution_transports(config, storage_token, tasks_token):
    from app.shared.infrastructure.gcp.gcs_transport import GCSJsonTransport
    from app.shared.infrastructure.gcp.tasks import CloudTasksTransport

    objects = GCSJsonTransport(config.bucket, config.artifact_prefix, storage_token)
    try:
        return objects, CloudTasksTransport(config.tasks, tasks_token)
    except BaseException:
        objects.close()
        raise


def execution_identity(audience, email, subject):
    from app.shared.infrastructure.gcp.identity import GoogleIdentity

    return GoogleIdentity(audience, email, subject)


def packaged_providers(
    environment,
    *,
    profiles,
    source_policy,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
):
    from app.shared.infrastructure.gcp.runtime import ProductionProviders

    return ProductionProviders(
        environment,
        profiles=profiles,
        source_policy=source_policy,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )


def cloud_providers(
    environment,
    *,
    profiles,
    source_policy,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
):
    from app.shared.infrastructure.providers.cloud_runtime import CloudProviders

    return CloudProviders(
        environment,
        profiles=profiles,
        source_policy=source_policy,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )


def compose_infrastructure(
    settings: Settings,
    *,
    storage_policy: RepositoryPolicy,
    checkpoint_policy: CheckpointPolicy,
    source_policy: SearchPolicy,
    model_profiles: Mapping[str, str],
    artifact_id_prefix: str = "mfi",
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
) -> Infrastructure:
    if settings.mode == "gcp":
        from app.shared.infrastructure.gcp.factory import compose_gcp

        return compose_gcp()
    if settings.mode != "local":
        raise RuntimeError(
            "Cloud infrastructure composition requires an explicit cloud host entrypoint "
            "(for example, cloud_providers with explicit persistence and dispatch adapters)"
        )
    import os

    from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
    from app.shared.infrastructure.local.artifacts import LocalArtifacts
    from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
    from app.shared.infrastructure.local.repository import SQLiteRepository

    model = create_model_provider(
        None,
        profiles=model_profiles,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )
    artifacts = LocalArtifacts(
        settings.local_data_dir / "artifacts",
        id_prefix=artifact_id_prefix,
    )
    repository = SQLiteRepository(
        settings.local_data_dir / "domain.sqlite", artifacts, policy=storage_policy
    )
    return Infrastructure(
        model=model,
        repository=repository,
        artifacts=artifacts,
        checkpoints=SQLiteCheckpoints(
            settings.local_data_dir / "checkpoints", policy=checkpoint_policy
        ),
        sources={
            "reliefweb": ReliefWebRetriever(
                os.environ.get("RELIEFWEB_APPNAME", ""), policy=source_policy
            ),
            "seerist": SeeristRetriever(
                os.environ.get("SEERIST_API_KEY", ""), policy=source_policy
            ),
        },
    )
