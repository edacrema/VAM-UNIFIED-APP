"""Resolve runtime infrastructure only at the composition root."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from app.shared.context.articles.models import SearchPolicy
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.env import shared_env, validate_env_prefix
from app.shared.infrastructure.gcp.server import GcpServerConfig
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


def cloud_runtime_mode(
    environment: Mapping[str, str], *, env_prefix: str = "MFI"
) -> Literal["gcp", "cloud"]:
    prefix = validate_env_prefix(env_prefix)
    mode = shared_env(environment, prefix, "CLOUD_RUNTIME", "gcp").strip().lower()
    if mode not in {"gcp", "cloud"}:
        raise ValueError(f"{prefix}_CLOUD_RUNTIME must be 'gcp' or 'cloud'")
    return mode  # type: ignore[return-value]


@dataclass(frozen=True)
class ServerConfig(GcpServerConfig):
    """Execution server configuration boundary dispatching GCP vs. cloud-neutral mode."""

    @classmethod
    def from_environment(
        cls,
        environment,
        *,
        env_prefix: str = "MFI",
        host_timeout: int = 295,
        dispatch_deadline: int = 300,
    ):
        if cloud_runtime_mode(environment, env_prefix=env_prefix) == "cloud":
            from app.shared.infrastructure.providers.cloud_runtime import CloudServerConfig

            return CloudServerConfig.from_environment(
                environment,
                env_prefix=env_prefix,
                host_timeout=host_timeout,
                dispatch_deadline=dispatch_deadline,
            )
        return super().from_environment(
            environment,
            env_prefix=env_prefix,
            host_timeout=host_timeout,
            dispatch_deadline=dispatch_deadline,
        )


def execution_server_config(
    environment,
    *,
    env_prefix: str = "MFI",
    host_timeout: int = 295,
    dispatch_deadline: int = 300,
):
    return ServerConfig.from_environment(
        environment,
        env_prefix=env_prefix,
        host_timeout=host_timeout,
        dispatch_deadline=dispatch_deadline,
    )


def inspect_model_configuration(
    *,
    profiles: Mapping[str, str],
    backend: str = "developer",
    provider: str | None = None,
    environment: Mapping[str, str] | None = None,
    env_prefix: str = "MFI",
    profile_defaults: Mapping[str, Any] | None = None,
):
    selected = provider if provider is not None else backend
    return inspect_model_provider(
        selected,
        profiles=profiles,
        environment=environment,
        env_prefix=env_prefix,
        profile_defaults=profile_defaults,
    )


def execution_tasks_config(*args, **kwargs):
    from app.shared.infrastructure.gcp.tasks import TasksConfig

    return TasksConfig(*args, **kwargs)


def execution_transports(config, storage_token=None, tasks_token=None):
    if getattr(config, "runtime_mode", "gcp") == "cloud":
        raise RuntimeError(
            "Cloud runtime object and task transports are not configured; "
            "inject explicit cloud transports or set CLOUD_RUNTIME=gcp"
        )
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
    profile_defaults: Mapping[str, Any] | None = None,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
):
    from app.shared.infrastructure.gcp.runtime import ProductionProviders

    return ProductionProviders(
        environment,
        profiles=profiles,
        source_policy=source_policy,
        profile_defaults=profile_defaults,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )


def cloud_providers(
    environment,
    *,
    profiles,
    source_policy,
    profile_defaults: Mapping[str, Any] | None = None,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
):
    from app.shared.infrastructure.providers.cloud_runtime import CloudProviders

    return CloudProviders(
        environment,
        profiles=profiles,
        source_policy=source_policy,
        profile_defaults=profile_defaults,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )


def runtime_providers(
    environment,
    *,
    profiles,
    source_policy,
    profile_defaults: Mapping[str, Any] | None = None,
    env_prefix: str = "MFI",
    schema_name: str = "mfi_structured_output",
):
    if cloud_runtime_mode(environment, env_prefix=env_prefix) == "cloud":
        return cloud_providers(
            environment,
            profiles=profiles,
            source_policy=source_policy,
            profile_defaults=profile_defaults,
            env_prefix=env_prefix,
            schema_name=schema_name,
        )
    return packaged_providers(
        environment,
        profiles=profiles,
        source_policy=source_policy,
        profile_defaults=profile_defaults,
        env_prefix=env_prefix,
        schema_name=schema_name,
    )


def compose_infrastructure(
    settings: Settings,
    *,
    storage_policy: RepositoryPolicy,
    checkpoint_policy: CheckpointPolicy,
    source_policy: SearchPolicy | None,
    model_profiles: Mapping[str, str],
    model_profile_defaults: Mapping[str, Any] | None = None,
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
        profile_defaults=model_profile_defaults,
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
    sources = (
        {
            "reliefweb": ReliefWebRetriever(
                os.environ.get("RELIEFWEB_APPNAME", ""), policy=source_policy
            ),
            "seerist": SeeristRetriever(
                os.environ.get("SEERIST_API_KEY", ""), policy=source_policy
            ),
        }
        if source_policy is not None
        else {}
    )
    return Infrastructure(
        model=model,
        repository=repository,
        artifacts=artifacts,
        checkpoints=SQLiteCheckpoints(
            settings.local_data_dir / "checkpoints", policy=checkpoint_policy
        ),
        sources=sources,
    )
