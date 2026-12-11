"""Cloud-neutral provider bundle for non-GCP (e.g., AWS ECS/Bedrock) deployments."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.dispatch import https_url
from app.shared.infrastructure.env import service_env, shared_env, validate_env_prefix
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.providers.registry import (
    create_model_provider,
    normalize_provider_name,
)


@dataclass(frozen=True)
class CloudServerConfig:
    """Cloud-neutral execution server configuration without GCP Cloud Tasks or numeric OIDC coupling."""

    database: PostgresConfig
    bucket: str
    artifact_prefix: str
    worker_url: str
    worker_principal: str
    worker_audience: str
    worker_subject: str
    reconciler_principal: str
    reconciler_subject: str
    reconciler_audience: str
    frontend_origin: str
    host_timeout: int = 295
    shutdown_grace: int = 8
    concurrency: int = 1
    artifact_cache_ttl_seconds: float = 0.0
    artifact_cache_max_bytes: int = 0
    immediate_dispatch: bool = False
    runtime_mode: Literal["cloud"] = "cloud"

    @classmethod
    def from_environment(
        cls,
        environment: Mapping[str, str],
        *,
        env_prefix: str = "MFI",
        host_timeout: int = 295,
        dispatch_deadline: int = 300,
    ) -> CloudServerConfig:
        prefix = validate_env_prefix(env_prefix)
        if (
            type(dispatch_deadline) is not int
            or not (15 <= dispatch_deadline <= 1800)
            or type(host_timeout) is not int
            or (dispatch_deadline - host_timeout < 5)
        ):
            raise ValueError("Unsupported worker time/concurrency contract")
        worker_principal = service_env(environment, prefix, "WORKER_PRINCIPAL") or service_env(
            environment, prefix, "WORKER_EMAIL"
        )
        reconciler_principal = service_env(
            environment, prefix, "RECONCILER_PRINCIPAL"
        ) or service_env(environment, prefix, "RECONCILER_EMAIL")
        required_keys = (
            "POSTGRES_DSN",
            "POSTGRES_SCHEMA",
            "WORKER_URL",
            "WORKER_AUDIENCE",
            "WORKER_SUBJECT",
            "RECONCILER_SUBJECT",
            "RECONCILER_AUDIENCE",
            "ARTIFACT_BUCKET",
            "ARTIFACT_PREFIX",
        )
        if (
            not environment.get("FRONTEND_ORIGIN")
            or not worker_principal
            or not reconciler_principal
            or any(not service_env(environment, prefix, key) for key in required_keys)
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
            bucket=service_env(environment, prefix, "ARTIFACT_BUCKET"),
            artifact_prefix=service_env(environment, prefix, "ARTIFACT_PREFIX"),
            worker_url=service_env(environment, prefix, "WORKER_URL"),
            worker_principal=worker_principal,
            worker_audience=service_env(environment, prefix, "WORKER_AUDIENCE"),
            worker_subject=service_env(environment, prefix, "WORKER_SUBJECT"),
            reconciler_principal=reconciler_principal,
            reconciler_subject=service_env(environment, prefix, "RECONCILER_SUBJECT"),
            reconciler_audience=service_env(environment, prefix, "RECONCILER_AUDIENCE"),
            frontend_origin=environment["FRONTEND_ORIGIN"],
            host_timeout=host_timeout,
            artifact_cache_ttl_seconds=float(
                service_env(environment, prefix, "ARTIFACT_CACHE_TTL_SECONDS", "0")
            ),
            artifact_cache_max_bytes=int(
                service_env(environment, prefix, "ARTIFACT_CACHE_MAX_BYTES", "0")
            ),
            immediate_dispatch=raw_dispatch == "true",
        )

    def __post_init__(self) -> None:
        if (
            type(self.host_timeout) is not int
            or self.shutdown_grace != 8
            or self.concurrency != 1
            or not (295 <= self.host_timeout <= 1795)
        ):
            raise ValueError("Unsupported worker time/concurrency contract")
        if self.artifact_cache_ttl_seconds < 0 or self.artifact_cache_max_bytes < 0:
            raise ValueError("Invalid artifact cache bounds")
        if not self.bucket.strip() or not self.artifact_prefix.strip():
            raise ValueError("Explicit artifact bucket and prefix required")
        if (
            not self.worker_principal.strip()
            or not self.reconciler_principal.strip()
            or not self.worker_subject.strip()
            or not self.reconciler_subject.strip()
        ):
            raise ValueError("Explicit machine principals and subjects required")
        https_url(self.worker_url)
        https_url(self.worker_audience)
        https_url(self.reconciler_audience)
        if (
            self.reconciler_principal == self.worker_principal
            or self.reconciler_subject == self.worker_subject
        ):
            raise ValueError("Worker and reconciler must use distinct identities")
        if self.reconciler_audience == self.worker_audience:
            raise ValueError("Worker and reconciler must use distinct audiences")
        Settings.from_environment(
            {
                "LOCAL_MODE": "false",
                "FRONTEND_ORIGIN": self.frontend_origin,
                "HITL_CLOUD_RUNTIME": "cloud",
            }
        )
        if self.runtime_mode != "cloud":
            raise ValueError("CloudServerConfig requires runtime_mode='cloud'")

    def role_identity_claims(self, role: str) -> tuple[str, str, str]:
        if role == "worker":
            return (self.worker_audience, self.worker_principal, self.worker_subject)
        if role == "reconciler":
            return (self.reconciler_audience, self.reconciler_principal, self.reconciler_subject)
        raise ValueError("Unknown server role")


class CloudProviders:
    """Explicit cloud-agnostic model + article-source bundle without GCP metadata coupling."""

    def __init__(
        self,
        environment: Mapping[str, str],
        *,
        profiles,
        source_policy,
        profile_defaults=None,
        env_prefix: str = "MFI",
        schema_name: str = "mfi_structured_output",
    ) -> None:
        prefix = validate_env_prefix(env_prefix)
        raw_provider = shared_env(
            environment, prefix, "MODEL_PROVIDER", "", explicit_empty_wins=True
        ).strip()
        provider_name = normalize_provider_name(raw_provider)
        if provider_name not in {"aws_bedrock", "openai_compatible", "vertex_maas"}:
            raise ValueError(
                f"CloudProviders requires {prefix}_MODEL_PROVIDER in aws_bedrock, openai_compatible, vertex_maas"
            )
        if source_policy is not None and (
            not environment.get("RELIEFWEB_APPNAME") or not environment.get("SEERIST_API_KEY")
        ):
            raise ValueError("Incomplete explicit source provider configuration")
        self.closed = False
        self.sources = {}
        try:
            self.model = create_model_provider(
                provider_name,
                profiles=profiles,
                profile_defaults=profile_defaults,
                environment=environment,
                env_prefix=prefix,
                schema_name=schema_name,
            )
            if source_policy is not None:
                self.sources["reliefweb"] = ReliefWebRetriever(
                    environment["RELIEFWEB_APPNAME"], policy=source_policy
                )
                self.sources["seerist"] = SeeristRetriever(
                    environment["SEERIST_API_KEY"], policy=source_policy
                )
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            for source in self.sources.values():
                source.close()
