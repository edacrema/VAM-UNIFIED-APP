"""GCP Cloud Run, Cloud Tasks, and Google OIDC server configuration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.dispatch import https_url
from app.shared.infrastructure.env import service_env, validate_env_prefix
from app.shared.infrastructure.gcp.tasks import TasksConfig
from app.shared.infrastructure.postgres.database import PostgresConfig


@dataclass(frozen=True)
class GcpServerConfig:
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
    runtime_mode: Literal["gcp"] = "gcp"

    @classmethod
    def from_environment(
        cls,
        environment,
        *,
        env_prefix: str = "MFI",
        host_timeout: int = 295,
        dispatch_deadline: int = 300,
    ):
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
            tasks=TasksConfig(
                service_env(environment, prefix, "TASKS_PROJECT"),
                service_env(environment, prefix, "TASKS_REGION"),
                service_env(environment, prefix, "TASKS_QUEUE"),
                service_env(environment, prefix, "WORKER_URL"),
                service_env(environment, prefix, "WORKER_EMAIL"),
                service_env(environment, prefix, "WORKER_AUDIENCE"),
                dispatch_deadline=dispatch_deadline,
            ),
            bucket=service_env(environment, prefix, "ARTIFACT_BUCKET"),
            artifact_prefix=service_env(environment, prefix, "ARTIFACT_PREFIX"),
            worker_subject=service_env(environment, prefix, "WORKER_SUBJECT"),
            reconciler_email=service_env(environment, prefix, "RECONCILER_EMAIL"),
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
        task_deadline = getattr(self.tasks, "dispatch_deadline", None)
        if (
            type(self.host_timeout) is not int
            or self.shutdown_grace != 8
            or self.concurrency != 1
            or not (295 <= self.host_timeout <= 1795)
            or type(task_deadline) is not int
            or not (self.host_timeout < task_deadline <= 1800)
            or (task_deadline - self.host_timeout < 5)
        ):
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
        Settings.from_environment(
            {"LOCAL_MODE": "false", "FRONTEND_ORIGIN": self.frontend_origin}
        )
        https_url(self.reconciler_audience)
        if not self.worker_subject.isdecimal() or not self.reconciler_subject.isdecimal():
            raise ValueError("Explicit numeric machine subjects required")
        if self.runtime_mode != "gcp":
            raise ValueError("GcpServerConfig requires runtime_mode='gcp'")

    def role_identity_claims(self, role: str) -> tuple[str, str, str]:
        if role == "worker":
            return (self.tasks.audience, self.tasks.service_account, self.worker_subject)
        if role == "reconciler":
            return (self.reconciler_audience, self.reconciler_email, self.reconciler_subject)
        raise ValueError("Unknown server role")
