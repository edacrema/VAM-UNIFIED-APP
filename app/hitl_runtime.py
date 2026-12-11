"""Service-neutral HITL composition descriptor.

Strictly free of HTTP framework (FastAPI/Starlette) imports and import-time I/O so
application and worker processes keep inert import guarantees.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any

from app.shared.context.articles.models import SearchPolicy
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.delivery import HitlDelivery, HitlReconciler
from app.shared.infrastructure.env import validate_env_prefix
from app.shared.infrastructure.factory import compose_infrastructure
from app.shared.infrastructure.local.executor import LocalExecutor
from app.shared.infrastructure.operation_runtime import HitlOperationQueue
from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy


@dataclass(frozen=True)
class HitlServiceSpec:
    service_id: str
    service_label: str
    unavailable_code: str
    unavailable_message: str
    principal_scope_key: str
    env_prefix: str
    api_prefix: str
    artifact_id_prefix: str
    schema_name: str
    local_subdir: str | None
    storage_policy: RepositoryPolicy
    checkpoint_policy: CheckpointPolicy
    namespaces: tuple[str, ...]
    model_profiles: Mapping[str, str]
    source_policy: SearchPolicy | None
    build_runtime: Callable[..., Any]
    build_handlers: Callable[[Any], dict]
    create_http_service: Callable[[Any, str, str | None], Any]
    mount_http_service: Callable[[Any, Any], None]
    state_attr: str
    gateway_attr: str
    flush_path_prefixes: tuple[str, ...]
    flush_excluded_suffixes: tuple[str, ...] = ()
    allowed_http_methods: tuple[str, ...] = ("GET", "POST", "PUT")
    model_profile_defaults: Mapping[str, Any] = field(default_factory=dict)
    default_lease_seconds: int = 300
    delivery_budget_seconds: int = 280
    host_timeout_seconds: int = 295
    task_dispatch_deadline_seconds: int = 300
    build_queue: Callable[[Any], Any] | None = None
    build_delivery: Callable[[Any, Any, dict], Any] | None = None
    build_reconciler: Callable[[Any, Any], Any] | None = None
    worker_logger_name: str = "hitl.worker"
    execution_logger_name: str = "hitl.execution"

    def __post_init__(self) -> None:
        validate_env_prefix(self.env_prefix)
        if not self.api_prefix.startswith("/") or self.api_prefix == "/":
            raise ValueError(f"Invalid HITL service api_prefix: {self.api_prefix!r}")
        if (
            self.default_lease_seconds <= 0
            or self.delivery_budget_seconds <= 0
            or not (295 <= self.host_timeout_seconds <= 1795)
            or not (15 <= self.task_dispatch_deadline_seconds <= 1800)
            or self.delivery_budget_seconds >= self.host_timeout_seconds
            or (self.task_dispatch_deadline_seconds - self.host_timeout_seconds < 5)
        ):
            raise ValueError("Invalid HITL service lease, delivery, or host timeout envelope")

    def create_queue(self, repository):
        if self.build_queue is not None:
            return self.build_queue(repository)
        return HitlOperationQueue(
            repository,
            logger_name=self.worker_logger_name,
            default_lease_seconds=self.default_lease_seconds,
        )

    def create_delivery(self, runtime, outbox, handlers):
        if self.build_delivery is not None:
            return self.build_delivery(runtime, outbox, handlers)
        return HitlDelivery(
            runtime,
            outbox,
            handlers,
            queue=self.create_queue(runtime.repository),
            service_id=self.service_id,
            logger_name=self.execution_logger_name,
            default_lease_seconds=self.default_lease_seconds,
            delivery_budget_seconds=self.delivery_budget_seconds,
        )

    def create_reconciler(self, delivery, transport):
        if self.build_reconciler is not None:
            return self.build_reconciler(delivery, transport)
        return HitlReconciler(
            delivery,
            transport,
            service_id=self.service_id,
            logger_name=self.execution_logger_name,
        )


def _create_mfi_http(runtime, runtime_mode: str, frontend_origin: str | None):
    from app.services.mfi_drafter.http import MfiHttpConfig, create_mfi_app

    return create_mfi_app(runtime, MfiHttpConfig(runtime_mode, frontend_origin))


def _mount_mfi_http(host, service) -> None:
    from app.services.mfi_drafter.http import mount_mfi

    mount_mfi(host, service)


def _create_mb_http(runtime, runtime_mode: str, frontend_origin: str | None):
    from app.services.market_monitor.hitl.http import (
        MarketBulletinHttpConfig,
        create_market_bulletin_app,
    )

    return create_market_bulletin_app(
        runtime, MarketBulletinHttpConfig(runtime_mode, frontend_origin)
    )


def _mount_mb_http(host, service) -> None:
    from app.services.market_monitor.hitl.http import mount_market_bulletin

    mount_market_bulletin(host, service)


def _build_mb_runtime(**kwargs: Any):
    from app.services.market_monitor.hitl.runtime import MarketBulletinRuntime
    from app.shared.infrastructure.market_data import (
        PriceCacheDataAdapter,
        SqlBasketStoreAdapter,
        TradingEconomicsFxAdapter,
    )

    resolved = dict(kwargs)
    if resolved.get("price_data") is None:
        resolved["price_data"] = PriceCacheDataAdapter()
    if resolved.get("baskets") is None:
        resolved["baskets"] = SqlBasketStoreAdapter()
    if "fx_fallback" not in resolved:
        resolved["fx_fallback"] = TradingEconomicsFxAdapter()
    return MarketBulletinRuntime(**resolved)


def _create_so_http(runtime, runtime_mode: str, frontend_origin: str | None):
    from app.services.seasonal_outlook.http import (
        SeasonalHttpConfig,
        create_seasonal_outlook_app,
    )

    return create_seasonal_outlook_app(
        runtime, SeasonalHttpConfig(runtime_mode, frontend_origin)
    )


def _mount_so_http(host, service) -> None:
    from app.services.seasonal_outlook.http import mount_seasonal_outlook

    mount_seasonal_outlook(host, service)


def _build_so_runtime(**kwargs: Any):
    from app.services.seasonal_outlook.runtime import SeasonalRuntime

    return SeasonalRuntime(**kwargs)


MFI_NAMESPACES: tuple[str, ...] = (
    "mfi-preparation-v1",
    "mfi-preparation-v3",
    "mfi-review-slice-v1",
    "mfi-full-review-v1",
)


def mfi_service_spec() -> HitlServiceSpec:
    from app.services.mfi_drafter.dispatch import MfiDelivery, MfiReconciler
    from app.services.mfi_drafter.model_contracts import MODEL_PROFILES
    from app.services.mfi_drafter.operation_runtime import MfiOperationQueue
    from app.services.mfi_drafter.runtime import MfiRuntime
    from app.services.mfi_drafter.source_policy import SOURCE_POLICY
    from app.services.mfi_drafter.storage_policy import CHECKPOINT_POLICY, STORAGE_POLICY
    from app.services.mfi_drafter.worker import build_handlers

    return HitlServiceSpec(
        service_id="mfi",
        service_label="MFI",
        unavailable_code="mfi_unavailable",
        unavailable_message="MFI is not available",
        principal_scope_key="mfi_principal",
        env_prefix="MFI",
        api_prefix="/mfi",
        artifact_id_prefix="mfi",
        schema_name="mfi_structured_output",
        local_subdir=None,
        storage_policy=STORAGE_POLICY,
        checkpoint_policy=CHECKPOINT_POLICY,
        namespaces=MFI_NAMESPACES,
        model_profiles=MODEL_PROFILES,
        source_policy=SOURCE_POLICY,
        build_runtime=lambda **kwargs: MfiRuntime(**kwargs),
        build_handlers=build_handlers,
        create_http_service=_create_mfi_http,
        mount_http_service=_mount_mfi_http,
        state_attr="mfi_http",
        gateway_attr="mfi_gateway",
        flush_path_prefixes=("/mfi/", "/api/v1/mfi/"),
        flush_excluded_suffixes=("/validate-csv",),
        build_queue=MfiOperationQueue,
        build_delivery=MfiDelivery,
        build_reconciler=MfiReconciler,
        worker_logger_name="mfi.worker",
        execution_logger_name="mfi.execution",
    )


def market_bulletin_service_spec() -> HitlServiceSpec:
    from app.services.market_monitor.hitl.model_contracts import MODEL_PROFILES
    from app.services.market_monitor.hitl.source_policy import SOURCE_POLICY
    from app.services.market_monitor.hitl.storage_policy import (
        ARTIFACT_ID_PREFIX,
        CHECKPOINT_POLICY,
        MB_NAMESPACES,
        STORAGE_POLICY,
        STRUCTURED_SCHEMA_NAME,
    )
    from app.services.market_monitor.hitl.worker import build_handlers

    return HitlServiceSpec(
        service_id="market_bulletin",
        service_label="Market Bulletin",
        unavailable_code="market_bulletin_unavailable",
        unavailable_message="Market Bulletin HITL service is not available",
        principal_scope_key="mb_principal",
        env_prefix="MB",
        api_prefix="/market-bulletin",
        artifact_id_prefix=ARTIFACT_ID_PREFIX,
        schema_name=STRUCTURED_SCHEMA_NAME,
        local_subdir="market_bulletin",
        storage_policy=STORAGE_POLICY,
        checkpoint_policy=CHECKPOINT_POLICY,
        namespaces=MB_NAMESPACES,
        model_profiles=MODEL_PROFILES,
        source_policy=SOURCE_POLICY,
        build_runtime=_build_mb_runtime,
        build_handlers=build_handlers,
        create_http_service=_create_mb_http,
        mount_http_service=_mount_mb_http,
        state_attr="mb_http",
        gateway_attr="mb_gateway",
        flush_path_prefixes=(
            "/market-bulletin/sessions",
            "/api/v1/market-bulletin/sessions",
        ),
        allowed_http_methods=("GET", "POST", "PUT", "DELETE"),
        worker_logger_name="mb.worker",
        execution_logger_name="mb.execution",
    )


def seasonal_outlook_service_spec() -> HitlServiceSpec:
    from app.services.seasonal_outlook.model_contracts import (
        DEFAULT_LEASE_SECONDS,
        DELIVERY_BUDGET_SECONDS,
        HOST_TIMEOUT_SECONDS,
        MODEL_PROFILE_DEFAULTS,
        MODEL_PROFILES,
        TASK_DISPATCH_DEADLINE_SECONDS,
    )
    from app.services.seasonal_outlook.storage_policy import (
        ARTIFACT_ID_PREFIX,
        CHECKPOINT_POLICY,
        SO_NAMESPACES,
        STORAGE_POLICY,
        STRUCTURED_SCHEMA_NAME,
    )
    from app.services.seasonal_outlook.worker import build_handlers

    return HitlServiceSpec(
        service_id="seasonal_outlook",
        service_label="Seasonal Outlook",
        unavailable_code="seasonal_outlook_unavailable",
        unavailable_message="Seasonal Outlook HITL service is not available",
        principal_scope_key="so_principal",
        env_prefix="SO",
        api_prefix="/seasonal-outlook",
        artifact_id_prefix=ARTIFACT_ID_PREFIX,
        schema_name=STRUCTURED_SCHEMA_NAME,
        local_subdir="seasonal_outlook",
        storage_policy=STORAGE_POLICY,
        checkpoint_policy=CHECKPOINT_POLICY,
        namespaces=SO_NAMESPACES,
        model_profiles=MODEL_PROFILES,
        model_profile_defaults=MODEL_PROFILE_DEFAULTS,
        source_policy=None,
        default_lease_seconds=DEFAULT_LEASE_SECONDS,
        delivery_budget_seconds=DELIVERY_BUDGET_SECONDS,
        host_timeout_seconds=HOST_TIMEOUT_SECONDS,
        task_dispatch_deadline_seconds=TASK_DISPATCH_DEADLINE_SECONDS,
        build_runtime=_build_so_runtime,
        build_handlers=build_handlers,
        create_http_service=_create_so_http,
        mount_http_service=_mount_so_http,
        state_attr="so_http",
        gateway_attr="so_gateway",
        flush_path_prefixes=(
            "/seasonal-outlook/sessions",
            "/api/v1/seasonal-outlook/sessions",
        ),
        flush_excluded_suffixes=("/maps",),
        allowed_http_methods=("GET", "POST", "PUT", "DELETE"),
        worker_logger_name="so.worker",
        execution_logger_name="so.execution",
    )


_CUSTOM_SPECS: dict[str, HitlServiceSpec] = {}


def register_hitl_spec(spec: HitlServiceSpec) -> None:
    _CUSTOM_SPECS[spec.service_id] = spec


def registered_hitl_specs() -> dict[str, HitlServiceSpec]:
    return {
        "mfi": mfi_service_spec(),
        "market_bulletin": market_bulletin_service_spec(),
        "seasonal_outlook": seasonal_outlook_service_spec(),
        **_CUSTOM_SPECS,
    }


def get_hitl_spec(service_id: str = "mfi") -> HitlServiceSpec:
    specs = registered_hitl_specs()
    if service_id not in specs:
        allowed = ", ".join(sorted(specs))
        raise ValueError(f"Unknown HITL service {service_id!r}; registered: {allowed}")
    return specs[service_id]


def service_settings(settings: Settings, spec: HitlServiceSpec) -> Settings:
    if not spec.local_subdir:
        return settings
    return replace(settings, local_data_dir=settings.local_data_dir / spec.local_subdir)


def compose_local_service(spec: HitlServiceSpec, settings: Settings):
    effective = service_settings(settings, spec)
    infrastructure = compose_infrastructure(
        effective,
        storage_policy=spec.storage_policy,
        source_policy=spec.source_policy,
        model_profiles=spec.model_profiles,
        model_profile_defaults=spec.model_profile_defaults,
        checkpoint_policy=spec.checkpoint_policy,
        artifact_id_prefix=spec.artifact_id_prefix,
        env_prefix=spec.env_prefix,
        schema_name=spec.schema_name,
    )
    queue = spec.create_queue(infrastructure.repository)
    executor = LocalExecutor(
        queue,
        queue.submit,
        logger_name=spec.worker_logger_name,
        default_lease_seconds=spec.default_lease_seconds,
    )
    runtime = spec.build_runtime(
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
