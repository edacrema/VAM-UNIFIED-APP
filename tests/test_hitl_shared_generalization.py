"""Phase 0 contract and regression tests for multi-service HITL infrastructure generalization."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.bootstrap import compose
from app.execution_server import ServerConfig
from app.hitl_runtime import HitlServiceSpec, compose_local_service, mfi_service_spec
from app.mfi_access import AccessBoundary, configured_policy
from app.mfi_host import configure_optional_hitl_service, configure_optional_mfi
from app.shared.context.articles.models import SearchPolicy
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.delivery import HitlDelivery, HitlReconciler
from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.env import service_env, shared_env, validate_env_prefix
from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
from app.shared.infrastructure.gcp.gcs_transport import GCSJsonTransport
from app.shared.infrastructure.gcp.runtime import ProductionProviders
from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.infrastructure.local.executor import MultiServiceLocalWorker
from app.shared.infrastructure.local.repository import SQLiteRepository
from app.shared.infrastructure.operation_runtime import HitlOperationQueue
from app.shared.infrastructure.postgres.database import PostgresConfig
from app.shared.infrastructure.providers.bedrock import BedrockConverseProvider
from app.shared.infrastructure.providers.cloud_runtime import CloudProviders
from app.shared.infrastructure.providers.openai_compatible import OpenAICompatibleProvider
from app.shared.infrastructure.providers.registry import (
    create_model_provider,
    inspect_model_provider,
)
from app.shared.infrastructure.providers.vertex_maas import VertexMaaSProvider
from app.shared.persistence.policy import CheckpointPolicy, RepositoryPolicy
from app.shared.persistence.ports import StorageConflict, StorageError
from app.shared.types import ArtifactRef, Record

ROOT = Path(__file__).resolve().parents[1]

_TEST_SEARCH_POLICY = SearchPolicy(
    reliefweb_query="market OR prices",
    seerist_queries=(("market", "prices"),),
    maximum_records=8,
    limit_error="source_limit_exceeded",
    user_agent="vam-hitl-test/1.0",
)


class _TestModelRequest(Record):
    profile: str
    instructions: str
    input_text: str
    response_schema: dict[str, Any]
    max_output_tokens: int
    timeout_seconds: int


class _InMemoryObjectTransport:
    def __init__(self) -> None:
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.closed = False

    def create(self, identity: str, content: bytes, mime_type: str) -> None:
        _ = mime_type
        if identity not in self.objects:
            self.objects[identity] = (bytes(content), "1")

    def read(self, identity: str, generation: str | None, size: int) -> tuple[bytes, str]:
        if identity not in self.objects:
            raise StorageError("missing")
        data, gen = self.objects[identity]
        if len(data) != size or (generation is not None and generation != gen):
            raise StorageError("mismatch")
        return data, gen

    def close(self) -> None:
        self.closed = True


def _mock_http_client() -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(lambda _req: httpx.Response(200)))


def test_env_helpers_isolate_service_keys_and_fallback_shared_keys():
    validate_env_prefix("MFI")
    validate_env_prefix("MB")
    with pytest.raises(ValueError):
        validate_env_prefix("mb-lower")

    env = {
        "MFI_POSTGRES_SCHEMA": "mfi_prod",
        "HITL_POSTGRES_SCHEMA": "mb_wrong",
        "MFI_MODEL": "mfi-model",
        "HITL_MODEL": "hitl-model",
        "MB_MODEL": "mb-model",
        "HITL_TEMPERATURE": "0.2",
        "MFI_REASONING_EFFORT": "medium",
        "HITL_MODEL_PROVIDER": "openai_compatible",
        "MB_MODEL_PROVIDER": "",
    }
    assert service_env(env, "MB", "POSTGRES_SCHEMA") == ""
    assert (
        service_env({**env, "MB_POSTGRES_SCHEMA": "mb_prod"}, "MB", "POSTGRES_SCHEMA") == "mb_prod"
    )
    assert shared_env(env, "MB", "MODEL") == "mb-model"
    assert shared_env(env, "MB", "TEMPERATURE") == "0.2"
    assert shared_env(env, "MB", "REASONING_EFFORT") == "medium"
    assert shared_env(env, "MB", "MODEL_PROVIDER", explicit_empty_wins=True) == ""
    assert shared_env(env, "SO", "MODEL_PROVIDER", explicit_empty_wins=True) == "openai_compatible"

    settings = Settings.from_environment(
        {
            "LOCAL_MODE": "false",
            "FRONTEND_ORIGIN": "https://vam.example.org",
            "HITL_CLOUD_RUNTIME": "cloud",
        },
        env_prefix="MB",
    )
    assert settings.mode == "cloud"


def test_postgres_config_and_gcs_transport_accept_service_namespaces_and_reject_unsafe_values():
    assert PostgresConfig("postgresql://localhost/db").schema == "mfi_prototype"
    assert PostgresConfig("postgresql://localhost/db", "mb_prod_2026").schema == "mb_prod_2026"
    assert PostgresConfig("postgresql://localhost/db", "so_staging").schema == "so_staging"
    for bad_schema in ("public", "pg_catalog", "price_cache", "market_bulletin", "mb_" + "a" * 37):
        with pytest.raises(ValueError):
            PostgresConfig("postgresql://localhost/db", bad_schema)

    for good_prefix in (
        "phase5/run_1",
        "mfi/prod",
        "market-bulletin/prod",
        "market-bulletin/staging/v1",
        "seasonal-outlook/prod",
    ):
        transport = GCSJsonTransport(
            "valid-bucket-name", good_prefix, lambda: "tok", client=_mock_http_client()
        )
        transport.close()

    for bad_prefix in (
        "unprefixed/run",
        "market-bulletin/",
        "/market-bulletin/prod",
        "market-bulletin/../escape",
        "phase5/a/b/c",
    ):
        with pytest.raises(ValueError):
            GCSJsonTransport(
                "valid-bucket-name", bad_prefix, lambda: "tok", client=_mock_http_client()
            )


def test_sqlite_repository_honors_custom_policy_collections(tmp_path):
    policy = RepositoryPolicy(
        immutable_collections=frozenset({"mb_revisions", "mb_confirmations"}),
        schema_version=1,
        application_id=0x4D423230,
        operation_collection="mb_operations",
        session_collection="mb_sessions",
        confirmation_collection="mb_confirmations",
    )
    artifacts = GCSArtifacts(_InMemoryObjectTransport(), id_prefix="mb")
    repo = SQLiteRepository(tmp_path / "mb.sqlite", artifacts, policy=policy)

    # Missing session rejected by policy-driven trigger
    with pytest.raises(StorageConflict), repo.transaction() as tx:
        tx.put("mb_operations", "op-1", {"session_id": "s-1", "status": "pending"})

    with repo.transaction() as tx:
        tx.put("mb_sessions", "s-1", {"session_id": "s-1", "revision": 0})
        tx.put("mb_operations", "op-1", {"session_id": "s-1", "status": "pending"})
        tx.put("mb_confirmations", "c-1", {"session_id": "s-1", "request_id": "req-1"})
        tx.put("mb_revisions", "r-1", {"session_id": "s-1", "text": "locked"})

    # Second active operation on same session rejected
    with pytest.raises(StorageConflict), repo.transaction() as tx:
        tx.put("mb_operations", "op-2", {"session_id": "s-1", "status": "running"})

    # Duplicate confirmation request_id rejected
    with pytest.raises(StorageConflict), repo.transaction() as tx:
        tx.put("mb_confirmations", "c-2", {"session_id": "s-1", "request_id": "req-1"})

    # Immutable update rejected
    with pytest.raises(StorageConflict), repo.transaction() as tx:
        tx.put("mb_revisions", "r-1", {"session_id": "s-1", "revision": 1}, expected=0)

    sessions, cursor = repo.list_sessions(None, 10)
    assert [s["session_id"] for s in sessions] == ["s-1"]
    assert cursor is None


def test_artifact_stores_enforce_service_id_prefix(tmp_path):
    payload = b"market bulletin frozen table"
    digest = hashlib.sha256(payload).hexdigest()

    mb_gcs = GCSArtifacts(_InMemoryObjectTransport(), id_prefix="mb")
    mfi_gcs = GCSArtifacts(_InMemoryObjectTransport())

    mb_ref = mb_gcs.put_immutable(payload, "text/csv")
    mfi_ref = mfi_gcs.put_immutable(payload, "text/csv")
    assert mb_ref.artifact_id == uuid5(NAMESPACE_URL, "mb:sha256:" + digest)
    assert mfi_ref.artifact_id == uuid5(NAMESPACE_URL, "mfi:sha256:" + digest)
    assert mb_ref.artifact_id != mfi_ref.artifact_id
    assert mb_gcs.read_verified(mb_ref) == payload

    with pytest.raises(StorageError, match="identity/hash mismatch"):
        mb_gcs.read_verified(mfi_ref)

    mb_local = LocalArtifacts(tmp_path / "mb-artifacts", id_prefix="mb")
    target = mb_local.path(mb_ref.artifact_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(payload)
    assert mb_local.read_verified(mb_ref) == payload
    with pytest.raises(StorageError, match="identity/hash mismatch"):
        mb_local.read_verified(
            ArtifactRef(
                artifact_id=mfi_ref.artifact_id,
                sha256=digest,
                size=len(payload),
                mime_type="text/csv",
            )
        )


def test_providers_support_mb_prefix_fallback_and_custom_schema_name(monkeypatch):
    # Prevent sandbox PermissionError if host shell sets external SSL_CERT_FILE
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)

    profiles = {"mb_draft": "DRAFT", "mb_rewrite": "REWRITE"}
    captured: list[dict] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "choices": [{"finish_reason": "stop", "message": {"content": '{"ok":true}'}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 6},
            },
        )

    env = {
        "HITL_MODEL_PROVIDER": "openai_compatible",
        "MFI_OPENAI_BASE_URL": "https://api.synthetic.invalid/v1",
        "HITL_OPENAI_API_KEY": "shared-hitl-key",
        "MFI_MODEL": "fallback-mfi-model",
        "MB_DRAFT_MODEL": "mb-override-draft-model",
        "HITL_TEMPERATURE": "0.3",
    }
    provider = OpenAICompatibleProvider(
        profiles=profiles,
        environment=env,
        transport=httpx.MockTransport(handler),
        env_prefix="MB",
        schema_name="mb_structured_output",
    )
    req = _TestModelRequest(
        profile="mb_draft",
        instructions="Draft JSON.",
        input_text="{}",
        response_schema={"type": "object", "properties": {"ok": {"type": "boolean"}}},
        max_output_tokens=256,
        timeout_seconds=30,
    )
    assert provider.describe(req)["model_id"] == "mb-override-draft-model"
    assert provider.profile("mb_rewrite").model == "fallback-mfi-model"
    assert provider.profile("mb_rewrite").temperature == 0.3

    provider.generate(req)
    assert captured[0]["response_format"]["json_schema"]["name"] == "mb_structured_output"

    via_registry = create_model_provider(
        None,
        profiles=profiles,
        environment=env,
        env_prefix="MB",
        schema_name="mb_structured_output",
    )
    assert isinstance(via_registry, OpenAICompatibleProvider)
    assert inspect_model_provider(None, profiles=profiles, environment=env, env_prefix="MB")[
        "ready"
    ]

    maas = VertexMaaSProvider(
        profiles=profiles,
        environment={
            "VERTEX_PROJECT_ID": "vam-project",
            "VERTEX_LOCATION": "europe-west4",
            "HITL_MODEL": "qwen-maas",
        },
        token_provider=lambda: "tok",
        env_prefix="MB",
        schema_name="mb_structured_output",
    )
    assert maas.profile("mb_draft").model == "qwen-maas"

    bedrock = BedrockConverseProvider(
        profiles=profiles,
        environment={"AWS_REGION": "eu-west-1", "HITL_MODEL": "claude-sonnet"},
        client_factory=lambda _t: None,
        env_prefix="MB",
    )
    assert bedrock.profile("mb_draft").model == "claude-sonnet"

    cloud_bundle = CloudProviders(
        {
            **env,
            "RELIEFWEB_APPNAME": "vam-test",
            "SEERIST_API_KEY": "seerist-test",
        },
        profiles=profiles,
        source_policy=_TEST_SEARCH_POLICY,
        env_prefix="MB",
        schema_name="mb_structured_output",
    )
    cloud_bundle.close()

    gcp_bundle = ProductionProviders(
        {
            **env,
            "HITL_CREDENTIAL_PROVIDER": "cloud-run-metadata",
            "HITL_RUNTIME_EMAIL": "mb-worker@vam-project.iam.gserviceaccount.com",
            "HITL_RUNTIME_PROJECT": "vam-project",
            "RELIEFWEB_APPNAME": "vam-test",
            "SEERIST_API_KEY": "seerist-test",
        },
        profiles=profiles,
        source_policy=_TEST_SEARCH_POLICY,
        env_prefix="MB",
        schema_name="mb_structured_output",
    )
    gcp_bundle.close()


@dataclass(frozen=True)
class _SyntheticMbRuntime:
    repository: object
    artifacts: object
    checkpoints: object
    executor: object
    sources: dict
    model: object = None
    telemetry: object = None


def _synthetic_mb_spec() -> HitlServiceSpec:
    def _create_http(runtime, runtime_mode: str, origin: str | None) -> FastAPI:
        _ = origin
        sub = FastAPI()
        sub.state.mb_runtime = runtime

        @sub.get("/market-bulletin/health")
        def health():
            return {"service": "market_bulletin", "runtime_mode": runtime_mode}

        @sub.get("/market-bulletin/sessions")
        def list_sessions():
            sessions, _ = runtime.repository.list_sessions(None, 20)
            return {"sessions": sessions}

        return sub

    return HitlServiceSpec(
        service_id="market_bulletin",
        service_label="Market Bulletin",
        unavailable_code="market_bulletin_unavailable",
        unavailable_message="Market Bulletin is not available",
        principal_scope_key="mb_principal",
        env_prefix="MB",
        api_prefix="/market-bulletin",
        artifact_id_prefix="mb",
        schema_name="mb_structured_output",
        local_subdir="market_bulletin",
        storage_policy=RepositoryPolicy(
            immutable_collections=frozenset({"revisions", "confirmations", "operation_results"}),
            schema_version=1,
            application_id=0x4D423230,
            operation_collection="operations",
            session_collection="sessions",
            confirmation_collection="confirmations",
        ),
        checkpoint_policy=CheckpointPolicy(default_namespace="mb-preparation-v1", schema_version=1),
        namespaces=("mb-preparation-v1", "mb-full-review-v1"),
        model_profiles={"mb_draft": "DRAFT"},
        source_policy=_TEST_SEARCH_POLICY,
        build_runtime=lambda **kwargs: _SyntheticMbRuntime(**kwargs),
        build_handlers=lambda _rt: {"prepare": lambda _ctx: "succeeded"},
        create_http_service=_create_http,
        mount_http_service=lambda host, service: host.include_router(service.router),
        state_attr="mb_http",
        gateway_attr="mb_gateway",
        flush_path_prefixes=("/market-bulletin/", "/api/v1/market-bulletin/"),
        flush_excluded_suffixes=("/validate-scope",),
        allowed_http_methods=("GET", "POST", "PUT", "DELETE"),
        worker_logger_name="mb.worker",
        execution_logger_name="mb.execution",
    )


def test_multi_service_local_composition_queue_delivery_and_composite_gateway(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)
    monkeypatch.setenv("MFI_MODEL_PROVIDER", "")
    settings = Settings("local", "http://127.0.0.1:5173", tmp_path)
    mb_spec = _synthetic_mb_spec()

    mfi_runtime = compose(settings)
    mb_runtime = compose_local_service(mb_spec, settings)

    assert (tmp_path / "domain.sqlite").is_file()
    assert (tmp_path / "market_bulletin" / "domain.sqlite").is_file()

    seen: list[str] = []
    mfi_runtime.executor.handlers["prepare"] = (
        lambda ctx: seen.append(f"mfi:{ctx.session_id}") or "succeeded"
    )
    mb_runtime.executor.handlers["prepare"] = (
        lambda ctx: seen.append(f"mb:{ctx.session_id}") or "succeeded"
    )

    for label, repo in (("mfi-s1", mfi_runtime.repository), ("mb-s1", mb_runtime.repository)):
        op_id = str(uuid4())
        with repo.transaction() as tx:
            tx.put(
                "sessions",
                label,
                {
                    "session_id": label,
                    "revision": 0,
                    "active_operation_id": op_id,
                    "status": "preparing",
                    "evidence_version_id": None,
                },
            )
            tx.put(
                "operations",
                op_id,
                {
                    "operation_id": op_id,
                    "session_id": label,
                    "revision": 0,
                    "kind": "prepare",
                    "status": "pending",
                    "expected_session_revision": 0,
                    "evidence_version_id": None,
                },
            )

    multi = MultiServiceLocalWorker([mfi_runtime.executor, mb_runtime.executor])
    assert multi.run_once() is True
    assert multi.run_once() is True
    assert multi.run_once() is False
    assert seen == ["mfi:mfi-s1", "mb:mb-s1"]

    # Verify HitlDelivery + HitlReconciler over generic fake outbox
    mb_s2 = str(uuid4())
    op2 = str(uuid4())
    with mb_runtime.repository.transaction() as tx:
        tx.put(
            "sessions",
            mb_s2,
            {
                "session_id": mb_s2,
                "revision": 0,
                "active_operation_id": op2,
                "status": "preparing",
                "evidence_version_id": None,
            },
        )
        tx.put(
            "operations",
            op2,
            {
                "operation_id": op2,
                "session_id": mb_s2,
                "revision": 0,
                "kind": "prepare",
                "status": "pending",
                "expected_session_revision": 0,
                "evidence_version_id": None,
            },
        )

    class _FakeOutbox:
        def __init__(self) -> None:
            self.done_ids: list[str] = []

        def diagnostics(self):
            return {"pending": 1, "oldest_seconds": 0}

        def read(self, oid):
            return {"operation_id": oid, "session_id": mb_s2} if oid == op2 else None

        def page(self, _limit):
            return [{"operation_id": op2, "session_id": mb_s2, "revision": 0}]

        def claim(self, oid):
            return {"operation_id": oid, "revision": 1, "generation": str(uuid4()), "attempts": 1}

        def complete_send(self, _claim, _outcome):
            return None

        def done(self, row):
            self.done_ids.append(row["operation_id"])
            return True

    class _FakeTransport:
        def __init__(self) -> None:
            self.messages: list[DispatchMessage] = []

        def send(self, msg: DispatchMessage) -> str:
            self.messages.append(msg)
            return "accepted"

    fake_outbox = _FakeOutbox()
    fake_transport = _FakeTransport()
    delivery = HitlDelivery(
        mb_runtime,
        fake_outbox,
        {"prepare": lambda _ctx: "succeeded"},
        queue=HitlOperationQueue(mb_runtime.repository),
        service_id="market_bulletin",
    )
    reconciler = HitlReconciler(delivery, fake_transport)
    counts = reconciler.run_batch()
    assert counts["sent"] == 1
    status_code, outcome = delivery.deliver(fake_transport.messages[0])
    assert (status_code, outcome) == (204, "succeeded")

    # Verify composite /api/v1 gateway isolates MFI_ENABLED and MB_ENABLED independently
    host = FastAPI()
    env_mb_only = {
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(tmp_path / "host-data"),
        "FRONTEND_ORIGIN": "http://127.0.0.1:5173",
        "MFI_ENABLED": "false",
        "MB_ENABLED": "true",
    }
    configure_optional_mfi(host, env_mb_only)
    configure_optional_hitl_service(host, mb_spec, env_mb_only)

    with TestClient(host) as client:
        mfi_res = client.get("/api/v1/mfi/sessions")
        assert mfi_res.status_code == 503
        assert mfi_res.json()["error"]["code"] == "mfi_unavailable"

        mb_res = client.get("/api/v1/market-bulletin/health")
        assert mb_res.status_code == 200
        assert mb_res.json() == {"service": "market_bulletin", "runtime_mode": "local"}

    # Verify reverse: MFI enabled, MB disabled -> MB OPTIONS advertises DELETE and GET returns 503
    host2 = FastAPI()
    env_mfi_only = {
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(tmp_path / "host-data-2"),
        "FRONTEND_ORIGIN": "http://127.0.0.1:5173",
        "MFI_ENABLED": "true",
        "MB_ENABLED": "false",
    }
    configure_optional_mfi(host2, env_mfi_only)
    configure_optional_hitl_service(host2, mb_spec, env_mfi_only)

    with TestClient(host2) as client2:
        assert client2.get("/api/v1/health").status_code == 200
        mb_503 = client2.get(
            "/api/v1/market-bulletin/sessions",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert mb_503.status_code == 503
        assert mb_503.json()["error"]["code"] == "market_bulletin_unavailable"
        opt = client2.options(
            "/api/v1/market-bulletin/sessions",
            headers={"Origin": "http://127.0.0.1:5173"},
        )
        assert opt.status_code == 200
        assert "DELETE" in opt.headers["access-control-allow-methods"]


def test_server_config_and_access_policy_never_cross_pollinate_between_services():
    mfi_env = {
        "MFI_POSTGRES_DSN": "host=127.0.0.1 dbname=vam",
        "MFI_POSTGRES_SCHEMA": "mfi_prod",
        "MFI_TASKS_PROJECT": "vam",
        "MFI_TASKS_REGION": "europe-west3",
        "MFI_TASKS_QUEUE": "mfi-queue",
        "MFI_WORKER_URL": "https://mfi-worker.invalid/execute",
        "MFI_WORKER_EMAIL": "mfi-worker@vam.iam.gserviceaccount.com",
        "MFI_WORKER_AUDIENCE": "https://mfi-worker.invalid",
        "MFI_WORKER_SUBJECT": "111",
        "MFI_RECONCILER_EMAIL": "mfi-rec@vam.iam.gserviceaccount.com",
        "MFI_RECONCILER_SUBJECT": "222",
        "MFI_RECONCILER_AUDIENCE": "https://mfi-rec.invalid",
        "MFI_ARTIFACT_BUCKET": "vam-bucket",
        "MFI_ARTIFACT_PREFIX": "phase5/prod",
        "MFI_ACCESS_POLICY": "public-shared-v1",
        "FRONTEND_ORIGIN": "https://vam.invalid",
    }
    # Even with complete MFI_* env, MB ServerConfig and MB access policy must fail closed
    with pytest.raises(ValueError, match="Incomplete"):
        ServerConfig.from_environment(mfi_env, env_prefix="MB")
    with pytest.raises(ValueError, match="MB access policy"):
        configured_policy(mfi_env, env_prefix="MB")

    mb_env = {
        **{k.replace("MFI_", "MB_", 1): v for k, v in mfi_env.items() if k.startswith("MFI_")},
        "MB_POSTGRES_SCHEMA": "mb_prod",
        "MB_ARTIFACT_PREFIX": "market-bulletin/prod",
        "MB_ACCESS_POLICY": "deny-all-v1",
        "FRONTEND_ORIGIN": "https://vam.invalid",
    }
    cfg = ServerConfig.from_environment(mb_env, env_prefix="MB")
    assert cfg.database.schema == "mb_prod"
    assert cfg.artifact_prefix == "market-bulletin/prod"

    sub = FastAPI()

    @sub.get("/ping")
    def ping():
        return {"ok": True}

    sub.add_middleware(
        AccessBoundary,
        policy=configured_policy(mb_env, env_prefix="MB"),
        service_label="Market Bulletin",
        scope_key="mb_principal",
    )
    res = TestClient(sub).get("/ping")
    assert res.status_code == 403
    assert res.json()["error"]["message"] == "Market Bulletin access is not authorized"
    assert mfi_service_spec().env_prefix == "MFI"


def test_new_phase0_modules_keep_inert_imports_without_fastapi(tmp_path):
    script = """
import builtins, socket, sqlite3, threading
from pathlib import Path
from unittest.mock import patch
import dotenv
original = builtins.__import__
def no_fastapi(name, *args, **kwargs):
    if name == 'fastapi' or name.startswith('fastapi.'):
        raise AssertionError('FastAPI imported by neutral runtime module')
    return original(name, *args, **kwargs)
def forbidden(*args, **kwargs):
    raise AssertionError('Import triggered side effect')
with patch.object(builtins, '__import__', no_fastapi), \
     patch.object(Path, 'mkdir', forbidden), \
     patch.object(sqlite3, 'connect', forbidden), \
     patch.object(threading.Thread, 'start', forbidden), \
     patch.object(socket, 'getaddrinfo', forbidden), \
     patch.object(dotenv, 'load_dotenv', forbidden):
    from app.shared.infrastructure import env, operation_runtime, delivery
    from app import hitl_runtime, bootstrap
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONPATH": str(ROOT), "PYTHON_DOTENV_DISABLED": "1"},
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert list(tmp_path.iterdir()) == []
