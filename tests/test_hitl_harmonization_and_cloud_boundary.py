"""Item 1 regression and boundary tests: HITL harmonization & cloud compartmentalization."""

from __future__ import annotations

import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app import execution_server
from app.bootstrap import compose
from app.execution_server import Execution, ServerConfig
from app.hitl_runtime import market_bulletin_service_spec, mfi_service_spec
from app.mfi_access import configured_policy
from app.mfi_host import build_packaged_app
from app.services.mfi_drafter import schemas as mfi_s
from app.services.mfi_drafter import service as mfi_service
from app.services.mfi_drafter.dispatch import MfiDelivery, MfiReconciler
from app.services.mfi_drafter.http import MfiHttpConfig
from app.services.mfi_drafter.operation_runtime import claim as mfi_claim
from app.services.mfi_drafter.worker import build_handlers as mfi_build_handlers
from app.shared.context.articles.models import Article, SourceFailure
from app.shared.documents.rich_text.schema import CanonicalDocument
from app.shared.infrastructure import factory as infra_factory
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.dispatch import AuthenticationError, DispatchMessage
from scripts import check_architecture

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "mfi_tests/core") not in sys.path:
    sys.path.insert(0, str(ROOT / "mfi_tests/core"))

from draft_model import DraftModel  # noqa: E402
from fixtures.synthetic_mfi import SyntheticSpec, build_csv_bytes  # noqa: E402

_MINIMAL_PNG = (
    b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01"
    b"\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf"
    b"\xc0\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82"
)


class _FastChartRenderer:
    def run(self, job: dict[str, Any]) -> dict[str, Any]:
        import base64

        return {
            "image": base64.b64encode(_MINIMAL_PNG).decode("ascii"),
            "metadata": {"figure_id": job["figure_id"], "renderer": "test"},
        }

    def close(self) -> None:
        return None


class _ControlledRetriever:
    timeout = 5
    page_size = 8
    configuration: dict[str, Any] = {"mode": "test"}

    def __init__(self, *, fail: bool = False) -> None:
        self.fail = fail
        self.before_request: Any = None
        self.closed = False

    def fetch(self, **_kwargs: Any) -> tuple[Article, ...]:
        if self.fail:
            raise SourceFailure("http_failure")
        return (
            Article(
                document_id="doc-1",
                title="Synthetic market food availability update",
                content="Food availability across regional markets remained stable.",
                url="https://example.org/report-1",
                source="ReliefWeb",
            ),
        )

    def close(self) -> None:
        self.closed = True


class _DeterministicMfiModel:
    def describe(self, request: Any) -> dict[str, Any]:
        return {
            "provider": "synthetic",
            "api_backend": "openai_compatible",
            "model_id": "synthetic-mfi-model",
            "profile": request.profile,
            "temperature": 0.0,
            "max_output_tokens": request.max_output_tokens,
            "timeout_seconds": request.timeout_seconds,
        }

    def count_tokens(self, _request: Any) -> int:
        return 128

    def generate(self, request: Any) -> Any:
        import json

        payload = json.loads(request.input_text)
        output = {
            "unit_id": payload["unit"]["unit_id"],
            "analytical_constraints_sha256": payload["analytical_constraints_sha256"],
            "document": {
                "blocks": [
                    {
                        "type": "paragraph",
                        "content": [
                            {
                                "type": "text",
                                "text": f"Draft narrative for {payload['unit']['title']}.",
                            }
                        ],
                    }
                ]
            },
        }
        return SimpleNamespace(
            text=json.dumps(output),
            finish_reason="STOP",
            input_tokens=128,
            output_tokens=48,
            latency_ms=10,
        )


class _SpyExecutor:
    """Delegates worker control to LocalExecutor while recording every submit() call."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.submitted: list[tuple[str, str]] = []

    @property
    def handlers(self) -> dict[str, Any]:
        return self._inner.handlers

    def submit(self, session_id: Any, operation_id: Any) -> None:
        self.submitted.append((str(session_id), str(operation_id)))
        self._inner.submit(session_id, operation_id)

    def recover_pending(self) -> None:
        self._inner.recover_pending()

    def run_once(self, *, lease_seconds: int = 300) -> bool:
        return self._inner.run_once(lease_seconds=lease_seconds)

    def run(self) -> None:
        self._inner.run()

    def stop(self) -> None:
        self._inner.stop()


def _rich_doc(text: str) -> CanonicalDocument:
    return CanonicalDocument.model_validate(
        {"blocks": [{"type": "paragraph", "content": [{"type": "text", "text": text}]}]}
    )


def _compose_mfi_test_runtime(
    tmp_path: Path, *, fail_seerist: bool = False
) -> tuple[Any, _SpyExecutor]:
    settings = Settings("local", "http://127.0.0.1:5173", tmp_path)
    base_deps = compose(settings)
    spy_exec = _SpyExecutor(base_deps.executor)
    deps = replace(
        base_deps,
        executor=spy_exec,
        model=DraftModel(),
        sources={
            "reliefweb": _ControlledRetriever(fail=False),
            "seerist": _ControlledRetriever(fail=fail_seerist),
        },
    )
    deps.executor.handlers.update(
        mfi_build_handlers(deps, renderer_factory=_FastChartRenderer)
    )
    return deps, spy_exec


# ---------------------------------------------------------------------------
# C1, C2, C3: Cloud-neutral ServerConfig, runtime_providers, MfiHttpConfig("cloud")
# ---------------------------------------------------------------------------


def test_cloud_runtime_server_config_and_packaged_app_for_mfi_and_mb(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("SSL_CERT_FILE", raising=False)
    monkeypatch.delenv("SSL_CERT_DIR", raising=False)

    # C3: MfiHttpConfig accepts "cloud" alongside "local" and "gcp"
    mfi_http_cfg = MfiHttpConfig("cloud", "https://vam.example.org")
    assert mfi_http_cfg.runtime_mode == "cloud"

    # C1: Cloud mode ServerConfig requires zero GCP Cloud Tasks keys, zero *.iam.gserviceaccount.com,
    # and zero numeric-only subject restrictions.
    base_cloud_env = {
        "FRONTEND_ORIGIN": "https://vam.example.org",
        "RELIEFWEB_APPNAME": "vam-cloud-test",
        "SEERIST_API_KEY": "seerist-cloud-test",
        "HITL_CLOUD_RUNTIME": "cloud",
        "HITL_MODEL_PROVIDER": "openai_compatible",
        "HITL_OPENAI_BASE_URL": "https://llm.internal.example.org/v1",
        "HITL_OPENAI_API_KEY": "synthetic-cloud-key",
        "HITL_MODEL": "synthetic-cloud-model",
    }
    mfi_cloud_env = {
        **base_cloud_env,
        "MFI_POSTGRES_DSN": "postgresql://localhost/vam",
        "MFI_POSTGRES_SCHEMA": "mfi_cloud",
        "MFI_WORKER_URL": "https://mfi-worker.internal.example.org/execute",
        "MFI_WORKER_PRINCIPAL": "arn:aws:iam::123456789012:role/vam-mfi-worker",
        "MFI_WORKER_AUDIENCE": "https://mfi-worker.internal.example.org",
        "MFI_WORKER_SUBJECT": "aws:aroa123:mfi-worker",
        "MFI_RECONCILER_PRINCIPAL": "arn:aws:iam::123456789012:role/vam-mfi-reconciler",
        "MFI_RECONCILER_SUBJECT": "aws:aroa123:mfi-reconciler",
        "MFI_RECONCILER_AUDIENCE": "https://mfi-reconciler.internal.example.org",
        "MFI_ARTIFACT_BUCKET": "vam-s3-artifacts",
        "MFI_ARTIFACT_PREFIX": "mfi/prod",
        "MFI_ACCESS_POLICY": "public-shared-v1",
    }
    mb_cloud_env = {
        **base_cloud_env,
        "MB_POSTGRES_DSN": "postgresql://localhost/vam",
        "MB_POSTGRES_SCHEMA": "mb_cloud",
        "MB_WORKER_URL": "https://mb-worker.internal.example.org/execute",
        "MB_WORKER_PRINCIPAL": "arn:aws:iam::123456789012:role/vam-mb-worker",
        "MB_WORKER_AUDIENCE": "https://mb-worker.internal.example.org",
        "MB_WORKER_SUBJECT": "aws:aroa123:mb-worker",
        "MB_RECONCILER_PRINCIPAL": "arn:aws:iam::123456789012:role/vam-mb-reconciler",
        "MB_RECONCILER_SUBJECT": "aws:aroa123:mb-reconciler",
        "MB_RECONCILER_AUDIENCE": "https://mb-reconciler.internal.example.org",
        "MB_ARTIFACT_BUCKET": "vam-s3-artifacts",
        "MB_ARTIFACT_PREFIX": "market-bulletin/prod",
        "MB_ACCESS_POLICY": "public-shared-v1",
    }

    mfi_cfg = ServerConfig.from_environment(mfi_cloud_env, env_prefix="MFI")
    assert mfi_cfg.runtime_mode == "cloud"
    assert mfi_cfg.role_identity_claims("worker") == (
        "https://mfi-worker.internal.example.org",
        "arn:aws:iam::123456789012:role/vam-mfi-worker",
        "aws:aroa123:mfi-worker",
    )
    assert mfi_cfg.role_identity_claims("reconciler") == (
        "https://mfi-reconciler.internal.example.org",
        "arn:aws:iam::123456789012:role/vam-mfi-reconciler",
        "aws:aroa123:mfi-reconciler",
    )

    # Distinct worker/reconciler identities remain strictly enforced in cloud mode
    with pytest.raises(ValueError, match="distinct"):
        ServerConfig.from_environment(
            {**mfi_cloud_env, "MFI_RECONCILER_SUBJECT": "aws:aroa123:mfi-worker"},
            env_prefix="MFI",
        )

    # Uninjected cloud transports fail closed with RuntimeError (no implicit GCP fallback)
    with pytest.raises(RuntimeError, match="Cloud"):
        infra_factory.execution_transports(mfi_cfg, None, None)

    # C2: Default build_packaged_app selects CloudProviders (which has NO .token attribute)
    # and wires api / worker / reconciler end-to-end with runtime_mode="cloud".
    class _StubIdentity:
        def __init__(self, audience: str, principal: str, subject: str) -> None:
            self.claims = (audience, principal, subject)
            self.closed = False

        def authenticate(self, authorization: str | None) -> None:
            if authorization != f"Bearer {self.claims[2]}":
                raise AuthenticationError("unauthorized")

        def close(self) -> None:
            self.closed = True

    class _StubPersistence:
        def __init__(self, repo: Any, artifacts: Any, checkpoints: Any) -> None:
            self.repository = repo
            self.artifacts = artifacts
            self.checkpoints = checkpoints
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class _StubOutbox:
        def diagnostics(self) -> dict[str, int]:
            return {"pending": 0, "oldest_seconds": 0}

        def page(self, _limit: int) -> list[dict[str, Any]]:
            return []

        def read(self, _oid: str) -> None:
            return None

        def submit(self, _sid: Any, _oid: Any) -> None:
            return None

    class _StubTasks:
        def __init__(self) -> None:
            self.closed = False

        def send(self, _msg: Any) -> str:
            return "accepted"

        def close(self) -> None:
            self.closed = True

    seen_tokens: list[tuple[Any, Any]] = []
    seen_identities: list[tuple[str, str, str]] = []

    def fake_transports(config: Any, storage_token: Any, tasks_token: Any) -> tuple[Any, Any]:
        _ = config
        seen_tokens.append((storage_token, tasks_token))
        return SimpleNamespace(close=lambda: None), _StubTasks()

    def fake_identity(audience: str, principal: str, subject: str) -> _StubIdentity:
        seen_identities.append((audience, principal, subject))
        return _StubIdentity(audience, principal, subject)

    for idx, (spec, env, health_path) in enumerate(
        (
            (mfi_service_spec(), mfi_cloud_env, "/api/v1/health"),
            (market_bulletin_service_spec(), mb_cloud_env, "/api/v1/market-bulletin/health"),
        )
    ):
        local_runtime = compose(
            Settings("local", "https://vam.example.org", tmp_path / f"svc-{idx}"),
            spec=spec,
        )

        def fake_compose(
            _db: Any,
            _objects: Any,
            tasks: Any,
            *,
            model: Any,
            sources: dict[str, Any],
            spec: Any,
            _rt: Any = local_runtime,
            **_kw: Any,
        ) -> Execution:
            persistence = _StubPersistence(_rt.repository, _rt.artifacts, _rt.checkpoints)
            outbox = _StubOutbox()
            runtime = spec.build_runtime(
                repository=_rt.repository,
                artifacts=_rt.artifacts,
                checkpoints=_rt.checkpoints,
                executor=outbox,
                sources=sources,
                model=model,
            )
            return Execution(persistence, tasks, runtime, outbox, spec=spec)

        with (
            patch.object(execution_server, "execution_transports", fake_transports),
            patch.object(execution_server, "compose_execution", fake_compose),
            patch.object(execution_server, "execution_identity", fake_identity),
        ):
            # Notice: default provider_factory is used (no fake_providers override!)
            api_app = build_packaged_app(
                "api", env, policy_factory=configured_policy, spec=spec
            )
            worker_app = build_packaged_app("worker", env, spec=spec)
            reconciler_app = build_packaged_app("reconciler", env, spec=spec)

            with TestClient(api_app) as api_client:
                resp = api_client.get(health_path)
                assert resp.status_code == 200
                assert resp.json()["runtime_mode"] == "cloud"
                assert resp.json()["model_provider_configured"] is True

            with TestClient(reconciler_app) as rec_client:
                unauth = rec_client.post("/reconcile", json={"version": 1})
                assert unauth.status_code == 401
                subj = env[f"{spec.env_prefix}_RECONCILER_SUBJECT"]
                ok = rec_client.post(
                    "/reconcile",
                    content=b'{"version":1}',
                    headers={
                        "Authorization": f"Bearer {subj}",
                        "Content-Type": "application/json",
                    },
                )
                assert ok.status_code == 200
                assert ok.json()["scanned"] == 0

            with TestClient(worker_app) as wrk_client:
                assert wrk_client.get("/ready").status_code == 200

    # CloudProviders supplies no GCP metadata token (None, None)
    assert all(pair == (None, None) for pair in seen_tokens)
    assert (
        "https://mfi-worker.internal.example.org",
        "arn:aws:iam::123456789012:role/vam-mfi-worker",
        "aws:aroa123:mfi-worker",
    ) in seen_identities


# ---------------------------------------------------------------------------
# C4: Parameterized app/preflight.py (--service mfi | market_bulletin | all)
# ---------------------------------------------------------------------------


def test_preflight_supports_service_parameter_and_preserves_mfi_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app import preflight

    monkeypatch.setattr(preflight, "load_environment", lambda: ROOT)
    env = {
        "MFI_MODEL_PROVIDER": "openai_compatible",
        "MFI_OPENAI_BASE_URL": "https://mfi-llm.example.org/v1",
        "MFI_OPENAI_API_KEY": "mfi-key",
        "MFI_MODEL": "mfi-model-v1",
        "MB_MODEL_PROVIDER": "openai_compatible",
        "MB_OPENAI_BASE_URL": "https://mb-llm.example.org/v1",
        "MB_OPENAI_API_KEY": "mb-key",
        "MB_DRAFT_MODEL": "mb-draft-model-v1",
        "MB_REWRITE_MODEL": "mb-rewrite-model-v1",
    }

    mfi_report = preflight.run_preflight([], env=env)
    assert mfi_report["provider"] == "openai_compatible"
    assert mfi_report["ready"] is True
    assert mfi_report["checks"]["profiles_valid"] is True

    # Without MB_DRAFT_MODEL/MB_REWRITE_MODEL or fallback MFI_MODEL, MB preflight fails closed
    mb_missing = preflight.run_preflight(
        ["--service", "market_bulletin"],
        env={
            "MB_MODEL_PROVIDER": "openai_compatible",
            "MB_OPENAI_BASE_URL": "https://mb-llm.example.org/v1",
            "MB_OPENAI_API_KEY": "mb-key",
        },
    )
    assert mb_missing["ready"] is False
    assert mb_missing["checks"]["profiles_valid"] is False

    mb_report = preflight.run_preflight(["--service", "market_bulletin"], env=env)
    assert mb_report["provider"] == "openai_compatible"
    assert mb_report["ready"] is True
    assert mb_report["checks"]["profiles_valid"] is True

    mb_bedrock = preflight.run_preflight(
        ["--service", "market_bulletin"],
        env={
            "MB_MODEL_PROVIDER": "aws_bedrock",
            "AWS_REGION": "eu-west-1",
            "MB_DRAFT_MODEL": "anthropic.claude-sonnet-draft",
            "MB_REWRITE_MODEL": "anthropic.claude-sonnet-rewrite",
        },
    )
    assert mb_bedrock["provider"] == "aws_bedrock"
    assert mb_bedrock["checks"]["region_configured"] is True
    assert mb_bedrock["checks"]["profiles_valid"] is True

    all_report = preflight.run_preflight(["--service", "all"], env=env)
    assert all_report["ready"] is True
    assert set(all_report["services"]) >= {"mfi", "market_bulletin"}
    assert all_report["services"]["market_bulletin"]["ready"] is True


# ---------------------------------------------------------------------------
# C5: Architecture AST guards on app/*.py, price_cache removal, inert imports
# ---------------------------------------------------------------------------


def test_architecture_guards_enforce_app_root_cloud_neutrality_and_inert_imports(
    tmp_path: Path,
) -> None:
    assert not hasattr(check_architecture, "VAM_LEGACY_PROVIDER_PATHS")
    for non_provider in (
        "app/services/price_cache/config.py",
        "app/services/price_cache/sql_repository.py",
        "app/shared/config.py",
    ):
        assert "Vendor SDK outside model adapter boundary" in check_architecture.inspect_python(
            non_provider, "import google.auth\n"
        )
    assert check_architecture.check() == []

    forbidden_snippets = (
        "from app.shared.infrastructure.factory import packaged_providers\n",
        "from app.shared.infrastructure.factory import execution_tasks_config\n",
        "KEY = 'TASKS_PROJECT'\n",
        "URL = 'http://metadata.google.internal/computeMetadata/v1/'\n",
        "CRED = 'cloud-run-metadata'\n",
        "SA = 'worker@proj.iam.gserviceaccount.com'\n",
        "S3 = 's3://vam-bucket/prefix'\n",
        "app = public_app(execution, origin, runtime_mode='gcp')\n",
    )
    for target in ("app/execution_server.py", "app/mfi_host.py"):
        for snippet in forbidden_snippets:
            findings = check_architecture.inspect_python(target, snippet)
            assert findings, f"Expected check_architecture to reject {snippet!r} in {target}"

    # Symmetric AST guards across all 3 HITL drafter packages (Defect 6.5)
    drafter_targets = (
        "app/services/mfi_drafter/service.py",
        "app/services/market_monitor/service.py",
        "app/services/seasonal_outlook/service.py",
    )
    drafter_forbidden_snippets = (
        "import sqlite3\n",
        "import psycopg\n",
        "from starlette.responses import Response\n",
        "from app.mfi_host import build_packaged_app\n",
        "import app.execution_server\n",
        "import app.execution_http\n",
        "import app.mfi_entrypoint\n",
    )
    for target in drafter_targets:
        for snippet in drafter_forbidden_snippets:
            findings = check_architecture.inspect_python(target, snippet)
            assert findings, f"Expected check_architecture to reject {snippet!r} in {target}"

    # Verify inert imports without FastAPI on new/updated shared infrastructure modules
    script = """
import builtins, socket, sqlite3, threading
from pathlib import Path
from unittest.mock import patch
import dotenv
original = builtins.__import__
def no_fastapi(name, *args, **kwargs):
    if name == 'fastapi' or name.startswith('fastapi.'):
        raise AssertionError('FastAPI imported by neutral infrastructure module')
    return original(name, *args, **kwargs)
def forbidden(*args, **kwargs):
    raise AssertionError('Import triggered side effect')
with patch.object(builtins, '__import__', no_fastapi), \
     patch.object(Path, 'mkdir', forbidden), \
     patch.object(sqlite3, 'connect', forbidden), \
     patch.object(threading.Thread, 'start', forbidden), \
     patch.object(socket, 'getaddrinfo', forbidden), \
     patch.object(dotenv, 'load_dotenv', forbidden):
    from app.shared.infrastructure import factory
    from app.shared.infrastructure.gcp import server as gcp_server
    from app.shared.infrastructure.providers import cloud_runtime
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


# ---------------------------------------------------------------------------
# H1: Retrying a failed context_retry rebinds resume_operation_id + drafting retry status
# ---------------------------------------------------------------------------


def test_mfi_retrying_failed_context_retry_rebinds_resume_operation_id_and_draft_retry_status(
    tmp_path: Path,
) -> None:
    deps, _ = _compose_mfi_test_runtime(tmp_path, fail_seerist=True)
    csv_bytes = build_csv_bytes(SyntheticSpec(country="South Sudan", market_count=1))
    preview = mfi_service.validate_csv(deps, csv_bytes, uuid4())
    created = mfi_service.create_session(
        mfi_s.CreateSession(
            request_id=uuid4(),
            validated_input_id=preview.validation_id,
            input_sha256=preview.input_sha256,
        ),
        deps,
    )
    sid = created.session_id
    assert deps.executor.run_once()

    paused = mfi_service.get_session(sid, deps)
    assert paused.status == mfi_s.SessionStatus.CONTEXT_DECISION

    sources = mfi_service.get_sources(sid, deps)
    failed_sources = tuple(
        mfi_s.FailedSourceVersion(outcome_id=o.outcome_id, revision=o.revision)
        for o in sources.outcomes
        if o.status == "failed"
    )
    decided = mfi_service.source_decision(
        sid,
        mfi_s.SourceDecision(
            request_id=uuid4(),
            expected_session_revision=paused.revision,
            decision="retry_failed",
            failed_sources=failed_sources,
        ),
        deps,
    )
    op1_id = decided.operation_id
    assert deps.repository.read("source_state", sid)["resume_operation_id"] == str(op1_id)

    # Simulate op_1 failing before resolve_context_failure clears resume_operation_id
    ctx1 = mfi_claim(deps.repository, op1_id)
    assert ctx1 is not None
    ctx1.finish("failed", "storage_unavailable")
    assert mfi_service.get_session(sid, deps).status == mfi_s.SessionStatus.FAILED

    # Now Seerist recovers and analyst retries op_1 -> op_2
    deps.sources["seerist"].fail = False
    failed_session = mfi_service.get_session(sid, deps)
    retried_dict = mfi_service.retry_operation(
        sid,
        op1_id,
        mfi_s.RetryOperation(
            request_id=uuid4(),
            expected_session_revision=failed_session.revision,
            expected_operation_attempt=1,
        ),
        deps,
    )
    op2_id = UUID(str(retried_dict["operation_id"]))
    assert deps.repository.read("source_state", sid)["resume_operation_id"] == str(op2_id)

    assert deps.executor.run_once()
    op2 = mfi_service.get_operation(sid, op2_id, deps)
    ready_session = mfi_service.get_session(sid, deps)
    assert op2.status == "succeeded"
    assert ready_session.status == mfi_s.SessionStatus.READY_FOR_DRAFTING
    assert ready_session.evidence_version_id is not None

    # H1 part 2: Retrying a failed drafting operation transitions status to "drafting"
    started = mfi_service.continue_full_review(
        sid,
        mfi_s.Command(
            request_id=uuid4(),
            expected_session_revision=ready_session.revision,
        ),
        deps,
    )
    draft_op1 = UUID(str(started["operation_id"]))
    draft_ctx = mfi_claim(deps.repository, draft_op1)
    assert draft_ctx is not None
    draft_ctx.finish("failed", "model_timeout")
    failed_draft_sess = mfi_service.get_session(sid, deps)
    assert failed_draft_sess.status == mfi_s.SessionStatus.FAILED

    draft_retry = mfi_service.retry_operation(
        sid,
        draft_op1,
        mfi_s.RetryOperation(
            request_id=uuid4(),
            expected_session_revision=failed_draft_sess.revision,
            expected_operation_attempt=1,
        ),
        deps,
    )
    pending_retry_sess = mfi_service.get_session(sid, deps)
    assert pending_retry_sess.status == mfi_s.SessionStatus.DRAFTING
    assert str(pending_retry_sess.active_operation_id) == str(draft_retry["operation_id"])
    assert deps.executor.run_once()
    assert mfi_service.get_session(sid, deps).status == mfi_s.SessionStatus.REVIEW


# ---------------------------------------------------------------------------
# H2 & H4: available_actions on export/restore_output_status + executor.submit + service_id
# ---------------------------------------------------------------------------


def test_mfi_executor_submit_coverage_export_available_actions_and_delivery_service_id(
    tmp_path: Path,
) -> None:
    deps, spy_exec = _compose_mfi_test_runtime(tmp_path, fail_seerist=False)
    csv_bytes = build_csv_bytes(SyntheticSpec(country="Benin", market_count=1))
    preview = mfi_service.validate_csv(deps, csv_bytes, uuid4())
    created = mfi_service.create_session(
        mfi_s.CreateSession(
            request_id=uuid4(),
            validated_input_id=preview.validation_id,
            input_sha256=preview.input_sha256,
        ),
        deps,
    )
    sid = created.session_id
    assert (str(sid), str(created.operation_id)) in spy_exec.submitted
    assert deps.executor.run_once()

    # Start legacy 1-unit slice -> verify submit(), then upgrade via continue_full_review -> verify submit()
    ready = mfi_service.get_session(sid, deps)
    slice_start = mfi_service.start_drafting(
        sid,
        mfi_s.StartDraft(
            request_id=uuid4(),
            expected_session_revision=ready.revision,
            max_units=1,
        ),
        deps,
    )
    assert (str(sid), str(slice_start["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()

    in_slice = mfi_service.get_session(sid, deps)
    full_cont = mfi_service.continue_full_review(
        sid,
        mfi_s.Command(
            request_id=uuid4(),
            expected_session_revision=in_slice.revision,
        ),
        deps,
    )
    assert (str(sid), str(full_cont["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()

    # Exercise rewrite on the first unit -> verify submit()
    s_before_rw = mfi_service.get_session(sid, deps)
    assert s_before_rw.active_unit_id is not None
    u_detail = mfi_service.get_unit(sid, s_before_rw.active_unit_id, deps)
    assert u_detail.review_id is not None
    rw_res = mfi_service.rewrite(
        sid,
        u_detail.unit.unit_id,
        mfi_s.RewriteUnit(
            request_id=uuid4(),
            expected_session_revision=s_before_rw.revision,
            expected_unit_revision=u_detail.unit.revision,
            expected_review_id=u_detail.review_id,
            expected_evidence_version_id=s_before_rw.evidence_version_id,
            dependencies=u_detail.unit.dependencies,
            document=u_detail.working_revision.document,
            comment="Tighten analytical summary.",
        ),
        deps,
    )
    assert (str(sid), str(rw_res["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()

    # Confirm all units through the queue -> verify confirm triggers submit()
    first_unit_id: UUID | None = None
    for _ in range(25):
        curr = mfi_service.get_session(sid, deps)
        if curr.status == mfi_s.SessionStatus.QUEUE_COMPLETE:
            break
        assert curr.active_unit_id is not None
        if first_unit_id is None:
            first_unit_id = curr.active_unit_id
        detail = mfi_service.get_unit(sid, curr.active_unit_id, deps)
        confirmed = mfi_service.confirm(
            sid,
            detail.unit.unit_id,
            mfi_s.ConfirmUnit(
                request_id=uuid4(),
                expected_session_revision=curr.revision,
                expected_unit_revision=detail.unit.revision,
                expected_review_id=detail.review_id,
                expected_evidence_version_id=curr.evidence_version_id,
                dependencies=detail.unit.dependencies,
                document=detail.working_revision.document,
            ),
            deps,
        )
        assert (str(sid), str(confirmed["next_operation_id"])) in spy_exec.submitted
        assert deps.executor.run_once()

    done_review = mfi_service.get_session(sid, deps)
    assert done_review.status == mfi_s.SessionStatus.QUEUE_COMPLETE

    # Assemble Snapshot 1 -> verify submit()
    asm1 = mfi_service.assemble_report(
        sid,
        mfi_s.Command(request_id=uuid4(), expected_session_revision=done_review.revision),
        deps,
    )
    assert (str(sid), str(asm1["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()

    completed1 = mfi_service.get_session(sid, deps)
    assert completed1.status == mfi_s.SessionStatus.COMPLETED
    assert completed1.available_actions == ("reopen", "export")
    snap1_id = completed1.current_report_snapshot_id
    assert snap1_id is not None

    # H2 case A: Even if available_actions was cleared before run_export on a current snapshot,
    # run_export restores available_actions == ("reopen", "export").
    with deps.repository.transaction() as tx:
        raw_s = tx.get("sessions", sid)
        tx.put(
            "sessions",
            sid,
            {**raw_s, "revision": raw_s["revision"] + 1, "available_actions": []},
            expected=raw_s["revision"],
        )
    cleared_s = mfi_service.get_session(sid, deps)
    exp1 = mfi_service.export_report(
        sid,
        mfi_s.ExportRequest(
            request_id=uuid4(),
            expected_session_revision=cleared_s.revision,
            report_snapshot_id=snap1_id,
        ),
        deps,
    )
    assert (str(sid), str(exp1["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()
    after_exp1 = mfi_service.get_session(sid, deps)
    assert after_exp1.status == mfi_s.SessionStatus.COMPLETED
    assert after_exp1.available_actions == ("reopen", "export")

    # H2 case B: Reopen first unit -> verify submit() -> re-confirm unchanged -> assemble Snapshot 2
    # (which clears available_actions to ()) -> fail Snapshot 2 assembly -> export historical Snapshot 1
    # -> restore_output_status must restore status="review_complete" AND available_actions=("reopen",)!
    assert first_unit_id is not None
    u0 = mfi_service.get_unit(sid, first_unit_id, deps)
    reopened = mfi_service.reopen(
        sid,
        first_unit_id,
        mfi_s.ReopenUnit(
            request_id=uuid4(),
            expected_session_revision=after_exp1.revision,
            expected_unit_revision=u0.unit.revision,
            expected_evidence_version_id=after_exp1.evidence_version_id,
            dependencies=u0.unit.dependencies,
            confirmed_revision_id=u0.unit.confirmed_revision_id,
        ),
        deps,
    )
    assert (str(sid), str(reopened["operation_id"])) in spy_exec.submitted
    assert deps.executor.run_once()

    reopened_sess = mfi_service.get_session(sid, deps)
    u0_open = mfi_service.get_unit(sid, first_unit_id, deps)
    mfi_service.confirm(
        sid,
        first_unit_id,
        mfi_s.ConfirmUnit(
            request_id=uuid4(),
            expected_session_revision=reopened_sess.revision,
            expected_unit_revision=u0_open.unit.revision,
            expected_review_id=u0_open.review_id,
            expected_evidence_version_id=reopened_sess.evidence_version_id,
            dependencies=u0_open.unit.dependencies,
            document=u0_open.working_revision.document,
        ),
        deps,
    )
    assert deps.executor.run_once()
    rev_complete2 = mfi_service.get_session(sid, deps)
    assert rev_complete2.status == mfi_s.SessionStatus.QUEUE_COMPLETE

    asm2 = mfi_service.assemble_report(
        sid,
        mfi_s.Command(request_id=uuid4(), expected_session_revision=rev_complete2.revision),
        deps,
    )
    asm2_ctx = mfi_claim(deps.repository, asm2["operation_id"])
    assert asm2_ctx is not None
    asm2_ctx.finish("failed", "storage_unavailable")
    failed_asm2 = mfi_service.get_session(sid, deps)
    assert failed_asm2.status == mfi_s.SessionStatus.FAILED
    assert failed_asm2.available_actions == ()

    # Export historical Snapshot 1 while Snapshot 2 assembly is failed
    exp_hist = mfi_service.export_report(
        sid,
        mfi_s.ExportRequest(
            request_id=uuid4(),
            expected_session_revision=failed_asm2.revision,
            report_snapshot_id=snap1_id,
        ),
        deps,
    )
    assert deps.executor.run_once()
    restored_sess = mfi_service.get_session(sid, deps)
    assert restored_sess.status == mfi_s.SessionStatus.QUEUE_COMPLETE
    assert restored_sess.available_actions == ("reopen",)
    _ = exp_hist

    # Retry failed asm2 -> verify retry_operation calls executor.submit()
    retried_asm2 = mfi_service.retry_operation(
        sid,
        UUID(str(asm2["operation_id"])),
        mfi_s.RetryOperation(
            request_id=uuid4(),
            expected_session_revision=restored_sess.revision,
            expected_operation_attempt=1,
        ),
        deps,
    )
    assert (str(sid), str(retried_asm2["operation_id"])) in spy_exec.submitted

    # H4 part 2: MfiDelivery and MfiReconciler emit service="mfi" in telemetry events
    emitted: list[tuple[str, dict[str, Any]]] = []

    class _SpyTelemetry:
        def emit(self, event: str, fields: dict[str, Any]) -> None:
            emitted.append((event, dict(fields)))

    class _EmptyOutbox:
        def diagnostics(self) -> dict[str, int]:
            return {"pending": 0, "oldest_seconds": 0}

        def page(self, _limit: int) -> list[dict[str, Any]]:
            return []

        def read(self, oid: str) -> dict[str, str]:
            return {"operation_id": oid, "session_id": str(sid)}

    deps_with_tel = replace(deps, telemetry=_SpyTelemetry())
    delivery = MfiDelivery(deps_with_tel, _EmptyOutbox(), deps.executor.handlers)
    reconciler = MfiReconciler(delivery, SimpleNamespace(send=lambda _m: "accepted"))
    reconciler.run_batch()
    delivery.deliver(
        DispatchMessage(
            session_id=str(sid),
            operation_id=str(created.operation_id),
            generation=str(uuid4()),
        )
    )
    assert ("outbox_pending", {"service": "mfi", "pending": 0, "oldest_seconds": 0}) in emitted
    assert any(
        ev == "delivery_duplicate" and fields.get("service") == "mfi"
        for ev, fields in emitted
    )
