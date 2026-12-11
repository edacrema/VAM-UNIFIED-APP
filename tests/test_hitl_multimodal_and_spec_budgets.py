"""Phase A verification: multimodal ModelProvider adapters, seasonal_map citations, and spec budgets."""

from __future__ import annotations

import base64
import hashlib
import json
import time
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from pydantic import Field

from app.execution_http import create_private_app
from app.execution_server import compose_execution
from app.hitl_runtime import mfi_service_spec
from app.services.seasonal_outlook.science import evidence_contract as ec
from app.services.seasonal_outlook.science import report_contract as rc
from app.shared.documents.rich_text.codec import validate_citations
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    Paragraph,
    SourceCitation,
    Text,
)
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.delivery import HitlDelivery
from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.factory import compose_infrastructure
from app.shared.infrastructure.gcp.llm import GeminiProvider
from app.shared.infrastructure.gcp.response_schema import seasonal_vertex_schema
from app.shared.infrastructure.local.executor import LocalExecutor, MultiServiceLocalWorker
from app.shared.infrastructure.operation_runtime import HitlOperationQueue
from app.shared.infrastructure.providers.bedrock import BedrockConverseProvider
from app.shared.infrastructure.providers.cloud_runtime import CloudProviders
from app.shared.infrastructure.providers.openai_compatible import OpenAICompatibleProvider
from app.shared.infrastructure.providers.vertex_maas import VertexMaaSProvider
from app.shared.llm.structured_types import (
    ContentPart,
    ImageContentPart,
    ModelProfileDefaults,
    TextContentPart,
    extract_request_parts,
)
from app.shared.persistence.records import record
from app.shared.types import Record

PNG_1X1 = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
)
PNG_1X1_B64 = base64.b64encode(PNG_1X1).decode("ascii")
PNG_1X1_SHA = hashlib.sha256(PNG_1X1).hexdigest()


class SampleMultimodalRequest(Record):
    profile: str = "so_vision"
    instructions: str = "Read climate maps strictly from visual input."
    input_text: str = '{"region":"eastern_africa"}'
    parts: tuple[ContentPart, ...] | None = None
    response_schema: dict[str, Any] = Field(
        default_factory=lambda: {
            "type": "object",
            "properties": {"summary": {"type": "string"}},
            "required": ["summary"],
        }
    )
    max_output_tokens: int = 32768
    timeout_seconds: int = 600


def _sample_parts() -> tuple[ContentPart, ...]:
    return (
        TextContentPart(text='{"region":"eastern_africa","figure_ids":["f01"]}'),
        TextContentPart(text='{"figure_id":"f01","metadata_note":"NMME MAM precip"}'),
        ImageContentPart(mime_type="image/png", data_b64=PNG_1X1_B64, sha256=PNG_1X1_SHA),
    )


def test_source_citation_supports_seasonal_map_without_altering_peer_openapi(
    tmp_path: Path,
) -> None:
    root = Path(__file__).resolve().parents[1]
    src_id = uuid4()
    citation = SourceCitation(
        source_id=src_id,
        label="S1",
        provider="seasonal_map",
        title="Northern Kenya: Above-average MAM rainfall (55-65%)",
        source="fig_01 · forecast · MAM 2026",
    )
    doc = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Headline"), Text(text=" "), Citation(source_id=src_id))),
            Paragraph(content=(Text(text="Body text."), Text(text=" "), Citation(source_id=src_id))),
        )
    )
    validate_citations(doc, (citation,))

    # Verify both MFI and Market Bulletin OpenAPI contracts remain byte-identical.
    from app.hitl_runtime import compose_local_service, market_bulletin_service_spec
    from app.services.market_monitor.hitl.http import (
        MarketBulletinHttpConfig,
        canonical_openapi as mb_canonical_openapi,
        create_market_bulletin_app,
    )
    from app.services.mfi_drafter.http import (
        MfiHttpConfig,
        canonical_openapi as mfi_canonical_openapi,
        create_mfi_app,
    )

    mfi_spec = mfi_service_spec()
    mfi_runtime = compose_local_service(
        mfi_spec,
        Settings(mode="local", local_data_dir=tmp_path / "mfi", frontend_origin=None),
    )
    mfi_app = create_mfi_app(mfi_runtime, MfiHttpConfig("local", None))
    expected_mfi = json.loads((root / "contracts/openapi-v1.json").read_text(encoding="utf-8"))
    assert mfi_canonical_openapi(mfi_app) == expected_mfi

    mb_spec = market_bulletin_service_spec()
    mb_runtime = compose_local_service(
        mb_spec,
        Settings(mode="local", local_data_dir=tmp_path / "mb", frontend_origin=None),
    )
    mb_app = create_market_bulletin_app(mb_runtime, MarketBulletinHttpConfig("local", None))
    expected_mb = json.loads((root / "contracts/market-bulletin-openapi-v1.json").read_text(encoding="utf-8"))
    assert mb_canonical_openapi(mb_app) == expected_mb


def _reference_seasonal_vertex_schema(schema: dict[str, Any]) -> dict[str, Any]:
    """Exact frozen reference projection from original Seasonal calls.vertex_schema."""
    definitions = schema.get("$defs", {})
    allowed = {
        "type",
        "description",
        "enum",
        "format",
        "items",
        "minItems",
        "maxItems",
        "minimum",
        "maximum",
        "properties",
        "required",
        "anyOf",
        "nullable",
        "propertyOrdering",
    }

    def walk(node: Any, trail: tuple[str, ...] = ()) -> Any:
        if isinstance(node, list):
            return [walk(x, trail) for x in node]
        if not isinstance(node, dict):
            return node
        if "$ref" in node:
            ref = node["$ref"]
            if not ref.startswith("#/$defs/") or ref in trail:
                raise ValueError("Unsupported or recursive schema reference")
            node = {
                **definitions[ref.rsplit("/", 1)[-1]],
                **{k: v for k, v in node.items() if k != "$ref"},
            }
            trail = (*trail, ref)
        node = dict(node)
        if "const" in node:
            node["enum"] = [node.pop("const")]
        result = {
            k: (
                {name: walk(v, trail) for name, v in value.items()}
                if k == "properties"
                else walk(value, trail)
            )
            for k, value in node.items()
            if k in allowed
        }
        if "properties" in result:
            result["propertyOrdering"] = list(result["properties"])
        return result

    return walk(schema)


def test_seasonal_vertex_schema_matches_legacy_calls_across_all_dynamic_contracts() -> None:
    pack = {
        "case_id": "so_test",
        "figure_ids": ["fig_01", "fig_02"],
        "calendar": [
            {"season_id": "mam", "mode": "future_only"},
            {"season_id": "ond", "mode": "excluded"},
        ],
    }
    prev_evidence = {
        "case_id": "so_test",
        "maps": [
            {
                "figure_id": "fig_01",
                "readability": "readable",
                "product_kind": "forecast",
                "signals": [{"evidence_id": "fig_01__v1__s001"}],
            },
            {
                "figure_id": "fig_02",
                "readability": "readable",
                "product_kind": "forecast",
                "signals": [],
            },
        ],
    }
    review = {
        "maps": [
            {"figure_id": "fig_01", "issues": [{"issue_id": "fig_01__r001"}]},
            {"figure_id": "fig_02", "issues": []},
        ]
    }
    for stage in ("extraction", "review", "refinement", "feedback"):
        lookup = ec.aliases(
            pack,
            None if stage == "extraction" else prev_evidence,
            review if stage == "refinement" else None,
        )
        raw_schema = ec.schema(stage, lookup).model_json_schema()
        assert seasonal_vertex_schema(raw_schema) == _reference_seasonal_vertex_schema(raw_schema)

    report_state = {
        "pack": pack,
        "evidence": prev_evidence,
        "initial_analysis": {"paragraphs": [{"block_id": "p1"}, {"block_id": "p2"}]},
    }
    for model_cls in (rc.draft_schema(report_state), rc.review_schema(report_state)):
        raw_schema = model_cls.model_json_schema()
        assert seasonal_vertex_schema(raw_schema) == _reference_seasonal_vertex_schema(raw_schema)


def test_bedrock_multimodal_wire_and_token_count() -> None:
    captured: dict[str, Any] = {}

    class FakeBedrockClient:
        def converse(self, **kwargs: Any) -> dict[str, Any]:
            captured.update(kwargs)
            return {
                "output": {
                    "message": {
                        "content": [
                            {
                                "toolUse": {
                                    "name": "emit_structured_output",
                                    "input": {"summary": "MAM wet signal"},
                                }
                            }
                        ]
                    }
                },
                "stopReason": "tool_use",
                "usage": {"inputTokens": 412, "outputTokens": 28},
                "ResponseMetadata": {"RequestId": "req-123"},
            }

    provider = BedrockConverseProvider(
        profiles={"so_vision": "VISION"},
        profile_defaults={
            "so_vision": ModelProfileDefaults(
                default_temperature=1.0,
                default_thinking_level="high",
            )
        },
        environment={
            "AWS_REGION": "eu-west-1",
            "SO_VISION_MODEL": "eu.anthropic.claude-sonnet-4-5-v1:0",
        },
        client_factory=lambda _timeout: FakeBedrockClient(),
        env_prefix="SO",
    )
    req = SampleMultimodalRequest(parts=_sample_parts())
    assert extract_request_parts(req) is not None

    tokens = provider.count_tokens(req)
    assert tokens > 4096
    resp = provider.generate(req)
    assert json.loads(resp.text) == {"summary": "MAM wet signal"}
    assert captured["inferenceConfig"]["temperature"] == 1.0
    assert "additionalModelRequestFields" not in captured
    content_blocks = captured["messages"][0]["content"]
    assert len(content_blocks) == 3
    assert content_blocks[0] == {"text": '{"region":"eastern_africa","figure_ids":["f01"]}'}
    assert content_blocks[1] == {"text": '{"figure_id":"f01","metadata_note":"NMME MAM precip"}'}
    assert content_blocks[2] == {
        "image": {"format": "png", "source": {"bytes": PNG_1X1}}
    }


def test_openai_compatible_and_vertex_maas_multimodal_wire_and_token_count() -> None:
    captured_bodies: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-1",
                "choices": [
                    {
                        "finish_reason": "stop",
                        "message": {"content": '{"summary":"OpenAI multimodal ok"}'},
                    }
                ],
                "usage": {"prompt_tokens": 300, "completion_tokens": 18},
            },
        )

    transport = httpx.MockTransport(handler)
    defaults = {
        "so_vision": ModelProfileDefaults(
            default_temperature=1.0,
            default_thinking_level="high",
        )
    }
    openai_provider = OpenAICompatibleProvider(
        profiles={"so_vision": "VISION"},
        profile_defaults=defaults,
        environment={
            "SO_OPENAI_BASE_URL": "https://api.example.test/v1",
            "SO_OPENAI_API_KEY": "sk-test",
            "SO_VISION_MODEL": "gpt-4.1",
        },
        transport=transport,
        env_prefix="SO",
        schema_name="so_structured_output",
    )
    req = SampleMultimodalRequest(parts=_sample_parts())
    assert openai_provider.count_tokens(req) > 4096
    out = openai_provider.generate(req)
    assert json.loads(out.text) == {"summary": "OpenAI multimodal ok"}
    sent = captured_bodies[-1]
    assert sent["model"] == "gpt-4.1"
    assert sent["temperature"] == 1.0
    assert sent["reasoning_effort"] == "high"
    user_content = sent["messages"][1]["content"]
    assert user_content == [
        {"type": "text", "text": '{"region":"eastern_africa","figure_ids":["f01"]}'},
        {"type": "text", "text": '{"figure_id":"f01","metadata_note":"NMME MAM precip"}'},
        {
            "type": "image_url",
            "image_url": {"url": f"data:image/png;base64,{PNG_1X1_B64}"},
        },
    ]

    maas_provider = VertexMaaSProvider(
        profiles={"so_vision": "VISION"},
        profile_defaults=defaults,
        environment={
            "VERTEX_PROJECT_ID": "test-project-123",
            "VERTEX_LOCATION": "global",
            "VERTEX_ACCESS_TOKEN": "ya29.testtoken",
            "SO_VISION_MODEL": "meta/llama-4-maverick",
        },
        transport=transport,
        env_prefix="SO",
        schema_name="so_structured_output",
    )
    maas_out = maas_provider.generate(req)
    assert json.loads(maas_out.text) == {"summary": "OpenAI multimodal ok"}
    assert captured_bodies[-1]["model"] == "meta/llama-4-maverick"
    assert captured_bodies[-1]["reasoning_effort"] == "high"


def test_gemini_process_provider_forwards_multimodal_parts_and_seasonal_profile_defaults(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_stdin: dict[str, Any] = {}

    class FakeCompleted:
        returncode = 0
        stdout = json.dumps(
            {
                "schema_version": "1",
                "text": '{"summary":"vertex ok"}',
                "finish_reason": "STOP",
                "input_tokens": 500,
                "output_tokens": 40,
                "latency_ms": 120,
            }
        )
        stderr = ""

    monkeypatch.setenv("VERTEX_PROJECT_ID", "seasonal-proj")
    monkeypatch.setenv("VERTEX_LOCATION", "global")
    monkeypatch.setattr(
        "app.shared.infrastructure.gemini.process.runtime_command",
        lambda _exe, _runner, _env: ["python", "fake_runner.py"],
    )

    def fake_run(args: Any, *, input: str, **kwargs: Any) -> FakeCompleted:
        captured_stdin.update(json.loads(input))
        return FakeCompleted()

    monkeypatch.setattr("subprocess.run", fake_run)

    provider = GeminiProvider(
        profiles={"so_vision": "VISION"},
        profile_defaults={
            "so_vision": ModelProfileDefaults(
                default_model="gemini-3.1-pro-preview",
                default_temperature=1.0,
                default_thinking_level="high",
                include_thoughts=False,
                media_resolution="MEDIA_RESOLUTION_HIGH",
                schema_projection="seasonal_vertex_v1",
            )
        },
        env_prefix="SO",
    )
    req = SampleMultimodalRequest(parts=_sample_parts())
    resp = provider.generate(req)
    assert resp.finish_reason == "STOP"
    assert captured_stdin["model"] == "gemini-3.1-pro-preview"
    assert captured_stdin["temperature"] == 1.0
    assert captured_stdin["thinking_level"] == "high"
    assert captured_stdin["include_thoughts"] is False
    assert captured_stdin["media_resolution"] == "MEDIA_RESOLUTION_HIGH"
    assert captured_stdin["schema_projection"] == "seasonal_vertex_v1"
    assert len(captured_stdin["request"]["parts"]) == 3
    assert captured_stdin["request"]["parts"][2]["type"] == "image"
    assert captured_stdin["request"]["parts"][2]["sha256"] == PNG_1X1_SHA


def test_source_free_infrastructure_and_per_spec_lease_and_delivery_budgets(tmp_path: Path) -> None:
    base_spec = mfi_service_spec()
    settings = Settings(mode="local", local_data_dir=tmp_path / "so_local", frontend_origin=None)
    infra = compose_infrastructure(
        settings,
        storage_policy=base_spec.storage_policy,
        checkpoint_policy=base_spec.checkpoint_policy,
        source_policy=None,
        model_profiles={"so_vision": "SO_VISION"},
        artifact_id_prefix="so",
        env_prefix="SO",
        schema_name="so_structured_output",
    )
    assert infra.sources == {}

    # CloudProviders with source_policy=None requires no ReliefWeb/Seerist credentials.
    cp = CloudProviders(
        {
            "SO_MODEL_PROVIDER": "openai_compatible",
            "SO_OPENAI_BASE_URL": "https://api.example.test/v1",
            "SO_OPENAI_API_KEY": "sk-test",
            "SO_MODEL": "gpt-4.1",
        },
        profiles={"so_vision": "SO_VISION"},
        source_policy=None,
        env_prefix="SO",
        schema_name="so_structured_output",
    )
    assert cp.sources == {}
    cp.close()

    # Verify queue & executor honor custom default_lease_seconds and per-operation lease_seconds override.
    session_id = str(uuid4())
    op1_id = str(uuid4())
    op2_id = str(uuid4())
    observed_deadlines: dict[str, float] = {}

    with infra.repository.transaction() as tx:
        tx.put(
            "sessions",
            session_id,
            {
                "session_id": session_id,
                "revision": 1,
                "status": "preparing",
                "active_operation_id": op1_id,
                "evidence_version_id": None,
            },
        )
        tx.put(
            "operations",
            op1_id,
            {
                "operation_id": op1_id,
                "session_id": session_id,
                "revision": 0,
                "kind": "prepare",
                "status": "pending",
                "expected_session_revision": 1,
                "evidence_version_id": None,
            },
        )

    def handle_prepare(ctx: Any) -> str:
        op = ctx.repository.read("operations", ctx.operation_id)
        from datetime import datetime

        remaining = (
            datetime.fromisoformat(op["deadline"]) - datetime.fromisoformat(op["started_at"])
        ).total_seconds()
        observed_deadlines[ctx.operation_id] = remaining
        return "succeeded"

    queue = HitlOperationQueue(infra.repository, default_lease_seconds=2400)
    exec_so = LocalExecutor(queue, queue.submit, default_lease_seconds=2400)
    exec_so.handlers = {"prepare": handle_prepare}
    multi = MultiServiceLocalWorker([exec_so])
    assert multi.run_once() is True
    assert observed_deadlines[op1_id] == pytest.approx(2400.0, abs=2.0)

    # Now verify per-operation lease_seconds override (e.g. 1800s retry -> 6000s lease).
    with infra.repository.transaction() as tx:
        sess = tx.get("sessions", session_id)
        tx.put(
            "sessions",
            session_id,
            {**sess, "revision": sess["revision"] + 1, "active_operation_id": op2_id},
            expected=sess["revision"],
        )
        tx.put(
            "operations",
            op2_id,
            {
                "operation_id": op2_id,
                "session_id": session_id,
                "revision": 0,
                "kind": "prepare",
                "status": "pending",
                "expected_session_revision": sess["revision"] + 1,
                "evidence_version_id": None,
                "lease_seconds": 6000,
            },
        )

    assert multi.run_once() is True
    assert observed_deadlines[op2_id] == pytest.approx(6000.0, abs=2.0)

    # Verify create_private_app reads delivery.delivery_budget_seconds.
    captured_budget: dict[str, float] = {}

    class FakeDelivery:
        delivery_budget_seconds = 2380
        repository = infra.repository

        def deliver(self, message: DispatchMessage, *, budget_deadline: float | None = None):
            assert budget_deadline is not None
            captured_budget["seconds"] = budget_deadline - time.monotonic()
            return 204, "succeeded"

    class FakeIdentity:
        def authenticate(self, header: str | None) -> None:
            return None

    private_app = create_private_app(identity=FakeIdentity(), delivery=FakeDelivery())
    from fastapi.testclient import TestClient

    with TestClient(private_app) as tc:
        res = tc.post(
            "/execute",
            json={
                "version": 1,
                "session_id": session_id,
                "operation_id": op2_id,
                "generation": str(uuid4()),
            },
        )
        assert res.status_code == 204
    assert captured_budget["seconds"] == pytest.approx(2380.0, abs=5.0)


def test_service_spec_timing_contracts_packaged_server_configs_and_local_executor_lease(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    from app.bootstrap import compose_persistence_prototype
    from app.hitl_runtime import market_bulletin_service_spec, seasonal_outlook_service_spec
    from app.shared.infrastructure.factory import ServerConfig
    from app.shared.infrastructure.gcp.server import GcpServerConfig
    from app.shared.infrastructure.gcp.tasks import TasksConfig
    from app.shared.infrastructure.postgres.database import PostgresConfig
    from app.shared.infrastructure.providers.cloud_runtime import CloudServerConfig

    mfi_spec = mfi_service_spec()
    mb_spec = market_bulletin_service_spec()
    so_spec = seasonal_outlook_service_spec()

    for peer_spec in (mfi_spec, mb_spec):
        assert (
            peer_spec.delivery_budget_seconds,
            peer_spec.host_timeout_seconds,
            peer_spec.task_dispatch_deadline_seconds,
            peer_spec.default_lease_seconds,
        ) == (280, 295, 300, 300)

    assert (
        so_spec.delivery_budget_seconds,
        so_spec.host_timeout_seconds,
        so_spec.task_dispatch_deadline_seconds,
        so_spec.default_lease_seconds,
    ) == (1750, 1785, 1800, 1860)
    assert "/maps" in so_spec.flush_excluded_suffixes

    def _prefixed_gcp_env(prefix: str, schema: str) -> dict[str, str]:
        return {
            "CLOUD_RUNTIME": "gcp",
            "FRONTEND_ORIGIN": "https://vam.example.org",
            f"{prefix}_POSTGRES_DSN": "postgresql://user:pass@127.0.0.1:5432/vam",
            f"{prefix}_POSTGRES_SCHEMA": schema,
            f"{prefix}_ARTIFACT_BUCKET": "vam-artifacts",
            f"{prefix}_ARTIFACT_PREFIX": "seasonal_outlook",
            f"{prefix}_TASKS_PROJECT": "vam-proj",
            f"{prefix}_TASKS_REGION": "europe-west1",
            f"{prefix}_TASKS_QUEUE": "so-queue",
            f"{prefix}_WORKER_URL": "https://worker.example.run.app/execute",
            f"{prefix}_WORKER_EMAIL": "worker@vam-proj.iam.gserviceaccount.com",
            f"{prefix}_WORKER_AUDIENCE": "https://worker.example.run.app/execute",
            f"{prefix}_WORKER_SUBJECT": "112233445566",
            f"{prefix}_RECONCILER_EMAIL": "reconciler@vam-proj.iam.gserviceaccount.com",
            f"{prefix}_RECONCILER_SUBJECT": "998877665544",
            f"{prefix}_RECONCILER_AUDIENCE": "https://worker.example.run.app/reconcile",
        }

    default_gcp_cfg = ServerConfig.from_environment(_prefixed_gcp_env("MFI", "mfi_prod"))
    assert isinstance(default_gcp_cfg, GcpServerConfig)
    assert (default_gcp_cfg.host_timeout, default_gcp_cfg.tasks.dispatch_deadline) == (295, 300)

    so_gcp_cfg = ServerConfig.from_environment(
        _prefixed_gcp_env("SO", "so_prod"),
        env_prefix=so_spec.env_prefix,
        host_timeout=so_spec.host_timeout_seconds,
        dispatch_deadline=so_spec.task_dispatch_deadline_seconds,
    )
    assert isinstance(so_gcp_cfg, GcpServerConfig)
    assert (so_gcp_cfg.host_timeout, so_gcp_cfg.tasks.dispatch_deadline) == (1785, 1800)

    cloud_env = {
        "SO_CLOUD_RUNTIME": "cloud",
        "FRONTEND_ORIGIN": "https://vam.example.org",
        "SO_POSTGRES_DSN": "postgresql://user:pass@127.0.0.1:5432/vam",
        "SO_POSTGRES_SCHEMA": "so_prod",
        "SO_ARTIFACT_BUCKET": "vam-artifacts",
        "SO_ARTIFACT_PREFIX": "seasonal_outlook",
        "SO_WORKER_URL": "https://worker.internal/execute",
        "SO_WORKER_PRINCIPAL": "arn:aws:iam::123456789012:role/so-worker",
        "SO_WORKER_AUDIENCE": "https://worker.internal/execute",
        "SO_WORKER_SUBJECT": "so-worker",
        "SO_RECONCILER_PRINCIPAL": "arn:aws:iam::123456789012:role/so-reconciler",
        "SO_RECONCILER_SUBJECT": "so-reconciler",
        "SO_RECONCILER_AUDIENCE": "https://worker.internal/reconcile",
    }
    so_cloud_cfg = ServerConfig.from_environment(
        cloud_env,
        env_prefix=so_spec.env_prefix,
        host_timeout=so_spec.host_timeout_seconds,
        dispatch_deadline=so_spec.task_dispatch_deadline_seconds,
    )
    assert isinstance(so_cloud_cfg, CloudServerConfig)
    assert so_cloud_cfg.host_timeout == 1785

    # Invalid timing / concurrency mutations must still raise ValueError.
    with pytest.raises(ValueError):
        replace(default_gcp_cfg, concurrency=2)
    with pytest.raises(ValueError):
        replace(default_gcp_cfg, shutdown_grace=5)
    with pytest.raises(ValueError):
        replace(default_gcp_cfg, host_timeout=100)
    with pytest.raises(ValueError):
        replace(default_gcp_cfg, host_timeout=1900)
    with pytest.raises(ValueError):
        replace(default_gcp_cfg.tasks, dispatch_deadline=1900)
    with pytest.raises(ValueError):
        replace(default_gcp_cfg, host_timeout=298)  # < 5s margin below 300s deadline
    with pytest.raises(ValueError):
        replace(so_cloud_cfg, host_timeout=1900)
    with pytest.raises(ValueError):
        replace(so_cloud_cfg, concurrency=2)

    # Verify compose_persistence_prototype wires active_spec.default_lease_seconds to LocalExecutor.
    class FakePrototypePersistence:
        def __init__(self, *_args: Any, **_kwargs: Any) -> None:
            base = compose_infrastructure(
                Settings(mode="local", local_data_dir=tmp_path / "proto", frontend_origin=None),
                storage_policy=so_spec.storage_policy,
                checkpoint_policy=so_spec.checkpoint_policy,
                source_policy=None,
                model_profiles=so_spec.model_profiles,
                artifact_id_prefix="so",
                env_prefix="SO",
                schema_name="so_structured_output",
            )
            self.repository = base.repository
            self.artifacts = base.artifacts
            self.checkpoints = base.checkpoints

        def close(self) -> None:
            return None

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(
            "app.bootstrap.compose_prototype_persistence",
            lambda *a, **kw: FakePrototypePersistence(*a, **kw),
        )
        proto_runtime, proto_persistence = compose_persistence_prototype(
            PostgresConfig(dsn="postgresql://u:p@127.0.0.1:5432/db", schema="so_test"),
            object(),
            model=object(),
            sources={},
            spec=so_spec,
        )
        try:
            assert proto_runtime.executor.default_lease_seconds == 1860
            assert proto_runtime.executor.queue.default_lease_seconds == 1860
        finally:
            proto_persistence.close()


def test_seasonal_env_prefix_resolution_and_zero_shared_product_leaks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.services.seasonal_outlook.model_contracts import MODEL_PROFILE_DEFAULTS, MODEL_PROFILES
    from app.shared.infrastructure.developer.llm import GeminiDeveloperProvider
    from app.shared.infrastructure.gcp.model_profiles import profile as gcp_profile
    from app.shared.infrastructure.gcp.runtime import ProductionProviders
    from app.shared.infrastructure.gemini.model_profiles import profile as dev_profile

    assert MODEL_PROFILES == {
        "so_vision": "VISION",
        "so_report": "REPORT",
        "so_rewrite": "REWRITE",
    }

    # Verify zero product-specific env leaks in app/shared/.
    shared_root = Path(__file__).resolve().parents[1] / "app" / "shared"
    for py_file in shared_root.rglob("*.py"):
        src = py_file.read_text(encoding="utf-8")
        assert "SEASONAL_MODEL" not in src, f"Product env leak in {py_file}"
        assert 'startswith("SO_")' not in src, f"Product prefix leak in {py_file}"

    # 1. Gemini developer & Vertex Gemini resolve SO_VISION_MODEL / SO_REPORT_MODEL / SO_REWRITE_MODEL and fallback SO_MODEL.
    for key in (
        "GEMINI_MODEL",
        "GEMINI_VISION_MODEL",
        "GEMINI_SO_VISION_MODEL",
        "SO_VISION_MODEL",
        "SO_REPORT_MODEL",
        "SO_REWRITE_MODEL",
        "SO_MODEL",
    ):
        monkeypatch.delenv(key, raising=False)

    monkeypatch.setenv("SO_MODEL", "gemini-2.5-pro")
    assert gcp_profile("VISION", defaults=MODEL_PROFILE_DEFAULTS["so_vision"], env_prefix="SO").model == "gemini-2.5-pro"
    assert dev_profile("REPORT", defaults=MODEL_PROFILE_DEFAULTS["so_report"], env_prefix="SO").model == "gemini-2.5-pro"

    monkeypatch.setenv("SO_VISION_MODEL", "gemini-3.1-pro-preview-custom")
    monkeypatch.setenv("SO_REPORT_MODEL", "gemini-3.1-pro-report")
    monkeypatch.setenv("SO_REWRITE_MODEL", "gemini-3.1-pro-rewrite")
    assert gcp_profile("VISION", defaults=MODEL_PROFILE_DEFAULTS["so_vision"], env_prefix="SO").model == "gemini-3.1-pro-preview-custom"
    assert gcp_profile("REPORT", defaults=MODEL_PROFILE_DEFAULTS["so_report"], env_prefix="SO").model == "gemini-3.1-pro-report"
    assert dev_profile("REWRITE", defaults=MODEL_PROFILE_DEFAULTS["so_rewrite"], env_prefix="SO").model == "gemini-3.1-pro-rewrite"

    monkeypatch.setenv("GEMINI_API_KEY", "test-dev-key")
    dev_provider = GeminiDeveloperProvider(
        profiles=MODEL_PROFILES,
        profile_defaults=MODEL_PROFILE_DEFAULTS,
        env_prefix="SO",
    )
    assert dev_provider._env_prefix == "SO"

    # ProductionProviders supports SO_MODEL for vertex_gemini while still rejecting missing GEMINI_MODEL on MFI.
    import sys

    for k in (
        "GOOGLE_APPLICATION_CREDENTIALS",
        "HITL_MODEL",
        "GEMINI_MODEL",
        "SO_VISION_MODEL",
        "SO_REPORT_MODEL",
        "SO_REWRITE_MODEL",
    ):
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("VERTEX_PROJECT_ID", "vam-proj")
    monkeypatch.setenv("VERTEX_LOCATION", "global")
    monkeypatch.setenv("GEMINI_PYTHON", sys.executable)
    monkeypatch.setenv("SO_RUNTIME_EMAIL", "so@vam-proj.iam.gserviceaccount.com")
    monkeypatch.setenv("SO_RUNTIME_PROJECT", "vam-proj")
    monkeypatch.setenv("SO_MODEL", "gemini-2.5-pro")
    monkeypatch.setattr(
        "app.shared.infrastructure.gcp.runtime.ManagedGeminiProvider",
        lambda **kw: kw,
    )
    prod_so = ProductionProviders(
        {
            "SO_MODEL_PROVIDER": "vertex_gemini",
            "SO_CREDENTIAL_PROVIDER": "cloud-run-metadata",
            "SO_RUNTIME_EMAIL": "so@vam-proj.iam.gserviceaccount.com",
            "SO_RUNTIME_PROJECT": "vam-proj",
            "VERTEX_PROJECT_ID": "vam-proj",
            "VERTEX_LOCATION": "global",
            "GEMINI_PYTHON": sys.executable,
            "SO_MODEL": "gemini-2.5-pro",
        },
        profiles=MODEL_PROFILES,
        profile_defaults=MODEL_PROFILE_DEFAULTS,
        source_policy=None,
        env_prefix="SO",
    )
    assert prod_so.model["env_prefix"] == "SO"
    with pytest.raises(ValueError, match="Incomplete explicit provider"):
        ProductionProviders(
            {
                "MFI_MODEL_PROVIDER": "vertex_gemini",
                "MFI_CREDENTIAL_PROVIDER": "cloud-run-metadata",
                "MFI_RUNTIME_EMAIL": "mfi@vam-proj.iam.gserviceaccount.com",
                "MFI_RUNTIME_PROJECT": "vam-proj",
                "VERTEX_PROJECT_ID": "vam-proj",
                "VERTEX_LOCATION": "global",
                "GEMINI_PYTHON": sys.executable,
            },
            profiles={"draft": "DRAFT"},
            source_policy=None,
            env_prefix="MFI",
        )

    # 2. Bedrock, OpenAI-compatible, and Vertex MaaS resolve SO_{VISION,REPORT,REWRITE}_MODEL & fallback SO_MODEL.
    env_per_stage = {
        "AWS_REGION": "eu-west-1",
        "SO_OPENAI_BASE_URL": "https://api.example.test/v1",
        "SO_OPENAI_API_KEY": "sk-test",
        "VERTEX_PROJECT_ID": "vam-proj",
        "VERTEX_LOCATION": "global",
        "VERTEX_ACCESS_TOKEN": "ya29.tok",
        "SO_VISION_MODEL": "stage-vision-m",
        "SO_REPORT_MODEL": "stage-report-m",
        "SO_REWRITE_MODEL": "stage-rewrite-m",
    }
    for cls in (BedrockConverseProvider, OpenAICompatibleProvider, VertexMaaSProvider):
        kwargs: dict[str, Any] = {
            "profiles": MODEL_PROFILES,
            "profile_defaults": MODEL_PROFILE_DEFAULTS,
            "environment": env_per_stage,
            "env_prefix": "SO",
        }
        if cls is BedrockConverseProvider:
            kwargs["client_factory"] = lambda _t: object()
        inst = cls(**kwargs)
        resolved = {k: inst.profile(k).model for k in MODEL_PROFILES}
        assert resolved == {
            "so_vision": "stage-vision-m",
            "so_report": "stage-report-m",
            "so_rewrite": "stage-rewrite-m",
        }


def test_image_content_part_validation_and_multimodal_count_tokens_envelopes() -> None:
    import asyncio
    from types import SimpleNamespace

    from pydantic import ValidationError

    from app.shared.infrastructure.gemini.sdk_common import invoke as sdk_invoke

    # 1. Invalid base64 and mismatched sha256 are rejected by ImageContentPart.
    with pytest.raises(ValidationError, match="valid base64"):
        ImageContentPart(mime_type="image/png", data_b64="***not-base64***", sha256=PNG_1X1_SHA)
    with pytest.raises(ValidationError, match="sha256 mismatch"):
        ImageContentPart(mime_type="image/png", data_b64=PNG_1X1_B64, sha256="0" * 64)

    # 2. Gemini sdk_common.invoke: generate_content keeps exact 3-part wire order,
    #    while count_tokens prepends instructions + response_schema envelope as part[0].
    captured_gemini: dict[str, Any] = {}

    class FakeAioModels:
        async def count_tokens(self, **kwargs: Any) -> Any:
            captured_gemini["count_contents"] = kwargs["contents"]
            return SimpleNamespace(total_tokens=912)

        async def generate_content(self, **kwargs: Any) -> Any:
            captured_gemini["generate_contents"] = kwargs["contents"]
            return SimpleNamespace(
                text='{"summary":"ok"}',
                candidates=[SimpleNamespace(finish_reason="STOP")],
                prompt_feedback=None,
                usage_metadata=SimpleNamespace(
                    prompt_token_count=912,
                    candidates_token_count=12,
                    thoughts_token_count=0,
                ),
            )

    class FakeGenaiClient:
        def __init__(self) -> None:
            self.aio = SimpleNamespace(models=FakeAioModels(), aclose=self._aclose)

        async def _aclose(self) -> None:
            return None

        def close(self) -> None:
            return None

    req_dict = record(SampleMultimodalRequest(parts=_sample_parts()))
    base_payload = {
        "model": "gemini-3.1-pro-preview",
        "temperature": 1.0,
        "thinking_level": "high",
        "include_thoughts": False,
        "media_resolution": "MEDIA_RESOLUTION_HIGH",
        "request": req_dict,
    }
    count_res = asyncio.run(
        sdk_invoke(
            {**base_payload, "mode": "count"},
            lambda _p, _opt: FakeGenaiClient(),
            lambda s: {"response_json_schema": s},
            lambda r: json.dumps({"instructions": r["instructions"], "response_schema": r["response_schema"]}),
            "vertex_gemini",
        )
    )
    assert count_res == {"tokens": 912}
    count_parts = captured_gemini["count_contents"].parts
    assert len(count_parts) == 4
    assert "Read climate maps strictly from visual input." in count_parts[0].text
    assert '"response_schema"' in count_parts[0].text

    gen_res = asyncio.run(
        sdk_invoke(
            {**base_payload, "mode": "generate"},
            lambda _p, _opt: FakeGenaiClient(),
            lambda s: {"response_json_schema": s},
            lambda r: json.dumps(r),
            "vertex_gemini",
        )
    )
    assert gen_res["finish_reason"] == "STOP"
    gen_parts = captured_gemini["generate_contents"].parts
    assert len(gen_parts) == 3
    assert gen_parts[2].inline_data.data == PNG_1X1

    # 3. Bedrock provider_api count_tokens in json_schema mode includes outputConfig.
    captured_count: dict[str, Any] = {}

    class FakeBedrockJsonSchemaClient:
        def count_tokens(self, **kwargs: Any) -> dict[str, Any]:
            captured_count.update(kwargs)
            return {"inputTokens": 777}

    bedrock_js = BedrockConverseProvider(
        profiles={"so_vision": "VISION"},
        environment={
            "AWS_REGION": "eu-west-1",
            "SO_MODEL": "amazon.nova-pro-v1:0",
            "SO_STRUCTURED_OUTPUT_MODE": "json_schema_strict",
            "SO_TOKEN_COUNT_MODE": "provider_api",
        },
        client_factory=lambda _t: FakeBedrockJsonSchemaClient(),
        env_prefix="SO",
    )
    assert bedrock_js.count_tokens(SampleMultimodalRequest(parts=_sample_parts())) == 777
    assert "outputConfig" in captured_count["input"]["converse"]
