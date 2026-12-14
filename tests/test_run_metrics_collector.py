"""Offline tests for the read-only drafter run collector and Vertex AI cost estimator."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx
import pytest

from app.shared.infrastructure.gcp.collect_runs import (
    DEFAULT_VERTEX_MODEL,
    VERTEX_DEFAULT_RATE_CARDS,
    GCSReadOnlyBlobReader,
    run_cli,
)
from app.shared.infrastructure.run_metrics import (
    DRAFTER_MARKET_BULLETIN,
    DRAFTER_MFI,
    DRAFTER_SEASONAL_OUTLOOK,
    SQLiteSessionStore,
    collect_session,
    estimate_call_cost,
    load_rate_cards_json,
)
from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef
from scripts import check_architecture


def _init_records_db(db_path: Path, application_id: int) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.execute(
        "CREATE TABLE records ("
        "collection TEXT NOT NULL, "
        "id TEXT NOT NULL, "
        "session_id TEXT, "
        "revision INTEGER NOT NULL, "
        "immutable INTEGER NOT NULL, "
        "value TEXT NOT NULL, "
        "PRIMARY KEY(collection, id))"
    )
    conn.execute(f"PRAGMA application_id={application_id}")
    return conn


def _insert_record(
    conn: sqlite3.Connection,
    collection: str,
    record_id: str,
    value: dict[str, Any],
    *,
    session_id: str | None = None,
    revision: int = 0,
    immutable: int = 0,
) -> None:
    conn.execute(
        "INSERT INTO records(collection, id, session_id, revision, immutable, value) "
        "VALUES(?, ?, ?, ?, ?, ?)",
        (collection, record_id, session_id, revision, immutable, json.dumps(value)),
    )


def _write_blob_fixture(
    artifacts_dir: Path, content: bytes, mime_type: str, *, id_prefix: str
) -> ArtifactRef:
    """Write a content-addressed blob directly so fixtures work without os.link privileges."""
    digest = hashlib.sha256(content).hexdigest()
    artifact_id = uuid5(NAMESPACE_URL, f"{id_prefix}:sha256:{digest}")
    blob_path = artifacts_dir / artifact_id.hex[:2] / f"{artifact_id.hex}.blob"
    blob_path.parent.mkdir(parents=True, exist_ok=True)
    blob_path.write_bytes(content)
    return ArtifactRef(
        artifact_id=artifact_id,
        sha256=digest,
        size=len(content),
        mime_type=mime_type,
    )


def _seed_all_three_drafters(local_root: Path) -> dict[str, str]:
    """Create synthetic SQLite + LocalArtifacts fixtures for MFI, Market Bulletin, and Seasonal Outlook."""
    session_ids: dict[str, str] = {}

    # ------------------------------------------------------------------
    # 1. MFI Drafter (<local_root>/domain.sqlite, id_prefix="mfi")
    # ------------------------------------------------------------------
    mfi_sid = str(uuid4())
    session_ids[DRAFTER_MFI] = mfi_sid
    mfi_artifacts_dir = local_root / "artifacts"
    mfi_snap_ref = _write_blob_fixture(
        mfi_artifacts_dir,
        json.dumps({"blocks": [{"kind": "title", "text": "MFI Synthetic Report"}]}).encode("utf-8"),
        "application/json",
        id_prefix="mfi",
    )
    mfi_docx_bytes = b"PK\x03\x04mfi-synthetic-docx-content"
    mfi_docx_ref = _write_blob_fixture(
        mfi_artifacts_dir,
        mfi_docx_bytes,
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        id_prefix="mfi",
    )

    mfi_unit_id = str(uuid4())
    mfi_rev_id = str(uuid4())
    mfi_snap_id = str(uuid4())
    mfi_exp_id = str(uuid4())

    conn = _init_records_db(local_root / "domain.sqlite", 0x4D464932)
    try:
        _insert_record(
            conn,
            "sessions",
            mfi_sid,
            {
                "session_id": mfi_sid,
                "status": "completed",
                "country": "Kenya",
                "assessment_period": {"start": "2026-01-01", "end": "2026-02-28"},
                "report_title": "Kenya MFI Report Q1 2026",
                "created_at": "2026-03-01T10:00:00+00:00",
                "updated_at": "2026-03-01T11:00:00+00:00",
                "current_report_snapshot_id": mfi_snap_id,
                "ordered_unit_ids": [mfi_unit_id],
            },
            session_id=mfi_sid,
        )
        _insert_record(
            conn,
            "units",
            mfi_unit_id,
            {
                "session_id": mfi_sid,
                "unit_id": mfi_unit_id,
                "kind": "dimension",
                "title": "Availability",
                "drafting_position": 0,
                "document_position": 0,
                "status": "confirmed",
                "confirmed_revision_id": mfi_rev_id,
                "working_revision_id": mfi_rev_id,
            },
            session_id=mfi_sid,
        )
        # MFI revisions intentionally have session_id=NULL in records.
        _insert_record(
            conn,
            "revisions",
            mfi_rev_id,
            {
                "revision_id": mfi_rev_id,
                "unit_id": mfi_unit_id,
                "origin": "initial_model",
                "markdown": "Availability remained stable across surveyed markets.",
                "plain_text": "Availability remained stable across surveyed markets.",
            },
            session_id=None,
            immutable=1,
        )
        # Call 1: failed validation after receiving response (billable, <=200k tier).
        _insert_record(
            conn,
            "draft_calls",
            str(uuid4()),
            {
                "session_id": mfi_sid,
                "call_id": "mfi-call-1",
                "operation_id": "op-mfi-1",
                "unit_id": mfi_unit_id,
                "status": "failed",
                "attempt": 1,
                "failure_class": "draft_validation_failed",
                "finish_reason": "STOP",
                "model_settings": {
                    "model_id": "gemini-3.1-pro-preview",
                    "api_backend": "vertex_ai",
                    "location": "global",
                    "profile": "mfi_draft",
                    "reasoning_effort": "low",
                },
                "input_tokens": 100_000,
                "output_tokens": 2_000,
                "latency_ms": 4200,
                "started_at": "2026-03-01T10:01:00+00:00",
                "ended_at": "2026-03-01T10:01:05+00:00",
            },
            session_id=mfi_sid,
        )
        # Call 2: succeeded repair (>200k tier!).
        _insert_record(
            conn,
            "draft_calls",
            str(uuid4()),
            {
                "session_id": mfi_sid,
                "call_id": "mfi-call-2",
                "operation_id": "op-mfi-1",
                "unit_id": mfi_unit_id,
                "status": "succeeded",
                "attempt": 2,
                "retry_of": "mfi-call-1",
                "finish_reason": "STOP",
                "model_settings": {
                    "model_id": "gemini-3.1-pro-preview",
                    "api_backend": "vertex_ai",
                    "location": "global",
                    "profile": "mfi_draft",
                    "reasoning_effort": "low",
                },
                "input_tokens": 250_000,
                "output_tokens": 3_000,
                "latency_ms": 6800,
                "started_at": "2026-03-01T10:02:00+00:00",
                "ended_at": "2026-03-01T10:02:07+00:00",
            },
            session_id=mfi_sid,
        )
        # Call 3: timeout/uncertain (unknown usage).
        _insert_record(
            conn,
            "draft_calls",
            str(uuid4()),
            {
                "session_id": mfi_sid,
                "call_id": "mfi-call-3",
                "operation_id": "op-mfi-2",
                "unit_id": mfi_unit_id,
                "status": "uncertain",
                "attempt": 1,
                "failure_class": "model_timeout",
                "model_settings": {
                    "model_id": "gemini-3.1-pro-preview",
                    "api_backend": "vertex_ai",
                    "location": "global",
                    "profile": "mfi_rewrite",
                    "reasoning_effort": "low",
                },
                "started_at": "2026-03-01T10:03:00+00:00",
                "ended_at": "2026-03-01T10:04:00+00:00",
            },
            session_id=mfi_sid,
        )
        _insert_record(
            conn,
            "report_snapshots",
            mfi_snap_id,
            {
                "snapshot_id": mfi_snap_id,
                "session_id": mfi_sid,
                "report_version": 1,
                "report_blocks": mfi_snap_ref.model_dump(mode="json"),
                "created_at": "2026-03-01T10:50:00+00:00",
            },
            session_id=mfi_sid,
            immutable=1,
        )
        _insert_record(
            conn,
            "report_exports",
            mfi_exp_id,
            {
                "export_id": mfi_exp_id,
                "session_id": mfi_sid,
                "snapshot_id": mfi_snap_id,
                "filename": f"mfi-report-v1-{mfi_snap_id}.docx",
                "artifact": mfi_docx_ref.model_dump(mode="json"),
                "created_at": "2026-03-01T10:55:00+00:00",
            },
            session_id=mfi_sid,
            immutable=1,
        )
        conn.commit()
    finally:
        conn.close()

    # ------------------------------------------------------------------
    # 2. Market Bulletin (<local_root>/market_bulletin/domain.sqlite, id_prefix="mb")
    # ------------------------------------------------------------------
    mb_dir = local_root / "market_bulletin"
    mb_sid = str(uuid4())
    session_ids[DRAFTER_MARKET_BULLETIN] = mb_sid
    mb_artifacts_dir = mb_dir / "artifacts"
    mb_snap_ref = _write_blob_fixture(
        mb_artifacts_dir,
        json.dumps({"blocks": [{"kind": "title", "text": "Bulletin Marché"}]}).encode("utf-8"),
        "application/json",
        id_prefix="mb",
    )
    mb_docx_ref = _write_blob_fixture(
        mb_artifacts_dir,
        b"PK\x03\x04mb-synthetic-docx-content",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        id_prefix="mb",
    )

    mb_unit_id = str(uuid4())
    mb_rev_id = str(uuid4())
    mb_snap_id = str(uuid4())
    mb_exp_id = str(uuid4())

    conn = _init_records_db(mb_dir / "domain.sqlite", 0x4D423230)
    try:
        _insert_record(
            conn,
            "sessions",
            mb_sid,
            {
                "session_id": mb_sid,
                "status": "completed",
                "validated_scope_id": str(uuid4()),
                "country": "Niger",
                "iso3": "NER",
                "time_period": "2026-02",
                "language": "fr",
                "report_title": "Bulletin Marché Niger — Février 2026",
                "created_at": "2026-03-02T09:00:00+00:00",
                "updated_at": "2026-03-02T09:45:00+00:00",
                "current_report_snapshot_id": mb_snap_id,
                "ordered_unit_ids": [mb_unit_id],
            },
            session_id=mb_sid,
        )
        _insert_record(
            conn,
            "units",
            mb_unit_id,
            {
                "session_id": mb_sid,
                "unit_id": mb_unit_id,
                "kind": "highlights",
                "title": "Points clés",
                "drafting_position": 1,
                "document_position": 0,
                "status": "confirmed",
                "confirmed_revision_id": mb_rev_id,
                "working_revision_id": mb_rev_id,
            },
            session_id=mb_sid,
        )
        _insert_record(
            conn,
            "revisions",
            mb_rev_id,
            {
                "revision_id": mb_rev_id,
                "unit_id": mb_unit_id,
                "origin": "initial_model",
                "markdown": "Les prix du mil ont légèrement baissé en février.",
                "plain_text": "Les prix du mil ont légèrement baissé en février.",
            },
            session_id=None,
            immutable=1,
        )
        _insert_record(
            conn,
            "draft_calls",
            str(uuid4()),
            {
                "session_id": mb_sid,
                "call_id": "mb-call-1",
                "operation_id": "op-mb-1",
                "unit_id": mb_unit_id,
                "status": "succeeded",
                "attempt": 1,
                "finish_reason": "STOP",
                "model_settings": {
                    "model_id": "models/gemini-3.1-pro-preview",
                    "api_backend": "vertex_ai",
                    "location": "global",
                    "profile": "mb_draft",
                    "reasoning_effort": "low",
                },
                "input_tokens": 50_000,
                "output_tokens": 1_500,
                "latency_ms": 3100,
                "started_at": "2026-03-02T09:05:00+00:00",
                "ended_at": "2026-03-02T09:05:04+00:00",
            },
            session_id=mb_sid,
        )
        _insert_record(
            conn,
            "report_snapshots",
            mb_snap_id,
            {
                "snapshot_id": mb_snap_id,
                "session_id": mb_sid,
                "report_version": 1,
                "report_blocks": mb_snap_ref.model_dump(mode="json"),
                "created_at": "2026-03-02T09:40:00+00:00",
            },
            session_id=mb_sid,
            immutable=1,
        )
        _insert_record(
            conn,
            "report_exports",
            mb_exp_id,
            {
                "export_id": mb_exp_id,
                "session_id": mb_sid,
                "snapshot_id": mb_snap_id,
                "filename": f"market-bulletin-v1-{mb_snap_id}.docx",
                "artifact": mb_docx_ref.model_dump(mode="json"),
                "created_at": "2026-03-02T09:45:00+00:00",
            },
            session_id=mb_sid,
            immutable=1,
        )
        conn.commit()
    finally:
        conn.close()

    # ------------------------------------------------------------------
    # 3. Seasonal Outlook (<local_root>/seasonal_outlook/domain.sqlite, id_prefix="so")
    # ------------------------------------------------------------------
    so_dir = local_root / "seasonal_outlook"
    so_sid = str(uuid4())
    session_ids[DRAFTER_SEASONAL_OUTLOOK] = so_sid
    so_artifacts_dir = so_dir / "artifacts"
    so_snap_ref = _write_blob_fixture(
        so_artifacts_dir,
        json.dumps({"title": "Eastern Africa Seasonal Outlook"}).encode("utf-8"),
        "application/json",
        id_prefix="so",
    )
    so_docx_ref = _write_blob_fixture(
        so_artifacts_dir,
        b"PK\x03\x04so-synthetic-docx-content",
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        id_prefix="so",
    )
    so_zip_ref = _write_blob_fixture(
        so_artifacts_dir,
        b"PK\x03\x04so-synthetic-zip-content",
        "application/zip",
        id_prefix="so",
    )

    so_unit_id = str(uuid4())
    so_rev_id = str(uuid4())
    so_snap_id = str(uuid4())

    conn = _init_records_db(so_dir / "domain.sqlite", 0x534F3230)
    try:
        _insert_record(
            conn,
            "sessions",
            so_sid,
            {
                "session_id": so_sid,
                "status": "completed",
                "country": "Eastern Africa & Yemen",
                "region_id": "eastern_africa_yemen",
                "region_label": "Eastern Africa & Yemen",
                "report_date": "2026-03-15",
                "report_month": "2026-03",
                "report_title": "Eastern Africa & Yemen · 2026-03",
                "created_at": "2026-03-15T08:00:00+00:00",
                "updated_at": "2026-03-15T08:40:00+00:00",
                "current_report_snapshot_id": so_snap_id,
                "ordered_unit_ids": [so_unit_id],
            },
            session_id=so_sid,
        )
        _insert_record(
            conn,
            "units",
            so_unit_id,
            {
                "session_id": so_sid,
                "unit_id": so_unit_id,
                "kind": "regional_outlook",
                "section_id": "regional_outlook",
                "title": "Regional Seasonal Outlook",
                "drafting_position": 0,
                "document_position": 0,
                "status": "confirmed",
                "confirmed_revision_id": so_rev_id,
                "working_revision_id": so_rev_id,
            },
            session_id=so_sid,
        )
        _insert_record(
            conn,
            "revisions",
            so_rev_id,
            {
                "revision_id": so_rev_id,
                "unit_id": so_unit_id,
                "session_id": so_sid,
                "origin": "initial_model",
                "markdown_projection": "Above-normal rainfall is favored across the northern sector.",
                "plain_text": "Above-normal rainfall is favored across the northern sector.",
            },
            session_id=so_sid,
            immutable=1,
        )
        # Vision + report stages (model_calls omit model_id -> default_override).
        for idx, (stage, profile, in_tok, out_tok) in enumerate(
            [
                ("extraction", "so_vision", 80_000, 12_000),
                ("review", "so_vision", 90_000, 8_000),
                ("draft", "so_report", 40_000, 10_000),
                ("redraft", "so_report", 50_000, 10_000),
            ],
            start=1,
        ):
            _insert_record(
                conn,
                "model_calls",
                f"so-call-{idx}",
                {
                    "call_id": f"so-call-{idx}",
                    "operation_id": f"op-so-{idx}",
                    "session_id": so_sid,
                    "stage": stage,
                    "profile": profile,
                    "attempt": 1,
                    "status": "validated",
                    "finish_reason": "STOP",
                    "input_tokens": in_tok,
                    "output_tokens": out_tok,
                    "latency_ms": 15_000 + idx * 1000,
                    "started_at": f"2026-03-15T08:0{idx}:00+00:00",
                    "ended_at": f"2026-03-15T08:0{idx}:20+00:00",
                },
                session_id=so_sid,
            )
        _insert_record(
            conn,
            "report_snapshots",
            so_snap_id,
            {
                "snapshot_id": so_snap_id,
                "session_id": so_sid,
                "report_version": 1,
                "document_artifact": so_snap_ref.model_dump(mode="json"),
                "created_at": "2026-03-15T08:35:00+00:00",
            },
            session_id=so_sid,
            immutable=1,
        )
        _insert_record(
            conn,
            "report_exports",
            str(uuid4()),
            {
                "export_id": "so-exp-1",
                "session_id": so_sid,
                "snapshot_id": so_snap_id,
                "format": "docx_with_maps",
                "filename": "report-with-maps.docx",
                "artifact": so_docx_ref.model_dump(mode="json"),
                "created_at": "2026-03-15T08:38:00+00:00",
            },
            session_id=so_sid,
            immutable=1,
        )
        _insert_record(
            conn,
            "report_exports",
            str(uuid4()),
            {
                "export_id": "so-exp-2",
                "session_id": so_sid,
                "snapshot_id": so_snap_id,
                "format": "artifacts_zip",
                "filename": "artifacts.zip",
                "artifact": so_zip_ref.model_dump(mode="json"),
                "created_at": "2026-03-15T08:39:00+00:00",
            },
            session_id=so_sid,
            immutable=1,
        )
        conn.commit()
    finally:
        conn.close()

    return session_ids


def test_vertex_tiered_pricing_and_custom_json(tmp_path: Path) -> None:
    # Exact <= 200k boundary stays in standard tier ($2 / $12 per 1M).
    at_boundary = estimate_call_cost(
        "gemini-3.1-pro-preview", 200_000, 10_000, VERTEX_DEFAULT_RATE_CARDS
    )
    assert at_boundary.pricing_status == "priced"
    assert at_boundary.input_cost_usd == pytest.approx(0.40)
    assert at_boundary.output_cost_usd == pytest.approx(0.12)
    assert at_boundary.total_cost_usd == pytest.approx(0.52)

    # > 200k switches entire request to long-context tier ($4 / $18 per 1M).
    over_200k = estimate_call_cost(
        "models/gemini-3.1-pro-preview", 250_000, 3_000, VERTEX_DEFAULT_RATE_CARDS
    )
    assert over_200k.pricing_status == "priced"
    assert over_200k.input_cost_usd == pytest.approx(1.00)
    assert over_200k.output_cost_usd == pytest.approx(0.054)
    assert over_200k.total_cost_usd == pytest.approx(1.054)

    # Unknown usage and unknown model stay explicit.
    assert (
        estimate_call_cost("gemini-3.1-pro-preview", None, 100, VERTEX_DEFAULT_RATE_CARDS).pricing_status
        == "unknown_usage"
    )
    assert (
        estimate_call_cost("unknown-model-x", 1_000, 100, VERTEX_DEFAULT_RATE_CARDS).pricing_status
        == "unpriced_model"
    )

    # Custom pricing JSON (e.g. AWS Bedrock "what-if" projection).
    pricing_file = tmp_path / "custom_pricing.json"
    pricing_file.write_text(
        json.dumps({"anthropic.claude-sonnet-4": {"input_usd_per_1m": 3.0, "output_usd_per_1m": 15.0}}),
        encoding="utf-8",
    )
    custom = load_rate_cards_json(pricing_file)
    bedrock_est = estimate_call_cost("anthropic.claude-sonnet-4", 100_000, 2_000, custom)
    assert bedrock_est.total_cost_usd == pytest.approx(0.33)


def test_cli_list_and_collect_all_three_drafters_local(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    local_root = tmp_path / "local_data"
    session_ids = _seed_all_three_drafters(local_root)
    out_dir = tmp_path / "bundle"

    # 1. `list --json` auto-discovers all 3 drafters under LOCAL_DATA_DIR.
    rc = run_cli(["list", "--source", "local", "--data-dir", str(local_root), "--json"])
    assert rc == 0
    listed = json.loads(capsys.readouterr().out)
    assert {item["drafter"] for item in listed} == {
        DRAFTER_MFI,
        DRAFTER_MARKET_BULLETIN,
        DRAFTER_SEASONAL_OUTLOOK,
    }

    # 2. `collect --all-completed` writes complete bundle with verified outputs + accurate costs.
    rc = run_cli(
        [
            "collect",
            "--source",
            "local",
            "--data-dir",
            str(local_root),
            "--all-completed",
            "--output",
            str(out_dir),
        ]
    )
    assert rc == 0
    stdout = capsys.readouterr().out
    assert "Collected 3 session(s)" in stdout

    index = json.loads((out_dir / "index.json").read_text(encoding="utf-8"))
    assert index["run_count"] == 3
    assert set(index["by_drafter"].keys()) == {
        DRAFTER_MFI,
        DRAFTER_MARKET_BULLETIN,
        DRAFTER_SEASONAL_OUTLOOK,
    }

    # Verify MFI: 2 billable calls (100k/2k at <=200k = $0.224; 250k/3k at >200k = $1.054) + 1 unknown call.
    mfi_summary = json.loads(
        (out_dir / DRAFTER_MFI / session_ids[DRAFTER_MFI] / "summary.json").read_text(encoding="utf-8")
    )
    assert mfi_summary["call_counts"]["total_calls"] == 3
    assert mfi_summary["call_counts"]["billable_calls"] == 2
    assert mfi_summary["call_counts"]["unknown_usage_calls"] == 1
    assert mfi_summary["tokens"]["total_input_tokens"] == 350_000
    assert mfi_summary["tokens"]["total_output_tokens"] == 5_000
    assert mfi_summary["sizing"]["calls_over_200k_input"] == 1
    assert mfi_summary["cost"]["estimated_total_cost_usd"] == pytest.approx(0.224 + 1.054)
    mfi_md = (
        out_dir / DRAFTER_MFI / session_ids[DRAFTER_MFI] / "outputs" / "final_output.md"
    ).read_text(encoding="utf-8")
    assert "Availability remained stable" in mfi_md
    mfi_docx_files = list(
        (out_dir / DRAFTER_MFI / session_ids[DRAFTER_MFI] / "outputs").glob("*.docx")
    )
    assert len(mfi_docx_files) == 1
    assert mfi_docx_files[0].read_bytes() == b"PK\x03\x04mfi-synthetic-docx-content"

    # Verify Market Bulletin: models/ prefix normalized, 50k/1.5k = $0.10 + $0.018 = $0.118.
    mb_summary = json.loads(
        (
            out_dir / DRAFTER_MARKET_BULLETIN / session_ids[DRAFTER_MARKET_BULLETIN] / "summary.json"
        ).read_text(encoding="utf-8")
    )
    assert mb_summary["models_used"] == [DEFAULT_VERTEX_MODEL]
    assert mb_summary["cost"]["estimated_total_cost_usd"] == pytest.approx(0.118)
    mb_md = (
        out_dir
        / DRAFTER_MARKET_BULLETIN
        / session_ids[DRAFTER_MARKET_BULLETIN]
        / "outputs"
        / "final_output.md"
    ).read_text(encoding="utf-8")
    assert "Les prix du mil" in mb_md

    # Verify Seasonal Outlook: 4 stages (260k in total, all <=200k per call; 40k out total -> $0.52 + $0.48 = $1.00).
    so_summary = json.loads(
        (
            out_dir / DRAFTER_SEASONAL_OUTLOOK / session_ids[DRAFTER_SEASONAL_OUTLOOK] / "summary.json"
        ).read_text(encoding="utf-8")
    )
    assert so_summary["tokens"]["total_input_tokens"] == 260_000
    assert so_summary["tokens"]["total_output_tokens"] == 40_000
    assert so_summary["sizing"]["calls_over_200k_input"] == 0
    assert so_summary["cost"]["estimated_total_cost_usd"] == pytest.approx(1.00)
    assert "extraction" in so_summary["sizing"]["by_stage_or_kind"]
    assert "redraft" in so_summary["sizing"]["by_stage_or_kind"]
    so_outputs = {
        p.name
        for p in (
            out_dir / DRAFTER_SEASONAL_OUTLOOK / session_ids[DRAFTER_SEASONAL_OUTLOOK] / "outputs"
        ).iterdir()
    }
    assert {"final_output.md", "report_snapshot.json", "report-with-maps.docx", "artifacts.zip"} <= so_outputs

    # Verify rollup all_calls.csv has all 8 calls (3 MFI + 1 MB + 4 SO).
    with (out_dir / "all_calls.csv").open(encoding="utf-8") as handle:
        all_rows = list(csv.DictReader(handle))
    assert len(all_rows) == 8


def test_skip_artifacts_still_extracts_tokens_costs_and_markdown(tmp_path: Path) -> None:
    local_root = tmp_path / "local_data"
    session_ids = _seed_all_three_drafters(local_root)
    store = SQLiteSessionStore(local_root / "domain.sqlite")
    try:
        collected = collect_session(
            store,
            session_ids[DRAFTER_MFI],
            rate_cards=VERTEX_DEFAULT_RATE_CARDS,
            blob_reader=None,
            skip_artifacts=True,
        )
    finally:
        store.close()

    assert collected.summary["tokens"]["total_input_tokens"] == 350_000
    assert any(o.kind == "markdown" and o.content is not None for o in collected.outputs)
    assert any(o.kind == "report_export" and o.skipped_reason == "skip_artifacts" for o in collected.outputs)


def test_gcs_read_only_blob_reader_verifies_hash_and_generation() -> None:
    payload = b"verified-gcs-docx-payload"
    digest = hashlib.sha256(payload).hexdigest()

    artifact_id = uuid5(NAMESPACE_URL, f"so:sha256:{digest}")
    ref = ArtifactRef(
        artifact_id=artifact_id,
        sha256=digest,
        mime_type="application/octet-stream",
        size=len(payload),
    )

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer test-token"
        if request.url.params.get("alt") == "media":
            assert request.url.params.get("ifGenerationMatch") == "42"
            return httpx.Response(200, content=payload)
        return httpx.Response(200, json={"generation": "42", "size": str(len(payload))})

    reader = GCSReadOnlyBlobReader(
        "example-bucket",
        "seasonal-outlook/prod",
        lambda: "test-token",
        id_prefix="so",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert reader.read_verified(ref, generation="42") == payload

    with pytest.raises(StorageError, match="generation mismatch"):
        reader.read_verified(ref, generation="99")

    # Wrong id_prefix must fail closed.
    wrong_prefix = GCSReadOnlyBlobReader(
        "example-bucket",
        "seasonal-outlook/prod",
        lambda: "test-token",
        id_prefix="mfi",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
    )
    with pytest.raises(StorageError, match="identity/hash mismatch"):
        wrong_prefix.read_verified(ref)

    # Corrupted bytes must fail SHA-256 verification.
    corrupt_bytes = b"X" * len(payload)

    def corrupt_handler(request: httpx.Request) -> httpx.Response:
        if request.url.params.get("alt") == "media":
            return httpx.Response(200, content=corrupt_bytes)
        return httpx.Response(200, json={"generation": "42", "size": str(len(payload))})

    corrupt_reader = GCSReadOnlyBlobReader(
        "example-bucket",
        "seasonal-outlook/prod",
        lambda: "test-token",
        id_prefix="so",
        client=httpx.Client(transport=httpx.MockTransport(corrupt_handler)),
    )
    with pytest.raises(StorageError, match="SHA-256"):
        corrupt_reader.read_verified(ref, generation="42")


def test_architecture_boundaries_remain_clean() -> None:
    assert check_architecture.check() == []
