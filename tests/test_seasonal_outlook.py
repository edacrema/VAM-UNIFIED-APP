"""Comprehensive Seasonal Outlook HITL 2.0 wire-parity, dual-LangGraph, revision, fencing, and export tests."""

from __future__ import annotations

import base64
import copy
import hashlib
import io
import json
import zipfile
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from docx import Document
from fastapi.testclient import TestClient
from PIL import Image

from app.hitl_runtime import compose_local_service, seasonal_outlook_service_spec
from app.mfi_host import create_api
from app.preflight import run_preflight
from app.services.seasonal_outlook import engine, nodes, prompts
from app.services.seasonal_outlook.http import SeasonalHttpConfig, create_seasonal_outlook_app
from app.services.seasonal_outlook.inputs import inspect_image, regions, season_mode
from app.services.seasonal_outlook.science import evidence_contract as ec
from app.services.seasonal_outlook.science import report_contract as rc
from app.services.seasonal_outlook.worker import register as register_seasonal_worker
from app.shared.documents.rich_text.schema import (
    CanonicalDocument,
    Citation,
    Heading,
    ListBlock,
    ListItem,
    Paragraph,
    Text,
)
from app.shared.infrastructure.config import Settings
from app.shared.infrastructure.gcp.response_schema import seasonal_vertex_schema
from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ModelResponse


def make_image_bytes(fmt: str = "PNG", size: tuple[int, int] = (120, 90), color: str = "white") -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, color).save(buf, format=fmt)
    return buf.getvalue()


class SyntheticSeasonalModelProvider:
    """Deterministic cloud-neutral ModelProvider recording every StructuredRequest for wire-parity checks."""

    def __init__(
        self,
        *,
        fail_stage: str | None = None,
        fail_count: int | None = None,
        retryable_failure: bool = True,
        finish_reason: str = "STOP",
        malformed_first_rewrite: bool = False,
        leaky_error: str | None = None,
    ) -> None:
        self.requests: list[dict[str, Any]] = []
        self.fail_stage = fail_stage
        self.fail_count = fail_count
        self.retryable_failure = retryable_failure
        self.finish_reason = finish_reason
        self.malformed_first_rewrite = malformed_first_rewrite
        self.leaky_error = leaky_error

    def describe(self, request: Any) -> dict[str, Any]:
        return {
            "profile": request.profile,
            "api_backend": "synthetic_test",
            "model_id": "gemini-3.1-pro-preview",
            "temperature": 1.0,
            "max_output_tokens": request.max_output_tokens,
            "timeout_seconds": request.timeout_seconds,
            "sdk_attempts": 1,
            "reasoning_effort": "high",
        }

    def count_tokens(self, request: Any) -> int:
        return len(request.input_text) + 128

    def generate(self, request: Any) -> ModelResponse:
        stage = getattr(request, "stage", "unknown")
        payload = json.loads(request.input_text)
        raw_parts = getattr(request, "parts", None)
        self.requests.append(
            {
                "stage": stage,
                "profile": request.profile,
                "instructions": request.instructions,
                "payload": copy.deepcopy(payload),
                "parts": raw_parts,
                "response_schema": copy.deepcopy(request.response_schema),
                "max_output_tokens": request.max_output_tokens,
                "timeout_seconds": request.timeout_seconds,
            }
        )

        if self.leaky_error and (stage == self.fail_stage or self.fail_stage is None):
            raise RuntimeError(self.leaky_error)

        if stage == self.fail_stage and (self.fail_count is None or self.fail_count > 0):
            if self.fail_count is not None:
                self.fail_count -= 1
            raise ModelFailure(
                "model_timeout",
                retryable=self.retryable_failure,
                diagnostic={
                    "api_backend": "vertex_ai",
                    "phase": "generate",
                    "category": "timeout" if self.retryable_failure else "authorization",
                    "outcome": "unknown",
                    "http_status": 504 if self.retryable_failure else 403,
                    "provider_status": "DEADLINE_EXCEEDED" if self.retryable_failure else "PERMISSION_DENIED",
                },
            )

        if stage == "extraction":
            kind = (
                "forecast"
                if all(s["mode"] in ("future_only", "excluded") for s in payload["case"]["calendar"])
                else "observed"
            )
            body: Any = {
                "maps": [
                    {
                        "figure_id": fid,
                        "title_as_read": "Synthetic rainfall map",
                        "product_kind": kind,
                        "variable": "Rainfall",
                        "metric": "percent of average",
                        "units": "%",
                        "reference_baseline": "1991–2020",
                        "period_as_read": "August 2026",
                        "valid_start": "2026-08-01",
                        "valid_end": "2026-08-31",
                        "issue_date": "2026-09-01",
                        "geographic_coverage": "Northern test area",
                        "legend_as_read": "40–60%",
                        "readability": "readable",
                        "limitations": [],
                        "signals": [
                            {
                                "geography": "Northern test area",
                                "signal": "Below-average rainfall",
                                "magnitude_as_read": "40–60%",
                                "legend_class": "40–60%",
                                "location_in_figure": "Upper left",
                                "confidence": "medium",
                                "limitations": [],
                            }
                        ],
                    }
                    for fid in payload["case"]["figure_ids"]
                ]
            }
        elif stage == "review":
            body = {
                "overall_limitations": [],
                "maps": [
                    {
                        "figure_id": m["figure_id"],
                        "coverage_summary": "Inspected full synthetic map footprint.",
                        "issues": [
                            {
                                "kind": "uncertainty",
                                "evidence_ids": [m["signals"][0]["source_id"]],
                                "field": "magnitude_as_read",
                                "location_in_figure": "Upper left",
                                "visual_basis": "Legend class spans 40–60%.",
                                "proposed_change": "Retain range without point estimate.",
                                "confidence": "high",
                            }
                        ],
                        "limitations": [],
                    }
                    for m in payload["initial_extraction"]["maps"]
                ],
            }
        elif stage == "refinement":
            issue_ids = [
                iss["issue_id"]
                for m in payload["visual_review"]["maps"]
                for iss in m["issues"]
            ]
            body = {
                "evidence": payload["initial_extraction"],
                "issue_resolutions": [
                    {
                        "issue_id": iid,
                        "decision": "declined",
                        "visual_basis": "Existing 40–60% range already matches legend.",
                    }
                    for iid in issue_ids
                ],
                "limitations": [],
            }
        elif stage == "feedback":
            evidence = copy.deepcopy(payload["latest_extraction"])
            signal = evidence["maps"][0]["signals"][0]
            signal["limitations"].append("An exact point value cannot be read from the legend.")
            body = {
                "evidence": evidence,
                "resolutions": [
                    {
                        "analyst_quote": payload["analyst_comments"],
                        "decision": "unverifiable",
                        "explanation": "The map legend supports the 40–60% interval only.",
                        "evidence_ids": [signal["source_id"]],
                    }
                ],
                "limitations": [],
            }
        elif stage == "draft":
            ev_alias = payload["evidence"]["maps"][0]["signals"][0]["evidence_id"]
            eligible_season = next(
                s["season_id"]
                for s in payload["case"]["calendar"]
                if s["mode"] != "excluded"
            )
            body = {
                "report": {
                    "headline": "Below-average rainfall observed across the northern test area",
                    "headline_evidence_ids": [ev_alias],
                    "paragraphs": [
                        {
                            "text": "The northern test area recorded 40–60% of average rainfall in August 2026.",
                            "evidence_ids": [ev_alias],
                            "season_ids": [eligible_season],
                        }
                    ],
                    "limitations": ["Point rainfall totals are unavailable from class-interval maps."],
                },
                "inability_reason": None,
            }
        elif stage == "report_review":
            body = {
                "issues": [],
                "limitations": ["No independent station gauge verification supplied."],
            }
        elif stage == "redraft":
            rep = copy.deepcopy(payload["initial_analysis"])
            rep.pop("headline_id", None)
            for para in rep["paragraphs"]:
                para.pop("block_id", None)
            body = {"report": rep, "inability_reason": None}
        elif stage in {"rewrite", "rewrite+structural-repair-v1"}:
            eligible_sids = [
                c["season_id"]
                for c in payload["case"]["calendar"]
                if c["mode"] != "excluded"
            ]
            current_bindings = payload.get("current_paragraph_season_ids") or []
            rewrite_sids = (
                list(current_bindings[0]["season_ids"])
                if current_bindings
                else [eligible_sids[0]]
            )
            if stage == "rewrite" and self.malformed_first_rewrite:
                # Return structurally invalid document (missing level-2 headline) to trigger +structural-repair-v1.
                body = {
                    "document": CanonicalDocument(
                        blocks=(Paragraph(content=(Text(text="Missing headline block."),)),)
                    ).model_dump(mode="json"),
                    "paragraph_season_ids": [
                        {"paragraph_index": 0, "season_ids": rewrite_sids}
                    ],
                }
            else:
                first_src = UUID(payload["allowed_citations"][0]["source_id"])
                instruction = payload["analyst_instruction"]
                rewritten = CanonicalDocument(
                    blocks=(
                        Heading(
                            level=2,
                            content=(
                                Text(text="Revised outlook: northern rainfall deficit persists"),
                                Text(text=" "),
                                Citation(source_id=first_src),
                            ),
                        ),
                        Paragraph(
                            content=(
                                Text(
                                    text=(
                                        "Following analyst guidance ("
                                        + instruction
                                        + "), the northern test area remained at 40–60% of average rainfall."
                                    )
                                ),
                                Text(text=" "),
                                Citation(source_id=first_src),
                            )
                        ),
                        Heading(level=3, content=(Text(text="Limitations"),)),
                        ListBlock(
                            ordered=False,
                            items=(
                                ListItem(
                                    content=(
                                        Text(
                                            text="Legend intervals do not resolve point-level totals."
                                        ),
                                    )
                                ),
                            ),
                        ),
                    )
                )
                body = {
                    "document": rewritten.model_dump(mode="json"),
                    "paragraph_season_ids": [
                        {"paragraph_index": 0, "season_ids": rewrite_sids}
                    ],
                }
        else:
            raise AssertionError(f"Unexpected model stage {stage!r}")

        return ModelResponse(
            text=json.dumps(body, ensure_ascii=False),
            input_tokens=150,
            output_tokens=90,
            finish_reason=self.finish_reason,
            raw_finish_reason=self.finish_reason,
            latency_ms=45,
        )


def _compose_test_env(tmp_path: Path, model: Any) -> tuple[Any, TestClient]:
    spec = seasonal_outlook_service_spec()
    settings = Settings(mode="local", local_data_dir=tmp_path / "data", frontend_origin=None)
    runtime = compose_local_service(spec, settings)
    from dataclasses import replace

    runtime = replace(runtime, model=model)
    register_seasonal_worker(runtime)
    sub_app = create_seasonal_outlook_app(runtime, SeasonalHttpConfig("local", None))
    host = create_api(
        {
            "LOCAL_MODE": "true",
            "LOCAL_DATA_DIR": str(tmp_path / "data"),
            "FRONTEND_ORIGIN": "http://127.0.0.1:5173",
        },
        spec=spec,
    )
    # Attach our model-injected sub_app directly on standalone test client for synchronous step control.
    from fastapi import FastAPI
    from app.services.seasonal_outlook.http import mount_seasonal_outlook

    api_host = FastAPI()
    mount_seasonal_outlook(api_host, sub_app, path="/api/v1")
    return runtime, TestClient(api_host)


def _drain(runtime: Any, max_steps: int = 10) -> int:
    ran = 0
    while ran < max_steps and runtime.executor.run_once():
        ran += 1
    return ran


@pytest.mark.parametrize("code", ["AFY", "AMX", "ASE"])
def test_end_to_end_hitl_2_workflow_wire_parity_revisions_reopen_and_three_exports(
    tmp_path: Path,
    code: str,
) -> None:
    region_id = (
        "eastern_africa_yemen"
        if code == "AFY"
        else next(r["region_id"] for r in regions() if code in r["map_codes"])
    )
    fake_model = SyntheticSeasonalModelProvider(malformed_first_rewrite=True)
    runtime, client = _compose_test_env(tmp_path / code, fake_model)

    # 1. Info & calendar preview
    info = client.get("/api/v1/seasonal-outlook/info")
    assert info.status_code == 200
    assert any(r["region_id"] == "eastern_africa_yemen" for r in info.json()["regions"])
    cal_prev = client.get(
        "/api/v1/seasonal-outlook/calendar-preview",
        params={"region_id": region_id, "report_date": "2026-09-16"},
    )
    assert cal_prev.status_code == 200
    assert cal_prev.json()["all_excluded"] is False

    # 2. Create session & upload large WebP map (2400 x 2000 to verify appendix bounding & original preservation)
    created = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": region_id,
            "report_date": "2026-09-16",
            "notes": "Synthetic offline HITL 2.0 test",
        },
    )
    assert created.status_code == 201, created.text
    session = created.json()
    sid = session["session_id"]
    assert session["status"] == "configuring"

    large_webp = make_image_bytes("WEBP", size=(2400, 2000), color="navy")
    large_webp_sha = hashlib.sha256(large_webp).hexdigest()
    up = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed", "note": "CHIRPS Aug anomaly", "issue_date": "2026-09-01"},
        files={"file": ("01_observed__aug.webp", large_webp, "image/webp")},
    )
    assert up.status_code == 200, up.text
    assert len(up.json()["staged_maps"]) == 1

    # Duplicate map image is rejected cleanly with 422.
    dup = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed"},
        files={"file": ("duplicate.webp", large_webp, "image/webp")},
    )
    assert dup.status_code == 422

    # 3. Start extraction (`so-preparation-v1`: extraction -> review -> refinement -> evidence_review interrupt)
    sess_now = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    ext_req_id = str(uuid4())
    ext = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={
            "request_id": ext_req_id,
            "expected_session_revision": sess_now["revision"],
            "timeout_seconds": 600,
        },
    )
    assert ext.status_code == 202, ext.text
    # Replay idempotency with identical request_id + body
    ext_replay = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={
            "request_id": ext_req_id,
            "expected_session_revision": sess_now["revision"],
            "timeout_seconds": 600,
        },
    )
    assert ext_replay.status_code == 202 and ext_replay.json()["replayed"] is True

    # Uploading another map after extraction start is rejected 409
    late_up = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed"},
        files={"file": ("new.png", make_image_bytes("PNG"), "image/png")},
    )
    assert late_up.status_code == 409

    _drain(runtime)
    sess_after_ext = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_after_ext["status"] == "awaiting_evidence_review"
    assert sess_after_ext["latest_evidence_version"] == 2
    assert sess_after_ext["input_package_artifact"] is not None

    # Verify input-package.zip is downloadable via session artifacts endpoint
    input_zip_id = sess_after_ext["input_package_artifact"]["artifact_id"]
    input_zip_res = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/artifacts/{input_zip_id}"
    )
    assert input_zip_res.status_code == 200
    with zipfile.ZipFile(io.BytesIO(input_zip_res.content)) as in_zf:
        assert "input.json" in in_zf.namelist()
        assert in_zf.read("maps/01.webp") == large_webp

    versions = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/evidence-versions").json()
    assert [v["version_number"] for v in versions] == [1, 2]
    v2_detail = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/evidence-versions/2").json()
    assert len(v2_detail["issue_resolutions"]) == 1

    # 4. Explicit confirmed=false is rejected 409
    bad_conf = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_after_ext["revision"],
            "version_number": 2,
            "confirmed": False,
        },
    )
    assert bad_conf.status_code == 409

    # 5. Analyst feedback round -> V3 + feedback_resolutions -> loops back to evidence_review interrupt
    fb = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/feedback",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_after_ext["revision"],
            "version_number": 2,
            "comments": "Can we read an exact point percentage from the northern anomaly?",
        },
    )
    assert fb.status_code == 202, fb.text
    _drain(runtime)

    sess_v3 = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_v3["status"] == "awaiting_evidence_review"
    assert sess_v3["latest_evidence_version"] == 3
    v3_detail = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/evidence-versions/3").json()
    assert v3_detail["feedback_resolutions"][0]["decision"] == "unverifiable"

    # Confirming stale V2 after V3 exists is rejected 409
    stale_conf = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_v3["revision"],
            "version_number": 2,
            "confirmed": True,
        },
    )
    assert stale_conf.status_code == 409

    # 6. Confirm V3 -> freezes immutable EvidenceManifest & plans single ReviewUnit
    conf_ev = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_v3["revision"],
            "version_number": 3,
            "confirmed": True,
        },
    )
    assert conf_ev.status_code == 202, conf_ev.text
    _drain(runtime)

    sess_ready = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_ready["status"] == "ready_for_drafting"
    assert sess_ready["evidence_version_id"] is not None
    assert sess_ready["confirmed_evidence_version"] == 3

    # Once EvidenceManifest is frozen, map evidence feedback is permanently rejected 409
    frozen_fb = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/feedback",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_ready["revision"],
            "version_number": 3,
            "comments": "Try editing frozen map evidence",
        },
    )
    assert frozen_fb.status_code == 409

    evidence_manifest = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/evidence").json()
    assert len(evidence_manifest["citations"]) == 1
    s1 = evidence_manifest["citations"][0]
    assert s1["label"] == "S1" and s1["provider"] == "seasonal_map"
    unit_plan = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/unit-plan").json()
    assert len(unit_plan["units"]) == 1
    unit_id = unit_plan["units"][0]["unit_id"]

    # 7. Start drafting (`so-full-review-v1`: draft -> report_review -> redraft -> human_review interrupt)
    start_draft = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_ready["revision"],
        },
    )
    assert start_draft.status_code == 202, start_draft.text
    _drain(runtime)

    sess_review = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_review["status"] == "awaiting_review"
    assert sess_review["active_unit_id"] == unit_id

    # --- 7-Stage Wire-Parity Proof Assertions ---
    assert [r["stage"] for r in fake_model.requests] == [
        "extraction",
        "review",
        "refinement",
        "feedback",
        "draft",
        "report_review",
        "redraft",
    ]
    prep_data = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/preparation").json()
    pack = prep_data["pack"]
    for req in fake_model.requests:
        projected = seasonal_vertex_schema(req["response_schema"])
        assert "$defs" not in json.dumps(projected)
        assert "$ref" not in json.dumps(projected)
        if req["stage"] in ("extraction", "review", "refinement", "feedback"):
            assert req["profile"] == "so_vision"
            assert req["max_output_tokens"] == 32768
            assert req["parts"] is not None and len(req["parts"]) == 3
            assert req["parts"][0].type == "text"
            assert json.loads(req["parts"][0].text) == req["payload"]
            assert json.loads(req["parts"][1].text)["figure_id"] == "f01"
            assert req["parts"][2].type == "image"
            assert req["parts"][2].mime_type == "image/webp"
            assert req["parts"][2].sha256 == large_webp_sha
            assert base64.b64decode(req["parts"][2].data_b64) == large_webp
            expected_sys, _ = prompts.evidence_prompt(
                {"pack": pack, **engine.profiles()}, req["stage"]
            )
            assert req["instructions"] == expected_sys
        else:
            # Strict prose-stage isolation: zero images, zero raw map comments, zero unconfirmed V1/review!
            assert req["profile"] == "so_report"
            assert req["max_output_tokens"] == 65536
            assert req["parts"] is None
            assert "analyst_comments" not in req["payload"]
            assert "evidence_v1" not in req["payload"]
            assert set(req["payload"]) <= {"case", "evidence", "initial_analysis", "draft_review"}
            expected_rep_sys = prompts.report_prompt(
                req["stage"], {"pack": pack, **engine.profiles()}
            )
            assert req["instructions"] == expected_rep_sys

    # 8. Inspect projected CanonicalDocument & test manual PUT /draft validation + save
    detail = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}").json()
    assert detail["working_revision"]["origin"] == "initial_model"
    initial_doc = detail["working_revision"]["document"]
    assert initial_doc["blocks"][0]["type"] == "heading"
    assert initial_doc["blocks"][0]["level"] == 2

    # Unknown citation UUID in PUT /draft is rejected 422
    bad_citation_doc = copy.deepcopy(initial_doc)
    bad_citation_doc["blocks"][1]["content"].append(
        {"type": "citation", "source_id": str(uuid4())}
    )
    bad_save = client.put(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/draft",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_review["revision"],
            "expected_unit_revision": detail["unit"]["revision"],
            "expected_review_id": detail["review_id"],
            "document": bad_citation_doc,
            "comment": "",
        },
    )
    assert bad_save.status_code == 422

    # Valid manual edit PUT /draft succeeds and creates `human_edit` TextRevision
    edited_doc = copy.deepcopy(initial_doc)
    edited_doc["blocks"][1]["content"][0]["text"] = (
        "Manual analyst edit: northern rainfall stayed at 40–60% of average."
    )
    saved = client.put(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/draft",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_review["revision"],
            "expected_unit_revision": detail["unit"]["revision"],
            "expected_review_id": detail["review_id"],
            "document": edited_doc,
            "comment": "Tightened wording",
        },
    )
    assert saved.status_code == 200, saved.text
    assert saved.json()["working_revision"]["origin"] == "human_edit"

    # 9. Isolated AI Rewrite (`REWRITE_POLICY` + `+structural-repair-v1` fallback when 1st attempt omits H2)
    sess_after_save = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    detail_after_save = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    rw = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/rewrite",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_after_save["revision"],
            "expected_unit_revision": detail_after_save["unit"]["revision"],
            "expected_review_id": detail_after_save["review_id"],
            "expected_evidence_version_id": sess_after_save["evidence_version_id"],
            "document": edited_doc,
            "comment": "Make the headline punchier while preserving uncertainty",
        },
    )
    assert rw.status_code == 202, rw.text
    _drain(runtime)

    assert [r["stage"] for r in fake_model.requests[-2:]] == [
        "rewrite",
        "rewrite+structural-repair-v1",
    ]
    for rw_req in fake_model.requests[-2:]:
        assert rw_req["parts"] is None
        assert "analyst_comments" not in rw_req["payload"]

    detail_rewritten = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    assert detail_rewritten["working_revision"]["origin"] == "rewrite"
    assert "Revised outlook" in detail_rewritten["working_revision"]["plain_text"]

    # 10. Confirm unit -> `review_complete` -> Assemble report -> Reopen fencing test!
    sess_pre_conf = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    conf_unit = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_pre_conf["revision"],
            "expected_unit_revision": detail_rewritten["unit"]["revision"],
            "expected_review_id": detail_rewritten["review_id"],
            "expected_evidence_version_id": sess_pre_conf["evidence_version_id"],
            "document": detail_rewritten["working_revision"]["document"],
            "comment": "",
        },
    )
    assert conf_unit.status_code == 200, conf_unit.text
    _drain(runtime)

    sess_complete = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_complete["status"] == "review_complete"

    # Enqueue assemble WITHOUT draining yet, then reopen to prove active assemble op is fenced/obsoleted!
    asm1 = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/reports/assemble",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_complete["revision"],
        },
    )
    assert asm1.status_code == 202
    fenced_op_id = asm1.json()["operation_id"]

    sess_assembling = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    detail_confirmed = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    reopen = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/reopen",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_assembling["revision"],
            "expected_unit_revision": detail_confirmed["unit"]["revision"],
            "confirmed_revision_id": detail_confirmed["unit"]["confirmed_revision_id"],
            "expected_evidence_version_id": sess_assembling["evidence_version_id"],
        },
    )
    assert reopen.status_code == 202, reopen.text
    fenced_op = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{fenced_op_id}"
    ).json()
    assert fenced_op["status"] == "obsolete"
    assert fenced_op["failure_class"] == "report_reopened"

    _drain(runtime)
    sess_reopened = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_reopened["status"] == "awaiting_review"
    detail_reopened = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    assert detail_reopened["working_revision"]["origin"] == "reopen"

    # Re-confirm and assemble final report
    reconf = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_reopened["revision"],
            "expected_unit_revision": detail_reopened["unit"]["revision"],
            "expected_review_id": detail_reopened["review_id"],
            "expected_evidence_version_id": sess_reopened["evidence_version_id"],
            "document": detail_reopened["working_revision"]["document"],
        },
    )
    assert reconf.status_code == 200
    _drain(runtime)

    sess_ready_asm = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    asm2 = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/reports/assemble",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_ready_asm["revision"],
        },
    )
    assert asm2.status_code == 202
    _drain(runtime)

    rep_status = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/reports").json()
    snapshot_id = rep_status["current_snapshot_id"]
    assert snapshot_id is not None
    preview = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/reports/{snapshot_id}"
    ).json()
    assert "Revised outlook" in preview["document"]["title"]

    # 11. Export all 3 Seasonal deliverables: `docx`, `docx_with_maps`, `artifacts_zip`
    exported_files: dict[str, bytes] = {}
    for fmt in ("docx", "docx_with_maps", "artifacts_zip"):
        cur_s = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
        exp_res = client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid}/exports",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": cur_s["revision"],
                "report_snapshot_id": snapshot_id,
                "format": fmt,
            },
        )
        assert exp_res.status_code == 202, exp_res.text
        _drain(runtime)

    rep_after_exp = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/reports/{snapshot_id}"
    ).json()
    exports_meta = rep_after_exp["output"]["exports"]
    assert {e["filename"] for e in exports_meta} == {
        "report.docx",
        "report-with-maps.docx",
        "artifacts.zip",
    }
    for exp_item in exports_meta:
        dl = client.get(
            f"/api/v1/seasonal-outlook/sessions/{sid}/exports/{exp_item['export_id']}/download"
        )
        assert dl.status_code == 200
        exported_files[exp_item["filename"]] = dl.content

    # Verify DOCX contents & bounded 1860x1800 appendix raster
    doc_plain = Document(io.BytesIO(exported_files["report.docx"]))
    assert len(doc_plain.inline_shapes) == 0
    assert any("40–60%" in p.text for p in doc_plain.paragraphs)
    assert any("[S1]" in p.text for p in doc_plain.paragraphs)

    doc_maps = Document(io.BytesIO(exported_files["report-with-maps.docx"]))
    assert len(doc_maps.inline_shapes) == 1
    with zipfile.ZipFile(io.BytesIO(exported_files["report-with-maps.docx"])) as docx_zf:
        media_entry = next(n for n in docx_zf.namelist() if n.startswith("word/media/"))
        with Image.open(io.BytesIO(docx_zf.read(media_entry))) as embedded_img:
            assert embedded_img.width <= 1860 and embedded_img.height <= 1800

    # Verify artifacts.zip preserves untouched original WebP, all audit request/response blobs, and zero gs:// URIs
    with zipfile.ZipFile(io.BytesIO(exported_files["artifacts.zip"])) as audit_zf:
        assert audit_zf.testzip() is None
        names = set(audit_zf.namelist())
        assert {
            "input.json",
            "provenance.json",
            "rules.json",
            "evidence.json",
            "evidence_v1.json",
            "review.json",
            "initial_analysis.json",
            "draft_review.json",
            "report.json",
            "evidence_manifest.json",
            "assembled_report.json",
            "evidence_versions/v1.json",
            "evidence_versions/v2.json",
            "evidence_versions/v3.json",
            "maps/01.webp",
            "report.docx",
            "report-with-maps.docx",
        } <= names
        assert audit_zf.read("maps/01.webp") == large_webp
        assert not any("checkpoint" in n for n in names)
        assert any(n.endswith("/request-1.json") for n in names)
        assert any(n.endswith("/response-1.json") for n in names)

    # Zero storage URIs leaked in any HTTP payload
    for check_path in (
        f"/api/v1/seasonal-outlook/sessions/{sid}",
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations",
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence-versions",
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence",
    ):
        payload_txt = client.get(check_path).text
        assert "gs://" not in payload_txt and "s3://" not in payload_txt


def test_transient_retry_crash_safe_stage_receipt_reuse_and_timeout_escalation(
    tmp_path: Path,
) -> None:
    # 1. Single transient failure in `review` is retried within the same operation (attempt 1 -> attempt 2).
    transient_model = SyntheticSeasonalModelProvider(fail_stage="review", fail_count=1)
    runtime, client = _compose_test_env(tmp_path / "transient", transient_model)

    sid = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={"region_id": "eastern_africa_yemen", "report_date": "2026-09-16"},
    ).json()["session_id"]
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed"},
        files={"file": ("map.png", make_image_bytes("PNG"), "image/png")},
    )
    s_now = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    ext = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={"request_id": str(uuid4()), "expected_session_revision": s_now["revision"]},
    )
    op_id = ext.json()["operation_id"]
    _drain(runtime)

    op_rec = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{op_id}").json()
    assert op_rec["status"] == "awaiting_human"
    assert [(c["stage"], c["attempt"], c["status"]) for c in op_rec["calls"]] == [
        ("extraction", 1, "validated"),
        ("review", 1, "failed"),
        ("review", 2, "validated"),
        ("refinement", 1, "validated"),
    ]

    # 2. Persistent failure in `report_review` during 3-stage drafting, then retry at 1800s timeout:
    #    completed `draft` stage MUST be reused from `stage_receipts` without re-calling the LLM!
    s_ev = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": s_ev["revision"],
            "version_number": 2,
            "confirmed": True,
        },
    )
    _drain(runtime)

    transient_model.requests.clear()
    transient_model.fail_stage = "report_review"
    transient_model.fail_count = None  # Fail both attempts in `report_review`

    s_ready = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    draft_op = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={"request_id": str(uuid4()), "expected_session_revision": s_ready["revision"]},
    ).json()["operation_id"]
    _drain(runtime)

    s_failed = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert s_failed["status"] == "operation_failed"
    assert [r["stage"] for r in transient_model.requests] == [
        "draft",
        "report_review",
        "report_review",
    ]

    # Invalid timeout preset (e.g. 900) is rejected 422
    bad_retry = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{draft_op}/retry",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": s_failed["revision"],
            "timeout_seconds": 900,
        },
    )
    assert bad_retry.status_code == 422

    # Clear failure and retry with 1800s timeout (lease_seconds capped to 1860s Cloud Tasks ceiling)
    transient_model.requests.clear()
    transient_model.fail_stage = None
    retried = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{draft_op}/retry",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": s_failed["revision"],
            "timeout_seconds": 1800,
        },
    )
    assert retried.status_code == 202, retried.text
    retry_op_id = retried.json()["operation_id"]
    retry_op_before = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{retry_op_id}"
    ).json()
    assert retry_op_before["timeout_seconds"] == 1800
    assert retry_op_before["lease_seconds"] == 1860
    assert retry_op_before["retry_of"] == draft_op

    _drain(runtime)
    # `draft` was already completed and persisted in `stage_receipts`, so only `report_review` and `redraft` ran!
    assert [r["stage"] for r in transient_model.requests] == ["report_review", "redraft"]
    assert client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()["status"] == "awaiting_review"


@pytest.mark.parametrize(
    "finish_reason,expected_code",
    [
        ("MAX_TOKENS", "llm_response_truncated"),
        ("SAFETY", "llm_response_contract_error"),
        ("BLOCKED", "llm_response_contract_error"),
    ],
)
def test_pre_validation_response_saved_before_truncation_or_safety_failure_and_secrets_redacted(
    tmp_path: Path,
    finish_reason: str,
    expected_code: str,
) -> None:
    bad_model = SyntheticSeasonalModelProvider(finish_reason=finish_reason)
    runtime, client = _compose_test_env(tmp_path / finish_reason, bad_model)

    sid = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={"region_id": "eastern_africa_yemen", "report_date": "2026-09-16"},
    ).json()["session_id"]
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed"},
        files={"file": ("map.png", make_image_bytes("PNG"), "image/png")},
    )
    rev = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()["revision"]
    op_id = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={"request_id": str(uuid4()), "expected_session_revision": rev},
    ).json()["operation_id"]
    _drain(runtime)

    op = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{op_id}").json()
    assert op["status"] == "failed"
    assert op["failure_class"] == expected_code
    assert len(op["calls"]) == 1
    assert op["calls"][0]["request_artifact"] is not None
    assert op["calls"][0]["response_artifact"] is not None
    assert op["calls"][0]["failure_code"] == expected_code
    # No partial evidence versions published on failed extraction
    assert client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/evidence-versions").json() == []

    # Verify credential redaction on unexpected upstream exceptions
    leaky_model = SyntheticSeasonalModelProvider(
        fail_stage="extraction",
        leaky_error="upstream rejected api_key=AIzaSySuperSecretKey12345, token: sk-abcdef1234567890",
    )
    runtime2, client2 = _compose_test_env(tmp_path / f"leaky_{finish_reason}", leaky_model)
    sid2 = client2.post(
        "/api/v1/seasonal-outlook/sessions",
        json={"region_id": "eastern_africa_yemen", "report_date": "2026-09-16"},
    ).json()["session_id"]
    client2.post(
        f"/api/v1/seasonal-outlook/sessions/{sid2}/maps",
        data={"product": "observed"},
        files={"file": ("map.png", make_image_bytes("PNG"), "image/png")},
    )
    rev2 = client2.get(f"/api/v1/seasonal-outlook/sessions/{sid2}").json()["revision"]
    op2_id = client2.post(
        f"/api/v1/seasonal-outlook/sessions/{sid2}/extract",
        json={"request_id": str(uuid4()), "expected_session_revision": rev2},
    ).json()["operation_id"]
    _drain(runtime2)

    op2 = client2.get(f"/api/v1/seasonal-outlook/sessions/{sid2}/operations/{op2_id}").json()
    for text_field in (op2["error_message"], op2["calls"][0]["error"]):
        assert text_field is not None
        assert "AIzaSySuperSecretKey12345" not in text_field
        assert "sk-abcdef1234567890" not in text_field
        assert "[redacted]" in text_field


def test_scientific_validators_image_bounds_and_preflight_cli() -> None:
    with pytest.raises(ValueError):
        inspect_image(b"x" * 30_000_001, "oversized.png")
    with pytest.raises(ValueError):
        inspect_image(b"not-an-image", "broken.png")
    assert inspect_image(make_image_bytes("WEBP"), "valid.webp") == ".webp"
    assert season_mode(12, [1, 2, 3]) == "future_only"
    assert season_mode(4, [1, 2, 3]) == "past_only"

    # Unknown figure IDs and empty/malformed JSON rejected by frozen scientific node contract
    pack = {
        "case_id": "2026-09-16__eastern_africa_yemen__12345678",
        "report_date": "2026-09-16",
        "report_month": "2026-09",
        "region_label": "Eastern Africa and Yemen (AFY)",
        "calendar": [{"season_id": "ond", "label": "OND", "rainy_months": [10, 11, 12], "mode": "future_only"}],
        "figure_ids": ["fig_01"],
        "figures": [{"figure_id": "fig_01", "metadata_note": "Forecast map"}],
        "availability_note": "Cutoff 2026-09-16",
        "limitations": [],
    }
    state = {
        "pack": pack,
        "images": [{"figure_id": "fig_01", "metadata_note": "Forecast map", "mime": "image/png"}],
        **engine.profiles(),
    }
    bad_reply = {
        "finish_reason": "STOP",
        "text": json.dumps({"maps": [{"figure_id": "invented"}]}),
    }
    with pytest.raises(ValueError):
        nodes.accept("extraction", state, bad_reply, "v1")
    for invalid_text in ("", "{invalid", "{}"):
        with pytest.raises(ValueError):
            nodes.accept("extraction", state, {"finish_reason": "STOP", "text": invalid_text}, "v1")

    # Verify validate_report catches postseason_non_observed, unreadable_evidence, and headline_sources_not_in_body
    rep_state = {
        "pack": {
            "case_id": "c1",
            "calendar": [{"season_id": "mam", "mode": "past_only"}],
        },
        "evidence": {
            "maps": [
                {
                    "figure_id": "f1",
                    "readability": "unreadable",
                    "product_kind": "forecast",
                    "signals": [{"evidence_id": "f1__v2__s001"}],
                }
            ]
        },
    }
    errs = rc.validate_report(
        {
            "case_id": "c1",
            "headline": "Test",
            "headline_evidence_ids": ["other_id"],
            "paragraphs": [
                {
                    "block_id": "p1",
                    "text": "Body",
                    "evidence_ids": ["f1__v2__s001"],
                    "season_ids": ["mam"],
                }
            ],
            "limitations": [],
        },
        rep_state,
    )
    assert "unreadable_evidence:f1__v2__s001" in errs
    assert "postseason_non_observed:f1__v2__s001" in errs
    assert "headline_sources_not_in_body" in errs

    # Offline preflight CLI supports --service seasonal_outlook and --service all with zero network calls
    so_preflight = run_preflight(
        ["--service", "seasonal_outlook", "--provider", "openai_compatible"],
        env={
            "SO_OPENAI_BASE_URL": "https://api.example.test/v1",
            "SO_OPENAI_API_KEY": "sk-test",
            "SO_MODEL": "gpt-4.1",
        },
    )
    assert so_preflight["ready"] is True
    assert so_preflight["network_calls"] == 0

    all_preflight = run_preflight(
        ["--service", "all", "--provider", "openai_compatible"],
        env={
            "HITL_OPENAI_BASE_URL": "https://api.example.test/v1",
            "HITL_OPENAI_API_KEY": "sk-test",
            "HITL_MODEL": "gpt-4.1",
        },
    )
    assert "seasonal_outlook" in all_preflight["services"]
    assert all_preflight["services"]["seasonal_outlook"]["ready"] is True


def test_multi_session_gcs_artifacts_scope_isolation_and_10k_limits(
    tmp_path: Path,
) -> None:
    """Defect 2 & 6.2 regression: GCSArtifacts + scoped repository never touches poisoned historical session blobs."""
    from contextlib import contextmanager
    from dataclasses import replace

    from fastapi import FastAPI
    from langgraph.types import Command

    from app.services.seasonal_outlook.http import mount_seasonal_outlook
    from app.shared.infrastructure.gcp.artifacts import GCSArtifacts
    from app.shared.infrastructure.local.checkpoints import SQLiteCheckpoints
    from app.shared.infrastructure.local.executor import LocalExecutor
    from app.shared.infrastructure.local.repository import SQLiteRepository
    from app.shared.infrastructure.operation_runtime import HitlOperationQueue
    from app.shared.persistence.artifact_references import references
    from app.shared.persistence.ports import StorageError

    class InMemoryGCSTransport:
        def __init__(self) -> None:
            self.blobs: dict[str, tuple[bytes, str]] = {}
            self.poisoned_ids: set[str] = set()
            self.read_log: list[str] = []

        def create(self, identity: str, content: bytes, mime_type: str) -> None:
            if identity not in self.blobs:
                self.blobs[identity] = (content, "1")

        def read(self, identity: str, generation: str | None, size: int) -> tuple[bytes, str]:
            self.read_log.append(identity)
            if identity in self.poisoned_ids:
                raise AssertionError(
                    f"Unscoped repository call touched poisoned historical blob {identity}!"
                )
            if identity not in self.blobs:
                raise StorageError(f"Missing blob {identity}")
            content, gen = self.blobs[identity]
            if generation is not None and gen != generation:
                raise StorageError("Generation mismatch")
            return content, gen

        def close(self) -> None:
            return None

    class GCSPrepareSQLiteRepository(SQLiteRepository):
        """SQLite repository driving real GCSArtifacts.prepare_transaction(rows, selected=selected)."""

        def __init__(self, path: Path, artifacts: GCSArtifacts, *, policy: Any) -> None:
            super().__init__(path, artifacts, policy=policy)
            self.generations: dict[str, dict[str, Any]] = {}
            self.unscoped_calls: list[str] = []

        def read(self, collection: str, identity: Any) -> Any:
            with super().transaction() as tx:
                return tx.get(collection, identity)

        def list_sessions(self, cursor: str | None, limit: int):
            collection = self.policy.session_collection or "sessions"
            with super().transaction() as tx:
                values = tx.scan(collection, after=cursor or "", limit=limit)
            return values, values[-1]["session_id"] if len(values) == limit else None

        @contextmanager
        def transaction(self, *, artifact_scope: Any = None):
            if artifact_scope is None:
                self.unscoped_calls.append("unscoped_transaction")
            uploads = (
                self.artifacts.new_references()
                if artifact_scope is not None and artifact_scope.include_new
                else []
            )
            inputs: list[Any] = []
            if artifact_scope is not None:
                with super().transaction() as read_tx:
                    if artifact_scope.session_id is not None:
                        rows = read_tx.connection.execute(
                            "SELECT value FROM records WHERE session_id=?",
                            (str(artifact_scope.session_id),),
                        ).fetchall()
                        inputs.extend(json.loads(r[0]) for r in rows)
                    for col, ident in artifact_scope.records:
                        val = read_tx.get(col, ident)
                        if val is not None:
                            inputs.append(val)
                selected = list(references(inputs))
                selected.extend(uploads)
                identities = sorted({str(ref.artifact_id) for ref in selected})
                catalog = [self.generations[i] for i in identities if i in self.generations]
            else:
                selected = None
                catalog = list(self.generations.values())

            self.artifacts.registered(catalog)
            with self.artifacts.prepare_transaction(catalog, selected=selected):
                with super().transaction() as tx:
                    yield tx
                    committed = []
                    for ref, gen in self.artifacts.commit_receipts():
                        row = {"reference": ref.model_dump(mode="json"), "generation": gen}
                        self.generations[str(ref.artifact_id)] = row
                        committed.append(row)
                self.artifacts.registered(committed)

        def command(
            self,
            namespace: str,
            request_id: Any,
            fingerprint: str,
            intent: Any,
            accept: Any,
            *,
            artifact_scope: Any = None,
        ):
            if artifact_scope is None:
                self.unscoped_calls.append(f"unscoped_command:{namespace}")
            # Include prior command outcome in selected scope for replay parity with PostgresRepository.
            effective_scope = artifact_scope
            with self.transaction(artifact_scope=effective_scope) as tx:
                row = tx.connection.execute(
                    "SELECT fingerprint,outcome FROM commands WHERE namespace=? AND request_id=?",
                    (namespace, str(request_id)),
                ).fetchone()
                if row:
                    if row[0] != fingerprint:
                        from app.shared.persistence.ports import StorageConflict

                        raise StorageConflict("idempotency_conflict")
                    outcome = json.loads(row[1])
                    self.artifacts.verify_references(outcome)
                    return outcome, True
                outcome = accept(tx)
                self.artifacts.verify_references(outcome)
                from app.shared.infrastructure.local.repository import encode

                tx.connection.execute(
                    "INSERT INTO commands VALUES(?,?,?,?,?)",
                    (namespace, str(request_id), fingerprint, encode(intent), encode(outcome)),
                )
                return outcome, False

    spec = seasonal_outlook_service_spec()
    transport = InMemoryGCSTransport()
    gcs_artifacts = GCSArtifacts(
        transport,
        cache_ttl_seconds=0.0,
        cache_max_bytes=0,
        id_prefix="so",
    )
    repo = GCSPrepareSQLiteRepository(
        tmp_path / "gcs_scoped.sqlite",
        gcs_artifacts,
        policy=spec.storage_policy,
    )
    gcs_artifacts.generation_lookup = lambda ident: (
        repo.generations[ident]["generation"] if ident in repo.generations else None
    )
    checkpoints = SQLiteCheckpoints(
        tmp_path / "gcs_checkpoints",
        policy=spec.checkpoint_policy,
    )
    queue = HitlOperationQueue(repo, default_lease_seconds=spec.default_lease_seconds)
    executor = LocalExecutor(
        queue,
        queue.submit,
        default_lease_seconds=spec.default_lease_seconds,
    )
    fake_model = SyntheticSeasonalModelProvider(malformed_first_rewrite=False)
    base_runtime = compose_local_service(
        spec,
        Settings(mode="local", local_data_dir=tmp_path / "unused", frontend_origin=None),
    )
    runtime = replace(
        base_runtime,
        repository=repo,
        artifacts=gcs_artifacts,
        checkpoints=checkpoints,
        executor=executor,
        model=fake_model,
    )
    register_seasonal_worker(runtime)
    sub_app = create_seasonal_outlook_app(runtime, SeasonalHttpConfig("local", None))
    host = FastAPI()
    mount_seasonal_outlook(host, sub_app, path="/api/v1")
    client = TestClient(host)
    _ = Command  # keep import clean

    # 1. Session A creates, uploads, and runs extraction (registering multiple artifacts in GCS).
    s_a = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "eastern_africa_yemen",
            "report_date": "2026-09-16",
            "notes": "Historical Session A",
        },
    ).json()
    sid_a = s_a["session_id"]
    map_a = make_image_bytes("PNG", size=(200, 200), color="darkred")
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_a}/maps",
            data={"product": "observed", "note": "Session A map"},
            files={"file": ("01_observed__a.png", map_a, "image/png")},
        ).status_code
        == 200
    )
    sess_a_now = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_a}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_a}/extract",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_a_now["revision"],
                "timeout_seconds": 600,
            },
        ).status_code
        == 202
    )
    _drain(runtime)
    session_a_artifact_ids = set(repo.generations.keys())
    assert len(session_a_artifact_ids) >= 5

    # Poison ALL of Session A's blobs in GCS! Any unscoped transaction will crash immediately.
    transport.poisoned_ids.update(session_a_artifact_ids)

    # 2. Session B runs the entire lifecycle (including 9,500-char map note & 9,500-char review comment!).
    s_b_res = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "eastern_africa_yemen",
            "report_date": "2026-09-16",
            "notes": "Isolated Session B",
        },
    )
    assert s_b_res.status_code == 201, s_b_res.text
    sid_b = s_b_res.json()["session_id"]

    long_map_note = "N" * 9500
    map_b1 = make_image_bytes("PNG", size=(220, 220), color="teal")
    map_b2 = make_image_bytes("PNG", size=(240, 220), color="olive")
    up1 = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid_b}/maps",
        data={"product": "observed", "note": long_map_note},
        files={"file": ("01_observed__b1.png", map_b1, "image/png")},
    )
    assert up1.status_code == 200, up1.text
    assert len(up1.json()["staged_maps"][0]["note"]) == 9500

    up2 = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid_b}/maps",
        data={"product": "seasonal_rain", "note": "Temp map to delete"},
        files={"file": ("04_seasonal_rain__b2.png", map_b2, "image/png")},
    )
    assert up2.status_code == 200
    del_fig_id = up2.json()["staged_maps"][1]["figure_id"]
    assert (
        client.delete(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/maps/{del_fig_id}"
        ).status_code
        == 200
    )

    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/extract",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
                "timeout_seconds": 600,
            },
        ).status_code
        == 202
    )
    _drain(runtime)

    assert (
        client.get(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/evidence-versions"
        ).status_code
        == 200
    )
    assert (
        client.get(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/evidence-versions/2"
        ).status_code
        == 200
    )

    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/evidence/confirm",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
                "version_number": 2,
                "confirmed": True,
            },
        ).status_code
        == 202
    )
    _drain(runtime)

    unit_plan = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}/unit-plan").json()
    uid_b = unit_plan["units"][0]["unit_id"]
    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/drafting/start",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
                "timeout_seconds": 600,
            },
        ).status_code
        == 202
    )
    _drain(runtime)

    detail_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}/units/{uid_b}").json()
    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    long_prose_comment = "C" * 9500
    save_res = client.put(
        f"/api/v1/seasonal-outlook/sessions/{sid_b}/units/{uid_b}/draft",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_b["revision"],
            "expected_unit_revision": detail_b["unit"]["revision"],
            "expected_review_id": detail_b["review_id"],
            "document": detail_b["working_revision"]["document"],
            "comment": long_prose_comment,
        },
    )
    assert save_res.status_code == 200, save_res.text
    assert len(save_res.json()["working_revision"]["comment"]) == 9500

    detail_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}/units/{uid_b}").json()
    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/units/{uid_b}/confirm",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
                "expected_unit_revision": detail_b["unit"]["revision"],
                "expected_review_id": detail_b["review_id"],
                "expected_evidence_version_id": sess_b["evidence_version_id"],
                "document": detail_b["working_revision"]["document"],
                "comment": long_prose_comment,
            },
        ).status_code
        == 200
    )
    _drain(runtime)

    sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
    assert (
        client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/reports/assemble",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
            },
        ).status_code
        == 202
    )
    _drain(runtime)

    rep_status = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}/reports").json()
    snap_id = rep_status["current_snapshot_id"]
    assert snap_id is not None
    assert (
        client.get(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/reports/{snap_id}"
        ).status_code
        == 200
    )

    for fmt in ("docx", "docx_with_maps", "artifacts_zip"):
        sess_b = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}").json()
        exp_res = client.post(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/exports",
            json={
                "request_id": str(uuid4()),
                "expected_session_revision": sess_b["revision"],
                "report_snapshot_id": snap_id,
                "format": fmt,
            },
        )
        assert exp_res.status_code == 202, exp_res.text
        _drain(runtime)

    ops_list = client.get(f"/api/v1/seasonal-outlook/sessions/{sid_b}/operations")
    assert ops_list.status_code == 200
    latest_op_id = ops_list.json()["operations"][0]["operation_id"]
    assert (
        client.get(
            f"/api/v1/seasonal-outlook/sessions/{sid_b}/operations/{latest_op_id}"
        ).status_code
        == 200
    )
    assert repo.unscoped_calls == []


def test_zero_trust_interrupt_authority_retry_rebinding_and_full_review_topology(
    tmp_path: Path,
) -> None:
    """Defect 5 regression: unpersisted or mismatched Command(resume=...) is rejected; retry rebinds pending_operation_id; rewrite routes via validate_and_save_draft."""
    from langgraph.types import Command

    from app.services.seasonal_outlook.graph import full_review_graph, preparation_graph
    from app.services.seasonal_outlook.storage_policy import (
        FULL_REVIEW_NAMESPACE,
        PREPARATION_NAMESPACE,
    )
    from app.services.seasonal_outlook.worker import checkpoint_owner
    from app.shared.infrastructure.operation_runtime import OperationContext
    from app.shared.persistence.ports import CheckpointOwner, StorageConflict
    from app.shared.persistence.records import require, update

    fake_model = SyntheticSeasonalModelProvider(malformed_first_rewrite=False)
    runtime, client = _compose_test_env(tmp_path / "defect5", fake_model)

    # 1. Verify compiled full_review_graph topology routes rewrite_unit -> validate_and_save_draft -> human_review.
    dummy_op = {
        "operation_id": str(uuid4()),
        "session_id": str(uuid4()),
        "revision": 0,
        "kind": "draft",
        "status": "running",
    }
    dummy_ctx = OperationContext(runtime.repository, dummy_op, "tok")
    with runtime.checkpoints.open(
        FULL_REVIEW_NAMESPACE,
        owner=CheckpointOwner(dummy_op["session_id"], lambda _tx: None),
    ) as saver:
        compiled = full_review_graph(runtime, dummy_ctx, saver)
        edges = set(compiled.builder.edges)
        assert ("rewrite_unit", "validate_and_save_draft") in edges
        assert ("validate_and_save_draft", "human_review") in edges
        assert ("rewrite_unit", "human_review") not in edges

    # 2. Pause a session at `evidence_review` (`so-preparation-v1`).
    sid = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "eastern_africa_yemen",
            "report_date": "2026-09-16",
            "notes": "Zero-trust test",
        },
    ).json()["session_id"]
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        data={"product": "observed"},
        files={"file": ("01_observed__z.png", make_image_bytes("PNG"), "image/png")},
    )
    sess_now = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    ext_op_id = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_now["revision"],
            "timeout_seconds": 600,
        },
    ).json()["operation_id"]
    _drain(runtime)
    assert (
        client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()["status"]
        == "awaiting_evidence_review"
    )

    # Direct graph resume WITHOUT persisted Repository authority must raise StorageConflict("stale_review_resume").
    spoof_op = {
        "operation_id": ext_op_id,
        "session_id": sid,
        "revision": 0,
        "kind": "evidence_confirm",
        "status": "running",
    }
    spoof_ctx = OperationContext(runtime.repository, spoof_op, "spoof-tok")
    cfg = {"configurable": {"thread_id": sid, "checkpoint_ns": ""}}
    with runtime.checkpoints.open(
        PREPARATION_NAMESPACE,
        owner=CheckpointOwner(sid, lambda _tx: None),
    ) as saver:
        p_graph = preparation_graph(runtime, spoof_ctx, saver)
        with pytest.raises(StorageConflict, match="stale_review_resume"):
            p_graph.invoke(
                Command(resume={"action": "confirm", "operation_id": ext_op_id}),
                cfg,
                durability="sync",
            )

        # Persisted pending_action bound to a DIFFERENT operation_id must ALSO raise StorageConflict("stale_review_resume").
        with runtime.repository.transaction() as tx:
            ev = require(tx, "evidence_state", sid)
            update(
                tx,
                "evidence_state",
                sid,
                ev,
                pending_action="confirm",
                pending_operation_id=str(uuid4()),
            )
        with pytest.raises(StorageConflict, match="stale_review_resume"):
            p_graph.invoke(
                Command(resume={"action": "confirm", "operation_id": ext_op_id}),
                cfg,
                durability="sync",
            )
        with runtime.repository.transaction() as tx:
            ev = require(tx, "evidence_state", sid)
            update(
                tx,
                "evidence_state",
                sid,
                ev,
                pending_action=None,
                pending_operation_id=None,
            )

    # 3. Fail `evidence_feedback` once -> retry_operation rebinds pending_operation_id and succeeds to V3!
    fake_model.fail_stage = "feedback"
    fake_model.fail_count = None
    sess_now = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    fb_res = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/feedback",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_now["revision"],
            "version_number": 2,
            "comments": "Can we read an exact point percentage from the northern anomaly?",
        },
    )
    assert fb_res.status_code == 202
    failed_fb_op_id = fb_res.json()["operation_id"]
    _drain(runtime)
    fake_model.fail_stage = None

    sess_failed = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_failed["status"] == "operation_failed"
    retry_fb = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{failed_fb_op_id}/retry",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_failed["revision"],
            "expected_operation_attempt": 1,
            "timeout_seconds": 1200,
        },
    )
    assert retry_fb.status_code == 202, retry_fb.text
    rebound_fb_op_id = retry_fb.json()["operation_id"]
    assert (
        runtime.repository.read("evidence_state", sid)["pending_operation_id"]
        == rebound_fb_op_id
    )
    _drain(runtime)
    sess_v3 = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_v3["status"] == "awaiting_evidence_review"
    assert sess_v3["latest_evidence_version"] == 3

    # 4. Confirm V3 -> start drafting -> pause at `human_review` (`so-full-review-v1`).
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_v3["revision"],
            "version_number": 3,
            "confirmed": True,
        },
    )
    _drain(runtime)
    sess_ready = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    draft_op_id = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_ready["revision"],
            "timeout_seconds": 600,
        },
    ).json()["operation_id"]
    _drain(runtime)
    sess_rev = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_rev["status"] == "awaiting_review"
    unit_id = sess_rev["active_unit_id"]
    assert unit_id is not None

    # Direct graph resume on `human_review` without persisted Repository authority must raise StorageConflict("stale_review_resume").
    spoof_draft_op = {
        "operation_id": draft_op_id,
        "session_id": sid,
        "revision": 0,
        "kind": "confirm",
        "status": "running",
        "unit_id": unit_id,
    }
    spoof_draft_ctx = OperationContext(runtime.repository, spoof_draft_op, "spoof-tok-2")
    with runtime.checkpoints.open(
        FULL_REVIEW_NAMESPACE,
        owner=CheckpointOwner(sid, lambda _tx: None),
    ) as saver:
        fr_graph = full_review_graph(runtime, spoof_draft_ctx, saver)
        with pytest.raises(StorageConflict, match="stale_review_resume"):
            fr_graph.invoke(
                Command(
                    resume={
                        "action": "confirm",
                        "unit_id": unit_id,
                        "operation_id": draft_op_id,
                    }
                ),
                cfg,
                durability="sync",
            )

        # Mismatched pending_operation_id on reviews[unit_id] must ALSO raise StorageConflict("stale_review_resume").
        with runtime.repository.transaction() as tx:
            rev_rec = require(tx, "reviews", unit_id)
            update(
                tx,
                "reviews",
                unit_id,
                rev_rec,
                pending_action="rewrite",
                pending_operation_id=str(uuid4()),
            )
        with pytest.raises(StorageConflict, match="stale_review_resume"):
            fr_graph.invoke(
                Command(
                    resume={
                        "action": "rewrite",
                        "unit_id": unit_id,
                        "operation_id": draft_op_id,
                    }
                ),
                cfg,
                durability="sync",
            )
        with runtime.repository.transaction() as tx:
            rev_rec = require(tx, "reviews", unit_id)
            update(
                tx,
                "reviews",
                unit_id,
                rev_rec,
                pending_action=None,
                pending_operation_id=None,
            )

    # 5. Fail `rewrite` once -> retry_operation rebinds pending_operation_id and succeeds via rewrite_unit -> validate_and_save_draft -> human_review!
    fake_model.fail_stage = "rewrite"
    fake_model.fail_count = None
    detail_now = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    rw_res = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/rewrite",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_rev["revision"],
            "expected_unit_revision": detail_now["unit"]["revision"],
            "expected_review_id": detail_now["review_id"],
            "expected_evidence_version_id": sess_rev["evidence_version_id"],
            "document": detail_now["working_revision"]["document"],
            "comment": "Tighten headline phrasing",
        },
    )
    assert rw_res.status_code == 202
    failed_rw_op_id = rw_res.json()["operation_id"]
    _drain(runtime)
    fake_model.fail_stage = None

    sess_rw_failed = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_rw_failed["status"] == "operation_failed"
    retry_rw = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/operations/{failed_rw_op_id}/retry",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess_rw_failed["revision"],
            "expected_operation_attempt": 1,
            "timeout_seconds": 1200,
        },
    )
    assert retry_rw.status_code == 202, retry_rw.text
    rebound_rw_op_id = retry_rw.json()["operation_id"]
    assert (
        runtime.repository.read("reviews", unit_id)["pending_operation_id"]
        == rebound_rw_op_id
    )
    _drain(runtime)

    sess_after_rw = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_after_rw["status"] == "awaiting_review"
    detail_after_rw = client.get(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}"
    ).json()
    assert detail_after_rw["working_revision"]["origin"] == "rewrite"
    _ = checkpoint_owner


# ---------------------------------------------------------------------------
# Business Rules Compliance Tests (SO-1.1 through SO-7.3; Phases 1–5)
# ---------------------------------------------------------------------------


def test_phase1_afy_first_class_widened_calendar_and_injected_clock(tmp_path: Path) -> None:
    from dataclasses import replace
    from datetime import UTC, date, datetime
    from app.services.seasonal_outlook import inputs
    from app.services.seasonal_outlook.inputs import calendar_for, region_option

    all_regions = regions()
    assert len(all_regions) == 10
    afy = next(r for r in all_regions if r["region_id"] == "eastern_africa_yemen")
    assert afy["map_codes"] == ["AFY"]
    assert set(afy["optional_map_codes"]) == {"AFE", "YEM"}
    assert region_option(afy) == "AFY — Eastern Africa and Yemen (AFY)"

    # 2-arg backward compatibility
    assert season_mode(1, [3, 4, 5]) == "excluded"
    assert season_mode(2, [3, 4, 5]) == "future_only"
    assert season_mode(6, [3, 4, 5]) == "past_only"

    # Widened windows (lead=3, close=2) + Option 2A overlap -> past_and_future
    assert season_mode(12, [3, 4, 5], 3, 2) == "future_only"
    assert season_mode(1, [3, 4, 5], 3, 2) == "future_only"
    assert season_mode(7, [3, 4, 5], 3, 2) == "past_only"
    assert season_mode(8, [3, 4, 5], 3, 2) == "excluded"
    # 8-month winter season (Oct-May): Jun=+1 (past_only), Jul=+2/-3 overlap (past_and_future), Aug=-2 (future_only)
    assert season_mode(6, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2) == "past_only"
    assert season_mode(7, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2) == "past_and_future"
    assert season_mode(8, [10, 11, 12, 1, 2, 3, 4, 5], 3, 2) == "future_only"
    # 9-month season (Mar-Nov): Dec=+1/-3 & Jan=+2/-2 -> past_and_future, Feb=-1 -> future_only
    assert season_mode(12, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2) == "past_and_future"
    assert season_mode(1, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2) == "past_and_future"
    assert season_mode(2, [3, 4, 5, 6, 7, 8, 9, 10, 11], 3, 2) == "future_only"

    # Verify AMX in September reflects widened calendar cleanly
    amx = next(r for r in all_regions if r["region_id"] == "latin_america_caribbean")
    amx_sep = {c["season_id"]: c["mode"] for c in calendar_for(amx, date(2026, 9, 17))}
    assert amx_sep == {
        "primera": "past_only",
        "postrera": "past_and_future",
        "south_america_northern": "past_and_future",
        "south_america_southern": "future_only",
    }

    # Verify /info exposes map_selection_note and injected clock governs cutoff validation
    fake_model = SyntheticSeasonalModelProvider()
    runtime, client = _compose_test_env(tmp_path / "clock", fake_model)
    from fastapi import FastAPI
    from app.services.seasonal_outlook.http import mount_seasonal_outlook

    fixed_clock = lambda: datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    runtime_fixed = replace(runtime, clock=fixed_clock)
    sub_fixed = create_seasonal_outlook_app(runtime_fixed, SeasonalHttpConfig("local", None))
    api_fixed = FastAPI()
    mount_seasonal_outlook(api_fixed, sub_fixed, path="/api/v1")
    client_fixed = TestClient(api_fixed)

    info_json = client_fixed.get("/api/v1/seasonal-outlook/info").json()
    lac_info = next(r for r in info_json["regions"] if r["region_id"] == "latin_america_caribbean")
    assert lac_info["map_selection_note"]
    assert lac_info["map_codes"] == ["AMX", "AMC", "AMS"]

    # Date 2026-05-11 is in the future relative to injected clock 2026-05-10 -> 422
    future_res = client_fixed.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "horn_of_africa",
            "report_date": "2026-05-11",
            "notes": "",
        },
    )
    assert future_res.status_code == 422
    assert future_res.json()["error"]["code"] == "future_cutoff_date"

    # Date 2026-05-10 matches injected clock -> 201, and inputs.prepare obeys today=
    ok_res = client_fixed.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "horn_of_africa",
            "report_date": "2026-05-10",
            "notes": "",
        },
    )
    assert ok_res.status_code == 201
    with pytest.raises(ValueError, match="future"):
        inputs.prepare("horn_of_africa", "2026-05-11", "", "run12345", [], today=date(2026, 5, 10))


def test_phase2_iso_dates_vertex_projection_mode_eligibility_and_lifecycle_hardening(
    tmp_path: Path,
) -> None:
    from pydantic import ValidationError
    from app.services.seasonal_outlook import engine
    from app.services.seasonal_outlook.nodes import feedback as feedback_node_mod
    from app.services.seasonal_outlook.nodes import refinement as refinement_node_mod
    from app.services.seasonal_outlook.preparation_service import check_draft_eligibility
    from app.services.seasonal_outlook.science import evidence_contract as ec
    from app.services.seasonal_outlook.science.schemas import MapReading

    base_map = {
        "figure_id": "f01",
        "title_as_read": "Rainfall",
        "product_kind": "observed",
        "variable": "rainfall",
        "metric": "% of average",
        "units": "%",
        "reference_baseline": None,
        "period_as_read": "Aug 2026",
        "valid_start": "2026-08-01",
        "valid_end": "2026-08-31",
        "issue_date": None,
        "geographic_coverage": "Region",
        "legend_as_read": "40-60%",
        "readability": "readable",
        "signals": [],
        "limitations": ["No anomalies"],
    }
    assert MapReading.model_validate(base_map).valid_start == "2026-08-01"
    for bad_date in ("", "Sep 2026", "20260801", "2026-W32-1", "2026-02-30"):
        with pytest.raises(ValidationError):
            MapReading.model_validate({**base_map, "valid_start": bad_date})
        with pytest.raises(ValidationError):
            MapReading.model_validate({**base_map, "valid_end": bad_date})
        with pytest.raises(ValidationError):
            MapReading.model_validate({**base_map, "issue_date": bad_date})

    # Verify seasonal_vertex_schema strips pattern while keeping format='date' and description
    v_schema = seasonal_vertex_schema(MapReading.model_json_schema())
    vs_props = v_schema["properties"]["valid_start"]
    assert "pattern" not in json.dumps(vs_props)
    assert '"format": "date"' in json.dumps(vs_props)

    # Hardened check_map_dates: single-sided invalid, empty string, observed valid_end > cutoff
    state = {"pack": {"report_date": "2026-09-16"}}
    with pytest.raises(ValueError, match="valid_start"):
        engine.check_map_dates(
            {"maps": [{**base_map, "valid_start": "20260801", "valid_end": None}]}, state
        )
    with pytest.raises(ValueError, match="issue_date"):
        engine.check_map_dates({"maps": [{**base_map, "issue_date": ""}]}, state)
    with pytest.raises(ValueError, match="Observed map valid_end"):
        engine.check_map_dates(
            {"maps": [{**base_map, "product_kind": "observed", "valid_end": "2026-09-20"}]}, state
        )
    # Forecast and mixed maps MAY have valid_end > cutoff
    engine.check_map_dates(
        {"maps": [{**base_map, "product_kind": "forecast", "valid_end": "2026-12-31"}]}, state
    )
    engine.check_map_dates(
        {"maps": [{**base_map, "product_kind": "mixed", "valid_end": "2026-09-30"}]}, state
    )

    # Unknown evidence stage raises explicitly
    with pytest.raises(ValueError, match="Unknown evidence stage"):
        ec.schema("invalid_stage", {"figures": {"f01": "fig1"}, "evidence": {}, "issues": {}})

    # Mode-compatible draft eligibility matrix (SO-3.1, Option 6A)
    def _bundle(kind: str) -> dict[str, Any]:
        return {
            "case_id": "c1",
            "maps": [
                {
                    **base_map,
                    "figure_id": "fig1",
                    "product_kind": kind,
                    "signals": [
                        {
                            "evidence_id": "fig1__v1__s001",
                            "geography": "North",
                            "signal": "Dry",
                            "magnitude_as_read": "40-60%",
                            "legend_class": "40-60%",
                            "location_in_figure": "North",
                            "confidence": "medium",
                            "limitations": [],
                        }
                    ],
                }
            ],
        }

    past_pack = {"case_id": "c1", "calendar": [{"season_id": "s1", "mode": "past_only"}]}
    fut_pack = {"case_id": "c1", "calendar": [{"season_id": "s1", "mode": "future_only"}]}
    both_pack = {"case_id": "c1", "calendar": [{"season_id": "s1", "mode": "past_and_future"}]}

    assert check_draft_eligibility(past_pack, _bundle("observed"))[0] is True
    for bad_k in ("forecast", "mixed", "other", "unknown"):
        assert check_draft_eligibility(past_pack, _bundle(bad_k))[0] is False

    assert check_draft_eligibility(fut_pack, _bundle("forecast"))[0] is True
    assert check_draft_eligibility(fut_pack, _bundle("mixed"))[0] is True
    for bad_k in ("observed", "other", "unknown"):
        assert check_draft_eligibility(fut_pack, _bundle(bad_k))[0] is False

    for ok_k in ("observed", "forecast", "mixed", "other", "unknown"):
        assert check_draft_eligibility(both_pack, _bundle(ok_k))[0] is True

    # Feedback CRLF verbatim quote normalization & stage_limitations retention
    pack = {
        "case_id": "c1",
        "report_date": "2026-09-16",
        "figure_ids": ["fig1"],
        "calendar": [{"season_id": "s1", "mode": "past_and_future"}],
    }
    prev_ev = _bundle("observed")
    fb_state = {
        "pack": pack,
        "evidence": prev_ev,
        "analyst_comments": "Line one\r\nLine two",
    }
    fb_resp = {
        "finish_reason": "STOP",
        "text": json.dumps(
            {
                "evidence": {
                    "maps": [
                        {
                            **base_map,
                            "figure_id": "f01",
                            "signals": [
                                {
                                    "source_id": "e001",
                                    "geography": "North",
                                    "signal": "Dry",
                                    "magnitude_as_read": "40-60%",
                                    "legend_class": "40-60%",
                                    "location_in_figure": "North",
                                    "confidence": "medium",
                                    "limitations": [],
                                }
                            ],
                        }
                    ]
                },
                "resolutions": [
                    {
                        "analyst_quote": "Line one\nLine two",
                        "decision": "applied",
                        "explanation": "Applied cleanly.",
                        "evidence_ids": ["e001"],
                    }
                ],
                "limitations": ["Feedback stage note preserved"],
            }
        ),
    }
    fb_accepted = feedback_node_mod.accept(fb_state, fb_resp, "v3")
    assert fb_accepted["stage_limitations"] == ["Feedback stage note preserved"]

    ref_state = {
        "pack": pack,
        "evidence_v1": prev_ev,
        "review": {"maps": [{"figure_id": "fig1", "issues": []}], "overall_limitations": []},
    }
    ref_resp = {
        "finish_reason": "STOP",
        "text": json.dumps(
            {
                "evidence": json.loads(fb_resp["text"])["evidence"],
                "issue_resolutions": [],
                "limitations": ["Refinement stage note preserved"],
            }
        ),
    }
    ref_accepted = refinement_node_mod.accept(ref_state, ref_resp, "v2")
    assert ref_accepted["stage_limitations"] == ["Refinement stage note preserved"]

    # start_drafting from REVIEW status must be rejected 409 (prevents session wedging)
    fake_model = SyntheticSeasonalModelProvider()
    runtime, client = _compose_test_env(tmp_path / "start_review", fake_model)
    sid = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "eastern_africa_yemen",
            "report_date": "2026-09-16",
            "notes": "",
        },
    ).json()["session_id"]
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        files={"file": ("01_observed__a.png", make_image_bytes(), "image/png")},
        data={"product": "observed"},
    )
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={"request_id": str(uuid4()), "expected_session_revision": sess["revision"]},
    )
    _drain(runtime)
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess["revision"],
            "version_number": sess["latest_evidence_version"],
            "confirmed": True,
        },
    )
    _drain(runtime)
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={"request_id": str(uuid4()), "expected_session_revision": sess["revision"]},
    )
    _drain(runtime)
    sess_rev = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_rev["status"] == "awaiting_review"
    second_start = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={"request_id": str(uuid4()), "expected_session_revision": sess_rev["revision"]},
    )
    assert second_start.status_code == 409
    assert second_start.json()["error"]["code"] == "invalid_session_state"


def test_phase3_citations_option5b_paragraph_season_ids_and_isolation(tmp_path: Path) -> None:
    from datetime import UTC, datetime
    from app.services.seasonal_outlook import schemas as s
    from app.services.seasonal_outlook.contracts import (
        report_to_canonical_document,
        resolve_paragraph_season_ids,
        validate_seasonal_document,
    )
    from app.services.seasonal_outlook.revisions import _rewrite_answer_model
    from app.services.seasonal_outlook.science.files import model_case
    from app.shared.documents.rich_text.schema import SourceCitation
    from app.shared.infrastructure.gcp.response_schema import vertex_schema
    from app.shared.types import ArtifactRef

    # 1. Per-map figure_notes reach prose via model_case without images/comments
    sample_pack = {
        "case_id": "c1",
        "report_date": "2026-09-16",
        "report_month": "2026-09",
        "region_label": "LAC",
        "calendar": [
            {"season_id": "primera", "mode": "past_only"},
            {"season_id": "postrera", "mode": "past_and_future"},
        ],
        "figure_ids": ["fig1", "fig2"],
        "figures": [
            {
                "figure_id": "fig1",
                "path": "maps/01.png",
                "sha256": "a" * 64,
                "analyst_note": "Covers Primera only",
                "metadata_note": "Observed rainfall (% of average). Covers Primera only",
            }
        ],
        "analyst_notes": "",
        "availability_note": "Report date and availability cutoff: 2026-09-16. ",
        "limitations": [],
    }
    prose_case = model_case(sample_pack)
    assert prose_case["figure_notes"] == [
        {
            "figure_id": "fig1",
            "metadata_note": "Observed rainfall (% of average). Covers Primera only",
        }
    ]
    assert "path" not in json.dumps(prose_case)

    # 2. Validate citation loopholes (a), (b), (c), Option 5B, Option 3A, Option 4A
    obs_uuid = uuid4()
    fc_uuid = uuid4()
    dummy_art = ArtifactRef(
        artifact_id=uuid4(), sha256="a" * 64, size=10, mime_type="application/json"
    )
    manifest = s.EvidenceManifest(
        evidence_version_id=uuid4(),
        session_id=uuid4(),
        created_at=datetime(2026, 9, 16, tzinfo=UTC),
        confirmed_evidence_version=2,
        confirmed_evidence_sha256="b" * 64,
        confirmed_bundle_artifact=dummy_art,
        pack_artifact=dummy_art,
        citations=(
            SourceCitation(
                source_id=obs_uuid,
                label="S1",
                provider="seasonal_map",
                title="Obs dry",
                source="obs.png",
            ),
            SourceCitation(
                source_id=fc_uuid,
                label="S2",
                provider="seasonal_map",
                title="Forecast wet",
                source="fc.png",
            ),
        ),
        signal_details=(
            s.SignalCitationDetail(
                source_id=obs_uuid,
                label="S1",
                evidence_id="fig1__v1__s001",
                figure_id="fig1",
                product_kind="observed",
                variable="rainfall",
                metric="% of average",
                period_as_read="Aug 2026",
                readability="readable",
                geography="Central America",
                signal="Below average",
                location_in_figure="Center",
                confidence="medium",
            ),
            s.SignalCitationDetail(
                source_id=fc_uuid,
                label="S2",
                evidence_id="fig2__v1__s001",
                figure_id="fig2",
                product_kind="forecast",
                variable="rainfall",
                metric="Prob.> Median",
                period_as_read="OND 2026",
                readability="readable",
                geography="Central America",
                signal="Wetter tercile",
                location_in_figure="Center",
                confidence="medium",
            ),
        ),
    )

    # (a) 0-citation H2 headline rejected on new writes, accepted ONLY under legacy_compat=True (Option 3A)
    no_h2_cite = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Uncited headline"),)),
            Paragraph(content=(Text(text="Observed dryness."), Text(text=" "), Citation(source_id=obs_uuid))),
        )
    )
    with pytest.raises(ValueError, match="headline_missing_citations"):
        validate_seasonal_document(no_h2_cite, manifest, calendar=sample_pack["calendar"])
    validate_seasonal_document(
        no_h2_cite, manifest, calendar=sample_pack["calendar"], legacy_compat=True
    )

    # (b) Uncited body paragraph rejected when no notes, allowed under Option 5B when analyst notes exist
    with_uncited_para = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Headline"), Text(text=" "), Citation(source_id=obs_uuid))),
            Paragraph(content=(Text(text="Observed dryness."), Text(text=" "), Citation(source_id=obs_uuid))),
            Paragraph(content=(Text(text="According to analyst-supplied context, La Nina watch is active."),)),
        )
    )
    with pytest.raises(ValueError, match="uncited_body_paragraph"):
        validate_seasonal_document(
            with_uncited_para,
            manifest,
            calendar=sample_pack["calendar"],
            allow_uncited_body_paragraphs=False,
        )
    validate_seasonal_document(
        with_uncited_para,
        manifest,
        calendar=sample_pack["calendar"],
        allow_uncited_body_paragraphs=True,
    )

    # (c) Post-Limitations Heading citation does not satisfy body_citations
    post_lim_heading_cite = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Headline"), Text(text=" "), Citation(source_id=fc_uuid))),
            Paragraph(content=(Text(text="Observed body."), Text(text=" "), Citation(source_id=obs_uuid))),
            Heading(level=3, content=(Text(text="Limitations"),)),
            Heading(level=3, content=(Text(text="Note"), Citation(source_id=fc_uuid))),
        )
    )
    with pytest.raises(ValueError, match="headline_sources_not_in_body"):
        validate_seasonal_document(post_lim_heading_cite, manifest, calendar=sample_pack["calendar"])

    # (d) Per-paragraph season_ids enforcement & carry-forward (Option 4A)
    amx_report = {
        "case_id": "c1",
        "headline": "Dry Primera followed by wetter Postrera outlook",
        "headline_evidence_ids": ["fig1__v1__s001", "fig2__v1__s001"],
        "paragraphs": [
            {
                "text": "Primera ended drier than average.",
                "evidence_ids": ["fig1__v1__s001"],
                "season_ids": ["primera"],
            },
            {
                "text": "Postrera outlook favours wetter conditions.",
                "evidence_ids": ["fig2__v1__s001"],
                "season_ids": ["postrera"],
            },
        ],
        "limitations": [],
    }
    doc = report_to_canonical_document(amx_report, manifest, calendar=sample_pack["calendar"])
    initial_bindings = (
        s.ParagraphSeasonBinding(paragraph_index=0, season_ids=("primera",)),
        s.ParagraphSeasonBinding(paragraph_index=1, season_ids=("postrera",)),
    )
    # Editing paragraph 0 (primera=past_only) to cite a forecast signal must fail 422 postseason_non_observed!
    bad_edit = CanonicalDocument(
        blocks=(
            doc.blocks[0],
            Paragraph(
                content=(
                    Text(text="Primera ended dry and forecast wetter."),
                    Text(text=" "),
                    Citation(source_id=obs_uuid),
                    Text(text=" "),
                    Citation(source_id=fc_uuid),
                )
            ),
            doc.blocks[2],
        )
    )
    carried = resolve_paragraph_season_ids(
        bad_edit, previous_document=doc, previous_bindings=initial_bindings
    )
    assert carried == initial_bindings
    with pytest.raises(ValueError, match="postseason_non_observed"):
        validate_seasonal_document(
            bad_edit,
            manifest,
            calendar=sample_pack["calendar"],
            paragraph_season_ids=carried,
        )

    # Verify SeasonalRewriteAnswer dynamic schema projects cleanly through vertex_subset_v3
    rw_model = _rewrite_answer_model(sample_pack["calendar"])
    v3_schema = vertex_schema(rw_model.model_json_schema())
    assert set(v3_schema["required"]) == {"document", "paragraph_season_ids"}
    season_enum = v3_schema["properties"]["paragraph_season_ids"]["items"]["properties"]["season_ids"]["items"]["enum"]
    assert season_enum == ["primera", "postrera"]


def test_phase4_v2_prompts_stage_decoupling_and_effective_rules_archive(tmp_path: Path) -> None:
    from app.services.seasonal_outlook import prompts
    from app.services.seasonal_outlook.science.profiles import profiles

    state = profiles()
    assert prompts.PROMPT_VERSION == "seasonal-prompts-v2"
    assert prompts.REWRITE_PROMPT_VERSION == "seasonal-rewrite-v2"

    # 1. rewrite_prompt contains zero legacy alias / null-report contradictions
    rw_prompt = prompts.rewrite_prompt(state)
    for forbidden in ("report=null", "inability_reason", "e001", "evidence aliases"):
        assert forbidden not in rw_prompt
    assert "~300 words" in rw_prompt
    assert "paragraph_season_ids" in rw_prompt
    assert "valid_start < report_date < valid_end" in rw_prompt

    # 2. report_review strips W03 and G2W02
    review_rule_ids = {r["rule_id"] for r in prompts.effective_rules(state, stage="report_review")}
    assert "W03" not in review_rule_ids
    assert "G2W02" not in review_rule_ids
    assert "A01" in review_rule_ids

    # 3. feedback K2R02 mentions partially_applied and omits stale V2
    fb_prompt, fb_rules = prompts.evidence_prompt(state, "feedback")
    k2r02 = next(r for r in fb_rules if r["rule_id"] == "K2R02")["effective"]
    assert "partially_applied" in k2r02
    assert "V2" not in k2r02
    assert "INVERTED" in fb_prompt  # Table 2A temperature polarity guard
    assert "<50%..>200%" in fb_prompt  # Table 2A dual-ramp guard

    # 4. draft prompt includes ~300 words, future_only mixed permission, SO-4.4, SO-5.3, SO-5.4
    draft_p = prompts.report_prompt("draft", state)
    assert "~300 words" in draft_p
    assert "observed-plus-forecast" in draft_p
    assert "next ten days" in draft_p
    assert "cash-based transfers" in draft_p


def test_phase5_six_non_blocking_reviewer_warnings_notes_awareness_and_confirm(
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime
    from app.services.seasonal_outlook import schemas as s
    from app.services.seasonal_outlook.reviewer_warnings import (
        detect_seasonal_reviewer_warnings,
    )
    from app.shared.documents.rich_text.schema import SourceCitation
    from app.shared.types import ArtifactRef

    mixed_uid = uuid4()
    prob_uid = uuid4()
    unk_uid = uuid4()
    dummy_art = ArtifactRef(
        artifact_id=uuid4(), sha256="a" * 64, size=10, mime_type="application/json"
    )
    manifest = s.EvidenceManifest(
        evidence_version_id=uuid4(),
        session_id=uuid4(),
        created_at=datetime(2026, 9, 16, tzinfo=UTC),
        confirmed_evidence_version=2,
        confirmed_evidence_sha256="b" * 64,
        confirmed_bundle_artifact=dummy_art,
        pack_artifact=dummy_art,
        citations=(
            SourceCitation(
                source_id=mixed_uid, label="S1", provider="seasonal_map", title="1-mo mixed", source="m.png"
            ),
            SourceCitation(
                source_id=prob_uid, label="S2", provider="seasonal_map", title="OND prob", source="p.png"
            ),
            SourceCitation(
                source_id=unk_uid, label="S3", provider="seasonal_map", title="Unknown", source="u.png"
            ),
        ),
        signal_details=(
            s.SignalCitationDetail(
                source_id=mixed_uid,
                label="S1",
                evidence_id="fig1__v1__s001",
                figure_id="fig1",
                product_kind="mixed",
                variable="rainfall",
                metric="% of average",
                period_as_read="1-30 Sep 2026",
                readability="readable",
                geography="Sudan",
                signal="Below average",
                location_in_figure="North",
                confidence="medium",
            ),
            s.SignalCitationDetail(
                source_id=prob_uid,
                label="S2",
                evidence_id="fig2__v1__s001",
                figure_id="fig2",
                product_kind="forecast",
                variable="rainfall",
                metric="Prob.> Median",
                period_as_read="OND 2026",
                readability="readable",
                geography="Yemen",
                signal="Higher chance drier",
                location_in_figure="West",
                confidence="medium",
            ),
            s.SignalCitationDetail(
                source_id=unk_uid,
                label="S3",
                evidence_id="fig3__v1__s001",
                figure_id="fig3",
                product_kind="unknown",
                variable="rainfall",
                metric="index",
                period_as_read="Sep 2026",
                readability="readable",
                geography="Ethiopia",
                signal="Dry patch",
                location_in_figure="East",
                confidence="medium",
            ),
        ),
    )

    risky_doc = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Outlook headline"), Text(text=" "), Citation(source_id=mixed_uid))),
            Paragraph(
                content=(
                    Text(
                        text=(
                            "Northern Sudan observed deficits during September [S1] and e001. "
                            "Kenya and Short Rains face La Nina and IPC Phase 3 pressures. "
                            "We recommend cash-based transfers immediately."
                        )
                    ),
                    Text(text=" "),
                    Citation(source_id=mixed_uid),
                )
            ),
            Paragraph(
                content=(
                    Text(text="OND will bring 150 mm over Yemen with **bold** emphasis."),
                    Text(text=" "),
                    Citation(source_id=prob_uid),
                )
            ),
            Paragraph(
                content=(
                    Text(text="Eastern Ethiopia also showed a dry patch."),
                    Text(text=" "),
                    Citation(source_id=unk_uid),
                )
            ),
            Heading(level=3, content=(Text(text="Limitations"),)),
            ListBlock(
                ordered=False,
                items=(ListItem(content=(Text(text="No ENSO or IPC data supplied."),)),),
            ),
        )
    )
    warns = detect_seasonal_reviewer_warnings(
        risky_doc,
        manifest=manifest,
        region_id="eastern_africa_yemen",
        calendar=[{"season_id": "sudans_meher", "mode": "past_and_future"}],
        session_notes="",
    )
    codes = {w.code for w in warns}
    assert {
        "so_mixed_map_observed_wording",
        "so_probabilistic_determinism_or_amount",
        "so_unsupplied_external_context",
        "so_cbt_or_operational_recommendation",
        "so_out_of_scope_geography_leak",
        "so_raw_alias_or_markup_leak",
        "so_unknown_product_kind_cited",
    } <= codes
    unk_warn = next(w for w in warns if w.code == "so_unknown_product_kind_cited")
    assert unk_warn.severity == "info"

    # SO-5.3 notes awareness: supplying La Nina & IPC in session_notes suppresses external context warning!
    clean_with_notes = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Dry outlook"), Text(text=" "), Citation(source_id=mixed_uid))),
            Paragraph(
                content=(
                    Text(
                        text=(
                            "Northern Sudan shows observed-plus-forecast deficits in September. "
                            "According to analyst-supplied context, La Nina watch and IPC Phase 3 persist "
                            "and the subregion warrants close monitoring."
                        )
                    ),
                    Text(text=" "),
                    Citation(source_id=mixed_uid),
                )
            ),
            Heading(level=3, content=(Text(text="Limitations"),)),
            ListBlock(
                ordered=False,
                items=(ListItem(content=(Text(text="Kenya and Somalia are outside AFY scope."),)),),
            ),
        )
    )
    suppressed = detect_seasonal_reviewer_warnings(
        clean_with_notes,
        manifest=manifest,
        region_id="eastern_africa_yemen",
        calendar=[{"season_id": "sudans_meher", "mode": "past_and_future"}],
        session_notes="NOAA reports weak La Nina watch; FEWS NET notes IPC Phase 3 in Sudan.",
    )
    assert suppressed == ()

    # Dynamic calendar awareness on AMX: Argentina flagged ONLY when south_america_southern is excluded
    amx_doc = CanonicalDocument(
        blocks=(
            Heading(level=2, content=(Text(text="Outlook"), Text(text=" "), Citation(source_id=prob_uid))),
            Paragraph(
                content=(
                    Text(text="Northern Argentina favours drier conditions."),
                    Text(text=" "),
                    Citation(source_id=prob_uid),
                )
            ),
        )
    )
    w_excl = detect_seasonal_reviewer_warnings(
        amx_doc,
        manifest=manifest,
        region_id="latin_america_caribbean",
        calendar=[{"season_id": "south_america_southern", "mode": "excluded"}],
    )
    assert any(w.code == "so_out_of_scope_geography_leak" for w in w_excl)
    w_active = detect_seasonal_reviewer_warnings(
        amx_doc,
        manifest=manifest,
        region_id="latin_america_caribbean",
        calendar=[{"season_id": "south_america_southern", "mode": "future_only"}],
    )
    assert not any(w.code == "so_out_of_scope_geography_leak" for w in w_active)

    # HTTP integration: warnings returned on PUT /draft & GET /units/{id}, yet POST /confirm still succeeds!
    fake_model = SyntheticSeasonalModelProvider()
    runtime, client = _compose_test_env(tmp_path / "warnings_http", fake_model)
    sid = client.post(
        "/api/v1/seasonal-outlook/sessions",
        json={
            "request_id": str(uuid4()),
            "region_id": "eastern_africa_yemen",
            "report_date": "2026-09-16",
            "notes": "",
        },
    ).json()["session_id"]
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/maps",
        files={"file": ("01_observed__a.png", make_image_bytes(), "image/png")},
        data={"product": "observed"},
    )
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/extract",
        json={"request_id": str(uuid4()), "expected_session_revision": sess["revision"]},
    )
    _drain(runtime)
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/evidence/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess["revision"],
            "version_number": sess["latest_evidence_version"],
            "confirmed": True,
        },
    )
    _drain(runtime)
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/drafting/start",
        json={"request_id": str(uuid4()), "expected_session_revision": sess["revision"]},
    )
    _drain(runtime)
    sess = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    unit_id = sess["active_unit_id"]
    detail = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}").json()
    edited_doc = copy.deepcopy(detail["working_revision"]["document"])
    edited_doc["blocks"][1]["content"][0]["text"] = (
        "Northern Sudan saw deficits; recommend cash-based transfers and note La Nina impacts."
    )
    put_res = client.put(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/draft",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess["revision"],
            "expected_unit_revision": detail["unit"]["revision"],
            "expected_review_id": detail["review_id"],
            "document": edited_doc,
            "comment": "Trigger advisory badges",
        },
    )
    assert put_res.status_code == 200, put_res.text
    put_codes = {w["code"] for w in put_res.json()["reviewer_warnings"]}
    assert "so_cbt_or_operational_recommendation" in put_codes
    assert "so_unsupplied_external_context" in put_codes

    detail2 = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}").json()
    assert {w["code"] for w in detail2["reviewer_warnings"]} == put_codes

    # Confirm MUST NOT be blocked by Tier-2 warnings!
    sess2 = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    conf_res = client.post(
        f"/api/v1/seasonal-outlook/sessions/{sid}/units/{unit_id}/confirm",
        json={
            "request_id": str(uuid4()),
            "expected_session_revision": sess2["revision"],
            "expected_unit_revision": detail2["unit"]["revision"],
            "expected_review_id": detail2["review_id"],
            "expected_evidence_version_id": sess2["evidence_version_id"],
            "comment": "Confirming despite advisory warnings",
        },
    )
    assert conf_res.status_code == 200, conf_res.text
    _drain(runtime)
    sess_done = client.get(f"/api/v1/seasonal-outlook/sessions/{sid}").json()
    assert sess_done["status"] == "review_complete"
