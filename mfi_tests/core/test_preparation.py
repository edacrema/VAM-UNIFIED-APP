import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient
from fixtures.synthetic_mfi import (
    SyntheticSpec,
    build_csv_bytes,
    build_dataframe,
    build_loaded,
    build_profile,
)

from app.api import create_app
from app.bootstrap import compose
from app.services.mfi_drafter.evidence import section_specs
from app.services.mfi_drafter.preparation_service import read_json
from app.services.mfi_drafter.render_worker import RenderWorker, figure_jobs
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.config import Settings
from app.shared.persistence.records import update

ROOT = Path(__file__).resolve().parents[2]
PARITY = json.loads((ROOT / "specs/baseline/round-02-parity.json").read_text())


def canonical_hash(value):
    return hashlib.sha256(
        (json.dumps(value, sort_keys=True, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
    ).hexdigest()


def setup(root):
    settings = Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)})
    deps = compose(settings)
    return TestClient(create_app(settings, deps)), deps


def start(client, content):
    request_id = str(uuid4())
    validation = client.post(
        "/api/v1/mfi/validate-csv",
        data={"request_id": request_id},
        files={"file": ("synthetic.csv", content, "text/csv")},
    )
    assert validation.status_code == 200, validation.text
    preview = validation.json()
    assert preview["valid"], preview
    body = {
        "request_id": str(uuid4()),
        "validated_input_id": preview["validation_id"],
        "input_sha256": preview["input_sha256"],
    }
    result = client.post("/api/v1/mfi/sessions", json=body)
    assert result.status_code == 202, result.text
    return result.json(), body, preview


def test_legacy_analysis_figures_retry_and_http_partial_preparation():
    root = ROOT / "qa/p04" / ("integration-" + uuid4().hex)
    client, deps = setup(root)
    content = build_csv_bytes(
        SyntheticSpec(
            country="Synthetic Republic", market_count=4, region_count=2, item_market_ratio=0.5
        )
    )
    accepted, body, preview = start(client, content)
    session_id, operation_id = accepted["session_id"], accepted["operation_id"]
    # Explicitly preserve the completed Round 2 partial topology and compatibility proof.
    with deps.repository.transaction() as tx:
        current = tx.get("preparation", session_id)
        update(
            tx,
            "preparation",
            session_id,
            current,
            graph_namespace="mfi-preparation-v1",
            configuration={
                k: v for k, v in current["configuration"].items() if k != "analysis_version"
            },
            retrieval="not_implemented",
            context_analysis="not_implemented",
        )
    base = f"/api/v1/mfi/sessions/{session_id}"
    calls = []

    class OneFailure:
        def __init__(self):
            self.worker = RenderWorker()

        def run(self, job):
            calls.append(job["figure_id"])
            if job["figure_id"] == "overview_table" and calls.count("overview_table") == 1:
                raise RuntimeError("Explicit synthetic one-chart failure")
            return self.worker.run(job)

        def close(self):
            self.worker.close()

    register(deps, OneFailure)
    assert deps.executor.run_once()
    first = client.get(base + "/preparation")
    assert first.status_code == 200, first.text
    first = first.json()
    assert first["analysis"] == "succeeded", deps.repository.read("operations", operation_id)
    assert first["status"] == "failed"
    assert [f["figure_id"] for f in first["figures"] if f["status"] == "failed"] == [
        "overview_table"
    ]
    session = client.get(base).json()
    retry_body = {
        "request_id": str(uuid4()),
        "expected_session_revision": session["revision"],
        "expected_operation_attempt": 1,
    }
    retried = client.post(base + f"/operations/{operation_id}/retry", json=retry_body)
    assert retried.status_code == 202, retried.text
    assert deps.executor.run_once()
    preparation = client.get(base + "/preparation").json()
    assert preparation["status"] == "partial" and not preparation["frozen_evidence_ready"]
    assert preparation["retrieval"] == preparation["context_analysis"] == "not_implemented"
    assert preparation["profile"] == first["profile"]
    assert calls.count("overview_table") == 2 and all(
        calls.count(x) == 1 for x in set(calls) - {"overview_table"}
    )
    session = client.get(base).json()
    assert session["status"] == "preparation_incomplete" and session["active_operation_id"] is None
    assert session["evidence_version_id"] is None and session["ordered_unit_ids"] == []
    operation = client.get(base + "/operations/" + retried.json()["operation_id"]).json()
    assert operation["status"] == "succeeded" and operation["retry_of"] == operation_id
    assert client.get(base + "/evidence").status_code == 409
    replay = client.post("/api/v1/mfi/sessions", json=body).json()
    assert replay["operation_id"] == operation_id and replay["replayed"]
    numerical = client.get(base + "/analysis").json()
    assert (
        canonical_hash(numerical)
        == PARITY["csv_path_exact"]["profile.json"]["canonical_json_sha256"]
    )
    assert len(preparation["numerical_tables"]) == 7
    coverage = read_json(deps.artifacts, preparation["annex_coverage"])
    assert coverage["complete"]
    visual = root / "visual"
    visual.mkdir()
    for figure in preparation["figures"]:
        if figure["status"] != "ready":
            continue
        image = client.get(base + "/artifacts/" + figure["image"]["artifact_id"])
        assert image.status_code == 200 and image.content.startswith(b"\x89PNG")
        (visual / (figure["figure_id"] + ".png")).write_bytes(image.content)
        assert (
            client.get(
                f"/api/v1/mfi/sessions/{uuid4()}/artifacts/" + figure["image"]["artifact_id"]
            ).status_code
            == 404
        )
    actual_jobs = read_json(deps.artifacts, preparation["figure_jobs"])
    assert (
        canonical_hash([{**j, "run_id": "parity-round02"} for j in actual_jobs])
        == PARITY["csv_path_exact"]["jobs.json"]["canonical_json_sha256"]
    )
    for field, name in [
        ("annex", "annex.json"),
        ("annex_coverage", "coverage.json"),
        ("selected_units", "units.json"),
    ]:
        assert (
            canonical_hash(read_json(deps.artifacts, preparation[field]))
            == PARITY["csv_path_exact"][name]["canonical_json_sha256"]
        )
    for table in preparation["numerical_tables"]:
        assert table["artifact"]["sha256"] == PARITY["csv_path_exact"][table["name"]]["sha256"]
    assert client.get(base + "/figures?limit=2").json()["next_cursor"] == 2
    assert client.get("/api/v1/mfi/sessions?limit=101").status_code == 422
    # Persist convenient inspected proof metadata; database and outputs remain in this unique run.
    (root / "verified.json").write_text(
        json.dumps({"accepted": accepted, "preparation": preparation, "calls": calls}, indent=2),
        encoding="utf-8",
    )
    (ROOT / "qa/p04/latest-integration.txt").write_text(str(root), encoding="utf-8")


def test_validation_failure_idempotency_and_wrong_input_hash(tmp_path):
    client, deps = setup(tmp_path)
    request_id = str(uuid4())

    def upload(content):
        return client.post(
            "/api/v1/mfi/validate-csv",
            data={"request_id": request_id},
            files={"file": ("input.csv", content)},
        )

    result = upload(b"MarketName\nSynthetic")
    assert (
        result.status_code == 200
        and not result.json()["valid"]
        and result.json()["validation_id"] is None
    )
    assert result.json()["issues"]
    assert upload(b"other\ninput").status_code == 409
    accepted, body, _ = start(client, build_csv_bytes(SyntheticSpec(market_count=2)))
    assert (
        client.post("/api/v1/mfi/sessions", json={**body, "input_sha256": "a" * 64}).status_code
        == 409
    )
    assert (
        client.post(
            "/api/v1/mfi/sessions",
            json={**body, "request_id": str(uuid4()), "input_sha256": "a" * 64},
        ).status_code
        == 409
    )
    artifact = deps.repository.read("sessions", accepted["session_id"])["input"]
    from app.shared.types import ArtifactRef

    deps.artifacts.path(ArtifactRef.model_validate(artifact).artifact_id).write_bytes(b"corrupted")
    assert client.get("/api/v1/mfi/sessions/" + accepted["session_id"]).status_code == 503


def test_p00_legacy_dataframe_semantics_exact():
    spec = SyntheticSpec(
        country="Synthetic Republic", market_count=4, region_count=2, item_market_ratio=0.5
    )
    profile = build_profile(spec, analysis_version="mfi-analysis-phase2-v1").model_dump(mode="json")
    values = {
        "analytical-profile.json": profile,
        "selected-units.json": {
            family: section_specs(profile, family) for family in ("dimensions", "markets")
        },
        "chart-inputs.json": figure_jobs(
            {**build_loaded(spec), "assessment_profile": profile, "run_id": "p00-synthetic"}
        ),
    }
    assert {name: canonical_hash(value) for name, value in values.items()} == PARITY[
        "p00_dataframe_exact"
    ]


def test_separate_production_worker_no_coordinates_and_read_after_restart():
    root = ROOT / "qa/p04" / ("worker-" + uuid4().hex)
    client, deps = setup(root)
    frame = build_dataframe(SyntheticSpec(market_count=2))
    frame["MarketLatitude"] = ""
    frame["MarketLongitude"] = ""
    accepted, _, _ = start(client, frame.to_csv(index=False).encode())
    from subprocess_support import python_child

    env = {
        **os.environ,
        "PYTHONPATH": str(ROOT),
        "PYTHON_DOTENV_DISABLED": "1",
        "LOCAL_MODE": "true",
        "LOCAL_DATA_DIR": str(root),
        "PYTHONUTF8": "1",
        "MFI_MODEL_PROVIDER": "",
        "SEERIST_API_KEY": "",
        "RELIEFWEB_APPNAME": "",
    }
    arguments, env = python_child(["-m", "app.worker", "--once"], env)
    with (root / "worker.log").open("w") as output:
        completed = subprocess.run(
            arguments,
            cwd=ROOT,
            env=env,
            stdout=output,
            stderr=output,
            timeout=180,
        )
    assert completed.returncode == 0
    restarted, _ = setup(root)
    base = "/api/v1/mfi/sessions/" + accepted["session_id"]
    preparation = restarted.get(base + "/preparation").json()
    assert preparation["status"] == "partial", preparation
    figure = next(f for f in preparation["figures"] if f["figure_id"] == "geographic_map")
    assert figure["status"] == "not_applicable" and figure["image"] is None
    assert (
        restarted.get(base + "/operations/" + accepted["operation_id"]).json()["status"]
        == "awaiting_human"
    )
    assert deps.repository.read("operation_results", accepted["operation_id"]) is None
    assert restarted.get(base).json()["status"] == "awaiting_context_decision"
    assert all(
        o["diagnostic_code"] == "missing_credentials"
        for o in restarted.get(base + "/sources").json()["outcomes"]
    )
