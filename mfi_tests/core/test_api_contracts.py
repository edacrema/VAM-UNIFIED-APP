import json
from pathlib import Path
from uuid import uuid4

import pytest

from app.services.mfi_drafter import schemas
from app.services.mfi_drafter.contracts import ContractError
from app.services.mfi_drafter.schemas import ApiError, ConfirmUnit


def test_shared_typescript_consumer_payloads_validate_without_schema_divergence():
    fixture = Path(__file__).resolve().parents[2] / "contracts/fixtures/commands-v1.json"
    payloads = json.loads(fixture.read_text(encoding="utf-8"))
    for payload in payloads.values():
        model = getattr(schemas, payload["model"])
        assert model.model_validate(payload["value"]).model_dump(mode="json") == payload["value"]


def test_real_proof_roundtrip_and_word_over_http(client, proof_request):
    response = client.post("/api/v1/proof/round-trip", json=proof_request.model_dump(mode="json"))
    assert response.status_code == 200
    assert response.json()["scope"] == "stateless_editor_proof"
    word = client.post("/api/v1/proof/docx", json=proof_request.model_dump(mode="json"))
    assert word.status_code == 200 and word.content.startswith(b"PK")
    assert "wordprocessingml.document" in word.headers["content-type"]


def test_production_commands_never_fabricate_success(client, proof_request):
    session_id, unit_id, request_id = uuid4(), uuid4(), uuid4()
    base = f"/api/v1/mfi/sessions/{session_id}"
    confirm = ConfirmUnit(
        request_id=request_id,
        expected_session_revision=0,
        expected_unit_revision=0,
        document=proof_request.document,
        expected_evidence_version_id=uuid4(),
        dependencies=(),
    ).model_dump(mode="json")
    cases = [
        ("get", "/api/v1/mfi/sessions", None),
        ("get", base, None),
        ("get", base + "/evidence", None),
        ("get", base + f"/units/{unit_id}", None),
        (
            "post",
            "/api/v1/mfi/sessions",
            {
                "request_id": str(request_id),
                "validated_input_id": str(uuid4()),
                "input_sha256": "a" * 64,
            },
        ),
        (
            "put",
            base + f"/units/{unit_id}/draft",
            {
                k: v
                for k, v in confirm.items()
                if k not in {"expected_evidence_version_id", "dependencies"}
            },
        ),
        ("post", base + f"/units/{unit_id}/confirm", confirm),
        (
            "post",
            base + f"/units/{unit_id}/rewrite",
            {**confirm, "comment": "Clarify the supplied evidence."},
        ),
        (
            "post",
            base + f"/units/{unit_id}/reopen",
            {
                "request_id": str(request_id),
                "expected_session_revision": 0,
                "expected_unit_revision": 0,
                "confirmed_revision_id": str(uuid4()),
                "expected_evidence_version_id": str(uuid4()),
                "dependencies": [],
            },
        ),
        (
            "post",
            base + "/context-decision",
            {
                "request_id": str(request_id),
                "expected_session_revision": 0,
                "decision": "retry_failed",
                "failed_sources": [{"outcome_id": str(uuid4()), "revision": 0}],
            },
        ),
        ("get", base + f"/operations/{uuid4()}", None),
        (
            "post",
            base + f"/operations/{uuid4()}/retry",
            {
                "request_id": str(request_id),
                "expected_session_revision": 0,
                "expected_operation_attempt": 1,
            },
        ),
        (
            "post",
            base + "/exports",
            {
                "request_id": str(request_id),
                "expected_session_revision": 0,
                "report_snapshot_id": str(uuid4()),
                "format": "docx",
            },
        ),
        ("get", base + f"/artifacts/{uuid4()}", None),
    ]
    assert client.get(base + "/articles").status_code == 404
    assert client.get(base + f"/articles/{uuid4()}").status_code == 404
    for method, path, body in cases:
        result = (
            client.request(method, path, json=body)
            if body is not None
            else client.request(method, path)
        )
        implemented = (
            path in {"/api/v1/mfi/sessions", base}
            or "/operations/" in path
            or "/artifacts/" in path
            or path.endswith("/context-decision")
            or path.endswith("/evidence")
            or "/units/" in path
            or path.endswith("/exports")
        )
        if implemented:
            assert result.status_code == (
                200 if path == "/api/v1/mfi/sessions" and method == "get" else 404
            ), (path, result.text)
        else:
            assert result.status_code == 501, (path, result.text)
            assert result.json()["error"]["code"] == "not_implemented"
    csv = client.post(
        "/api/v1/mfi/validate-csv",
        data={"request_id": str(request_id)},
        files={"file": ("synthetic.csv", b"MarketName\nSynthetic", "text/csv")},
    )
    assert csv.status_code == 200 and csv.json()["valid"] is False


def test_validation_errors_are_structured_and_do_not_echo_input(client, proof_request):
    payload = proof_request.model_dump(mode="json")
    payload["document"]["blocks"] = [{"type": "html", "html": "PRIVATE-INPUT-CONTENT"}]
    response = client.post("/api/v1/proof/round-trip", json=payload)
    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
    assert "PRIVATE-INPUT-CONTENT" not in response.text
    assert client.get("/api/v1/mfi/sessions/not-a-uuid").status_code == 422


@pytest.mark.parametrize(
    "status,code", [(409, "stale_unit_revision"), (503, "artifact_storage_unavailable")]
)
def test_shared_error_transport_is_structured(client, status, code):
    @client.app.state.mfi_http.get("/test-only-error", include_in_schema=False)
    def injected_failure():
        raise ContractError(
            status,
            ApiError(
                code=code,
                message="Synthetic contract failure",
                retryable=status == 503,
                latest_unit_revision=4 if status == 409 else None,
            ),
        )

    response = client.get("/api/v1/test-only-error")
    assert response.status_code == status and response.json()["error"]["code"] == code


def test_openapi_implementation_status_is_accurate_route_by_route(client):
    schema = client.get("/openapi.json").json()
    assert "PromptCallRecord" in schema["components"]["schemas"]
    assert "ContractCatalog" in schema["components"]["schemas"]
    for path, methods in schema["paths"].items():
        if path.startswith("/api/v1/mfi/"):
            for operation in methods.values():
                implemented = {
                    "validateCsv",
                    "createSession",
                    "listSessions",
                    "getSession",
                    "getPreparation",
                    "getAnalysis",
                    "listFigures",
                    "getOperation",
                    "retryOperation",
                    "getArtifact",
                    "sourceDecision",
                    "continuePreparation",
                    "getSources",
                    "getContext",
                    "getEvidence",
                    "getRelevance",
                    "getUnitPlan",
                    "getUnit",
                    "saveDraft",
                    "confirmUnit",
                    "startDrafting",
                    "continueFullReview",
                    "rewriteUnit",
                    "reopenUnit",
                    "listOperations",
                    "assembleReport",
                    "getReports",
                    "getReportPreview",
                    "exportReport",
                    "downloadReport",
                }
                assert operation["x-implementation-status"] == (
                    "implemented" if operation["operationId"] in implemented else "not_implemented"
                )
                assert {"409", "422", "501", "503"} <= set(operation["responses"])
