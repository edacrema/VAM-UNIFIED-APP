"""Deterministic HTTP observations captured before the Session 4 changes."""

from fastapi.testclient import TestClient

from app.services.mfi_drafter.contracts import ContractError
from app.services.mfi_drafter.schemas import ApiError
from app.shared.persistence.ports import StorageConflict, StorageError


def characterize(app, boundary, error_prefix=""):
    failures = {
        "missing": StorageConflict("record_not_found"),
        "conflict": StorageConflict("stale_revision"),
        "storage": StorageError("PRIVATE internal storage failure"),
        "contract": ContractError(
            409,
            ApiError(
                code="stale_unit_revision", message="Synthetic conflict", latest_unit_revision=4
            ),
        ),
    }

    @boundary.get("/characterization/{kind}", include_in_schema=False)
    def fail(kind: str):
        raise failures[kind]

    cases = [
        ("health", "GET", "/api/v1/health", {}),
        ("missing-record", "GET", "/api/v1/mfi/sessions/20000000-0000-4000-8000-000000000001", {}),
        ("invalid-id", "GET", "/api/v1/mfi/sessions/PRIVATE-INPUT", {}),
        ("invalid-query", "GET", "/api/v1/mfi/sessions?limit=0", {}),
        ("unknown-route", "GET", "/api/v1/unknown", {}),
        ("wrong-method", "DELETE", "/api/v1/health", {}),
        ("slash-query", "GET", "/api/v1/mfi/sessions/?limit=1", {}),
        (
            "invalid-proof",
            "POST",
            "/api/v1/proof/round-trip",
            {"json": {"private": "PRIVATE-INPUT"}},
        ),
        *[(name, "GET", error_prefix + "/characterization/" + name, {}) for name in failures],
    ]
    origin = "http://127.0.0.1:5173"
    for name, method, path, kwargs in list(cases):
        if name in {"health", "storage", "invalid-proof"}:
            cases.append(("cors-" + name, method, path, {**kwargs, "headers": {"Origin": origin}}))
    for name, allowed, method in (
        ("allowed", True, "POST"),
        ("origin", False, "POST"),
        ("method", True, "DELETE"),
    ):
        cases.append(
            (
                "preflight-" + name,
                "OPTIONS",
                "/api/v1/mfi/sessions",
                {
                    "headers": {
                        "Origin": origin if allowed else "https://unapproved.example",
                        "Access-Control-Request-Method": method,
                        "Access-Control-Request-Headers": "Content-Type,X-Request-ID",
                    }
                },
            )
        )
    result = {}
    with TestClient(app) as client:
        for name, method, path, kwargs in cases:
            response = client.request(method, path, follow_redirects=False, **kwargs)
            result[name] = {
                "status": response.status_code,
                "headers": {
                    key: value
                    for key, value in response.headers.items()
                    if key
                    in {
                        "content-type",
                        "allow",
                        "location",
                        "vary",
                        "access-control-allow-origin",
                        "access-control-allow-methods",
                        "access-control-allow-headers",
                        "access-control-max-age",
                        "access-control-allow-credentials",
                    }
                },
                "body": response.json()
                if "application/json" in response.headers.get("content-type", "")
                else response.text,
            }
        for path in ("/docs", "/redoc", "/docs/oauth2-redirect", "/openapi.json"):
            response = client.get(path)
            result[path] = {
                "status": response.status_code,
                "content-type": response.headers["content-type"],
            }
    return result
