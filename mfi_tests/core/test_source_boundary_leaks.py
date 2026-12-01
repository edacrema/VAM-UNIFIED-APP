"""End-to-end verification of the source metadata boundary and Seerist content protection."""

# ruff: noqa: F811
from dataclasses import replace
from datetime import date
from io import BytesIO
from uuid import uuid4
from zipfile import ZipFile

import httpx
from lxml import etree
from test_full_review import complete, confirm, visible
from test_reports import assembled, exported, extract_paragraph, rich_document
from test_sources import analytical_seed, copy_seed  # noqa: F401

from app.services.mfi_drafter.source_policy import SOURCE_POLICY
from app.services.mfi_drafter.worker import register
from app.shared.context.articles.retrievers import ReliefWebRetriever, SeeristRetriever

ALLOWED_PUBLIC_SOURCE_KEYS = {
    "schema_version",
    "source_id",
    "label",
    "provider",
    "title",
    "source",
    "published_date",
    "url",
}

FORBIDDEN_PUBLIC_KEYS = {
    "provider_document_id",
    "retrieved_at",
    "event_period",
    "quality",
    "quality_limitations",
    "material_key",
    "duplicate_source_ids",
    "supporting_passages",
    "findings",
    "preparation_artifacts",
    "input_artifacts",
    "output_artifacts",
    "ownership_token",
    "model_call_ids",
}

SENTINELS = (
    "RELIEFWEB_SECRET_BODY_SENTINEL_9911",
    "SEERIST_SECRET_BODY_SENTINEL_7744",
    "SEERIST_SECRET_SUMMARY_SENTINEL_8855",
    "SEERIST_UNCITED_SUMMARY_SENTINEL_6633",
    "Provider summary only; full article body unavailable",
    "No usable article body returned",
    "https://external-news.example/cited-link",
)


def _assert_no_forbidden_keys_or_source_extras(value, *, path="root"):
    if isinstance(value, dict):
        overlap = FORBIDDEN_PUBLIC_KEYS & set(value.keys())
        assert not overlap, f"Forbidden keys {overlap} leaked at {path}"
        if "context_analysis" in value:
            assert isinstance(value["context_analysis"], str), (
                f"Non-status context_analysis payload leaked at {path}"
            )
        if "source_id" in value and value.get("type") != "citation":
            extra = set(value.keys()) - ALLOWED_PUBLIC_SOURCE_KEYS
            assert not extra, f"Disallowed source keys {extra} at {path}: {value}"
        for key, child in value.items():
            _assert_no_forbidden_keys_or_source_extras(child, path=f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _assert_no_forbidden_keys_or_source_extras(item, path=f"{path}[{index}]")


def test_end_to_end_mfi_endpoints_artifacts_and_docx_never_leak_seerist_or_source_internals(
    analytical_seed,
):
    from draft_model import DraftModel

    root, sid, deps, client, base, _ = copy_seed(analytical_seed, "leak-boundary")

    def rw_transport(_request):
        return httpx.Response(
            200,
            json={
                "totalCount": 1,
                "data": [
                    {
                        "id": "rw-doc-900",
                        "fields": {
                            "title": "South Sudan Market Situation Update",
                            "url": "https://reliefweb.int/report/south-sudan/market-update",
                            "source": [
                                {"name": "World Food Programme", "shortname": "WFP"},
                                {"name": "Food and Agriculture Organization", "shortname": "FAO"},
                            ],
                            "date": {
                                "created": "2026-01-19T00:00:00+00:00",
                                "original": "2025-12-28T00:00:00+00:00",
                            },
                            "body": "<p>RELIEFWEB_SECRET_BODY_SENTINEL_9911</p>",
                        },
                    }
                ],
            },
        )

    seerist_calls = 0

    def sr_transport(request):
        nonlocal seerist_calls
        seerist_calls += 1
        rows = (
            [
                {
                    "id": "seerist-uuid-alpha/1",
                    "type": "Analysis",
                    "title": "Juba Supply Corridor Assessment",
                    "provider": "Control Risks",
                    "body": "<p>SEERIST_SECRET_BODY_SENTINEL_7744</p>",
                    "summary": "<p>SEERIST_SECRET_SUMMARY_SENTINEL_8855</p>",
                    "publishedAt": "2026-01-14T08:30:00Z",
                    "sources": [
                        {
                            "name": "External Wire",
                            "url": "https://external-news.example/cited-link",
                        }
                    ],
                },
                {
                    "id": "seerist-uncited-beta",
                    "type": "Analysis",
                    "title": "Uncited Regional Border Note",
                    "provider": "Seerist",
                    "body": "",
                    "summary": "<p>SEERIST_UNCITED_SUMMARY_SENTINEL_6633</p>",
                    "publishedAt": "2026-01-15T10:00:00Z",
                },
            ]
            if seerist_calls == 1
            else []
        )
        return httpx.Response(
            200,
            json={
                "data": rows,
                "meta": {
                    "total": len(rows),
                    "page": int(request.url.params["page"]),
                    "perPage": int(request.url.params["perPage"]),
                    "hasMore": False,
                    "nextCursor": None,
                },
            },
        )

    deps.sources["reliefweb"] = ReliefWebRetriever(
        "synthetic", transport=httpx.MockTransport(rw_transport), policy=SOURCE_POLICY
    )
    deps.sources["seerist"] = SeeristRetriever(
        "synthetic-seerist-token",
        transport=httpx.MockTransport(sr_transport),
        policy=SOURCE_POLICY,
    )
    model = DraftModel(("valid",), root=root)
    deps = replace(deps, model=model)
    client.app.state.mfi_http.state.mfi.dependencies = deps
    register(deps)

    assert deps.executor.run_once()
    session = client.get(base).json()
    assert session["status"] == "ready_for_drafting"

    # Article endpoints are completely removed (404).
    assert client.get(base + "/articles").status_code == 404
    evidence = client.get(base + "/evidence").json()
    citations = evidence["citations"]
    assert len(citations) == 3
    for c in citations:
        assert client.get(base + "/articles/" + c["source_id"]).status_code == 404

    assert citations[0]["label"] == "S1"
    assert citations[0]["provider"] == "reliefweb"
    assert (
        citations[0]["source"]
        == "World Food Programme, Food and Agriculture Organization"
    )
    assert citations[0]["published_date"] == str(date(2025, 12, 28))
    assert citations[0]["url"] == "https://reliefweb.int/report/south-sudan/market-update"

    assert citations[1]["label"] == "S2"
    assert citations[1]["provider"] == "seerist"
    assert citations[1]["source"] == "Seerist / Control Risks"
    assert citations[1]["published_date"] == str(date(2026, 1, 14))
    assert (
        citations[1]["url"]
        == "https://app.seerist.com/content/seerist-uuid-alpha%2F1"
    )

    assert citations[2]["label"] == "S3"
    assert citations[2]["provider"] == "seerist"
    assert citations[2]["source"] == "Seerist"
    assert (
        citations[2]["url"]
        == "https://app.seerist.com/content/seerist-uncited-beta"
    )

    # Start full review; explicitly cite S1 in unit 1, S2 in unit 2, and leave S3 uncited everywhere.
    cont = client.post(
        base + "/drafting/continue",
        json={"request_id": str(uuid4()), "expected_session_revision": session["revision"]},
    )
    assert cont.status_code == 202, cont.text
    assert deps.executor.run_once()

    # Verify the internal LLM prompt received all 3 full texts server-side.
    assert model.requests
    first_prompt_text = model.requests[0].input_text
    assert "RELIEFWEB_SECRET_BODY_SENTINEL_9911" in first_prompt_text
    assert "SEERIST_SECRET_BODY_SENTINEL_7744" in first_prompt_text
    assert "SEERIST_UNCITED_SUMMARY_SENTINEL_6633" in first_prompt_text

    # Edit every unit before confirming so only S1 and S2 are cited inline (never S3).
    unit_index = 0
    while True:
        current_session = client.get(base).json()
        if current_session["status"] == "review_complete":
            break
        _, _, body = visible(client, base)
        chosen_source = (
            citations[0]["source_id"]
            if unit_index == 0
            else citations[1]["source_id"]
            if unit_index == 1
            else None
        )
        body["document"] = rich_document(chosen_source)
        saved = client.put(
            base + "/units/" + current_session["active_unit_id"] + "/draft",
            json={
                k: v
                for k, v in body.items()
                if k not in {"expected_evidence_version_id", "dependencies"}
            },
        )
        assert saved.status_code == 200, saved.text
        confirm(client, base)
        assert deps.executor.run_once()
        unit_index += 1

    complete(deps, client, base)
    reviewed_tuple = (root, sid, deps, client, base)
    snapshot_id, preview = assembled(reviewed_tuple)
    docx_bytes, export_rec = exported(reviewed_tuple, snapshot_id)

    # Sweep all HTTP JSON endpoints for sentinel strings and forbidden keys.
    plan = client.get(base + "/unit-plan").json()
    ops = client.get(base + "/operations").json()
    endpoints = [
        "/api/v1/mfi/sessions",
        base,
        base + "/preparation",
        base + "/analysis",
        base + "/figures",
        base + "/sources",
        base + "/evidence",
        base + "/evidence/relevance",
        base + "/context",
        base + "/unit-plan",
        base + "/operations",
        base + "/reports",
        base + "/reports/" + snapshot_id,
        *(base + "/units/" + u["unit_id"] for u in plan["units"]),
        *(base + "/operations/" + o["operation_id"] for o in ops["operations"]),
    ]
    checked_no_source_extras = {
        base + "/sources",
        base + "/evidence",
        base + "/evidence/relevance",
        base + "/context",
        base + "/operations",
        base + "/reports",
        base + "/reports/" + snapshot_id,
        *(base + "/operations/" + o["operation_id"] for o in ops["operations"]),
    }
    for path in endpoints:
        resp = client.get(path)
        assert resp.status_code == 200, (path, resp.text)
        raw = resp.text
        for sentinel in SENTINELS:
            assert sentinel not in raw, f"Sentinel {sentinel!r} leaked on {path}"
        assert "synthetic-seerist-token" not in raw
        if path in checked_no_source_extras:
            _assert_no_forbidden_keys_or_source_extras(resp.json(), path=path)

    # Verify uncited S3 is excluded from ReportInputs, ReportSnapshot, ReportPreview, and DOCX.
    assert [c["label"] for c in preview["output"]["inputs"]["citations"]] == ["S1", "S2"]
    assert [c["label"] for c in preview["output"]["snapshot"]["citations"]] == ["S1", "S2"]
    ref_blocks = [b for b in preview["document"]["blocks"] if b["kind"] == "reference"]
    assert [b["source"]["label"] for b in ref_blocks] == ["S1", "S2"]

    with ZipFile(BytesIO(docx_bytes)) as archive:
        xml = etree.fromstring(archive.read("word/document.xml"))
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        docx_text = "\n".join(extract_paragraph(p) for p in xml.findall(".//w:p", ns))
        rels = archive.read("word/_rels/document.xml.rels").decode("utf-8")

    for sentinel in SENTINELS:
        assert sentinel not in docx_text
        assert sentinel not in rels
    assert "Uncited Regional Border Note" not in docx_text
    assert "seerist-uncited-beta" not in rels
    assert "Source ID:" not in docx_text
    for c in citations:
        assert c["source_id"] not in docx_text

    assert (
        "[S1] South Sudan Market Situation Update — World Food Programme, Food and Agriculture Organization (2025)"
        in docx_text
    )
    assert (
        "[S2] Juba Supply Corridor Assessment — Seerist / Control Risks (2026-01-14)"
        in docx_text
    )
    assert "https://reliefweb.int/report/south-sudan/market-update" in rels
    assert "https://app.seerist.com/content/seerist-uuid-alpha%2F1" in rels

    # Exhaustively test GET /sessions/{id}/artifacts/{artifact_id} against every stored artifact.
    prep = client.get(base + "/preparation").json()
    expected_allowed = {
        *(t["artifact"]["artifact_id"] for t in prep["numerical_tables"]),
        *(
            f[key]["artifact_id"]
            for f in prep["figures"]
            if f["status"] == "ready"
            for key in ("image", "input_data")
        ),
        export_rec["artifact"]["artifact_id"],
    }

    from uuid import UUID

    all_artifact_ids = {
        str(UUID(blob.stem)) for blob in (root / "artifacts").rglob("*.blob")
    }

    assert expected_allowed < all_artifact_ids
    for art_id in sorted(all_artifact_ids):
        resp = client.get(f"{base}/artifacts/{art_id}")
        if art_id in expected_allowed:
            assert resp.status_code == 200, art_id
            decoded = resp.content.decode("utf-8", errors="ignore")
            for sentinel in SENTINELS:
                assert sentinel not in decoded
        else:
            assert resp.status_code == 404, f"Internal artifact {art_id} was downloadable!"
