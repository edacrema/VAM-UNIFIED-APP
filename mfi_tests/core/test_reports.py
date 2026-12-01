# ruff: noqa: F811
"""P11 uses real local storage and an explicitly controlled, fully confirmed queue."""

import hashlib
import json
import shutil
import sqlite3
from dataclasses import replace
from io import BytesIO
from pathlib import Path
from uuid import uuid4
from zipfile import ZipFile

import pytest
from fastapi.testclient import TestClient
from lxml import etree
from test_full_review import complete, confirm, full, reopen
from test_sources import analytical_seed  # noqa: F401

from app.api import create_app
from app.services.mfi_drafter import report_service
from app.services.mfi_drafter.operation_runtime import claim
from app.services.mfi_drafter.schemas import ReportPreview
from app.services.mfi_drafter.worker import register
from app.shared.infrastructure.config import Settings
from app.shared.persistence.ports import StorageConflict
from app.shared.persistence.records import update

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="session")
def reviewed_seed(analytical_seed):
    result = full(analytical_seed)
    root, sid, deps, client, base, model, _ = result
    from test_full_review import visible

    for _ in range(2):
        session, detail, body = visible(client, base)
        body["document"] = rich_document()
        response = client.put(
            base + "/units/" + session["active_unit_id"] + "/draft",
            json={
                k: v
                for k, v in body.items()
                if k not in {"expected_evidence_version_id", "dependencies"}
            },
        )
        assert response.status_code == 200, response.text
        confirm(client, base)
        assert deps.executor.run_once()
    complete(deps, client, base)
    return root, sid, deps, model


def rich_document(source_id=None):
    content = [
        {
            "type": "text",
            "text": "Café markets in São José — République Ω. ",
            "marks": ["bold"],
        },
        {
            "type": "text",
            "text": "Exact italic linked wording",
            "marks": ["italic"],
            "href": "https://example.org/source-note?q=one%20two",
        },
        {
            "type": "text",
            "text": "\nRepeated line, preserved whitespace.  <script> is ordinary text.",
        },
    ]
    if source_id:
        content += [
            {"type": "citation", "source_id": source_id},
            {"type": "citation", "source_id": source_id},
        ]
    return {
        "blocks": [
            {
                "type": "heading",
                "level": 2,
                "content": [{"type": "text", "text": "Evidence and interpretation"}],
            },
            {"type": "paragraph", "content": content},
            {
                "type": "list",
                "ordered": True,
                "start": 3,
                "items": [
                    {
                        "content": [{"type": "text", "text": "First independent list"}],
                        "children": [
                            {
                                "type": "list",
                                "ordered": False,
                                "items": [
                                    {
                                        "content": [{"type": "text", "text": "Nested bullet"}],
                                        "children": [
                                            {
                                                "type": "list",
                                                "ordered": True,
                                                "start": 7,
                                                "items": [
                                                    {
                                                        "content": [
                                                            {
                                                                "type": "text",
                                                                "text": "Third level starts at seven",
                                                            }
                                                        ]
                                                    }
                                                ],
                                            }
                                        ],
                                    }
                                ],
                            }
                        ],
                    },
                    {"content": [{"type": "text", "text": "Parent list continues at four"}]},
                ],
            },
            {
                "type": "paragraph",
                "content": [
                    {"type": "text", "text": "Long paragraph with Unicode café and Ω. " * 45}
                ],
            },
            {
                "type": "heading",
                "level": 3,
                "content": [{"type": "text", "text": "A separate list"}],
            },
            {
                "type": "list",
                "ordered": True,
                "start": 17,
                "items": [
                    {"content": [{"type": "text", "text": "Independent start at seventeen"}]}
                ],
            },
        ]
    }


@pytest.fixture
def reviewed(reviewed_seed):
    source, sid, old_deps, model = reviewed_seed
    root = ROOT / "qa/round6" / ("report-" + uuid4().hex)
    root.mkdir(parents=True)
    for name in ("artifacts", "checkpoints"):
        shutil.copytree(source / name, root / name)
    with (
        sqlite3.connect(source / "domain.sqlite") as old,
        sqlite3.connect(root / "domain.sqlite") as new,
    ):
        old.backup(new)
    from round03_support import dependencies, scenario

    scenario(root, reliefweb="empty", seerist="empty")
    deps = replace(dependencies(root), model=model)
    register(deps)
    client = TestClient(
        create_app(
            Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(root)}), deps
        )
    )
    return root, sid, deps, client, f"/api/v1/mfi/sessions/{sid}"


def mutation(client, base, suffix, **extra):
    body = {
        "request_id": str(uuid4()),
        "expected_session_revision": client.get(base).json()["revision"],
        **extra,
    }
    result = client.post(base + suffix, json=body)
    assert result.status_code == 202, result.text
    assert client.post(base + suffix, json=body).json()["replayed"]
    return result.json(), body


def assembled(reviewed):
    root, sid, deps, client, base = reviewed
    op, body = mutation(client, base, "/reports/assemble")
    assert deps.executor.run_once()
    session = client.get(base).json()
    assert session["status"] == "completed", (
        session,
        deps.repository.read("operations", op["operation_id"]),
    )
    snapshot_id = session["current_report_snapshot_id"]
    preview = client.get(base + "/reports/" + snapshot_id)
    assert preview.status_code == 200, preview.text
    return snapshot_id, preview.json()


def exported(reviewed, snapshot_id):
    _, _, deps, client, base = reviewed
    op, _ = mutation(client, base, "/exports", report_snapshot_id=snapshot_id)
    assert deps.executor.run_once()
    output = client.get(base + "/reports/" + snapshot_id).json()["output"]
    assert output["exports"], deps.repository.read("operations", op["operation_id"])
    value = output["exports"][-1]
    response = client.get(base + "/exports/" + value["export_id"] + "/download")
    assert response.status_code == 200, response.text
    assert hashlib.sha256(response.content).hexdigest() == value["artifact"]["sha256"]
    return response.content, value


def test_snapshot_preview_docx_and_readonly_old_session(reviewed, monkeypatch):
    root, sid, deps, client, base = reviewed
    before_calls = len(deps.model.requests)
    from app.services.mfi_drafter import workspace
    from app.services.mfi_drafter.nodes import charts, prepare_analysis

    def forbidden(*args, **kwargs):
        pytest.fail("Report output must consume frozen evidence without preparing or generating")

    monkeypatch.setattr(deps.model, "generate", forbidden)
    monkeypatch.setattr(workspace, "readiness", forbidden)
    monkeypatch.setattr(charts, "charts", forbidden)
    monkeypatch.setattr(prepare_analysis, "prepare_analysis", forbidden)
    before = deps.repository.read("sessions", sid)
    checkpoint_hashes = {
        str(p): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (root / "checkpoints").glob("*.sqlite")
    }
    assert client.get(base + "/reports").json()["eligible"]
    assert deps.repository.read("sessions", sid) == before
    assert not deps.executor.run_once()
    snapshot_id, preview = assembled(reviewed)
    data, value = exported(reviewed, snapshot_id)
    parsed = ReportPreview.model_validate(preview)
    assert parsed.output.current
    titles = [b.text for b in parsed.document.blocks if b.kind == "title"]
    assert titles[:3] == ["Executive summary", "Country context", "Assessment overview"]
    assert len(deps.model.requests) == before_calls
    assert checkpoint_hashes == {
        str(p): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (root / "checkpoints").glob("*.sqlite")
    }
    with deps.repository.transaction() as tx:
        snapshot = tx.get("report_snapshots", snapshot_id)
        assert snapshot["exports"] == []  # separately linked immutable publication
        for item in snapshot["provenance"]["units"]:
            assert item["confirmation"] == tx.get(
                "confirmations", item["confirmation"]["confirmation_id"]
            )
        with pytest.raises(StorageConflict):
            tx.put("report_snapshots", snapshot_id, snapshot)
    assert (
        client.get(
            f"/api/v1/mfi/sessions/{uuid4()}/exports/{value['export_id']}/download"
        ).status_code
        == 404
    )
    assert client.get(base + "/reports/" + str(uuid4())).status_code == 404
    with ZipFile(BytesIO(data)) as archive:
        xml = etree.fromstring(archive.read("word/document.xml"))
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        text = "\n".join(extract_paragraph(p) for p in xml.findall(".//w:p", ns))
        for unit in parsed.output.inputs.units:
            document = json.loads(deps.artifacts.read_verified(unit.canonical_document))
            for block in document["blocks"]:
                if block["type"] == "paragraph":
                    for inline in block["content"]:
                        if inline["type"] == "text":
                            assert inline["text"] in text
        assert len(archive.namelist()) > 10
        assert {
            hashlib.sha256(archive.read(n)).hexdigest()
            for n in archive.namelist()
            if n.startswith("word/media/")
        } == {
            v.image.sha256 for v in parsed.output.inputs.preparation.figures if v.status == "ready"
        }
    (root / "report.docx").write_bytes(data)
    (root / "preview.json").write_text(json.dumps(preview, ensure_ascii=False), encoding="utf-8")
    (ROOT / "qa/round6/latest-report.json").write_text(
        json.dumps({"root": str(root), "snapshot_id": snapshot_id}), encoding="utf-8"
    )


def extract_paragraph(paragraph):
    values = []
    for element in paragraph.iter():
        name = etree.QName(element).localname
        if name == "t":
            values.append(element.text or "")
        elif name in {"br", "cr"}:
            values.append("\n")
        elif name == "tab":
            values.append("\t")
    return "".join(values)


def test_duplicate_changed_intent_and_stale_assembly(reviewed):
    _, sid, deps, client, base = reviewed
    op, body = mutation(client, base, "/reports/assemble")
    assert (
        client.post(
            base + "/reports/assemble",
            json={**body, "expected_session_revision": body["expected_session_revision"] + 1},
        ).status_code
        == 409
    )
    assert (
        client.post(
            base + "/reports/assemble", json={**body, "request_id": str(uuid4())}
        ).status_code
        == 409
    )
    with deps.repository.transaction() as tx:
        assert len(tx.scan("report_inputs", session_id=sid)) == 1
        assert (
            len([o for o in tx.scan("operations", session_id=sid) if o["kind"] == "assemble"]) == 1
        )
    assert deps.executor.run_once()
    assert not deps.executor.run_once()


@pytest.mark.parametrize(
    "change", ["pending", "needs_review", "failed", "summary_refresh", "dependencies"]
)
def test_authoritative_eligibility_rejects_bad_queue(reviewed, change):
    _, sid, deps, client, base = reviewed
    session = deps.repository.read("sessions", sid)
    unit_id = session["ordered_unit_ids"][-1]
    with deps.repository.transaction() as tx:
        unit = tx.get("units", unit_id)
        updates = (
            {"status": change}
            if change in {"pending", "needs_review", "failed"}
            else {"summary_refresh_required": True}
            if change == "summary_refresh"
            else {"dependencies": []}
        )
        update(tx, "units", unit_id, unit, **updates)
    response = client.post(
        base + "/reports/assemble",
        json={"request_id": str(uuid4()), "expected_session_revision": session["revision"]},
    )
    assert response.status_code == 409, response.text
    assert not client.get(base + "/reports").json()["eligible"]
    with deps.repository.transaction() as tx:
        assert tx.scan("report_inputs", session_id=sid) == []


def test_reopen_fences_pending_output_and_retains_history(reviewed):
    _, sid, deps, client, base = reviewed
    snapshot_id, before = assembled(reviewed)
    data, export = exported(reviewed, snapshot_id)
    op, _ = mutation(client, base, "/exports", report_snapshot_id=snapshot_id)
    context = claim(deps.repository, op["operation_id"])
    target = deps.repository.read("sessions", sid)["ordered_unit_ids"][-2]
    reopen(client, base, target)
    assert deps.repository.read("operations", op["operation_id"])["status"] == "obsolete"
    with pytest.raises(StorageConflict):
        report_service.run_export(deps, context)
    assert not client.get(base + "/reports/" + snapshot_id).json()["output"]["current"]
    assert client.get(base + "/exports/" + export["export_id"] + "/download").content == data
    assert deps.executor.run_once()
    confirm(client, base, "Revised country context — café")
    assert deps.executor.run_once()
    complete(deps, client, base)
    new_id, after = assembled(reviewed)
    assert new_id != snapshot_id and after["output"]["inputs"]["report_version"] == 2
    old_summary = before["output"]["inputs"]["units"][-1]["confirmation"]
    new_summary = after["output"]["inputs"]["units"][-1]["confirmation"]
    assert old_summary["revision_id"] == new_summary["revision_id"]
    assert old_summary["confirmation_id"] != new_summary["confirmation_id"]
    assert old_summary["dependencies"] != new_summary["dependencies"]
    assert (
        before["output"]["snapshot"]
        == client.get(base + "/reports/" + snapshot_id).json()["output"]["snapshot"]
    )
    exported(reviewed, new_id)


def test_unchanged_reconfirmation_preserves_content_but_requires_new_event_snapshot(reviewed):
    _, sid, deps, client, base = reviewed
    snapshot_id, before = assembled(reviewed)
    calls = len(deps.model.requests)
    target = deps.repository.read("sessions", sid)["ordered_unit_ids"][0]
    reopen(client, base, target)
    assert deps.executor.run_once()
    confirm(client, base)
    assert deps.executor.run_once()
    assert client.get(base).json()["status"] == "review_complete"
    assert len(deps.model.requests) == calls
    new_id, after = assembled(reviewed)
    assert new_id != snapshot_id
    assert (
        before["output"]["snapshot"]["confirmed_revisions"]
        == after["output"]["snapshot"]["confirmed_revisions"]
    )
    assert (
        before["output"]["inputs"]["units"][0]["confirmation"]["confirmation_id"]
        != after["output"]["inputs"]["units"][0]["confirmation"]["confirmation_id"]
    )


def test_rich_renderer_preserves_link_runs_citation_targets_and_list_definitions(
    reviewed, proof_request
):
    root, _, deps, _, _ = reviewed
    from app.services.mfi_drafter.report_docx import render_report_docx
    from app.services.mfi_drafter.report_models import (
        ReportDocument,
        ReportReference,
        ReportText,
        ReportTitle,
    )
    from app.shared.documents.rich_text.codec import report_blocks
    from app.shared.documents.rich_text.schema import CanonicalDocument

    sources = tuple(
        v.model_copy(
            update={
                "title": v.title + " — Café Ω " * 70,
                "url": "https://example.org/" + "long-source-title/" * 28,
            }
        )
        for v in proof_request.sources
    )
    blocks = []
    offset = 0
    expected = []
    for _ in range(2):
        identity = uuid4()
        blocks.append(ReportTitle(text="Confirmed section", unit_id=identity))
        document = CanonicalDocument.model_validate(rich_document(str(sources[0].source_id)))
        rich = report_blocks(document)
        for block in rich:
            if block.list_id:
                block = block.model_copy(update={"list_id": block.list_id + offset})
            blocks.append(ReportText(unit_id=identity, block=block))
            expected.append("".join(v.text if v.type == "text" else "[S1]" for v in block.content))
        offset += max(v.list_id or 0 for v in rich)
    blocks.append(ReportTitle(text="References"))
    blocks.extend(ReportReference(source=v) for v in sources)
    report = ReportDocument(
        snapshot_id=uuid4(), title="Rich text report rendering acceptance", blocks=tuple(blocks)
    )
    data = render_report_docx(report, deps.artifacts)
    with ZipFile(BytesIO(data)) as archive:
        xml = etree.fromstring(archive.read("word/document.xml"))
        ns = {"w": "http://schemas.openxmlformats.org/wordprocessingml/2006/main"}
        actual = [extract_paragraph(p) for p in xml.findall(".//w:p", ns)]
        for paragraph in expected:
            assert paragraph in actual
        numbering = etree.fromstring(archive.read("word/numbering.xml"))
        ids = numbering.xpath("//w:abstractNum/w:nsid/@w:val", namespaces=ns)
        assert len(ids) == len(set(ids))
        for start in (3, 7, 17):
            assert len(numbering.xpath(f'//w:start[@w:val="{start}"]', namespaces=ns)) == 2
        anchors = xml.xpath("//w:hyperlink/@w:anchor", namespaces=ns)
        bookmarks = xml.xpath("//w:bookmarkStart/@w:name", namespaces=ns)
        assert len(anchors) == 4 and set(anchors) <= set(bookmarks)
        assert xml.xpath("//w:hyperlink/w:r/w:rPr/w:i", namespaces=ns)
        rels = archive.read("word/_rels/document.xml.rels").decode()
        assert sources[0].url in rels and "source-note?q=one%20two" in rels
        full_text = "\n".join(actual)
        assert "Source ID:" not in full_text
        assert "— WFP (2026)" in full_text
        assert "— Seerist / Control Risks (2026-01-18)" in full_text
    (root / "rich-references.docx").write_bytes(data)
    (ROOT / "qa/round6/latest-rich.json").write_text(
        json.dumps({"root": str(root)}), encoding="utf-8"
    )


def test_export_failure_retry_reuses_snapshot_and_written_bytes(reviewed, monkeypatch):
    _, _, deps, client, base = reviewed
    snapshot_id, before = assembled(reviewed)
    from app.services.mfi_drafter import report_docx

    original = report_docx.render_report_docx
    monkeypatch.setattr(
        report_docx,
        "render_report_docx",
        lambda *_: (_ for _ in ()).throw(ValueError("controlled render failure")),
    )
    op, _ = mutation(client, base, "/exports", report_snapshot_id=snapshot_id)
    assert deps.executor.run_once()
    assert client.get(base + "/reports/" + snapshot_id).json()["document"] == before["document"]
    monkeypatch.setattr(report_docx, "render_report_docx", original)
    retried, _ = mutation(
        client, base, "/operations/" + op["operation_id"] + "/retry", expected_operation_attempt=1
    )
    context = claim(deps.repository, retried["operation_id"])
    publish = context.publish
    count = 0

    def fail_publication(fn):
        nonlocal count
        count += 1
        if count == 2:
            raise ValueError("controlled publication failure")
        return publish(fn)

    context.publish = fail_publication
    with pytest.raises(ValueError):
        report_service.run_export(deps, context)
    context.finish("failed", "execution_failed")
    assert client.get(base + "/reports/" + snapshot_id).json()["output"]["exports"] == []
    monkeypatch.setattr(
        report_docx, "render_report_docx", lambda *_: pytest.fail("must reuse verified bytes")
    )
    final, _ = mutation(
        client,
        base,
        "/operations/" + retried["operation_id"] + "/retry",
        expected_operation_attempt=2,
    )
    assert deps.executor.run_once()
    saved = deps.repository.read("operations", final["operation_id"])
    assert saved["status"] == "succeeded" and saved["report_snapshot_id"] == snapshot_id
    output = client.get(base + "/reports/" + snapshot_id).json()["output"]
    assert len(output["exports"]) == 1


@pytest.mark.parametrize("artifact", ["canonical", "figure", "annex"])
def test_missing_required_bytes_fail_closed(reviewed, artifact):
    _, sid, deps, client, base = reviewed
    session = deps.repository.read("sessions", sid)
    prep = deps.repository.read("preparation", sid)
    if artifact == "canonical":
        unit = deps.repository.read("units", session["ordered_unit_ids"][0])
        ref = deps.repository.read("revisions", unit["confirmed_revision_id"])["document_artifact"]
    else:
        ref = (
            prep["annex"]
            if artifact == "annex"
            else next(v["image"] for v in prep["figures"] if v["status"] == "ready")
        )
    from app.shared.types import ArtifactRef

    ref = ArtifactRef.model_validate(ref)
    # Scoped corruption of this test's copied immutable bytes.
    path = deps.artifacts.path(ref.artifact_id)
    path.write_bytes(b"corrupt")
    result = client.post(
        base + "/reports/assemble",
        json={"request_id": str(uuid4()), "expected_session_revision": session["revision"]},
    )
    assert result.status_code == 503, result.text


@pytest.mark.parametrize("kind", ["assemble", "export"])
def test_artifact_write_failure_retains_inputs_for_retry(reviewed, monkeypatch, kind):
    _, sid, deps, client, base = reviewed
    snapshot_id = assembled(reviewed)[0] if kind == "export" else None
    original = deps.artifacts.put_immutable
    from app.shared.persistence.ports import StorageError

    def fail(content, mime):
        if "wordprocessingml" in mime or kind == "assemble" and b'"block_version"' in content:
            raise StorageError("controlled write failure")
        return original(content, mime)

    monkeypatch.setattr(deps.artifacts, "put_immutable", fail)
    op, _ = mutation(
        client,
        base,
        "/exports" if snapshot_id else "/reports/assemble",
        **({"report_snapshot_id": snapshot_id} if snapshot_id else {}),
    )
    assert deps.executor.run_once()
    saved = deps.repository.read("operations", op["operation_id"])
    assert saved["status"] == "failed"
    inputs = deps.repository.read("report_inputs", saved["report_snapshot_id"])
    monkeypatch.setattr(deps.artifacts, "put_immutable", original)
    retry, _ = mutation(
        client, base, "/operations/" + op["operation_id"] + "/retry", expected_operation_attempt=1
    )
    assert deps.executor.run_once()
    assert deps.repository.read("operations", retry["operation_id"])["status"] == "succeeded"
    assert inputs == deps.repository.read("report_inputs", saved["report_snapshot_id"])


def test_corrupt_export_preserves_preview_and_can_create_new_file(reviewed):
    _, _, deps, client, base = reviewed
    snapshot_id, preview = assembled(reviewed)
    _, value = exported(reviewed, snapshot_id)
    deps.artifacts.path(value["artifact"]["artifact_id"]).write_bytes(b"corrupt export")
    assert client.get(base + "/exports/" + value["export_id"] + "/download").status_code == 503
    restored = client.get(base + "/reports/" + snapshot_id).json()
    assert restored["document"] == preview["document"]
    assert restored["output"]["unavailable_export_ids"] == [value["export_id"]]
    assert restored["output"]["exports"] == []
    data, replacement = exported(reviewed, snapshot_id)
    assert data.startswith(b"PK") and replacement["export_id"] != value["export_id"]
