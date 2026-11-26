"""Persisted sparse dependency graphs, legacy coverage and canonical change identity."""

from uuid import uuid4

from durable_support import SESSION, document, seed

from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.dependencies import invalidate
from app.shared.documents.rich_text.codec import content_hash
from app.shared.persistence.records import record, update


def test_actual_direct_transitive_legacy_and_independent_edges(tmp_path):
    deps, _ = seed(tmp_path)
    session = s.ReportSession.model_validate(deps.repository.read("sessions", SESSION))
    sid = session.session_id
    ids = [uuid4() for _ in range(6)]
    revisions = [uuid4() for _ in ids]
    with deps.repository.transaction() as tx:
        raw = tx.get("sessions", sid)
        raw = update(
            tx,
            "sessions",
            sid,
            raw,
            ordered_unit_ids=list(map(str, ids)),
            active_unit_id=str(ids[0]),
        )
        units = []
        for index, identity in enumerate(ids):
            upstream = {1: 0, 2: 1}.get(index)
            unit = s.ReviewUnit(
                session_id=sid,
                unit_id=identity,
                revision=0,
                kind="executive_summary" if index == 5 else "dimension",
                title=f"Section {index}",
                dimension_id=None if index == 5 else f"dimension-{index}",
                drafting_position=index,
                document_position=index,
                status="awaiting_review" if index == 2 else "confirmed",
                working_revision_id=revisions[index],
                confirmed_revision_id=None if index == 2 else revisions[index],
                evidence_version_id=session.evidence_version_id,
                dependency_tracking_complete=index != 4,
                dependencies=()
                if upstream is None
                else (
                    s.RevisionRef(
                        unit_id=ids[upstream],
                        revision_id=revisions[upstream],
                        content_sha256="a" * 64,
                    ),
                ),
                working_comment=f"Retained comment {index}",
            )
            tx.put("units", identity, record(unit))
            units.append(unit)
        affected = invalidate(
            tx, s.ReportSession.model_validate(raw), units[0], revisions[0], uuid4()
        )
        assert affected == set(map(str, [ids[i] for i in (0, 1, 2, 4, 5)]))
    with deps.repository.transaction() as tx:
        assert tx.get("units", ids[3])["status"] == "confirmed"  # recorded complete independence
        for index in (1, 2, 4, 5):
            unit = tx.get("units", ids[index])
            assert unit["status"] == "needs_review"
            assert unit["working_revision_id"] == str(revisions[index])
            assert unit["working_comment"] == f"Retained comment {index}"
        assert tx.get("units", ids[5])["summary_refresh_required"]


def test_canonical_change_identity_keeps_structure_marks_and_citations():
    original = document("Exact rich text")
    split = original.model_dump(mode="json")
    split["blocks"][0]["content"] = [
        {"type": "text", "text": "Exact "},
        {"type": "text", "text": "rich text"},
    ]
    assert content_hash(type(original).model_validate(split)) == content_hash(original)
    split["blocks"][0]["content"][0]["marks"] = ["bold"]
    assert content_hash(type(original).model_validate(split)) != content_hash(original)
    split["blocks"][0]["content"].append({"type": "citation", "source_id": str(uuid4())})
    with_citation = type(original).model_validate(split)
    split["blocks"][0]["type"] = "heading"
    split["blocks"][0]["level"] = 2
    assert content_hash(type(original).model_validate(split)) != content_hash(with_citation)
