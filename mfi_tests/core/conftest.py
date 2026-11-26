import sys
from pathlib import Path as _Path
sys.path.insert(0, str(_Path(__file__).resolve().parent))

from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.services.mfi_drafter.schemas import (
    EvidenceManifest,
    ProofRequest,
    ReportSession,
    ReviewUnit,
)
from app.shared.infrastructure.config import Settings

ROOT = Path(__file__).resolve().parents[2]
NOW = datetime(2026, 10, 8, 12, tzinfo=UTC)


def identity(number):
    return UUID(f"20000000-0000-4000-8000-{number:012d}")


def artifact(number=1):
    return {
        "artifact_id": str(identity(number)),
        "sha256": "a" * 64,
        "mime_type": "application/json",
        "size": 10,
    }


@pytest.fixture
def proof_request():
    return ProofRequest.model_validate_json(
        (ROOT / "contracts/fixtures/editor-v1.json").read_text(encoding="utf-8")
    )


@pytest.fixture
def client(tmp_path):
    with TestClient(
        create_app(
            Settings.from_environment({"LOCAL_MODE": "true", "LOCAL_DATA_DIR": str(tmp_path)})
        )
    ) as instance:
        yield instance


@pytest.fixture
def evidence(proof_request):
    return EvidenceManifest.model_validate(
        {
            "evidence_version_id": identity(3),
            "session_id": identity(1),
            "created_at": NOW,
            "input_sha256": "a" * 64,
            "analytical_profile": artifact(),
            "analytical_version": "p00-reference",
            "source_outcomes": [
                {
                    "outcome_id": identity(10 + index),
                    "revision": 0,
                    "provider": provider,
                    "status": "succeeded",
                    "request_scope": "Synthetic contract scope",
                    "attempt": 1,
                    "completed_at": NOW,
                    "sources": [
                        {
                            "source_id": source.source_id,
                            "provider": provider,
                            "provider_document_id": str(index),
                            "title": source.title,
                            "url": source.url,
                            "published_date": None,
                            "retrieved_at": NOW,
                            "quality": "full_text",
                            "article": artifact(index + 10),
                        }
                    ],
                }
                for index, (provider, source) in enumerate(
                    zip(("reliefweb", "seerist"), proof_request.sources, strict=True)
                )
            ],
            "preparation": {
                "analysis_complete": True,
                "sources_resolved": True,
                "context_complete": True,
                "applicable_figures_complete": True,
                "artifacts_verified": True,
            },
            "citations": [s.model_dump(mode="json") for s in proof_request.sources],
        }
    )


@pytest.fixture
def session(evidence):
    return ReportSession.model_validate(
        {
            "session_id": identity(1),
            "revision": 4,
            "created_at": NOW,
            "updated_at": NOW,
            "country": "Synthetic Republic",
            "assessment_period": {"start": "2026-01-01", "end": "2026-01-31"},
            "input": artifact(),
            "configuration_version": "1",
            "analytical_version": "p00-reference",
            "prompt_version": "not-yet-implemented",
            "evidence_version_id": evidence.evidence_version_id,
            "ordered_unit_ids": [identity(2)],
            "active_unit_id": identity(2),
            "status": "awaiting_review",
        }
    )


@pytest.fixture
def unit(session, evidence):
    return ReviewUnit(
        session_id=session.session_id,
        unit_id=identity(2),
        revision=2,
        kind="dimension",
        title="Availability",
        dimension_id="availability",
        drafting_position=0,
        document_position=2,
        status="awaiting_review",
        working_revision_id=identity(4),
        evidence_version_id=evidence.evidence_version_id,
    )
