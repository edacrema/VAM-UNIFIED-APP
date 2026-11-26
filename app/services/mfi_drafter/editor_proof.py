"""Round 1 transport-independent proof; no production reports or fake sessions."""

from app.services.mfi_drafter.contracts import ContractError
from app.services.mfi_drafter.schemas import ApiError, ProofRequest, ProofResult
from app.shared.documents.rich_text.codec import (
    canonical_json,
    content_hash,
    projections,
    report_blocks,
)
from app.shared.documents.rich_text.docx import render_docx
from app.shared.documents.rich_text.schema import CanonicalDocument


def docx(request: ProofRequest) -> bytes:
    return render_docx(request.document, request.sources)


def unavailable(capability: str, phase: str, request_id=None):
    raise ContractError(
        501,
        ApiError(
            code="not_implemented",
            message=f"{capability} is not implemented; available from {phase}",
            request_id=request_id,
            implementation_phase=phase,
        ),
    )


def round_trip(request: ProofRequest) -> ProofResult:
    # Explicit serialization/reload harness: no persistence, session or checkpoint.
    document = CanonicalDocument.model_validate_json(canonical_json(request.document))
    plain, markdown = projections(document)
    return ProofResult(
        document=document,
        content_sha256=content_hash(document),
        plain_text=plain,
        markdown=markdown,
        blocks=report_blocks(document),
    )
