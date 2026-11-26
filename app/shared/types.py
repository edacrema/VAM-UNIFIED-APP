"""Small shared wire primitives; no MFI-specific records."""

from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, JsonValue

Sha256 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
RevisionNumber = Annotated[int, Field(ge=0, strict=True)]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    schema_version: Literal["1"] = "1"


class ArtifactRef(Record):
    artifact_id: UUID
    sha256: Sha256
    mime_type: str
    size: Annotated[int, Field(ge=0)]


class ExpectedVersion(Record):
    record_id: UUID
    revision: RevisionNumber


class RecordWrite(Record):
    collection: str
    record_id: UUID
    value: dict[str, JsonValue]
    immutable: bool = False


class CommitIntent(Record):
    """P03 must atomically compare versions, ledger the command, write records and outbox."""

    session_id: UUID
    request_id: UUID
    payload_sha256: Sha256
    expected: tuple[ExpectedVersion, ...]
    writes: tuple[RecordWrite, ...]
    operation_intent: RecordWrite | None = None


class CommandOutcome(Record):
    request_id: UUID
    payload_sha256: Sha256
    http_status: int
    result: dict[str, JsonValue]
