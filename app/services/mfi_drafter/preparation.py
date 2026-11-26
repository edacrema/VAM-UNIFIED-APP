"""Partial analytical preparation records, separate from the frozen evidence manifest."""

from typing import Literal
from uuid import UUID

from pydantic import Field, JsonValue, model_validator

from app.shared.types import ArtifactRef, Record, RevisionNumber, Sha256


class ValidateInput(Record):
    request_id: UUID
    input_sha256: Sha256


class NumericalArtifact(Record):
    name: str
    artifact: ArtifactRef


class PreparedFigure(Record):
    figure_id: str
    status: Literal["pending", "ready", "not_applicable", "failed"]
    image: ArtifactRef | None = None
    input_data: ArtifactRef | None = None
    metadata: ArtifactRef | None = None
    dimension_ids: tuple[str, ...] = ()
    market_keys: tuple[str, ...] = ()
    unit_ids: tuple[UUID, ...] = ()
    units: str | None = None
    coverage: dict[str, JsonValue] = Field(default_factory=dict)
    reason: str | None = None

    @model_validator(mode="after")
    def coherent(self):
        if self.status == "ready" and not (self.image and self.input_data and self.metadata):
            raise ValueError("Ready figure needs verified bytes, exact input and metadata")
        if self.status in {"not_applicable", "failed"} and not self.reason:
            raise ValueError("Unavailable figure needs an explicit reason")
        return self


class AnalyticalPreparation(Record):
    session_id: UUID
    revision: RevisionNumber = 0
    input_sha256: Sha256
    status: Literal["pending", "running", "partial", "failed", "ready"] = "pending"
    analysis: Literal["pending", "succeeded", "failed"] = "pending"
    profile: ArtifactRef | None = None
    loaded_input: ArtifactRef
    figure_jobs: ArtifactRef | None = None
    selected_units: ArtifactRef | None = None
    annex: ArtifactRef | None = None
    annex_coverage: ArtifactRef | None = None
    numerical_tables: tuple[NumericalArtifact, ...] = ()
    figures: tuple[PreparedFigure, ...] = Field(default=(), max_length=100)
    configuration: dict[str, JsonValue]
    diagnostics: tuple[str, ...] = ()
    retrieval: Literal[
        "not_implemented", "pending", "running", "succeeded", "awaiting_decision", "limited"
    ] = "not_implemented"
    context_analysis: Literal[
        "not_implemented",
        "pending",
        "running",
        "succeeded",
        "failed",
        "limited",
        "unavailable",
        "integrated_drafting",
    ] = "not_implemented"
    frozen_evidence_ready: bool = False
    graph_namespace: Literal["mfi-preparation-v1", "mfi-preparation-v3"] = "mfi-preparation-v3"


class FigureList(Record):
    figures: tuple[PreparedFigure, ...]
    next_cursor: int | None = None
