"""Minimal local contracts. No provider-specific types or automatic interpretation."""
from datetime import date
import re
from typing import Annotated, Literal

from pydantic import AfterValidator, BaseModel, ConfigDict, Field

_ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _validate_iso_date(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not _ISO_DATE_RE.fullmatch(value):
        raise ValueError("Date must be strict ISO YYYY-MM-DD or null.")
    date.fromisoformat(value)
    return value


IsoDateStr = Annotated[
    str,
    Field(
        pattern=r"^\d{4}-\d{2}-\d{2}$",
        description="Strict ISO calendar date YYYY-MM-DD, or null if not printed on the map.",
        json_schema_extra={"format": "date"},
    ),
    AfterValidator(_validate_iso_date),
]


class Record(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Signal(Record):
    evidence_id: str
    geography: str
    signal: str
    magnitude_as_read: str | None
    legend_class: str | None
    location_in_figure: str
    confidence: Literal["high", "medium", "low"]
    limitations: list[str]


class MapReading(Record):
    figure_id: str
    title_as_read: str
    product_kind: Literal["observed", "forecast", "mixed", "other", "unknown"]
    variable: str
    metric: str
    units: str | None
    reference_baseline: str | None
    period_as_read: str
    valid_start: IsoDateStr | None
    valid_end: IsoDateStr | None
    issue_date: IsoDateStr | None
    geographic_coverage: str
    legend_as_read: str
    readability: Literal["readable", "partial", "unreadable"]
    signals: list[Signal]
    limitations: list[str]


class EvidenceBundle(Record):
    case_id: str
    maps: list[MapReading]


class StudyRule(Record):
    rule_id: str
    layer: Literal["extraction", "analysis", "writing"]
    title: str
    instruction_en: str
    applicability: str
    required_inputs: list[str]
    examples: list[str]
    counterexamples: list[str]
    limitations: list[str]
    origin: Literal["user_decision", "semantic_constraint", "corpus_pattern", "candidate"]
