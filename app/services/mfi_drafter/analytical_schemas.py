"""
MFI Drafter - Schemas
=====================
Classi e modelli per la generazione di MFI Reports.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .methodology import ANALYSIS_SCHEMA_VERSION, DISPLAY_DIMENSIONS

# ============================================================================
# CONSTANTS
# ============================================================================

MFI_DIMENSIONS = list(DISPLAY_DIMENSIONS)


def get_risk_level(mfi_score: float) -> str:
    """Classifica il livello di rischio in base allo score MFI."""
    if mfi_score < 4.0:
        return "Very High Risk"
    elif mfi_score < 5.5:
        return "High Risk"
    elif mfi_score < 7.0:
        return "Medium Risk"
    else:
        return "Low Risk"


# ============================================================================
# DATA CLASSES
# ============================================================================


# ============================================================================
# MFI 2.0 METHODOLOGY EVIDENCE
# ============================================================================


class MFIMetric(BaseModel):
    applicability: Literal["applicable", "not_applicable", "not_represented", "unknown"] = "unknown"
    """One exact processed-DataBridge metric for one assessed market."""

    metric_id: str
    parsing_status: str = "valid"
    applicability_basis: str = "observed"
    source_rows: list[int] = Field(default_factory=list)
    source_values: list[str | None] = Field(default_factory=list)
    dimension: str
    display_name: str
    variable_name: str
    source_level_id: int
    source_level_name: str
    role: Literal[
        "official_score",
        "official_subsection",
        "dimension_validation_component",
        "question_driver",
        "category_driver",
        "item_driver",
    ]
    raw_value: float | None = None
    raw_min: float
    raw_max: float
    normalized_value: float | None = None
    orientation: Literal["higher_is_better", "higher_is_worse", "descriptive"]
    unit: Literal["score", "proportion"]
    evidence_scope: Literal["assessed_market", "surveyed_traders_in_market"]
    observed_raw_values: list[float | None] = Field(default_factory=list)
    market_coverage: int = 0
    market_coverage_total: int = 0
    missing_count: int = 0
    applicability_status: Literal[
        "available",
        "missing",
        "not_applicable",
        "not_represented",
    ] = "available"
    validation_status: Literal[
        "valid",
        "missing",
        "out_of_range",
        "duplicate",
        "formula_mismatch",
    ] = "valid"
    methodology_note: str
    product_group: str | None = None
    question_group: str | None = None
    item_name: str | None = None
    severity_weight: int | None = None
    traders_sample_size: int | None = None


class MFIMetricSummary(BaseModel):
    """Deterministic unweighted summary across available assessed markets."""

    metric_id: str
    dimension: str
    display_name: str
    role: str
    mean_raw_value: float | None = None
    mean_normalized_value: float | None = None
    aggregation_numerator: float | None = None
    aggregation_denominator: int = 0
    available_market_count: int = 0
    total_assessed_market_count: int = 0
    missing_count: int = 0
    applicability_counts: dict[str, int] = Field(default_factory=dict)
    unit: str
    orientation: str
    evidence_scope: str
    contributing_metric_ids: list[str] = Field(default_factory=list)
    methodology_note: str = ""


class MFIMethodologyWarning(BaseModel):
    """Structured, user-visible methodology or coverage warning."""

    code: str
    severity: Literal["warning", "error"] = "warning"
    message: str
    market_name: str | None = None
    dimension: str | None = None
    metric_ids: list[str] = Field(default_factory=list)
    expected_value: float | None = None
    actual_value: float | None = None
    delta: float | None = None
    tolerance: float | None = None


class MFIExcludedMarketRecord(BaseModel):
    """A processed market record excluded from the Full MFI assessment."""

    market_name: str
    detected_record_type: Literal["mfir_only"]
    reason: str
    available_level1_variables: list[str] = Field(default_factory=list)
    missing_level1_variables: list[str] = Field(default_factory=list)


# ============================================================================
# MFI 2.0 DETERMINISTIC ANALYSIS
# ============================================================================


class MFIAnalysisConfig(BaseModel):
    """Injectable, validated configuration for the pure Phase 2 analysis."""

    model_config = ConfigDict(frozen=True)

    priority_dimension_min: int = 3
    priority_dimension_max: int = 4
    priority_market_max: int = 15
    market_weak_dimension_count: int = 3
    item_min_market_count: int = 3
    item_min_market_ratio: float = 0.25
    item_category_contrast: float = 0.10
    item_max_per_group: int = 3
    ranking_tie_tolerance: float = 1e-6
    quartile_interpolation: Literal["linear"] = "linear"
    #: Required evidence must reach this share of assessed markets to pass without a
    #: warning. The default treats any shortfall in required evidence as material, which
    #: is safe because optional partial representation is classified separately.
    partial_required_warning_ratio: float = 1.0

    @model_validator(mode="after")
    def validate_analysis_config(self) -> MFIAnalysisConfig:
        if self.priority_dimension_min < 1:
            raise ValueError("priority_dimension_min must be at least 1")
        if self.priority_dimension_max < self.priority_dimension_min:
            raise ValueError(
                "priority_dimension_max must be greater than or equal to priority_dimension_min"
            )
        if self.priority_dimension_max > len(MFI_DIMENSIONS):
            raise ValueError("priority_dimension_max cannot exceed the dimension count")
        if self.priority_market_max < 1:
            raise ValueError("priority_market_max must be at least 1")
        if not 1 <= self.market_weak_dimension_count <= len(MFI_DIMENSIONS):
            raise ValueError("market_weak_dimension_count is outside the dimension count")
        if self.item_min_market_count < 1:
            raise ValueError("item_min_market_count must be at least 1")
        if not 0.0 <= self.item_min_market_ratio <= 1.0:
            raise ValueError("item_min_market_ratio must be between 0 and 1")
        if not 0.0 <= self.item_category_contrast <= 1.0:
            raise ValueError("item_category_contrast must be between 0 and 1")
        if self.item_max_per_group < 1:
            raise ValueError("item_max_per_group must be at least 1")
        if self.ranking_tie_tolerance < 0.0:
            raise ValueError("ranking_tie_tolerance cannot be negative")
        if not 0.0 <= self.partial_required_warning_ratio <= 1.0:
            raise ValueError("partial_required_warning_ratio must be between 0 and 1")
        return self


class MFICoverageSummary(BaseModel):
    """Assessment-level market coverage for one deterministic value."""

    available_market_count: int
    total_assessed_market_count: int
    missing_count: int
    coverage_ratio: float


class MFIEvidenceAvailability(BaseModel):
    """Why a metric's evidence is incomplete, and whether that warrants a warning.

    Market coverage alone cannot distinguish a required subsection that failed to load
    from an optional item that simply was not sold in every market. Both are "fewer
    markets than assessed", but only the first is a methodology problem. This
    classification carries that distinction so warnings can be raised for genuine
    evidence failures and coverage can be disclosed neutrally for everything else.
    """

    classification: Literal[
        "complete",
        "unknown_applicability",
        "partial_required",
        "partial_optional",
        "not_applicable",
        "unusable_required",
    ]
    applicability_rule: Literal[
        "required",
        "optional_product_group",
        "optional_item",
        "quality_applicability",
    ] = "required"
    role: str = ""
    represented_market_count: int = 0
    total_assessed_market_count: int = 0
    invalid_market_count: int = 0
    #: True only for classifications that represent a genuine evidence failure.
    warrants_warning: bool = False

    @property
    def is_optional(self) -> bool:
        return self.applicability_rule in {"optional_item", "optional_product_group"}


class MFIStatisticalSummary(BaseModel):
    """Unrounded unweighted statistics over included assessed markets."""

    mean: float
    median: float
    minimum: float
    maximum: float
    q1: float
    q3: float
    iqr: float
    score_range: float
    numerator: float
    denominator: int
    coverage: MFICoverageSummary


class MFIRankedValue(BaseModel):
    """One value in a deterministic, tolerance-aware ordered population."""

    name: str
    value: float
    rank: int
    selection_order: int
    ledger_metric_id: str


class MFIAnalyzedMetric(BaseModel):
    """Assessment-level subsection or driver with deterministic ranking."""

    metric_id: str
    dimension: str
    display_name: str
    role: str
    mean_raw_value: float | None = None
    mean_normalized_value: float | None = None
    unit: str
    orientation: str
    evidence_scope: str
    coverage: MFICoverageSummary
    availability: MFIEvidenceAvailability | None = None
    unfavorable_rate: float | None = None
    weakness_rank: int | None = None
    group_rank: int | None = None
    product_group: str | None = None
    question_group: str | None = None
    item_name: str | None = None
    severity_weight: int | None = None
    item_relevant: bool = False
    relevance_reasons: list[str] = Field(default_factory=list)
    matching_category_metric_id: str | None = None
    source_metric_ids: list[str] = Field(default_factory=list)
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFIRegionalDimensionSummary(BaseModel):
    """One dimension's unweighted summary and rank inside one region."""

    region: str
    statistics: MFIStatisticalSummary
    rank: int
    selection_order: int
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFILocalizedPatterns(BaseModel):
    """Deterministic location patterns for one dimension."""

    regions_where_bottom_one: list[str] = Field(default_factory=list)
    regions_where_bottom_two: list[str] = Field(default_factory=list)
    markets_where_lowest: list[str] = Field(default_factory=list)
    ordered_markets: list[MFIRankedValue] = Field(default_factory=list)
    score_range: float
    iqr: float


class MFIDimensionProfile(BaseModel):
    """Complete deterministic analytical profile for one official dimension."""

    dimension: str
    workflow_revision: str | None = None
    analytical_facts: dict[str, Any] = Field(default_factory=dict)
    statistics: MFIStatisticalSummary
    profile_rank: int
    selection_order: int
    is_priority: bool
    priority_reasons: list[Literal["bottom_rank", "below_profile_mean"]] = Field(
        default_factory=list
    )
    subsections: list[MFIAnalyzedMetric] = Field(default_factory=list)
    drivers: list[MFIAnalyzedMetric] = Field(default_factory=list)
    regional_summaries: list[MFIRegionalDimensionSummary] = Field(default_factory=list)
    localized_patterns: MFILocalizedPatterns
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFIMarketDimensionProfile(BaseModel):
    """One official dimension score and weakness status inside a market."""

    dimension: str
    score: float
    rank: int
    selection_order: int
    is_weak: bool
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFIMarketProfile(BaseModel):
    """Stored overall score, relative rank, and weak dimensions for one market."""

    market_name: str
    market_key: str | None = None
    region: str | None = None
    overall_mfi: float
    score_rank: int
    selection_order: int
    is_priority_market: bool
    selection_reasons: list[str] = Field(default_factory=list)
    weak_dimensions: list[MFIMarketDimensionProfile] = Field(default_factory=list)
    dimension_profile: list[MFIMarketDimensionProfile] = Field(default_factory=list)
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFILimitation(BaseModel):
    """Stable, explicit limitation attached to the deterministic profile."""

    code: str
    severity: Literal["info", "warning"] = "warning"
    message: str
    market_name: str | None = None
    region: str | None = None
    dimension: str | None = None
    metric_ids: list[str] = Field(default_factory=list)


MFIAggregationMethod = Literal[
    "unweighted_market_mean",
    "market_value",
    "rank",
    "count",
    "coverage",
]
MFIPopulationBasis = Literal[
    "market_level",
    "trader_level_within_market",
    "descriptive",
]
MFIRepresentationBasis = Literal[
    "all_assessed_markets",
    "represented_assessed_markets",
    "applicable_assessed_markets",
    "incomplete_assessed_markets",
    "single_assessed_market",
    "assessment_dimension_profile",
    "assessment_input_records",
]


class MFILedgerSemantics(BaseModel):
    """Explicit aggregation semantics for a ledger entry that cannot be derived.

    Every field is optional and overrides the derived value field by field, so a call
    site can correct one aspect without restating the rest.
    """

    aggregation_method: MFIAggregationMethod | None = None
    population_basis: MFIPopulationBasis | None = None
    pooled_denominator_available: bool | None = None
    representation_basis: MFIRepresentationBasis | None = None
    permitted_subject_phrase: str | None = None


class MFIMetricLedgerEntry(BaseModel):
    """One uniquely addressable value supporting profiles and tables.

    The aggregation fields record *what population a value describes*, which market
    coverage alone cannot express. An assessment-wide mean of per-market trader rates and
    a single market's trader proportion are both proportions over the same underlying
    question, but only the second has a respondent denominator. Recording the difference
    here is what allows correct wording to be required later.
    """

    ledger_id: str
    label: str
    value: float
    statistic: str
    unit: str
    orientation: str
    evidence_scope: str
    dimension: str | None = None
    market_name: str | None = None
    region: str | None = None
    coverage: MFICoverageSummary | None = None
    source_metric_ids: list[str] = Field(default_factory=list)
    #: How per-unit values were combined into this number.
    aggregation_method: MFIAggregationMethod = "unweighted_market_mean"
    #: The elementary unit of observation behind this number's denominator.
    population_basis: MFIPopulationBasis = "descriptive"
    #: Whether a denominator for this value exists in the processed data and may
    #: therefore be stated numerically. False for every trader-level value, because the
    #: assessment carries no applicability-specific respondent counts.
    pooled_denominator_available: bool = False
    #: Which assessed markets stand behind the value.
    representation_basis: MFIRepresentationBasis = "all_assessed_markets"
    #: Deterministic noun phrase describing the value correctly. Never contains a digit,
    #: so quoting it can never introduce an unauthorized numeric token.
    permitted_subject_phrase: str = ""


class MFIDeterministicTableRow(BaseModel):
    """A presentation-neutral table row backed entirely by ledger entries."""

    row_id: str
    values: dict[str, Any] = Field(default_factory=dict)
    ledger_metric_ids: list[str] = Field(default_factory=list)


class MFIDeterministicTables(BaseModel):
    """Versioned, deterministic tables ready for later presentation work."""

    dimension_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)
    regional_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)
    subsection_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)
    driver_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)
    relevant_item_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)
    priority_market_rows: list[MFIDeterministicTableRow] = Field(default_factory=list)


class MFIAssessmentProfile(BaseModel):
    """Complete public Phase 2 deterministic assessment profile."""

    analysis_schema_version: Literal["2.0", "2.1"] = ANALYSIS_SCHEMA_VERSION
    workflow_revision: str | None = None
    analytical_facts: dict[str, Any] = Field(default_factory=dict)
    coverage_manifest: list[dict[str, Any]] = Field(default_factory=list)
    market_identities: dict[str, Any] = Field(default_factory=dict)
    analysis_version: str
    methodology_version: str
    score_authority: str
    assessed_market_count: int
    excluded_market_count: int = 0
    mean_mfi_across_assessed_markets: float
    overall_statistics: MFIStatisticalSummary
    dimension_profile_mean: float
    dimensions: list[MFIDimensionProfile]
    markets: list[MFIMarketProfile]
    priority_dimension_names: list[str]
    priority_market_names: list[str]
    limitations: list[MFILimitation] = Field(default_factory=list)
    metric_ledger: dict[str, MFIMetricLedgerEntry] = Field(default_factory=dict)
    tables: MFIDeterministicTables


# ============================================================================
# MFI 2.0 STRUCTURED NARRATIVE AND QA
# ============================================================================
