"""Read-only, cloud-neutral drafter run collector and tiered token cost estimator.

Reads persisted HITL sessions, per-call token usage, and verified output artifacts
from either local SQLite + filesystem blobs or PostgreSQL + any BlobReader without
importing product services or cloud-vendor SDKs.
"""

from __future__ import annotations

import csv
import json
import re
import sqlite3
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from app.shared.infrastructure.local.artifacts import LocalArtifacts
from app.shared.types import ArtifactRef

DRAFTER_MFI = "mfi"
DRAFTER_MARKET_BULLETIN = "market_bulletin"
DRAFTER_SEASONAL_OUTLOOK = "seasonal_outlook"

SUPPORTED_DRAFTERS: tuple[str, ...] = (
    DRAFTER_MFI,
    DRAFTER_MARKET_BULLETIN,
    DRAFTER_SEASONAL_OUTLOOK,
)

APPLICATION_ID_TO_DRAFTER: dict[int, str] = {
    0x4D464932: DRAFTER_MFI,  # "MFI2"
    0x4D423230: DRAFTER_MARKET_BULLETIN,  # "MB20"
    0x534F3230: DRAFTER_SEASONAL_OUTLOOK,  # "SO20"
}

DRAFTER_ARTIFACT_ID_PREFIX: dict[str, str] = {
    DRAFTER_MFI: "mfi",
    DRAFTER_MARKET_BULLETIN: "mb",
    DRAFTER_SEASONAL_OUTLOOK: "so",
}

_SCHEMA_IDENTIFIER_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")
_SAFE_FILENAME_RE = re.compile(r"[^a-zA-Z0-9._-]+")
_MODEL_PREFIX_RE = re.compile(r"^(?:publishers/[^/]+/)?models/")


@dataclass(frozen=True)
class TokenPriceTier:
    """Per-request token pricing tier keyed by prompt input token threshold."""

    max_input_tokens: int | None
    input_usd_per_1m: float
    output_usd_per_1m: float
    cached_input_usd_per_1m: float | None = None

    @property
    def label(self) -> str:
        if self.max_input_tokens is None:
            return "unbounded"
        return f"<= {self.max_input_tokens:,} input tokens"


@dataclass(frozen=True)
class ModelRateCard:
    """Tiered token rate card for a single normalized model identifier."""

    model_id: str
    tiers: tuple[TokenPriceTier, ...]
    notes: str = ""

    def select_tier(self, input_tokens: int) -> TokenPriceTier:
        bounded = sorted(
            (tier for tier in self.tiers if tier.max_input_tokens is not None),
            key=lambda tier: tier.max_input_tokens or 0,
        )
        for tier in bounded:
            if tier.max_input_tokens is not None and input_tokens <= tier.max_input_tokens:
                return tier
        unbounded = [tier for tier in self.tiers if tier.max_input_tokens is None]
        if unbounded:
            return unbounded[0]
        if bounded:
            return bounded[-1]
        raise ValueError(f"Rate card for {self.model_id!r} defines no pricing tiers")


@dataclass(frozen=True)
class CallCostEstimate:
    """Computed cost breakdown for a single model invocation."""

    model_id_normalized: str | None
    tier_label: str | None
    input_cost_usd: float | None
    output_cost_usd: float | None
    total_cost_usd: float | None
    pricing_status: str  # "priced" | "unpriced_model" | "unknown_usage"


@dataclass(frozen=True)
class CallMetrics:
    """Normalized per-call record across all three drafters."""

    session_id: str
    drafter: str
    call_id: str
    collection: str
    operation_id: str | None
    target_id: str | None  # unit_id or stage
    target_kind: str | None  # unit kind or stage
    target_title: str | None
    profile: str | None
    attempt: int | None
    retry_of: str | None
    status: str | None
    finish_reason: str | None
    failure_code: str | None
    model_id: str | None
    model_id_source: str
    api_backend: str | None
    location: str | None
    reasoning_effort: str | None
    input_tokens: int | None
    output_tokens: int | None
    cached_input_tokens: int | None
    reasoning_tokens: int | None
    latency_ms: int | None
    wall_seconds: float | None
    started_at: str | None
    ended_at: str | None
    over_200k_input: bool | None
    tier_label: str | None
    input_cost_usd: float | None
    output_cost_usd: float | None
    estimated_cost_usd: float | None
    pricing_status: str


@dataclass(frozen=True)
class SessionPreview:
    """Lightweight session listing row for discovery before collection."""

    drafter: str
    session_id: str
    status: str
    scope_label: str
    period_label: str
    language: str | None
    created_at: str | None
    updated_at: str | None
    call_count: int
    total_input_tokens: int
    total_output_tokens: int
    unknown_usage_calls: int
    export_count: int
    has_snapshot: bool


@dataclass
class ExtractedOutputFile:
    """Materialized or inspected output file belonging to a session."""

    filename: str
    kind: str  # "markdown" | "report_snapshot" | "report_export"
    mime_type: str
    content: bytes | None
    sha256: str | None
    size: int | None
    verified: bool
    snapshot_id: str | None = None
    export_id: str | None = None
    export_format: str | None = None
    skipped_reason: str | None = None


@dataclass
class CollectedSession:
    """Complete extracted data for one drafter run."""

    drafter: str
    session_id: str
    summary: dict[str, Any]
    calls: list[CallMetrics]
    outputs: list[ExtractedOutputFile] = field(default_factory=list)


class BlobReader(Protocol):
    """Read-only content-addressed blob reader."""

    def read_verified(self, ref: ArtifactRef, *, generation: str | None = None) -> bytes: ...
    def close(self) -> None: ...


class SessionStore(Protocol):
    """Read-only repository reader over the unified `records` table."""

    def application_id(self) -> int | None: ...
    def schema_hint(self) -> str | None: ...
    def list_sessions(self) -> list[dict[str, Any]]: ...
    def load_session_records(
        self, session_id: str
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]: ...
    def close(self) -> None: ...


class LocalBlobReader:
    """Read-only adapter over `LocalArtifacts`."""

    def __init__(self, artifacts_dir: Path, *, id_prefix: str = "mfi") -> None:
        self._store = LocalArtifacts(artifacts_dir, id_prefix=id_prefix)

    def read_verified(self, ref: ArtifactRef, *, generation: str | None = None) -> bytes:
        _ = generation
        return self._store.read_verified(ref)

    def close(self) -> None:
        return None


class SQLiteSessionStore:
    """Read-only SQLite store opened strictly with `?mode=ro`."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path.resolve()
        if not self.db_path.is_file():
            raise FileNotFoundError(f"SQLite database not found: {self.db_path}")
        self._conn = sqlite3.connect(self.db_path.as_uri() + "?mode=ro", uri=True)
        self._conn.execute("PRAGMA query_only=ON")

    def application_id(self) -> int | None:
        row = self._conn.execute("PRAGMA application_id").fetchone()
        return int(row[0]) if row and row[0] else None

    def schema_hint(self) -> str | None:
        return self.db_path.parent.name

    def list_sessions(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT value FROM records WHERE collection='sessions' ORDER BY id"
        ).fetchall()
        sessions = [json.loads(row[0]) for row in rows]
        sessions.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
        return sessions

    def load_session_records(
        self, session_id: str
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
        collections: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for collection, raw in self._conn.execute(
            "SELECT collection, value FROM records "
            "WHERE session_id=? OR (collection='sessions' AND id=?) "
            "ORDER BY collection, id",
            (session_id, session_id),
        ):
            collections[str(collection)].append(json.loads(raw))

        revision_ids = _referenced_revision_ids(collections)
        existing_rev_ids = {
            str(rev.get("revision_id"))
            for rev in collections.get("revisions", [])
            if rev.get("revision_id")
        }
        missing_rev_ids = sorted(revision_ids - existing_rev_ids)
        if missing_rev_ids:
            placeholders = ",".join("?" for _ in missing_rev_ids)
            for (raw,) in self._conn.execute(
                f"SELECT value FROM records WHERE collection='revisions' AND id IN ({placeholders})",
                missing_rev_ids,
            ):
                collections["revisions"].append(json.loads(raw))

        return dict(collections), {}

    def close(self) -> None:
        self._conn.close()


class PostgresSessionStore:
    """Read-only PostgreSQL store enforcing `default_transaction_read_only=on`."""

    def __init__(self, dsn: str, schema: str, *, timeout_seconds: int = 15) -> None:
        if not dsn or not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        if not _SCHEMA_IDENTIFIER_RE.fullmatch(schema):
            raise ValueError(f"Invalid PostgreSQL schema identifier: {schema!r}")
        if not 1 <= timeout_seconds <= 120:
            raise ValueError("timeout_seconds must be between 1 and 120")

        import psycopg
        from psycopg import sql
        from psycopg.rows import dict_row

        self._schema = schema
        self._sql = sql
        self._conn = psycopg.connect(
            dsn,
            autocommit=True,
            row_factory=dict_row,
            connect_timeout=timeout_seconds,
            options=(
                f"-c default_transaction_read_only=on "
                f"-c statement_timeout={timeout_seconds * 1000}"
            ),
        )
        self._conn.execute(
            sql.SQL("SET search_path TO {}, pg_catalog").format(sql.Identifier(schema))
        )

    def application_id(self) -> int | None:
        return None

    def schema_hint(self) -> str | None:
        return self._schema

    def list_sessions(self) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT value FROM records WHERE collection='sessions' ORDER BY id"
        ).fetchall()
        sessions = [dict(row["value"]) for row in rows]
        sessions.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
        return sessions

    def load_session_records(
        self, session_id: str
    ) -> tuple[dict[str, list[dict[str, Any]]], dict[str, str]]:
        collections: dict[str, list[dict[str, Any]]] = defaultdict(list)
        rows = self._conn.execute(
            "SELECT collection, value FROM records "
            "WHERE session_id=%s OR (collection='sessions' AND id=%s) "
            "ORDER BY collection, id",
            (session_id, session_id),
        ).fetchall()
        for row in rows:
            collections[str(row["collection"])].append(dict(row["value"]))

        revision_ids = _referenced_revision_ids(collections)
        existing_rev_ids = {
            str(rev.get("revision_id"))
            for rev in collections.get("revisions", [])
            if rev.get("revision_id")
        }
        missing_rev_ids = sorted(revision_ids - existing_rev_ids)
        if missing_rev_ids:
            rev_rows = self._conn.execute(
                "SELECT value FROM records WHERE collection='revisions' AND id = ANY(%s)",
                (missing_rev_ids,),
            ).fetchall()
            for row in rev_rows:
                collections["revisions"].append(dict(row["value"]))

        generations: dict[str, str] = {}
        artifact_ids = sorted(_collect_artifact_ids(collections))
        if artifact_ids:
            has_gen_table = self._conn.execute(
                "SELECT 1 FROM information_schema.tables "
                "WHERE table_schema=%s AND table_name='artifact_generations'",
                (self._schema,),
            ).fetchone()
            if has_gen_table:
                gen_rows = self._conn.execute(
                    "SELECT artifact_id, generation FROM artifact_generations "
                    "WHERE artifact_id = ANY(%s)",
                    (artifact_ids,),
                ).fetchall()
                generations = {str(r["artifact_id"]): str(r["generation"]) for r in gen_rows}

        return dict(collections), generations

    def close(self) -> None:
        self._conn.close()


def normalize_model_id(model_id: str | None) -> str | None:
    if not model_id or not isinstance(model_id, str):
        return None
    cleaned = model_id.strip()
    if not cleaned:
        return None
    return _MODEL_PREFIX_RE.sub("", cleaned)


def load_rate_cards_json(path: Path) -> dict[str, ModelRateCard]:
    """Load custom pricing overrides from JSON.

    Supported formats per model entry:
    - Single-tier shorthand:
      `{"input_usd_per_1m": 3.0, "output_usd_per_1m": 15.0, "notes": "..."}`
    - Multi-tier explicit:
      `{"tiers": [{"max_input_tokens": 200000, "input_usd_per_1m": 2.0, "output_usd_per_1m": 12.0}, ...]}`
    """
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError("Pricing JSON root must be an object mapping model_id -> rate card")
    cards: dict[str, ModelRateCard] = {}
    for raw_model, spec in raw.items():
        if not isinstance(spec, dict):
            raise TypeError(f"Rate card for {raw_model!r} must be a JSON object")
        norm = normalize_model_id(str(raw_model))
        if not norm:
            raise ValueError(f"Invalid model identifier in pricing JSON: {raw_model!r}")
        notes = str(spec.get("notes") or "")
        if "tiers" in spec:
            tiers_raw = spec["tiers"]
            if not isinstance(tiers_raw, list) or not tiers_raw:
                raise ValueError(f"Rate card {raw_model!r} 'tiers' must be a non-empty list")
            tiers = tuple(
                TokenPriceTier(
                    max_input_tokens=(
                        int(t["max_input_tokens"]) if t.get("max_input_tokens") is not None else None
                    ),
                    input_usd_per_1m=float(t["input_usd_per_1m"]),
                    output_usd_per_1m=float(t["output_usd_per_1m"]),
                    cached_input_usd_per_1m=(
                        float(t["cached_input_usd_per_1m"])
                        if t.get("cached_input_usd_per_1m") is not None
                        else None
                    ),
                )
                for t in tiers_raw
            )
        else:
            tiers = (
                TokenPriceTier(
                    max_input_tokens=None,
                    input_usd_per_1m=float(spec["input_usd_per_1m"]),
                    output_usd_per_1m=float(spec["output_usd_per_1m"]),
                    cached_input_usd_per_1m=(
                        float(spec["cached_input_usd_per_1m"])
                        if spec.get("cached_input_usd_per_1m") is not None
                        else None
                    ),
                ),
            )
        cards[norm] = ModelRateCard(model_id=norm, tiers=tiers, notes=notes)
    return cards


def estimate_call_cost(
    model_id: str | None,
    input_tokens: int | None,
    output_tokens: int | None,
    rate_cards: Mapping[str, ModelRateCard],
    *,
    cached_input_tokens: int | None = None,
) -> CallCostEstimate:
    norm = normalize_model_id(model_id)
    if input_tokens is None or output_tokens is None:
        return CallCostEstimate(
            model_id_normalized=norm,
            tier_label=None,
            input_cost_usd=None,
            output_cost_usd=None,
            total_cost_usd=None,
            pricing_status="unknown_usage",
        )
    card = rate_cards.get(norm) if norm else None
    if card is None:
        return CallCostEstimate(
            model_id_normalized=norm,
            tier_label=None,
            input_cost_usd=None,
            output_cost_usd=None,
            total_cost_usd=None,
            pricing_status="unpriced_model",
        )
    tier = card.select_tier(input_tokens)
    if (
        cached_input_tokens is not None
        and cached_input_tokens > 0
        and tier.cached_input_usd_per_1m is not None
    ):
        cached = min(input_tokens, cached_input_tokens)
        standard = max(0, input_tokens - cached)
        in_cost = (standard / 1_000_000.0) * tier.input_usd_per_1m + (
            cached / 1_000_000.0
        ) * tier.cached_input_usd_per_1m
    else:
        in_cost = (input_tokens / 1_000_000.0) * tier.input_usd_per_1m
    out_cost = (output_tokens / 1_000_000.0) * tier.output_usd_per_1m
    total = in_cost + out_cost
    return CallCostEstimate(
        model_id_normalized=norm,
        tier_label=tier.label,
        input_cost_usd=round(in_cost, 6),
        output_cost_usd=round(out_cost, 6),
        total_cost_usd=round(total, 6),
        pricing_status="priced",
    )


def detect_drafter(
    session: Mapping[str, Any] | None = None,
    collections: Mapping[str, list[dict[str, Any]]] | None = None,
    *,
    application_id: int | None = None,
    schema_hint: str | None = None,
) -> str:
    if application_id in APPLICATION_ID_TO_DRAFTER:
        return APPLICATION_ID_TO_DRAFTER[application_id]
    if session:
        if "region_id" in session or "report_date" in session:
            return DRAFTER_SEASONAL_OUTLOOK
        if "validated_scope_id" in session or "time_period" in session:
            return DRAFTER_MARKET_BULLETIN
        if "assessment_period" in session:
            return DRAFTER_MFI
    if collections:
        if collections.get("model_calls"):
            return DRAFTER_SEASONAL_OUTLOOK
        if collections.get("validated_scopes"):
            return DRAFTER_MARKET_BULLETIN
        if collections.get("validated_inputs"):
            return DRAFTER_MFI
    if schema_hint:
        low = schema_hint.lower()
        if low.startswith("so_") or "seasonal" in low:
            return DRAFTER_SEASONAL_OUTLOOK
        if low.startswith("mb_") or "market_bulletin" in low or "market-bulletin" in low:
            return DRAFTER_MARKET_BULLETIN
        if low.startswith("mfi_") or low == "mfi":
            return DRAFTER_MFI
    raise ValueError("Unable to auto-detect drafter type; specify drafter explicitly")


def list_session_previews(
    store: SessionStore,
    *,
    drafter_override: str | None = None,
) -> list[SessionPreview]:
    previews: list[SessionPreview] = []
    app_id = store.application_id()
    hint = store.schema_hint()
    for session in store.list_sessions():
        sid = str(session["session_id"])
        collections, _ = store.load_session_records(sid)
        drafter = drafter_override or detect_drafter(
            session, collections, application_id=app_id, schema_hint=hint
        )
        raw_calls = _raw_calls_for_drafter(collections, drafter)
        known_in = sum(
            int(c["input_tokens"]) for c in raw_calls if isinstance(c.get("input_tokens"), int)
        )
        known_out = sum(
            int(c["output_tokens"]) for c in raw_calls if isinstance(c.get("output_tokens"), int)
        )
        unknown = sum(
            1
            for c in raw_calls
            if not isinstance(c.get("input_tokens"), int)
            or not isinstance(c.get("output_tokens"), int)
        )
        previews.append(
            SessionPreview(
                drafter=drafter,
                session_id=sid,
                status=str(session.get("status") or ""),
                scope_label=_scope_label(session),
                period_label=_period_label(session),
                language=session.get("language"),
                created_at=session.get("created_at"),
                updated_at=session.get("updated_at"),
                call_count=len(raw_calls),
                total_input_tokens=known_in,
                total_output_tokens=known_out,
                unknown_usage_calls=unknown,
                export_count=len(collections.get("report_exports", [])),
                has_snapshot=bool(collections.get("report_snapshots")),
            )
        )
    return previews


def collect_session(
    store: SessionStore,
    session_id: str,
    *,
    rate_cards: Mapping[str, ModelRateCard],
    blob_reader: BlobReader | None = None,
    drafter_override: str | None = None,
    default_model: str | None = None,
    profile_default_models: Mapping[str, str] | None = None,
    skip_artifacts: bool = False,
) -> CollectedSession:
    collections, generations = store.load_session_records(session_id)
    sessions = collections.get("sessions", [])
    if len(sessions) != 1:
        raise ValueError(f"Session {session_id!r} not found")
    session = sessions[0]
    drafter = drafter_override or detect_drafter(
        session,
        collections,
        application_id=store.application_id(),
        schema_hint=store.schema_hint(),
    )
    active_reader = None if skip_artifacts else blob_reader
    calls = _extract_calls(
        session_id=session_id,
        drafter=drafter,
        collections=collections,
        generations=generations,
        rate_cards=rate_cards,
        blob_reader=active_reader,
        default_model=default_model,
        profile_default_models=profile_default_models or {},
    )
    outputs = _extract_outputs(
        session=session,
        drafter=drafter,
        collections=collections,
        generations=generations,
        blob_reader=active_reader,
        skip_artifacts=skip_artifacts,
    )
    summary = _build_session_summary(
        session=session,
        drafter=drafter,
        collections=collections,
        calls=calls,
        outputs=outputs,
        rate_cards=rate_cards,
    )
    return CollectedSession(
        drafter=drafter,
        session_id=session_id,
        summary=summary,
        calls=calls,
        outputs=outputs,
    )


def write_collection_bundle(
    collected: Sequence[CollectedSession],
    output_dir: Path,
    *,
    overwrite: bool = False,
) -> dict[str, Any]:
    """Write per-run bundles plus top-level migration rollup CSV/JSON files."""
    root = output_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)

    index_rows: list[dict[str, Any]] = []
    all_calls: list[dict[str, Any]] = []

    for item in collected:
        run_dir = root / item.drafter / item.session_id
        outputs_dir = run_dir / "outputs"
        if run_dir.exists() and not overwrite:
            raise FileExistsError(
                f"Output directory already exists (pass --overwrite to replace): {run_dir}"
            )
        outputs_dir.mkdir(parents=True, exist_ok=True)

        written_outputs: list[str] = []
        used_names: set[str] = set()
        for out_file in item.outputs:
            if out_file.content is None:
                continue
            safe_name = _dedupe_filename(_sanitize_filename(out_file.filename), used_names)
            target = outputs_dir / safe_name
            target.write_bytes(out_file.content)
            written_outputs.append(str(target.relative_to(root).as_posix()))

        summary_payload = {
            **item.summary,
            "bundle_files": {
                "summary": f"{item.drafter}/{item.session_id}/summary.json",
                "calls_csv": f"{item.drafter}/{item.session_id}/calls.csv",
                "outputs": written_outputs,
            },
        }
        (run_dir / "summary.json").write_text(
            json.dumps(summary_payload, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        call_dicts = [asdict(call) for call in item.calls]
        _write_csv(run_dir / "calls.csv", call_dicts, fieldnames=_CALL_CSV_FIELDS)
        all_calls.extend(call_dicts)

        tokens = item.summary["tokens"]
        cost = item.summary["cost"]
        sizing = item.summary["sizing"]
        index_rows.append(
            {
                "drafter": item.drafter,
                "session_id": item.session_id,
                "status": item.summary["session"]["status"],
                "scope": item.summary["session"]["scope_label"],
                "period": item.summary["session"]["period_label"],
                "language": item.summary["session"]["language"] or "",
                "created_at": item.summary["session"]["created_at"] or "",
                "models_used": ";".join(item.summary["models_used"]),
                "total_calls": item.summary["call_counts"]["total_calls"],
                "billable_calls": item.summary["call_counts"]["billable_calls"],
                "failed_or_retry_billable_calls": item.summary["call_counts"][
                    "failed_or_retry_billable_calls"
                ],
                "unknown_usage_calls": item.summary["call_counts"]["unknown_usage_calls"],
                "total_input_tokens": tokens["total_input_tokens"],
                "total_output_tokens": tokens["total_output_tokens"],
                "total_tokens": tokens["total_tokens"],
                "max_call_input_tokens": sizing["max_call_input_tokens"],
                "max_call_output_tokens": sizing["max_call_output_tokens"],
                "calls_over_200k_input": sizing["calls_over_200k_input"],
                "total_latency_ms": sizing["total_latency_ms"],
                "estimated_input_cost_usd": cost["estimated_input_cost_usd"],
                "estimated_output_cost_usd": cost["estimated_output_cost_usd"],
                "estimated_total_cost_usd": cost["estimated_total_cost_usd"],
                "unpriced_calls": cost["unpriced_calls"],
                "exported_files": ";".join(written_outputs),
            }
        )

    _write_csv(root / "index.csv", index_rows, fieldnames=_INDEX_CSV_FIELDS)
    _write_csv(root / "all_calls.csv", all_calls, fieldnames=_CALL_CSV_FIELDS)

    by_drafter: dict[str, dict[str, Any]] = {}
    for drafter in sorted({row["drafter"] for row in index_rows}):
        subset = [row for row in index_rows if row["drafter"] == drafter]
        priced_costs = [
            float(row["estimated_total_cost_usd"])
            for row in subset
            if row["estimated_total_cost_usd"] is not None
        ]
        by_drafter[drafter] = {
            "runs": len(subset),
            "total_calls": sum(int(r["total_calls"]) for r in subset),
            "total_input_tokens": sum(int(r["total_input_tokens"]) for r in subset),
            "total_output_tokens": sum(int(r["total_output_tokens"]) for r in subset),
            "estimated_total_cost_usd": round(sum(priced_costs), 6) if priced_costs else None,
            "avg_cost_per_run_usd": (
                round(sum(priced_costs) / len(priced_costs), 6) if priced_costs else None
            ),
        }

    index_payload = {
        "format": "vam-run-metrics-bundle-v1",
        "generated_at": datetime.now(UTC).isoformat(),
        "run_count": len(index_rows),
        "by_drafter": by_drafter,
        "runs": index_rows,
    }
    (root / "index.json").write_text(
        json.dumps(index_payload, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return index_payload


_CALL_CSV_FIELDS: tuple[str, ...] = (
    "session_id",
    "drafter",
    "call_id",
    "collection",
    "operation_id",
    "target_id",
    "target_kind",
    "target_title",
    "profile",
    "attempt",
    "retry_of",
    "status",
    "finish_reason",
    "failure_code",
    "model_id",
    "model_id_source",
    "api_backend",
    "location",
    "reasoning_effort",
    "input_tokens",
    "output_tokens",
    "cached_input_tokens",
    "reasoning_tokens",
    "latency_ms",
    "wall_seconds",
    "started_at",
    "ended_at",
    "over_200k_input",
    "tier_label",
    "input_cost_usd",
    "output_cost_usd",
    "estimated_cost_usd",
    "pricing_status",
)

_INDEX_CSV_FIELDS: tuple[str, ...] = (
    "drafter",
    "session_id",
    "status",
    "scope",
    "period",
    "language",
    "created_at",
    "models_used",
    "total_calls",
    "billable_calls",
    "failed_or_retry_billable_calls",
    "unknown_usage_calls",
    "total_input_tokens",
    "total_output_tokens",
    "total_tokens",
    "max_call_input_tokens",
    "max_call_output_tokens",
    "calls_over_200k_input",
    "total_latency_ms",
    "estimated_input_cost_usd",
    "estimated_output_cost_usd",
    "estimated_total_cost_usd",
    "unpriced_calls",
    "exported_files",
)


def _write_csv(
    path: Path, rows: Sequence[Mapping[str, Any]], *, fieldnames: Sequence[str]
) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({k: ("" if row.get(k) is None else row.get(k)) for k in fieldnames})


def _referenced_revision_ids(collections: Mapping[str, list[dict[str, Any]]]) -> set[str]:
    rev_ids: set[str] = set()
    for unit in collections.get("units", []):
        for key in ("confirmed_revision_id", "working_revision_id"):
            val = unit.get(key)
            if val:
                rev_ids.add(str(val))
    return rev_ids


def _collect_artifact_ids(value: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(value, dict):
        if {"artifact_id", "sha256", "size", "mime_type"} <= value.keys():
            found.add(str(value["artifact_id"]))
        else:
            for item in value.values():
                found.update(_collect_artifact_ids(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            found.update(_collect_artifact_ids(item))
    return found


def _raw_calls_for_drafter(
    collections: Mapping[str, list[dict[str, Any]]], drafter: str
) -> list[dict[str, Any]]:
    if drafter == DRAFTER_SEASONAL_OUTLOOK:
        return list(collections.get("model_calls", []))
    return [*collections.get("draft_calls", []), *collections.get("context_calls", [])]


def _elapsed_seconds(start: str | None, end: str | None) -> float | None:
    if not start or not end:
        return None
    try:
        return round(
            (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds(), 3
        )
    except ValueError:
        return None


def _int_or_none(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int) and value >= 0:
        return value
    return None


def _try_read_json_artifact(
    blob_reader: BlobReader | None,
    raw_ref: Any,
    generations: Mapping[str, str],
) -> dict[str, Any] | None:
    if blob_reader is None or not isinstance(raw_ref, dict):
        return None
    try:
        ref = ArtifactRef.model_validate(raw_ref)
        gen = generations.get(str(ref.artifact_id))
        raw_bytes = blob_reader.read_verified(ref, generation=gen)
        parsed = json.loads(raw_bytes.decode("utf-8"))
        return parsed if isinstance(parsed, dict) else None
    except Exception:  # noqa: BLE001
        return None


def _extract_calls(
    *,
    session_id: str,
    drafter: str,
    collections: Mapping[str, list[dict[str, Any]]],
    generations: Mapping[str, str],
    rate_cards: Mapping[str, ModelRateCard],
    blob_reader: BlobReader | None,
    default_model: str | None,
    profile_default_models: Mapping[str, str],
) -> list[CallMetrics]:
    units_by_id = {
        str(unit["unit_id"]): unit
        for unit in collections.get("units", [])
        if unit.get("unit_id")
    }
    call_collections = (
        ("model_calls",)
        if drafter == DRAFTER_SEASONAL_OUTLOOK
        else ("draft_calls", "context_calls")
    )
    extracted: list[CallMetrics] = []
    for coll_name in call_collections:
        for call in collections.get(coll_name, []):
            call_id = str(call.get("call_id") or "")
            operation_id = str(call["operation_id"]) if call.get("operation_id") else None
            settings = (
                call.get("model_settings") if isinstance(call.get("model_settings"), dict) else {}
            )

            resp_ref = (
                call.get("response_artifact")
                if coll_name == "model_calls"
                else call.get("response")
            )
            resp_json = _try_read_json_artifact(blob_reader, resp_ref, generations)

            input_tokens = _int_or_none(call.get("input_tokens"))
            output_tokens = _int_or_none(call.get("output_tokens"))
            latency_ms = _int_or_none(call.get("latency_ms"))
            cached_input_tokens: int | None = None
            reasoning_tokens: int | None = None
            if resp_json is not None:
                if input_tokens is None:
                    input_tokens = _int_or_none(resp_json.get("input_tokens"))
                if output_tokens is None:
                    output_tokens = _int_or_none(resp_json.get("output_tokens"))
                if latency_ms is None:
                    latency_ms = _int_or_none(resp_json.get("latency_ms"))
                cached_input_tokens = _int_or_none(resp_json.get("cached_input_tokens"))
                reasoning_tokens = _int_or_none(resp_json.get("reasoning_tokens"))

            profile_name = (
                str(call["profile"])
                if call.get("profile")
                else str(settings["profile"])
                if settings.get("profile")
                else None
            )
            model_id: str | None = None
            model_id_source = "missing"
            if isinstance(settings.get("model_id"), str) and settings["model_id"].strip():
                model_id = settings["model_id"].strip()
                model_id_source = "call_record"
            elif (
                resp_json is not None
                and isinstance(resp_json.get("model_id"), str)
                and resp_json["model_id"].strip()
            ):
                model_id = resp_json["model_id"].strip()
                model_id_source = "response_artifact"
            elif profile_name and profile_name in profile_default_models:
                model_id = profile_default_models[profile_name]
                model_id_source = "default_override"
            elif default_model:
                model_id = default_model
                model_id_source = "default_override"

            if coll_name == "model_calls":
                stage = str(call.get("stage") or "")
                target_id = stage or None
                target_kind = stage or None
                target_title = stage or None
                failure_code = call.get("failure_code")
            else:
                uid = str(call["unit_id"]) if call.get("unit_id") else None
                unit = units_by_id.get(uid) if uid else None
                target_id = uid or (str(call["batch_id"]) if call.get("batch_id") else None)
                target_kind = (
                    str(unit["kind"])
                    if unit and unit.get("kind")
                    else "context_batch"
                    if coll_name == "context_calls"
                    else None
                )
                target_title = str(unit["title"]) if unit and unit.get("title") else None
                failure_code = call.get("failure_class") or call.get("failure_code")

            started_at = call.get("started_at")
            ended_at = call.get("ended_at") or call.get("completed_at")
            cost = estimate_call_cost(
                model_id,
                input_tokens,
                output_tokens,
                rate_cards,
                cached_input_tokens=cached_input_tokens,
            )
            extracted.append(
                CallMetrics(
                    session_id=session_id,
                    drafter=drafter,
                    call_id=call_id,
                    collection=coll_name,
                    operation_id=operation_id,
                    target_id=target_id,
                    target_kind=target_kind,
                    target_title=target_title,
                    profile=profile_name,
                    attempt=_int_or_none(call.get("attempt")),
                    retry_of=str(call["retry_of"]) if call.get("retry_of") else None,
                    status=str(call["status"]) if call.get("status") else None,
                    finish_reason=(
                        str(call["finish_reason"]) if call.get("finish_reason") else None
                    ),
                    failure_code=str(failure_code) if failure_code else None,
                    model_id=normalize_model_id(model_id),
                    model_id_source=model_id_source,
                    api_backend=(
                        str(settings["api_backend"]) if settings.get("api_backend") else None
                    ),
                    location=str(settings["location"]) if settings.get("location") else None,
                    reasoning_effort=(
                        str(settings["reasoning_effort"])
                        if settings.get("reasoning_effort")
                        else None
                    ),
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    cached_input_tokens=cached_input_tokens,
                    reasoning_tokens=reasoning_tokens,
                    latency_ms=latency_ms,
                    wall_seconds=_elapsed_seconds(started_at, ended_at),
                    started_at=str(started_at) if started_at else None,
                    ended_at=str(ended_at) if ended_at else None,
                    over_200k_input=(input_tokens > 200_000) if input_tokens is not None else None,
                    tier_label=cost.tier_label,
                    input_cost_usd=cost.input_cost_usd,
                    output_cost_usd=cost.output_cost_usd,
                    estimated_cost_usd=cost.total_cost_usd,
                    pricing_status=cost.pricing_status,
                )
            )
    extracted.sort(key=lambda item: (item.started_at or "", item.call_id))
    return extracted


def _extract_outputs(
    *,
    session: Mapping[str, Any],
    drafter: str,
    collections: Mapping[str, list[dict[str, Any]]],
    generations: Mapping[str, str],
    blob_reader: BlobReader | None,
    skip_artifacts: bool,
) -> list[ExtractedOutputFile]:
    outputs: list[ExtractedOutputFile] = []

    # 1. Stitched readable Markdown from units + revisions (works without blob store).
    markdown_text = _render_stitched_markdown(session, drafter, collections)
    if markdown_text:
        md_bytes = markdown_text.encode("utf-8")
        outputs.append(
            ExtractedOutputFile(
                filename="final_output.md",
                kind="markdown",
                mime_type="text/markdown",
                content=md_bytes,
                sha256=None,
                size=len(md_bytes),
                verified=True,
            )
        )

    # 2. Assembled ReportSnapshot JSON (latest or current snapshot).
    snapshot = _select_latest_snapshot(session, collections.get("report_snapshots", []))
    if snapshot is not None:
        snap_ref_raw = snapshot.get("report_blocks") or snapshot.get("document_artifact")
        if isinstance(snap_ref_raw, dict):
            ref = ArtifactRef.model_validate(snap_ref_raw)
            snap_id = str(snapshot.get("snapshot_id") or "")
            if skip_artifacts or blob_reader is None:
                outputs.append(
                    ExtractedOutputFile(
                        filename="report_snapshot.json",
                        kind="report_snapshot",
                        mime_type=ref.mime_type,
                        content=None,
                        sha256=ref.sha256,
                        size=ref.size,
                        verified=False,
                        snapshot_id=snap_id,
                        skipped_reason="skip_artifacts" if skip_artifacts else "no_blob_reader",
                    )
                )
            else:
                raw_bytes = blob_reader.read_verified(
                    ref, generation=generations.get(str(ref.artifact_id))
                )
                outputs.append(
                    ExtractedOutputFile(
                        filename="report_snapshot.json",
                        kind="report_snapshot",
                        mime_type=ref.mime_type,
                        content=raw_bytes,
                        sha256=ref.sha256,
                        size=ref.size,
                        verified=True,
                        snapshot_id=snap_id,
                    )
                )

    # 3. Exported report binaries (.docx, .zip).
    exports = sorted(
        collections.get("report_exports", []),
        key=lambda item: str(item.get("created_at") or ""),
    )
    for export_rec in exports:
        art_raw = export_rec.get("artifact")
        if not isinstance(art_raw, dict):
            continue
        ref = ArtifactRef.model_validate(art_raw)
        filename = str(export_rec.get("filename") or f"export-{export_rec.get('export_id')}.bin")
        snap_id = str(export_rec.get("snapshot_id") or "") or None
        exp_id = str(export_rec.get("export_id") or "") or None
        exp_fmt = str(export_rec.get("format") or "") or None
        if skip_artifacts or blob_reader is None:
            outputs.append(
                ExtractedOutputFile(
                    filename=filename,
                    kind="report_export",
                    mime_type=ref.mime_type,
                    content=None,
                    sha256=ref.sha256,
                    size=ref.size,
                    verified=False,
                    snapshot_id=snap_id,
                    export_id=exp_id,
                    export_format=exp_fmt,
                    skipped_reason="skip_artifacts" if skip_artifacts else "no_blob_reader",
                )
            )
        else:
            raw_bytes = blob_reader.read_verified(
                ref, generation=generations.get(str(ref.artifact_id))
            )
            outputs.append(
                ExtractedOutputFile(
                    filename=filename,
                    kind="report_export",
                    mime_type=ref.mime_type,
                    content=raw_bytes,
                    sha256=ref.sha256,
                    size=ref.size,
                    verified=True,
                    snapshot_id=snap_id,
                    export_id=exp_id,
                    export_format=exp_fmt,
                )
            )

    return outputs


def _select_latest_snapshot(
    session: Mapping[str, Any], snapshots: Sequence[dict[str, Any]]
) -> dict[str, Any] | None:
    if not snapshots:
        return None
    current_id = session.get("current_report_snapshot_id")
    if current_id:
        for snap in snapshots:
            if str(snap.get("snapshot_id")) == str(current_id):
                return snap
    return max(
        snapshots,
        key=lambda item: (int(item.get("report_version") or 0), str(item.get("created_at") or "")),
    )


def _render_stitched_markdown(
    session: Mapping[str, Any],
    drafter: str,
    collections: Mapping[str, list[dict[str, Any]]],
) -> str:
    units = list(collections.get("units", []))
    if not units:
        return ""
    revs_by_id = {
        str(rev["revision_id"]): rev
        for rev in collections.get("revisions", [])
        if rev.get("revision_id")
    }
    units.sort(
        key=lambda u: (
            int(u.get("document_position") or 0),
            int(u.get("drafting_position") or 0),
            str(u.get("unit_id") or ""),
        )
    )
    title = str(session.get("report_title") or f"{drafter} — {_scope_label(session)}")
    lines: list[str] = [
        f"# {title}",
        "",
        f"- **Drafter:** `{drafter}`",
        f"- **Session ID:** `{session.get('session_id')}`",
        f"- **Scope:** {_scope_label(session)}",
        f"- **Period:** {_period_label(session)}",
        f"- **Status:** `{session.get('status')}`",
        "",
    ]
    found_any_text = False
    for unit in units:
        confirmed_id = unit.get("confirmed_revision_id")
        working_id = unit.get("working_revision_id")
        chosen_id = str(confirmed_id or working_id or "")
        rev = revs_by_id.get(chosen_id) if chosen_id else None
        heading = str(unit.get("title") or unit.get("section_id") or unit.get("kind") or "Section")
        state_note = (
            "confirmed"
            if confirmed_id and chosen_id == str(confirmed_id)
            else "working (unconfirmed)"
            if working_id
            else "missing"
        )
        lines.append(f"## {heading}")
        lines.append(f"<!-- unit_id={unit.get('unit_id')} kind={unit.get('kind')} state={state_note} -->")
        lines.append("")
        if rev is not None:
            body = str(
                rev.get("markdown")
                or rev.get("markdown_projection")
                or rev.get("plain_text")
                or ""
            ).strip()
            if body:
                found_any_text = True
                lines.append(body)
                lines.append("")
        else:
            lines.append("_(No drafted revision available for this unit.)_")
            lines.append("")
    return "\n".join(lines).rstrip() + "\n" if found_any_text else ""


def _build_session_summary(
    *,
    session: Mapping[str, Any],
    drafter: str,
    collections: Mapping[str, list[dict[str, Any]]],
    calls: Sequence[CallMetrics],
    outputs: Sequence[ExtractedOutputFile],
    rate_cards: Mapping[str, ModelRateCard],
) -> dict[str, Any]:
    known_in = [c.input_tokens for c in calls if c.input_tokens is not None]
    known_out = [c.output_tokens for c in calls if c.output_tokens is not None]
    known_lat = [c.latency_ms for c in calls if c.latency_ms is not None]

    billable_calls = [
        c for c in calls if c.input_tokens is not None or c.output_tokens is not None
    ]
    succeeded_statuses = {"succeeded", "validated"}
    succeeded_calls = [c for c in calls if c.status in succeeded_statuses]
    failed_or_retry_billable = [
        c
        for c in billable_calls
        if c.status not in succeeded_statuses or (c.attempt is not None and c.attempt > 1)
    ]
    unknown_usage_calls = [
        c for c in calls if c.input_tokens is None or c.output_tokens is None
    ]

    priced_calls = [c for c in calls if c.pricing_status == "priced"]
    unpriced_calls = [c for c in calls if c.pricing_status == "unpriced_model"]
    unpriced_models = sorted({c.model_id for c in unpriced_calls if c.model_id})
    models_used = sorted({c.model_id for c in calls if c.model_id})

    in_cost_sum = round(sum(c.input_cost_usd or 0.0 for c in priced_calls), 6)
    out_cost_sum = round(sum(c.output_cost_usd or 0.0 for c in priced_calls), 6)
    total_cost_sum = round(sum(c.estimated_cost_usd or 0.0 for c in priced_calls), 6)

    by_group: dict[str, dict[str, Any]] = {}
    grouped: dict[str, list[CallMetrics]] = defaultdict(list)
    for call in calls:
        group_key = call.target_kind or call.collection
        grouped[group_key].append(call)
    for key, group_calls in sorted(grouped.items()):
        g_in = [c.input_tokens for c in group_calls if c.input_tokens is not None]
        g_out = [c.output_tokens for c in group_calls if c.output_tokens is not None]
        g_priced = [c for c in group_calls if c.pricing_status == "priced"]
        by_group[key] = {
            "calls": len(group_calls),
            "input_tokens": sum(g_in),
            "output_tokens": sum(g_out),
            "max_input_tokens": max(g_in) if g_in else None,
            "max_output_tokens": max(g_out) if g_out else None,
            "estimated_cost_usd": (
                round(sum(c.estimated_cost_usd or 0.0 for c in g_priced), 6)
                if g_priced
                else None
            ),
        }

    caveats = [
        "output_tokens includes internal reasoning/thinking tokens when reported by the provider, matching billed output tokens.",
        "Implicit context caching discounts are not subtracted (uncached upper-bound estimate; clean baseline for cross-cloud cost projection).",
    ]
    if unknown_usage_calls:
        caveats.append(
            f"{len(unknown_usage_calls)} call(s) lacked token usage metadata; totals and cost are a lower bound."
        )
    if any(c.model_id_source == "default_override" for c in calls):
        caveats.append(
            "One or more calls did not store model_id on the call record (e.g., Seasonal Outlook model_calls) and used the configured default model."
        )
    if unpriced_models:
        caveats.append(
            f"No rate card found for model(s): {', '.join(unpriced_models)}. Provide --pricing-json to price them."
        )

    used_rate_cards = {
        mid: {
            "model_id": rate_cards[mid].model_id,
            "notes": rate_cards[mid].notes,
            "tiers": [asdict(tier) for tier in rate_cards[mid].tiers],
        }
        for mid in models_used
        if mid in rate_cards
    }

    units = collections.get("units", [])
    confirmed_units = sum(1 for u in units if u.get("confirmed_revision_id"))

    return {
        "format": "vam-run-metrics-session-v1",
        "drafter": drafter,
        "session": {
            "session_id": str(session.get("session_id")),
            "status": str(session.get("status") or ""),
            "report_title": session.get("report_title"),
            "scope_label": _scope_label(session),
            "period_label": _period_label(session),
            "language": session.get("language"),
            "created_at": session.get("created_at"),
            "updated_at": session.get("updated_at"),
            "unit_count": len(units),
            "confirmed_unit_count": confirmed_units,
            "current_report_snapshot_id": session.get("current_report_snapshot_id"),
        },
        "models_used": models_used,
        "call_counts": {
            "total_calls": len(calls),
            "billable_calls": len(billable_calls),
            "succeeded_calls": len(succeeded_calls),
            "failed_or_retry_billable_calls": len(failed_or_retry_billable),
            "unknown_usage_calls": len(unknown_usage_calls),
        },
        "tokens": {
            "total_input_tokens": sum(known_in),
            "total_output_tokens": sum(known_out),
            "total_tokens": sum(known_in) + sum(known_out),
            "total_cached_input_tokens": sum(
                c.cached_input_tokens for c in calls if c.cached_input_tokens is not None
            ),
            "total_reasoning_tokens": sum(
                c.reasoning_tokens for c in calls if c.reasoning_tokens is not None
            ),
        },
        "sizing": {
            "min_call_input_tokens": min(known_in) if known_in else None,
            "avg_call_input_tokens": round(sum(known_in) / len(known_in), 1) if known_in else None,
            "max_call_input_tokens": max(known_in) if known_in else None,
            "min_call_output_tokens": min(known_out) if known_out else None,
            "avg_call_output_tokens": (
                round(sum(known_out) / len(known_out), 1) if known_out else None
            ),
            "max_call_output_tokens": max(known_out) if known_out else None,
            "calls_over_200k_input": sum(1 for c in calls if c.over_200k_input),
            "total_latency_ms": sum(known_lat),
            "max_call_latency_ms": max(known_lat) if known_lat else None,
            "by_stage_or_kind": by_group,
        },
        "cost": {
            "currency": "USD",
            "estimated_input_cost_usd": in_cost_sum if priced_calls else None,
            "estimated_output_cost_usd": out_cost_sum if priced_calls else None,
            "estimated_total_cost_usd": total_cost_sum if priced_calls else None,
            "priced_calls": len(priced_calls),
            "unpriced_calls": len(unpriced_calls),
            "unpriced_models": unpriced_models,
            "rate_cards_used": used_rate_cards,
        },
        "outputs": [
            {
                "filename": out.filename,
                "kind": out.kind,
                "mime_type": out.mime_type,
                "size": out.size,
                "sha256": out.sha256,
                "verified": out.verified,
                "snapshot_id": out.snapshot_id,
                "export_id": out.export_id,
                "export_format": out.export_format,
                "skipped_reason": out.skipped_reason,
            }
            for out in outputs
        ],
        "caveats": caveats,
    }


def _scope_label(session: Mapping[str, Any]) -> str:
    return str(session.get("region_label") or session.get("country") or session.get("region_id") or "")


def _period_label(session: Mapping[str, Any]) -> str:
    if session.get("time_period"):
        return str(session["time_period"])
    if session.get("report_date"):
        return str(session["report_date"])
    if session.get("report_month"):
        return str(session["report_month"])
    period = session.get("assessment_period")
    if isinstance(period, dict) and period.get("start") and period.get("end"):
        return f"{period['start']}..{period['end']}"
    return ""


def _sanitize_filename(name: str) -> str:
    base = Path(name).name or "output.bin"
    cleaned = _SAFE_FILENAME_RE.sub("_", base).strip("._")
    return cleaned or "output.bin"


def _dedupe_filename(name: str, used: set[str]) -> str:
    if name not in used:
        used.add(name)
        return name
    stem = Path(name).stem
    suffix = Path(name).suffix
    idx = 2
    while f"{stem}_{idx}{suffix}" in used:
        idx += 1
    candidate = f"{stem}_{idx}{suffix}"
    used.add(candidate)
    return candidate
