"""GCP / Vertex AI read-only CLI collector for VAM drafter runs and cost estimates.

Supports collecting outputs, per-call token usage, and Vertex AI Gemini cost estimates
across all three drafters (`mfi`, `market_bulletin`, `seasonal_outlook`) from either:
  - Cloud SQL PostgreSQL + GCS (`--source gcp`), or
  - Local SQLite + filesystem blobs (`--source local`).

Usage examples:
  python -m app.shared.infrastructure.gcp.collect_runs list --source local --data-dir .local
  python -m app.shared.infrastructure.gcp.collect_runs collect --source local --data-dir .local --all-completed --latest 3 --output ./gemini-baseline
  python -m app.shared.infrastructure.gcp.collect_runs list --source gcp --drafter mfi --dsn "$MFI_POSTGRES_DSN" --schema mfi_dedicated
  python -m app.shared.infrastructure.gcp.collect_runs collect --source gcp --drafter seasonal_outlook --dsn "$SO_POSTGRES_DSN" --schema so_dedicated --gcs-bucket "$SO_ARTIFACT_BUCKET" --gcs-prefix "$SO_ARTIFACT_PREFIX" --latest 3 --output ./gemini-baseline
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote
from uuid import NAMESPACE_URL, uuid5

import httpx

from app.shared.infrastructure.run_metrics import (
    DRAFTER_ARTIFACT_ID_PREFIX,
    DRAFTER_MARKET_BULLETIN,
    DRAFTER_MFI,
    DRAFTER_SEASONAL_OUTLOOK,
    SUPPORTED_DRAFTERS,
    BlobReader,
    CollectedSession,
    LocalBlobReader,
    ModelRateCard,
    PostgresSessionStore,
    SessionPreview,
    SessionStore,
    SQLiteSessionStore,
    TokenPriceTier,
    collect_session,
    list_session_previews,
    load_rate_cards_json,
    write_collection_bundle,
)
from app.shared.persistence.ports import StorageError
from app.shared.types import ArtifactRef

DEFAULT_VERTEX_MODEL = "gemini-3.1-pro-preview"

# Vertex AI standard pay-as-you-go pricing for the current configured Gemini model.
# Output rates apply to both visible candidates and internal thinking tokens.
# Pricing tier is determined per request by total prompt input tokens (<=200k vs >200k).
VERTEX_DEFAULT_RATE_CARDS: dict[str, ModelRateCard] = {
    "gemini-3.1-pro-preview": ModelRateCard(
        model_id="gemini-3.1-pro-preview",
        tiers=(
            TokenPriceTier(
                max_input_tokens=200_000,
                input_usd_per_1m=2.00,
                output_usd_per_1m=12.00,
                cached_input_usd_per_1m=0.20,
            ),
            TokenPriceTier(
                max_input_tokens=None,
                input_usd_per_1m=4.00,
                output_usd_per_1m=18.00,
                cached_input_usd_per_1m=0.40,
            ),
        ),
        notes=(
            "Vertex AI pay-as-you-go pricing for gemini-3.1-pro-preview "
            "(<=200k input: $2/$12 per 1M; >200k input: $4/$18 per 1M; "
            "output includes thinking tokens)."
        ),
    ),
}

_DRAFTER_ENV_PREFIX: dict[str, str] = {
    DRAFTER_MFI: "MFI",
    DRAFTER_MARKET_BULLETIN: "MB",
    DRAFTER_SEASONAL_OUTLOOK: "SO",
}

_DRAFTER_DEFAULT_SCHEMA: dict[str, str] = {
    DRAFTER_MFI: "mfi_dedicated",
    DRAFTER_MARKET_BULLETIN: "mb_dedicated",
    DRAFTER_SEASONAL_OUTLOOK: "so_dedicated",
}

_DRAFTER_LOCAL_SUBDIR: dict[str, str] = {
    DRAFTER_MFI: "",
    DRAFTER_MARKET_BULLETIN: "market_bulletin",
    DRAFTER_SEASONAL_OUTLOOK: "seasonal_outlook",
}

_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]$")
_PREFIX_RE = re.compile(r"^[a-zA-Z0-9._/-]*$")
_GCS_READ_ONLY_SCOPE = "https://www.googleapis.com/auth/devstorage.read_only"
_MAX_BLOB_BYTES = 64 * 1024 * 1024


class ADCTokenProvider:
    """Thread-safe Application Default Credentials OAuth2 bearer token provider (read-only GCS)."""

    def __init__(self, *, scopes: Sequence[str] = (_GCS_READ_ONLY_SCOPE,)) -> None:
        self._scopes = tuple(scopes)
        self._lock = threading.Lock()
        self._creds: Any = None
        self._request: Any = None

    def __call__(self) -> str:
        with self._lock:
            if self._creds is None:
                import google.auth
                from google.auth.transport.requests import Request

                creds, _project = google.auth.default(scopes=list(self._scopes))
                self._creds = creds
                self._request = Request()
            if not self._creds.valid or not self._creds.token:
                self._creds.refresh(self._request)
            token = self._creds.token
            if not isinstance(token, str) or not token:
                raise StorageError("Failed to obtain Google Cloud access token via ADC")
            return token


class GCSReadOnlyBlobReader:
    """Read-only verified GCS object reader using the GCS JSON API v1 over httpx."""

    def __init__(
        self,
        bucket: str,
        prefix: str,
        token_provider: Callable[[], str],
        *,
        id_prefix: str = "mfi",
        verify_id_prefix: bool = True,
        client: httpx.Client | None = None,
        timeout_seconds: float = 30.0,
    ) -> None:
        if not _BUCKET_RE.fullmatch(bucket):
            raise ValueError(f"Invalid GCS bucket name: {bucket!r}")
        cleaned_prefix = prefix.strip("/")
        if cleaned_prefix and (
            not _PREFIX_RE.fullmatch(cleaned_prefix) or ".." in cleaned_prefix.split("/")
        ):
            raise ValueError(f"Invalid GCS object prefix: {prefix!r}")
        if not callable(token_provider):
            raise TypeError("token_provider must be callable")
        self.bucket = bucket
        self.prefix = cleaned_prefix
        self.token_provider = token_provider
        self.id_prefix = id_prefix
        self.verify_id_prefix = verify_id_prefix
        self._owns_client = client is None
        self.client = client or httpx.Client(
            timeout=timeout_seconds,
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=4),
            follow_redirects=False,
        )
        self.closed = False

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": "Bearer " + self.token_provider(),
            "Accept-Encoding": "identity",
        }

    def _object_name(self, artifact_id: str) -> str:
        if self.prefix:
            return f"{self.prefix}/{artifact_id}.blob"
        return f"{artifact_id}.blob"

    def _validate_ref(self, ref: ArtifactRef) -> None:
        if self.verify_id_prefix:
            expected_id = uuid5(NAMESPACE_URL, f"{self.id_prefix}:sha256:" + ref.sha256)
            if ref.artifact_id != expected_id:
                raise StorageError("Artifact identity/hash mismatch")
        if not 0 <= ref.size <= _MAX_BLOB_BYTES:
            raise StorageError("Artifact size exceeds verification limit")

    def read_verified(self, ref: ArtifactRef, *, generation: str | None = None) -> bytes:
        self._validate_ref(ref)
        quoted = quote(self._object_name(str(ref.artifact_id)), safe="")
        url = f"https://storage.googleapis.com/storage/v1/b/{self.bucket}/o/{quoted}"
        try:
            meta = self.client.get(url, headers=self._headers())
            if meta.status_code != 200:
                raise StorageError(
                    f"Referenced GCS artifact is missing or unreadable (HTTP {meta.status_code})"
                )
            info = meta.json()
            actual_gen = str(info["generation"])
            if int(info["size"]) != ref.size:
                raise StorageError("GCS artifact size mismatch")
            if generation is not None and actual_gen != str(generation):
                raise StorageError("GCS artifact generation mismatch")
            with self.client.stream(
                "GET",
                url,
                headers=self._headers(),
                params={"alt": "media", "ifGenerationMatch": actual_gen},
            ) as response:
                if response.status_code != 200:
                    raise StorageError(
                        f"GCS artifact download failed (HTTP {response.status_code})"
                    )
                buf = bytearray()
                for chunk in response.iter_bytes(chunk_size=65536):
                    buf.extend(chunk)
                    if len(buf) > ref.size:
                        raise StorageError("GCS artifact exceeds declared size")
            content = bytes(buf)
        except StorageError:
            raise
        except (httpx.HTTPError, KeyError, ValueError) as exc:
            raise StorageError("GCS verified read failed") from exc

        if len(content) != ref.size or hashlib.sha256(content).hexdigest() != ref.sha256:
            raise StorageError("Referenced GCS artifact failed SHA-256 verification")
        return content

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            if self._owns_client:
                self.client.close()


@dataclass(frozen=True)
class TargetHandle:
    """Resolved drafter storage target (local SQLite or GCP Cloud SQL + GCS)."""

    drafter: str
    store: SessionStore
    blob_reader: BlobReader | None

    def close(self) -> None:
        try:
            self.store.close()
        finally:
            if self.blob_reader is not None:
                self.blob_reader.close()


def _resolve_local_targets(
    data_dir: Path,
    drafter: str,
    *,
    skip_artifacts: bool = False,
    artifact_id_prefix: str | None = None,
) -> list[TargetHandle]:
    root = data_dir.resolve()
    targets: list[TargetHandle] = []

    if drafter != "all":
        candidates = [root]
        sub = _DRAFTER_LOCAL_SUBDIR[drafter]
        if sub:
            candidates.append(root / sub)
        chosen: Path | None = None
        for candidate in candidates:
            if (candidate / "domain.sqlite").is_file():
                chosen = candidate
                break
        if chosen is None:
            raise FileNotFoundError(
                f"No domain.sqlite found for drafter={drafter!r} under {root}"
            )
        store = SQLiteSessionStore(chosen / "domain.sqlite")
        id_prefix = artifact_id_prefix or DRAFTER_ARTIFACT_ID_PREFIX[drafter]
        artifacts_dir = chosen / "artifacts"
        reader: BlobReader | None = (
            None
            if skip_artifacts or not artifacts_dir.is_dir()
            else LocalBlobReader(artifacts_dir, id_prefix=id_prefix)
        )
        return [TargetHandle(drafter=drafter, store=store, blob_reader=reader)]

    # Auto-discover all available drafters under LOCAL_DATA_DIR.
    for candidate_drafter in SUPPORTED_DRAFTERS:
        sub = _DRAFTER_LOCAL_SUBDIR[candidate_drafter]
        target_dir = root / sub if sub else root
        db_file = target_dir / "domain.sqlite"
        if not db_file.is_file():
            continue
        store = SQLiteSessionStore(db_file)
        id_prefix = artifact_id_prefix or DRAFTER_ARTIFACT_ID_PREFIX[candidate_drafter]
        artifacts_dir = target_dir / "artifacts"
        reader = (
            None
            if skip_artifacts or not artifacts_dir.is_dir()
            else LocalBlobReader(artifacts_dir, id_prefix=id_prefix)
        )
        targets.append(
            TargetHandle(drafter=candidate_drafter, store=store, blob_reader=reader)
        )

    if not targets:
        raise FileNotFoundError(f"No domain.sqlite files found under {root}")
    return targets


def _resolve_gcp_targets(
    *,
    drafter: str,
    dsn: str | None,
    schema: str | None,
    gcs_bucket: str | None,
    gcs_prefix: str | None,
    skip_artifacts: bool,
    access_token: str | None,
    artifact_id_prefix: str | None,
    timeout_seconds: int,
    env: Mapping[str, str],
) -> list[TargetHandle]:
    selected_drafters = list(SUPPORTED_DRAFTERS) if drafter == "all" else [drafter]
    token_provider: Callable[[], str] = (
        (lambda: access_token) if access_token else ADCTokenProvider()
    )
    targets: list[TargetHandle] = []

    for item_drafter in selected_drafters:
        prefix = _DRAFTER_ENV_PREFIX[item_drafter]
        resolved_dsn = (
            dsn if drafter != "all" and dsn else env.get(f"{prefix}_POSTGRES_DSN", "").strip()
        )
        if not resolved_dsn:
            if drafter == "all":
                continue
            raise ValueError(
                f"PostgreSQL DSN required for {item_drafter}: pass --dsn or set {prefix}_POSTGRES_DSN"
            )
        resolved_schema = (
            schema
            if drafter != "all" and schema
            else env.get(f"{prefix}_POSTGRES_SCHEMA", "").strip()
            or _DRAFTER_DEFAULT_SCHEMA[item_drafter]
        )
        store = PostgresSessionStore(
            resolved_dsn, resolved_schema, timeout_seconds=timeout_seconds
        )
        reader: BlobReader | None = None
        if not skip_artifacts:
            resolved_bucket = (
                gcs_bucket
                if drafter != "all" and gcs_bucket
                else env.get(f"{prefix}_ARTIFACT_BUCKET", "").strip()
            )
            resolved_prefix = (
                gcs_prefix
                if drafter != "all" and gcs_prefix is not None
                else env.get(f"{prefix}_ARTIFACT_PREFIX", "").strip()
            )
            if resolved_bucket:
                id_prefix = artifact_id_prefix or DRAFTER_ARTIFACT_ID_PREFIX[item_drafter]
                reader = GCSReadOnlyBlobReader(
                    resolved_bucket,
                    resolved_prefix,
                    token_provider,
                    id_prefix=id_prefix,
                    timeout_seconds=float(timeout_seconds),
                )
        targets.append(TargetHandle(drafter=item_drafter, store=store, blob_reader=reader))

    if not targets:
        raise ValueError(
            "No GCP targets configured. Pass --drafter <name> --dsn ... or set "
            "MFI_POSTGRES_DSN / MB_POSTGRES_DSN / SO_POSTGRES_DSN."
        )
    return targets


def _merge_rate_cards(pricing_json: Path | None) -> dict[str, ModelRateCard]:
    cards = dict(VERTEX_DEFAULT_RATE_CARDS)
    if pricing_json is not None:
        cards.update(load_rate_cards_json(pricing_json))
    return cards


def _filter_previews(
    previews: Sequence[SessionPreview],
    *,
    session_ids: Sequence[str],
    all_completed: bool,
    status_filter: str | None,
    latest: int | None,
) -> list[SessionPreview]:
    if session_ids:
        wanted = set(session_ids)
        return [p for p in previews if p.session_id in wanted]

    filtered = list(previews)
    if status_filter:
        filtered = [p for p in filtered if p.status == status_filter]
    elif all_completed:
        filtered = [
            p
            for p in filtered
            if p.status in {"completed", "review_complete", "queue_complete"}
            or p.export_count > 0
            or p.has_snapshot
        ]
    if latest is not None:
        filtered = filtered[: max(0, latest)]
    return filtered


def _print_preview_table(previews: Sequence[SessionPreview]) -> None:
    if not previews:
        print("No sessions found.")
        return
    headers = (
        "DRAFTER",
        "SESSION_ID",
        "STATUS",
        "SCOPE",
        "PERIOD",
        "CALLS",
        "IN_TOKENS",
        "OUT_TOKENS",
        "EXPORTS",
    )
    rows = [
        (
            p.drafter,
            p.session_id,
            p.status,
            p.scope_label[:28],
            p.period_label[:23],
            str(p.call_count),
            f"{p.total_input_tokens:,}",
            f"{p.total_output_tokens:,}",
            str(p.export_count),
        )
        for p in previews
    ]
    widths = [
        max(len(headers[i]), *(len(r[i]) for r in rows)) for i in range(len(headers))
    ]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*headers))
    print("  ".join("-" * w for w in widths))
    for row in rows:
        print(fmt.format(*row))


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.shared.infrastructure.gcp.collect_runs",
        description=(
            "Read-only collector for VAM drafter outputs, per-call Gemini token counts, "
            "and Vertex AI cost estimates (GCP Cloud SQL/GCS or local SQLite)."
        ),
    )
    sub = parser.add_subparsers(dest="command", required=True)

    def add_common(p: argparse.ArgumentParser) -> None:
        p.add_argument(
            "--source",
            choices=("local", "gcp"),
            required=True,
            help="Storage source: 'local' (SQLite + filesystem) or 'gcp' (Cloud SQL + GCS).",
        )
        p.add_argument(
            "--drafter",
            choices=("all", *SUPPORTED_DRAFTERS),
            default="all",
            help="Target drafter (default: all).",
        )
        p.add_argument(
            "--data-dir",
            type=Path,
            default=Path(".local"),
            help="Local data root (LOCAL_DATA_DIR or a specific drafter folder) for --source local.",
        )
        p.add_argument("--dsn", default=None, help="PostgreSQL DSN (or use <PREFIX>_POSTGRES_DSN).")
        p.add_argument(
            "--schema",
            default=None,
            help="PostgreSQL schema (or use <PREFIX>_POSTGRES_SCHEMA).",
        )
        p.add_argument(
            "--gcs-bucket",
            default=None,
            help="GCS artifact bucket (or use <PREFIX>_ARTIFACT_BUCKET).",
        )
        p.add_argument(
            "--gcs-prefix",
            default=None,
            help="GCS artifact prefix (or use <PREFIX>_ARTIFACT_PREFIX).",
        )
        p.add_argument(
            "--access-token",
            default=None,
            help="Optional explicit OAuth2 bearer token for GCS (defaults to Google ADC).",
        )
        p.add_argument(
            "--artifact-id-prefix",
            default=None,
            help="Override ArtifactStore id_prefix (defaults: mfi / mb / so).",
        )
        p.add_argument(
            "--timeout-seconds",
            type=int,
            default=30,
            help="Database/HTTP read timeout in seconds (default: 30).",
        )

    list_parser = sub.add_parser("list", help="List available sessions and token totals.")
    add_common(list_parser)
    list_parser.add_argument("--json", action="store_true", help="Emit JSON output.")

    collect_parser = sub.add_parser(
        "collect",
        help="Export final outputs, per-call token CSVs, and Vertex AI cost estimates.",
    )
    add_common(collect_parser)
    collect_parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Destination directory for the benchmark bundle.",
    )
    collect_parser.add_argument(
        "--session-id",
        action="append",
        default=[],
        help="Specific session UUID to collect (repeatable).",
    )
    collect_parser.add_argument(
        "--all-completed",
        action="store_true",
        help="Collect all completed/exported sessions (can combine with --latest N).",
    )
    collect_parser.add_argument(
        "--status",
        default=None,
        help="Filter sessions by exact status string (e.g. completed, review_complete).",
    )
    collect_parser.add_argument(
        "--latest",
        type=int,
        default=None,
        help="Limit to the N most recent matching sessions per drafter.",
    )
    collect_parser.add_argument(
        "--skip-artifacts",
        action="store_true",
        help="Skip downloading binary exports/snapshots from GCS/filesystem (DB metadata + stitched markdown only).",
    )
    collect_parser.add_argument(
        "--default-model",
        default=DEFAULT_VERTEX_MODEL,
        help=f"Fallback model ID when a call record omits model_id (default: {DEFAULT_VERTEX_MODEL}).",
    )
    collect_parser.add_argument(
        "--seasonal-model",
        default=None,
        help=f"Model ID override for Seasonal Outlook calls (default: --default-model / {DEFAULT_VERTEX_MODEL}).",
    )
    collect_parser.add_argument(
        "--pricing-json",
        type=Path,
        default=None,
        help="Optional JSON file defining custom or additional model rate cards.",
    )
    collect_parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Overwrite existing per-session bundle directories.",
    )
    return parser


def run_cli(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    effective_env = env if env is not None else os.environ

    skip_artifacts = bool(getattr(args, "skip_artifacts", args.command == "list"))
    if args.source == "local":
        targets = _resolve_local_targets(
            args.data_dir,
            args.drafter,
            skip_artifacts=skip_artifacts,
            artifact_id_prefix=args.artifact_id_prefix,
        )
    else:
        targets = _resolve_gcp_targets(
            drafter=args.drafter,
            dsn=args.dsn,
            schema=args.schema,
            gcs_bucket=args.gcs_bucket,
            gcs_prefix=args.gcs_prefix,
            skip_artifacts=skip_artifacts,
            access_token=args.access_token or effective_env.get("GCS_ACCESS_TOKEN") or None,
            artifact_id_prefix=args.artifact_id_prefix,
            timeout_seconds=args.timeout_seconds,
            env=effective_env,
        )

    try:
        if args.command == "list":
            all_previews: list[SessionPreview] = []
            for target in targets:
                all_previews.extend(
                    list_session_previews(target.store, drafter_override=target.drafter)
                )
            if args.json:
                print(
                    json.dumps(
                        [asdict(p) for p in all_previews], indent=2, ensure_ascii=False
                    )
                )
            else:
                _print_preview_table(all_previews)
            return 0

        if not (args.session_id or args.all_completed or args.status or args.latest is not None):
            parser.error(
                "Specify at least one selector: --session-id, --all-completed, --status, or --latest N."
            )

        rate_cards = _merge_rate_cards(args.pricing_json)
        seasonal_model = args.seasonal_model or args.default_model
        collected: list[CollectedSession] = []
        started = time.monotonic()

        for target in targets:
            previews = list_session_previews(target.store, drafter_override=target.drafter)
            selected = _filter_previews(
                previews,
                session_ids=args.session_id,
                all_completed=args.all_completed,
                status_filter=args.status,
                latest=args.latest,
            )
            default_model = (
                seasonal_model if target.drafter == DRAFTER_SEASONAL_OUTLOOK else args.default_model
            )
            for preview in selected:
                collected.append(
                    collect_session(
                        target.store,
                        preview.session_id,
                        rate_cards=rate_cards,
                        blob_reader=target.blob_reader,
                        drafter_override=target.drafter,
                        default_model=default_model,
                        skip_artifacts=args.skip_artifacts,
                    )
                )

        if not collected:
            print("No matching sessions found to collect.", file=sys.stderr)
            return 1

        index_payload = write_collection_bundle(
            collected,
            args.output,
            overwrite=args.overwrite,
        )
        elapsed_s = round(time.monotonic() - started, 2)
        print(
            f"Collected {index_payload['run_count']} session(s) into {args.output.resolve()} "
            f"in {elapsed_s}s."
        )
        for drafter_name, stats in index_payload["by_drafter"].items():
            cost_str = (
                f"${stats['estimated_total_cost_usd']:.4f}"
                if stats["estimated_total_cost_usd"] is not None
                else "unpriced"
            )
            print(
                f"  - {drafter_name}: {stats['runs']} run(s), "
                f"{stats['total_calls']} calls, "
                f"{stats['total_input_tokens']:,} in / {stats['total_output_tokens']:,} out tokens, "
                f"est. {cost_str}"
            )
        return 0
    finally:
        for target in targets:
            target.close()


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
