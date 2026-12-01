"""Live outputs of a report run: previews shown while it runs (tables of numerical rows and sanitized source metadata).

Quantitative table downloads are registered as run artifacts (report_runs.add_run_artifact).
Externally retrieved context documents NEVER register text/JSON download artifacts or emit text excerpts.
"""
from __future__ import annotations

import csv
import io
import json
import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Sequence

from .report_runs import add_run_artifact

_MAX_PREVIEW_ROWS = 50
_MAX_PREVIEW_COLUMNS = 12
_PUBLIC_DOCUMENT_KEYS = (
    "source_id",
    "label",
    "provider",
    "title",
    "source",
    "published_date",
    "url",
)


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def build_preview_table(
    rows: Sequence[Dict[str, Any]],
    *,
    max_rows: int = _MAX_PREVIEW_ROWS,
    max_columns: int = _MAX_PREVIEW_COLUMNS,
) -> Dict[str, Any]:
    ordered_columns: List[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        for key in row.keys():
            key_str = str(key)
            if key_str not in ordered_columns:
                ordered_columns.append(key_str)
    columns = ordered_columns[:max_columns]

    rows_preview: List[Dict[str, Any]] = []
    for row in list(rows)[:max_rows]:
        if not isinstance(row, dict):
            continue
        rows_preview.append({column: _json_safe(row.get(column)) for column in columns})

    return {
        "columns": columns,
        "rows_preview": rows_preview,
        "count": len(list(rows)),
    }


def build_table_live_output(
    *,
    title: str,
    summary: str,
    rows: Sequence[Dict[str, Any]],
    download_artifacts: Sequence[Dict[str, Any]],
    status: str = "completed",
) -> Dict[str, Any]:
    """A preview of table rows (the first rows and columns) with the downloads of all of them."""
    preview = build_preview_table(rows)
    return {
        "kind": "table",
        "status": status,
        "title": title,
        "summary": summary,
        "count": preview["count"],
        "columns": preview["columns"],
        "rows_preview": preview["rows_preview"],
        "download_artifacts": list(download_artifacts),
        "updated_at": utc_timestamp(),
    }


def build_document_live_output(
    *,
    title: str,
    summary: str,
    documents: Sequence[Dict[str, Any]],
    status: str = "completed",
) -> Dict[str, Any]:
    return {
        "kind": "documents",
        "status": status,
        "title": title,
        "summary": summary,
        "count": len(list(documents)),
        "documents": list(documents),
        "updated_at": utc_timestamp(),
    }


def build_public_document_items(
    documents: Sequence[Mapping[str, Any]],
) -> List[Dict[str, Any]]:
    """Strip any non-public fields so live document previews expose only allowed metadata."""
    items: List[Dict[str, Any]] = []
    for document in documents:
        if not isinstance(document, Mapping):
            continue
        items.append({key: document.get(key) for key in _PUBLIC_DOCUMENT_KEYS})
    return items


def create_table_artifacts(
    *,
    run_id: str,
    service_slug: str,
    label_prefix: str,
    file_stem: str,
    rows: Sequence[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    """The rows as the run's JSON and CSV downloads."""
    json_bytes = json.dumps(_json_safe(list(rows)), ensure_ascii=False, indent=2).encode("utf-8")
    csv_bytes = rows_to_csv_bytes(rows)
    return [
        _register_artifact(
            run_id=run_id,
            service_slug=service_slug,
            label=f"{label_prefix} JSON",
            mime_type="application/json",
            file_name=f"{safe_file_stem(file_stem)}.json",
            content=json_bytes,
        ),
        _register_artifact(
            run_id=run_id,
            service_slug=service_slug,
            label=f"{label_prefix} CSV",
            mime_type="text/csv",
            file_name=f"{safe_file_stem(file_stem)}.csv",
            content=csv_bytes,
        ),
    ]


def rows_to_csv_bytes(rows: Sequence[Dict[str, Any]]) -> bytes:
    output = io.StringIO()
    ordered_columns: List[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        for key in row.keys():
            key_str = str(key)
            if key_str not in ordered_columns:
                ordered_columns.append(key_str)

    writer = csv.DictWriter(output, fieldnames=ordered_columns)
    writer.writeheader()
    for row in rows:
        if not isinstance(row, dict):
            continue
        writer.writerow({key: _json_safe(row.get(key)) for key in ordered_columns})
    return output.getvalue().encode("utf-8")


def safe_file_stem(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "-", str(value or "").strip())
    cleaned = cleaned.strip(".-_")
    return cleaned or "download"


def _register_artifact(
    *,
    run_id: str,
    service_slug: str,
    label: str,
    mime_type: str,
    file_name: str,
    content: bytes,
) -> Dict[str, Any]:
    artifact_id = f"artifact_{safe_file_stem(label)}_{datetime.now(timezone.utc).strftime('%H%M%S%f')}"
    download_path = f"/{service_slug}/artifacts/{run_id}/{artifact_id}"
    return add_run_artifact(
        run_id,
        artifact_id=artifact_id,
        label=label,
        mime_type=mime_type,
        file_name=file_name,
        download_path=download_path,
        content=content,
    )


def _json_safe(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=_json_default))
    except Exception:
        return str(value)


def _json_default(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (list, tuple)):
        return [_json_default(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_default(item) for key, item in value.items()}

    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        try:
            return isoformat()
        except Exception:
            pass

    try:
        import numpy as np  # type: ignore

        if isinstance(value, np.generic):
            return value.item()
    except Exception:
        pass

    return str(value)
