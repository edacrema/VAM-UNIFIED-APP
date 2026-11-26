"""Read-only, content-free trial measurements. No model/retrieval calls or approvals."""

import argparse
import json
import sqlite3
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path


def elapsed(start, end):
    return (
        round(
            (
                datetime.fromisoformat(end) - datetime.fromisoformat(start)
            ).total_seconds(),
            3,
        )
        if start and end
        else None
    )


def measurements(data, session_id):
    data = Path(data).resolve()
    collections = defaultdict(list)
    with sqlite3.connect(
        (data / "domain.sqlite").as_uri() + "?mode=ro", uri=True
    ) as db:
        for collection, value in db.execute(
            "SELECT collection,value FROM records WHERE session_id=? OR (collection='sessions' AND id=?)",
            (session_id, session_id),
        ):
            collections[collection].append(json.loads(value))
        # Immutable TextRevision records are scoped by unit_id, not a session_id column.
        unit_ids = {unit["unit_id"] for unit in collections["units"]}
        for (value,) in db.execute(
            "SELECT value FROM records WHERE collection='revisions'"
        ):
            revision = json.loads(value)
            if revision["unit_id"] in unit_ids:
                collections["revisions"].append(revision)
        schema = db.execute("PRAGMA user_version").fetchone()[0]
    if len(collections["sessions"]) != 1:
        raise ValueError("Select one existing session UUID")
    session = collections["sessions"][0]
    calls = []
    for collection in ("draft_calls", "context_calls"):
        for call in collections[collection]:
            fields = (
                "call_id",
                "operation_id",
                "unit_id",
                "batch_id",
                "status",
                "attempt",
                "retry_of",
                "template_version",
                "model_settings",
                "input_tokens",
                "output_tokens",
                "latency_ms",
                "failure_class",
                "failure_code",
                "request_fingerprint",
            )
            calls.append(
                {
                    **{key: call.get(key) for key in fields},
                    "kind": collection,
                    "wall_seconds": elapsed(
                        call.get("started_at"),
                        call.get("ended_at") or call.get("completed_at"),
                    ),
                    "request_bytes": (call.get("request") or {}).get("size"),
                }
            )
    operations = [
        {
            **{
                key: op.get(key)
                for key in (
                    "operation_id",
                    "kind",
                    "status",
                    "attempt",
                    "retry_of",
                    "unit_id",
                    "failure_class",
                    "report_snapshot_id",
                )
            },
            "wall_seconds": elapsed(op.get("started_at"), op.get("ended_at")),
        }
        for op in collections["operations"]
    ]
    # Source history includes retries: report the highest revision per provider separately.
    latest = {}
    for outcome in collections["source_outcomes"]:
        if (
            outcome["provider"] not in latest
            or outcome["revision"] > latest[outcome["provider"]]["revision"]
        ):
            latest[outcome["provider"]] = outcome
    sources = [
        {
            "provider": provider,
            "status": outcome["status"],
            "attempt": outcome["attempt"],
            "retained": len(outcome["sources"]),
            "quality_counts": dict(
                Counter(source["quality"] for source in outcome["sources"])
            ),
        }
        for provider, outcome in sorted(latest.items())
    ]
    size = {
        "domain_bytes": 0,
        "checkpoint_bytes": 0,
        "artifact_bytes": 0,
        "artifact_files": 0,
        "other_bytes": 0,
    }
    for path in data.rglob("*"):
        if not path.is_file():
            continue
        relative = path.relative_to(data)
        key = (
            "domain_bytes"
            if relative.name.startswith("domain.sqlite")
            else "checkpoint_bytes"
            if relative.parts[0] == "checkpoints"
            else "artifact_bytes"
            if relative.parts[0] == "artifacts"
            else "other_bytes"
        )
        size[key] += path.stat().st_size
        if key == "artifact_bytes":
            size["artifact_files"] += 1
    units = collections["units"]
    return {
        "format": "mfi-trial-metrics-v1",
        "session_id": session_id,
        "status": session["status"],
        "domain_schema": schema,
        "assessment": {
            "units_by_kind": dict(Counter(unit["kind"] for unit in units)),
            "input_bytes": (session.get("input") or {}).get("size"),
            "unit_count": len(units),
        },
        "sources": sources,
        "context_batches": len(collections["context_batches"]),
        "calls": calls,
        "operations": operations,
        "known_usage": {
            key: sum(call[key] for call in calls if call[key] is not None)
            for key in ("input_tokens", "output_tokens", "latency_ms")
        },
        "unknown_usage_calls": {
            key: sum(call[key] is None for call in calls)
            for key in ("input_tokens", "output_tokens", "latency_ms")
        },
        "edits": {
            "deliberate_analyst_edit_count": None,
            "working_revision_count": sum(
                revision.get("origin") == "human_edit"
                for revision in collections["revisions"]
            ),
            "rewrite_commands": sum(
                op["kind"] == "rewrite" and op["retry_of"] is None for op in operations
            ),
            "reopen_commands": sum(
                op["kind"] == "reopen" and op["retry_of"] is None for op in operations
            ),
            "confirmations": len(collections["confirmations"]),
        },
        "exports": [
            {
                "export_id": export["export_id"],
                "snapshot_id": export.get("snapshot_id"),
                "bytes": export["artifact"]["size"],
                "sha256": export["artifact"]["sha256"],
            }
            for export in collections["report_exports"]
        ],
        "storage": size,
        "human_review_seconds": None,
        "analyst_decision": "not_recorded_by_this_tool",
        "limitations": [
            "Known usage is a lower bound when any call receipt lacks usage; uncertain requests may be billable.",
            "Operation wall time excludes human review and includes local work/provider waiting. SDK latency is separate.",
            "Human-origin revisions include autosaves and confirmations; deliberate edit count and review time require the analyst trial log.",
            "Storage is entire data-root occupancy at observation; compare before/after snapshots for growth.",
            "No price estimate, SLA or semantic quality assessment is inferred.",
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_root", type=Path)
    parser.add_argument("session_id")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = measurements(args.data_root, args.session_id)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(result, output, indent=2)
        output.write("\n")
    print("Read-only metrics saved; human review and unknown usage remain explicit.")


if __name__ == "__main__":
    main()
