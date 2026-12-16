"""Session creation, preparation reads, and explicit operation retry for HITL Market Bulletin."""

from __future__ import annotations

import importlib.metadata
from typing import Any
from uuid import UUID

from app.services.market_monitor import prompt_policy
from app.services.market_monitor import schemas as s
from app.services.market_monitor.analytical_schemas import (
    ANALYSIS_VERSION,
    WORKFLOW_REVISION,
    MBAnalysisConfig,
)
from app.services.market_monitor.contracts import (
    command_hash,
    conflict,
    transition_session,
    validate_expected,
)
from app.services.market_monitor.identity import operation_uuid, session_uuid
from app.services.market_monitor.runtime import MarketBulletinRuntime
from app.services.market_monitor.source_policy import retrieval_window_for_period
from app.services.market_monitor.storage_policy import PREPARATION_NAMESPACE
from app.shared.infrastructure.operation_runtime import now
from app.shared.persistence.ports import ArtifactScope, StorageConflict, StorageError
from app.shared.persistence.records import record, require, update
from app.shared.types import ArtifactRef

CONFIGURATION_VERSION = "mb-analysis-config-v1"
PROMPT_VERSION = prompt_policy.DEFAULT_PROMPT_FAMILY
CHART_RENDERER_VERSION = "mb-charts-v1"


def new_operation(
    session: s.ReportSession,
    request_id: UUID,
    kind: s.OperationKind,
    **kwargs: Any,
) -> s.OperationRecord:
    """Create a pending operation record with deterministic `operation_uuid`."""
    return s.OperationRecord(
        operation_id=operation_uuid(session.session_id, request_id, kind),
        session_id=session.session_id,
        request_id=request_id,
        kind=kind,
        status="pending",
        attempt=1,
        expected_session_revision=session.revision,
        evidence_version_id=session.evidence_version_id,
        **kwargs,
    )


def create_session(
    deps: MarketBulletinRuntime,
    command: s.CreateSessionCommand,
) -> s.AcceptedOperation:
    """Create a Market Bulletin session from an immutable `validated_scopes` snapshot and enqueue `prepare`."""

    def accept(tx: Any) -> dict[str, Any]:
        stored_validation = require(tx, "validated_scopes", command.validated_scope_id)
        validated = s.ValidatedScopeRecord.model_validate(stored_validation)
        if validated.scope_sha256 != command.scope_sha256:
            raise StorageConflict("scope_hash_mismatch")

        preview = validated.preview
        win_start, win_end = retrieval_window_for_period(preview.time_period)
        session_id = session_uuid(command.request_id, command.validated_scope_id)
        timestamp = now()
        session = s.ReportSession(
            session_id=session_id,
            revision=0,
            created_at=timestamp,
            updated_at=timestamp,
            validated_scope_id=validated.validation_id,
            scope_sha256=validated.scope_sha256,
            country=preview.country,
            iso3=preview.iso3,
            time_period=preview.time_period,
            language=preview.resolved_language,
            locale=preview.locale,
            currency_code=preview.currency_code,
            currency_name=preview.currency_name,
            primary_basket_version_id=preview.primary_basket.basket_version_id,
            secondary_basket_included=preview.secondary_basket_included,
            secondary_basket_version_id=(
                preview.secondary_basket.basket_version_id
                if preview.secondary_basket is not None
                else None
            ),
            requested_modules=preview.requested_modules,
            eligible_modules=preview.eligible_modules,
            retrieval_period=s.AssessmentPeriod(start=win_start, end=win_end),
            scope_artifact=validated.scope_artifact,
            dataset_artifact=validated.dataset_artifact,
            report_title=command.report_title,
            configuration_version=CONFIGURATION_VERSION,
            analytical_version=ANALYSIS_VERSION,
            prompt_version=prompt_policy.default_prompt_family(),
            status=s.SessionStatus.PREPARING,
            limitations=preview.limitations,
        )
        op = new_operation(
            session,
            command.request_id,
            "prepare",
            input_artifacts=(validated.scope_artifact, validated.dataset_artifact),
        )
        session = session.model_copy(update={"active_operation_id": op.operation_id})
        preparation = s.AnalyticalPreparation(
            session_id=session_id,
            validated_scope_id=validated.validation_id,
            scope_sha256=validated.scope_sha256,
            scope_artifact=validated.scope_artifact,
            dataset_artifact=validated.dataset_artifact,
            retrieval="pending",
            context_analysis="pending",
            graph_namespace=PREPARATION_NAMESPACE,
            configuration={
                "analysis": MBAnalysisConfig().model_dump(mode="json"),
                "analysis_version": ANALYSIS_VERSION,
                "workflow_revision": WORKFLOW_REVISION,
                "chart_renderer_version": CHART_RENDERER_VERSION,
                "render_packages": {
                    pkg: importlib.metadata.version(pkg)
                    for pkg in ("matplotlib", "numpy", "pandas")
                },
            },
            diagnostics=tuple(w.message for w in preview.warnings),
        )
        tx.put("sessions", session_id, record(session))
        tx.put("preparation", session_id, record(preparation))
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session_id,
                operation_id=op.operation_id,
                session_revision=0,
            )
        )

    outcome, replayed = deps.repository.command(
        "create-session:v1",
        command.request_id,
        command_hash(command, action="create-session", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(
            records=(("validated_scopes", str(command.validated_scope_id)),)
        ),
    )
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def read_preparation(
    deps: MarketBulletinRuntime,
    session_id: UUID | str,
) -> s.AnalyticalPreparation:
    """Read and hash-verify every artifact referenced by the session's `AnalyticalPreparation`."""
    value = deps.repository.read("preparation", session_id)
    if value is None:
        raise StorageConflict("record_not_found")
    preparation = s.AnalyticalPreparation.model_validate(value)
    refs = [
        preparation.scope_artifact,
        preparation.dataset_artifact,
        preparation.profile,
        preparation.basket_definitions_table,
        preparation.figure_jobs,
        preparation.selected_units,
    ]
    refs.extend(table.artifact for table in preparation.numerical_tables)
    refs.extend(
        ref
        for fig in preparation.figures
        for ref in (fig.image, fig.input_data, fig.metadata)
    )
    for ref in refs:
        if ref is not None:
            deps.artifacts.read_verified(ref)
    if preparation.frozen_evidence_ready:
        from app.services.market_monitor.workspace import read_evidence

        read_evidence(deps, UUID(str(session_id)))
    return preparation


def retry_operation(
    deps: MarketBulletinRuntime,
    session_id: UUID,
    operation_id: UUID,
    command: s.RetryOperationCommand,
) -> s.AcceptedOperation:
    """Create a fenced retry attempt (`attempt + 1`) for a failed or uncertain operation."""

    def accept(tx: Any) -> dict[str, Any]:
        renew_export_job = False
        session = s.ReportSession.model_validate(require(tx, "sessions", session_id))
        old = s.OperationRecord.model_validate(require(tx, "operations", operation_id))
        validate_expected(command, session)

        allowed_statuses = (
            {"failed", "uncertain", "obsolete"}
            if old.kind in {"assemble", "export"}
            else {"failed", "uncertain"}
        )
        if (
            old.session_id != session.session_id
            or old.attempt != command.expected_operation_attempt
            or old.status not in allowed_statuses
            or session.active_operation_id is not None
            or (
                session.status != s.SessionStatus.FAILED
                and old.kind not in {"assemble", "export"}
            )
        ):
            conflict(
                "invalid_retry",
                "Retry requires the current failed or uncertain attempt and an idle session.",
                session,
            )

        if old.kind in {"assemble", "export"} and session.active_unit_id is not None:
            conflict(
                "review_incomplete",
                "Finish the active review before retrying report output.",
                session,
            )
        if old.kind in {"assemble", "export"}:
            if old.report_snapshot_id is None:
                conflict(
                    "invalid_retry",
                    "The saved report does not belong to this operation.",
                    session,
                )
            inputs = require(tx, "report_inputs", old.report_snapshot_id)
            if inputs.get("session_id") != str(session_id) or old.report_job_id is None:
                conflict(
                    "invalid_retry",
                    "The saved report does not belong to this operation.",
                    session,
                )
            deps.artifacts.verify_references(inputs)
            snapshot = tx.get("report_snapshots", old.report_snapshot_id)
            if snapshot is not None:
                deps.artifacts.verify_references(snapshot)
            staged = tx.get("report_export_bytes", old.report_job_id)
            if staged is not None:
                try:
                    deps.artifacts.read_verified(
                        ArtifactRef.model_validate(staged["artifact"])
                    )
                except StorageError:
                    renew_export_job = True

        if old.unit_id is not None:
            unit = s.ReviewUnit.model_validate(require(tx, "units", old.unit_id))
            if (
                unit.revision != old.expected_unit_revision
                or session.active_unit_id != old.unit_id
            ):
                conflict(
                    "stale_retry",
                    "The failed operation no longer matches the current section.",
                    session,
                    unit,
                )

        after = ""
        while True:
            page = tx.scan("operations", session_id=session_id, after=after)
            if any(o.get("retry_of") == str(old.operation_id) for o in page):
                conflict("stale_retry", "Retry the latest failed attempt.", session)
            if len(page) < 100:
                break
            after = page[-1]["operation_id"]

        if old.kind in {"prepare", "context_retry"}:
            target_status = transition_session(
                session.status,
                "retry",
                retry_target=s.SessionStatus.PREPARING,
            )
        elif old.kind == "assemble":
            target_status = s.SessionStatus.ASSEMBLING
        elif (
            old.kind in {"draft", "rewrite", "confirm", "reopen"}
            and session.evidence_version_id
            and session.active_unit_id
        ):
            target_status = transition_session(
                session.status,
                "retry",
                retry_target=s.SessionStatus.DRAFTING,
            )
        else:
            target_status = session.status

        revised = session.model_copy(
            update={
                "revision": session.revision + 1,
                "updated_at": now(),
                "status": target_status,
            }
        )
        op = new_operation(
            revised,
            command.request_id,
            old.kind,
            unit_id=old.unit_id,
            expected_unit_revision=old.expected_unit_revision,
            dependencies=old.dependencies,
            input_artifacts=old.input_artifacts,
            retry_of=old.operation_id,
            review_action_id=old.review_action_id,
        )
        op = op.model_copy(
            update={
                "attempt": old.attempt + 1,
                "report_snapshot_id": old.report_snapshot_id,
                "report_job_id": op.operation_id if renew_export_job else old.report_job_id,
            }
        )
        revised = revised.model_copy(update={"active_operation_id": op.operation_id})
        if old.kind == "context_retry":
            source_state = tx.get("source_state", session_id)
            if (
                source_state is not None
                and str(source_state.get("resume_operation_id")) == str(old.operation_id)
            ):
                update(
                    tx,
                    "source_state",
                    session_id,
                    source_state,
                    resume_operation_id=str(op.operation_id),
                )
        tx.put("sessions", session_id, record(revised), expected=session.revision)
        tx.put("operations", op.operation_id, record(op))
        return record(
            s.AcceptedOperation(
                request_id=command.request_id,
                session_id=session.session_id,
                operation_id=op.operation_id,
                session_revision=revised.revision,
            )
        )

    outcome, replayed = deps.repository.command(
        str(session_id),
        command.request_id,
        command_hash(command, action="retry", target_id=operation_id),
        record(command),
        accept,
        artifact_scope=ArtifactScope(session_id=str(session_id)),
    )
    retried_op = deps.repository.read("operations", outcome["operation_id"])
    if retried_op is not None and retried_op.get("kind") in {"assemble", "export"}:
        from app.services.market_monitor.report_service import verify_accepted

        verify_accepted(deps, outcome["operation_id"])
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result
