"""Retain validated input and accept durable analytical preparation commands."""

import hashlib
import importlib.metadata
import json
from uuid import uuid4

from app.services.mfi_drafter import prompt_policy
from app.services.mfi_drafter import schemas as s
from app.services.mfi_drafter.analysis import ANALYSIS_VERSION
from app.services.mfi_drafter.analytical_schemas import MFIAnalysisConfig
from app.services.mfi_drafter.contracts import ContractError, command_hash
from app.services.mfi_drafter.data_loader import validate_and_load_csv
from app.services.mfi_drafter.methodology import ANALYSIS_SCHEMA_VERSION, METHODOLOGY_VERSION
from app.services.mfi_drafter.operation_runtime import now
from app.services.mfi_drafter.preparation import AnalyticalPreparation, ValidateInput
from app.services.mfi_drafter.revisions import new_operation
from app.shared.persistence.ports import ArtifactScope, StorageConflict
from app.shared.persistence.records import record, require
from app.shared.types import ArtifactRef

MAX_CSV_BYTES = 10 * 1024 * 1024


def json_artifact(artifacts, value):
    return artifacts.put_immutable(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8"),
        "application/json",
    )


def read_json(artifacts, reference):
    return json.loads(artifacts.read_verified(ArtifactRef.model_validate(reference)))


def publish_artifact(tx, session_id, reference):
    # The association authorizes access through this session; bytes alone never do.
    identity = f"{session_id}:{reference.artifact_id}"
    if tx.get("artifacts", identity) is None:
        tx.put(
            "artifacts",
            identity,
            {"session_id": str(session_id), "artifact": record(reference)},
            immutable=True,
        )


def validate_input(deps, content, request_id):
    if len(content) > MAX_CSV_BYTES:
        raise ContractError(
            413, s.ApiError(code="input_too_large", message="CSV must be at most 10 MiB")
        )
    digest = hashlib.sha256(content).hexdigest()
    command = ValidateInput(request_id=request_id, input_sha256=digest)
    # Validation is deterministic and outside the commit lock. No live provider.
    validation, loaded = validate_and_load_csv(content)
    issues = tuple(s.Issue(code="invalid_csv", message=error) for error in validation["errors"])
    input_ref = deps.artifacts.put_immutable(content, "text/csv") if loaded else None
    loaded_ref = json_artifact(deps.artifacts, loaded) if loaded else None

    def accept(tx):
        preview = s.ValidationPreview(
            validation_id=uuid4() if loaded else None,
            valid=bool(loaded),
            input_sha256=digest,
            country=loaded["country"] if loaded else None,
            assessment_period=s.AssessmentPeriod(
                start=loaded["data_collection_start"], end=loaded["data_collection_end"]
            )
            if loaded
            else None,
            assessed_market_count=len(loaded["markets_data"]) if loaded else None,
            market_keys=tuple(m["market_key"] for m in loaded["markets_data"]) if loaded else (),
            issues=issues,
            warnings=tuple(
                s.Issue(
                    code=finding.get("code", "methodology_warning"),
                    message=finding["message"],
                    field=",".join(finding.get("fields", [])) or None,
                )
                for finding in [
                    *validation.get("input_findings", []),
                    *validation.get("methodology_warnings", []),
                ]
            ),
            excluded_market_count=len(validation.get("excluded_market_records", [])),
        )
        if loaded:
            tx.put(
                "validated_inputs",
                preview.validation_id,
                {
                    "preview": record(preview),
                    "input": record(input_ref),
                    "loaded": record(loaded_ref),
                    "diagnostics": loaded["warnings"],
                    "created_at": now().isoformat(),
                },
                immutable=True,
            )
        return record(preview)

    result, _ = deps.repository.command(
        "validate-input:v1",
        request_id,
        command_hash(command, action="validate-csv", target_id=None),
        record(command),
        accept,
        artifact_scope=ArtifactScope(),
    )
    return s.ValidationPreview.model_validate(result)


def create_session(deps, command):
    def accept(tx):
        validation = require(tx, "validated_inputs", command.validated_input_id)
        preview = s.ValidationPreview.model_validate(validation["preview"])
        if preview.input_sha256 != command.input_sha256:
            raise StorageConflict("input_hash_mismatch")
        session_id = uuid4()
        session = s.ReportSession(
            session_id=session_id,
            revision=0,
            created_at=now(),
            updated_at=now(),
            country=preview.country,
            assessment_period=preview.assessment_period,
            input=ArtifactRef.model_validate(validation["input"]),
            report_title=command.report_title,
            configuration_version="analysis-config-v1",
            analytical_version=ANALYSIS_VERSION,
            prompt_version=prompt_policy.default_version(),
            status="preparing",
        )
        op = new_operation(session, command.request_id, "prepare", input_artifacts=(session.input,))
        session = session.model_copy(update={"active_operation_id": op.operation_id})
        preparation = AnalyticalPreparation(
            session_id=session_id,
            input_sha256=command.input_sha256,
            graph_namespace="mfi-preparation-v3",
            retrieval="pending",
            context_analysis="pending",
            loaded_input=ArtifactRef.model_validate(validation["loaded"]),
            configuration={
                "analysis": MFIAnalysisConfig().model_dump(mode="json"),
                "methodology_version": METHODOLOGY_VERSION,
                "analysis_schema_version": ANALYSIS_SCHEMA_VERSION,
                "analysis_version": ANALYSIS_VERSION,
                "source_commit": "0c143c40281155e2be54725848508d9ab2d9de48",
                "render_packages": {
                    p: importlib.metadata.version(p) for p in ("matplotlib", "numpy", "pandas")
                },
                "map_renderer_version": "mfi-map-v2",
            },
            diagnostics=tuple(validation["diagnostics"]),
        )
        tx.put("sessions", session_id, record(session))
        tx.put("preparation", session_id, record(preparation))
        tx.put("operations", op.operation_id, record(op))
        publish_artifact(tx, session_id, session.input)
        publish_artifact(tx, session_id, preparation.loaded_input)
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
            records=(("validated_inputs", str(command.validated_input_id)),)
        ),
    )
    result = s.AcceptedOperation.model_validate({**outcome, "replayed": replayed})
    deps.executor.submit(result.session_id, result.operation_id)
    return result


def read_preparation(deps, session_id):
    value = deps.repository.read("preparation", session_id)
    if value is None:
        raise StorageConflict("record_not_found")
    # Do not report partial completion when any published artifact is inaccessible.
    preparation = AnalyticalPreparation.model_validate(value)
    refs = [
        preparation.profile,
        preparation.loaded_input,
        preparation.figure_jobs,
        preparation.selected_units,
        preparation.annex,
        preparation.annex_coverage,
    ]
    refs += [table.artifact for table in preparation.numerical_tables]
    refs += [ref for f in preparation.figures for ref in (f.image, f.input_data, f.metadata)]
    for ref in refs:
        if ref:
            deps.artifacts.read_verified(ref)
    if preparation.frozen_evidence_ready:
        from app.services.mfi_drafter.workspace import read_evidence

        read_evidence(deps, session_id)
    return preparation
