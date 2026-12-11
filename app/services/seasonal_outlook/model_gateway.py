"""Single authorized ModelProvider gateway for Seasonal Outlook.

Enforces pre-call request persistence, pre-validation response persistence,
2-attempt transient retry, credential redaction, and multimodal byte delivery.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Callable
from typing import Any
from uuid import UUID, uuid4

from app.services.seasonal_outlook import schemas as s
from app.services.seasonal_outlook.artifacts_io import (
    put_json_artifact,
    register_session_artifact,
)
from app.services.seasonal_outlook.identity import redact_secrets
from app.services.seasonal_outlook.model_contracts import (
    REPORT_MAX_OUTPUT_TOKENS,
    VISION_MAX_OUTPUT_TOKENS,
    SeasonalModelRequest,
)
from app.services.seasonal_outlook.runtime import SeasonalRuntime
from app.shared.infrastructure.operation_runtime import OperationContext
from app.shared.llm.structured import ModelFailure
from app.shared.llm.structured_types import ContentPart, ImageContentPart, TextContentPart
from app.shared.persistence.records import require, update
from app.shared.types import ArtifactRef


class SeasonalModelError(RuntimeError):
    """Structured stage execution failure with sanitized diagnostics."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        diagnostic: Any = None,
    ) -> None:
        sanitized = redact_secrets(message)
        super().__init__(sanitized)
        self.code = code
        self.message = sanitized
        self.diagnostic = diagnostic


def _build_vision_parts(
    deps: SeasonalRuntime,
    payload_json: str,
    images: list[dict[str, Any]],
) -> tuple[tuple[ContentPart, ...], list[dict[str, Any]]]:
    parts: list[ContentPart] = [TextContentPart(text=payload_json)]
    audit_images: list[dict[str, Any]] = []
    for figure in images:
        note_json = json.dumps(
            {
                "figure_id": figure["figure_id"],
                "metadata_note": figure["metadata_note"],
            },
            ensure_ascii=False,
        )
        parts.append(TextContentPart(text=note_json))
        ref = ArtifactRef.model_validate(figure["artifact_ref"])
        raw_bytes = deps.artifacts.read_verified(ref)
        parts.append(
            ImageContentPart(
                mime_type=figure["mime"],
                data_b64=base64.b64encode(raw_bytes).decode("ascii"),
                sha256=figure["sha256"],
            )
        )
        audit_images.append(
            {
                "figure_id": figure["figure_id"],
                "canonical_figure_id": figure.get("canonical_figure_id", figure["figure_id"]),
                "metadata_note": figure["metadata_note"],
                "mime": figure["mime"],
                "sha256": figure["sha256"],
                "artifact_ref": ref.model_dump(mode="json"),
            }
        )
    return tuple(parts), audit_images


def execute_stage_with_audit(
    deps: SeasonalRuntime,
    context: OperationContext,
    *,
    stage: str,
    profile: str,
    instructions: str,
    payload: dict[str, Any],
    response_schema: dict[str, Any],
    timeout_seconds: int,
    accept_response: Callable[[dict[str, Any]], Any],
    images: list[dict[str, Any]] | None = None,
    audit_metadata: dict[str, Any] | None = None,
    max_attempts: int = 2,
) -> Any:
    """Execute one single-turn structured model stage with pre-call and pre-validation receipts."""
    if deps.model is None:
        raise SeasonalModelError(
            "model_not_configured",
            "Configure SO_MODEL_PROVIDER before executing Seasonal Outlook model stages.",
        )

    payload_json = json.dumps(payload, ensure_ascii=False)
    is_vision = bool(images)
    parts: tuple[ContentPart, ...] | None = None
    audit_images: list[dict[str, Any]] = []
    if is_vision and images is not None:
        parts, audit_images = _build_vision_parts(deps, payload_json, images)

    max_tokens = VISION_MAX_OUTPUT_TOKENS if is_vision else REPORT_MAX_OUTPUT_TOKENS

    for attempt in range(1, max_attempts + 1):
        budget_timeout = max(1, int(context.request_budget(timeout_seconds)))
        model_req = SeasonalModelRequest(
            profile=profile,
            stage=stage,
            instructions=instructions,
            input_text=payload_json,
            parts=parts,
            response_schema=response_schema,
            max_output_tokens=max_tokens,
            timeout_seconds=budget_timeout,
        )
        call_id = uuid4()
        started_at = deps.clock()
        request_envelope = model_req.audit_envelope(
            metadata={
                "call_id": str(call_id),
                "operation_id": str(context.operation_id),
                "session_id": str(context.session_id),
                "attempt": attempt,
                "images": audit_images,
                **(audit_metadata or {}),
            }
        )
        request_ref = put_json_artifact(deps.artifacts, request_envelope)
        attempt_record = s.ModelAttemptRecord(
            call_id=call_id,
            operation_id=UUID(str(context.operation_id)),
            session_id=UUID(str(context.session_id)),
            stage=stage,
            profile=profile,
            attempt=attempt,
            status="started",
            started_at=started_at,
            request_artifact=request_ref,
        )

        def _record_pre_call(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
            register_session_artifact(
                tx, context.session_id, request_ref, kind="model_request"
            )
            tx.put(
                "model_calls",
                str(call_id),
                attempt_record.model_dump(mode="json"),
            )
            update(
                tx,
                "operations",
                context.operation_id,
                op,
                active_stage=stage,
                request_artifacts=[
                    *op.get("request_artifacts", []),
                    request_ref.model_dump(mode="json"),
                ],
                call_records=[
                    *op.get("call_records", []),
                    str(call_id),
                ],
            )

        context.publish(_record_pre_call)
        context.external_call_started(call_id, model=True)

        try:
            response = deps.model.generate(model_req)
        except Exception as exc:  # noqa: BLE001
            context.external_call_finished()
            retryable = bool(getattr(exc, "retryable", False)) or isinstance(
                exc, TimeoutError
            )
            failure_code = (
                getattr(exc, "code", None)
                or ("model_timeout" if isinstance(exc, TimeoutError) else "llm_transport_error")
            )
            diagnostic = getattr(exc, "diagnostic", None)
            redacted = redact_secrets(f"{type(exc).__name__}: {exc}")
            ended_at = deps.clock()

            def _record_transport_failure(
                tx: Any, op: dict[str, Any], _session: dict[str, Any]
            ) -> None:
                saved_call = require(tx, "model_calls", str(call_id))
                update(
                    tx,
                    "model_calls",
                    str(call_id),
                    saved_call,
                    status="failed",
                    ended_at=ended_at.isoformat(),
                    failure_code=failure_code,
                    error=redacted,
                )
                update(
                    tx,
                    "operations",
                    context.operation_id,
                    op,
                    error_message=redacted,
                )

            context.publish(_record_transport_failure)
            if retryable and attempt < max_attempts:
                continue
            raise SeasonalModelError(
                failure_code,
                redacted,
                diagnostic=diagnostic if isinstance(exc, ModelFailure) else None,
            ) from exc

        context.external_call_finished()

        # Persist raw response BEFORE checking finish_reason, JSON syntax, or contract validation.
        response_payload = {
            "call_id": str(call_id),
            "stage": stage,
            "attempt": attempt,
            **response.model_dump(mode="json"),
        }
        response_ref = put_json_artifact(deps.artifacts, response_payload)

        def _record_pre_validation_response(
            tx: Any, op: dict[str, Any], _session: dict[str, Any]
        ) -> None:
            register_session_artifact(
                tx, context.session_id, response_ref, kind="model_response"
            )
            saved_call = require(tx, "model_calls", str(call_id))
            update(
                tx,
                "model_calls",
                str(call_id),
                saved_call,
                response_artifact=response_ref.model_dump(mode="json"),
                finish_reason=response.finish_reason,
                input_tokens=response.input_tokens,
                output_tokens=response.output_tokens,
                latency_ms=response.latency_ms,
            )
            update(
                tx,
                "operations",
                context.operation_id,
                op,
                response_artifacts=[
                    *op.get("response_artifacts", []),
                    response_ref.model_dump(mode="json"),
                ],
            )

        context.publish(_record_pre_validation_response)

        # Check truncation explicitly before parsing reply.
        if response.finish_reason.upper() in {"MAX_TOKENS", "LENGTH"}:
            trunc_msg = f"ValueError: LLM response stopped at {response.finish_reason}"
            ended_at = deps.clock()

            def _record_truncation(
                tx: Any, op: dict[str, Any], _session: dict[str, Any]
            ) -> None:
                saved_call = require(tx, "model_calls", str(call_id))
                update(
                    tx,
                    "model_calls",
                    str(call_id),
                    saved_call,
                    status="failed",
                    ended_at=ended_at.isoformat(),
                    failure_code="llm_response_truncated",
                    error=trunc_msg,
                )
                update(tx, "operations", context.operation_id, op, error_message=trunc_msg)

            context.publish(_record_truncation)
            raise SeasonalModelError("llm_response_truncated", trunc_msg)

        try:
            accepted = accept_response(
                {
                    "text": response.text,
                    "finish_reason": response.finish_reason,
                }
            )
        except Exception as exc:  # noqa: BLE001
            redacted = redact_secrets(f"{type(exc).__name__}: {exc}")
            err_code = (
                "report_unsupportable"
                if "Insufficient evidence:" in str(exc)
                else "llm_response_contract_error"
            )
            ended_at = deps.clock()

            def _record_contract_failure(
                tx: Any, op: dict[str, Any], _session: dict[str, Any]
            ) -> None:
                saved_call = require(tx, "model_calls", str(call_id))
                update(
                    tx,
                    "model_calls",
                    str(call_id),
                    saved_call,
                    status="failed",
                    ended_at=ended_at.isoformat(),
                    failure_code=err_code,
                    error=redacted,
                )
                update(tx, "operations", context.operation_id, op, error_message=redacted)

            context.publish(_record_contract_failure)
            raise SeasonalModelError(err_code, redacted) from exc

        ended_at = deps.clock()

        def _record_validated(tx: Any, op: dict[str, Any], _session: dict[str, Any]) -> None:
            saved_call = require(tx, "model_calls", str(call_id))
            update(
                tx,
                "model_calls",
                str(call_id),
                saved_call,
                status="validated",
                ended_at=ended_at.isoformat(),
            )
            completed = list(op.get("completed_stages", []))
            if stage not in completed:
                completed.append(stage)
            update(
                tx,
                "operations",
                context.operation_id,
                op,
                completed_stages=completed,
                active_stage=None,
                error_message=None,
            )

        context.publish(_record_validated)
        return accepted

    raise SeasonalModelError("llm_transport_error", "Exhausted stage attempts")
