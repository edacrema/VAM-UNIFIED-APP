"""Generic HITL operation claims, lease fencing, and recovery over the repository port.

Domain-specific unit/evidence/revision schemas belong to each service; this module
enforces neutral JSON record ownership, optimistic revision fencing, and external-call
uncertainty recovery across any HITL service repository.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from app.shared.infrastructure.execution import OperationHandler
from app.shared.persistence.ports import ArtifactScope, Repository, StorageConflict, StorageError
from app.shared.persistence.records import require, update


def now() -> datetime:
    return datetime.now(UTC)


def _collections(target) -> tuple[str, str]:
    policy = getattr(target, "policy", None)
    op_col = (getattr(policy, "operation_collection", None) if policy else None) or "operations"
    sess_col = (getattr(policy, "session_collection", None) if policy else None) or "sessions"
    return op_col, sess_col


def operation_artifacts(repository, operation_id, session_id=None):
    op_col, sess_col = _collections(repository)
    if session_id is None:
        session_id = (repository.read(op_col, operation_id) or {}).get("session_id")
    return ArtifactScope(
        records=(
            (op_col, str(operation_id)),
            (sess_col, str(session_id)),
            ("operation_results", str(operation_id)),
        ),
        include_new=False,
    )


def fence(tx, operation_id, token, *, clock: Callable[[], datetime] | None = None):
    current_time = (clock or now)()
    op_col, sess_col = _collections(tx)
    op = require(tx, op_col, operation_id)
    if (
        op["status"] != "running"
        or op["ownership_token"] != str(token)
        or datetime.fromisoformat(op["deadline"]) <= current_time
    ):
        raise StorageConflict("ownership_lost")
    session = require(tx, sess_col, op["session_id"])
    if session["revision"] != op["expected_session_revision"] or session.get(
        "active_operation_id"
    ) != str(operation_id):
        raise StorageConflict("obsolete_operation")
    if op.get("evidence_version_id") != session.get("evidence_version_id"):
        raise StorageConflict("stale_evidence")
    if op.get("unit_id"):
        unit = require(tx, "units", op["unit_id"])
        if unit["revision"] != op["expected_unit_revision"]:
            raise StorageConflict("stale_unit_revision")
    for dep in op.get("dependencies", []):
        unit = require(tx, "units", dep["unit_id"])
        revision = require(tx, "revisions", dep["revision_id"])
        if (
            unit.get("status") != "confirmed"
            or unit.get("confirmed_revision_id") != dep["revision_id"]
            or revision["content_sha256"] != dep["content_sha256"]
        ):
            raise StorageConflict("stale_dependencies")
    return op, session


class OperationContext:
    def __init__(
        self,
        repository: Repository,
        operation,
        token,
        *,
        clock: Callable[[], datetime] | None = None,
    ):
        self.repository, self.operation, self.token = repository, operation, token
        self.operation_id = operation["operation_id"]
        self.session_id = operation["session_id"]
        self._clock = clock

    def _now(self) -> datetime:
        return (self._clock or now)()

    def publish(self, accept):
        op_col, sess_col = _collections(self.repository)
        with self.repository.transaction(
            artifact_scope=ArtifactScope(session_id=self.session_id)
        ) as tx:
            op, session = fence(tx, self.operation_id, self.token, clock=self._clock)
            result = accept(tx, op, session)
            current = require(tx, sess_col, self.session_id)
            current_op = require(tx, op_col, self.operation_id)
            unit = tx.get("units", current_op["unit_id"]) if current_op.get("unit_id") else None
            update(
                tx,
                op_col,
                self.operation_id,
                current_op,
                expected_session_revision=current["revision"],
                expected_unit_revision=unit["revision"] if unit else None,
            )
            # Artifact verification must not allow a claim to expire between
            # its initial check and the publication commit.
            fence(tx, self.operation_id, self.token, clock=self._clock)
            return result

    def external_call_started(self, call_id=None, *, model=True):
        op_col, _ = _collections(self.repository)
        with self.repository.transaction(
            artifact_scope=operation_artifacts(self.repository, self.operation_id, self.session_id)
        ) as tx:
            op, _ = fence(tx, self.operation_id, self.token, clock=self._clock)
            update(
                tx,
                op_col,
                self.operation_id,
                op,
                external_started=True,
                model_call_ids=[*op.get("model_call_ids", []), str(call_id or uuid4())]
                if model
                else op.get("model_call_ids", []),
            )

    def external_call_finished(self):
        op_col, _ = _collections(self.repository)
        with self.repository.transaction(
            artifact_scope=operation_artifacts(self.repository, self.operation_id, self.session_id)
        ) as tx:
            op, _ = fence(tx, self.operation_id, self.token, clock=self._clock)
            update(tx, op_col, self.operation_id, op, external_started=False)

    def require_time(self, seconds):
        with self.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
            op, _ = fence(tx, self.operation_id, self.token, clock=self._clock)
            if (datetime.fromisoformat(op["deadline"]) - self._now()).total_seconds() < seconds + 5:
                raise ExecutionBudgetError("execution_budget_exhausted")

    def request_budget(self, maximum_seconds):
        with self.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
            op, _ = fence(tx, self.operation_id, self.token, clock=self._clock)
            remaining = (datetime.fromisoformat(op["deadline"]) - self._now()).total_seconds() - 5
            if remaining <= 0:
                raise ExecutionBudgetError("execution_budget_exhausted")
            return min(maximum_seconds, remaining)

    def finish(self, status="succeeded", failure_class=None, failure_diagnostic=None):
        op_col, sess_col = _collections(self.repository)
        with self.repository.transaction(
            artifact_scope=operation_artifacts(self.repository, self.operation_id, self.session_id)
        ) as tx:
            op, session = fence(tx, self.operation_id, self.token, clock=self._clock)
            current_time = self._now()
            result = tx.get("operation_results", self.operation_id)
            update(
                tx,
                op_col,
                self.operation_id,
                op,
                status=status,
                ended_at=current_time.isoformat(),
                ownership_token=None,
                failure_class=failure_class,
                failure_diagnostic=failure_diagnostic,
                output_artifacts=result.get("output_artifacts", op.get("output_artifacts", []))
                if result
                else op.get("output_artifacts", []),
            )
            update(
                tx,
                sess_col,
                self.session_id,
                session,
                active_operation_id=None,
                updated_at=current_time.isoformat(),
                status="operation_failed"
                if status in ("failed", "uncertain")
                else session["status"],
            )
            if datetime.fromisoformat(op["deadline"]) <= self._now():
                raise StorageConflict("ownership_lost")


class ExecutionBudgetError(RuntimeError):
    code = "execution_budget_exhausted"


def claim(
    repository,
    operation_id,
    seconds=300,
    *,
    budget_deadline=None,
    clock: Callable[[], datetime] | None = None,
):
    op_col, sess_col = _collections(repository)
    current_clock = clock or now
    with repository.transaction(artifact_scope=operation_artifacts(repository, operation_id)) as tx:
        op = require(tx, op_col, operation_id)
        if op["status"] != "pending":
            return None
        session = require(tx, sess_col, op["session_id"])
        current_time = current_clock()
        if session["revision"] != op["expected_session_revision"] or session.get(
            "active_operation_id"
        ) != str(operation_id):
            update(
                tx, op_col, operation_id, op, status="obsolete", ended_at=current_time.isoformat()
            )
            if session.get("active_operation_id") == str(operation_id):
                update(
                    tx,
                    sess_col,
                    op["session_id"],
                    session,
                    active_operation_id=None,
                    status="operation_failed",
                )
            return None
        token = str(uuid4())
        if budget_deadline is not None:
            # Remote request budget is measured before authentication/body I/O,
            # and capped here AFTER waiting for the SQL lock. Local lease unchanged.
            seconds = min(seconds, budget_deadline - time.monotonic())
            if seconds <= 0:
                return None
        started = current_clock()
        op = update(
            tx,
            op_col,
            operation_id,
            op,
            status="running",
            ownership_token=token,
            started_at=started.isoformat(),
            deadline=(started + timedelta(seconds=seconds)).isoformat(),
        )
        return OperationContext(repository, op, token, clock=clock)


def recover_record(tx, op, *, clock: Callable[[], datetime] | None = None):
    """Single recovery decision shared by local polling and targeted delivery."""
    current_time = (clock or now)()
    if op["status"] != "running" or datetime.fromisoformat(op["deadline"]) > current_time:
        return False
    op_col, sess_col = _collections(tx)
    saved = tx.get("operation_results", op["operation_id"])
    uncertain = op.get("external_started", False) and saved is None
    update(
        tx,
        op_col,
        op["operation_id"],
        op,
        status="uncertain" if uncertain else "pending",
        ownership_token=None,
        failure_class="external_outcome_unknown" if uncertain else None,
    )
    if uncertain:
        session = require(tx, sess_col, op["session_id"])
        if session.get("active_operation_id") == op["operation_id"]:
            update(
                tx,
                sess_col,
                op["session_id"],
                session,
                active_operation_id=None,
                status="operation_failed",
            )
    return True


def recover(repository, *, clock: Callable[[], datetime] | None = None):
    """Lease expiry fences old owners; uncertain external calls require an explicit new attempt."""
    op_col, _ = _collections(repository)
    after = ""
    recovered = []
    while True:
        with repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
            batch = tx.scan(op_col, after=after)
        current_time = (clock or now)()
        for op in batch:
            if op["status"] != "running" or datetime.fromisoformat(op["deadline"]) > current_time:
                continue
            with repository.transaction(
                artifact_scope=operation_artifacts(repository, op["operation_id"], op["session_id"])
            ) as tx:
                current = require(tx, op_col, op["operation_id"])
                if recover_record(tx, current, clock=clock):
                    recovered.append(op["operation_id"])
        if len(batch) < 100:
            return recovered
        after = batch[-1]["operation_id"]


class HitlOperationQueue:
    """Durable HITL queue decisions, separate from dispatch and process control."""

    def __init__(
        self,
        repository: Repository,
        *,
        clock: Callable[[], datetime] | None = None,
        logger_name: str = "mfi.worker",
        default_lease_seconds: int = 300,
    ):
        self.repository = repository
        self._clock = clock
        self._logger = logging.getLogger(logger_name)
        self.default_lease_seconds = default_lease_seconds

    def recover(self) -> list[str]:
        return recover(self.repository, clock=self._clock)

    def submit(self, session_id, operation_id):
        op_col, _ = _collections(self.repository)
        op = self.repository.read(op_col, operation_id)
        if op is None or op["session_id"] != str(session_id):
            raise StorageConflict("missing_durable_intent")

    def run_once(
        self,
        handlers: dict[str, OperationHandler[OperationContext]],
        lease_seconds: int | None = None,
    ) -> bool:
        effective_lease = (
            self.default_lease_seconds if lease_seconds is None else lease_seconds
        )
        op_col, _ = _collections(self.repository)
        after = ""
        while True:
            with self.repository.transaction(artifact_scope=ArtifactScope(include_new=False)) as tx:
                batch = tx.scan(op_col, after=after)
            for operation in batch:
                if operation["status"] != "pending" or operation["kind"] not in handlers:
                    continue
                if self.run_operation(operation["operation_id"], handlers, effective_lease):
                    return True
            if len(batch) < 100:
                return False
            after = batch[-1]["operation_id"]

    def run_operation(
        self,
        operation_id,
        handlers,
        lease_seconds: int | None = None,
        *,
        budget_deadline=None,
        defer_storage_errors=False,
    ) -> bool:
        """Exactly one authoritative operation; same claim/finish path as the poller."""
        op_col, _ = _collections(self.repository)
        operation = self.repository.read(op_col, operation_id)
        if (
            operation is None
            or operation["status"] != "pending"
            or operation["kind"] not in handlers
        ):
            return False
        effective_lease = (
            self.default_lease_seconds if lease_seconds is None else lease_seconds
        )
        op_lease = operation.get("lease_seconds")
        if (
            isinstance(op_lease, int)
            and op_lease > effective_lease
            and (lease_seconds is None or lease_seconds == self.default_lease_seconds)
        ):
            effective_lease = op_lease
        context = (
            claim(self.repository, operation_id, effective_lease, clock=self._clock)
            if budget_deadline is None
            else claim(
                self.repository,
                operation_id,
                effective_lease,
                budget_deadline=budget_deadline,
                clock=self._clock,
            )
        )
        if context is None:
            return False
        self._logger.info("started operation=%s", context.operation_id)
        try:
            status = handlers[operation["kind"]](context) or "succeeded"
            context.finish(status)
        except StorageConflict as error:
            if error.code in {
                "ownership_lost",
                "obsolete_operation",
                "stale_evidence",
                "stale_unit_revision",
                "stale_dependencies",
            }:
                self._logger.warning("publication fenced operation=%s", context.operation_id)
            else:
                context.finish("failed", error.code)
        except Exception as error:  # noqa: BLE001
            if defer_storage_errors and isinstance(error, StorageError):
                self._logger.error(
                    "storage unavailable operation=%s; lease recovery required",
                    context.operation_id,
                )
                return True
            self._logger.error("operation failed id=%s", context.operation_id)
            try:
                saved = self.repository.read("operation_results", context.operation_id)
                current = self.repository.read(op_col, context.operation_id)
                uncertain = current.get("external_started") and saved is None
                context.finish(
                    "uncertain" if uncertain else "failed",
                    "external_outcome_unknown"
                    if uncertain
                    else getattr(error, "code", "execution_failed"),
                    failure_diagnostic=getattr(error, "diagnostic", None),
                )
            except StorageError:
                self._logger.error(
                    "failure could not be stored operation=%s; lease recovery required",
                    context.operation_id,
                )
        return True
