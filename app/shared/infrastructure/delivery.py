"""Generic HITL outbox delivery and reconciliation over neutral persistence ports."""

from __future__ import annotations

import time
from collections.abc import Callable
from datetime import datetime

from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.operation_runtime import (
    HitlOperationQueue,
    _collections,
    operation_artifacts,
    recover_record,
)
from app.shared.infrastructure.telemetry import emit
from app.shared.persistence.ports import StorageConflict

TERMINAL = frozenset({"succeeded", "failed", "uncertain", "obsolete", "awaiting_human"})


class HitlDelivery:
    def __init__(
        self,
        runtime,
        outbox,
        handlers,
        *,
        queue: HitlOperationQueue | None = None,
        clock: Callable[[], datetime] | None = None,
        service_id: str | None = None,
        logger_name: str = "mfi.execution",
        default_lease_seconds: int = 300,
        delivery_budget_seconds: int = 280,
    ):
        self.runtime, self.repository = runtime, runtime.repository
        self.outbox, self.handlers = outbox, handlers
        self._clock = clock
        self.service_id = service_id
        self.logger_name = logger_name
        self.default_lease_seconds = default_lease_seconds
        self.delivery_budget_seconds = delivery_budget_seconds
        self.queue = queue or HitlOperationQueue(
            self.repository,
            clock=clock,
            default_lease_seconds=default_lease_seconds,
        )

    def _emit_fields(self, **fields):
        if self.service_id is not None:
            return {"service": self.service_id, **fields}
        return fields

    def inspect(self, operation_id, session_id):
        op_col, _ = _collections(self.repository)
        with self.repository.transaction(
            artifact_scope=operation_artifacts(self.repository, operation_id, session_id)
        ) as tx:
            op = tx.get(op_col, operation_id)
            if op is None or op["session_id"] != session_id:
                raise StorageConflict("invalid_delivery_identity")
            recovered = recover_record(tx, op, clock=self._clock)
            current = tx.get(op_col, operation_id)
        if recovered:
            emit(
                self.runtime.telemetry,
                "operation_recovery",
                logger_name=self.logger_name,
                **self._emit_fields(operation_id=operation_id),
            )
        return current

    def deliver(self, message, *, budget_deadline=None):
        op_col, _ = _collections(self.repository)
        if budget_deadline is None:
            budget_deadline = time.monotonic() + self.delivery_budget_seconds
        op = self.inspect(message.operation_id, message.session_id)
        intent = self.outbox.read(message.operation_id)
        if not intent or intent["session_id"] != message.session_id:
            raise StorageConflict("missing_durable_dispatch")
        if op["status"] in TERMINAL:
            emit(
                self.runtime.telemetry,
                "delivery_duplicate",
                logger_name=self.logger_name,
                **self._emit_fields(operation_id=message.operation_id, status=op["status"]),
            )
            return 204, op["status"]
        if op["status"] != "pending":
            return 503, "operation_owned"
        if op["kind"] not in self.handlers:
            return 503, "unsupported_operation"
        emit(
            self.runtime.telemetry,
            "operation_claim",
            logger_name=self.logger_name,
            **self._emit_fields(operation_id=message.operation_id),
        )
        self.queue.run_operation(
            message.operation_id,
            self.handlers,
            self.default_lease_seconds,
            budget_deadline=budget_deadline,
            defer_storage_errors=True,
        )
        current = self.repository.read(op_col, message.operation_id)
        status = current["status"]
        emit(
            self.runtime.telemetry,
            "application_outcome",
            logger_name=self.logger_name,
            **self._emit_fields(operation_id=message.operation_id, status=status),
        )
        return (204, status) if status in TERMINAL else (503, "outcome_not_persisted")


class HitlReconciler:
    def __init__(
        self,
        delivery: HitlDelivery,
        transport,
        *,
        service_id: str | None = None,
        logger_name: str | None = None,
    ):
        self.delivery, self.outbox, self.transport = delivery, delivery.outbox, transport
        self.service_id = service_id if service_id is not None else delivery.service_id
        self.logger_name = logger_name or delivery.logger_name

    def _emit_fields(self, **fields):
        if self.service_id is not None:
            return {"service": self.service_id, **fields}
        return fields

    def run_batch(self, limit=25):
        telemetry = self.delivery.runtime.telemetry
        emit(
            telemetry,
            "outbox_pending",
            logger_name=self.logger_name,
            **self._emit_fields(**self.outbox.diagnostics()),
        )
        counts = {"scanned": 0, "sent": 0, "deferred": 0, "done": 0, "fenced": 0}
        for row in self.outbox.page(limit):
            counts["scanned"] += 1
            op = self.delivery.inspect(row["operation_id"], row["session_id"])
            if op["status"] in TERMINAL:
                counts["done"] += int(self.outbox.done(row))
                continue
            if op["status"] != "pending":
                counts["deferred"] += 1
                continue
            claim = self.outbox.claim(row["operation_id"])
            if claim is None:
                counts["deferred"] += 1
                continue
            message = DispatchMessage(
                session_id=row["session_id"],
                operation_id=row["operation_id"],
                generation=str(claim["generation"]),
            )
            emit(
                telemetry,
                "dispatch_sending",
                logger_name=self.logger_name,
                **self._emit_fields(operation_id=row["operation_id"], attempt=claim["attempts"]),
            )
            outcome = self.transport.send(message)  # no SQL lock held
            try:
                self.outbox.complete_send(claim, outcome)
                counts["sent"] += 1
                emit(
                    telemetry,
                    "dispatch_" + outcome,
                    logger_name=self.logger_name,
                    **self._emit_fields(operation_id=row["operation_id"]),
                )
            except StorageConflict as error:
                if error.code != "dispatch_ownership_lost":
                    raise
                counts["fenced"] += 1
                emit(
                    telemetry,
                    "dispatch_ownership_lost",
                    logger_name=self.logger_name,
                    **self._emit_fields(operation_id=row["operation_id"]),
                )
        return counts
