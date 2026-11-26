"""MFI delivery/reconciliation decisions; infrastructure never imports this module."""

import time

from app.services.mfi_drafter.operation_runtime import (
    MfiOperationQueue,
    operation_artifacts,
    recover_record,
)
from app.shared.infrastructure.dispatch import DispatchMessage
from app.shared.infrastructure.telemetry import emit
from app.shared.persistence.ports import StorageConflict

TERMINAL = frozenset({"succeeded", "failed", "uncertain", "obsolete", "awaiting_human"})


class MfiDelivery:
    def __init__(self, runtime, outbox, handlers):
        self.runtime, self.repository = runtime, runtime.repository
        self.outbox, self.handlers = outbox, handlers
        self.queue = MfiOperationQueue(self.repository)

    def inspect(self, operation_id, session_id):
        with self.repository.transaction(
            artifact_scope=operation_artifacts(self.repository, operation_id, session_id)
        ) as tx:
            op = tx.get("operations", operation_id)
            if op is None or op["session_id"] != session_id:
                raise StorageConflict("invalid_delivery_identity")
            recovered = recover_record(tx, op)
            current = tx.get("operations", operation_id)
        if recovered:
            emit(self.runtime.telemetry, "operation_recovery", operation_id=operation_id)
        return current

    def deliver(self, message, *, budget_deadline=None):
        if budget_deadline is None:
            budget_deadline = time.monotonic() + 280
        op = self.inspect(message.operation_id, message.session_id)
        intent = self.outbox.read(message.operation_id)
        if not intent or intent["session_id"] != message.session_id:
            raise StorageConflict("missing_durable_dispatch")
        if op["status"] in TERMINAL:
            emit(
                self.runtime.telemetry,
                "delivery_duplicate",
                operation_id=message.operation_id,
                status=op["status"],
            )
            return 204, op["status"]
        if op["status"] != "pending":
            return 503, "operation_owned"
        if op["kind"] not in self.handlers:
            return 503, "unsupported_operation"
        emit(self.runtime.telemetry, "operation_claim", operation_id=message.operation_id)
        self.queue.run_operation(
            message.operation_id,
            self.handlers,
            budget_deadline=budget_deadline,
            defer_storage_errors=True,
        )
        current = self.repository.read("operations", message.operation_id)
        status = current["status"]
        emit(
            self.runtime.telemetry,
            "application_outcome",
            operation_id=message.operation_id,
            status=status,
        )
        return (204, status) if status in TERMINAL else (503, "outcome_not_persisted")


class MfiReconciler:
    def __init__(self, delivery, transport):
        self.delivery, self.outbox, self.transport = delivery, delivery.outbox, transport

    def run_batch(self, limit=25):
        emit(self.delivery.runtime.telemetry, "outbox_pending", **self.outbox.diagnostics())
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
            telemetry = self.delivery.runtime.telemetry
            emit(
                telemetry,
                "dispatch_sending",
                operation_id=row["operation_id"],
                attempt=claim["attempts"],
            )
            outcome = self.transport.send(message)  # no SQL lock held
            try:
                self.outbox.complete_send(claim, outcome)
                counts["sent"] += 1
                emit(telemetry, "dispatch_" + outcome, operation_id=row["operation_id"])
            except StorageConflict as error:
                if error.code != "dispatch_ownership_lost":
                    raise
                counts["fenced"] += 1
                emit(telemetry, "dispatch_ownership_lost", operation_id=row["operation_id"])
        return counts
