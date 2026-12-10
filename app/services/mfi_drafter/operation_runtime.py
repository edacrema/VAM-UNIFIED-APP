"""MFI claims and fencing facade delegating to shared HITL operation runtime.

Preserves module-level `now`, `fence`, `claim`, `recover`, `recover_record`, and
`MfiOperationQueue` bindings so existing MFI callers and monkeypatch tests work unchanged.
"""

from datetime import UTC, datetime

from app.shared.infrastructure.operation_runtime import (
    ExecutionBudgetError,
    HitlOperationQueue,
    OperationContext,
    operation_artifacts,
)
from app.shared.infrastructure.operation_runtime import (
    claim as _shared_claim,
)
from app.shared.infrastructure.operation_runtime import (
    fence as _shared_fence,
)
from app.shared.infrastructure.operation_runtime import (
    recover as _shared_recover,
)
from app.shared.infrastructure.operation_runtime import (
    recover_record as _shared_recover_record,
)
from app.shared.persistence.ports import Repository

__all__ = [
    "ExecutionBudgetError",
    "MfiOperationQueue",
    "OperationContext",
    "claim",
    "fence",
    "now",
    "operation_artifacts",
    "recover",
    "recover_record",
]


def now():
    return datetime.now(UTC)


def _mfi_clock():
    return now()


def fence(tx, operation_id, token):
    return _shared_fence(tx, operation_id, token, clock=_mfi_clock)


def claim(repository, operation_id, seconds=300, *, budget_deadline=None):
    return _shared_claim(
        repository,
        operation_id,
        seconds,
        budget_deadline=budget_deadline,
        clock=_mfi_clock,
    )


def recover(repository):
    return _shared_recover(repository, clock=_mfi_clock)


def recover_record(tx, op):
    return _shared_recover_record(tx, op, clock=_mfi_clock)


class MfiOperationQueue(HitlOperationQueue):
    """Durable MFI queue decisions, separate from dispatch and process control."""

    def __init__(self, repository: Repository):
        super().__init__(repository, clock=_mfi_clock, logger_name="mfi.worker")
