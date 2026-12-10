"""MFI delivery/reconciliation facade delegating to shared HITL delivery runtime."""

from app.services.mfi_drafter.operation_runtime import MfiOperationQueue, _mfi_clock
from app.shared.infrastructure.delivery import TERMINAL, HitlDelivery, HitlReconciler

__all__ = ["TERMINAL", "MfiDelivery", "MfiReconciler"]


class MfiDelivery(HitlDelivery):
    def __init__(self, runtime, outbox, handlers):
        super().__init__(
            runtime,
            outbox,
            handlers,
            queue=MfiOperationQueue(runtime.repository),
            clock=_mfi_clock,
            service_id="mfi",
            logger_name="mfi.execution",
        )


class MfiReconciler(HitlReconciler):
    pass
