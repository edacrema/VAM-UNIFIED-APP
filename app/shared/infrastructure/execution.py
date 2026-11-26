"""Independent dispatch, queue-processing and local process-control contracts."""

from collections.abc import Callable
from typing import Protocol, runtime_checkable
from uuid import UUID


class OperationExecutor(Protocol):
    def submit(self, session_id: UUID, operation_id: UUID) -> None:
        """Consume durable intent without creating a second workflow authority."""
        ...


type OperationHandler[Context] = Callable[[Context], str | None]


class QueueProcessor[Context](Protocol):
    """Application-owned durable work; no thread, stop or dispatch requirement."""

    def recover(self) -> list[str]: ...
    def run_once(
        self, handlers: dict[str, OperationHandler[Context]], lease_seconds: int
    ) -> bool: ...


@runtime_checkable
class LocalWorkerControl[Context](Protocol):
    """Process control only; remote dispatchers need not implement it."""

    handlers: dict[str, OperationHandler[Context]]

    def recover_pending(self) -> None: ...
    def run_once(self, *, lease_seconds: int = 300) -> bool: ...
    def run(self) -> None: ...
    def stop(self) -> None: ...
