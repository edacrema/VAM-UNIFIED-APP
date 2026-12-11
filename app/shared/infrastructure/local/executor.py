"""Local synchronous polling mechanism, with explicitly injected queue decisions."""

import logging
import threading
from collections.abc import Callable, Sequence
from uuid import UUID

from app.shared.infrastructure.execution import OperationHandler, QueueProcessor


class LocalExecutor[Context]:
    def __init__(
        self,
        queue: QueueProcessor[Context],
        submit: Callable[[UUID, UUID], None],
        *,
        logger_name: str = "mfi.worker",
        default_lease_seconds: int = 300,
    ):
        self.queue, self.dispatch = queue, submit
        self.handlers: dict[str, OperationHandler[Context]] = {}
        self.stopping = threading.Event()
        self._logger = logging.getLogger(logger_name)
        self.default_lease_seconds = default_lease_seconds

    def submit(self, session_id, operation_id):
        self.dispatch(session_id, operation_id)

    def recover_pending(self) -> None:
        recovered = self.queue.recover()
        if recovered:
            self._logger.info("recovered operations=%s", recovered)

    def run_once(self, *, lease_seconds: int | None = None) -> bool:
        self.recover_pending()
        effective = self.default_lease_seconds if lease_seconds is None else lease_seconds
        return self.queue.run_once(self.handlers, effective)

    def run(self) -> None:
        self._logger.info("worker started")
        try:
            while not self.stopping.is_set():
                if not self.run_once():
                    self.stopping.wait(0.5)
        finally:
            self._logger.info("worker stopped")

    def stop(self) -> None:
        self.stopping.set()


class MultiServiceLocalWorker:
    """Round-robin local polling loop across multiple independent HITL service executors."""

    def __init__(
        self,
        executors: Sequence[LocalExecutor],
        *,
        logger_name: str = "hitl.worker",
    ):
        if not executors:
            raise ValueError("MultiServiceLocalWorker requires at least one LocalExecutor")
        self.executors = tuple(executors)
        self.stopping = threading.Event()
        self._cursor = 0
        self._logger = logging.getLogger(logger_name)

    def recover_pending(self) -> None:
        for executor in self.executors:
            executor.recover_pending()

    def run_once(self, *, lease_seconds: int | None = None) -> bool:
        count = len(self.executors)
        start = self._cursor
        for offset in range(count):
            index = (start + offset) % count
            ran = (
                self.executors[index].run_once()
                if lease_seconds is None
                else self.executors[index].run_once(lease_seconds=lease_seconds)
            )
            if ran:
                self._cursor = (index + 1) % count
                return True
        return False

    def run(self) -> None:
        self._logger.info("worker started services=%d", len(self.executors))
        try:
            while not self.stopping.is_set():
                if not self.run_once():
                    self.stopping.wait(0.5)
        finally:
            self._logger.info("worker stopped")

    def stop(self) -> None:
        self.stopping.set()
        for executor in self.executors:
            executor.stop()
