"""Local synchronous polling mechanism, with explicitly injected queue decisions."""

import logging
import threading
from collections.abc import Callable
from uuid import UUID

from app.shared.infrastructure.execution import OperationHandler, QueueProcessor

logger = logging.getLogger("mfi.worker")


class LocalExecutor[Context]:
    def __init__(self, queue: QueueProcessor[Context], submit: Callable[[UUID, UUID], None]):
        self.queue, self.dispatch = queue, submit
        self.handlers: dict[str, OperationHandler[Context]] = {}
        self.stopping = threading.Event()

    def submit(self, session_id, operation_id):
        self.dispatch(session_id, operation_id)

    def recover_pending(self) -> None:
        recovered = self.queue.recover()
        if recovered:
            logger.info("recovered operations=%s", recovered)

    def run_once(self, *, lease_seconds: int = 300) -> bool:
        self.recover_pending()
        return self.queue.run_once(self.handlers, lease_seconds)

    def run(self) -> None:
        logger.info("worker started")
        try:
            while not self.stopping.is_set():
                if not self.run_once():
                    self.stopping.wait(0.5)
        finally:
            logger.info("worker stopped")

    def stop(self) -> None:
        self.stopping.set()
