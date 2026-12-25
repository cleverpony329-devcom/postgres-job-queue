"""Runs handlers for claimed jobs."""

from __future__ import annotations

import logging
import random
import threading
from collections.abc import Callable, Mapping

from .queue import Job, Queue

log = logging.getLogger(__name__)

Handler = Callable[[Job], None]


def backoff(attempt: int, base: float = 2, limit: float = 3600) -> float:
    """Exponential delay with jitter, so failed jobs don't all retry together."""
    return min(limit, base * 2 ** min(attempt - 1, 30)) * random.uniform(0.5, 1)


class Worker:
    """Delivery is at least once: handlers must be safe to run again."""

    def __init__(
        self,
        queue: Queue,
        handlers: Mapping[str, Handler],
        *,
        lease_seconds: float = 60,
        poll_seconds: float = 1,
        delay: Callable[[int], float] = backoff,
    ) -> None:
        self._queue, self._handlers = queue, dict(handlers)
        self._lease, self._poll, self._delay = lease_seconds, poll_seconds, delay
        self._stop = threading.Event()

    def run_once(self) -> bool:
        """Run one job if one is due. Returns whether there was one."""
        job = self._queue.claim(list(self._handlers), self._lease)
        if job is None:
            return False
        try:
            self._handlers[job.kind](job)
        except Exception as exc:
            log.exception("job %s (%s) failed on attempt %s", job.id, job.kind, job.attempt)
            kept = self._queue.fail(job, f"{type(exc).__name__}: {exc}", self._delay(job.attempt))
        else:
            kept = self._queue.complete(job)
        if not kept:
            log.warning("job %s outlived its lease and may run again", job.id)
        return True

    def run(self) -> None:
        """Run until stop() is called, finishing the current job first."""
        while not self._stop.is_set():
            if not self.run_once():
                self._stop.wait(self._poll)

    def stop(self) -> None:
        self._stop.set()
