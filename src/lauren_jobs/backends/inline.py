"""The inline backend: runs jobs in the calling process, for tests and local development."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Literal

from lauren.scheduling import Clock

from .._types import JobEnvelope
from .memory import MemoryJobBackend


class InlineJobBackend(MemoryJobBackend):
    """A :class:`MemoryJobBackend` whose jobs run inside the process that enqueues them.

    ``mode="collect"`` (the default; what ``JobsModule.for_testing`` uses) keeps
    jobs queued until a test calls ``await jobs.drain()``. ``mode="immediate"``
    executes every runnable job as soon as :meth:`JobQueue.enqueue
    <lauren_jobs.JobQueue.enqueue>` stores it, so ``await queue.enqueue(...)``
    returns after the handler ran. A job with a ``delay`` / ``run_at`` still
    waits for its time (the clock decides). A handler's failure is recorded on
    the job (retry or dead) and logged; it is never raised into ``enqueue``.

    It does not support long-running workers (``supports_workers`` is ``False``),
    and every envelope ever pushed is kept in :attr:`history` for assertions.
    """

    name = "inline"
    shared = False
    supports_workers = False

    def __init__(
        self,
        *,
        mode: Literal["collect", "immediate"] = "collect",
        clock: Clock | None = None,
        max_finished: int = 10_000,
    ) -> None:
        if mode not in ("collect", "immediate"):
            raise ValueError(
                f"InlineJobBackend(mode=) must be 'collect' or 'immediate', got {mode!r}"
            )
        super().__init__(clock=clock, max_finished=max_finished)
        self.mode: Literal["collect", "immediate"] = mode
        self._history: list[JobEnvelope] = []

    @property
    def history(self) -> tuple[JobEnvelope, ...]:
        """Every envelope pushed so far, in order (executed or not)."""
        with self._lock:
            return tuple(self._history)

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        await super().push(envelopes)
        with self._lock:
            self._history.extend(envelopes)


    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        key = (schedule_id, occurrence.astimezone(UTC))
        with self._lock:
            already_persisted = key in self._schedule_occurrences
        stored = await super().persist_schedule_occurrence(
            schedule_id, occurrence, envelope, token
        )
        if stored and not already_persisted:
            with self._lock:
                self._history.append(envelope)
        return stored
