"""``JobContext``: what a running handler knows about its own execution (public via ``lauren_jobs``)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import datetime


class JobContext:
    """The execution handle a handler receives as its optional second parameter::

        @on_job(SendWelcomeEmail)
        async def send(self, job: SendWelcomeEmail, ctx: JobContext) -> None:
            if ctx.attempt > 1:
                ...
            await ctx.heartbeat()          # a long job keeps its lease alive

    * ``job_id``, ``name``, ``queue``: identity of the job.
    * ``attempt`` (1-based) and ``max_attempts``; ``enqueued_at`` (aware UTC).
    * ``request_id`` / ``traceparent``: correlation captured when the job was
      enqueued (``None`` unless the enqueuer passed them or a request-context
      adapter filled them in).
    * ``cancelled``: ``True`` once the job was cancelled through
      ``JobQueue.cancel``, the lease was lost, or the execution timed out.
      Cancellation is cooperative: check it between steps (a sync handler,
      which cannot be interrupted, must poll it).
    * ``await heartbeat()``: extend the lease now instead of waiting for the
      worker's periodic heartbeat (every ``lease / 3``).
    """

    __slots__ = (
        "_job_id",
        "_name",
        "_queue",
        "_attempt",
        "_max_attempts",
        "_enqueued_at",
        "_request_id",
        "_traceparent",
        "_cancelled",
        "_beat",
    )

    def __init__(
        self,
        *,
        job_id: str,
        name: str,
        queue: str,
        attempt: int,
        max_attempts: int,
        enqueued_at: datetime,
        request_id: str | None = None,
        traceparent: str | None = None,
        heartbeat: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._job_id = job_id
        self._name = name
        self._queue = queue
        self._attempt = attempt
        self._max_attempts = max_attempts
        self._enqueued_at = enqueued_at
        self._request_id = request_id
        self._traceparent = traceparent
        self._cancelled = False
        self._beat = heartbeat

    @property
    def job_id(self) -> str:
        return self._job_id

    @property
    def name(self) -> str:
        return self._name

    @property
    def queue(self) -> str:
        return self._queue

    @property
    def attempt(self) -> int:
        return self._attempt

    @property
    def max_attempts(self) -> int:
        return self._max_attempts

    @property
    def enqueued_at(self) -> datetime:
        return self._enqueued_at

    @property
    def request_id(self) -> str | None:
        return self._request_id

    @property
    def traceparent(self) -> str | None:
        return self._traceparent

    @property
    def cancelled(self) -> bool:
        return self._cancelled

    async def heartbeat(self) -> None:
        """Extend this job's lease right now (a no-op when no worker holds it)."""
        if self._beat is not None:
            await self._beat()

    def _mark_cancelled(self) -> None:
        self._cancelled = True

    def __repr__(self) -> str:
        return f"<JobContext {self._name!r} id={self._job_id} attempt={self._attempt}/{self._max_attempts}>"
