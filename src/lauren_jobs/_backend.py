"""The :class:`JobBackend` protocol every storage backend implements (private; public via ``lauren_jobs``)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from ._types import HeartbeatResult, JobEnvelope, JobError, JobRecord, JobState


@runtime_checkable
class JobBackend(Protocol):
    """Durable (or not) storage for jobs, with leases.

    A backend owns the state machine of :class:`~lauren_jobs.JobState`. The
    guarantee it must give is **at-least-once**: a job leased by a worker that
    then crashes (no heartbeat) is delivered again after the lease expires.
    Every call that reports on a leased job (``heartbeat``, ``complete``,
    ``fail``, ``release``) is *fenced* by ``worker_id`` (and ``attempt``): a
    worker whose lease was lost is told so and changes nothing.

    Run :func:`lauren_jobs.testing.run_backend_contract` against a new backend
    to prove it behaves.

    Class attributes describe capabilities: ``name`` (for logs), ``shared``
    (other processes see the same jobs: a worker process needs this) and
    ``supports_workers`` (``fetch`` may be called by long-running workers; the
    inline test backend says ``False``).
    """

    name: str
    shared: bool
    supports_workers: bool

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        """Store jobs. ``run_at`` in the future => ``scheduled``, else ``queued``."""

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        """Atomically store jobs and return their resolved IDs.

        Envelopes with ``unique_key`` and ``unique_ttl`` share an active identity
        by ``(name, key)`` until the TTL from successful enqueue expires. On
        ``ignore``, return the existing ID; on ``reject``, raise ``ValueError``.
        A reject must not partially enqueue a batch.
        """

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        """Lease up to ``limit`` runnable jobs, trying ``queues`` in the given order.

        Within a queue the highest ``priority`` goes first, then first in first
        out. The returned envelopes carry the new ``attempt``. Jobs whose lease
        expired are redelivered here (or dead-lettered once ``attempt`` has
        reached ``max_attempts``). No two concurrent callers receive the same job.
        """

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        """Extend the lease of running jobs ``worker_id`` holds."""

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        """Mark a leased job ``succeeded``. ``False`` when the lease was lost."""

    async def fail(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt: int,
        error: JobError,
        retry_at: datetime | None,
    ) -> JobState | None:
        """Record a failed attempt.

        ``retry_at`` given: the job returns to ``scheduled`` (or ``queued`` when
        already due). ``None``: the job is ``dead``. A cancellation requested
        while the job ran turns either into ``cancelled``. Returns the new state,
        or ``None`` when the lease was lost.
        """

    async def release(self, job_ids: Sequence[str], *, worker_id: str) -> int:
        """Hand leased jobs back (graceful shutdown): ``queued`` again, the attempt not counted."""

    async def cancel(self, job_id: str) -> bool:
        """Cancel a ``scheduled`` / ``queued`` job; flag a ``running`` one (cooperative).

        ``False`` for an unknown or already finished job.
        """

    async def get(self, job_id: str) -> JobRecord | None:
        """The job's record, or ``None`` when unknown (or already evicted)."""

    async def promote_scheduled(self, now: datetime) -> int:
        """Make every ``scheduled`` job due at ``now`` ``queued``; return how many."""

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        """Dead jobs, newest first, optionally only those of job ``name``."""

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        """Move dead jobs back to ``queued`` with a fresh attempt count; return how many."""

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        """Job counts as ``{queue: {state: count}}`` (only ``queue`` when given)."""

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool: ...

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool: ...

    async def release_scheduler_lease(self, token: str) -> bool: ...

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None: ...

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None: ...

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        """Advance only while holding the active scheduler lease; never move backward."""

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        """Fenced, idempotently enqueue an occurrence and advance its cursor atomically."""
