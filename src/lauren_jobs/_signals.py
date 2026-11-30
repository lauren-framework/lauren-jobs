"""Job lifecycle signals, published on the app's ``SignalBus`` (private; public via ``lauren_jobs``).

Every event subclasses :class:`lauren.signals.LifecycleEvent`, so listeners
register the usual way (``app.signals.on(JobFailed)``) and never break job
processing: the bus swallows and logs listener errors. These classes are
distinct from ``lauren.scheduling``'s ``JobStarted`` / ``JobFailed`` (the
in-process scheduler's events); they share names, not identity.

Delivery follows the job: ``JobEnqueued`` is emitted in the enqueuing process,
the rest in the worker process that ran the job.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from lauren.signals import LifecycleEvent

from ._types import JobError


@dataclass
class JobEvent(LifecycleEvent):
    """Fields every job signal carries."""

    job_id: str = ""
    name: str = ""
    queue: str = ""
    request_id: str | None = None
    traceparent: str | None = None


@dataclass
class JobEnqueued(JobEvent):
    """A job was stored. ``run_at`` is set for a delayed job."""

    run_at: datetime | None = None


@dataclass
class JobStarted(JobEvent):
    """A worker began executing an attempt."""

    attempt: int = 1
    max_attempts: int = 1


@dataclass
class JobSucceeded(JobEvent):
    """The handler returned; ``duration_s`` is the handler's wall time on the job clock."""

    attempt: int = 1
    duration_s: float = 0.0


@dataclass
class JobFailed(JobEvent):
    """An attempt failed. ``will_retry`` says whether another attempt follows, at ``retry_at``."""

    attempt: int = 1
    max_attempts: int = 1
    will_retry: bool = False
    retry_at: datetime | None = None
    error: JobError | None = None
    duration_s: float = 0.0


@dataclass
class JobDead(JobEvent):
    """The job will not run again.

    ``reason`` is ``exhausted``, ``discarded``, ``not_retryable``, ``payload_invalid`` or ``unknown_job``.
    """

    attempt: int = 1
    reason: str = ""
    error: JobError | None = None


@dataclass
class JobCancelled(JobEvent):
    """The job was cancelled before it finished."""

    attempt: int = 0
