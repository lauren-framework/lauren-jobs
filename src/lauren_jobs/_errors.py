"""Control-flow exceptions and the startup-error helper (private).

``RetryJob``, ``DiscardJob`` and ``JobTimeoutError`` are plain ``Exception``
subclasses local to ``lauren_jobs``: they travel from a handler to the worker
and never cross the HTTP boundary, so they are not part of core's error
catalog. Misconfiguration, on the other hand, raises core's
:class:`~lauren.exceptions.StartupError` with a stable ``detail["reason"]``
from the ``jobs_*`` family below.
"""

from __future__ import annotations

import math
from datetime import timedelta
from typing import Any

from lauren.exceptions import StartupError

#: A type in ``jobs=[...]`` (or the target of ``@on_job``) lacks ``@job(...)`` / is not listed.
JOBS_UNREGISTERED_TYPE = "jobs_unregistered_type"
#: Two job types share a ``name``.
JOBS_DUPLICATE_NAME = "jobs_duplicate_name"
#: A listed job has no visible ``@on_job`` handler.
JOBS_MISSING_HANDLER = "jobs_missing_handler"
#: A listed job has more than one ``@on_job`` handler.
JOBS_AMBIGUOUS_HANDLER = "jobs_ambiguous_handler"
#: A handler's signature is not ``(self, job: T[, ctx: JobContext])``.
JOBS_BAD_HANDLER_SIGNATURE = "jobs_bad_handler_signature"
#: A payload type cannot produce a decoder.
JOBS_BAD_PAYLOAD = "jobs_bad_payload"
#: A schedule (cron / timezone) is invalid. Reserved: recurring schedules ship in 0.2.0.
JOBS_BAD_SCHEDULE = "jobs_bad_schedule"
#: Any other configuration problem (workers, lease, backend capabilities, wiring).
JOBS_CONFIG = "jobs_config"

#: Every ``detail["reason"]`` this package can raise a ``StartupError`` with.
STARTUP_REASONS: tuple[str, ...] = (
    JOBS_UNREGISTERED_TYPE,
    JOBS_DUPLICATE_NAME,
    JOBS_MISSING_HANDLER,
    JOBS_AMBIGUOUS_HANDLER,
    JOBS_BAD_HANDLER_SIGNATURE,
    JOBS_BAD_PAYLOAD,
    JOBS_BAD_SCHEDULE,
    JOBS_CONFIG,
)


def startup_error(reason: str, message: str, **detail: Any) -> StartupError:
    """Build a core ``StartupError`` whose ``detail["reason"]`` is ``reason``."""
    return StartupError(message, detail={"reason": reason, **detail})


def to_seconds(value: timedelta | float | int | None, *, what: str) -> float | None:
    """``timedelta`` / number of seconds -> ``float`` (``None`` stays ``None``); reject junk."""
    if value is None:
        return None
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value)
    else:
        raise TypeError(f"{what} must be a timedelta or a number of seconds, got {value!r}")
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError(f"{what} must be a finite number of seconds >= 0, got {value!r}")
    return seconds


class RetryJob(Exception):
    """Raise from a handler to retry the job, optionally after a fixed delay.

    ``after`` (a ``timedelta`` or seconds) overrides the job's backoff for this
    retry. The attempt still counts: when ``max_attempts`` is exhausted the job
    goes ``dead`` instead.
    """

    def __init__(self, message: str = "", *, after: timedelta | float | None = None) -> None:
        super().__init__(message)
        self.message = message
        #: The requested delay in seconds, ``None`` to use the job's backoff.
        self.after: float | None = to_seconds(after, what="RetryJob(after=)")


class DiscardJob(Exception):
    """Raise from a handler to stop the job for good: it goes ``dead`` without retrying."""

    def __init__(self, reason: str = "discarded") -> None:
        super().__init__(reason)
        self.reason = reason


class JobTimeoutError(Exception):
    """A handler ran longer than the job's ``timeout``; recorded as a failure (retried by default)."""

    def __init__(self, timeout: float) -> None:
        super().__init__(f"job exceeded its timeout of {timeout:g}s")
        self.timeout = timeout
