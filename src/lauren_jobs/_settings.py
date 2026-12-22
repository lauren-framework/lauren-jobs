"""Module configuration: :class:`Workers`, :class:`JobsSettings` and the bundle a module carries."""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from lauren.scheduling import Clock

from ._adapter import RequestContextAdapter
from ._errors import JOBS_CONFIG, startup_error
from ._registry import JobRegistry
from ._telemetry import JobsTelemetry, NullJobsTelemetry

#: Attribute ``JobsModule.for_root`` sets on the module class it generates
#: (the same pattern core's ``ScheduleModule`` uses).
BUNDLE_ATTR = "__lauren_jobs__"


def _positive(option: str, value: Any, *, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise startup_error(
            JOBS_CONFIG,
            f"{where}: {option}= must be a number of seconds, got {value!r}",
            option=option,
        )
    if value <= 0:
        raise startup_error(
            JOBS_CONFIG, f"{where}: {option}= must be greater than 0, got {value!r}", option=option
        )
    return float(value)


def check_queue_name(value: Any, *, where: str, option: str = "queue") -> str:
    """A queue name: a non-empty string without whitespace."""
    if not isinstance(value, str) or not value or any(ch.isspace() for ch in value):
        raise startup_error(
            JOBS_CONFIG,
            f"{where}: {option} must be a non-empty string without whitespace, got {value!r}",
            option=option,
        )
    return value


@dataclass(frozen=True, slots=True)
class Workers:
    """How a worker pool polls and runs jobs.

    Used for embedded workers (``JobsModule.for_root(embedded_workers=Workers(...))``)
    and as the defaults of ``python -m lauren_jobs work`` / ``jobs:work``.

    * ``queues``: names to serve, or ``{"emails": 3, "default": 1}`` to weight
      the polling order (a heavier queue is tried first more often). ``None``
      serves every queue the registered jobs use.
    * ``concurrency``: how many jobs run at once in this process.
    * ``lease``: seconds a fetched job stays leased without a heartbeat
      (``None``: the module's ``lease``, 60 s). Workers heartbeat every ``lease / 3``.
    * ``poll_interval``: idle sleep between polls; an enqueue in the same
      process wakes the worker immediately.
    * ``drain_timeout``: on shutdown, how long (wall-clock) to wait for running
      jobs before handing their leases back.
    * ``stop_when_empty``: exit once nothing is runnable (batch / CI use).
    * ``thread_limit``: cap on threads running *sync* handlers (``None``: anyio's default).
    """

    queues: Sequence[str] | Mapping[str, int] | None = None
    concurrency: int = 2
    lease: float | None = None
    poll_interval: float = 1.0
    drain_timeout: float = 30.0
    stop_when_empty: bool = False
    thread_limit: int | None = None

    def __post_init__(self) -> None:
        where = "Workers"
        if (
            isinstance(self.concurrency, bool)
            or not isinstance(self.concurrency, int)
            or self.concurrency < 1
        ):
            raise startup_error(
                JOBS_CONFIG,
                f"{where}: concurrency= must be an integer >= 1, got {self.concurrency!r}",
                option="concurrency",
            )
        if self.lease is not None:
            _positive("lease", self.lease, where=where)
        _positive("poll_interval", self.poll_interval, where=where)
        if (
            isinstance(self.drain_timeout, bool)
            or not isinstance(self.drain_timeout, (int, float))
            or self.drain_timeout < 0
        ):
            raise startup_error(
                JOBS_CONFIG,
                f"{where}: drain_timeout= must be a number of seconds >= 0, got {self.drain_timeout!r}",
                option="drain_timeout",
            )
        if self.thread_limit is not None and (
            isinstance(self.thread_limit, bool)
            or not isinstance(self.thread_limit, int)
            or self.thread_limit < 1
        ):
            raise startup_error(
                JOBS_CONFIG,
                f"{where}: thread_limit= must be an integer >= 1, got {self.thread_limit!r}",
                option="thread_limit",
            )
        self.weights()  # validates

    def weights(self) -> tuple[tuple[str, int], ...] | None:
        """``((queue, weight), ...)`` or ``None`` for "every queue"."""
        if self.queues is None:
            return None
        if isinstance(self.queues, str):
            raise startup_error(
                JOBS_CONFIG,
                f"Workers: queues= takes a list or dict of names, got the string {self.queues!r}",
                option="queues",
            )
        pairs = (
            self.queues.items()
            if isinstance(self.queues, Mapping)
            else ((q, 1) for q in self.queues)
        )
        out: list[tuple[str, int]] = []
        for queue, weight in pairs:
            check_queue_name(queue, where="Workers", option="queues")
            if isinstance(weight, bool) or not isinstance(weight, int) or weight < 1:
                raise startup_error(
                    JOBS_CONFIG,
                    f"Workers: the weight of queue {queue!r} must be an integer >= 1, got {weight!r}",
                    option="queues",
                )
            out.append((queue, weight))
        if not out:
            raise startup_error(
                JOBS_CONFIG,
                "Workers: queues= must name at least one queue (or be None for all)",
                option="queues",
            )
        return tuple(dict(out).items())


@dataclass(frozen=True, slots=True)
class JobsSettings:
    """The resolved options of one ``JobsModule`` (an injectable value; read-only)."""

    default_queue: str
    lease: float
    poll_interval: float
    clock: Clock
    request_context: RequestContextAdapter
    telemetry: JobsTelemetry = field(default_factory=NullJobsTelemetry)
    embedded_workers: Workers | None = None
    keep_results: int = 10_000


@dataclass(frozen=True, slots=True)
class JobsBundle:
    """What a generated ``JobsModule`` class carries so the app can be validated without starting it."""

    registry: JobRegistry
    settings: JobsSettings
