"""``@job``, :class:`JobMeta` and :class:`Unique` (private; public through ``lauren_jobs``).

``@job(...)`` validates its arguments, attaches a :class:`JobMeta` to the
payload class's own ``__dict__`` (``__lauren_job__``) and returns the class
unchanged. Following lauren's strict-inheritance rule, a subclass of a job
payload is *not* a job unless it is decorated again.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, TypeVar

from lauren import reject_bare_usage
from lauren.exceptions import DecoratorUsageError

from ._backoff import Backoff

C = TypeVar("C", bound=type)

#: Marker attribute set on a payload class's own ``__dict__`` by :func:`job`.
JOB_META = "__lauren_job__"

_DEFAULT_BACKOFF = Backoff.exponential()
_NAME_LIMIT = 200


@dataclass(frozen=True, slots=True)
class Unique:
    """De-duplication policy for a job type: ``unique=Unique(key=..., ttl=...)``.

    ``key`` maps a payload to a string; two jobs with the same name and key
    within ``ttl`` are duplicates, including already-finished jobs until expiry.
    TTL starts when the backend successfully accepts the first enqueue. ``ignore``
    returns the existing job reference; ``reject`` raises ``ValueError``.

    Atomic enforcement is provided by backends implementing ``push_unique``.
    """

    key: Callable[[Any], str]
    ttl: timedelta
    on_conflict: Literal["ignore", "reject"] = "ignore"

    def __post_init__(self) -> None:
        if not callable(self.key):
            raise DecoratorUsageError(
                f"Unique(key=) must be a callable payload -> str, got {self.key!r}",
                detail={"helper": "Unique", "option": "key"},
            )
        if not isinstance(self.ttl, timedelta) or self.ttl <= timedelta(0):
            raise DecoratorUsageError(
                f"Unique(ttl=) must be a positive timedelta, got {self.ttl!r}",
                detail={"helper": "Unique", "option": "ttl"},
            )
        if self.on_conflict not in ("ignore", "reject"):
            raise DecoratorUsageError(
                f"Unique(on_conflict=) must be 'ignore' or 'reject', got {self.on_conflict!r}",
                detail={"helper": "Unique", "option": "on_conflict"},
            )


@dataclass(frozen=True, slots=True)
class JobMeta:
    """Everything ``@job(...)`` recorded about a payload class."""

    name: str
    queue: str | None
    max_attempts: int
    backoff: Backoff
    timeout: float | None
    unique: Unique | None
    priority: int
    retry_on: tuple[type[Exception], ...]
    discard_on: tuple[type[Exception], ...]
    lease: float | None
    version: int = 1
    upgrades: tuple[tuple[int, Callable[[Any], Any]], ...] = ()
    max_concurrency: int | None = None


def _usage(option: str, message: str, **detail: Any) -> DecoratorUsageError:
    return DecoratorUsageError(
        f"@job: {message}", detail={"decorator": "job", "option": option, **detail}
    )


def _check_name(value: Any, what: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or len(value) > _NAME_LIMIT
    ):
        raise _usage(
            what,
            f"{what}= must be a non-empty string without surrounding whitespace "
            f"(at most {_NAME_LIMIT} characters), got {value!r}",
        )
    if any(ch.isspace() for ch in value):
        raise _usage(what, f"{what}= must not contain whitespace, got {value!r}")
    return value


def _positive_seconds(option: str, value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, timedelta):
        value = value.total_seconds()
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise _usage(option, f"{option}= must be a number of seconds, got {value!r}")
    if value <= 0:
        raise _usage(option, f"{option}= must be greater than 0, got {value!r}")
    return float(value)


def _exception_tuple(option: str, value: Any) -> tuple[type[Exception], ...]:
    items = (value,) if isinstance(value, type) else tuple(value)
    for item in items:
        if not (isinstance(item, type) and issubclass(item, Exception)):
            raise _usage(option, f"{option}= must hold Exception subclasses, got {item!r}")
    return items


def job(
    *args: Any,
    name: str | None = None,
    queue: str | None = None,
    max_attempts: int = 3,
    backoff: Backoff | None = None,
    timeout: float | timedelta | None = None,
    unique: Unique | None = None,
    priority: int = 0,
    retry_on: type[Exception] | tuple[type[Exception], ...] = (Exception,),
    discard_on: type[Exception] | tuple[type[Exception], ...] = (),
    lease: float | timedelta | None = None,
    version: int = 1,
    upgrades: dict[int, Callable[[Any], Any]] | None = None,
    max_concurrency: int | None = None,
) -> Callable[[C], C]:
    """Mark a payload class as a durable job.

    The payload is plain data (a dataclass, ``TypedDict``, ``msgspec.Struct`` or
    pydantic model); the handler is an ``@on_job`` method on an ``@injectable``::

        @job(queue="emails", max_attempts=5, backoff=Backoff.exponential(initial=2.0))
        @dataclass(frozen=True)
        class SendWelcomeEmail:
            user_id: int

    * ``name`` pins the wire name (default ``module.QualName``); pin it so a
      refactor does not orphan queued jobs.
    * ``queue`` is where the job goes (default: the module's ``default_queue``).
    * ``max_attempts`` counts deliveries, including ones that crashed the worker.
    * ``backoff`` spaces retries (default: exponential from 1 s, capped at 300 s).
    * ``timeout`` bounds one execution in seconds (default: none).
    * ``retry_on`` / ``discard_on``: an exception matching ``discard_on`` kills
      the job at once; one that is not a ``retry_on`` match is not retried
      either. The default retries every ``Exception``.
    * ``lease`` overrides the worker lease for long jobs.
    * ``priority``: higher runs first within a queue.

    Must be called with parentheses. ``unique=`` is enforced atomically by
    supporting backends; see :class:`Unique`.
    """
    if args:
        reject_bare_usage("job", args[0])
        raise _usage("args", f"takes keyword options only, got positional {args!r}")

    chosen_name = None if name is None else _check_name(name, "name")
    chosen_queue = None if queue is None else _check_name(queue, "queue")
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
        raise _usage("max_attempts", f"max_attempts= must be an integer >= 1, got {max_attempts!r}")
    if isinstance(priority, bool) or not isinstance(priority, int):
        raise _usage("priority", f"priority= must be an integer, got {priority!r}")
    if backoff is not None and not isinstance(backoff, Backoff):
        raise _usage(
            "backoff",
            f"backoff= must be a Backoff (Backoff.exponential() / Backoff.fixed()), got {backoff!r}",
        )
    if unique is not None and not isinstance(unique, Unique):
        raise _usage("unique", f"unique= must be a Unique(...), got {unique!r}")
    if isinstance(version, bool) or not isinstance(version, int) or version < 1:
        raise _usage("version", "version= must be an integer >= 1")
    if max_concurrency is not None and (
        isinstance(max_concurrency, bool)
        or not isinstance(max_concurrency, int)
        or max_concurrency < 1
    ):
        raise _usage("max_concurrency", "max_concurrency= must be an integer >= 1")
    upgrade_items = {} if upgrades is None else upgrades
    if not isinstance(upgrade_items, dict) or any(
        isinstance(k, bool) or not isinstance(k, int) or k < 1 or k >= version or not callable(fn)
        for k, fn in upgrade_items.items()
    ):
        raise _usage("upgrades", "upgrades= must map prior versions to callable migrations")
    if set(upgrade_items) != set(range(1, version)):
        raise _usage("upgrades", "upgrades= must provide every migration from version 1 to version")
    meta_template: dict[str, Any] = {
        "queue": chosen_queue,
        "max_attempts": max_attempts,
        "backoff": backoff or _DEFAULT_BACKOFF,
        "timeout": _positive_seconds("timeout", timeout),
        "unique": unique,
        "priority": priority,
        "retry_on": _exception_tuple("retry_on", retry_on),
        "discard_on": _exception_tuple("discard_on", discard_on),
        "lease": _positive_seconds("lease", lease),
        "version": version,
        "upgrades": tuple(sorted(upgrade_items.items())),
        "max_concurrency": max_concurrency,
    }

    def decorator(cls: C) -> C:
        if not isinstance(cls, type):
            raise _usage("target", f"decorates a payload class, got {cls!r}", target=repr(cls))
        resolved = chosen_name or f"{cls.__module__}.{cls.__qualname__.rsplit('<locals>.', 1)[-1]}"
        setattr(cls, JOB_META, JobMeta(name=resolved, **meta_template))
        return cls

    return decorator


def get_job_meta(cls: Any) -> JobMeta | None:
    """The :class:`JobMeta` declared on ``cls`` itself (never inherited), else ``None``."""
    if not isinstance(cls, type):
        return None
    meta = cls.__dict__.get(JOB_META)
    return meta if isinstance(meta, JobMeta) else None
