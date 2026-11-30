"""Retry backoff policies (private; public through ``lauren_jobs``)."""

from __future__ import annotations

import math
import random
from dataclasses import dataclass
from typing import Literal

from lauren.exceptions import DecoratorUsageError


def _usage(message: str, **detail: object) -> DecoratorUsageError:
    return DecoratorUsageError(message, detail={"helper": "Backoff", **detail})


def _positive(option: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise _usage(f"Backoff: {option}= must be a number of seconds, got {value!r}", option=option)
    if value <= 0:
        raise _usage(f"Backoff: {option}= must be greater than 0, got {value!r}", option=option)
    return float(value)


@dataclass(frozen=True, slots=True)
class Backoff:
    """How long to wait before retrying a failed job.

    Build one with :meth:`exponential` or :meth:`fixed`::

        Backoff.exponential(initial=2.0, factor=2.0, max=600.0, jitter=0.1)
        Backoff.fixed(30.0)

    :meth:`delay` takes the number of the attempt that just failed (1-based).
    The result is ``initial * factor ** (attempt - 1)`` capped at ``max``,
    then spread by ``jitter`` (a fraction: ``0.1`` is plus or minus 10 %), and
    never exceeds ``max``.
    """

    kind: Literal["exponential", "fixed"]
    initial: float
    factor: float
    max: float
    jitter: float

    @classmethod
    def exponential(
        cls,
        initial: float = 1.0,
        factor: float = 2.0,
        max: float = 300.0,  # noqa: A002 - the public keyword is part of the documented API
        jitter: float = 0.1,
    ) -> Backoff:
        """Grow the delay by ``factor`` each attempt, from ``initial`` up to ``max`` seconds."""
        first = _positive("initial", initial)
        grow = _positive("factor", factor)
        if grow < 1.0:
            raise _usage(f"Backoff: factor= must be at least 1, got {factor!r}", option="factor")
        cap = _positive("max", max)
        if cap < first:
            raise _usage(f"Backoff: max= ({max!r}) must be >= initial= ({initial!r})", option="max")
        return cls("exponential", first, grow, cap, _jitter(jitter))

    @classmethod
    def fixed(cls, delay: float = 30.0, jitter: float = 0.0) -> Backoff:
        """Wait ``delay`` seconds before every retry."""
        seconds = _positive("delay", delay)
        return cls("fixed", seconds, 1.0, seconds, _jitter(jitter))

    def delay(self, attempt: int, rng: random.Random | None = None) -> float:
        """Seconds to wait after attempt number ``attempt`` (1-based) failed."""
        step = max(int(attempt), 1) - 1
        try:
            base = self.initial * self.factor**step
        except OverflowError:
            base = self.max
        base = min(base, self.max)
        if self.jitter:
            draw = (rng or random).random()
            base = min(base * (1.0 + self.jitter * (2.0 * draw - 1.0)), self.max)
        return base


def _jitter(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise _usage(f"Backoff: jitter= must be a number between 0 and 1, got {value!r}", option="jitter")
    if not 0.0 <= value <= 1.0:
        raise _usage(f"Backoff: jitter= must be between 0 and 1, got {value!r}", option="jitter")
    return float(value)
