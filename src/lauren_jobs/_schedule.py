"""Pure recurring-schedule definitions and occurrence calculations.

This module does not persist schedules, enqueue jobs, or provide a distributed
leader lock. Those responsibilities belong to a future scheduler/backend layer.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from lauren.exceptions import DecoratorUsageError

SCHEDULE_META = "__lauren_schedule__"
C = TypeVar("C", bound=type)


def _cron_field(field: str, minimum: int, maximum: int) -> frozenset[int]:
    values: set[int] = set()
    for part in field.split(","):
        base, slash, step_text = part.partition("/")
        if slash:
            if not step_text.isdigit() or int(step_text) < 1:
                raise ValueError("step must be a positive integer")
            step = int(step_text)
        else:
            step = 1
        if base == "*":
            start, end = minimum, maximum
        elif "-" in base:
            ends = base.split("-")
            if len(ends) != 2 or not all(item.isdigit() for item in ends):
                raise ValueError("invalid range")
            start, end = map(int, ends)
        elif base.isdigit():
            start = end = int(base)
        else:
            raise ValueError("invalid field")
        if start < minimum or end > maximum or start > end:
            raise ValueError("field out of range")
        values.update(range(start, end + 1, step))
    if not values:
        raise ValueError("empty field")
    return frozenset(values)


def _parse_cron(expression: str) -> tuple[frozenset[int], ...]:
    if not isinstance(expression, str) or len(expression.split()) != 5:
        raise ValueError("cron must contain five fields")
    minute, hour, day, month, weekday = expression.split()
    return (
        _cron_field(minute, 0, 59),
        _cron_field(hour, 0, 23),
        _cron_field(day, 1, 31),
        _cron_field(month, 1, 12),
        _cron_field(weekday, 0, 7),
    )


@dataclass(frozen=True, slots=True)
class Schedule:
    """A recurring payload definition, using either five-field cron or an interval."""

    payload: Any
    cron: str | None = None
    tz: str = "UTC"
    every: timedelta | float | int | None = None

    def __post_init__(self) -> None:
        if (self.cron is None) == (self.every is None):
            raise DecoratorUsageError("Schedule requires exactly one of cron= or every=")
        try:
            ZoneInfo(self.tz)
        except (ZoneInfoNotFoundError, TypeError) as exc:
            raise DecoratorUsageError(f"Invalid schedule timezone: {self.tz!r}") from exc
        if self.cron is not None:
            try:
                _parse_cron(self.cron)
            except (TypeError, ValueError) as exc:
                raise DecoratorUsageError(f"Invalid cron expression: {self.cron!r}") from exc
        else:
            value = self.every
            seconds = value.total_seconds() if isinstance(value, timedelta) else value
            if (
                isinstance(seconds, bool)
                or not isinstance(seconds, (int, float))
                or not math.isfinite(seconds)
                or seconds <= 0
            ):
                raise DecoratorUsageError("Schedule every= must be a positive interval")
            object.__setattr__(self, "every", timedelta(seconds=seconds))

    def next_after(self, instant: datetime) -> datetime:
        """Return the first scheduled instant strictly later than aware ``instant``."""
        if instant.tzinfo is None or instant.utcoffset() is None:
            raise ValueError("instant must be timezone-aware")
        instant_utc = instant.astimezone(UTC)
        if self.every is not None:
            assert isinstance(self.every, timedelta)
            return instant_utc + self.every
        assert self.cron is not None
        minutes, hours, days, months, weekdays = _parse_cron(self.cron)
        zone = ZoneInfo(self.tz)
        candidate = instant_utc.replace(second=0, microsecond=0) + timedelta(minutes=1)
        day_text = self.cron.split()[2]
        weekday_text = self.cron.split()[4]
        day_wild = day_text == "*"
        weekday_wild = weekday_text == "*"
        seen_local: set[tuple[int, int, int, int, int]] = set()
        # Search UTC minutes: gaps have no candidates; a repeated wall minute is emitted once.
        for _ in range(60 * 24 * 366 * 8):
            local = candidate.astimezone(zone)
            cron_weekday = (local.weekday() + 1) % 7
            day_match = local.day in days
            weekday_match = cron_weekday in weekdays or (cron_weekday == 0 and 7 in weekdays)
            calendar_match = (
                day_match if weekday_wild else weekday_match if day_wild
                else day_match or weekday_match
            )
            local_key = (local.year, local.month, local.day, local.hour, local.minute)
            if (
                local.minute in minutes and local.hour in hours and local.month in months
                and calendar_match and local_key not in seen_local
            ):
                return candidate
            seen_local.add(local_key)
            candidate += timedelta(minutes=1)
        raise ValueError("cron has no occurrence in the next eight years")

    def occurrence_key(self, occurrence: datetime) -> str:
        """Stable key for one scheduled instant (same definition and instant => same key)."""
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        identity = {
            "cron": self.cron,
            "every": self.every.total_seconds() if isinstance(self.every, timedelta) else None,
            "tz": self.tz,
            "at": occurrence.astimezone(UTC).isoformat(),
        }
        return hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()

    def due_after(
        self,
        last_occurrence: datetime | None,
        now: datetime,
        grace: timedelta = timedelta(minutes=5),
    ) -> datetime | None:
        """Return the next occurrence only if due and within grace; otherwise None.

        A missed occurrence older than grace is skipped, not replayed. Callers must
        persist the cursor and coordinate workers independently.
        """
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        if not isinstance(grace, timedelta) or grace < timedelta(0):
            raise ValueError("grace must be a non-negative timedelta")
        candidate = (
            self.next_after(last_occurrence)
            if last_occurrence
            else self.next_after(now - timedelta(minutes=1))
        )
        if candidate <= now.astimezone(UTC) and now.astimezone(UTC) - candidate <= grace:
            return candidate
        return None


def schedule(
    *, cron: str | None = None, every: timedelta | float | int | None = None, tz: str = "UTC"
) -> Any:
    """Decorator sugar attaching a Schedule definition to a payload class."""

    def decorate(cls: C) -> C:
        if not isinstance(cls, type):
            raise DecoratorUsageError("@schedule decorates a payload class")
        setattr(cls, SCHEDULE_META, Schedule(cls, cron=cron, every=every, tz=tz))
        return cls

    return decorate


def get_schedule(cls: Any) -> Schedule | None:
    """Return schedule metadata declared directly on a class, never inherited."""
    value = cls.__dict__.get(SCHEDULE_META) if isinstance(cls, type) else None
    return value if isinstance(value, Schedule) else None
