"""Pure recurring-schedule definitions and occurrence calculations (private).

Persistence, leadership and enqueueing live in ``JobsRuntime`` and the backends.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from typing import Any, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from lauren.exceptions import DecoratorUsageError

SCHEDULE_META = "__lauren_schedule__"
#: An occurrence later than this (downtime, a paused process) is skipped, not replayed.
GRACE = timedelta(minutes=5)
_SEARCH_DAYS = 366 * 8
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
        _, _, day_text, _, weekday_text = self.cron.split()
        zone = ZoneInfo(self.tz)
        day = instant_utc.astimezone(zone).date()
        # Walk local calendar days, not minutes: a yearly schedule stays cheap enough to
        # evaluate on the event loop.
        for _ in range(_SEARCH_DAYS):
            if day.month in months:
                day_match = day.day in days
                cron_weekday = (day.weekday() + 1) % 7
                weekday_match = cron_weekday in weekdays or (cron_weekday == 0 and 7 in weekdays)
                if weekday_text == "*":
                    matches = day_match
                elif day_text == "*":
                    matches = weekday_match
                else:
                    matches = day_match or weekday_match
                if matches:
                    found = self._first_on(day, hours, minutes, zone, instant_utc)
                    if found is not None:
                        return found
            day += timedelta(days=1)
        raise ValueError("cron has no occurrence in the next eight years")

    @staticmethod
    def _first_on(
        day: date, hours: frozenset[int], minutes: frozenset[int], zone: ZoneInfo, after: datetime
    ) -> datetime | None:
        """The first matching instant of a local ``day`` strictly later than ``after``.

        A wall time skipped by a clock change does not exist and is left out; one
        that happens twice runs the first time only (``fold=0``).
        """
        # Existing wall times map to increasing instants, so the first hit is the earliest.
        for hour in sorted(hours):
            if datetime.combine(day, time(hour, 59), tzinfo=zone).astimezone(UTC) <= after:
                continue
            for minute in sorted(minutes):
                local = datetime.combine(day, time(hour, minute), tzinfo=zone)
                candidate = local.astimezone(UTC)
                exists = candidate.astimezone(zone).replace(tzinfo=None) == local.replace(
                    tzinfo=None
                )
                if exists and candidate > after:
                    return candidate
        return None

    def latest_due(
        self, cursor: datetime | None, now: datetime, grace: timedelta = GRACE
    ) -> datetime | None:
        """The newest occurrence in ``(cursor, now]``, or ``None`` when nothing is due.

        Older ones are never replayed. A cron occurrence later than ``grace`` is not
        reported at all; an interval one is, so that the caller can move its cursor
        and keep the phase. Without a cursor (the schedule was never seen before) an
        interval is due at once and a cron schedule waits for its next occurrence.
        """
        now = now.astimezone(UTC)
        if self.every is not None:
            assert isinstance(self.every, timedelta)
            if cursor is None:
                return now
            periods = (now - cursor) // self.every
            return cursor.astimezone(UTC) + periods * self.every if periods >= 1 else None
        # Occurrences are at least a minute apart, so this loop is bounded by the grace period.
        if cursor is None:
            return None
        start = max(now - grace - timedelta(microseconds=1), cursor.astimezone(UTC))
        latest: datetime | None = None
        candidate = self.next_after(start)
        while candidate <= now:
            latest = candidate
            candidate = self.next_after(candidate)
        return latest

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
        grace: timedelta = GRACE,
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
