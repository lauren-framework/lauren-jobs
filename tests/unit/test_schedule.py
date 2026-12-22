from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from lauren.exceptions import DecoratorUsageError

from lauren_jobs._schedule import Schedule, get_schedule, schedule


def test_interval_next_occurrence_and_stable_key() -> None:
    definition = Schedule({"x": 1}, every=60)
    now = datetime(2025, 1, 1, tzinfo=UTC)
    occurrence = definition.next_after(now)
    assert occurrence == now + timedelta(minutes=1)
    assert definition.occurrence_key(occurrence) == definition.occurrence_key(occurrence)
    assert definition.occurrence_key(occurrence) != definition.occurrence_key(
        occurrence + timedelta(minutes=1)
    )


def test_interval_normalizes_numeric_and_timedelta_inputs() -> None:
    assert Schedule(None, every=30).every == timedelta(seconds=30)
    assert Schedule(None, every=timedelta(seconds=30)).every == timedelta(seconds=30)


@pytest.mark.parametrize("value", [True, False, float("inf"), float("nan"), "10", 0, -1])
def test_interval_rejects_nonpositive_or_nonnumeric_values(value: object) -> None:
    with pytest.raises(DecoratorUsageError):
        Schedule(None, every=cast(Any, value))


def test_cron_timezone_and_due_grace() -> None:
    definition = Schedule(None, cron="0 9 * * 1-5", tz="America/New_York")
    start = datetime(2025, 1, 3, 14, 59, tzinfo=UTC)
    run = definition.next_after(start)
    assert run == datetime(2025, 1, 6, 14, 0, tzinfo=UTC)
    assert definition.due_after(start, run + timedelta(minutes=2)) == run
    assert definition.due_after(start, run + timedelta(minutes=8)) is None


def test_cron_supports_steps_weekday_seven_and_skips_impossible_dates() -> None:
    sunday_midnight = Schedule(None, cron="0 0 * * 7")
    assert sunday_midnight.next_after(datetime(2025, 1, 4, 23, 59, tzinfo=UTC)) == datetime(
        2025, 1, 5, tzinfo=UTC
    )
    stepped = Schedule(None, cron="*/15 * * * *")
    assert stepped.next_after(datetime(2025, 1, 1, 12, 1, tzinfo=UTC)) == datetime(
        2025, 1, 1, 12, 15, tzinfo=UTC
    )
    impossible = Schedule(None, cron="0 0 31 2 *")
    with pytest.raises(ValueError, match="no occurrence"):
        impossible.next_after(datetime(2025, 1, 1, tzinfo=UTC))


@pytest.mark.parametrize(
    "factory",
    [
        lambda: Schedule("payload"),
        lambda: Schedule("payload", cron="* * * * *", every=10),
        lambda: Schedule("payload", cron="60 * * * *"),
        lambda: Schedule("payload", cron="bad"),
        lambda: Schedule("payload", every=0),
        lambda: Schedule("payload", cron="* * * * *", tz="No/Such_Zone"),
        lambda: Schedule("payload", cron=cast(Any, 5)),
        lambda: Schedule("payload", cron="1-3-5 * * * *"),
        lambda: Schedule("payload", cron="*/0 * * * *"),
    ],
)
def test_invalid_schedule_rejected(factory: Callable[[], Schedule]) -> None:
    with pytest.raises(DecoratorUsageError):
        factory()


def test_decorator_adds_noninherited_schedule_metadata() -> None:
    @schedule(every=30)
    class Payload:
        pass

    class Child(Payload):
        pass

    assert get_schedule(Payload) == Schedule(Payload, every=30)
    assert get_schedule(Child) is None
    assert get_schedule(object()) is None


def test_calculations_validate_awareness_grace_and_timezone_normalize_keys() -> None:
    definition = Schedule(None, every=10)
    with pytest.raises(ValueError, match="timezone-aware"):
        definition.next_after(datetime(2025, 1, 1))
    with pytest.raises(ValueError, match="timezone-aware"):
        definition.occurrence_key(datetime(2025, 1, 1))
    with pytest.raises(ValueError, match="timezone-aware"):
        definition.due_after(None, datetime(2025, 1, 1))
    now = datetime(2025, 1, 1, tzinfo=UTC)
    for grace in (-timedelta(seconds=1), 1):
        with pytest.raises(ValueError, match="grace"):
            definition.due_after(None, now, cast(Any, grace))
    instant = datetime(2025, 1, 1, tzinfo=UTC)
    assert definition.occurrence_key(instant) == definition.occurrence_key(
        instant.astimezone(__import__("datetime").timezone(timedelta(hours=2)))
    )
