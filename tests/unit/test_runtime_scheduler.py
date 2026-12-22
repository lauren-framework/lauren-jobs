from datetime import UTC, datetime, timedelta

from lauren_jobs._runtime import _latest_due_occurrence
from lauren_jobs._schedule import Schedule


def test_scheduler_selects_only_latest_occurrence_and_advances_stale_cursor() -> None:
    schedule = Schedule(None, cron="0 * * * *")
    now = datetime(2025, 1, 1, 10, 10, tzinfo=UTC)
    latest = _latest_due_occurrence(schedule, datetime(2025, 1, 1, 9, 0, tzinfo=UTC), now)
    assert latest == datetime(2025, 1, 1, 10, 0, tzinfo=UTC)
    assert now - latest > timedelta(minutes=5)


def test_scheduler_keeps_latest_occurrence_inside_grace() -> None:
    schedule = Schedule(None, cron="0 * * * *")
    now = datetime(2025, 1, 1, 10, 4, tzinfo=UTC)
    latest = _latest_due_occurrence(schedule, datetime(2025, 1, 1, 9, 0, tzinfo=UTC), now)
    assert latest == datetime(2025, 1, 1, 10, 0, tzinfo=UTC)
