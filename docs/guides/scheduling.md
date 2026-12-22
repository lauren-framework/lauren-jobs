# Scheduling

## Delays and `run_at`

```python
from datetime import UTC, datetime, timedelta

await queue.enqueue(payload, delay=timedelta(minutes=10))
await queue.enqueue(payload, run_at=datetime(2030, 1, 1, 9, 0, tzinfo=UTC))
```

The job is `scheduled` until due, then promoted to `queued` by the backend. `run_at` must be
timezone-aware; `delay` and `run_at` are mutually exclusive.

## Retry timing

A failed attempt that will retry goes back to `scheduled` at `now + backoff.delay(attempt)`, or at
`RetryJob(after=...)` when the handler asks. See [Defining jobs](defining-jobs.md#backoff).

## Recurring schedules

Put `@schedule` on a job's payload class. The class must be constructible without arguments:

```python
from dataclasses import dataclass

from lauren_jobs import job, schedule


@job(name="nightly-cleanup")
@schedule(cron="30 2 * * *", tz="Europe/Paris")
@dataclass(frozen=True)
class NightlyCleanup:
    pass


@job(name="refresh-rates")
@schedule(every=300)  # seconds, or a timedelta
@dataclass(frozen=True)
class RefreshRates:
    pass
```

List the class in `JobsModule.for_root(jobs=[...])` with its `@on_job` handler as usual. Every started
app competes for a leader lease in the backend; the leader enqueues due occurrences, and another
process takes over when it stops or its lease expires. A schedule that can never run fails at startup
with reason `jobs_bad_schedule`.

| Situation | What happens |
|---|---|
| First start of a cron schedule | Waits for the next occurrence |
| First start of an interval | Runs at once, then every interval |
| Restart with Redis or PostgreSQL | Continues where the schedule was |
| Restart with the memory backend | Counts as a first start |
| Several occurrences were missed | Only the latest is enqueued |
| The latest one is more than five minutes late | It is skipped |
| Local time skipped by daylight saving | Skipped |
| Local time repeated by daylight saving | Runs once |

An occurrence and its position are stored together, so failover enqueues each occurrence once. The
resulting job is still delivered **at least once**: keep the handler idempotent. The leader checks at
the `poll_interval`, so occurrences are enqueued up to that much late.

Cron has five fields (minute, hour, day of month, month, day of week) with `*`, ranges, lists and
steps. When both day fields are restricted, either one matching is enough.

## The clock

Time comes from a `lauren.scheduling.Clock`. Pass a `ManualClock` as `JobsModule.for_root(clock=...)`
(or use `for_testing()`) and tests never sleep. Redis and PostgreSQL use the server's clock for leases
and due times.
