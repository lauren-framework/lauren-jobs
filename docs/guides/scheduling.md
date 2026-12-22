# Scheduling

## Delays and `run_at`

```python
await queue.enqueue(job, delay=timedelta(minutes=10))
await queue.enqueue(job, run_at=datetime(2030, 1, 1, 9, 0, tzinfo=UTC))
```

The job is `scheduled` until due, then promoted to `queued` by the backend. `run_at` must be
timezone-aware; `delay` and `run_at` are mutually exclusive.

## Retry timing

A failed attempt that will retry goes back to `scheduled` at `now + backoff.delay(attempt)`, or at
`RetryJob(after=...)` when the handler asks. See [Defining jobs](defining-jobs.md#backoff).

## The clock

Delays, leases, backoff and timeouts read time from a `lauren.scheduling.Clock`. Pass a
`ManualClock` as `JobsModule.for_root(clock=...)` (or use `for_testing()`) and tests never sleep.

## Recurring schedules

`@schedule(cron=..., tz=...)` or `@schedule(every=...)` declares a recurring payload. Include the
class in `JobsModule.for_root(jobs=[...])` alongside its `@on_job` handler. When the application
starts, its runtime discovers registered schedules, competes for a backend-backed leader lease,
and enqueues due occurrences. The scheduler stops with the application. This works with Memory,
Redis, and Postgres backends; Memory coordination is process-local, while Redis/Postgres coordinate
across application processes sharing the same backend storage.

Schedule cursors and occurrence records are persisted together under a token-fenced lease, so a
crash/retry does not enqueue a second job for the same schedule occurrence. Delivery of the resulting
job is still **at-least-once**; handlers should be idempotent. Occurrences more than five minutes
late are skipped; when several occurrences are due within that grace period, only the latest is
enqueued. Cron uses standard day-of-month OR weekday matching when both fields are restricted.
Nonexistent local times at daylight-saving transitions are skipped; repeated local times run once.

## Backend support

| Feature | Behavior |
|---|---|
| `Schedule` and `@schedule` | Recurring enqueueing with persisted cursor and distributed leadership |
| Scheduler backends | Memory (process-local), Redis and Postgres (shared across processes) |
| Enforced uniqueness (`Unique`) | Atomic backend enforcement with TTL; Memory and Redis |
| `keep_results`, `JobQueue.wait()` | Configurable terminal-record retention and terminal-state waiting |
| `JobsAdminModule` | Adds `jobs:purge-dead` for supporting backends |

Payload schema versioning uses `@job(version=..., upgrades=...)` (plural `upgrades`).
