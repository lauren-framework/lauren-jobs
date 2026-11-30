# Scheduling

## In 0.1.0

### Delays and `run_at`

```python
await queue.enqueue(job, delay=timedelta(minutes=10))
await queue.enqueue(job, run_at=datetime(2030, 1, 1, 9, 0, tzinfo=UTC))
```

The job is `scheduled` until due, then promoted to `queued` by the backend. `run_at` must be
timezone-aware; `delay` and `run_at` are mutually exclusive.

### Retry timing

A failed attempt that will retry goes back to `scheduled` at `now + backoff.delay(attempt)`, or at
`RetryJob(after=...)` when the handler asks. See [Defining jobs](defining-jobs.md#backoff).

### The clock

Delays, leases, backoff and timeouts read time from a `lauren.scheduling.Clock`. Pass a
`ManualClock` as `JobsModule.for_root(clock=...)` (or use `for_testing()`) and tests never sleep.

### Composing with `@cron`

Lauren's own `@cron` hosted services can call `queue.enqueue(...)` on a timer. That gives a recurring
job today, without leader election: with several web processes, every process fires. Use it only
when duplicates are harmless.

## Not in 0.1.0

These are explicitly deferred:

| Feature | Planned |
|---|---|
| Recurring `Schedule(payload, cron=..., tz=...)` / `every=` with a leader lock and misfire grace | 0.2.0 |
| Enforced uniqueness (`Unique(key=..., ttl=..., on_conflict=...)`) | 0.2.0 (with the Redis backend) |
| `keep_results` and `JobQueue.wait()` | 0.2.0 |
| `jobs:purge-dead`, `JobsAdminModule` | 0.2.0 |
| Redis backend | 0.2.0 |
| Postgres backend | 0.3.0 |
| Payload versioning (`@job(version=, upgrade=)`), per-job-type concurrency limits, OpenTelemetry spans | 0.3.0 |

`@job(unique=Unique(...))` and `enqueue(unique_key=...)` are accepted and recorded on the envelope so
code written now keeps working, but **duplicates are not suppressed** in 0.1.0; startup logs a warning
for every job that declares `unique=`.
