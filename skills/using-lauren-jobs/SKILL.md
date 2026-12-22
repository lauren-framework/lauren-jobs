---
name: using-lauren-jobs
description: Define, enqueue, schedule, run and test durable background jobs in a Lauren application with lauren-jobs (typed payloads, @on_job handlers with DI, retries, cron, workers, Redis and PostgreSQL backends). Use when work must survive a restart, be retried, run later or recur, or when a jobs_* StartupError appears
version: "1.0"
---

# Using lauren-jobs

Use `lauren-jobs` for work that must survive a restart, be retried or run later. Use core
`BackgroundTasks` for cheap after-response work that may be lost. **Delivery is at-least-once:
write idempotent handlers.**

## Install

```bash
pip install lauren-jobs              # needs lauren>=1.14.0
pip install "lauren-jobs[redis]"     # or [postgres], [otel]
```

## Define a job and its handler

```python
from dataclasses import dataclass
from lauren import injectable
from lauren_jobs import Backoff, JobContext, job, on_job


@job(
    name="welcome-email",
    queue="emails",
    max_attempts=5,
    backoff=Backoff.exponential(initial=2.0, max=600.0),
    timeout=30.0,
)
@dataclass(frozen=True)
class SendWelcomeEmail:
    user_id: int


@injectable()
class EmailJobs:
    def __init__(self, mailer: Mailer) -> None:
        self._mailer = mailer

    @on_job(SendWelcomeEmail)  # (self, job: T[, ctx: JobContext]) only
    async def send(self, job: SendWelcomeEmail, ctx: JobContext) -> None:
        await self._mailer.send_welcome(job.user_id)
```

A handler class that injects `Scope.REQUEST` providers (db sessions, per-job caches) must be
`@injectable(scope=Scope.REQUEST)`; a singleton `@injectable()` handler doing so raises
`DIScopeViolationError` at startup. Each run resolves the handler in a fresh `app.scope("job:<name>")`.

Rules: `@job(...)` and `@on_job(T)` are always called with arguments; one handler per job type;
pin `name=` so refactors do not orphan queued jobs; a subclass of a payload is not a job unless
decorated again.

## Wire into a module

```python
from lauren import module
from lauren_jobs import JobsModule, Workers


@module(
    imports=[
        JobsModule.for_root(
            jobs=[SendWelcomeEmail],  # explicit allow-list
            embedded_workers=Workers(queues=["emails"], concurrency=4),
        )
    ],
    providers=[EmailJobs],
)
class AppModule: ...
```

Default backend is `MemoryJobBackend` (not durable, not shared). In production pass
`backend=RedisJobBackend(url=..., namespace="shop")` from `lauren_jobs.backends.redis` or
`PostgresJobBackend(dsn=..., table="shop_jobs")` from `lauren_jobs.backends.postgres`. Import `JobsModule` once per app.
`JobsModule.for_root_async(backend_factory=..., injects=[...], imports=[...])` builds the backend
through DI.

## Enqueue

```python
from lauren_jobs import JobQueue

ref = await queue.enqueue(SendWelcomeEmail(user_id=1), delay=timedelta(seconds=30))
record = await queue.get(ref.id)  # state, attempt, last_error
await queue.cancel(ref.id)
```

`queue: JobQueue` is constructor-injected. Unregistered payload type -> `TypeError`. `TypedDict` payloads
need `job=`.

The job keeps the request id and trace of the request that enqueued it.

## Recurring, unique and capped jobs

```python
from datetime import timedelta
from lauren_jobs import Unique, schedule


@job(name="nightly-cleanup", max_concurrency=1)
@schedule(cron="30 2 * * *", tz="Europe/Paris")  # or every=300
@dataclass(frozen=True)
class NightlyCleanup:  # no required fields
    pass


@job(unique=Unique(key=lambda p: str(p.user_id), ttl=timedelta(hours=1)))
@dataclass(frozen=True)
class SyncUser:
    user_id: int
```

One leader per backend enqueues each occurrence once; delivery is still at-least-once.

## Control flow in handlers

`raise RetryJob("why", after=timedelta(minutes=5))`, `raise DiscardJob("why")`; anything else retries
with backoff until `max_attempts`, then the job is `dead`. `await ctx.heartbeat()` for long jobs;
poll `ctx.cancelled` in sync handlers.

## Run workers

- Embedded: `embedded_workers=Workers(...)` (hosted service in the web process).
- Separate process: `python -m lauren_jobs work app.main:AppModule --queues emails -c 10`
  (needs a shared backend; the memory backend is refused unless `--allow-private-backend`).
- Commands: `jobs:status`, `jobs:dead`, `jobs:retry-dead`, `jobs:cancel`, `jobs:work`; `jobs:purge-dead` with `JobsAdminModule`.
  Dead jobs are never deleted automatically.
- Fail fast: `validate_jobs(app)` right after `LaurenFactory.create`.
- Custom `SignalBus`: call `attach_signals(bus)` before `LaurenFactory.create(..., signals=bus)`.

## Test

```python
@module(
    imports=[JobsModule.for_testing(jobs=[SendWelcomeEmail])], providers=[EmailJobs, FakeMailer]
)
class TestAppModule: ...


jobs = await app.container.resolve(JobsTester)  # lauren_jobs.testing
await queue.enqueue(SendWelcomeEmail(1))
await jobs.drain()  # real handlers, real DI
await jobs.fast_forward()  # retries/delays via the fake clock
assert jobs.succeeded and not jobs.dead
```

Run the test files that cover the change, not the full suite: that is CI's job.

## Not available

Exactly-once execution, enqueueing inside your own database transaction, push wake-ups across processes.

## Common errors

| Error | Fix |
|---|---|
| `StartupError` `jobs_missing_handler` / `jobs_ambiguous_handler` | Exactly one `@on_job` per listed job, on a visible provider |
| `StartupError` `jobs_bad_handler_signature` | `(self, job: T[, ctx: JobContext])` |
| `StartupError` `jobs_unregistered_type` | Add `@job(...)`; list the type in `jobs=[...]` |
| "JobsRuntime is not attached to an app" | Custom bus: `attach_signals(bus)` |
