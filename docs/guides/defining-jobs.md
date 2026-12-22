# Defining jobs

A job has two halves: a **payload** (plain data, marked with `@job`) and a **handler** (a method
marked with `@on_job` on an ordinary `@injectable` provider).

```python
from dataclasses import dataclass

from lauren import injectable
from lauren_jobs import Backoff, JobContext, job, on_job


@job(
    name="welcome-email",
    queue="emails",
    max_attempts=5,
    backoff=Backoff.exponential(initial=2.0, factor=2.0, max=600.0, jitter=0.1),
    timeout=30.0,
)
@dataclass(frozen=True)
class SendWelcomeEmail:
    user_id: int


@injectable()
class EmailJobs:
    def __init__(self, mailer: Mailer, users: UserRepository) -> None:
        self._mailer = mailer
        self._users = users

    @on_job(SendWelcomeEmail)
    async def send_welcome(self, job: SendWelcomeEmail, ctx: JobContext) -> None:
        user = await self._users.get(job.user_id)
        await self._mailer.send_welcome(user.email)
```

## `@job(...)`

It attaches a `JobMeta` to the payload class (`__lauren_job__`, read from the class's own
`__dict__`) and returns the class unchanged. It must be called with parentheses; bare `@job` raises
`DecoratorUsageError`. A subclass of a job payload is **not** a job unless decorated again.

| Option | Default | Meaning |
|---|---|---|
| `name` | `module.QualName` | Wire name. Pin it so a refactor does not orphan queued jobs. |
| `queue` | module `default_queue` | Where the job goes. |
| `max_attempts` | `3` | Deliveries allowed, including ones that crashed the worker. |
| `backoff` | `Backoff.exponential()` | Spacing of retries. |
| `timeout` | none | Seconds one execution may take (`float` or `timedelta`). |
| `priority` | `0` | Higher runs first within a queue. |
| `retry_on` | `(Exception,)` | Exceptions worth retrying. |
| `discard_on` | `()` | Exceptions that kill the job immediately. |
| `lease` | worker lease | Per-job lease override for long jobs. |
| `max_concurrency` | none | Limit simultaneously running deliveries of this job type across workers sharing a backend. |
| `version` | `1` | Current payload schema version. |
| `upgrades` | none | Consecutive version-to-version payload migration functions. |
| `unique` | none | De-duplication policy, see [Uniqueness](#uniqueness). |

Payloads may be dataclasses, `TypedDict`, `NamedTuple`, `msgspec.Struct` or pydantic models: whatever
Lauren validates natively. They are encoded as compact JSON (no pickle) and decoded again when a worker
fetches them. A payload that no longer decodes goes `dead` with error code `payload_invalid`; it never
crashes the worker. A `TypedDict` value is a plain `dict` at run time, so enqueue it with
`queue.enqueue(value, job=MyTypedDict)`.

### Payload schema upgrades

Bump `version` when changing the shape of an already-enqueued payload. Declare one pure migration
function for each step, keyed by the version it accepts; Lauren applies them in order before validating
the current payload type:

```python
@job(
    version=3,
    upgrades={
        1: lambda data: {**data, "currency": "USD"},
        2: lambda data: {**data, "amount_cents": int(data.pop("amount") * 100)},
    },
)
@dataclass(frozen=True)
class ChargeInvoice:
    amount_cents: int
    currency: str
```

The `upgrades` mapping must cover every step from version 1 to `version - 1`. Stored payloads without a
version marker are treated as version 1 for compatibility; unsupported future versions and invalid
migrations fail payload decoding and follow the normal `payload_invalid` dead-letter path.

### Uniqueness

```python
from datetime import timedelta

from lauren_jobs import Unique


@job(unique=Unique(key=lambda payload: str(payload.user_id), ttl=timedelta(hours=1)))
@dataclass(frozen=True)
class SyncUser:
    user_id: int
```

Two jobs of the same name and key within `ttl` are duplicates. The window starts at the first enqueue
and lasts the whole `ttl`, even when the first job has finished. With `on_conflict="ignore"` (the default)
`enqueue` returns a reference to the first job; with `"reject"` it raises `ValueError` and stores nothing.
Uniqueness suppresses duplicate **enqueues**; the job itself is still delivered at least once.

### Backoff

```python
Backoff.exponential(initial=1.0, factor=2.0, max=300.0, jitter=0.1)  # the default
Backoff.fixed(30.0)
```

`backoff.delay(n)` is the wait after attempt `n` (1-based) failed: `initial * factor ** (n - 1)`
capped at `max`, spread by `jitter` (`0.1` is plus or minus 10 %), never above `max`.

## `@on_job(JobType)`

The handler's signature is `(self, job: JobType)` or `(self, job: JobType, ctx: JobContext)`. It may be
`async` or plain (a plain handler runs on a worker thread, bounded by `Workers(thread_limit=...)`).
Exactly one handler may exist per job type, and it must live on a provider visible to the module that
imports `JobsModule`. Every handler is resolved in a fresh unit-of-work DI scope, so `Scope.REQUEST`
providers (database sessions, per-job caches) are created per execution and torn down afterwards.

A handler class that depends on `Scope.REQUEST` providers must itself be
`@injectable(scope=Scope.REQUEST)`; a default singleton `@injectable()` handler that injects one
raises `DIScopeViolationError` at startup. Each execution resolves the handler inside a fresh
`app.scope("job:<name>")` unit of work, torn down afterwards.

```python
@injectable(scope=Scope.REQUEST)
class ReportJobs:
    def __init__(self, session: DbSession) -> None:  # DbSession is Scope.REQUEST
        self._session = session
```

## The explicit registry

```python
JobsModule.for_root(jobs=[SendWelcomeEmail, NightlyCleanup])
```

`jobs=[...]` is an allow-list. At startup, every listed type must have its own `@job` and a unique
name, exactly one handler, a valid signature and a payload type that can produce a decoder; every
`@on_job` handler must target a listed type. Violations raise `StartupError` whose
`detail["reason"]` is one of `jobs_unregistered_type`, `jobs_duplicate_name`, `jobs_missing_handler`,
`jobs_ambiguous_handler`, `jobs_bad_handler_signature`, `jobs_bad_payload`, `jobs_config`.

Some checks run when `JobsModule.for_root(...)` is called; the ones that need the provider graph run
at `app.startup()`. To get them right after `LaurenFactory.create(...)` (a CI smoke test, a worker
entry point) call `validate_jobs(app)`.

## `JobContext`

| Member | Meaning |
|---|---|
| `job_id`, `name`, `queue` | Identity |
| `attempt`, `max_attempts` | Delivery number (1-based) and the limit |
| `enqueued_at` | Aware UTC |
| `request_id`, `traceparent` | Correlation passed at enqueue time (see below) |
| `cancelled` | Cooperative flag: set by `JobQueue.cancel`, a lost lease or a timeout |
| `await heartbeat()` | Extend the lease now (long jobs) |

Cancellation is cooperative: an async handler is cancelled on timeout, but a sync handler cannot be
interrupted: after a timeout or a drain its thread keeps running while the job is retried elsewhere. Poll
`ctx.cancelled` between steps, and prefer async handlers for anything slow.

## Retries, discards and failures

```python
from datetime import timedelta
from lauren_jobs import DiscardJob, RetryJob

raise RetryJob("rate limited", after=timedelta(minutes=5))  # retry later, overriding the backoff
raise DiscardJob("user deleted")  # dead now, no retry
```

Any other exception is a failure: retried with the job's backoff unless it matches `discard_on` or is
not a `retry_on` match, until `max_attempts` is used up, when the job goes `dead`. A handler that
exceeds `timeout` fails with `JobTimeoutError` (error code `timeout`) and is retried like any failure.
Dead jobs are kept until you replay them: see `jobs:dead` and `jobs:retry-dead` in
[Workers](workers.md).

## Enqueueing

```python
from datetime import datetime, timedelta, UTC
from lauren_jobs import JobQueue

ref = await queue.enqueue(SendWelcomeEmail(user_id=1))
ref = await queue.enqueue(SendWelcomeEmail(user_id=1), delay=timedelta(seconds=30))
ref = await queue.enqueue(SendWelcomeEmail(user_id=1), run_at=datetime(2030, 1, 1, tzinfo=UTC))
refs = await queue.enqueue_many([SendWelcomeEmail(1), SendWelcomeEmail(2)], queue="emails")
record = await queue.get(ref.id)  # JobRecord: state, attempts, last_error, decoded payload
await queue.cancel(ref.id)  # scheduled/queued: cancelled; running: ctx.cancelled turns True
```

`enqueue` raises `TypeError` for a payload whose type is not in `jobs=[...]`. `delay` and `run_at` are
mutually exclusive. Job states: `scheduled` -> `queued` -> `running` -> `succeeded`; a failed attempt that
will retry returns to `scheduled`; `dead`; `cancelled` from any non-terminal state.

### Request context

A job enqueued while a request is handled keeps that request's id and trace: they are stored with the job,
readable as `ctx.request_id` and `ctx.traceparent`, and lauren's own `current_context()` is active in the
handler with `kind == "job"`. Pass `request_id=` / `traceparent=` to `enqueue` to set them yourself, give
`JobsModule.for_root(request_context=...)` your own `RequestContextAdapter`, or pass
`NullRequestContextAdapter()` to turn propagation off.

## Idempotency checklist

Delivery is at-least-once. A handler can run again after a crash, a lost lease, a timeout or a manual
replay. Before shipping a handler, check:

- [ ] Running it twice with the same payload leaves the same final state.
- [ ] Side effects to other systems carry an idempotency key (for example `ctx.job_id`) or are
      guarded by a "already done" check.
- [ ] State that marks completion is written in the same transaction as the effect, or after it and
      re-checked at the start.
- [ ] It tolerates its input having changed or been deleted since enqueue (`DiscardJob` when the
      target is gone).
- [ ] `timeout` and `lease` are longer than the slowest normal run; long jobs call
      `await ctx.heartbeat()`.
- [ ] `max_attempts` and `backoff` suit the downstream system's recovery time.
