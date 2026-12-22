# lauren-jobs API Reference

Complete API reference for `lauren_jobs`.

## Defining jobs


### `job`

```python
def job(*args: 'Any', name: 'str | None' = None, queue: 'str | None' = None, max_attempts: 'int' = 3, backoff: 'Backoff | None' = None, timeout: 'float | timedelta | None' = None, unique: 'Unique | None' = None, priority: 'int' = 0, retry_on: 'type[Exception] | tuple[type[Exception], ...]' = (<class 'Exception'>,), discard_on: 'type[Exception] | tuple[type[Exception], ...]' = (), lease: 'float | timedelta | None' = None, version: 'int' = 1, upgrades: 'dict[int, Callable[[Any], Any]] | None' = None, max_concurrency: 'int | None' = None) -> 'Callable[[C], C]'
```

Mark a payload class as a durable job.

The payload is plain data (a dataclass, ``TypedDict``, ``msgspec.Struct`` or
pydantic model); the handler is an ``@on_job`` method on an ``@injectable``::

    @job(queue="emails", max_attempts=5, backoff=Backoff.exponential(initial=2.0))
    @dataclass(frozen=True)
    class SendWelcomeEmail:
        user_id: int

* ``name`` pins the wire name (default ``module.QualName``); pin it so a
  refactor does not orphan queued jobs.
* ``queue`` is where the job goes (default: the module's ``default_queue``).
* ``max_attempts`` counts deliveries, including ones that crashed the worker.
* ``backoff`` spaces retries (default: exponential from 1 s, capped at 300 s).
* ``timeout`` bounds one execution in seconds (default: none).
* ``retry_on`` / ``discard_on``: an exception matching ``discard_on`` kills
  the job at once; one that is not a ``retry_on`` match is not retried
  either. The default retries every ``Exception``.
* ``lease`` overrides the worker lease for long jobs.
* ``priority``: higher runs first within a queue.

Must be called with parentheses. ``unique=`` is enforced atomically by
supporting backends; see :class:`Unique`.


### `on_job`

```python
def on_job(job_type: 'Any' = None) -> 'Callable[[F], F]'
```

Mark a method of an ``@injectable`` class as the handler of ``job_type``.

::

    @injectable()
    class EmailJobs:
        def __init__(self, mailer: Mailer) -> None: ...

        @on_job(SendWelcomeEmail)
        async def send_welcome(self, job: SendWelcomeEmail, ctx: JobContext) -> None: ...

The first parameter after ``self`` is annotated with the job type; an
optional second one is ``ctx: JobContext``; nothing else is allowed. The
method may be sync (it runs on a worker thread) or async. Exactly one
handler per job type is allowed; this is checked, with the rest of the
wiring, at startup. Must be called with the job class.


### `schedule`

```python
def schedule(*, cron: 'str | None' = None, every: 'timedelta | float | int | None' = None, tz: 'str' = 'UTC') -> 'Any'
```

Decorator sugar attaching a Schedule definition to a payload class.


### `get_schedule`

```python
def get_schedule(cls: 'Any') -> 'Schedule | None'
```

Return schedule metadata declared directly on a class, never inherited.


### `Schedule`

```python
class Schedule(payload: 'Any', cron: 'str | None' = None, tz: 'str' = 'UTC', every: 'timedelta | float | int | None' = None) -> None
```

A recurring payload definition, using either five-field cron or an interval.


### `JobMeta`

```python
class JobMeta(name: 'str', queue: 'str | None', max_attempts: 'int', backoff: 'Backoff', timeout: 'float | None', unique: 'Unique | None', priority: 'int', retry_on: 'tuple[type[Exception], ...]', discard_on: 'tuple[type[Exception], ...]', lease: 'float | None', version: 'int' = 1, upgrades: 'tuple[tuple[int, Callable[[Any], Any]], ...]' = (), max_concurrency: 'int | None' = None) -> None
```

Everything ``@job(...)`` recorded about a payload class.


### `OnJobMeta`

```python
class OnJobMeta(job_type: 'type') -> None
```

The job type an ``@on_job`` method handles.


### `Unique`

```python
class Unique(key: 'Callable[[Any], str]', ttl: 'timedelta', on_conflict: "Literal['ignore', 'reject']" = 'ignore') -> None
```

De-duplication policy for a job type: ``unique=Unique(key=..., ttl=...)``.

``key`` maps a payload to a string; two jobs with the same name and key
within ``ttl`` are duplicates, including already-finished jobs until expiry.
TTL starts when the backend successfully accepts the first enqueue. ``ignore``
returns the existing job reference; ``reject`` raises ``ValueError``.

Atomic enforcement is provided by backends implementing ``push_unique``.


### `Backoff`

```python
class Backoff(kind: "Literal['exponential', 'fixed']", initial: 'float', factor: 'float', max: 'float', jitter: 'float') -> None
```

How long to wait before retrying a failed job.

Build one with :meth:`exponential` or :meth:`fixed`::

    Backoff.exponential(initial=2.0, factor=2.0, max=600.0, jitter=0.1)
    Backoff.fixed(30.0)

:meth:`delay` takes the number of the attempt that just failed (1-based).
The result is ``initial * factor ** (attempt - 1)`` capped at ``max``,
then spread by ``jitter`` (a fraction: ``0.1`` is plus or minus 10 %), and
never exceeds ``max``.


### `JobContext`

```python
class JobContext(*, job_id: 'str', name: 'str', queue: 'str', attempt: 'int', max_attempts: 'int', enqueued_at: 'datetime', request_id: 'str | None' = None, traceparent: 'str | None' = None, heartbeat: 'Callable[[], Awaitable[None]] | None' = None) -> 'None'
```

The execution handle a handler receives as its optional second parameter::

    @on_job(SendWelcomeEmail)
    async def send(self, job: SendWelcomeEmail, ctx: JobContext) -> None:
        if ctx.attempt > 1:
            ...
        await ctx.heartbeat()          # a long job keeps its lease alive

* ``job_id``, ``name``, ``queue``: identity of the job.
* ``attempt`` (1-based) and ``max_attempts``; ``enqueued_at`` (aware UTC).
* ``request_id`` / ``traceparent``: correlation captured when the job was
  enqueued (``None`` unless the enqueuer passed them or a request-context
  adapter filled them in).
* ``cancelled``: ``True`` once the job was cancelled through
  ``JobQueue.cancel``, the lease was lost, or the execution timed out.
  Cancellation is cooperative: check it between steps (a sync handler,
  which cannot be interrupted, must poll it).
* ``await heartbeat()``: extend the lease now instead of waiting for the
  worker's periodic heartbeat (every ``lease / 3``).


## Control flow


### `RetryJob`

```python
class RetryJob(message: 'str' = '', *, after: 'timedelta | float | None' = None) -> 'None'
```

Raise from a handler to retry the job, optionally after a fixed delay.

``after`` (a ``timedelta`` or seconds) overrides the job's backoff for this
retry. The attempt still counts: when ``max_attempts`` is exhausted the job
goes ``dead`` instead.


### `DiscardJob`

```python
class DiscardJob(reason: 'str' = 'discarded') -> 'None'
```

Raise from a handler to stop the job for good: it goes ``dead`` without retrying.


### `JobTimeoutError`

```python
class JobTimeoutError(timeout: 'float') -> 'None'
```

A handler ran longer than the job's ``timeout``; recorded as a failure (retried by default).


## Enqueueing and inspecting


### `JobQueue`

```python
class JobQueue(runtime: 'JobsRuntime') -> 'None'
```

Enqueue, inspect and cancel jobs.

Inject it wherever you need to defer work::

    @controller("/users")
    class UserController:
        def __init__(self, queue: JobQueue) -> None:
            self._queue = queue

        @post("/")
        async def create(self, body: Json[CreateUser]) -> UserOut:
            user = await self._users.create(body)
            ref = await self._queue.enqueue(
                SendWelcomeEmail(user.id), delay=timedelta(seconds=30)
            )
            return UserOut.of(user, welcome_job_id=ref.id)

Delivery is **at-least-once**: a job may run more than once (a worker that
crashed mid-job, a lease that expired), so handlers must be idempotent.


### `JobRef`

```python
class JobRef(id: 'str', name: 'str', queue: 'str', state: 'JobState') -> None
```

What ``JobQueue.enqueue`` returns: enough to look the job up later.


### `JobRecord`

```python
class JobRecord(id: 'str', name: 'str', queue: 'str', state: 'JobState', attempt: 'int', max_attempts: 'int', priority: 'int', enqueued_at: 'datetime', run_at: 'datetime | None', started_at: 'datetime | None', finished_at: 'datetime | None', last_error: 'JobError | None', worker_id: 'str | None', lease_expires_at: 'datetime | None', cancel_requested: 'bool', payload_json: 'bytes', result: 'bytes | None' = None, request_id: 'str | None' = None, traceparent: 'str | None' = None, payload: 'Any' = None, payload_version: 'int' = 1) -> None
```

A job as a backend (or ``JobQueue.get``) reports it.

``payload`` is the decoded payload object when the job's type is known to
the caller (``JobQueue.get``, the test helpers) and ``None`` when it is not
(a backend reading on its own); ``payload_json`` is always the raw JSON.


### `JobState`

```python
class JobState(*values)
```

Where a job is in its life.

``scheduled -> queued -> running -> succeeded``. A failed attempt that will
be retried goes back to ``scheduled`` (with ``attempt >= 1`` and a
``last_error``); an exhausted or discarded job is ``dead``; ``cancelled``
is reachable from any non-terminal state.


### `JobError`

```python
class JobError(code: 'str', type: 'str', message: 'str', traceback: 'str | None' = None, at: 'datetime | None' = None) -> None
```

A summary of why an attempt failed (what ``JobRecord.last_error`` holds).

``code`` is one of :class:`JobErrorCode`; ``type`` the exception class path,
``message`` its text and ``traceback`` a truncated formatted traceback.


### `JobErrorCode`

```python
class JobErrorCode()
```

Stable ``JobError.code`` values.


### `JobRegistry`

```python
class JobRegistry(job_types: 'Iterable[type]', *, default_queue: 'str' = 'default') -> 'None'
```

The job types listed in ``JobsModule.for_root(jobs=[...])``, validated once.

Every entry must carry its own ``@job(...)`` (a subclass of a job payload is
not a job unless it is decorated again) and names must be unique. The
registry is immutable data, exported by ``JobsModule`` so providers can read
job metadata; it holds no per-app state.


## Module wiring


### `JobsModule`

```python
class JobsModule()
```

Wires durable background jobs into a Lauren app.

::

    @module(
        imports=[
            JobsModule.for_root(
                backend=MemoryJobBackend(),
                jobs=[SendWelcomeEmail],
                embedded_workers=Workers(queues=["emails"], concurrency=4),
            ),
        ],
        providers=[EmailJobs],
    )
    class AppModule: ...

The module exports :class:`~lauren_jobs.JobQueue`, :class:`~lauren_jobs.JobRegistry`
and the ``JobBackend``. Import it **once** per app.


### `JobsAdminModule`

```python
class JobsAdminModule()
```

Add operational admin commands to an existing jobs module without creating a backend.

Use ``JobsAdminModule.for_root(jobs_module)`` alongside the supplied JobsModule in
your application's imports; it contributes only ``jobs:purge-dead``.


### `JobsSettings`

```python
class JobsSettings(default_queue: 'str', lease: 'float', poll_interval: 'float', clock: 'Clock', request_context: 'RequestContextAdapter', telemetry: 'JobsTelemetry' = <factory>, embedded_workers: 'Workers | None' = None, keep_results: 'int' = 10000) -> None
```

The resolved options of one ``JobsModule`` (an injectable value; read-only).


### `Workers`

```python
class Workers(queues: 'Sequence[str] | Mapping[str, int] | None' = None, concurrency: 'int' = 2, lease: 'float | None' = None, poll_interval: 'float' = 1.0, drain_timeout: 'float' = 30.0, stop_when_empty: 'bool' = False, thread_limit: 'int | None' = None) -> None
```

How a worker pool polls and runs jobs.

Used for embedded workers (``JobsModule.for_root(embedded_workers=Workers(...))``)
and as the defaults of ``python -m lauren_jobs work`` / ``jobs:work``.

* ``queues``: names to serve, or ``{"emails": 3, "default": 1}`` to weight
  the polling order (a heavier queue is tried first more often). ``None``
  serves every queue the registered jobs use.
* ``concurrency``: how many jobs run at once in this process.
* ``lease``: seconds a fetched job stays leased without a heartbeat
  (``None``: the module's ``lease``, 60 s). Workers heartbeat every ``lease / 3``.
* ``poll_interval``: idle sleep between polls; an enqueue in the same
  process wakes the worker immediately.
* ``drain_timeout``: on shutdown, how long (wall-clock) to wait for running
  jobs before handing their leases back.
* ``stop_when_empty``: exit once nothing is runnable (batch / CI use).
* ``thread_limit``: cap on threads running *sync* handlers (``None``: anyio's default).


### `validate_jobs`

```python
def validate_jobs(app: 'LaurenApp') -> 'JobTable'
```

Validate every job <-> handler binding of a built app without starting it.

``LaurenFactory.create`` returns before any provider is constructed, so the
checks that need the provider graph (handlers, signatures, payload
decoders) run at ``app.startup()``. Call this right after ``create`` to get
the same ``StartupError`` immediately, for example in a CI smoke test or a
worker entry point. Returns the compiled :class:`JobTable`.


### `attach_signals`

```python
def attach_signals(bus: 'SignalBus') -> 'None'
```

Register the listener that attaches ``JobsRuntime`` to its app on ``bus``.

``import lauren_jobs`` already registers it on lauren's process-wide default
bus, which every app built *without* an explicit bus copies. An app created
with ``LaurenFactory.create(signals=my_bus)`` does not, so call
``attach_signals(my_bus)`` once before building it. Idempotent.


## Runtime and workers


### `JobsRuntime`

```python
class JobsRuntime(settings: 'JobsSettings', registry: 'JobRegistry', backend: 'JobBackend') -> 'None'
```

The runtime of one app's jobs: owns the backend, the compiled handler table and the worker plumbing.

Application code rarely touches it; use :class:`~lauren_jobs.JobQueue` to
enqueue. It is exported for tooling (commands, test helpers).


### `JobTable`

```python
class JobTable(bindings: 'Iterable[JobBinding]') -> 'None'
```

``name -> JobBinding``: the only structure the worker looks at per job.


### `JobBinding`

```python
class JobBinding(name: 'str', job_type: 'type', meta: 'JobMeta', queue: 'str', token: 'Any', method_name: 'str', wants_ctx: 'bool', is_async: 'bool', decode: 'Callable[[bytes, int], Any]', handler_label: 'str') -> None
```

Everything the worker needs to run one job type, compiled at startup.


### `WorkerOptions`

```python
class WorkerOptions(queues: 'tuple[tuple[str, int], ...]', concurrency: 'int', lease: 'float', poll_interval: 'float', drain_timeout: 'float', stop_when_empty: 'bool' = False, thread_limit: 'int | None' = None) -> None
```

Resolved worker settings (see :class:`~lauren_jobs.Workers` for the meaning of each).


### `WorkerSupervisor`

```python
class WorkerSupervisor(runtime: 'WorkerHost', options: 'WorkerOptions', *, worker_id: 'str | None' = None, rng: 'random.Random | None' = None) -> 'None'
```

Runs jobs from a backend with ``concurrency`` slots until :meth:`request_stop`.

One supervisor is one *worker*: it has a ``worker_id`` (the lease owner),
polls with a weighted queue order, keeps its running jobs' leases alive
every ``lease / 3`` and, when asked to stop, stops fetching, waits up to
``drain_timeout`` (wall-clock) for running jobs and hands the remaining
leases back so another worker picks them up at once.


### `WorkerReport`

```python
class WorkerReport(processed: 'int' = 0, released: 'int' = 0) -> None
```

What a worker did before it stopped.


## Backends


### `JobBackend`

```python
class JobBackend(*args, **kwargs)
```

Durable (or not) storage for jobs, with leases.

A backend owns the state machine of :class:`~lauren_jobs.JobState`. The
guarantee it must give is **at-least-once**: a job leased by a worker that
then crashes (no heartbeat) is delivered again after the lease expires.
Every call that reports on a leased job (``heartbeat``, ``complete``,
``fail``, ``release``) is *fenced* by ``worker_id`` (and ``attempt``): a
worker whose lease was lost is told so and changes nothing.

Run :func:`lauren_jobs.testing.run_backend_contract` against a new backend
to prove it behaves.

Class attributes describe capabilities: ``name`` (for logs), ``shared``
(other processes see the same jobs: a worker process needs this) and
``supports_workers`` (``fetch`` may be called by long-running workers; the
inline test backend says ``False``).


### `JobEnvelope`

```python
class JobEnvelope(id: 'str', name: 'str', queue: 'str', payload: 'bytes', enqueued_at: 'datetime', max_attempts: 'int' = 1, priority: 'int' = 0, run_at: 'datetime | None' = None, attempt: 'int' = 0, unique_key: 'str | None' = None, request_id: 'str | None' = None, traceparent: 'str | None' = None, lease: 'float | None' = None, unique_ttl: 'float | None' = None, unique_on_conflict: 'str' = 'ignore', v: 'int' = 1, payload_version: 'int' = 1, max_concurrency: 'int | None' = None) -> None
```

The unit a backend stores and hands to workers.

``payload`` is the compact JSON of the payload object. ``attempt`` is 0 until
a worker leases the job, then the number of this delivery (1-based).
``max_attempts`` lives here so a backend can dead-letter a job whose lease
keeps expiring without knowing the registry. ``run_at`` (aware UTC) is when
the job becomes runnable; ``None`` means now.


### `HeartbeatResult`

```python
class HeartbeatResult(cancel_requested: 'frozenset[str]' = frozenset(), lost: 'frozenset[str]' = frozenset()) -> None
```

What a backend reports back from a lease heartbeat.

``cancel_requested``: ids whose cancellation was requested (cooperative
cancel of a running job). ``lost``: ids this worker no longer holds (the
lease expired and the job went elsewhere, or it already finished).


### `MemoryJobBackend`

```python
class MemoryJobBackend(*, clock: 'Clock | None' = None, max_finished: 'int' = 10000) -> 'None'
```

A thread-safe in-memory :class:`~lauren_jobs.JobBackend`.

Good for development, tests and single-process apps (pair it with embedded
workers). It is **not durable** and **not shared**: a restart loses every
job, and a separate worker process sees an empty queue, so
``python -m lauren_jobs work`` refuses to run against it.

Every call is atomic, so many fetchers never lease the same job. Time comes
from ``clock`` (a :class:`~lauren.scheduling.Clock`; pass a ``ManualClock``
in tests). Finished (succeeded / cancelled) jobs stay readable through
``get`` until ``max_finished`` newer ones push them out; dead jobs stay
until requeued.


### `InlineJobBackend`

```python
class InlineJobBackend(*, mode: "Literal['collect', 'immediate']" = 'collect', clock: 'Clock | None' = None, max_finished: 'int' = 10000) -> 'None'
```

A :class:`MemoryJobBackend` whose jobs run inside the process that enqueues them.

``mode="collect"`` (the default; what ``JobsModule.for_testing`` uses) keeps
jobs queued until a test calls ``await jobs.drain()``. ``mode="immediate"``
executes every runnable job as soon as :meth:`JobQueue.enqueue
<lauren_jobs.JobQueue.enqueue>` stores it, so ``await queue.enqueue(...)``
returns after the handler ran. A job with a ``delay`` / ``run_at`` still
waits for its time (the clock decides). A handler's failure is recorded on
the job (retry or dead) and logged; it is never raised into ``enqueue``.

It does not support long-running workers (``supports_workers`` is ``False``),
and every envelope ever pushed is kept in :attr:`history` for assertions.


#### `RedisJobBackend`

```python
class RedisJobBackend(client: 'Any' = None, *, url: 'str | None' = None, namespace: 'str' = 'lauren-jobs') -> 'None'
```

A durable, shared backend on Redis 6.2 or newer; pass a ``redis.asyncio.Redis`` client or a ``url``.

A client created from ``url`` is closed with the app; an injected ``client``
stays yours. ``namespace`` prefixes every key, so several apps can share one
database. Durability is Redis's own: enable AOF persistence and use
``maxmemory-policy noeviction``, or jobs can be lost by Redis itself.


#### `PostgresJobBackend`

```python
class PostgresJobBackend(pool: 'Any' = None, *, dsn: 'str | None' = None, table: 'str' = 'lauren_jobs', create_tables: 'bool' = True) -> 'None'
```

A durable, shared backend on PostgreSQL 14 or newer; pass an ``asyncpg`` pool or a ``dsn``.

A pool created from ``dsn`` is closed with the app; an injected ``pool`` stays
yours. ``table`` names the job table; ``<table>_unique`` and
``<table>_scheduler`` sit beside it, so apps using different tables are fully
independent. The tables are created on first use. Pass ``create_tables=False``
when the application role may not run DDL, and apply :meth:`schema_sql` from a
migration instead.


## Signals


### `JobEvent`

```python
class JobEvent(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None) -> None
```

Fields every job signal carries.


### `JobEnqueued`

```python
class JobEnqueued(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, run_at: 'datetime | None' = None) -> None
```

A job was stored. ``run_at`` is set for a delayed job.


### `JobStarted`

```python
class JobStarted(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, attempt: 'int' = 1, max_attempts: 'int' = 1) -> None
```

A worker began executing an attempt.


### `JobSucceeded`

```python
class JobSucceeded(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, attempt: 'int' = 1, duration_s: 'float' = 0.0) -> None
```

The handler returned; ``duration_s`` is the handler's wall time on the job clock.


### `JobFailed`

```python
class JobFailed(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, attempt: 'int' = 1, max_attempts: 'int' = 1, will_retry: 'bool' = False, retry_at: 'datetime | None' = None, error: 'JobError | None' = None, duration_s: 'float' = 0.0) -> None
```

An attempt failed. ``will_retry`` says whether another attempt follows, at ``retry_at``.


### `JobDead`

```python
class JobDead(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, attempt: 'int' = 1, reason: 'str' = '', error: 'JobError | None' = None) -> None
```

The job will not run again.

``reason`` is ``exhausted``, ``discarded``, ``not_retryable``, ``payload_invalid`` or ``unknown_job``.


### `JobCancelled`

```python
class JobCancelled(timestamp: 'float' = <factory>, job_id: 'str' = '', name: 'str' = '', queue: 'str' = '', request_id: 'str | None' = None, traceparent: 'str | None' = None, attempt: 'int' = 0) -> None
```

The job was cancelled before it finished.


## Request context


### `LaurenRequestContextAdapter`

```python
class LaurenRequestContextAdapter() -> 'None'
```

The default adapter: lauren's request context (``kind="job"`` while a job runs).

``capture`` reads the request id and trace of the current
:class:`lauren.RequestContext`. ``activate`` opens
``app.context_scope("job", ...)`` with them; a job enqueued outside a request
gets a fresh request id on first use.


### `NullRequestContextAdapter`

```python
class NullRequestContextAdapter()
```

Opts out: captures nothing, activates nothing.


### `RequestContextAdapter`

```python
class RequestContextAdapter(*args, **kwargs)
```

Reads correlation data at enqueue time and re-establishes it around a job run.

An adapter with a ``bind(app)`` method is given the app when it starts.


### `RequestMeta`

```python
class RequestMeta(request_id: 'str | None' = None, traceparent: 'str | None' = None, job_name: 'str | None' = None, handler: 'str | None' = None) -> None
```

The correlation data a job carries from the request that enqueued it.

``job_name`` and ``handler`` describe the running job; they are set for
``activate`` only.


## Telemetry


### `JobsTelemetry`

```python
class JobsTelemetry(*args, **kwargs)
```

Tracer operations used by the queue and executor.


### `NullJobsTelemetry`

```python
class NullJobsTelemetry()
```

No-op default; importing lauren_jobs does not require OpenTelemetry.


### `OpenTelemetryJobsTelemetry`

```python
class OpenTelemetryJobsTelemetry(*, tracer_name: 'str' = 'lauren_jobs') -> 'None'
```

Bridge job enqueue and execution to the OpenTelemetry API.

Requires ``lauren-jobs[otel]``. The parent trace is propagated using W3C
``traceparent``; execution spans include stable job identity attributes.


## Test helpers (`lauren_jobs.testing`)


#### `JobsTester`

```python
class JobsTester(runtime: 'JobsRuntime', queue: 'JobQueue') -> 'None'
```

Drive and inspect jobs in tests (registered by ``JobsModule.for_testing``).

* ``enqueued``: every job enqueued so far, in order, with decoded payloads.
* ``dead`` / ``succeeded`` / ``pending``: current records by state.
* ``await drain()``: run every runnable job with its real handler, one at a
  time, in queue order; jobs due later (delays, retry backoff) stay put.
* ``await run_scheduled(now=...)``: move the fake clock to ``now`` (or just
  promote what is due) and drain.
* ``await fast_forward()``: keep advancing the fake clock to the next due
  job and draining until nothing is left (retries with backoff in one call).
* ``clock``: the :class:`~lauren.scheduling.ManualClock`.


#### `run_backend_contract`

```python
def run_backend_contract(make_backend: 'MakeBackend', *, now: 'Now', advance: 'Advance | None' = None, lease: 'float' = 30.0, checks: 'Iterable[str] | None' = None) -> 'None'
```

Run the shared :class:`~lauren_jobs.JobBackend` contract against ``make_backend``.

``make_backend`` returns a fresh, empty backend on every call. ``now`` is the
backend's own clock reading (aware UTC). ``advance(seconds)`` moves that clock
forward (it may be async; a real-time backend passes ``asyncio.sleep`` together
with a small ``lease``); without it the checks that need time to pass are skipped.
``checks`` selects checks by name (default: all of :data:`BACKEND_CONTRACT_CHECKS`).
Raises ``AssertionError`` naming the broken rule::

    @pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
    async def test_memory_contract(check):
        clock = ManualClock()
        await run_backend_contract(
            lambda: MemoryJobBackend(clock=clock),
            now=clock.now,
            advance=clock.advance,
            checks=[check],
        )
