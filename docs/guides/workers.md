# Workers

A worker leases jobs from the backend and runs their handlers. Two ways to run one, with the same
semantics.

## Embedded workers

```python
from lauren_jobs import JobsModule, Workers

JobsModule.for_root(
    jobs=[SendWelcomeEmail],
    embedded_workers=Workers(queues=["emails", "default"], concurrency=4),
)
```

The supervisor is registered as a hosted service in the web process: it starts with the app and
drains on shutdown. This suits small deployments and the in-memory backend (a separate process could
not see its jobs).

`Workers` options:

| Option | Default | Meaning |
|---|---|---|
| `queues` | every job queue | Names to serve, or `{"emails": 3, "default": 1}` to weight polling |
| `concurrency` | `2` | Jobs running at once in this process |
| `lease` | module `lease` (60 s) | Seconds a leased job stays owned without a heartbeat |
| `poll_interval` | `1.0` | Idle sleep between polls (an enqueue in the same process wakes the worker) |
| `drain_timeout` | `30.0` | Seconds to wait for running jobs on shutdown |
| `stop_when_empty` | `False` | Exit once nothing is runnable (batch and CI use) |
| `thread_limit` | anyio default | Cap on threads running sync handlers |

## A separate worker process

```bash
python -m lauren_jobs work app.main:AppModule --queues emails,default --concurrency 10 --drain-timeout 30
```

`TARGET` is `pkg.module:attr`: a `@module` class, a `LaurenApp`, an `ApplicationContext` or a
zero-argument factory returning one. The worker boots the app with `LaurenFactory.create_context`
(full module graph validation and lifecycle hooks, no HTTP serving), validates every job binding
before anything starts, then runs until SIGINT / SIGTERM and drains.

Flags: `--queues a,b`, `-c / --concurrency N`, `--drain-timeout SECONDS`, `--lease SECONDS`,
`--stop-when-empty`, `--allow-private-backend`. Exit codes: `0` ok, `1` load or startup error,
`2` unusable backend.

A separate process needs a **shared** backend. The in-memory backend lives inside the process that
enqueues, so the worker refuses it with exit code 2 unless you pass `--allow-private-backend` (a
single-process smoke run). Use Redis or PostgreSQL: see [Backends](backends.md).

## Commands

The module registers the `jobs:*` commands (`JobsModule.for_root(commands=False)` turns them off). Run
them with Lauren's command runner, for example
`python -m lauren exec app.main:AppModule jobs:status`:

| Command | Does |
|---|---|
| `jobs:work [--queues] [-c] [--drain-timeout] [--lease] [--stop-when-empty]` | Run a worker until cancelled |
| `jobs:status [--queue Q]` | Job counts per queue and state |
| `jobs:dead [--name N] [--limit N]` | List dead jobs, newest first, with the last error |
| `jobs:retry-dead [--name N] [--id ID ...]` | Requeue dead jobs; with neither option it asks for confirmation (`--yes` skips) |
| `jobs:cancel JOB_ID` | Cancel a scheduled or queued job (flag a running one) |
| `jobs:purge-dead` | Permanently remove dead-letter jobs from the backend (via `JobsAdminModule.for_root(...)`) |

`JobsAdminModule` is separate from the default command set. Import it alongside the existing jobs
module to enable `jobs:purge-dead`; backends that do not support purging report an error.

## Leases, heartbeats and drain

- A fetched job is leased for `lease` seconds. The worker heartbeats every third of the shortest lease it
  holds, and a handler
  can call `await ctx.heartbeat()`. A job whose lease expires (crashed worker) returns to the queue,
  or goes `dead` once its attempts are used up. This is the at-least-once guarantee.
- A worker that lost a lease is told by the backend (calls are fenced by `worker_id` and attempt) and
  flags `ctx.cancelled`.
- On shutdown the worker stops fetching, waits up to `drain_timeout` for running jobs, then cancels
  the rest and **releases** their leases: the job returns to `queued` immediately with the attempt
  not counted, so another worker takes it.
- Timeouts (`@job(timeout=...)`) cancel the handler task and record a failure.
- Each execution runs in its own DI scope (`app.scope(...)`), so request-scoped providers are per job.

- When the backend is unreachable the worker logs, backs off and tries again. Reporting a finished job
  is retried for about 1.6 seconds; if that fails the lease expires and the job runs again.

## Production checklist

- `drain_timeout` is shorter than your platform's kill grace period (Kubernetes: 30 seconds by default).
- `lease` is longer than the longest pause of the event loop. A blocked loop cannot heartbeat.
- `jobs:status` is monitored: a growing `dead` count needs a person.
- The backend settings in [Backends](backends.md) are applied.

## Signals

Lifecycle events are published on the app's `SignalBus`:

```python
from lauren_jobs import JobFailed


@app.signals.on(JobFailed)
async def log_failure(
    event: JobFailed,
) -> None: ...  # event.will_retry, event.retry_at, event.error
```

`JobEnqueued` (in the enqueuing process), `JobStarted`, `JobSucceeded`, `JobFailed`, `JobDead`
(reason: `exhausted`, `discarded`, `not_retryable`, `payload_invalid`, `unknown_job`) and
`JobCancelled`. Listener errors never break job processing. These are distinct classes from
`lauren.scheduling.JobStarted` / `JobFailed`.

!!! note "Custom signal buses"
    `JobsRuntime` learns which app it belongs to from the `StartupBegin` signal. `import lauren_jobs`
    registers that listener on lauren's default bus, which apps built without an explicit bus copy.
    If you build the app with `LaurenFactory.create(AppModule, signals=my_bus)`, call
    `attach_signals(my_bus)` first; otherwise enqueueing fails with "JobsRuntime is not attached to an app".

## Building the backend through DI

```python
JobsModule.for_root_async(
    backend_factory=lambda settings: MemoryJobBackend(),  # sync or async
    injects=[AppSettings],
    imports=[ConfigModule],
    jobs=[SendWelcomeEmail],
)
```

The factory receives the
resolved `injects` tokens positionally; the backend is started and closed with the app.
