# API Reference

Everything below is importable from `lauren_jobs` (the test helpers from `lauren_jobs.testing`). The
[generated reference](../generated-reference/index.md) has signatures and docstrings.

## Defining jobs

| Symbol | Description |
|---|---|
| `job` | Class decorator marking a payload as a job (`name`, `queue`, `max_attempts`, `backoff`, `timeout`, ...) |
| `on_job` | Method decorator binding a handler on an `@injectable` to a job type |
| `JobMeta`, `OnJobMeta` | The metadata the two decorators attach |
| `Backoff` | `Backoff.exponential(...)` / `Backoff.fixed(...)` retry spacing |
| `Unique` | De-duplication policy, enforced atomically by the backend |
| `schedule`, `Schedule`, `get_schedule` | Recurring jobs: cron or interval |
| `JobContext` | Handler's view of its execution: attempt, ids, `heartbeat()`, `cancelled` |
| `RetryJob`, `DiscardJob`, `JobTimeoutError` | Control flow from handlers |

## Enqueueing and inspecting

| Symbol | Description |
|---|---|
| `JobQueue` | `enqueue`, `enqueue_many`, `get`, `cancel`, `wait` |
| `JobRef`, `JobRecord` | What `enqueue` returns and what `get` reports |
| `JobState`, `JobError`, `JobErrorCode` | States and error summaries |
| `JobRegistry` | The validated allow-list of job types |

## Module wiring

| Symbol | Description |
|---|---|
| `JobsModule` | `for_root`, `for_root_async`, `for_testing` |
| `JobsAdminModule` | Adds the `jobs:purge-dead` command |
| `JobsSettings`, `Workers` | Resolved module options; worker pool options |
| `validate_jobs` | Validate bindings on a built, not yet started app |
| `attach_signals` | Attach the runtime listener to a custom `SignalBus` |

## Runtime and workers

| Symbol | Description |
|---|---|
| `JobsRuntime` | Per-app singleton: backend, handler table, worker plumbing |
| `JobTable`, `JobBinding` | The compiled `name -> handler` table |
| `WorkerOptions`, `WorkerSupervisor`, `WorkerReport` | A worker, its settings and its result |

## Backends

| Symbol | Description |
|---|---|
| `JobBackend` | The backend protocol |
| `JobEnvelope`, `HeartbeatResult` | Wire types between runtime and backend |
| `MemoryJobBackend`, `InlineJobBackend` | In-process backends |
| `lauren_jobs.backends.redis.RedisJobBackend` | Redis (`lauren-jobs[redis]`) |
| `lauren_jobs.backends.postgres.PostgresJobBackend` | PostgreSQL (`lauren-jobs[postgres]`) |

## Signals

`JobEvent` (base), `JobEnqueued`, `JobStarted`, `JobSucceeded`, `JobFailed`, `JobDead`, `JobCancelled`.

## Request context

`LaurenRequestContextAdapter` (the default) carries lauren's request id and trace into the job.
`NullRequestContextAdapter` turns that off; `RequestContextAdapter` and `RequestMeta` are the protocol.

## Telemetry

`OpenTelemetryJobsTelemetry` (`lauren-jobs[otel]`) creates a consumer span per execution.
`NullJobsTelemetry` is the default; `JobsTelemetry` is the protocol.

## Test helpers

`lauren_jobs.testing.JobsTester`, `run_backend_contract`, `BACKEND_CONTRACT_CHECKS`.

## Startup error reasons

`StartupError.detail["reason"]`: `jobs_unregistered_type`, `jobs_duplicate_name`, `jobs_missing_handler`,
`jobs_ambiguous_handler`, `jobs_bad_handler_signature`, `jobs_bad_payload`, `jobs_bad_schedule`,
`jobs_config`.

## Command line

`python -m lauren_jobs work TARGET`, and the `jobs:work`, `jobs:status`, `jobs:dead`, `jobs:retry-dead`,
`jobs:cancel` and `jobs:purge-dead` commands: see [Workers](../guides/workers.md).
