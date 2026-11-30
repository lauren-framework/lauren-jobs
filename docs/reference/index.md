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
| `Unique` | De-duplication policy (accepted, not enforced in 0.1.0) |
| `JobContext` | Handler's view of its execution: attempt, ids, `heartbeat()`, `cancelled` |
| `RetryJob`, `DiscardJob`, `JobTimeoutError` | Control flow from handlers |

## Enqueueing and inspecting

| Symbol | Description |
|---|---|
| `JobQueue` | `enqueue`, `enqueue_many`, `get`, `cancel` |
| `JobRef`, `JobRecord` | What `enqueue` returns and what `get` reports |
| `JobState`, `JobError`, `JobErrorCode` | States and error summaries |
| `JobRegistry` | The validated allow-list of job types |

## Module wiring

| Symbol | Description |
|---|---|
| `JobsModule` | `for_root`, `for_root_async`, `for_testing` |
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
| `MemoryJobBackend`, `InlineJobBackend` | The 0.1.0 backends |

## Signals

`JobEvent` (base), `JobEnqueued`, `JobStarted`, `JobSucceeded`, `JobFailed`, `JobDead`, `JobCancelled`.

## Request-context seam

`RequestContextAdapter`, `RequestMeta`, `NullRequestContextAdapter`: no-op today; plugs in when core ships a
request-context API.

## Test helpers

`lauren_jobs.testing.JobsTester`, `run_backend_contract`, `BACKEND_CONTRACT_CHECKS`.

## Startup error reasons

`StartupError.detail["reason"]`: `jobs_unregistered_type`, `jobs_duplicate_name`, `jobs_missing_handler`,
`jobs_ambiguous_handler`, `jobs_bad_handler_signature`, `jobs_bad_payload`, `jobs_bad_schedule`
(reserved for 0.2.0), `jobs_config`.

## Command line

`python -m lauren_jobs work TARGET`, and the `jobs:work`, `jobs:status`, `jobs:dead`, `jobs:retry-dead`
and `jobs:cancel` commands: see [Workers](../guides/workers.md).
