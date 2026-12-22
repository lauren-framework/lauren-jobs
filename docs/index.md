# lauren-jobs

Durable background jobs for the [Lauren](https://github.com/lauren-framework/lauren-framework)
web framework. A job is a typed payload; its handler is a method on an ordinary `@injectable`
provider with constructor DI. Jobs are retried with backoff, time-boxed, dead-lettered when they
run out of attempts, leased to workers and drained gracefully on shutdown. The same `AppModule`
serves HTTP and runs workers.

!!! warning "At-least-once delivery"
    A job may run more than once: a worker can crash mid-job, a lease can expire. Handlers must be
    idempotent. See the [idempotency checklist](guides/defining-jobs.md#idempotency-checklist).

## Installation

```bash
pip install lauren-jobs
```

## Where to go

| Page | What it covers |
|---|---|
| [Getting started](getting-started/index.md) | Install and run your first job |
| [Defining jobs](guides/defining-jobs.md) | `@job`, `@on_job`, retries, timeouts, control flow, idempotency |
| [Workers](guides/workers.md) | Embedded workers, the worker process, leases, drain, commands, signals |
| [Scheduling](guides/scheduling.md) | Delays, `run_at`, retry timing; what is deferred |
| [Backends](guides/backends.md) | Memory and inline backends, the backend protocol, the contract suite |
| [Testing](guides/testing.md) | `JobsModule.for_testing()` and `JobsTester` |
| [API reference](reference/index.md) | Every public symbol |

## Status

The package is pre-release. Redis support (`lauren-jobs[redis]`), enforced uniqueness, pure recurring-schedule definitions, `JobQueue.wait()`, configurable result retention, and `JobsAdminModule` are implemented. Automatic recurring execution and distributed schedule leadership are not implemented. Postgres support and request-context propagation remain separate roadmap work.
