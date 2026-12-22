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
| [Scheduling](guides/scheduling.md) | Delays, `run_at`, retry timing, recurring schedules |
| [Backends](guides/backends.md) | Redis, PostgreSQL, memory; retention; writing your own |
| [Testing](guides/testing.md) | `JobsModule.for_testing()` and `JobsTester` |
| [API reference](reference/index.md) | Every public symbol |

## What it does not do

- Exactly-once execution. No queue can promise it; make handlers idempotent.
- Enqueue inside your own database transaction.
- Wake idle workers in other processes: they poll.
