# Guides

| Guide | Description |
|---|---|
| [Defining jobs](defining-jobs.md) | `@job`, `@on_job`, payload types, retries, timeouts, control flow, idempotency |
| [Workers](workers.md) | Embedded workers, the worker process, leases, graceful drain, `jobs:*` commands, signals |
| [Scheduling](scheduling.md) | Delayed jobs, `run_at`, backoff; recurring schedules are not in 0.1.0 |
| [Backends](backends.md) | Memory and inline backends, writing a backend, the contract suite |
| [Testing](testing.md) | `JobsModule.for_testing()`, `JobsTester`, fake clock |
