# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-22

First release.

### Added

- `@job` and `@on_job`: typed payloads (dataclass, `TypedDict`, `NamedTuple`, msgspec, pydantic) with
  handlers on ordinary `@injectable` providers, validated at startup (`jobs_*` `StartupError` reasons).
- `JobQueue` (`enqueue`, `enqueue_many`, `get`, `cancel`, `wait`), delayed jobs (`delay=`, `run_at=`), JSON
  envelopes, `JobRecord` / `JobRef` / `JobState`.
- Retries with `Backoff.exponential` / `Backoff.fixed`, `retry_on` / `discard_on`, `RetryJob`,
  `DiscardJob`, per-job timeouts and a dead-letter state.
- `WorkerSupervisor` with concurrency slots, weighted queue polling, leases, heartbeats and graceful
  drain; embedded workers as a hosted service; `python -m lauren_jobs work`.
- `RedisJobBackend` (`lauren-jobs[redis]`, Redis 6.2 or newer) and `PostgresJobBackend`
  (`lauren-jobs[postgres]`, PostgreSQL 14 or newer): durable, shared, timed by the server's clock, with
  atomic claims and bounded retention. `PostgresJobBackend.schema_sql()` supports managed migrations.
- `MemoryJobBackend`, `InlineJobBackend`, the `JobBackend` protocol and the
  `lauren_jobs.testing.run_backend_contract` suite; `JobsTester` test helper with a fake clock.
- `@schedule(cron=...)` / `@schedule(every=...)`: recurring jobs with leader election, failover and
  persisted positions. Missed occurrences collapse to the latest; one over five minutes late is skipped.
- `@job(unique=Unique(...))` windows, `@job(max_concurrency=...)` limits across workers, and
  `@job(version=..., upgrades=...)` payload migrations.
- Jobs continue lauren's request context: the request id and trace of the enqueuing request are current
  in the handler. `NullRequestContextAdapter` turns it off.
- Optional OpenTelemetry consumer spans (`lauren-jobs[otel]`).
- `jobs:work`, `jobs:status`, `jobs:dead`, `jobs:retry-dead`, `jobs:cancel` commands, and
  `jobs:purge-dead` with `JobsAdminModule`.
- `JobsModule.for_root`, `for_root_async` and `for_testing`; `validate_jobs`, `attach_signals`; lifecycle
  signals (`JobEnqueued`, `JobStarted`, `JobSucceeded`, `JobFailed`, `JobDead`, `JobCancelled`).

### Known limits

- Delivery is at-least-once.
- Enqueueing cannot join the caller's database transaction, and idle workers in other processes poll.
- Dead jobs are kept until they are replayed or purged.
