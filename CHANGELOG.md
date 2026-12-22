# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- `@job(version=..., upgrades=...)` payload schema versioning with sequential upgrades and legacy version-1 defaults.
- Redis-backed durable queues (`lauren-jobs[redis]`), atomic `unique=` enqueueing, `JobQueue.wait()`, configurable finished-result retention, and `JobsAdminModule` dead-job purge command.
- Durable recurring schedules with distributed leader leases, persisted cursors, and idempotent occurrence enqueueing across Memory, Redis, and Postgres backends. Missed occurrences older than five minutes are skipped; delivery remains at-least-once.
- `@job(max_concurrency=...)` caps running deliveries per job type across workers sharing Redis or Postgres, with atomic admission checks.
- Optional OpenTelemetry integration (`lauren-jobs[otel]`) propagates W3C traceparent and creates consumer execution spans; no-op by default.

- `@job` and `@on_job`: typed payloads (dataclass, `TypedDict`, `NamedTuple`, msgspec, pydantic) with
  handlers on ordinary `@injectable` providers, validated at startup (`jobs_*` `StartupError` reasons).
- `JobQueue` (`enqueue`, `enqueue_many`, `get`, `cancel`), delayed jobs (`delay=`, `run_at=`), JSON
  envelopes, `JobRecord` / `JobRef` / `JobState`.
- Retries with `Backoff.exponential` / `Backoff.fixed`, `retry_on` / `discard_on`, `RetryJob`,
  `DiscardJob`, per-job timeouts and a dead-letter state.
- `WorkerSupervisor` with concurrency slots, weighted queue polling, leases, heartbeats and graceful
  drain; embedded workers as a hosted service; `python -m lauren_jobs work`.
- `jobs:work`, `jobs:status`, `jobs:dead`, `jobs:retry-dead`, `jobs:cancel` commands.
- `JobsModule.for_root`, `for_root_async` and `for_testing`; `validate_jobs`, `attach_signals`.
- Lifecycle signals (`JobEnqueued`, `JobStarted`, `JobSucceeded`, `JobFailed`, `JobDead`, `JobCancelled`).
- `MemoryJobBackend`, `InlineJobBackend`, the `JobBackend` protocol and the
  `lauren_jobs.testing.run_backend_contract` suite; `JobsTester` test helper with a fake clock.
- `RequestContextAdapter` seam (no-op until core ships a request-context API).
- Documentation site, `llms.txt` / `llms-full.txt`, agent skill.

### Not yet
- Production validation against external Redis/Postgres services (the contract suites are available and have been run in the development environment).
