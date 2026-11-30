# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and this project uses [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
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
- Redis and Postgres backends, enforced `unique=`, recurring `Schedule`, `keep_results` / `wait()`,
  `JobsAdminModule`, payload versioning (planned for 0.2.0 and 0.3.0).
