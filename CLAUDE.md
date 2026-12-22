# CLAUDE.md

This file is read automatically by Claude Code and similar AI coding agents.
It encodes project conventions so generated patches integrate cleanly; [AGENTS.md](AGENTS.md) is the
authority when the two differ. The framework's own
`CLAUDE.md` Golden Rules (strict inheritance, decorators attach metadata, `resolve_type_hints`,
no global state) apply here too.

> **Never run the full test suite locally.** Not `nox -s tests`, `nox -s coverage`, bare `pytest`,
> `pytest tests`, nor the suite split into pieces. Run only the test files that cover your change, plus
> the static gate (`uv run nox`: lint, typecheck, build_check, prek, docs). The full suite runs in GitHub
> Actions: change, merge to `dev`, full CI on `dev`, green, merge `dev` to `main`, tag.

## Commands

```bash
uv run nox                            # static gate: lint, typecheck, build_check, prek, docs
uv run pytest tests/unit/test_x.py    # the test files that cover your change
uv run nox -s format                  # ruff format + autofix
uv run nox -s tests_extras            # import guards per optional extra
uv run nox -s tests_services          # backend contract; needs REDIS_URL and POSTGRES_DSN
uv run nox -s docs                    # regenerate the API reference, mkdocs build --strict
uv run nox -s llms_check              # llms-full.txt is in sync with __all__
```

CI only: `tests` (every Python and OS), `coverage` (floor 95 %, both servers), `tests_lowest`.

## Package layout

```
src/lauren_jobs/
├── __init__.py      ← public API: __all__ + re-exports + __version__
├── _job.py          ← @job, JobMeta, Unique
├── _backoff.py      ← Backoff
├── _handlers.py     ← @on_job, discovery, startup validation, JobTable
├── _registry.py     ← JobRegistry (explicit jobs=[...] allow-list)
├── _queue.py        ← JobQueue (enqueue / get / cancel)
├── _codec.py        ← payload encode / decode
├── _types.py        ← JobState, JobEnvelope, JobRecord, JobRef, JobError
├── _errors.py       ← RetryJob, DiscardJob, JobTimeoutError, jobs_* startup reasons
├── _context.py      ← JobContext
├── _executor.py     ← run one job: DI scope, timeout, retry / dead / signals
├── _worker.py       ← WorkerSupervisor: slots, leases, heartbeats, drain
├── _runtime.py      ← JobsRuntime (per-app singleton), validate_jobs, attach_signals
├── _settings.py     ← Workers, JobsSettings
├── _module.py       ← JobsModule.for_root / for_root_async / for_testing
├── _commands.py     ← jobs:* commands
├── _cli.py, __main__.py ← python -m lauren_jobs work
├── _signals.py      ← Job* lifecycle events
├── _adapter.py      ← request-context propagation into jobs
├── _schedule.py     ← Schedule, @schedule, cron arithmetic
├── _telemetry.py    ← optional OpenTelemetry spans
├── _backend.py      ← JobBackend protocol
├── backends/        ← memory.py, inline.py, redis.py, postgres.py
├── testing.py       ← JobsTester + run_backend_contract
└── py.typed         ← PEP 561 marker
tests/
├── unit/            ← direct instantiation, no DI container
├── integration/     ← LaurenFactory.create() + the real handlers
└── e2e/             ← subprocess worker
```

## Golden rules

1. Every new public name goes in `__all__`, `llms-full.txt` and `scripts/generate_api_docs.py`.
2. At-least-once delivery: never add wording or behaviour that implies exactly-once.
3. Use only public lauren 1.14.0 API; list gaps under "Needs from core" in the PR.
4. Startup validates, runtime dispatches: binding errors are `StartupError` (`jobs_*` reasons).
5. Deterministic tests: `ManualClock`, events, generous timeouts; no tight sleeps. Only
   `tests/integration/test_services.py` needs servers.
6. `functools.wraps(f)` on every decorator wrapper.
7. `uv run nox` must be green before merging to `dev`; the full suite runs there, never locally.

## Adding a new public symbol

1. Implement in `src/lauren_jobs/_<file>.py`
2. Export from `src/lauren_jobs/__init__.py` and add to `__all__`
3. Add a section in `llms-full.txt` and an entry in `scripts/generate_api_docs.py`
4. Write unit test in `tests/unit/`; integration test if it wires into Lauren DI
5. Update `CHANGELOG.md` under `[Unreleased]`

## Adding a backend

1. Implement the `JobBackend` protocol in `src/lauren_jobs/backends/`
2. Run `lauren_jobs.testing.run_backend_contract` against it (parametrise over `BACKEND_CONTRACT_CHECKS`)
3. Add it to `tests/integration/test_services.py` and to the service containers in `tests.yml`
4. Add the extra to `pyproject.toml`, `EXTRAS` in `noxfile.py` and `scripts/check_extras.py`
