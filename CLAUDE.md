# CLAUDE.md

This file is read automatically by Claude Code and similar AI coding agents.
It encodes project conventions so generated patches integrate cleanly. The framework's own
`CLAUDE.md` Golden Rules (strict inheritance, decorators attach metadata, `resolve_type_hints`,
no global state) apply here too.

## Commands

```bash
nox                        # lint + tests + format + build + llms_check + prek (default)
nox -s tests_unit          # unit tests only
nox -s tests_integration   # integration tests
nox -s tests_extras        # verify import guards per optional-dep combo
nox -s tests_verbose       # full suite with verbose output
nox -s coverage            # tests + branch coverage report (target >= 95 %)
nox -s typecheck           # mypy strict
nox -s lint                # ruff check + format --check
nox -s format              # ruff format + autofix
nox -s prek                # run prek hook suite
nox -s docs                # mkdocs build --strict
nox -s docs_serve          # live-reload docs at localhost:8000
nox -s llms_check          # verify llms-full.txt is in sync with __all__
nox -s build               # build wheel + sdist into dist/
nox -s build_check         # twine check dist/
```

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
├── _adapter.py      ← RequestContextAdapter seam (no-op today)
├── backends/        ← memory.py, inline.py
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
3. Use only public lauren 1.13.0 API; list gaps under "Needs from core" in the PR.
4. Startup validates, runtime dispatches: binding errors are `StartupError` (`jobs_*` reasons).
5. Deterministic tests: `ManualClock`, events, generous timeouts; no tight sleeps; no external services.
6. `functools.wraps(f)` on every decorator wrapper.
7. `nox` must be green before merging.

## Adding a new public symbol

1. Implement in `src/lauren_jobs/_<file>.py`
2. Export from `src/lauren_jobs/__init__.py` and add to `__all__`
3. Add a section in `llms-full.txt` and an entry in `scripts/generate_api_docs.py`
4. Write unit test in `tests/unit/`; integration test if it wires into Lauren DI
5. Update `CHANGELOG.md` under `[Unreleased]`

## Adding a backend

1. Implement the `JobBackend` protocol in `src/lauren_jobs/backends/`
2. Run `lauren_jobs.testing.run_backend_contract` against it (parametrise over `BACKEND_CONTRACT_CHECKS`)
3. Mark tests that need external services with `@pytest.mark.integration`
4. Add the extra to `pyproject.toml`, `noxfile.py` (`tests_extras`) and `tests.yml`
