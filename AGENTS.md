# AGENTS.md

Task-lookup and invariants for AI agents working in this repository.

> **Never run the full test suite locally.** Not `nox -s tests`, `nox -s coverage`, bare `pytest`,
> `pytest tests`, nor the suite split into pieces. Run only the test files that cover your change, plus
> the static gate (`uv run nox`: lint, typecheck, build_check, prek, docs). The full suite runs in GitHub
> Actions: change, merge to `dev`, full CI on `dev`, green, merge `dev` to `main`, tag.

## Quick task lookup

| Task | File(s) to touch |
|---|---|
| Change `@job` options / `Unique` / `Backoff` | `src/lauren_jobs/_job.py`, `_backoff.py` |
| Change `@on_job`, handler discovery or startup validation | `src/lauren_jobs/_handlers.py`, `_registry.py`, `_errors.py` |
| Change enqueueing (`JobQueue`) | `src/lauren_jobs/_queue.py`, `_codec.py`, `_types.py` |
| Change execution (retries, timeouts, dead letters, signals) | `src/lauren_jobs/_executor.py`, `_signals.py` |
| Change workers (leases, heartbeats, drain) | `src/lauren_jobs/_worker.py` |
| Change module wiring (`for_root` / `for_root_async` / `for_testing`) | `src/lauren_jobs/_module.py`, `_settings.py`, `_runtime.py` |
| Change CLI / `jobs:*` commands | `src/lauren_jobs/_cli.py`, `_commands.py` |
| Add or change a backend | `src/lauren_jobs/backends/`, the `JobBackend` protocol in `_backend.py`, and the contract suite in `testing.py` |
| Request-context propagation | `src/lauren_jobs/_adapter.py` |
| Recurring schedules | `src/lauren_jobs/_schedule.py`, the scheduler loop in `_runtime.py` |
| Test helpers | `src/lauren_jobs/testing.py` |
| Add optional dep/extra | `pyproject.toml`, `noxfile.py` (`tests_extras`), `scripts/check_extras.py` |
| Add unit test | `tests/unit/test_*.py` |
| Add integration / e2e test | `tests/integration/test_*.py`, `tests/e2e/` |
| Update docs | `docs/guides/*.md`, README quick start (executed by a test) |
| Update public API docs | `llms.txt`, `llms-full.txt`, `scripts/generate_api_docs.py`, run `nox -s llms_check` |

## Invariants

- Delivery is **at-least-once**. Never document or imply exactly-once.
- Only public lauren 1.14.0 API: no private lauren modules. If something is missing, list it under
  "Needs from core" in the PR.
- `@job` / `@on_job` attach metadata and return the same object; `@job` is read from `cls.__dict__`
  (no inheritance).
- Startup validates, runtime dispatches: handler binding errors are `StartupError` with
  `detail["reason"]` in the `jobs_*` family, raised at `app.startup()` / `validate_jobs`, never at
  first enqueue. Dispatch uses the precompiled `JobTable`.
- No global state: registry, queue and runtime are DI singletons. The only module-level hook is the
  `StartupBegin` listener registered by `attach_signals`.
- Tests are deterministic: use events and `ManualClock`, never tight wall-clock sleeps. The
  exception is `tests/integration/test_services.py`, which needs `REDIS_URL` / `POSTGRES_DSN` and real time.
- Redis and PostgreSQL time everything with the server's clock and change state only in one Lua script or
  one transaction. Keep it that way, and prove a change with the contract suite against a real server.

## Definition of done

- [ ] `uv run nox` passes (lint, typecheck, build_check, prek, docs)
- [ ] The test files covering the change pass locally
- [ ] CI on `dev` is green, with branch coverage at or above 95 %
- [ ] New public names added to `__all__`, `llms-full.txt` and `scripts/generate_api_docs.py`
- [ ] Unit test exercises the new code without DI
- [ ] Integration test covers the new behaviour end-to-end
- [ ] A backend change passes `run_backend_contract`
- [ ] `CHANGELOG.md` updated under `[Unreleased]`

## Error lookup

| Error | Cause | Fix |
|---|---|---|
| `StartupError` `jobs_missing_handler` | Listed job without a visible `@on_job` | Add the handler to a provider |
| `StartupError` `jobs_ambiguous_handler` | Two handlers for one job type | Keep one |
| `StartupError` `jobs_bad_handler_signature` | Not `(self, job: T[, ctx: JobContext])` | Fix the signature |
| `StartupError` `jobs_unregistered_type` | Listed type lacks its own `@job` | Decorate it again (no inheritance) |
| `StartupError` `jobs_duplicate_name` | Two jobs share a name | Pin `@job(name=...)` |
| `StartupError` `jobs_bad_schedule` | Scheduled payload needs arguments, or the cron never matches | Give fields defaults / fix the cron |
| `StartupError` `jobs_config` | Bad option, or embedded workers on a backend without `supports_workers` | Fix the option / backend |
| `TypeError` from `enqueue` | Payload type not in `jobs=[...]` | Register it; pass `job=` for `TypedDict` |
| "JobsRuntime is not attached to an app" | App built with a custom `SignalBus` | `attach_signals(bus)` first |
| `DIScopeViolationError` | Singleton handler injects a `Scope.REQUEST` provider | Make the handler `@injectable(scope=Scope.REQUEST)` |
| `llms-full.txt out of sync` | New `__all__` entry not in file | Run `nox -s llms_check`, update file |
