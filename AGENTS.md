# AGENTS.md

Task lookup and invariants for AI agents working in this repository. This file
is the authority for how changes are made here; `CLAUDE.md` is the short
on-ramp that points back to it.

## Repository facts

- Published library: `lauren-jobs` (import name `lauren_jobs`), a companion
  module for the [Lauren](https://github.com/lauren-framework/lauren-framework)
  web framework.
- Layout: `src/lauren_jobs/` (package), `tests/unit/`, `tests/integration/`,
  `docs/`, `scripts/`, `skills/`.
- Toolchain: `uv` with a committed `uv.lock`, `nox`, `ruff`, `ty` (not mypy),
  `pytest` + `pytest-cov`, `prek`. Development tooling is the PEP 735 `dev`
  dependency group; there is no `dev` extra, so never write
  `uv sync --extra dev`.
- Supported Python: 3.11, 3.12, 3.13, 3.14; primary interpreter 3.12.
- The package is a scaffold. Only `JobsModule`, `JobsService` and `JobsConfig`
  exist; the job execution model is not implemented. Do not document features
  that are not in the code.

## Quick task lookup

| Task | File(s) to touch |
|---|---|
| Add a new public service | `src/lauren_jobs/_service.py`, `src/lauren_jobs/__init__.py`, `llms-full.txt` |
| Change configuration | `src/lauren_jobs/_config.py`, `llms-full.txt` |
| Change module wiring | `src/lauren_jobs/_module.py` |
| Add a new public symbol | `src/lauren_jobs/_<file>.py`, `__init__.py`, `llms.txt`, `llms-full.txt`, `CHANGELOG.md` |
| Add an optional dependency | `pyproject.toml` (`[project.optional-dependencies]`), a guarded import in `src/lauren_jobs/`, `tests/unit/`, `docs/` |
| Add unit test | `tests/unit/test_*.py` |
| Add integration test | `tests/integration/test_*.py` |
| Update guides | `docs/guides/*.md` |
| Update public API docs | `llms.txt`, `llms-full.txt`, then `uv run nox -s llms_check` |
| Change a quality gate | `noxfile.py`, `.pre-commit-config.yaml`, `.github/workflows/` |

## Library invariants

- **Public API is `__all__`.** Every exported name is listed in
  `lauren_jobs.__all__`, re-exported from `src/lauren_jobs/__init__.py`, and has
  a section in `llms-full.txt`. Today that set is exactly `JobsConfig`,
  `JobsModule`, `JobsService`.
- **Semantic versioning.** The version comes from Git tags through
  `setuptools-scm` (`v1.2.3` becomes `1.2.3`); never hardcode a version or add a
  static `version` field. Breaking changes require a major tag.
- **Typed package.** `py.typed` ships inside the wheel (declared in
  `[tool.setuptools.package-data]`). Keep the public surface fully annotated;
  `ty check` covers `src`, `scripts` and `tests`.
- **Wheel and sdist.** `uv run nox -s build` produces both archives;
  `build_check` runs `twine check --strict` and `scripts/check_dist.py`, which
  rejects stray files and caches in either archive.
- **Coverage floor is 81 with branch coverage.** It is enforced in
  `pyproject.toml` and in the pytest flags in `noxfile.py`. Never lower it to
  make a change pass.
- **One command gates a change.** `uv run nox` runs `lint`, `typecheck`,
  `tests`, `build_check` and `prek`. CI runs the same sessions with
  `uv run --frozen nox -s <session>`.
- **`uv.lock` is committed.** Change dependencies in `pyproject.toml`, refresh
  with `uv lock`, and commit both. A hook runs `uv lock --check`.

## Definition of done

- [ ] `uv run nox` passes (lint + typecheck + tests + build_check + prek)
- [ ] New public names added to `__all__`, `llms.txt` and `llms-full.txt`
- [ ] Unit test exercises the new code without DI
- [ ] Integration test covers the new behaviour end-to-end when it touches DI or app wiring
- [ ] Optional dependencies are import-guarded and covered by a unit test for the missing-dependency path
- [ ] `CHANGELOG.md` updated under `[Unreleased]`
- [ ] Docs updated if user-visible behaviour changed

## Error lookup

| Error | Cause | Fix |
|---|---|---|
| `MissingProviderError` | Service not in `providers=` | Add to module providers list |
| `ModuleExportViolation` | Exporting token not owned | Only export what this module declares |
| `DIScopeViolationError` | SINGLETON → REQUEST dependency | Fix scope or restructure |
| `llms-full.txt out of sync` | New `__all__` entry not in file | Run `uv run nox -s llms_check`, update file |
| `ModuleNotFoundError: lauren_jobs` | Running outside the project environment | Use `uv run …`, or `uv sync --group dev` first |
| `uv lock --check` fails | `pyproject.toml` changed without a lockfile update | Run `uv lock` and commit `uv.lock` |
| Coverage below 81 | New branch untested | Add a test; do not change the floor |
