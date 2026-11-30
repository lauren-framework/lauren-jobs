# CLAUDE.md

This file is read automatically by Claude Code and similar AI coding agents.
It encodes project conventions so generated patches integrate cleanly.

## Commands

```bash
uv run nox                  # lint + typecheck + tests + build_check + prek
uv run nox -s tests_unit    # unit tests only
uv run nox -s tests_integration  # integration tests
uv run nox -s coverage     # tests + coverage report
uv run nox -s typecheck    # ty
uv run nox -s lint         # Ruff + public API documentation sync
uv run nox -s format       # Ruff format + autofix
uv run nox -s prek         # run hook suite
uv run nox -s docs         # build docs strictly
uv run nox -s llms_check   # verify llms-full.txt against __all__
uv run nox -s build        # build wheel + sdist into dist/
uv run nox -s build_check  # validate wheel + sdist
```

## Package layout

```
src/lauren_jobs/
├── __init__.py      ← public API: __all__ + re-exports + __version__
├── _config.py       ← JobsConfig dataclass
├── _service.py      ← JobsService (@injectable SINGLETON)
├── _module.py       ← JobsModule.for_root() / .for_testing()
└── py.typed         ← PEP 561 marker
tests/
├── unit/            ← direct class instantiation, no DI container
└── integration/     ← LaurenFactory.create() + TestClient
```

## Golden rules

1. Every new public name goes in `__all__` AND `llms-full.txt`.
2. `@injectable(scope=Scope.SINGLETON)` for shared state; REQUEST for per-request.
3. Module factory: host apps call `JobsModule.for_root(config)`.
4. `functools.wraps(f)` on every decorator wrapper.
5. `nox` must be green before merging.

## Adding a new public symbol

1. Implement in `src/lauren_jobs/_<file>.py`
2. Export from `src/lauren_jobs/__init__.py`
3. Add to `__all__`
4. Add entry in `llms-full.txt` (one section per symbol)
5. Write unit test in `tests/unit/`
6. Write integration test in `tests/integration/` if the symbol wires into Lauren DI
7. Update `CHANGELOG.md` under `[Unreleased]`

## Adding an optional extra

1. Add dep under `[project.optional-dependencies]` in `pyproject.toml`
2. Guard the import in the relevant source file: `try: import foo; _FOO_AVAILABLE = True` / `except ImportError: _FOO_AVAILABLE = False`
3. Raise `ImportError` with install instruction in `__init__` when the dep is absent
4. Extend the `extras` tuple in the `tests_extras` nox session
5. Add the extra to the `extras-matrix` job in `.github/workflows/tests.yml`
