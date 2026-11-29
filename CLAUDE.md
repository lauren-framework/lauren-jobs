# CLAUDE.md

This file is read automatically by Claude Code and similar AI coding agents.
It encodes project conventions so generated patches integrate cleanly.

## Commands

```bash
nox                        # lint + tests + format + build + llms_check + prek (default)
nox -s tests_unit          # unit tests only
nox -s tests_integration   # integration tests (installs all extras)
nox -s tests_extras        # verify import guards per optional-dep combo
nox -s tests_verbose       # full suite with verbose output
nox -s coverage            # tests + coverage report
nox -s typecheck           # mypy
nox -s lint                # ruff check + format --check
nox -s format              # ruff format + autofix
nox -s prek                # run prek hook suite
nox -s docs_serve          # live-reload docs at localhost:8000
nox -s llms_check          # verify llms-full.txt is in sync with __all__
nox -s build               # build wheel + sdist into dist/
nox -s build_check         # twine check dist/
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
