# Contributing

Thanks for taking the time to contribute. This document covers setup, the
checks a change has to pass, and how releases are cut.

> **Never run the full test suite locally.** Not `nox -s tests`, `nox -s coverage`, bare `pytest`,
> `pytest tests`, nor the suite split into pieces. Run only the test files that cover your change, plus
> the static gate (`uv run nox`: lint, typecheck, build_check, prek, docs). The full suite runs in GitHub
> Actions: change, merge to `dev`, full CI on `dev`, green, merge `dev` to `main`, tag.

## Setup

Requirements: [uv](https://docs.astral.sh/uv/) and Git. Python itself is
installed by `uv` from `.python-version`.

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev --all-extras   # runtime, extras and dev tooling from uv.lock
uv run prek install                # wires the pre-commit and pre-push hooks
uv run nox                         # the static gate: green before you start
```

`uv.lock` is committed and nox installs with `--frozen`. Do not delete the
lockfile or edit it by hand; if you change dependencies in `pyproject.toml`,
refresh it with `uv lock` and commit both files together.

## Making changes

1. Branch from `dev`: `git checkout -b feat/my-feature`.
2. Make the change, with tests.
3. Run `uv run nox` and the test files that cover the change.
4. Add a `CHANGELOG.md` entry under `## [Unreleased]`.
5. Open a pull request against `dev`.

If you add or rename a public symbol, update `llms.txt` and `llms-full.txt` in
the same commit. The `lint` session checks that every name in
`lauren_jobs.__all__` appears in `llms-full.txt`.

## Testing

```bash
uv run pytest tests/unit/test_queue.py              # the files that cover your change
REDIS_URL=redis://localhost:6379/0 \
POSTGRES_DSN=postgres://postgres:postgres@localhost/lauren_jobs \
  uv run nox -s tests_services                      # after touching a backend
```

- `tests/integration/test_services.py` runs the backend contract and failure tests on real servers. A
  backend whose variable is unset is skipped; CI sets `LAUREN_JOBS_REQUIRE_SERVICES`, so it cannot
  skip there.

- Unit tests live in `tests/unit/` and instantiate classes directly, without
  the DI container. They are marked `pytestmark = pytest.mark.unit`.
- Integration tests live in `tests/integration/` and build a real app with
  `LaurenFactory.create(...)`, then call it through `lauren.testing.TestClient`.
  They are marked `pytestmark = pytest.mark.integration`.
- pytest runs with `--strict-markers`, `--strict-config` and
  `filterwarnings = ["error"]`. A warning is a failure; fix the warning rather
  than filtering it.

### Coverage policy

- Branch coverage is on (`[tool.coverage.run] branch = true`).
- The floor is **95**, enforced by `[tool.coverage.report]` and by the flags in `noxfile.py`. The CI
  `coverage` job has Redis and PostgreSQL and measures the whole package. A run without a server
  leaves out that server's backend module and says so.
- **Do not lower the floor.** A change that is hard to cover needs a
  justification and a test, not a smaller number. Raising it is welcome.

## Code style

- **Ruff** for lint and format: `uv run nox -s lint` checks and
  `uv run nox -s format` rewrites. Configuration lives in `pyproject.toml`; the selected rule
  families are `E4`, `E7`, `E9`, `F`, `W`, `I`, `UP`, `B`, `SIM` and `RUF`,
  with `B008` ignored because function calls in default arguments are the DI
  idiom.
- **ty** for type checking, not mypy: `uv run nox -s typecheck`.
- Line length is 100. Formatting is canonical: `uv run nox -s format_check`
  must pass without writing.
- Markdown must have no trailing whitespace (the hook enforces it).

## Sessions

`uv run nox` runs `lint`, `typecheck`, `build_check`, `prek` and `docs`. Run a
single session with `uv run nox -s <session>`. CI runs the same sessions with
an immutable lockfile: `uv run --frozen nox -s <session>`.

| Session | What it does |
|---|---|
| `lint` | `ruff check`, `ruff format --check`, and the `llms-full.txt` sync check |
| `format` | Rewrites the tree with `ruff format` and `ruff check --fix` |
| `format_check` | Fails if the tree is not canonically formatted, without writing |
| `typecheck` | `ty check` over `src`, `scripts` and `tests` |
| `tests` | CI only: full suite with coverage on every supported Python |
| `coverage` | CI only: full suite with both servers and coverage reports |
| `tests_lowest` | CI only: full suite on the oldest declared dependencies |
| `tests_unit` | CI only: all of `tests/unit`, without coverage |
| `tests_integration` | CI only: all of `tests/integration`, without coverage |
| `tests_services` | Backend contract and failure tests on Redis and PostgreSQL |
| `tests_extras` | Import guards with no extra and with each extra |
| `build` | Builds a wheel and an sdist into a clean `dist/` |
| `build_check` | Builds, runs `twine check --strict`, and validates archive contents |
| `prek` | Runs every hook over the whole tree |
| `clean` | Removes build output, coverage reports and tool caches |
| `docs` | Regenerates the API reference and runs `mkdocs build --strict` |
| `llms_check` | Verifies every `__all__` name appears in `llms-full.txt` |

## Hooks policy

Hooks are two-stage so the fast checks run on every commit and the slow ones do
not block a typo fix:

- **pre-commit** — trailing whitespace and end-of-file fixes, YAML/TOML/JSON
  syntax checks, merge-conflict markers, large-file and private-key detection,
  `ruff check --fix`, `ruff format`, `uv lock --check`, and the
  `llms-full.txt` sync check.
- **pre-push** — `ty check`. No hook runs the test suite.

Do not bypass hooks with `--no-verify`. If a hook is wrong, fix the hook in
`.pre-commit-config.yaml` in its own pull request. `uv run nox -s prek` runs
the same hooks over the whole tree, which is what CI does.

## Release policy

The version is derived from Git tags by `setuptools-scm` (`v1.2.3` becomes
`1.2.3`), so the project follows [Semantic Versioning](https://semver.org/):
patch for compatible fixes, minor for compatible features, major for breaking
changes.

Releases are cut from `main` after CI passed on `dev`. The steps and the one-time PyPI setup are in
[docs/development/release.md](docs/development/release.md).

Pushing a `v*` tag triggers `.github/workflows/release.yml`, which verifies that
the tag matches the version `setuptools-scm` derives, re-runs the test and lint
workflows, runs `build_check`, publishes the wheel and sdist to PyPI through
Trusted Publishing, and only then creates the GitHub release. A tag that does
not match the derived version fails before anything is published.
