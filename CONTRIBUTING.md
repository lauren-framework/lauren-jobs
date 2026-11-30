# Contributing

Thanks for taking the time to contribute. This document covers setup, the
checks a change has to pass, and how releases are cut.

## Setup

Requirements: [uv](https://docs.astral.sh/uv/) and Git. Python itself is
installed by `uv` from `.python-version`.

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev   # installs runtime + dev tooling from the committed uv.lock
prek install          # wires the pre-commit and pre-push hooks
uv run nox            # the full default gate — should be green before you start
```

`uv.lock` is committed and nox installs with `--frozen`. Do not delete the
lockfile or edit it by hand; if you change dependencies in `pyproject.toml`,
refresh it with `uv lock` and commit both files together.

## Making changes

1. Branch from `main`: `git checkout -b feat/my-feature`.
2. Make the change, with tests.
3. Run `uv run nox` — the default gate must pass.
4. Add a `CHANGELOG.md` entry under `## [Unreleased]`.
5. Open a pull request.

If you add or rename a public symbol, update `llms.txt` and `llms-full.txt` in
the same commit. The `lint` session checks that every name in
`lauren_jobs.__all__` appears in `llms-full.txt`.

## Testing

```bash
uv run nox -s tests_unit          # fast unit tests, no coverage
uv run nox -s tests_integration   # wires components through the real factory
uv run nox -s tests               # full suite + coverage on every supported Python
uv run nox -s coverage            # full suite + terminal/XML/HTML reports
```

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
- The floor is **81** (`fail_under = 81`, `precision = 1`), enforced both by
  `[tool.coverage.report]` and by the `--cov-fail-under=81` flags in
  `noxfile.py`.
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
- Docstrings follow the Google style used by the docs build.
- Markdown must have no trailing whitespace (the hook enforces it).

## Sessions

`uv run nox` runs `lint`, `typecheck`, `tests`, `build_check` and `prek`. Run a
single session with `uv run nox -s <session>`. CI runs the same sessions with
an immutable lockfile: `uv run --frozen nox -s <session>`.

| Session | What it does |
|---|---|
| `lint` | `ruff check`, `ruff format --check`, and the `llms-full.txt` sync check |
| `format` | Rewrites the tree with `ruff format` and `ruff check --fix` |
| `format_check` | Fails if the tree is not canonically formatted, without writing |
| `typecheck` | `ty check` over `src`, `scripts` and `tests` |
| `tests` | Full pytest suite with coverage on every supported Python |
| `tests_unit` | Only `tests/unit`, without coverage |
| `tests_integration` | Only `tests/integration`, without coverage |
| `coverage` | Full suite with terminal, XML and HTML coverage reports |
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
- **pre-push** — `ty check` and `uv run pytest tests/unit -q`.

Do not bypass hooks with `--no-verify`. If a hook is wrong, fix the hook in
`.pre-commit-config.yaml` in its own pull request. `uv run nox -s prek` runs
the same hooks over the whole tree, which is what CI does.

## Release policy

The version is derived from Git tags by `setuptools-scm` (`v1.2.3` becomes
`1.2.3`), so the project follows [Semantic Versioning](https://semver.org/):
patch for compatible fixes, minor for compatible features, major for breaking
changes.

1. Move the `CHANGELOG.md` entries from `## [Unreleased]` into a dated
   `## [X.Y.Z] - YYYY-MM-DD` section, and add a fresh `## [Unreleased]`.
2. Commit the release: `git commit -m "chore: release vX.Y.Z"`.
3. Tag the commit and push the tag: `git tag vX.Y.Z && git push origin vX.Y.Z`.

Pushing a `v*` tag triggers `.github/workflows/release.yml`, which verifies that
the tag matches the version `setuptools-scm` derives, re-runs the test and lint
workflows, runs `build_check`, publishes the wheel and sdist to PyPI through
Trusted Publishing, and only then creates the GitHub release. A tag that does
not match the derived version fails before anything is published.
