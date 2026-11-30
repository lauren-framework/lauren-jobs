# Productionization inventory (baseline)

Captured before making additional changes in the productionization workflow. The pre-existing working-tree edits and untracked files were treated as in-scope; they were inspected and preserved.

## Project classification

`lauren-jobs` is a distributable Python library with a `src/lauren_jobs/` package, public `__all__` (`JobsConfig`, `JobsModule`, `JobsService`), `py.typed`, sdist/wheel build, and no application entry point or CLI. It integrates with Lauren and AnyIO. Python floor: `>=3.11`; declared supported versions: 3.11–3.14; primary: 3.12. No native extensions or optional runtime extras are declared.

## Existing engineering setup

- Build backend: `setuptools.build_meta`, with `setuptools-scm` deriving version from Git tags. This is intentional and release-workflow-coupled; do not replace with Hatchling or static version metadata.
- Runtime dependencies: `lauren>=1.13.0`, `anyio>=4.0`.
- Dependency lock: `uv.lock` is present in the working tree and contains exact versions and hashes; `uv sync --frozen` is used by nox. `.python-version` is 3.12.
- Tool configuration: pyproject.toml contains Ruff, ty, pytest and coverage configuration; PEP 735 `dev` group. Branch coverage floor is 81% in configuration and nox arguments.
- Quality automation: nox has lint/typecheck/tests/build_check/prek default sessions and auxiliary sessions; prek has hygiene/Ruff/lock/API checks on commit and ty/unit tests on push. Workflows include tests, lint, release, docs, CodeQL and stale issue handling.
- Tests are separated into unit and integration trees.
- Discovery files include LICENSE, CHANGELOG, AGENTS, CLAUDE, llms text files, and project skill docs.

## Baseline evidence

At inspection, repository had one commit (`5528e2f chore: scaffold lauren-jobs from lauren-package-template`) and many pre-existing modified/untracked files, including project source, tests, build metadata and CI. Python 3.13.13, uv 0.11.8.

- `uv run --group dev pytest -q`: **15 passed** (exit 0).
- `uv run --group dev ruff check .`: **failed** (exit 1): one `SIM102` finding in `scripts/generate_api_docs.py` around nested conditionals at line 183.
- uv emitted an environment warning because ambient `VIRTUAL_ENV=/root/python_projects/agenthicc/.venv` does not match this project's `.venv`; uv ignored that environment. The warning did not prevent the tests from passing.

## Baseline deviations / considerations

- The skill's Hatchling default is not appropriate here: `setuptools-scm` is required by tag-derived releases, and `MANIFEST.in` is active. Preserve setuptools and document it as a deliberate load-bearing exception.
- The repository's README currently says the package is not yet published; release configuration exists but publication remains a separate external action. No release was attempted.
- `llms.txt` and `llms-full.txt` contain TODO/placeholder content despite API synchronization checks; content accuracy remains a documentation review item.
- Existing nox includes additional project-specific docs and API-doc sessions beyond the generic twelve-session vocabulary; retain if consistent and verified.
