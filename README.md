<p align="center">
  <img src="https://raw.githubusercontent.com/lauren-framework/lauren-assets/refs/heads/main/framework/lauren-logo-only.png" width=40%></img>
</p>
<div align="center">
  <h1><i>lauren-jobs</i></h1>
</div>
<p align="center">
    <em>Durable background jobs for the Lauren framework &mdash; a DI-native foundation with typed configuration, an explicit public API and a reproducible quality gate.</em>
</p>
<p align="center">
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/tests.yml?query=branch%3Amain+event%3Apush">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/tests.yml/badge.svg?branch=main&event=push" alt="Test">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/lint.yml?query=branch%3Amain+event%3Apush">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/lint.yml/badge.svg?branch=main&event=push" alt="Lint">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/codeql.yml?query=branch%3Amain">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/codeql.yml/badge.svg?branch=main" alt="CodeQL">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/blob/main/LICENSE">
    <img src="https://img.shields.io/github/license/lauren-framework/lauren-jobs.svg?color=%2334D058" alt="License">
</a>
<a href="https://github.com/astral-sh/ruff">
    <img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff">
</a>
<a href="https://github.com/astral-sh/ty">
    <img src="https://img.shields.io/badge/type%20checked-ty-blue.svg" alt="Checked with ty">
</a>
<a href="https://github.com/j178/prek">
    <img src="https://img.shields.io/badge/pre--commit-prek-FAB040.svg?logo=pre-commit&logoColor=white" alt="prek">
</a>
</p>

---

**Documentation**: <a href="https://lauren-jobs.lauren-py.dev" target="_blank">https://lauren-jobs.lauren-py.dev</a>

**Source Code**: <a href="https://github.com/lauren-framework/lauren-jobs" target="_blank">https://github.com/lauren-framework/lauren-jobs</a>

---

## For AI Agents & Coding Assistants

### Install all skills in one command

```bash
# Claude Code, Cursor, Copilot, Continue, Codex CLI — auto-detected
npx skills add lauren-framework/lauren-jobs
```

This copies the `SKILL.md` context packs from `skills/` into your agent's
global skills directory (`~/.claude/skills/`, `~/.cursor/skills/`, etc.).

| Resource | What it contains |
|---|---|
| [`llms.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms.txt) | Short package overview — start here |
| [`llms-full.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms-full.txt) | Complete API reference — every public symbol, signature and field |
| [`AGENTS.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/AGENTS.md) | Agent rules, by-task lookup, file ownership, common errors, definition of done |
| [`CLAUDE.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/CLAUDE.md) | Commands, package layout, golden rules |
| [`skills/`](https://github.com/lauren-framework/lauren-jobs/tree/main/skills/) | Copy-paste skill guides for common tasks |
| [Design principles](#design-principles) | The constraints every change has to respect |

---

## Project status

This repository is the **scaffold** for `lauren-jobs`, and it says so on
purpose. Three public types are implemented and tested:

- `JobsModule` wires the package into a Lauren application.
- `JobsService` is an injectable singleton that exposes its configuration.
- `JobsConfig` is a plain dataclass with one field, `example_setting`.

The job execution model described in the package metadata — typed payloads,
DI-aware handlers, retries, leases, schedules and pluggable backends — is **not
implemented yet**. See [Roadmap](#roadmap-the-job-execution-model) for the
boundary. Nothing in this README claims a capability the code does not have.

## Design principles

- **Explicit public API.** Exactly three names are exported in
  `lauren_jobs.__all__`. A lint-session script fails the build when a public
  name is missing from `llms-full.txt`.
- **DI first.** Host applications never construct the service; they import a
  module from `JobsModule` and let Lauren's container resolve `JobsService`.
- **Honest scope.** Features ship when they are implemented and tested, not
  when the description sounds good.
- **Reproducible.** `uv.lock` is committed; nox installs with `--frozen`, and
  CI runs `uv run --frozen nox -s <session>`.
- **Typed.** The package ships `py.typed` and is checked with `ty`.
- **Tested.** pytest with branch coverage and a floor of 81, enforced by both
  the pytest arguments and `[tool.coverage.report]`.

## Features

- **Module factory** — `JobsModule.for_root(config)` returns a ready-made
  `@module` that providers `JobsConfig` and `JobsService` and exports
  `JobsService`; `JobsModule.for_testing()` does the same with defaults.
- **Injectable singleton** — `JobsService` is declared with
  `@injectable(scope=Scope.SINGLETON)` and can be constructor-injected into
  controllers and other providers.
- **Read-only configuration access** — the service exposes the configuration it
  was constructed with through a `.config` property; there is no setter.
- **Plain configuration type** — `JobsConfig` is a dataclass with no dependency
  on the DI container, so it can be built anywhere and passed to
  `for_root(config)`.
- **Typed public surface** — `py.typed` (PEP 561) plus a strict `ty` run over
  `src`, `scripts` and `tests`.
- **Agent-ready documentation** — `llms.txt`, `llms-full.txt`, `AGENTS.md`,
  `CLAUDE.md` and skill packs, with the public API kept in sync by a hook and a
  nox session.
- **One-command quality gate** — `uv run nox` runs lint, type checking, tests,
  build validation and hooks exactly as CI does.

## Requirements

Python **3.11**, **3.12**, **3.13** and **3.14** are supported.

Runtime dependencies:

- [lauren](https://github.com/lauren-framework/lauren-framework) `>=1.13.0` —
  modules, dependency injection and the testing client.
- [anyio](https://anyio.readthedocs.io/) `>=4.0` — async primitives.

There are no optional extras yet. Development tooling lives in the `dev`
dependency group and is never published.

## Installation

`lauren-jobs` is not published to PyPI yet, so install it from source:

```bash
git clone https://github.com/lauren-framework/lauren-jobs
cd lauren-jobs
uv sync --group dev
```

Verify the import and the public surface:

```bash
uv run python -c "import lauren_jobs; print(lauren_jobs.__all__)"
# ['JobsConfig', 'JobsModule', 'JobsService']
```

For a consuming application, add the checkout as a path dependency (for
example `uv add --editable ../lauren-jobs`) until a release is on PyPI.

## Quick start

The script below is a complete, runnable example. It wires the module with a
custom `JobsConfig`, injects `JobsService` into a controller and calls the
route through Lauren's test client.

```python
from lauren import LaurenFactory, controller, get, module
from lauren.testing import TestClient
from lauren_jobs import JobsConfig, JobsModule, JobsService


@controller("/settings")
class SettingsController:
    def __init__(self, jobs: JobsService) -> None:
        self.jobs = jobs

    @get("/")
    def show(self) -> dict:
        return {"example_setting": self.jobs.config.example_setting}


@module(
    imports=[JobsModule.for_root(JobsConfig(example_setting="custom"))],
    controllers=[SettingsController],
)
class AppModule:
    pass


client = TestClient(LaurenFactory.create(AppModule))
print(client.get("/settings/").json())
```

Output:

```text
{'example_setting': 'custom'}
```

The configuration object you pass to `for_root` is the object the injected
service exposes; no copy is made and no global state is involved.

## Module wiring

`JobsModule.for_root()` returns a fully-wired Lauren module class. Place it in
`imports=` of the module that should see the service:

```python
from lauren import module
from lauren_jobs import JobsConfig, JobsModule


@module(imports=[JobsModule.for_root(JobsConfig(example_setting="custom"))])
class AppModule:
    pass
```

`JobsModule.for_testing()` is the same wiring with default configuration, for
test modules that do not care about settings:

```python
from lauren import module
from lauren_jobs import JobsModule


@module(imports=[JobsModule.for_testing()])
class TestAppModule:
    pass
```

`for_root()` is implemented in `src/lauren_jobs/_module.py`: it registers the
configuration with `use_value(provide=JobsConfig, value=cfg)`, registers
`JobsService`, and exports only `JobsService`.

## Dependency injection

`JobsService` is a singleton provider. Inject it through a constructor
annotation; the container supplies the instance that the module already built
with your config:

```python
from lauren import Scope, injectable
from lauren_jobs import JobsService


@injectable(scope=Scope.SINGLETON)
class ReportBuilder:
    def __init__(self, jobs: JobsService) -> None:
        self.jobs = jobs

    def describe(self) -> str:
        return self.jobs.config.example_setting
```

The service is read-only by design: `.config` returns the `JobsConfig` it was
constructed with, and the service has no mutator. Code that needs different
settings should get them from a differently configured module rather than
mutating a shared singleton.

## Configuration

`JobsConfig` is a plain dataclass. Its complete surface today is:

| Field | Type | Default | Meaning |
|---|---|---|---|
| `example_setting` | `str` | `"default"` | Placeholder setting used to prove configuration pass-through |

```python
from lauren_jobs import JobsConfig

config = JobsConfig(example_setting="custom")
assert config.example_setting == "custom"
```

The dataclass deliberately has no DI import. It is a value object: construct it
at the edge of the application and hand it to `JobsModule.for_root(config)`.

## Roadmap: the job execution model

The following capabilities are **not implemented** in this scaffold. They are
listed so the gap between the description and the code is explicit:

- an enqueue API with typed payloads;
- DI-aware handlers and worker execution;
- retries with backoff, and leases / visibility timeouts;
- schedules (interval and cron);
- pluggable persistence backends.

When these land, they will arrive as new public names in `lauren_jobs.__all__`,
new sections in `llms-full.txt`, and unit plus integration coverage. Until
then, `JobsService` does one thing: it exposes its configuration.

## Development sessions

`uv run nox` is the default gate and runs `lint`, `typecheck`, `tests`,
`build_check` and `prek`. Run one session at a time with
`uv run nox -s <session>`; CI runs `uv run --frozen nox -s <session>`.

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

## Contributing

Setup, the coverage and hook policies, and the release process are in
[`CONTRIBUTING.md`](CONTRIBUTING.md). Agent-specific rules and the definition
of done are in [`AGENTS.md`](AGENTS.md).

```bash
uv sync --group dev   # install the locked development environment
prek install          # install the pre-commit and pre-push hooks
uv run nox            # the full default gate
```

## License

MIT — see [LICENSE](LICENSE).
