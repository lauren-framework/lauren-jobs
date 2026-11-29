<p align="center">
  <img src="https://raw.githubusercontent.com/lauren-framework/lauren-assets/refs/heads/main/framework/lauren-logo-only.png" width=40%></img>
</p>
<div align="center">
  <h1><i>lauren-jobs</i></h1>
</div>
<p align="center">
    <em>Durable background jobs for Lauren — typed payloads, DI-aware handlers, retries, leases, schedules and pluggable backends.</em>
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
<a href="https://codecov.io/gh/lauren-framework/lauren-jobs">
    <img src="https://img.shields.io/codecov/c/github/lauren-framework/lauren-jobs?color=%2334D058&label=coverage" alt="Coverage">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/v/lauren-jobs?color=%2334D058&label=pypi%20package" alt="Package version">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/pyversions/lauren-jobs.svg?color=%2334D058" alt="Supported Python versions">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/dm/lauren-jobs.svg?color=%2334D058&label=downloads" alt="Downloads">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/blob/main/LICENSE">
    <img src="https://img.shields.io/github/license/lauren-framework/lauren-jobs.svg?color=%2334D058" alt="License">
</a>
<a href="https://github.com/astral-sh/ruff">
    <img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff">
</a>
<a href="https://mypy.readthedocs.io/en/stable/">
    <img src="https://img.shields.io/badge/types-mypy-blue.svg" alt="Checked with mypy">
</a>
<a href="https://github.com/j178/prek">
    <img src="https://img.shields.io/badge/pre--commit-prek-FAB040.svg?logo=pre-commit&logoColor=white" alt="prek">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/discussions">
    <img src="https://img.shields.io/github/discussions/lauren-framework/lauren-jobs?color=%2334D058&label=discussions" alt="Discussions">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/stargazers">
    <img src="https://img.shields.io/github/stars/lauren-framework/lauren-jobs.svg?style=social&label=Star" alt="GitHub Stars">
</a>
</p>

---

**Documentation**: <a href="https://github.com/lauren-framework/lauren-jobs" target="_blank">https://github.com/lauren-framework/lauren-jobs</a>

**Source Code**: <a href="https://github.com/lauren-framework/lauren-jobs" target="_blank">https://github.com/lauren-framework/lauren-jobs</a>

---

## For AI Agents & Coding Assistants

### Install all skills in one command

```bash
# Claude Code, Cursor, Copilot, Continue, Codex CLI — auto-detected
npx skills add lauren-framework/lauren-jobs
```

This copies all SKILL.md context packs into your agent's global skills
directory (`~/.claude/skills/`, `~/.cursor/skills/`, etc.).

| Resource | What it contains |
|---|---|
| [`llms.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms.txt) | 2 KB package overview — start here |
| [`llms-full.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms-full.txt) | Complete API reference — all symbols, signatures, common errors |
| [`AGENTS.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/AGENTS.md) | Agent rules, by-task lookup, file ownership, common errors, definition of done |
| [`CLAUDE.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/CLAUDE.md) | Conventions, commands, golden rules |
| [`skills/`](https://github.com/lauren-framework/lauren-jobs/tree/main/skills/) | Copy-paste skill guides for common tasks |

---

## Installation

```bash
pip install lauren-jobs
```

## Quick start

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule

@module(imports=[JobsModule.for_root()])
class AppModule:
    pass

app = LaurenFactory.create(AppModule)
```

## Documentation

Full docs at <https://github.com/lauren-framework/lauren-jobs>.

## License

MIT — see [LICENSE](LICENSE).
