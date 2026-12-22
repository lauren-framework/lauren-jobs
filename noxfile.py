"""Nox sessions for lauren-jobs.

Every session runs on the ``uv`` backend: nox points ``UV_PROJECT_ENVIRONMENT`` at
the session's virtualenv and the session then runs ``uv sync --frozen --group dev``
into it. ``--frozen`` means the install cannot re-resolve, so a local run reproduces
CI instead of quietly picking up a newer release of some dependency.

Sessions are the only supported entry point for checks. Hooks and workflows call
them as ``uv run nox -s <session>``, which keeps the command a developer types and
the command CI runs byte-identical.
"""

from __future__ import annotations

import pathlib
import shutil

import nox

PRIMARY_PYTHON = "3.12"
# ADAPT: keep this list in step with `requires-python` in pyproject.toml.
SUPPORTED_PYTHONS = ["3.11", "3.12", "3.13", "3.14", "3.15"]

nox.options.default_venv_backend = "uv"
# Reusing virtualenvs keeps a warm default run under a minute; the `uv sync` inside
# every session still repairs the environment when uv.lock moves.
nox.options.reuse_venv = "yes"
nox.options.sessions = ["lint", "typecheck", "tests", "build_check", "prek"]

COVERAGE_ARGS = [
    "--cov=lauren_jobs",
    "--cov-branch",
    # Duplicated from [tool.coverage.report] fail_under on purpose: a bare `pytest`
    # run has to enforce the same floor as the sessions, not a laxer default.
    "--cov-fail-under=95",
    "--cov-report=term-missing:skip-covered",
    "--cov-report=xml",
    "--cov-report=html",
]


def _sync(session: nox.Session) -> None:
    """Install the locked dev environment into the session's virtualenv."""
    session.run_install(
        "uv",
        "sync",
        "--frozen",
        "--group",
        "dev",
        "--inexact",
        external=True,
    )


def _install_extras(session: nox.Session) -> None:
    """Install optional backend and telemetry dependencies for full validation."""
    session.run_install(
        "uv",
        "pip",
        "install",
        "-e",
        ".[redis,postgres,otel]",
        external=True,
    )


def _build(session: nox.Session) -> None:
    """Build into an empty ``dist/`` so a stale archive cannot pass the checks."""
    shutil.rmtree("dist", ignore_errors=True)
    session.run("uv", "build", external=True)


def _pytest(session: nox.Session, *args: str) -> None:
    """Run pytest with the coverage configuration the project enforces."""
    session.run("pytest", *args, *COVERAGE_ARGS, *session.posargs)


@nox.session(python=PRIMARY_PYTHON)
def lint(session: nox.Session) -> None:
    """Check lint rules, formatting and the public-API documentation sync."""
    _sync(session)
    session.run("ruff", "check", "--force-exclude", *session.posargs)
    session.run("ruff", "format", "--check", "--force-exclude")
    session.run("python", "scripts/check_llms_full.py")


@nox.session(python=PRIMARY_PYTHON)
def typecheck(session: nox.Session) -> None:
    """Type-check the package, the scripts and the tests."""
    _sync(session)
    _install_extras(session)
    session.run("ty", "check", *session.posargs)


@nox.session(python=SUPPORTED_PYTHONS)
def tests(session: nox.Session) -> None:
    """Run the whole suite with the coverage floor, on every supported Python."""
    _sync(session)
    _install_extras(session)
    _pytest(session)


@nox.session(python=PRIMARY_PYTHON)
def build_check(session: nox.Session) -> None:
    """Build the archives and validate both their metadata and their contents."""
    _sync(session)
    _build(session)
    # Filter by extension: `uv build` also writes dist/.gitignore, which a plain
    # directory listing would hand to twine as an "unknown distribution format".
    archives = sorted(
        str(path)
        for path in pathlib.Path("dist").glob("*")
        if path.name.endswith((".whl", ".tar.gz"))
    )
    session.run("twine", "check", "--strict", *archives)
    session.run("python", "scripts/check_dist.py")


@nox.session(python=PRIMARY_PYTHON)
def prek(session: nox.Session) -> None:
    """Run every hook over the whole tree; CI issues the same command unchanged."""
    _sync(session)
    session.run("prek", "run", "--all-files", "--show-diff-on-failure", *session.posargs)


@nox.session(python=PRIMARY_PYTHON)
def format(session: nox.Session) -> None:
    """Rewrite the tree into the canonical formatting and fix what can be fixed."""
    _sync(session)
    session.run("ruff", "format", "--force-exclude", *session.posargs)
    session.run("ruff", "check", "--fix", "--force-exclude")


@nox.session(python=PRIMARY_PYTHON)
def format_check(session: nox.Session) -> None:
    """Fail, without writing, when the tree is not canonically formatted."""
    _sync(session)
    session.run("ruff", "format", "--check", "--force-exclude", *session.posargs)


@nox.session(python=PRIMARY_PYTHON)
def tests_extras(session: nox.Session) -> None:
    """Install optional backends and verify imports and their tests."""
    _sync(session)
    session.run("uv", "pip", "install", "-e", ".[redis,postgres,otel]", external=True)
    session.run(
        "python",
        "-c",
        "from lauren_jobs.backends.redis import RedisJobBackend; from lauren_jobs.backends.postgres import PostgresJobBackend; from lauren_jobs._telemetry import OpenTelemetryJobsTelemetry; assert RedisJobBackend and PostgresJobBackend and OpenTelemetryJobsTelemetry",
    )
    session.run(
        "pytest",
        "tests/unit/test_redis_backend.py",
        "tests/unit/test_postgres_backend.py",
        "tests/unit/test_telemetry.py",
        *session.posargs,
    )
    if session.env.get("REDIS_URL"):
        session.run(
            "python",
            "-c",
            "import asyncio, os; from lauren_jobs.backends.redis import RedisJobBackend; from lauren_jobs.testing import run_backend_contract; asyncio.run(run_backend_contract(lambda: RedisJobBackend(url=os.environ['REDIS_URL'])))",
        )
    if session.env.get("POSTGRES_DSN"):
        session.run("pytest", "tests/integration/test_postgres_backend.py", *session.posargs)


@nox.session(python=SUPPORTED_PYTHONS)
def tests_unit(session: nox.Session) -> None:
    """Run only the fast unit tests, without coverage."""
    _sync(session)
    session.run("pytest", "tests/unit", *session.posargs)


@nox.session(python=SUPPORTED_PYTHONS)
def tests_integration(session: nox.Session) -> None:
    """Run only the integration tests, without coverage."""
    _sync(session)
    session.run("pytest", "tests/integration", *session.posargs)


@nox.session(python=PRIMARY_PYTHON)
def coverage(session: nox.Session) -> None:
    """Run the suite and write the terminal, XML and HTML coverage reports."""
    _sync(session)
    _install_extras(session)
    _pytest(session)


@nox.session(python=PRIMARY_PYTHON)
def build(session: nox.Session) -> None:
    """Build a wheel and an sdist into a clean ``dist/``."""
    _sync(session)
    _build(session)


@nox.session(python=PRIMARY_PYTHON)
def docs(session: nox.Session) -> None:
    """Build the MkDocs site, treating warnings as errors."""
    _sync(session)
    session.run("python", "scripts/generate_api_docs.py")
    session.run("mkdocs", "build", "--strict", *session.posargs)


@nox.session(python=PRIMARY_PYTHON)
def llms_check(session: nox.Session) -> None:
    """Verify every public symbol in lauren_jobs is referenced in llms-full.txt."""
    _sync(session)
    session.run("python", "scripts/check_llms_full.py", *session.posargs)


@nox.session(python=False)
def clean(session: nox.Session) -> None:
    """Delete build output, coverage reports and tool caches."""
    # The virtualenvs under .nox/ are left alone: deleting the interpreter that is
    # running this session breaks the remaining sessions of the same run.
    for name in ("build", "dist", "htmlcov", "site", ".pytest_cache", ".ruff_cache", ".cache"):
        target = pathlib.Path(name)
        if target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
            session.log(f"removed {name}/")
    for name in (".coverage", "coverage.xml"):
        target = pathlib.Path(name)
        if target.is_file():
            target.unlink()
            session.log(f"removed {name}")
