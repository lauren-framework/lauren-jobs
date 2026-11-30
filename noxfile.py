"""Nox automation for lauren-jobs.

This file is the canonical task runner — every check that runs in CI runs
here.

Discoverability
---------------
List every session::

    nox -l

Run the default session set (everything that gates a PR)::

    nox

Run one session::

    nox -s tests
    nox -s lint
    nox -s docs

Pass extra arguments to the session's tool (after ``--``)::

    nox -s tests -- -k my_test -v
    nox -s docs -- --strict

Design principles
-----------------
1. **Idempotent.** Every session is safe to re-run.
2. **Reuse-friendly.** Sessions opt into ``reuse_venv=True`` when stable.
3. **CI parity.** A green ``nox`` locally implies green CI.
4. **No hidden state.** Build / release sessions wipe ``dist/`` first.
"""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import nox

# ---------------------------------------------------------------------------
# Project layout
# ---------------------------------------------------------------------------
ROOT = Path(__file__).parent
SRC_DIR = ROOT / "src"
TESTS_DIR = ROOT / "tests"
DOCS_BUILD_DIR = ROOT / "site"
DIST_DIR = ROOT / "dist"
BUILD_DIR = ROOT / "build"
DOCS_REQUIREMENTS = ROOT / "docs-requirements.txt"

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
PRIMARY_PYTHON = os.environ.get("LAUREN_PKG_PRIMARY_PYTHON", "3.12")
SUPPORTED_PYTHONS = ["3.11", "3.12", "3.13", "3.14"]

nox.options.sessions = ["lint", "tests", "format", "build", "build_check", "llms_check", "prek"]
nox.options.reuse_existing_virtualenvs = True
nox.options.error_on_missing_interpreters = False
nox.options.stop_on_first_error = False


def _install_dev(session: nox.Session) -> None:
    """Install all dev dependencies from pyproject.toml via uv sync."""
    session.run("uv", "sync", "--extra", "dev", "--active", external=True)


def _install_all(session: nox.Session) -> None:
    """Install every extra + dev deps (0.1.0 has no optional backends yet, so this is ``dev``)."""
    _install_dev(session)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@nox.session(python=SUPPORTED_PYTHONS)
def tests(session: nox.Session) -> None:
    """Run the full test suite (unit + integration)."""
    _install_dev(session)
    args = session.posargs or ["-q"]
    session.run("pytest", str(TESTS_DIR), *args)


@nox.session(python=PRIMARY_PYTHON, name="tests_unit")
def tests_unit(session: nox.Session) -> None:
    """Run only unit tests under tests/unit/."""
    _install_dev(session)
    args = session.posargs or ["-q"]
    session.run("pytest", str(TESTS_DIR / "unit"), *args)


@nox.session(python=PRIMARY_PYTHON, name="tests_integration")
def tests_integration(session: nox.Session) -> None:
    """Run only integration tests under tests/integration/."""
    _install_all(session)
    args = session.posargs or ["-q"]
    session.run("pytest", str(TESTS_DIR / "integration"), *args)


@nox.session(python=PRIMARY_PYTHON, name="tests_e2e")
def tests_e2e(session: nox.Session) -> None:
    """Run only the subprocess end-to-end tests under tests/e2e/."""
    _install_dev(session)
    args = session.posargs or ["-q"]
    session.run("pytest", str(TESTS_DIR / "e2e"), *args)


@nox.session(python=PRIMARY_PYTHON, name="tests_extras")
def tests_extras(session: nox.Session) -> None:
    """Verify import guards work correctly for each optional-dep combination.

    Extend the ``extras`` tuple to match the package's own optional extras.
    Each entry installs that combination and runs the unit suite; the test
    suite itself is responsible for skipping tests that need missing deps and
    asserting that importing the guarded module raises ``ImportError`` in the
    bare case.
    """
    # Replace with the actual extras defined in pyproject.toml:
    extras = ("",)  # e.g. ("", "redis", "all")
    for extra in extras:
        session.log(f"--- Testing extra: {extra!r} ---")
        if extra:
            session.run(
                "uv",
                "sync",
                "--extra",
                extra,
                "--extra",
                "dev",
                "--active",
                external=True,
            )
        else:
            _install_dev(session)
        args = session.posargs or ["-q"]
        session.run("pytest", str(TESTS_DIR / "unit"), *args)


@nox.session(python=PRIMARY_PYTHON, name="tests_verbose")
def tests_verbose(session: nox.Session) -> None:
    """Run the full test suite with verbose output."""
    _install_dev(session)
    args = session.posargs or ["-v"]
    session.run("pytest", str(TESTS_DIR), *args)


@nox.session(python=PRIMARY_PYTHON)
def coverage(session: nox.Session) -> None:
    """Run tests under coverage and print a terminal summary."""
    _install_dev(session)
    session.run("uv", "pip", "install", "coverage[toml]", "pytest-cov", external=True)
    args = session.posargs or [
        str(TESTS_DIR / "unit"),
        str(TESTS_DIR / "integration"),
        "--cov-report=term-missing",
        "--cov-report=xml",
    ]
    session.run("pytest", "--cov=lauren_jobs", "--cov-branch", *args, "-q")


@nox.session(python=PRIMARY_PYTHON)
def benchmark(session: nox.Session) -> None:
    """Run performance benchmarks (excluded from the default test run)."""
    _install_dev(session)
    session.run("uv", "pip", "install", "pytest-benchmark>=4.0", external=True)
    args = session.posargs or ["-v", "-m", "benchmark", str(TESTS_DIR / "benchmarks")]
    session.run("pytest", *args)


@nox.session(python=PRIMARY_PYTHON)
def eval_(session: nox.Session) -> None:
    """Run evaluation tests (requires external API keys)."""
    _install_dev(session)
    args = session.posargs or ["-m", "eval", "-v", str(TESTS_DIR / "eval")]
    session.run("pytest", *args)


# ---------------------------------------------------------------------------
# Lint / type-check
# ---------------------------------------------------------------------------


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def lint(session: nox.Session) -> None:
    """Run ruff against the package and tests.

    Use ``nox -s lint -- --fix`` to auto-fix.
    """
    session.install("ruff>=0.6")
    extra = session.posargs or []
    session.run("ruff", "check", "src", "tests", *extra)
    session.run("ruff", "format", "--check", "src", "tests", external=False)


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def format(session: nox.Session) -> None:  # noqa: A001
    """Auto-format the codebase with ruff."""
    session.install("ruff>=0.6")
    session.run("ruff", "format", "src", "tests")
    session.run("ruff", "check", "--fix", "src", "tests")


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def typecheck(session: nox.Session) -> None:
    """Run mypy over the package."""
    _install_dev(session)
    session.run("uv", "pip", "install", "mypy>=1.10", external=True)
    args = session.posargs or ["src"]
    session.run("mypy", *args)


# ---------------------------------------------------------------------------
# Documentation
# ---------------------------------------------------------------------------


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def docs_install(session: nox.Session) -> None:
    """Install MkDocs + Material requirements."""
    if DOCS_REQUIREMENTS.exists():
        session.install("-r", str(DOCS_REQUIREMENTS))
    else:
        session.install(
            "mkdocs>=1.6",
            "mkdocs-material>=9.5",
            "pymdown-extensions>=10.7",
            "mkdocstrings[python]>=0.27",
            "griffe>=1.0",
        )


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def docs(session: nox.Session) -> None:
    """Build the documentation site into ./site (strict mode)."""
    if DOCS_REQUIREMENTS.exists():
        session.install("-r", str(DOCS_REQUIREMENTS))
    else:
        session.install(
            "mkdocs>=1.6",
            "mkdocs-material>=9.5",
            "pymdown-extensions>=10.7",
            "mkdocstrings[python]>=0.27",
            "griffe>=1.0",
        )
    session.run("python", "scripts/generate_api_docs.py")
    args = session.posargs or ["--strict"]
    session.run("mkdocs", "build", *args)


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True, name="docs_serve")
def docs_serve(session: nox.Session) -> None:
    """Serve the docs locally with live reload at http://localhost:8000."""
    if DOCS_REQUIREMENTS.exists():
        session.install("-r", str(DOCS_REQUIREMENTS))
    else:
        session.install(
            "mkdocs>=1.6",
            "mkdocs-material>=9.5",
            "pymdown-extensions>=10.7",
            "mkdocstrings[python]>=0.27",
            "griffe>=1.0",
        )
    session.run("python", "scripts/generate_api_docs.py")
    session.run("mkdocs", "serve", *session.posargs)


# ---------------------------------------------------------------------------
# Build & release
# ---------------------------------------------------------------------------


def _clean_build_artifacts() -> None:
    for path in (DIST_DIR, BUILD_DIR):
        if path.exists():
            shutil.rmtree(path)
    for egg in ROOT.glob("*.egg-info"):
        shutil.rmtree(egg)


@nox.session(python=PRIMARY_PYTHON)
def build(session: nox.Session) -> None:
    """Build wheel + sdist into ./dist."""
    _clean_build_artifacts()
    session.install("build>=1.2")
    session.run("python", "-m", "build")
    if DIST_DIR.exists():
        session.log("Built artefacts:")
        for art in sorted(DIST_DIR.iterdir()):
            session.log(f"  {art.name}  ({art.stat().st_size} bytes)")


@nox.session(python=PRIMARY_PYTHON, name="build_check")
def build_check(session: nox.Session) -> None:
    """Validate the built distributions with ``twine check``."""
    if not DIST_DIR.exists() or not any(DIST_DIR.iterdir()):
        session.error("dist/ is empty; run `nox -s build` first or chain them: `nox -s build build_check`.")
    session.install("twine>=5.1")
    session.run("twine", "check", *[str(p) for p in DIST_DIR.iterdir()])


@nox.session(python=PRIMARY_PYTHON, name="release_test")
def release_test(session: nox.Session) -> None:
    """Upload wheel + sdist to TestPyPI."""
    build(session)  # type: ignore[arg-type]
    build_check(session)  # type: ignore[arg-type]
    session.install("twine>=5.1")
    session.run(
        "twine",
        "upload",
        "--repository-url",
        "https://test.pypi.org/legacy/",
        *[str(p) for p in DIST_DIR.iterdir()],
    )


@nox.session(python=PRIMARY_PYTHON)
def release(session: nox.Session) -> None:
    """Upload wheel + sdist to the real PyPI.

    Refuses to run without an explicit ``--yes`` posarg::

        nox -s release -- --yes
    """
    if "--yes" not in session.posargs:
        session.error(
            "Refusing to release without --yes. "
            "Run: nox -s release -- --yes\n"
            "Better: tag the commit and let the release.yml workflow publish."
        )
    build(session)  # type: ignore[arg-type]
    build_check(session)  # type: ignore[arg-type]
    session.install("twine>=5.1")
    session.run("twine", "upload", *[str(p) for p in DIST_DIR.iterdir()])


# ---------------------------------------------------------------------------
# Repository hygiene
# ---------------------------------------------------------------------------


@nox.session(python=False)
def clean(session: nox.Session) -> None:
    """Remove build artefacts, caches, and the docs site."""
    targets = [
        BUILD_DIR,
        DIST_DIR,
        DOCS_BUILD_DIR,
        ROOT / ".pytest_cache",
        ROOT / ".mypy_cache",
        ROOT / ".ruff_cache",
        ROOT / ".coverage",
        ROOT / "htmlcov",
        ROOT / "coverage.xml",
        ROOT / ".nox",
    ]
    for path in targets:
        if path.exists():
            session.log(f"Removing {path.relative_to(ROOT)}")
            if path.is_dir():
                shutil.rmtree(path)
            else:
                path.unlink()
    for egg in ROOT.glob("*.egg-info"):
        shutil.rmtree(egg)
    removed = 0
    for pycache in ROOT.rglob("__pycache__"):
        if any(part in {".venv", "venv", ".nox"} for part in pycache.parts):
            continue
        shutil.rmtree(pycache)
        removed += 1
    if removed:
        session.log(f"Removed {removed} __pycache__ directories")


# ---------------------------------------------------------------------------
# Documentation invariants
# ---------------------------------------------------------------------------


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True, name="llms_check")
def llms_check(session: nox.Session) -> None:
    """Verify every public symbol in lauren_jobs is referenced in llms-full.txt."""
    session.install("-e", ".")
    session.run(
        "python",
        str(ROOT / "scripts" / "check_llms_full.py"),
        *session.posargs,
    )


# ---------------------------------------------------------------------------
# Pre-commit / prek
# ---------------------------------------------------------------------------


@nox.session(python=PRIMARY_PYTHON, reuse_venv=True)
def prek(session: nox.Session) -> None:
    """Run the prek (pre-commit) hook suite across the repository."""
    session.install("prek>=0.3")
    args = session.posargs or ["run", "--all-files", "--show-diff-on-failure"]
    session.run("prek", *args)


# ---------------------------------------------------------------------------
# Convenience aggregator
# ---------------------------------------------------------------------------


@nox.session(python=False, name="ci")
def ci(session: nox.Session) -> None:
    """Run the full CI matrix locally (lint + tests + typecheck + docs)."""
    sessions = ["lint", "tests", "typecheck", "docs"]
    nox_bin = shutil.which("nox") or "nox"
    for s in sessions:
        session.log(f"--- nox -s {s} ---")
        session.run(nox_bin, "-s", s, external=True)


__all__ = [
    "benchmark",
    "build",
    "build_check",
    "ci",
    "clean",
    "coverage",
    "docs",
    "docs_install",
    "docs_serve",
    "eval_",
    "format",
    "lint",
    "llms_check",
    "prek",
    "release",
    "release_test",
    "tests",
    "tests_integration",
    "tests_unit",
    "tests_verbose",
    "typecheck",
]
