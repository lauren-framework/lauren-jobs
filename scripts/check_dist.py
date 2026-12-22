"""Check the contents of the archives produced by the build session.

``twine check --strict`` validates metadata only, and the sdist include list is a
set of globs: both would accept a wheel that ships ``tests/`` or an sdist that
sweeps up the workspace-local ``.cache/`` directory. Nobody notices either until a
release is downloaded, so the archive members are inspected here while the build
session still has them on disk.
"""

from __future__ import annotations

import pathlib
import sys
import tarfile
import zipfile

PACKAGE = "lauren_jobs"
DIST = pathlib.Path("dist")

# Entries declared by MANIFEST.in, plus the metadata setuptools adds itself
# (PKG-INFO and the compatibility setup.cfg stub). Anything else reached the
# archive by accident.
ALLOWED_SDIST_ENTRIES = frozenset(
    {
        ".gitignore",
        "CHANGELOG.md",
        "LICENSE",
        "MANIFEST.in",
        "PKG-INFO",
        "README.md",
        "SECURITY.md",
        "docs",
        "llms-full.txt",
        "llms.txt",
        "mkdocs.yml",
        "pyproject.toml",
        "scripts",
        "setup.cfg",
        "src",
        "tests",
        "uv.lock",
    }
)
REQUIRED_SDIST_ENTRIES = frozenset(
    {"LICENSE", "README.md", "pyproject.toml", "src", "tests", "uv.lock"}
)
# Workspace-local caches and outputs. They are excluded from every tool, but a glob
# in the sdist include list is not a tool, so they need an explicit guard as well.
FORBIDDEN_SDIST_DIRS = frozenset(
    {".agenthicc", ".cache", ".nox", ".venv", "dist", "htmlcov", "site"}
)


def _second_level(names: list[str]) -> set[str]:
    """Return the entries sitting directly below the archive's root directory."""
    entries: set[str] = set()
    for name in names:
        parts = pathlib.PurePosixPath(name).parts
        if len(parts) >= 2:
            entries.add(parts[1])
    return entries


def _check_wheel(path: pathlib.Path) -> list[str]:
    """Return the problems found in one wheel."""
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()

    problems: list[str] = []
    top_level = {name.split("/", 1)[0] for name in names}
    if PACKAGE not in top_level:
        problems.append(f"{path.name}: no {PACKAGE}/ directory")
    stray = sorted(
        entry for entry in top_level if entry != PACKAGE and not entry.endswith(".dist-info")
    )
    if stray:
        problems.append(f"{path.name}: unexpected top-level entries {stray}")
    if f"{PACKAGE}/py.typed" not in names:
        problems.append(f"{path.name}: missing {PACKAGE}/py.typed")
    return problems


def _check_sdist(path: pathlib.Path) -> list[str]:
    """Return the problems found in one sdist."""
    with tarfile.open(path, "r:*") as archive:
        names = [member.name for member in archive.getmembers()]

    if not names:
        return [f"{path.name}: archive is empty"]

    problems: list[str] = []
    roots = sorted({pathlib.PurePosixPath(name).parts[0] for name in names})
    if len(roots) != 1:
        problems.append(f"{path.name}: expected one root directory, found {roots}")

    entries = _second_level(names)
    leaked = sorted(entries & FORBIDDEN_SDIST_DIRS)
    if leaked:
        problems.append(f"{path.name}: must not carry {leaked}")
    unexpected = sorted(entries - ALLOWED_SDIST_ENTRIES - FORBIDDEN_SDIST_DIRS)
    if unexpected:
        problems.append(f"{path.name}: unexpected entries {unexpected}")
    missing = sorted(REQUIRED_SDIST_ENTRIES - entries)
    if missing:
        problems.append(f"{path.name}: missing required entries {missing}")
    return problems


def check() -> list[str]:
    """Return every problem found in ``dist/``; an empty list means it is shippable."""
    if not DIST.is_dir():
        return [f"{DIST}/ does not exist, run `uv run nox -s build` first"]

    wheels = sorted(DIST.glob("*.whl"))
    sdists = sorted(DIST.glob("*.tar.gz"))
    problems: list[str] = []
    if len(wheels) != 1:
        problems.append(f"expected exactly one wheel in {DIST}/, found {len(wheels)}")
    if len(sdists) != 1:
        problems.append(f"expected exactly one sdist in {DIST}/, found {len(sdists)}")
    for wheel in wheels:
        problems.extend(_check_wheel(wheel))
    for sdist in sdists:
        problems.extend(_check_sdist(sdist))
    return problems


def main() -> int:
    """Print the problems, or one summary line, and return the process exit status."""
    problems = check()
    if problems:
        print("distribution check failed:", file=sys.stderr)
        for problem in problems:
            print(f"  {problem}", file=sys.stderr)
        return 1
    print(f"distribution check passed: one wheel, one sdist, {PACKAGE} present, nothing stray")
    return 0


if __name__ == "__main__":
    sys.exit(main())
