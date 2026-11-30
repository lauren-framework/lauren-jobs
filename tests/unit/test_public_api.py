from __future__ import annotations

from pathlib import Path

import lauren_jobs

ROOT = Path(__file__).resolve().parents[2]


def test_every_name_in_all_exists_and_is_unique() -> None:
    names = lauren_jobs.__all__
    assert len(names) == len(set(names))
    for name in names:
        assert hasattr(lauren_jobs, name), name


def test_every_public_symbol_is_documented_in_llms_files() -> None:
    full = (ROOT / "llms-full.txt").read_text(encoding="utf-8")
    short = (ROOT / "llms.txt").read_text(encoding="utf-8")
    assert "lauren-jobs" in short
    missing = [name for name in lauren_jobs.__all__ if name not in full]
    assert not missing, missing


def test_scaffold_placeholders_are_gone() -> None:
    for name in ("JobsService", "JobsConfig", "example_setting"):
        assert not hasattr(lauren_jobs, name)
    offenders = [
        str(path.relative_to(ROOT))
        for path in [
            *ROOT.glob("src/**/*.py"),
            ROOT / "README.md",
            ROOT / "AGENTS.md",
            ROOT / "CLAUDE.md",
        ]
        if "TODO" in path.read_text(encoding="utf-8")
    ]
    assert not offenders, offenders


def test_version_is_a_string() -> None:
    assert isinstance(lauren_jobs.__version__, str) and lauren_jobs.__version__
