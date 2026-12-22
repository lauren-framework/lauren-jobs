"""The README quick start must run exactly as written."""

from __future__ import annotations

import ast
import importlib
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
MARKER = re.compile(r"<!-- quickstart -->\s*```python\n(.*?)```", re.S)


def _block(path: Path) -> str:
    match = MARKER.search(path.read_text(encoding="utf-8"))
    assert match is not None, f"no <!-- quickstart --> python block in {path}"
    return match.group(1)


def test_readme_quick_start_runs(tmp_path: Path) -> None:
    script = tmp_path / "quickstart.py"
    script.write_text(_block(ROOT / "README.md"), encoding="utf-8")
    result = subprocess.run(
        [sys.executable, str(script)],
        capture_output=True,
        text=True,
        timeout=120,
        cwd=tmp_path,
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), os.environ.get("PYTHONPATH", "")]),
        },
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip()  # it prints what happened


def test_getting_started_embeds_the_same_quick_start() -> None:
    readme = _block(ROOT / "README.md")
    guide = _block(ROOT / "docs" / "getting-started" / "quick-start.md")
    assert guide.strip() == readme.strip()


PAGES = [ROOT / "README.md", *(ROOT / "docs").rglob("*.md"), *(ROOT / "skills").rglob("*.md")]
FENCE = re.compile(r"^```python\n(.*?)^```", re.S | re.M)


def test_documented_code_parses_and_imports_what_exists() -> None:
    """Fragments use names from the surrounding text, but syntax and imports must be right."""
    checked = 0
    for page in PAGES:
        if "generated-reference" in page.parts:
            continue
        for block in FENCE.findall(page.read_text(encoding="utf-8")):
            where = f"{page.relative_to(ROOT)}:\n{block}"
            try:
                tree = ast.parse(block)
            except SyntaxError as exc:
                raise AssertionError(where) from exc
            for node in ast.walk(tree):
                if not isinstance(node, ast.ImportFrom) or not node.module:
                    continue
                if node.module.split(".")[0] not in ("lauren", "lauren_jobs"):
                    continue
                if node.module.startswith("lauren_jobs.backends."):
                    pytest.importorskip(node.module, exc_type=ImportError)
                module = importlib.import_module(node.module)
                missing = [a.name for a in node.names if not hasattr(module, a.name)]
                assert not missing, f"{missing} in {where}"
            checked += 1
    assert checked > 20
