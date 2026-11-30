"""The README quick start must run exactly as written."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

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
