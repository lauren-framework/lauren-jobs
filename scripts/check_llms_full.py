#!/usr/bin/env python3
"""Verify every public symbol in ``lauren_jobs.__all__`` is in ``llms-full.txt``.

This is the local hook counterpart of ``nox -s llms_check``.

Exit codes:
    0  All public symbols are referenced.
    1  At least one symbol is missing.
    2  Something is structurally wrong (no ``__all__``, file missing, …).
"""

from __future__ import annotations

import importlib
import pathlib
import sys


def main(argv: list[str]) -> int:
    try:
        pkg = importlib.import_module("lauren_jobs")
    except ImportError as exc:
        print(f"ERROR: cannot import lauren_jobs: {exc}", file=sys.stderr)
        print("Install the package first: pip install -e .", file=sys.stderr)
        return 2

    public = set(getattr(pkg, "__all__", ()) or ())
    if not public:
        print("ERROR: lauren_jobs.__all__ is empty or missing", file=sys.stderr)
        return 2

    source_dir = pathlib.Path(__file__).parent.parent
    # Try src/<module>/llms-full.txt first, then repo root
    candidates = [
        source_dir / "src" / "lauren_jobs" / "llms-full.txt",
        source_dir / "llms-full.txt",
    ]
    llms_path = next((p for p in candidates if p.exists()), None)
    if llms_path is None:
        print(
            "ERROR: llms-full.txt not found (checked src/lauren_jobs/ and repo root)",
            file=sys.stderr,
        )
        return 2

    text = llms_path.read_text(encoding="utf-8")
    missing = sorted(name for name in public if name not in text)
    if missing:
        print("ERROR: the following public symbols are missing from llms-full.txt:")
        for name in missing:
            print(f"  - {name}")
        print()
        print("Either add them to llms-full.txt or remove them from `lauren_jobs.__all__`.")
        return 1

    print(f"OK: all {len(public)} public symbols of `lauren_jobs` are in llms-full.txt")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
