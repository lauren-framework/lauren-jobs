#!/usr/bin/env python3
"""Check the optional-dependency guards with exactly the extras named as arguments installed.

``import lauren_jobs`` must work without any extra; a missing extra must be reported as an
error that names the ``pip install`` target, and an installed one must import.
"""

from __future__ import annotations

import importlib
import sys

# extra -> (module, attribute used to prove that it works)
GUARDED = {
    "redis": ("lauren_jobs.backends.redis", "RedisJobBackend"),
    "postgres": ("lauren_jobs.backends.postgres", "PostgresJobBackend"),
}


def main(installed: list[str]) -> int:
    lauren_jobs = importlib.import_module("lauren_jobs")
    problems: list[str] = []
    for extra, (module, attribute) in GUARDED.items():
        try:
            getattr(importlib.import_module(module), attribute)
            available, message = True, ""
        except ImportError as exc:
            available, message = False, str(exc)
        if available != (extra in installed):
            problems.append(f"{extra}: available={available}, installed={extra in installed}")
        elif not available and f"lauren-jobs[{extra}]" not in message:
            problems.append(f"{extra}: the error does not name the extra: {message!r}")

    try:
        lauren_jobs.OpenTelemetryJobsTelemetry()
        available, message = True, ""
    except ImportError as exc:
        available, message = False, str(exc)
    if available != ("otel" in installed):
        problems.append(f"otel: available={available}, installed={'otel' in installed}")
    elif not available and "lauren-jobs[otel]" not in message:
        problems.append(f"otel: the error does not name the extra: {message!r}")

    for problem in problems:
        print(f"ERROR: {problem}", file=sys.stderr)
    if not problems:
        print(f"OK: import guards are right with extras {installed or 'none'}")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
