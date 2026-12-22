#!/usr/bin/env python3
"""Generate plain-Markdown API reference for the companion website.

Writes files to ``docs/generated-reference/``.  These are committed so the
website's production build works without requiring Python.

Usage::

    python scripts/generate_api_docs.py

Requirements:
    griffe>=1.0   (available via ``pip install griffe`` or the docs extras)
"""

from __future__ import annotations

import importlib
import inspect
import textwrap
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration — adapt to your package
# ---------------------------------------------------------------------------

PACKAGE = "lauren_jobs"
OUTPUT_DIR = Path(__file__).resolve().parent.parent / "docs" / "generated-reference"

# Map output filename -> list of "module.SymbolName" strings (or heading tuples).
_SECTIONS: list[tuple[str, list[str]]] = [
    (
        "Defining jobs",
        [
            "job",
            "on_job",
            "schedule",
            "get_schedule",
            "Schedule",
            "JobMeta",
            "OnJobMeta",
            "Unique",
            "Backoff",
            "JobContext",
        ],
    ),
    ("Control flow", ["RetryJob", "DiscardJob", "JobTimeoutError"]),
    (
        "Enqueueing and inspecting",
        ["JobQueue", "JobRef", "JobRecord", "JobState", "JobError", "JobErrorCode", "JobRegistry"],
    ),
    (
        "Module wiring",
        [
            "JobsModule",
            "JobsAdminModule",
            "JobsSettings",
            "Workers",
            "validate_jobs",
            "attach_signals",
        ],
    ),
    (
        "Runtime and workers",
        [
            "JobsRuntime",
            "JobTable",
            "JobBinding",
            "WorkerOptions",
            "WorkerSupervisor",
            "WorkerReport",
        ],
    ),
    (
        "Backends",
        [
            "JobBackend",
            "JobEnvelope",
            "HeartbeatResult",
            "MemoryJobBackend",
            "InlineJobBackend",
            "backends.redis.RedisJobBackend",
            "backends.postgres.PostgresJobBackend",
        ],
    ),
    (
        "Signals",
        [
            "JobEvent",
            "JobEnqueued",
            "JobStarted",
            "JobSucceeded",
            "JobFailed",
            "JobDead",
            "JobCancelled",
        ],
    ),
    (
        "Request context",
        [
            "LaurenRequestContextAdapter",
            "NullRequestContextAdapter",
            "RequestContextAdapter",
            "RequestMeta",
        ],
    ),
    ("Telemetry", ["JobsTelemetry", "NullJobsTelemetry", "OpenTelemetryJobsTelemetry"]),
]

_PAGE: list[str | tuple[str, str]] = [
    ("# lauren-jobs API Reference\n\nComplete API reference for `lauren_jobs`.", ""),
]
for _title, _names in _SECTIONS:
    _PAGE.append((f"## {_title}\n", ""))
    _PAGE.extend(f"{PACKAGE}.{_name}" for _name in _names)
_PAGE.append(("## Test helpers (`lauren_jobs.testing`)\n", ""))
_PAGE.extend(f"{PACKAGE}.testing.{_name}" for _name in ("JobsTester", "run_backend_contract"))

PAGES: dict[str, list[str | tuple[str, str]]] = {"index.md": _PAGE}


# ---------------------------------------------------------------------------
# Generator — should not need editing unless you change the format
# ---------------------------------------------------------------------------


def _format_symbol(dotted: str) -> str:
    """Return Markdown documentation for a dotted symbol path."""
    parts = dotted.rsplit(".", 1)
    if len(parts) == 1:
        return f"<!-- unresolvable symbol path: {dotted} -->\n"

    mod_path, name = parts
    try:
        mod = importlib.import_module(mod_path)
        obj = getattr(mod, name)
    except (ImportError, AttributeError) as exc:
        # A silent placeholder would publish a reference with a hole in it.
        raise SystemExit(f"cannot document {dotted}: {exc}") from exc

    lines: list[str] = []

    # Heading
    prefix = "####" if "." in mod_path else "###"
    lines.append(f"{prefix} `{name}`\n")

    # Signature
    try:
        sig = inspect.signature(obj)
        if inspect.isclass(obj):
            lines.append(f"```python\nclass {name}{sig}\n```\n")
        else:
            lines.append(f"```python\ndef {name}{sig}\n```\n")
    except (ValueError, TypeError):
        lines.append(f"```python\n{name}\n```\n")

    # Docstring
    doc = inspect.getdoc(obj)
    if doc:
        lines.append(textwrap.dedent(doc) + "\n")

    return "\n".join(lines) + "\n"


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for filename, entries in PAGES.items():
        out = OUTPUT_DIR / filename
        parts: list[str] = []
        for entry in entries:
            if isinstance(entry, tuple):
                heading, _ = entry
                parts.append(heading + "\n")
            else:
                parts.append(_format_symbol(entry))
        out.write_text("\n".join(parts).rstrip() + "\n", encoding="utf-8")
        print(f"  wrote {out.relative_to(Path.cwd())}")
    print(f"Generated {len(PAGES)} reference page(s) in {OUTPUT_DIR.relative_to(Path.cwd())}")


if __name__ == "__main__":
    main()
