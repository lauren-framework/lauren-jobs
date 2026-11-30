#!/usr/bin/env python3
"""Generate plain-Markdown API reference for the documentation site.

The generated pages are committed, so the website builds without importing
Python. Signatures and docstrings come from the installed package, which means
the reference cannot drift from the code as long as this script is re-run.

Usage::

    uv run python scripts/generate_api_docs.py

The output is deterministic: symbols and members are emitted in the order
listed in :data:`PAGES`, and nothing depends on wall-clock time or hash order.
"""

from __future__ import annotations

import dataclasses
import importlib
import inspect
import json
import re
import textwrap
from pathlib import Path
from typing import Any, NamedTuple

# ---------------------------------------------------------------------------
# Configuration — adapt to your package
# ---------------------------------------------------------------------------

PACKAGE = "lauren_jobs"
OUTPUT_DIR = Path(__file__).resolve().parent.parent / "docs" / "generated-reference"


class Section(NamedTuple):
    """A public symbol and the members that should be documented beneath it."""

    dotted: str
    members: tuple[str, ...] = ()


# Map output filename → ordered page entries. A plain string is emitted as
# written; a Section becomes a heading plus one subsection per member.
PAGES: dict[str, list[str | Section]] = {
    "index.md": [
        (
            "# lauren-jobs API Reference\n\n"
            "The complete public surface of `lauren_jobs`. This page is generated "
            "from the installed package by `scripts/generate_api_docs.py`; edit the "
            "source docstrings, not this file."
        ),
        Section("lauren_jobs.JobsModule", ("for_root", "for_testing")),
        Section("lauren_jobs.JobsService", ("config",)),
        Section("lauren_jobs.JobsConfig", ("example_setting",)),
    ],
}


# ---------------------------------------------------------------------------
# Docstring formatting — Google-style sections to Markdown
# ---------------------------------------------------------------------------

_SECTION_LABELS = {
    "Args": "Arguments",
    "Arguments": "Arguments",
    "Keyword Args": "Arguments",
    "Returns": "Returns",
    "Yields": "Yields",
    "Raises": "Raises",
    "Example": "Example",
    "Examples": "Examples",
    "Usage": "Usage",
    "Note": "Note",
    "Notes": "Notes",
    "Warning": "Warning",
    "Warnings": "Warning",
}
_SECTION_HEADER = re.compile(r"^(?P<label>" + "|".join(map(re.escape, _SECTION_LABELS)) + r"):$")
_RST_ROLE = re.compile(r":[a-z]+:`~?([^`]+)`")
_QUALIFIED_NAME = re.compile(r"\blauren_jobs(?:\.\w+)*\.")
_CODE_START = re.compile(r"^(?:from |import |@|class |def |async def |[A-Za-z_]\w*\s*[=(])")


def _plain(text: str) -> str:
    """Convert the reST roles used by the source docstrings to inline code."""
    text = _RST_ROLE.sub(lambda m: f"`{m.group(1).rsplit('.', 1)[-1]}`", text)
    return text.replace("``", "`")


def _shorten(source: str) -> str:
    """Drop lauren_jobs module prefixes so signatures show public names."""
    return _QUALIFIED_NAME.sub("", source)


def _paragraph(lines: list[str]) -> str:
    return _plain(" ".join(line.strip() for line in lines if line.strip()))


def _bullets(body: str) -> list[str]:
    """Turn a Google-style Args/Raises body into a Markdown list."""
    items: list[list[str]] = []
    for line in textwrap.dedent(body).strip().splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        match = re.match(r"^(?P<name>[^:]+):\s*(?P<text>.*)$", stripped)
        if match and not line.startswith((" ", "\t")):
            items.append([match.group("name").strip(), match.group("text").strip()])
        elif items:
            items[-1][1] = f"{items[-1][1]} {stripped}".strip()
    return [f"- `{name}` — {_plain(text)}".rstrip(" —") for name, text in items]


def _section_body(body: str, label: str) -> list[str]:
    if label in {"Arguments", "Raises"}:
        bullets = _bullets(body)
        if bullets:
            return bullets
    if label in {"Example", "Examples", "Usage"}:
        code = textwrap.dedent(body).strip()
        first = code.splitlines()[0] if code else ""
        if first and _CODE_START.match(first):
            return ["```python", code, "```"]
    return [f"**{label}:** {_paragraph(body.splitlines())}"]


def _format_docstring(doc: str | None) -> str:
    """Render a docstring as Markdown, preserving its paragraphs and sections."""
    if not doc:
        return ""

    lines = textwrap.dedent(doc).strip().splitlines()
    blocks: list[str] = []
    i = 0
    while i < len(lines):
        line = lines[i]
        stripped = line.strip()
        if not stripped:
            i += 1
            continue
        indented = line.startswith((" ", "\t"))

        # reST literal block: a top-level line ending in "::" followed by an
        # indented block becomes prose plus a fenced Python example.
        if not indented and stripped.endswith("::"):
            intro = stripped[:-2].rstrip()
            i += 1
            while i < len(lines) and not lines[i].strip():
                i += 1
            code: list[str] = []
            while i < len(lines) and (not lines[i].strip() or lines[i].startswith((" ", "\t"))):
                code.append(lines[i])
                i += 1
            blocks.append(f"{intro}:" if intro else "")
            blocks.append("```python\n" + textwrap.dedent("\n".join(code)).strip() + "\n```")
            continue

        header = _SECTION_HEADER.match(stripped)
        if header and not indented:
            label = _SECTION_LABELS[header.group("label")]
            i += 1
            body: list[str] = []
            while i < len(lines) and (not lines[i].strip() or lines[i].startswith((" ", "\t"))):
                body.append(lines[i])
                i += 1
            blocks.append("\n".join(_section_body("\n".join(body), label)))
            continue

        paragraph: list[str] = []
        while i < len(lines):
            stripped = lines[i].strip()
            if not stripped:
                break
            if not lines[i].startswith((" ", "\t")) and (
                _SECTION_HEADER.match(stripped) or stripped.endswith("::")
            ):
                break
            paragraph.append(lines[i])
            i += 1
        if paragraph:
            blocks.append(_paragraph(paragraph))

    return "\n\n".join(block for block in blocks if block)


# ---------------------------------------------------------------------------
# Symbol rendering
# ---------------------------------------------------------------------------


def _signature(obj: Any) -> inspect.Signature | None:
    """Return the signature with string annotations resolved when possible."""
    for eval_str in (True, False):
        try:
            return inspect.signature(obj, eval_str=eval_str)
        except (TypeError, ValueError, NameError, AttributeError):
            continue
    return None


def _code_block(source: str) -> list[str]:
    return ["```python", source, "```"]


def _format_class(obj: type, name: str) -> list[str]:
    lines: list[str] = []
    decorator = "@dataclass\n" if dataclasses.is_dataclass(obj) else ""
    lines.extend(_code_block(f"{decorator}class {name}:"))

    class_doc = _format_docstring(inspect.getdoc(obj))
    if class_doc:
        lines.extend(["", class_doc])
    return lines


def _format_callable(obj: Any, name: str, decorator: str = "") -> list[str]:
    lines: list[str] = []
    signature = _signature(obj)
    if signature is None:
        source = f"{decorator}def {name}(...):"
    else:
        source = f"{decorator}def {name}{signature}:"
    lines.extend(_code_block(_shorten(source)))

    doc = _format_docstring(inspect.getdoc(obj))
    if doc:
        lines.extend(["", doc])
    return lines


def _format_field(obj: type, field: dataclasses.Field[Any]) -> list[str]:
    annotation = field.type if isinstance(field.type, str) else field.type.__name__
    source = f"{field.name}: {annotation}"
    if field.default is not dataclasses.MISSING:
        default = (
            json.dumps(field.default) if isinstance(field.default, str) else repr(field.default)
        )
        source += f" = {default}"
    return _code_block(source)


def _format_member(cls: type, name: str) -> list[str]:
    lines: list[str] = [f"### `{name}`", ""]

    if dataclasses.is_dataclass(cls):
        for field in dataclasses.fields(cls):
            if field.name == name:
                lines.extend(_format_field(cls, field))
                return lines

    raw = inspect.getattr_static(cls, name)

    if isinstance(raw, property):
        assert raw.fget is not None
        lines.extend(_format_callable(raw.fget, name, decorator="@property\n"))
    elif isinstance(raw, classmethod):
        lines.extend(_format_callable(raw.__func__, name, decorator="@classmethod\n"))
    elif isinstance(raw, staticmethod):
        lines.extend(_format_callable(raw.__func__, name, decorator="@staticmethod\n"))
    elif callable(raw):
        lines.extend(_format_callable(raw, name))
    else:
        annotation = ""
        try:
            annotations = inspect.get_annotations(cls)
        except (TypeError, ValueError):
            annotations = {}
        if name in annotations:
            annotation = f": {annotations[name]}"
        lines.extend(_code_block(f"{name}{annotation} = {raw!r}"))
    return lines


def _format_symbol(section: Section) -> str:
    """Return Markdown documentation for one public symbol and its members."""
    parts = section.dotted.rsplit(".", 1)
    if len(parts) != 2:
        raise ValueError(f"expected a dotted symbol path, got {section.dotted!r}")

    mod_path, name = parts
    mod = importlib.import_module(mod_path)
    obj = getattr(mod, name)

    lines: list[str] = [f"## `{name}`", ""]
    if inspect.isclass(obj):
        lines.extend(_format_class(obj, name))
        if section.members:
            lines.append("")
            for index, member in enumerate(section.members):
                if index:
                    lines.append("")
                lines.extend(_format_member(obj, member))
    else:
        lines.extend(_format_callable(obj, name))

    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Generator — should not need editing unless you change the format
# ---------------------------------------------------------------------------


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    for filename, entries in PAGES.items():
        out = OUTPUT_DIR / filename
        parts: list[str] = []
        for entry in entries:
            if isinstance(entry, Section):
                parts.append(_format_symbol(entry))
            else:
                parts.append(entry.strip() + "\n")
        out.write_text("\n".join(parts), encoding="utf-8")
        print(f"  wrote {out.relative_to(Path.cwd())}")
    print(f"Generated {len(PAGES)} reference page(s) in {OUTPUT_DIR.relative_to(Path.cwd())}")


if __name__ == "__main__":
    main()
