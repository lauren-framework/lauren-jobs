"""Payload encoding and decoding (private): JSON in, validated payload objects out.

Encoding uses lauren's public ``StdlibJSONEncoder`` (dataclasses, enums, dates,
UUIDs, Decimals, pydantic models and msgspec structs are all handled; anything
else raises ``TypeError`` at enqueue time rather than being stored half-broken).
Decoding uses lauren's public ``TypeCompiler``: the decoder is compiled once at
startup, and a payload that no longer fits its type raises at fetch time and is
dead-lettered by the worker as ``payload_invalid``. No pickle, ever.
"""

from __future__ import annotations

import dataclasses
import json
import sys
import typing
from collections.abc import Callable
from typing import Any

from lauren.serialization import StdlibJSONEncoder

_ENCODER = StdlibJSONEncoder(fallback="error")


def encode_payload(payload: Any) -> bytes:
    """The compact JSON of a payload object (``TypeError`` if it holds something unserializable)."""
    return _ENCODER.encode_compact(payload)


def payload_kind(tp: Any) -> str | None:
    """``"dataclass"``, ``"typeddict"``, ``"namedtuple"``, ``"msgspec"``, ``"pydantic"`` or ``None``.

    Only the payload shapes lauren validates natively are accepted; ``msgspec`` and
    ``pydantic`` are recognised without importing them (a subclass implies the
    module is already loaded).
    """
    if not isinstance(tp, type):
        return None
    if dataclasses.is_dataclass(tp):
        return "dataclass"
    if typing.is_typeddict(tp):
        return "typeddict"
    if issubclass(tp, tuple) and hasattr(tp, "_fields"):
        return "namedtuple"
    msgspec = sys.modules.get("msgspec")
    if msgspec is not None and issubclass(tp, msgspec.Struct):
        return "msgspec"
    pydantic = sys.modules.get("pydantic")
    if pydantic is not None and issubclass(tp, pydantic.BaseModel):
        return "pydantic"
    return None


def compile_decoder(
    type_compiler: Any,
    tp: type,
    version: int = 1,
    upgrades: tuple[tuple[int, Callable[[Any], Any]], ...] = (),
) -> Callable[[bytes, int], Any]:
    """Compile ``tp`` once and return ``decode(raw_json_bytes, stored_version) -> payload``.

    Raises whatever the type compiler raises for a type it cannot handle; the
    caller turns that into a startup error. The returned callable raises
    ``ValueError`` (bad JSON or ``ValidationFailed``) for data that does not fit.
    """
    compiled = type_compiler.compile(tp)

    migration_map = dict(upgrades)

    def decode(raw: bytes, stored_version: int = 1) -> Any:
        if stored_version < 1 or stored_version > version:
            raise ValueError(
                f"unsupported payload version {stored_version}; current version is {version}"
            )
        value = json.loads(raw)
        for step in range(stored_version, version):
            try:
                value = migration_map[step](value)
            except KeyError as exc:
                raise ValueError(f"missing payload migration from version {step}") from exc
        return compiled.validate(value)

    return decode
