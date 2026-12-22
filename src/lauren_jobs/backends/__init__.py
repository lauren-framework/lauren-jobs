"""Job backends: in-process ones, and Redis / PostgreSQL behind their optional extras.

``RedisJobBackend`` and ``PostgresJobBackend`` are loaded on first access, so
importing this package never needs ``redis`` or ``asyncpg``.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .inline import InlineJobBackend
from .memory import MemoryJobBackend

if TYPE_CHECKING:
    from .postgres import PostgresJobBackend as PostgresJobBackend
    from .redis import RedisJobBackend as RedisJobBackend

__all__ = ["InlineJobBackend", "MemoryJobBackend"]


def __getattr__(name: str) -> Any:
    if name == "RedisJobBackend":
        from .redis import RedisJobBackend

        return RedisJobBackend
    if name == "PostgresJobBackend":
        from .postgres import PostgresJobBackend

        return PostgresJobBackend
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
