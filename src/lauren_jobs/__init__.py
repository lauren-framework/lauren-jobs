"""lauren-jobs — durable background jobs for the Lauren framework."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from ._config import JobsConfig
from ._module import JobsModule
from ._service import JobsService

__all__ = [
    "JobsConfig",
    "JobsModule",
    "JobsService",
]

try:
    __version__: str = version("lauren-jobs")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"
