"""lauren-jobs — TODO: one-sentence description."""

from __future__ import annotations

from importlib.metadata import version, PackageNotFoundError

from ._module import JobsModule
from ._service import JobsService, JobsConfig

__all__ = [
    "JobsModule",
    "JobsService",
    "JobsConfig",
]

try:
    __version__: str = version("lauren-jobs")
except PackageNotFoundError:
    __version__ = "0.0.0+unknown"
