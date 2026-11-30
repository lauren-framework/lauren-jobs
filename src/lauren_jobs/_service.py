"""Core service for lauren-jobs."""

from __future__ import annotations

from lauren import Scope, injectable

from ._config import JobsConfig


@injectable(scope=Scope.SINGLETON)
class JobsService:
    """Injectable singleton that owns the job configuration.

    Inject it via the constructor: ``def __init__(self, svc: JobsService)``.
    The execution model (enqueue, leases, retries, schedules) is added here as
    the package grows; today the service exposes the configuration it was
    constructed with so callers and tests can inspect it.
    """

    def __init__(self, config: JobsConfig) -> None:
        self._config = config

    @property
    def config(self) -> JobsConfig:
        """The configuration this service was constructed with."""
        return self._config
