"""Core service for lauren-jobs."""

from __future__ import annotations

from lauren import injectable, Scope

from ._config import JobsConfig


@injectable(scope=Scope.SINGLETON)
class JobsService:
    """TODO: describe what this service does.

    Inject via constructor: ``def __init__(self, svc: JobsService)``.
    """

    def __init__(self, config: JobsConfig) -> None:
        self._config = config
        # TODO: initialise your service state here

    # TODO: add your public methods here
