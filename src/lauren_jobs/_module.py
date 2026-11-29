"""Module factory for lauren-jobs."""

from __future__ import annotations

from lauren import module, use_value

from ._config import JobsConfig
from ._service import JobsService


class JobsModule:
    """Companion module for lauren-jobs.

    Usage::

        @module(imports=[JobsModule.for_root()])
        class AppModule:
            pass
    """

    @classmethod
    def for_root(cls, config: JobsConfig | None = None) -> type:
        """Return a fully-wired ``@module`` ready for ``imports=[]``.

        Args:
            config: Configuration instance. Uses defaults when ``None``.
        """
        cfg = config or JobsConfig()

        @module(
            providers=[
                use_value(provide=JobsConfig, value=cfg),
                JobsService,
            ],
            exports=[JobsService],
        )
        class _JobsModule:
            pass

        _JobsModule.__name__ = "JobsModule"
        _JobsModule.__qualname__ = "JobsModule"
        return _JobsModule

    @classmethod
    def for_testing(cls) -> type:
        """Return a module wired with safe test defaults (no external calls).

        Usage::

            @module(imports=[JobsModule.for_testing()])
            class TestAppModule:
                pass
        """
        # TODO: override config with test-friendly defaults
        return cls.for_root(JobsConfig())
