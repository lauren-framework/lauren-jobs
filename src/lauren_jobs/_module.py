"""``JobsModule.for_root`` / ``for_root_async`` / ``for_testing`` (private; public via ``lauren_jobs``)."""

from __future__ import annotations

import math
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import Any, Literal

from lauren import module, use_factory, use_value
from lauren.scheduling import Clock, ManualClock, ServiceContext, SystemClock, hosted_service

from ._adapter import NullRequestContextAdapter, RequestContextAdapter
from ._backend import JobBackend
from ._commands import JobsAdminCommands, JobsCommands
from ._errors import JOBS_CONFIG, startup_error
from ._queue import JobQueue
from ._registry import JobRegistry
from ._runtime import JobsRuntime
from ._settings import BUNDLE_ATTR, JobsBundle, JobsSettings, Workers, check_queue_name
from ._telemetry import JobsTelemetry, NullJobsTelemetry
from .backends import InlineJobBackend, MemoryJobBackend
from .testing import JobsTester

_BACKEND_METHODS = (
    "push",
    "push_unique",
    "fetch",
    "heartbeat",
    "complete",
    "fail",
    "release",
    "cancel",
    "get",
    "promote_scheduled",
    "dead",
    "requeue_dead",
    "stats",
    "acquire_scheduler_lease",
    "renew_scheduler_lease",
    "release_scheduler_lease",
    "get_schedule_cursor",
    "set_schedule_cursor",
    "advance_schedule_cursor",
    "persist_schedule_occurrence",
)


def _check_backend(backend: Any, *, embedded: Workers | None) -> None:
    missing = [name for name in _BACKEND_METHODS if not callable(getattr(backend, name, None))]
    if missing:
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule: backend {backend!r} does not implement the JobBackend protocol "
            f"(missing: {', '.join(missing)})",
            missing=missing,
        )
    if embedded is not None and not getattr(backend, "supports_workers", False):
        raise startup_error(
            JOBS_CONFIG,
            "JobsModule: embedded_workers is set but the "
            f"{getattr(backend, 'name', type(backend).__name__)!r} backend cannot serve long-running "
            "workers; use the memory backend (or a shared one)",
        )


def _positive(option: str, value: Any) -> float:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule: {option}= must be a number of seconds > 0, got {value!r}",
            option=option,
        )
    return float(value)


def _settings(
    *,
    default_queue: str,
    lease: float,
    poll_interval: float,
    clock: Clock,
    request_context: RequestContextAdapter | None,
    telemetry: JobsTelemetry | None,
    embedded_workers: Workers | None,
    keep_results: int = 10_000,
) -> JobsSettings:
    if embedded_workers is not None and not isinstance(embedded_workers, Workers):
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule: embedded_workers= must be a Workers(...), got {embedded_workers!r}",
        )
    if isinstance(keep_results, bool) or not isinstance(keep_results, int) or keep_results < 0:
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule: keep_results= must be an integer >= 0, got {keep_results!r}",
            option="keep_results",
        )
    adapter = request_context if request_context is not None else NullRequestContextAdapter()
    if not (
        callable(getattr(adapter, "capture", None)) and callable(getattr(adapter, "activate", None))
    ):
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule: request_context= must implement RequestContextAdapter, got {adapter!r}",
        )
    return JobsSettings(
        default_queue=check_queue_name(default_queue, where="JobsModule", option="default_queue"),
        lease=_positive("lease", lease),
        poll_interval=_positive("poll_interval", poll_interval),
        clock=clock,
        request_context=adapter,
        telemetry=telemetry if telemetry is not None else NullJobsTelemetry(),
        embedded_workers=embedded_workers,
        keep_results=keep_results,
    )


def _worker_service(workers: Workers) -> type:
    """The F14 hosted service that runs the embedded workers inside the web process."""

    @hosted_service(name="lauren-jobs.workers", stop_timeout=float(workers.drain_timeout) + 10.0)
    class JobsWorkerService:
        def __init__(self, runtime: JobsRuntime) -> None:
            self._runtime = runtime

        async def run(self, ctx: ServiceContext) -> None:
            await self._runtime.serve(self._runtime.worker_options(), until=ctx.wait_stopped())

    return JobsWorkerService


def _assemble(
    *,
    registry: JobRegistry,
    settings: JobsSettings,
    backend_provider: Any,
    imports: Sequence[type],
    commands: bool,
    testing: bool,
) -> type:
    providers: list[Any] = [
        use_value(provide=JobRegistry, value=registry),
        use_value(provide=JobsSettings, value=settings),
        backend_provider,
        JobsRuntime,
        JobQueue,
    ]
    if commands:
        providers.append(JobsCommands)
    if settings.embedded_workers is not None:
        providers.append(_worker_service(settings.embedded_workers))
    if testing:
        providers.append(JobsTester)

    @module(
        imports=list(imports),
        providers=providers,
        exports=[JobQueue, JobRegistry, JobBackend, JobsRuntime],
    )
    class _JobsModule:
        pass

    _JobsModule.__name__ = "JobsModule"
    _JobsModule.__qualname__ = "JobsModule"
    setattr(_JobsModule, BUNDLE_ATTR, JobsBundle(registry=registry, settings=settings))
    return _JobsModule


class JobsModule:
    """Wires durable background jobs into a Lauren app.

    ::

        @module(
            imports=[
                JobsModule.for_root(
                    backend=MemoryJobBackend(),
                    jobs=[SendWelcomeEmail],
                    embedded_workers=Workers(queues=["emails"], concurrency=4),
                ),
            ],
            providers=[EmailJobs],
        )
        class AppModule: ...

    The module exports :class:`~lauren_jobs.JobQueue`, :class:`~lauren_jobs.JobRegistry`
    and the ``JobBackend``. Import it **once** per app.
    """

    @classmethod
    def for_root(
        cls,
        *,
        backend: JobBackend | None = None,
        jobs: Iterable[type] = (),
        embedded_workers: Workers | None = None,
        default_queue: str = "default",
        lease: float = 60.0,
        poll_interval: float = 1.0,
        clock: Clock | None = None,
        request_context: RequestContextAdapter | None = None,
        telemetry: JobsTelemetry | None = None,
        commands: bool = True,
        keep_results: int = 10_000,
    ) -> type:
        """Return a fully wired ``@module`` for ``imports=[...]``.

        Args:
            backend: Where jobs live (default: a fresh :class:`~lauren_jobs.MemoryJobBackend`).
            jobs: The explicit allow-list of ``@job`` payload types. Every one needs
                exactly one ``@on_job`` handler and every handler must target a listed type.
            embedded_workers: Run workers inside this process as a hosted service.
            default_queue: Queue for jobs whose ``@job`` does not name one.
            lease: Default lease in seconds (workers heartbeat every third of it).
            poll_interval: Idle sleep of workers started without their own ``Workers``.
            clock: A ``lauren.scheduling.Clock`` for delays, leases and backoff
                (a ``ManualClock`` in tests); a memory backend adopts it.
            request_context: An adapter that carries request ids into jobs.
            commands: Register the ``jobs:*`` commands (default).

        Everything that can be checked without the provider graph is checked here
        and raises ``StartupError`` (``detail["reason"]`` in the ``jobs_*`` family);
        job <-> handler bindings are checked when the app starts (or on demand with
        :func:`~lauren_jobs.validate_jobs`).
        """
        chosen = backend if backend is not None else MemoryJobBackend()
        _check_backend(chosen, embedded=embedded_workers)
        use_clock = getattr(chosen, "use_clock", None)
        if clock is not None and callable(use_clock):
            use_clock(clock)
        settings = _settings(
            default_queue=default_queue,
            lease=lease,
            poll_interval=poll_interval,
            clock=clock or getattr(chosen, "clock", None) or SystemClock(),
            request_context=request_context,
            telemetry=telemetry,
            embedded_workers=embedded_workers,
            keep_results=keep_results,
        )
        set_keep_results = getattr(chosen, "set_keep_results", None)
        if callable(set_keep_results):
            set_keep_results(settings.keep_results)
        return _assemble(
            registry=JobRegistry(jobs, default_queue=settings.default_queue),
            settings=settings,
            backend_provider=use_value(provide=JobBackend, value=chosen),
            imports=(),
            commands=commands,
            testing=False,
        )

    @classmethod
    def for_root_async(
        cls,
        *,
        backend_factory: Callable[..., JobBackend | Awaitable[JobBackend]],
        injects: Iterable[Any] = (),
        imports: Sequence[type] = (),
        jobs: Iterable[type] = (),
        embedded_workers: Workers | None = None,
        default_queue: str = "default",
        lease: float = 60.0,
        poll_interval: float = 1.0,
        clock: Clock | None = None,
        request_context: RequestContextAdapter | None = None,
        telemetry: JobsTelemetry | None = None,
        commands: bool = True,
        keep_results: int = 10_000,
    ) -> type:
        """Like :meth:`for_root`, but the backend is built by a (sync or async) factory through DI.

        ``backend_factory`` receives the resolved ``injects`` tokens positionally
        (for example your settings class, provided by a module listed in
        ``imports=[...]`` so this module can see it). The factory's backend is
        started and closed with the app; ``embedded_workers`` is checked against
        its capabilities at startup.
        """
        settings = _settings(
            default_queue=default_queue,
            lease=lease,
            poll_interval=poll_interval,
            clock=clock or SystemClock(),
            request_context=request_context,
            telemetry=telemetry,
            embedded_workers=embedded_workers,
            keep_results=keep_results,
        )
        if not callable(backend_factory):
            raise startup_error(
                JOBS_CONFIG,
                f"JobsModule.for_root_async: backend_factory= must be callable, got {backend_factory!r}",
            )
        return _assemble(
            registry=JobRegistry(jobs, default_queue=settings.default_queue),
            settings=settings,
            backend_provider=use_factory(
                provide=JobBackend, factory=backend_factory, injects=tuple(injects)
            ),
            imports=imports,
            commands=commands,
            testing=False,
        )

    @classmethod
    def for_testing(
        cls,
        *,
        jobs: Iterable[type] = (),
        clock: Clock | None = None,
        mode: Literal["collect", "immediate"] = "collect",
        default_queue: str = "default",
        telemetry: JobsTelemetry | None = None,
        keep_results: int = 10_000,
    ) -> type:
        """A module for tests: an inline backend plus a :class:`~lauren_jobs.testing.JobsTester`.

        Jobs are collected (``mode="collect"``) until ``await jobs.drain()`` runs
        them with the real handlers and DI, or run inside ``enqueue`` itself
        (``mode="immediate"``). Time comes from a ``ManualClock`` (pass your own to
        share it), so delays and retry backoff never wait: advance the clock or call
        ``await jobs.run_scheduled()``. Resolve the helper with
        ``await app.container.resolve(JobsTester)``.
        """
        manual = clock if clock is not None else ManualClock()
        backend = InlineJobBackend(mode=mode, clock=manual)
        settings = _settings(
            default_queue=default_queue,
            lease=60.0,
            poll_interval=1.0,
            clock=manual,
            request_context=None,
            telemetry=telemetry,
            embedded_workers=None,
            keep_results=keep_results,
        )
        set_keep_results = getattr(backend, "set_keep_results", None)
        if callable(set_keep_results):
            set_keep_results(settings.keep_results)
        return _assemble(
            registry=JobRegistry(jobs, default_queue=settings.default_queue),
            settings=settings,
            backend_provider=use_value(provide=JobBackend, value=backend),
            imports=(),
            commands=True,
            testing=True,
        )


class JobsAdminModule:
    """Add operational admin commands to an existing jobs module without creating a backend.

    Use ``JobsAdminModule.for_root(jobs_module)`` alongside the supplied JobsModule in
    your application's imports; it contributes only ``jobs:purge-dead``.
    """

    @classmethod
    def for_root(cls, jobs_module: type) -> type:
        from lauren import module

        @module(imports=[jobs_module], providers=[JobsAdminCommands])
        class _JobsAdminModule:
            pass

        _JobsAdminModule.__name__ = "JobsAdminModule"
        _JobsAdminModule.__qualname__ = "JobsAdminModule"
        return _JobsAdminModule
