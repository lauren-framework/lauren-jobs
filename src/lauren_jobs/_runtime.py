"""``JobsRuntime``: the per-app singleton tying registry, backend, handlers and workers together.

Lifecycle, in the order lauren runs it:

1. ``LaurenFactory.create`` builds the graph (``JobsModule.for_root`` already
   validated everything that does not need the providers).
2. ``app.startup()`` emits ``StartupBegin``; the module-level listener below
   hands the live app to this runtime (core offers no other way for a provider
   to reach its app, and the default bus copies the listener into every app).
3. ``@post_construct`` compiles the ``name -> handler`` table, which validates
   every job <-> handler binding and raises ``StartupError`` on any mismatch:
   before the first request is served, before any worker fetches a job.

``validate_jobs(app)`` runs step 3 on a built, not yet started app, for a
fail-fast check right after ``LaurenFactory.create``.
"""

from __future__ import annotations

import asyncio
import dataclasses
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from lauren import Scope, injectable, post_construct, pre_destruct
from lauren.scheduling import Clock
from lauren.signals import LifecycleEvent, SignalBus, StartupBegin, get_default_bus

from ._adapter import RequestContextAdapter
from ._backend import JobBackend, check_backend_protocol
from ._codec import encode_payload
from ._errors import JOBS_BAD_SCHEDULE, JOBS_CONFIG, startup_error
from ._executor import JobExecutor
from ._handlers import JobTable, compile_table
from ._registry import JobRegistry
from ._schedule import GRACE, Schedule, get_schedule
from ._settings import BUNDLE_ATTR, JobsBundle, JobsSettings, Workers
from ._signals import JobEnqueued, JobEvent
from ._telemetry import JobsTelemetry
from ._types import JobEnvelope, JobRecord
from ._worker import WorkerOptions, WorkerReport, WorkerSupervisor

if TYPE_CHECKING:
    from lauren import LaurenApp
    from lauren.context import OperationScope
    from lauren.logging import Logger


_DRAIN_LIMIT = 10_000
#: Seconds without a renewal after which another process may take over scheduling.
_MIN_LEADER_TTL = 15.0


def bundle_of(app: LaurenApp) -> JobsBundle:
    """The :class:`JobsBundle` of the one ``JobsModule`` ``app`` imports (``StartupError`` otherwise)."""
    found = [
        module.__dict__[BUNDLE_ATTR]
        for module in app.module_graph.modules
        if BUNDLE_ATTR in module.__dict__
    ]
    if not found:
        raise startup_error(
            JOBS_CONFIG,
            "this app does not import JobsModule.for_root() / for_testing(); import it in a module "
            "of the graph",
        )
    if len(found) > 1:  # pragma: no cover - core already rejects a provider declared by two modules
        raise startup_error(
            JOBS_CONFIG,
            f"JobsModule is imported {len(found)} times; import exactly one JobsModule per app",
            count=len(found),
        )
    bundle = found[0]
    assert isinstance(bundle, JobsBundle)
    return bundle


def validate_jobs(app: LaurenApp) -> JobTable:
    """Validate every job <-> handler binding of a built app without starting it.

    ``LaurenFactory.create`` returns before any provider is constructed, so the
    checks that need the provider graph (handlers, signatures, payload
    decoders) run at ``app.startup()``. Call this right after ``create`` to get
    the same ``StartupError`` immediately, for example in a CI smoke test or a
    worker entry point. Returns the compiled :class:`JobTable`.
    """
    bundle = bundle_of(app)
    return compile_table(
        app.container.all_providers(), bundle.registry, type_compiler=app.type_compiler
    )


@injectable(scope=Scope.SINGLETON)
class JobsRuntime:
    """The runtime of one app's jobs: owns the backend, the compiled handler table and the worker plumbing.

    Application code rarely touches it; use :class:`~lauren_jobs.JobQueue` to
    enqueue. It is exported for tooling (commands, test helpers).
    """

    def __init__(self, settings: JobsSettings, registry: JobRegistry, backend: JobBackend) -> None:
        self._settings = settings
        self._registry = registry
        self._backend = backend
        self._app: LaurenApp | None = None
        self._table: JobTable | None = None
        self._supervisors: set[WorkerSupervisor] = set()
        self._draining = False
        self.rng = random.Random()
        self.executor = JobExecutor(self)
        self._scheduler_task: asyncio.Task[None] | None = None
        self._scheduler_token = uuid.uuid4().hex

    # -- wiring ----------------------------------------------------------

    @property
    def settings(self) -> JobsSettings:
        return self._settings

    @property
    def registry(self) -> JobRegistry:
        return self._registry

    @property
    def backend(self) -> JobBackend:
        return self._backend

    @property
    def clock(self) -> Clock:
        return self._settings.clock

    @property
    def telemetry(self) -> JobsTelemetry:
        return self._settings.telemetry

    @property
    def adapter(self) -> RequestContextAdapter:
        return self._settings.request_context

    @property
    def app(self) -> LaurenApp:
        """The app this runtime is attached to (available once startup began)."""
        if self._app is None:
            raise startup_error(
                JOBS_CONFIG,
                "JobsRuntime is not attached to an app yet. It attaches when the app starts "
                "(app.startup(), a lifespan, `async with ctx`); if you pass your own SignalBus to "
                "LaurenFactory.create(signals=bus), call lauren_jobs.attach_signals(bus) first",
            )
        return self._app

    @property
    def attached(self) -> bool:
        return self._app is not None

    @property
    def table(self) -> JobTable:
        """The compiled ``name -> handler`` table (available once the app started)."""
        if self._table is None:
            _ = self.app  # raises the helpful "not attached" error when that is the cause
            raise startup_error(
                JOBS_CONFIG, "the job table is not compiled yet: the app has not finished starting"
            )
        return self._table

    @property
    def scope_factory(self) -> Callable[..., OperationScope]:
        return self.app.scope

    @property
    def signals(self) -> SignalBus | None:
        return None if self._app is None else self._app.signals

    @property
    def logger(self) -> Logger | None:
        return None if self._app is None else self._app.logger

    def _attach(self, app: LaurenApp) -> None:
        self._app = app
        bind = getattr(self.adapter, "bind", None)
        if callable(bind):
            bind(app)

    # -- lifecycle -------------------------------------------------------

    @post_construct
    async def _start(self) -> None:
        app = self.app
        check_backend_protocol(self._backend)  # for_root_async could not check it earlier
        use_clock = getattr(self._backend, "use_clock", None)
        if callable(use_clock):
            use_clock(self.clock)
        embedded = self._settings.embedded_workers
        if embedded is not None and not getattr(self._backend, "supports_workers", False):
            label = getattr(self._backend, "name", type(self._backend).__name__)
            raise startup_error(
                JOBS_CONFIG,
                f"embedded_workers is set but the {label!r} "
                "backend cannot serve long-running workers; use the memory backend (or a shared one)",
            )
        self._table = validate_jobs(app)
        set_keep_results = getattr(self._backend, "set_keep_results", None)
        if callable(set_keep_results):
            set_keep_results(self._settings.keep_results)
        has_schedules = self._validate_schedules()
        startup = getattr(self._backend, "startup", None)
        if callable(startup):
            result = startup()
            if isinstance(result, Awaitable):
                await result

        if has_schedules:
            self._scheduler_task = asyncio.create_task(
                self._scheduler_loop(), name="lauren-jobs.scheduler"
            )

    @pre_destruct
    async def _stop(self) -> None:
        if self._scheduler_task is not None:
            self._scheduler_task.cancel()
            await asyncio.gather(self._scheduler_task, return_exceptions=True)
            self._scheduler_task = None
            try:  # hand leadership over at once instead of after the lease runs out
                await self._backend.release_scheduler_lease(self._scheduler_token)
            except Exception as exc:
                self.log_error(f"releasing the scheduler lease failed: {exc!r}")
        for supervisor in list(self._supervisors):
            supervisor.request_stop()
        # Running jobs still have to report their outcome: close the backend after them.
        await asyncio.gather(
            *(supervisor.wait_stopped() for supervisor in list(self._supervisors)),
            return_exceptions=True,
        )
        close = getattr(self._backend, "aclose", None)
        if callable(close):
            result = close()
            if isinstance(result, Awaitable):
                await result

    async def _scheduler_loop(self) -> None:
        """Poll recurring schedules while holding the backend's scheduler lease."""
        schedules = [
            (cls, definition)
            for cls in self._registry
            if (definition := get_schedule(cls)) is not None
        ]
        ttl = max(_MIN_LEADER_TTL, self._settings.poll_interval * 3)
        while True:
            try:
                # The holder re-acquires (extends) its own lease; everybody else is refused.
                if await self._backend.acquire_scheduler_lease(self._scheduler_token, ttl=ttl):
                    for cls, definition in schedules:
                        try:
                            await self._run_schedule(cls, definition, ttl)
                        except Exception as exc:  # one broken schedule must not stop the others
                            self.log_error(
                                f"schedule of job {self._registry.meta_for(cls).name!r} failed: {exc!r}"
                            )
            except Exception as exc:  # the backend is unreachable: keep trying
                self.log_error(f"the job scheduler could not reach its backend: {exc!r}")
            await asyncio.sleep(self._settings.poll_interval)

    async def _run_schedule(self, cls: type, definition: Schedule, ttl: float) -> None:
        """Enqueue the newest due occurrence of one schedule, if any."""
        backend, token = self._backend, self._scheduler_token
        meta = self._registry.meta_for(cls)
        identity = f"{meta.name}:{cls.__module__}.{cls.__qualname__}"
        now = self.clock.now()
        cursor = await backend.get_schedule_cursor(identity)
        due = definition.latest_due(cursor, now)
        if due is None:
            if cursor is None:  # first sight of a cron schedule: count occurrences from here on
                await backend.advance_schedule_cursor(identity, now, token)
            return
        if now - due > GRACE:
            self.log_warn(
                f"job {meta.name!r}: skipped the occurrence of {due.isoformat()} (too old)"
            )
            await backend.advance_schedule_cursor(identity, due, token)
            return
        if not await backend.renew_scheduler_lease(token, ttl=ttl):
            return  # another process leads now; the backend would refuse the write anyway
        envelope = JobEnvelope(
            id=uuid.uuid4().hex,
            name=meta.name,
            queue=self._registry.queue_for(cls),
            payload=encode_payload(cls()),
            payload_version=meta.version,
            max_concurrency=meta.max_concurrency,
            enqueued_at=now,
            max_attempts=meta.max_attempts,
            priority=meta.priority,
            run_at=due,
            lease=meta.lease,
        )
        if await backend.persist_schedule_occurrence(identity, due, envelope, token):
            await self.emit(
                JobEnqueued(
                    job_id=envelope.id, name=envelope.name, queue=envelope.queue, run_at=due
                )
            )
            self.wake()

    def _validate_schedules(self) -> bool:
        """``True`` when a registered job is scheduled; ``StartupError`` for one that can never run."""
        found = False
        for cls in self._registry:
            definition = get_schedule(cls)
            if definition is None:
                continue
            found = True
            name = self._registry.meta_for(cls).name
            try:
                encode_payload(cls())
            except Exception as exc:
                raise startup_error(
                    JOBS_BAD_SCHEDULE,
                    f"job {name!r} has a schedule, so {cls.__qualname__}() must work without "
                    f"arguments and serialise: {exc!r}",
                    job=name,
                ) from exc
            try:
                definition.next_after(self.clock.now())
            except ValueError as exc:
                raise startup_error(
                    JOBS_BAD_SCHEDULE, f"job {name!r}: {exc} ({definition.cron!r})", job=name
                ) from exc
        return found

    # -- logging and signals ---------------------------------------------

    def log_warn(self, message: str, **fields: Any) -> None:
        logger = self.logger
        if logger is not None:
            logger.warn(message, context="lauren-jobs", **fields)

    def log_error(self, message: str, **fields: Any) -> None:
        logger = self.logger
        if logger is not None:
            logger.error(message, context="lauren-jobs", **fields)

    async def emit(self, event: JobEvent) -> None:
        """Publish ``event`` on the app's signal bus (a no-op before the app is attached)."""
        bus = self.signals
        if bus is not None:
            await bus.emit(event)

    # -- workers ---------------------------------------------------------

    def register_supervisor(self, supervisor: WorkerSupervisor) -> None:
        self._supervisors.add(supervisor)

    def unregister_supervisor(self, supervisor: WorkerSupervisor) -> None:
        self._supervisors.discard(supervisor)

    def wake(self) -> None:
        """Tell in-process workers that a job was just stored."""
        for supervisor in tuple(self._supervisors):
            supervisor.wake()

    def default_queues(self) -> tuple[str, ...]:
        """The queues the registered jobs use (what a worker serves unless told otherwise)."""
        return self._table.queues if self._table is not None else self._registry.queues

    def worker_options(
        self,
        *,
        queues: Sequence[str] | Mapping[str, int] | None = None,
        concurrency: int | None = None,
        lease: float | None = None,
        poll_interval: float | None = None,
        drain_timeout: float | None = None,
        stop_when_empty: bool | None = None,
        thread_limit: int | None = None,
    ) -> WorkerOptions:
        """The embedded-worker settings (or the defaults) with every non-``None`` argument applied."""
        overrides: dict[str, Any] = {
            "queues": queues,
            "concurrency": concurrency,
            "lease": lease,
            "poll_interval": poll_interval,
            "drain_timeout": drain_timeout,
            "stop_when_empty": stop_when_empty,
            "thread_limit": thread_limit,
        }
        base = self._settings.embedded_workers or Workers()
        workers = dataclasses.replace(base, **{k: v for k, v in overrides.items() if v is not None})
        return WorkerOptions.resolve(workers, self._settings, self.default_queues())

    def new_supervisor(
        self, options: WorkerOptions, *, worker_id: str | None = None
    ) -> WorkerSupervisor:
        """A worker for ``options`` (call ``await supervisor.run()``; ``request_stop()`` ends it)."""
        return WorkerSupervisor(self, options, worker_id=worker_id)

    async def serve(
        self, options: WorkerOptions, *, until: Awaitable[object], worker_id: str | None = None
    ) -> WorkerReport:
        """Run a worker until ``until`` completes, then drain gracefully and return its report.

        Cancelling the caller (a SIGTERM that cancels the running command)
        also drains before the cancellation propagates.
        """
        supervisor = self.new_supervisor(options, worker_id=worker_id)
        run = asyncio.ensure_future(supervisor.run())
        stop = asyncio.ensure_future(until)
        try:
            await asyncio.wait({run, stop}, return_when=asyncio.FIRST_COMPLETED)
            supervisor.request_stop()
            return await run
        except asyncio.CancelledError:
            supervisor.request_stop()
            await asyncio.gather(run, return_exceptions=True)
            raise
        finally:
            stop.cancel()
            await asyncio.gather(stop, return_exceptions=True)

    # -- inline execution (tests, the inline backend) --------------------

    async def drain(self, *, max_jobs: int = _DRAIN_LIMIT, worker_id: str = "inline") -> int:
        """Run every runnable job, one at a time in queue order, until none is left; return how many ran.

        Jobs scheduled in the future (delays, retry backoff) stay put until the
        job clock reaches them. Re-entrant calls (a handler that enqueues on an
        inline-immediate backend) return ``0`` and leave the new job to the outer loop.
        """
        if self._draining:
            return 0
        self._draining = True
        ran = 0
        try:
            queues = self.default_queues()
            while ran < max_jobs:
                await self._backend.promote_scheduled(self.clock.now())
                leased = await self._backend.fetch(
                    queues, limit=1, lease=self._settings.lease, worker_id=worker_id
                )
                if not leased:
                    return ran
                await self.executor.execute(
                    leased[0], worker_id=worker_id, lease=self._settings.lease
                )
                ran += 1
            raise RuntimeError(
                f"drain() ran {max_jobs} jobs and more are still runnable: a job keeps re-enqueueing itself?"
            )
        finally:
            self._draining = False

    # -- operations used by commands and tooling -------------------------

    async def dead_jobs(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        return await self._backend.dead(name=name, limit=limit)

    async def retry_dead(self, *, name: str | None = None, ids: tuple[str, ...] = ()) -> int:
        """Requeue dead jobs: the given ``ids``, or every dead job of ``name`` (or all of them)."""
        if ids:
            return await self._backend.requeue_dead(ids)
        seen: set[str] = set()
        total = 0
        while True:
            batch = await self._backend.dead(name=name, limit=500)
            fresh = [r.id for r in batch if r.id not in seen]
            if not fresh:
                break
            seen.update(fresh)
            requeued = await self._backend.requeue_dead(fresh)
            total += requeued
            if requeued == 0:  # pragma: no cover - defensive
                break
        self.wake()
        return total

    async def stats(self, queue: str | None = None) -> dict[str, dict[str, int]]:
        raw = await self._backend.stats(queue)
        return {q: dict(states) for q, states in raw.items()}

    async def run_inline_if_immediate(self) -> None:
        """For ``InlineJobBackend(mode="immediate")``: execute what ``enqueue`` just stored."""
        if getattr(self._backend, "mode", None) == "immediate" and self.attached:
            await self.drain()


async def _on_startup_begin(event: LifecycleEvent) -> None:
    """Hand the live app to its ``JobsRuntime`` (listener on the default bus, see :func:`attach_signals`)."""
    if not isinstance(event, StartupBegin) or event.app is None:
        return
    container = event.app.container
    if container.has_provider(JobsRuntime):
        runtime = await container.resolve(JobsRuntime)
        runtime._attach(event.app)


def attach_signals(bus: SignalBus) -> None:
    """Register the listener that attaches ``JobsRuntime`` to its app on ``bus``.

    ``import lauren_jobs`` already registers it on lauren's process-wide default
    bus, which every app built *without* an explicit bus copies. An app created
    with ``LaurenFactory.create(signals=my_bus)`` does not, so call
    ``attach_signals(my_bus)`` once before building it. Idempotent.
    """
    bus.on(StartupBegin)(_on_startup_begin)


attach_signals(get_default_bus())
