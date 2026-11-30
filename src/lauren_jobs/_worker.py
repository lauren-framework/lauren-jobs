"""The worker supervisor: slots, weighted polling, leases, heartbeats and graceful drain (private)."""

from __future__ import annotations

import asyncio
import contextlib
import random
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

import anyio
from lauren.scheduling import Clock

from ._executor import JobExecutor
from ._host import ExecutorHost
from ._types import JobEnvelope

if TYPE_CHECKING:
    from ._settings import JobsSettings, Workers


class WorkerHost(ExecutorHost, Protocol):
    """What a :class:`WorkerSupervisor` reads from its runtime (the runtime satisfies it structurally)."""

    @property
    def executor(self) -> JobExecutor: ...

    def register_supervisor(self, supervisor: WorkerSupervisor) -> None: ...

    def unregister_supervisor(self, supervisor: WorkerSupervisor) -> None: ...


_HEARTBEAT_DIVISOR = 3.0


@dataclass(frozen=True, slots=True)
class WorkerOptions:
    """Resolved worker settings (see :class:`~lauren_jobs.Workers` for the meaning of each)."""

    queues: tuple[tuple[str, int], ...]
    concurrency: int
    lease: float
    poll_interval: float
    drain_timeout: float
    stop_when_empty: bool = False
    thread_limit: int | None = None

    @classmethod
    def resolve(
        cls,
        workers: Workers,
        settings: JobsSettings,
        default_queues: Sequence[str],
    ) -> WorkerOptions:
        """Fill the gaps of ``workers`` from the module settings and the registered queues."""
        weights = workers.weights()
        return cls(
            queues=weights if weights is not None else tuple((q, 1) for q in default_queues),
            concurrency=workers.concurrency,
            lease=workers.lease or settings.lease,
            poll_interval=workers.poll_interval,
            drain_timeout=float(workers.drain_timeout),
            stop_when_empty=workers.stop_when_empty,
            thread_limit=workers.thread_limit,
        )


@dataclass(slots=True)
class WorkerReport:
    """What a worker did before it stopped."""

    processed: int = 0
    released: int = 0


class QueuePicker:
    """Weighted random queue order: heavier queues are tried first more often.

    Each poll draws ``u ** (1 / weight)`` per queue and sorts descending
    (Efraimidis-Spirakis), so with weights 3 and 1 the first queue leads three
    polls in four, yet the light queue is never starved. ``fetch`` then serves
    the queues in that order.
    """

    __slots__ = ("_queues", "_rng")

    def __init__(
        self, weights: Sequence[tuple[str, int]], rng: random.Random | None = None
    ) -> None:
        self._queues = tuple(weights)
        self._rng = rng or random.Random()

    def order(self) -> list[str]:
        if len(self._queues) == 1:
            return [self._queues[0][0]]
        keyed = [
            ((self._rng.random() or 1e-12) ** (1.0 / weight), queue)
            for queue, weight in self._queues
        ]
        keyed.sort(key=lambda item: item[0], reverse=True)
        return [queue for _, queue in keyed]


async def wait_event_or_sleep(clock: Clock, event: asyncio.Event, seconds: float) -> bool:
    """Wait until ``event`` is set or ``seconds`` pass on ``clock``; ``True`` when it was set."""
    if event.is_set():
        return True
    waiter = asyncio.ensure_future(event.wait())
    sleeper = asyncio.ensure_future(clock.sleep(seconds))
    try:
        await asyncio.wait({waiter, sleeper}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for pending in (waiter, sleeper):
            if not pending.done():
                pending.cancel()
    return event.is_set()


class WorkerSupervisor:
    """Runs jobs from a backend with ``concurrency`` slots until :meth:`request_stop`.

    One supervisor is one *worker*: it has a ``worker_id`` (the lease owner),
    polls with a weighted queue order, keeps its running jobs' leases alive
    every ``lease / 3`` and, when asked to stop, stops fetching, waits up to
    ``drain_timeout`` (wall-clock) for running jobs and hands the remaining
    leases back so another worker picks them up at once.
    """

    def __init__(
        self,
        runtime: WorkerHost,
        options: WorkerOptions,
        *,
        worker_id: str | None = None,
        rng: random.Random | None = None,
    ) -> None:
        self._rt = runtime
        self._opts = options
        self.worker_id = worker_id or f"worker-{uuid.uuid4().hex[:12]}"
        self._picker = QueuePicker(options.queues, rng or runtime.rng)
        self._inflight: dict[asyncio.Task[None], str] = {}
        self._stopping = False
        self._loop: asyncio.AbstractEventLoop | None = None
        self._wake: asyncio.Event | None = None
        self._limiter: anyio.CapacityLimiter | None = None
        self._report = WorkerReport()
        self._executor: JobExecutor = runtime.executor

    # -- control ---------------------------------------------------------

    @property
    def options(self) -> WorkerOptions:
        return self._opts

    @property
    def running(self) -> int:
        """How many jobs are executing right now."""
        return len(self._inflight)

    @property
    def stopping(self) -> bool:
        return self._stopping

    def request_stop(self) -> None:
        """Stop fetching and begin the graceful drain (idempotent, thread-safe)."""
        self._stopping = True
        self.wake()

    def wake(self) -> None:
        """Poll again now (an enqueue happened); safe from any thread."""
        loop, event = self._loop, self._wake
        if loop is None or event is None:
            return
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:
            event.set()
        else:
            with contextlib.suppress(RuntimeError):  # the loop is closed; nobody is waiting
                loop.call_soon_threadsafe(event.set)

    # -- the loop --------------------------------------------------------

    async def run(self) -> WorkerReport:
        """Poll and execute until :meth:`request_stop` (or, with ``stop_when_empty``, until idle)."""
        rt = self._rt
        self._loop = asyncio.get_running_loop()
        self._wake = asyncio.Event()
        if self._opts.thread_limit is not None:
            self._limiter = anyio.CapacityLimiter(self._opts.thread_limit)
        rt.register_supervisor(self)
        beats = asyncio.ensure_future(self._heartbeats())
        try:
            while not self._stopping:
                fetched = await self._poll()
                if self._stopping:
                    break
                if self._opts.stop_when_empty and not fetched and not self._inflight:
                    break
                if not fetched:
                    await self._idle()
        finally:
            try:
                await self._drain()
            finally:
                beats.cancel()
                await asyncio.gather(beats, return_exceptions=True)
                rt.unregister_supervisor(self)
        return self._report

    async def _idle(self) -> None:
        assert self._wake is not None
        await wait_event_or_sleep(self._rt.clock, self._wake, self._opts.poll_interval)
        self._wake.clear()

    async def _poll(self) -> int:
        rt = self._rt
        free = self._opts.concurrency - len(self._inflight)
        try:
            await rt.backend.promote_scheduled(rt.clock.now())
            if free <= 0:
                return 0
            envelopes = await rt.backend.fetch(
                self._picker.order(), limit=free, lease=self._opts.lease, worker_id=self.worker_id
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            rt.log_error(f"worker {self.worker_id}: polling the backend failed: {exc!r}")
            return 0
        for env in envelopes:
            task = asyncio.ensure_future(self._run_one(env))
            self._inflight[task] = env.id
            task.add_done_callback(self._finished)
        return len(envelopes)

    def _finished(self, task: asyncio.Task[None]) -> None:
        self._inflight.pop(task, None)
        self.wake()

    async def _run_one(self, env: JobEnvelope) -> None:
        rt = self._rt
        try:
            await self._executor.execute(
                env, worker_id=self.worker_id, lease=self._opts.lease, limiter=self._limiter
            )
            self._report.processed += 1
        except asyncio.CancelledError:
            # The drain gave up on this job: hand the lease back so it is retried elsewhere.
            try:
                self._report.released += await rt.backend.release(
                    [env.id], worker_id=self.worker_id
                )
            except Exception as exc:
                rt.log_error(f"worker {self.worker_id}: releasing job {env.id} failed: {exc!r}")
            raise
        except Exception as exc:
            rt.log_error(
                f"worker {self.worker_id}: job {env.name} {env.id} crashed the executor: {exc!r}",
                job_id=env.id,
            )

    async def _heartbeats(self) -> None:
        rt = self._rt
        interval = self._opts.lease / _HEARTBEAT_DIVISOR
        while True:
            await rt.clock.sleep(interval)
            ids = list(self._inflight.values())
            if not ids:
                continue
            try:
                result = await rt.backend.heartbeat(
                    ids, lease=self._opts.lease, worker_id=self.worker_id
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                rt.log_error(f"worker {self.worker_id}: heartbeat failed: {exc!r}")
                continue
            self._executor.apply_heartbeat(result)

    async def _drain(self) -> None:
        pending = set(self._inflight)
        if not pending:
            return
        _, still_running = await asyncio.wait(pending, timeout=self._opts.drain_timeout)
        if still_running:
            for task in still_running:
                task.cancel()
            await asyncio.gather(*still_running, return_exceptions=True)
