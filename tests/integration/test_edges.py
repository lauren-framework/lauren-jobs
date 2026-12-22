"""Failure paths: a misbehaving backend, lost leases, racing cancels, crashing executors."""

from __future__ import annotations

import asyncio
import threading
from typing import Any

import pytest
from lauren import LaurenApp, module
from lauren.scheduling import ManualClock

from lauren_jobs import (
    JobCancelled,
    JobContext,
    JobFailed,
    JobQueue,
    JobsModule,
    JobsRuntime,
    JobState,
    MemoryJobBackend,
)
from tests.support import (
    ALL_JOBS,
    Beater,
    Blocking,
    Defiant,
    Greet,
    Handlers,
    Recorder,
    SelfCancel,
    SyncJob,
    started,
)

TIMEOUT = 20


class HostileBackend(MemoryJobBackend):
    """A memory backend that can be told to misbehave."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__(clock=clock)
        self.complete_mode = "ok"
        self.fail_mode = "ok"
        self.fetch_errors = 0
        self.heartbeat_errors = 0
        self.release_errors = 0
        self.startups = 0
        self.closed = False

    async def startup(self) -> None:
        self.startups += 1

    def aclose(self) -> None:  # a sync close hook is allowed too
        self.closed = True

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        if self.complete_mode == "raise":
            raise ConnectionError("backend down")
        if self.complete_mode == "lost":
            return False
        return await super().complete(job_id, worker_id=worker_id, attempt=attempt, result=result)

    async def fail(self, job_id: str, **kw: Any) -> JobState | None:
        if self.fail_mode == "raise":
            raise ConnectionError("backend down")
        if self.fail_mode == "lost":
            return None
        return await super().fail(job_id, **kw)

    async def fetch(self, queues: Any, **kw: Any) -> Any:
        if self.fetch_errors:
            self.fetch_errors -= 1
            raise ConnectionError("fetch down")
        return await super().fetch(queues, **kw)

    async def heartbeat(self, job_ids: Any, **kw: Any) -> Any:
        if self.heartbeat_errors:
            self.heartbeat_errors -= 1
            raise ConnectionError("heartbeat down")
        return await super().heartbeat(job_ids, **kw)

    async def release(self, job_ids: Any, **kw: Any) -> int:
        if self.release_errors:
            self.release_errors -= 1
            raise ConnectionError("release down")
        return await super().release(job_ids, **kw)


def _module(backend: HostileBackend, clock: ManualClock, **kw: Any) -> type:
    @module(
        imports=[JobsModule.for_root(backend=backend, jobs=ALL_JOBS, clock=clock, **kw)],
        providers=[Handlers, Recorder],
    )
    class EdgeApp:
        pass

    return EdgeApp


async def _parts(app: LaurenApp) -> tuple[JobsRuntime, JobQueue, Recorder]:
    return (
        await app.container.resolve(JobsRuntime),
        await app.container.resolve(JobQueue),
        await app.container.resolve(Recorder),
    )


async def test_backend_startup_and_close_hooks_run_with_the_app() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)):
        assert backend.startups == 1 and backend.closed is False
    assert backend.closed is True


@pytest.mark.parametrize("mode", ["raise", "lost"])
async def test_complete_failures_leave_the_job_to_be_redelivered(mode: str) -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Greet("x"))
        backend.complete_mode = mode
        assert await rt.drain() == 1
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.RUNNING
        backend.complete_mode = "ok"
        await clock.advance(31.0)  # the lease expires; another worker gets it
        assert await rt.drain() == 1
        assert rec.calls == [("x", 1), ("x", 2)]
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SUCCEEDED


@pytest.mark.parametrize("mode", ["raise", "lost"])
async def test_fail_reporting_problems_are_survived(mode: str) -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue(SelfCancel())  # fails inside the handler
        await queue.enqueue(Greet("ok"))
        backend.fail_mode = mode
        assert await rt.drain() == 2  # the drain loop keeps going
        assert rec.calls == [("ok", 1)]


async def test_unrunnable_job_reporting_problems_are_survived() -> None:
    from lauren_jobs import JobEnvelope

    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, _queue, _ = await _parts(app)
        for index, mode in enumerate(("raise", "lost")):
            await backend.push(
                [
                    JobEnvelope(
                        id=f"u{index}",
                        name="gone",
                        queue="default",
                        payload=b"{}",
                        enqueued_at=clock.now(),
                    )
                ]
            )
            backend.fail_mode = mode
            assert await rt.drain() == 1
        backend.fail_mode = "ok"


async def test_cancel_racing_a_failing_job_ends_cancelled_not_retried() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        events: list[object] = []
        app.signals.on(JobCancelled)(events.append)
        app.signals.on(JobFailed)(events.append)
        ref = await queue.enqueue(Defiant())
        task = asyncio.ensure_future(rt.drain())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        assert await queue.cancel(ref.id) is True
        rec.gate.set()
        await asyncio.wait_for(task, TIMEOUT)
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.CANCELLED
        assert [type(e) for e in events] == [JobCancelled]


async def test_heartbeat_tells_a_running_job_it_was_cancelled() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Beater())
        task = asyncio.ensure_future(rt.drain())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        await queue.cancel(ref.id)
        rec.gate.set()
        await asyncio.wait_for(task, TIMEOUT)
        assert rec.cancel_seen == [True]


async def test_a_handler_that_cancels_itself_is_a_failure() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, _ = await _parts(app)
        ref = await queue.enqueue(SelfCancel())
        assert await rt.drain() == 1
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.DEAD
        assert (
            record.last_error is not None and "cancelled from inside" in record.last_error.message
        )


async def test_drain_is_not_reentrant_and_bounded() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, _rec = await _parts(app)
        await queue.enqueue_many([Greet("a"), Greet("b"), Greet("c")])
        with pytest.raises(RuntimeError, match="keeps re-enqueueing"):
            await rt.drain(max_jobs=2)
        rt._draining = True
        assert await rt.drain() == 0
        rt._draining = False
        assert await rt.drain() == 1


async def test_worker_survives_backend_errors_and_unexpected_executor_crashes() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        backend.fetch_errors = 2
        backend.heartbeat_errors = 1
        await queue.enqueue(Greet("first"))
        supervisor = rt.new_supervisor(rt.worker_options(poll_interval=0.01, concurrency=2))
        run = asyncio.ensure_future(supervisor.run())
        for _ in range(500):
            if rec.calls:
                break
            await clock.advance(0.05)  # the idle wait runs on the fake clock
            await asyncio.sleep(0.01)
        assert rec.calls == [("first", 1)]  # the failed polls did not kill the worker

        # an executor that blows up must not take the worker down either
        real = rt.executor.execute

        async def crash(env: Any, **kw: Any) -> Any:
            raise RuntimeError("executor bug")

        rt.executor.execute = crash  # type: ignore[method-assign]
        await queue.enqueue(Greet("lost"))
        await asyncio.sleep(0.1)
        rt.executor.execute = real  # type: ignore[method-assign]
        await clock.advance(31.0)  # redelivered after the lease expires
        for _ in range(500):
            if ("lost", 2) in rec.calls:
                break
            await clock.advance(1.0)
            await asyncio.sleep(0.01)
        assert ("lost", 2) in rec.calls
        supervisor.request_stop()
        await asyncio.wait_for(run, TIMEOUT)


async def test_heartbeat_loop_reports_and_survives_errors() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue(Blocking())
        supervisor = rt.new_supervisor(rt.worker_options(concurrency=1), worker_id="hb")
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        backend.heartbeat_errors = 1
        for _ in range(4):
            await clock.advance(10.0)  # one failing beat, then healthy ones
            for _ in range(5):
                await asyncio.sleep(0)
        assert backend.heartbeat_errors == 0
        rec.gate.set()
        supervisor.request_stop()
        await asyncio.wait_for(run, TIMEOUT)


async def test_release_failure_during_drain_is_logged_not_raised() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue(Blocking())
        backend.release_errors = 1
        supervisor = rt.new_supervisor(rt.worker_options(concurrency=1, drain_timeout=0.05))
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        supervisor.request_stop()
        report = await asyncio.wait_for(run, TIMEOUT)
        assert report.released == 0 and report.processed == 0


async def test_wake_from_another_thread_and_before_the_loop_exists() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        supervisor = rt.new_supervisor(rt.worker_options(poll_interval=3600.0, thread_limit=2))
        supervisor.wake()  # before run(): a harmless no-op
        assert supervisor.options.thread_limit == 2
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.sleep(0.05)
        await queue.enqueue(SyncJob(5))  # runs on a thread limited by the limiter
        for _ in range(500):
            if rec.calls:
                break
            await asyncio.sleep(0.01)
        assert rec.calls == [("sync:5", 1)]
        thread = threading.Thread(target=supervisor.wake)
        thread.start()
        thread.join()
        supervisor.request_stop()
        await asyncio.wait_for(run, TIMEOUT)
        await asyncio.to_thread(supervisor.wake)  # the loop is gone: still harmless


async def test_serve_stops_when_the_until_future_completes_and_on_cancellation() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        stop = asyncio.Event()
        task = asyncio.ensure_future(
            rt.serve(rt.worker_options(poll_interval=0.01), until=stop.wait())
        )
        await queue.enqueue(Greet("served"))
        for _ in range(500):
            if rec.calls:
                break
            await asyncio.sleep(0.01)
        stop.set()
        report = await asyncio.wait_for(task, TIMEOUT)
        assert report.processed == 1

        never = asyncio.Event()
        task = asyncio.ensure_future(
            rt.serve(rt.worker_options(poll_interval=0.01), until=never.wait())
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_dead_jobs_and_retry_dead_helpers() -> None:
    clock = ManualClock()
    backend = HostileBackend(clock)
    async with started(_module(backend, clock)) as app:
        rt, queue, _ = await _parts(app)
        for _ in range(3):
            await queue.enqueue(SelfCancel())
        await rt.drain()
        assert (
            len(await rt.dead_jobs()) == 3
            and len(await rt.dead_jobs(name="tests.self-cancel", limit=2)) == 2
        )
        assert await rt.retry_dead(name="tests.self-cancel") == 3
        assert await rt.dead_jobs() == []
        assert (await rt.stats())["default"]["queued"] == 3
        assert await rt.retry_dead() == 0


async def test_job_context_basics() -> None:
    from datetime import UTC, datetime

    ctx = JobContext(
        job_id="i",
        name="n",
        queue="q",
        attempt=2,
        max_attempts=5,
        enqueued_at=datetime(2026, 1, 1, tzinfo=UTC),
        request_id="r",
        traceparent="t",
    )
    assert (ctx.job_id, ctx.name, ctx.queue, ctx.attempt, ctx.max_attempts) == ("i", "n", "q", 2, 5)
    assert (ctx.request_id, ctx.traceparent, ctx.cancelled) == ("r", "t", False)
    assert ctx.enqueued_at.year == 2026 and "attempt=2/5" in repr(ctx)
    await ctx.heartbeat()  # no worker: a no-op
    ctx._mark_cancelled()
    assert ctx.cancelled is True
