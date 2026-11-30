"""Worker supervisor: slots, leases, heartbeats, graceful drain, embedded workers."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

from lauren import LaurenApp, LaurenFactory, module
from lauren.scheduling import ManualClock

from lauren_jobs import (
    JobQueue,
    JobsModule,
    JobsRuntime,
    JobState,
    MemoryJobBackend,
    WorkerOptions,
    Workers,
)
from tests.support import (
    ALL_JOBS,
    Blocking,
    Flaky,
    Greet,
    Handlers,
    Recorder,
    SyncJob,
    started,
)

TIMEOUT = 20


def _app_module(backend: MemoryJobBackend, clock: ManualClock, **kw: Any) -> type:
    @module(
        imports=[JobsModule.for_root(backend=backend, jobs=ALL_JOBS, clock=clock, **kw)],  # type: ignore[arg-type]
        providers=[Handlers, Recorder],
    )
    class WorkerApp:
        pass

    return WorkerApp


async def _parts(app: LaurenApp) -> tuple[JobsRuntime, JobQueue, Recorder]:
    return (
        await app.container.resolve(JobsRuntime),
        await app.container.resolve(JobQueue),
        await app.container.resolve(Recorder),
    )


def _options(rt: JobsRuntime, **kw: Any) -> WorkerOptions:
    kw.setdefault("poll_interval", 0.01)
    return rt.worker_options(**kw)  # type: ignore[arg-type]


async def test_worker_processes_all_jobs_until_empty() -> None:
    clock = ManualClock()
    async with started(_app_module(MemoryJobBackend(clock=clock), clock)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue_many([Greet(str(i)) for i in range(5)])
        await queue.enqueue(SyncJob(1))
        report = await asyncio.wait_for(
            rt.new_supervisor(_options(rt, concurrency=3, stop_when_empty=True)).run(), TIMEOUT
        )
        assert report.processed == 6 and report.released == 0
        assert sorted(c[0] for c in rec.calls) == ["0", "1", "2", "3", "4", "sync:1"]
        stats = await rt.stats()
        assert stats["emails"]["succeeded"] == 5


async def test_worker_wakes_on_enqueue_and_stops_on_request() -> None:
    clock = ManualClock()
    async with started(_app_module(MemoryJobBackend(clock=clock), clock)) as app:
        rt, queue, rec = await _parts(app)
        supervisor = rt.new_supervisor(_options(rt, poll_interval=3600.0))
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.sleep(0)  # let it reach the idle wait
        await queue.enqueue(Greet("wake"))  # wakes the supervisor despite the long poll interval
        for _ in range(500):
            if rec.calls:
                break
            await asyncio.sleep(0.01)
        assert rec.calls == [("wake", 1)]
        assert supervisor.stopping is False
        supervisor.request_stop()
        report = await asyncio.wait_for(run, TIMEOUT)
        assert report.processed == 1


async def test_concurrency_limits_parallel_jobs_and_graceful_drain_waits() -> None:
    clock = ManualClock()
    async with started(_app_module(MemoryJobBackend(clock=clock), clock)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue(Blocking())
        supervisor = rt.new_supervisor(_options(rt, concurrency=1, drain_timeout=30.0))
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        assert supervisor.running == 1
        supervisor.request_stop()  # SIGTERM-equivalent while the job is running
        await asyncio.sleep(0.05)
        assert not run.done()  # still draining: the slow job is allowed to finish
        rec.gate.set()
        report = await asyncio.wait_for(run, TIMEOUT)
        assert report.processed == 1 and report.released == 0
        assert rec.calls == [("blocking", 1)]


async def test_job_exceeding_drain_timeout_is_released_and_taken_by_second_worker() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    async with started(_app_module(backend, clock)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Blocking())
        first = rt.new_supervisor(_options(rt, concurrency=1, drain_timeout=0.05), worker_id="w1")
        run = asyncio.ensure_future(first.run())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        first.request_stop()
        report = await asyncio.wait_for(run, TIMEOUT)
        assert report.released == 1 and report.processed == 0
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.QUEUED
        assert record.attempt == 0  # a released lease does not consume an attempt
        assert rec.cancel_seen == [True]

        rec.gate.set()  # the second worker's run finishes at once
        second = rt.new_supervisor(
            _options(rt, concurrency=1, stop_when_empty=True), worker_id="w2"
        )
        report2 = await asyncio.wait_for(second.run(), TIMEOUT)
        assert report2.processed == 1
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SUCCEEDED
        assert rec.calls == [("blocking", 1)]


async def test_lease_expiry_redelivers_a_crashed_workers_job() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    async with started(_app_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Greet("crash"))
        # a worker leases the job and dies without reporting
        (env,) = await backend.fetch(["emails"], limit=1, lease=30.0, worker_id="dead-worker")
        assert env.attempt == 1
        assert await backend.fetch(["emails"], limit=1, lease=30.0, worker_id="w") == []
        await clock.advance(31.0)
        survivor = rt.new_supervisor(_options(rt, stop_when_empty=True), worker_id="survivor")
        await asyncio.wait_for(survivor.run(), TIMEOUT)
        assert rec.calls == [("crash", 2)]  # at-least-once: delivered again, attempt 2
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SUCCEEDED


async def test_heartbeats_keep_the_lease_of_a_long_job() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    async with started(_app_module(backend, clock, lease=30.0)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Blocking())
        supervisor = rt.new_supervisor(_options(rt, concurrency=1), worker_id="w1")
        run = asyncio.ensure_future(supervisor.run())
        await asyncio.wait_for(rec.started.wait(), TIMEOUT)
        for _ in range(8):  # 80 virtual seconds: far past the 30 s lease
            await clock.advance(10.0)
            for _ in range(5):
                await asyncio.sleep(0)
        record = await backend.get(ref.id)
        assert record is not None and record.state is JobState.RUNNING and record.worker_id == "w1"
        assert record.attempt == 1  # never redelivered
        rec.gate.set()
        supervisor.request_stop()
        await asyncio.wait_for(run, TIMEOUT)
        assert rec.calls == [("blocking", 1)]


async def test_retries_run_through_a_worker_with_virtual_time() -> None:
    clock = ManualClock()
    async with started(_app_module(MemoryJobBackend(clock=clock), clock)) as app:
        rt, queue, rec = await _parts(app)
        ref = await queue.enqueue(Flaky(fail_times=1))
        supervisor = rt.new_supervisor(_options(rt, concurrency=1))
        run = asyncio.ensure_future(supervisor.run())
        for _ in range(400):
            if len(rec.calls) == 1:
                break
            await asyncio.sleep(0.005)
        assert rec.calls == [("flaky", 1)]
        await clock.advance(5.0)  # the fixed backoff
        for _ in range(400):
            record = await queue.get(ref.id)
            if record is not None and record.state is JobState.SUCCEEDED:
                break
            await asyncio.sleep(0.005)
        supervisor.request_stop()
        await asyncio.wait_for(run, TIMEOUT)
        assert rec.calls == [("flaky", 1), ("flaky", 2)]


async def test_embedded_workers_run_as_a_hosted_service() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    module_cls = _app_module(
        backend, clock, embedded_workers=Workers(concurrency=2, poll_interval=0.01)
    )
    app = LaurenFactory.create(module_cls)
    await app.startup()
    try:
        _, queue, rec = await _parts(app)
        ref = await queue.enqueue(Greet("embedded"))
        for _ in range(1000):
            record = await queue.get(ref.id)
            if record is not None and record.state is JobState.SUCCEEDED:
                break
            await asyncio.sleep(0.01)
        assert rec.calls == [("embedded", 1)]
    finally:
        await app.shutdown()


async def test_delayed_job_waits_for_the_clock_in_a_worker() -> None:
    clock = ManualClock()
    async with started(_app_module(MemoryJobBackend(clock=clock), clock)) as app:
        rt, queue, rec = await _parts(app)
        await queue.enqueue(Greet("later"), delay=timedelta(minutes=1))
        report = await asyncio.wait_for(
            rt.new_supervisor(_options(rt, stop_when_empty=True)).run(), TIMEOUT
        )
        assert report.processed == 0 and rec.calls == []
        await clock.advance(60.0)
        report = await asyncio.wait_for(
            rt.new_supervisor(_options(rt, stop_when_empty=True)).run(), TIMEOUT
        )
        assert report.processed == 1
