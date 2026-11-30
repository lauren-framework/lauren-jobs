"""End-to-end job lifecycle through ``JobsModule.for_testing`` with real handlers and DI."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta

import pytest

from lauren_jobs import (
    JobCancelled,
    JobDead,
    JobEnqueued,
    JobFailed,
    JobQueue,
    JobStarted,
    JobState,
    JobSucceeded,
)
from tests.support import (
    Blocking,
    Boom,
    Discarded,
    Flaky,
    Greet,
    Picky,
    Recorder,
    RetryLater,
    Slow,
    SyncJob,
    UnitOfWork,
    build_module,
    get_jobs,
    started,
)


async def _setup(app):
    jobs = await get_jobs(app)
    queue = await app.container.resolve(JobQueue)
    rec = await app.container.resolve(Recorder)
    events: list[object] = []
    for kind in (JobEnqueued, JobStarted, JobSucceeded, JobFailed, JobDead, JobCancelled):
        app.signals.on(kind)(events.append)
    return jobs, queue, rec, events


async def test_enqueue_collects_then_drain_runs_the_real_handler() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, events = await _setup(app)
        ref = await queue.enqueue(Greet("ada"))
        assert ref.state is JobState.QUEUED and ref.queue == "emails" and ref.name == "tests.greet"
        assert [e.payload for e in jobs.enqueued] == [Greet("ada")]
        assert rec.calls == []  # collect mode: nothing ran yet

        assert await jobs.drain() == 1
        assert rec.calls == [("ada", 1)]
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SUCCEEDED
        assert record.payload == Greet("ada")
        assert [type(e) for e in events] == [JobEnqueued, JobStarted, JobSucceeded]
        assert [r.id for r in jobs.succeeded] == [ref.id]


async def test_immediate_mode_runs_inside_enqueue() -> None:
    async with started(build_module(mode="immediate")) as app:
        jobs, queue, rec, _ = await _setup(app)
        ref = await queue.enqueue(Greet("grace"))
        assert rec.calls == [("grace", 1)]
        assert (await queue.get(ref.id)).state is JobState.SUCCEEDED  # type: ignore[union-attr]
        assert jobs.pending == []


async def test_sync_handler_runs_on_a_thread() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, _ = await _setup(app)
        await queue.enqueue(SyncJob(7))
        await jobs.drain()
        assert rec.calls == [("sync:7", 1)]


async def test_retries_with_fake_clock_then_success() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, events = await _setup(app)
        ref = await queue.enqueue(Flaky(fail_times=2))
        assert await jobs.drain() == 1  # attempt 1 fails, retry is in the future
        assert (await queue.get(ref.id)).state is JobState.SCHEDULED  # type: ignore[union-attr]
        assert await jobs.drain() == 0  # the backoff has not elapsed
        assert await jobs.fast_forward() == 2
        assert rec.calls == [("flaky", 1), ("flaky", 2), ("flaky", 3)]
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SUCCEEDED and record.attempt == 3
        failed = [e for e in events if isinstance(e, JobFailed)]
        assert [(e.attempt, e.will_retry) for e in failed] == [(1, True), (2, True)]
        assert all(e.retry_at is not None and e.error is not None for e in failed)
        assert [type(e) for e in events if isinstance(e, JobSucceeded)] == [JobSucceeded]


async def test_exhausted_attempts_go_dead_with_signal_and_replay() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, events = await _setup(app)
        ref = await queue.enqueue(Flaky(fail_times=99))
        await jobs.fast_forward()
        assert len(rec.calls) == 4  # max_attempts
        (dead,) = jobs.dead
        assert dead.id == ref.id and dead.state is JobState.DEAD
        assert dead.last_error is not None and dead.last_error.code == "exception"
        assert "attempt 4 failed" in dead.last_error.message
        deads = [e for e in events if isinstance(e, JobDead)]
        assert [e.reason for e in deads] == ["exhausted"]
        assert [e.will_retry for e in events if isinstance(e, JobFailed)] == [
            True,
            True,
            True,
            False,
        ]

        rt = jobs.runtime
        assert await rt.retry_dead(ids=(ref.id,)) == 1
        assert (await queue.get(ref.id)).state is JobState.QUEUED  # type: ignore[union-attr]
        assert (await queue.get(ref.id)).attempt == 0  # type: ignore[union-attr]


async def test_discard_job_is_dead_immediately() -> None:
    async with started(build_module()) as app:
        jobs, queue, _, events = await _setup(app)
        await queue.enqueue(Discarded("user deleted"))
        assert await jobs.drain() == 1
        (dead,) = jobs.dead
        assert dead.attempt == 1 and dead.last_error is not None
        assert dead.last_error.code == "discarded" and dead.last_error.message == "user deleted"
        assert [e.reason for e in events if isinstance(e, JobDead)] == ["discarded"]


async def test_retry_job_after_overrides_backoff() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, _ = await _setup(app)
        ref = await queue.enqueue(RetryLater(after=120.0))
        await jobs.drain()
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SCHEDULED
        assert record.run_at == jobs.clock.now() + timedelta(seconds=120)
        assert record.last_error is not None and record.last_error.code == "retry_requested"
        await jobs.clock.advance(119.0)
        assert await jobs.drain() == 0
        await jobs.clock.advance(1.0)
        assert await jobs.drain() == 1
        assert rec.calls == [("retry-later", 1), ("retry-later", 2)]


async def test_retry_on_and_discard_on_policies() -> None:
    async with started(build_module()) as app:
        jobs, queue, _rec, events = await _setup(app)
        await queue.enqueue(Picky("key"))  # discard_on -> dead at once
        await queue.enqueue(Picky("other"))  # not in retry_on -> dead at once
        await queue.enqueue(Picky("value"))  # retried
        assert await jobs.drain() == 3
        assert len(jobs.dead) == 2
        assert [r.attempt for r in jobs.dead] == [1, 1]
        assert len(jobs.pending) == 1
        reasons = sorted(e.reason for e in events if isinstance(e, JobDead))
        assert reasons == ["discarded", "not_retryable"]


async def test_timeout_is_recorded_as_failure_and_retried() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, _ = await _setup(app)
        ref = await queue.enqueue(Slow())
        task = asyncio.ensure_future(jobs.drain())
        await asyncio.wait_for(rec.started.wait(), 10)
        await jobs.clock.advance(5.0)
        assert await asyncio.wait_for(task, 10) == 1
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.SCHEDULED
        assert record.last_error is not None and record.last_error.code == "timeout"
        assert rec.cancel_seen == [True]  # the handler saw cooperative cancellation


async def test_delay_and_run_at_keep_jobs_scheduled() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, _ = await _setup(app)
        later = await queue.enqueue(Greet("later"), delay=timedelta(seconds=30))
        at = jobs.clock.now() + timedelta(minutes=5)
        timed = await queue.enqueue(Greet("timed"), run_at=at)
        assert later.state is JobState.SCHEDULED and timed.state is JobState.SCHEDULED
        assert await jobs.drain() == 0
        assert await jobs.run_scheduled(jobs.clock.now() + timedelta(seconds=30)) == 1
        assert rec.calls == [("later", 1)]
        assert await jobs.run_scheduled(at) == 1
        assert [c[0] for c in rec.calls] == ["later", "timed"]
        with pytest.raises(ValueError, match="before the fake clock"):
            await jobs.run_scheduled(at - timedelta(days=1))
        with pytest.raises(ValueError, match="timezone-aware"):
            await jobs.run_scheduled(datetime(2030, 1, 1))


async def test_cancel_queued_job_and_unknown() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, events = await _setup(app)
        ref = await queue.enqueue(Greet("never"))
        assert await queue.cancel(ref.id) is True
        assert await queue.cancel(ref.id) is False  # already finished
        assert await queue.cancel("nope") is False
        assert await jobs.drain() == 0 and rec.calls == []
        assert (await queue.get(ref.id)).state is JobState.CANCELLED  # type: ignore[union-attr]
        assert [type(e) for e in events if isinstance(e, JobCancelled)] == [JobCancelled]


async def test_cancel_running_job_sets_cooperative_flag() -> None:
    async with started(build_module()) as app:
        jobs, queue, rec, _events = await _setup(app)
        ref = await queue.enqueue(Blocking())
        task = asyncio.ensure_future(jobs.drain())
        await asyncio.wait_for(rec.started.wait(), 10)
        assert await queue.cancel(ref.id) is True  # flags the running job
        rec.gate.set()
        await asyncio.wait_for(task, 10)
        # the handler returned normally: the backend reports the job as succeeded or cancelled,
        # never as running
        state = (await queue.get(ref.id)).state  # type: ignore[union-attr]
        assert state in (JobState.SUCCEEDED, JobState.CANCELLED)


async def test_request_scoped_provider_is_fresh_per_job_and_closed() -> None:
    from dataclasses import dataclass

    from lauren import Scope, injectable, module

    from lauren_jobs import JobContext, JobsModule, job, on_job

    seen: list[int] = []

    @job(name="tests.scoped")
    @dataclass(frozen=True)
    class Scoped:
        n: int

    @injectable(scope=Scope.REQUEST)
    class ScopedHandlers:
        def __init__(self, uow: UnitOfWork) -> None:
            self.uow = uow

        @on_job(Scoped)
        async def run(self, payload: Scoped, ctx: JobContext) -> None:
            seen.append(self.uow.ident)

    @module(imports=[JobsModule.for_testing(jobs=[Scoped])], providers=[ScopedHandlers, UnitOfWork])
    class ScopedApp:
        pass

    assert Scope.REQUEST is not None
    async with started(ScopedApp) as app:
        jobs = await get_jobs(app)
        queue = await app.container.resolve(JobQueue)
        await queue.enqueue_many([Scoped(1), Scoped(2), Scoped(3)])
        assert await jobs.drain() == 3
    assert sorted(seen) == [1, 2, 3]
    assert UnitOfWork.closed == 3


async def test_unrunnable_jobs_are_dead_lettered_not_crashing() -> None:
    from lauren_jobs import JobEnvelope

    async with started(build_module()) as app:
        jobs, queue, rec, events = await _setup(app)
        backend = jobs.runtime.backend
        now = jobs.clock.now()
        await backend.push(
            [
                JobEnvelope(
                    id="bad-payload",
                    name="tests.greet",
                    queue="emails",
                    payload=b'{"who": 5}',
                    enqueued_at=now,
                    max_attempts=3,
                ),
                JobEnvelope(
                    id="unknown",
                    name="tests.removed",
                    queue="emails",
                    payload=b"{}",
                    enqueued_at=now,
                    max_attempts=3,
                ),
            ]
        )
        await queue.enqueue(Greet("still-works"))
        assert await jobs.drain() == 3
        assert rec.calls == [("still-works", 1)]
        codes = {r.id: r.last_error.code for r in jobs.dead if r.last_error}
        assert codes == {"bad-payload": "payload_invalid", "unknown": "unknown_job"}
        assert sorted(e.reason for e in events if isinstance(e, JobDead)) == [
            "payload_invalid",
            "unknown_job",
        ]


async def test_boom_failure_carries_traceback_and_type() -> None:
    async with started(build_module()) as app:
        jobs, queue, _, _ = await _setup(app)
        ref = await queue.enqueue(Boom())
        await jobs.fast_forward()
        record = await queue.get(ref.id)
        assert record is not None and record.state is JobState.DEAD
        assert record.last_error is not None
        assert record.last_error.type == "ValueError" and record.last_error.message == "kaboom"
        assert record.last_error.traceback and "ValueError" in record.last_error.traceback
