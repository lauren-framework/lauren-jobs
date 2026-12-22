"""Recurring schedule startup, persistence, and execution through the testing module."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pytest
from lauren import LaurenFactory, injectable, module
from lauren.exceptions import StartupError
from lauren.scheduling import ManualClock

from lauren_jobs import (
    JobContext,
    JobEnqueued,
    JobQueue,
    JobsModule,
    JobsRuntime,
    JobState,
    MemoryJobBackend,
    Schedule,
    job,
    on_job,
    schedule,
)
from lauren_jobs.testing import JobsTester


@job(name="tests.scheduled")
@schedule(every=60)
@dataclass(frozen=True)
class Scheduled:
    pass


@injectable()
class ScheduledHandler:
    def __init__(self) -> None:
        self.completed = asyncio.Event()
        self.calls = 0

    @on_job(Scheduled)
    async def run(self, payload: Scheduled, ctx: JobContext) -> None:
        self.calls += 1
        self.completed.set()


async def test_startup_enqueues_recurring_occurrence_once_and_executes_handler() -> None:
    clock = ManualClock()
    await clock.advance(60)

    @module(
        imports=[JobsModule.for_testing(jobs=[Scheduled], clock=clock)],
        providers=[ScheduledHandler],
    )
    class SchedulerApp:
        pass

    app = LaurenFactory.create(SchedulerApp)
    await app.startup()
    try:
        runtime = await app.container.resolve(JobsRuntime)
        tester = await app.container.resolve(JobsTester)
        handler = await app.container.resolve(ScheduledHandler)
        queue = await app.container.resolve(JobQueue)

        # Scheduler persistence bypasses JobQueue, so inspect the backend history.
        for _ in range(100):
            if runtime.backend.history:
                break
            await asyncio.sleep(0)
        assert len(runtime.backend.history) == 1
        entry = runtime.backend.history[0]
        assert entry.payload == b"{}"
        assert entry.run_at == clock.now()

        # The persisted cursor and lease fence make the same startup poll idempotent.
        record = await queue.get(entry.id)
        assert record is not None and record.state is JobState.QUEUED
        assert await tester.drain() == 1
        await asyncio.wait_for(handler.completed.wait(), timeout=2)
        assert handler.calls == 1
        assert (await queue.get(entry.id)).state is JobState.SUCCEEDED  # type: ignore[union-attr]

        identity = "tests.scheduled:tests.integration.test_scheduler.Scheduled"
        cursor = await runtime.backend.get_schedule_cursor(identity)
        assert cursor == clock.now()
        assert await runtime.backend.acquire_scheduler_lease("second-scheduler", ttl=60) is False
    finally:
        await app.shutdown()


async def _until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(20):
        while not condition():
            await asyncio.sleep(0.005)


@job(name="tests.hourly", queue="cron")
@schedule(cron="0 * * * *")
@dataclass(frozen=True)
class Hourly:
    pass


@injectable()
class HourlyHandler:
    @on_job(Hourly)
    async def run(self, payload: Hourly) -> None: ...


class FlakySchedulerBackend(MemoryJobBackend):
    """Fails the scheduler's first calls the way an unreachable server does."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__(clock=clock)
        self.acquire_errors = 2
        self.cursor_errors: set[str] = {"tests.scheduled"}
        self.release_error = True

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        if self.acquire_errors:
            self.acquire_errors -= 1
            raise ConnectionError("down")
        return await super().acquire_scheduler_lease(token, ttl=ttl)

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        if schedule_id.split(":")[0] in self.cursor_errors:
            raise ConnectionError("down")
        return await super().get_schedule_cursor(schedule_id)

    async def release_scheduler_lease(self, token: str) -> bool:
        await super().release_scheduler_lease(token)
        raise ConnectionError("down")


def _app(backend: MemoryJobBackend, clock: ManualClock) -> type:
    @module(
        imports=[
            JobsModule.for_root(
                backend=backend, jobs=[Scheduled, Hourly], clock=clock, poll_interval=0.01
            )
        ],
        providers=[ScheduledHandler, HourlyHandler],
    )
    class RecurringApp:
        pass

    return RecurringApp


async def test_scheduler_survives_backend_outages_and_isolates_schedules() -> None:
    clock = ManualClock()
    backend = FlakySchedulerBackend(clock)
    app = LaurenFactory.create(_app(backend, clock))
    events: list[Any] = []
    app.signals.on(JobEnqueued)(events.append)
    await app.startup()
    try:
        # "tests.scheduled" keeps failing; "tests.hourly" still gets its first-sight cursor.
        await _until(lambda: len(backend._schedule_cursors) == 1)
        assert backend.peek() == []
        await clock.advance(3600)
        await _until(lambda: len(backend.peek()) == 1)
        assert backend.peek()[0].name == "tests.hourly"
        assert [event.job_id for event in events] == [backend.peek()[0].id]
        backend.cursor_errors.clear()  # the outage ends
        await _until(lambda: len(backend.peek()) == 2)
        # every occurrence is enqueued once although the loop polls all the time
        await asyncio.sleep(0.05)
        assert len(backend.peek()) == 2
    finally:
        await app.shutdown()  # a failing release does not break shutdown
    assert backend._scheduler_lease is None


async def test_stale_interval_is_skipped_and_resumes_on_phase() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    identity = "tests.scheduled:tests.integration.test_scheduler.Scheduled"
    start = clock.now()
    await backend.set_schedule_cursor(identity, start)
    app = LaurenFactory.create(_app(backend, clock))
    # Everything is older than the grace period only if the period itself is long.
    long = Schedule(Scheduled, every=3600)
    original = Scheduled.__dict__["__lauren_schedule__"]
    type.__setattr__(Scheduled, "__lauren_schedule__", long)
    try:
        await clock.advance(3600 + 1800)
        await app.startup()
        try:
            due = start + timedelta(seconds=3600)
            await _until(lambda: backend._schedule_cursors[identity] == due)
            assert [r for r in backend.peek() if r.name == "tests.scheduled"] == []
            await clock.advance(1800)
            await _until(lambda: any(r.name == "tests.scheduled" for r in backend.peek()))
            assert backend._schedule_cursors[identity] == start + timedelta(seconds=7200)
        finally:
            await app.shutdown()
    finally:
        type.__setattr__(Scheduled, "__lauren_schedule__", original)


async def test_two_apps_share_leadership_and_fail_over() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    first = LaurenFactory.create(_app(backend, clock))
    second = LaurenFactory.create(_app(backend, clock))
    await first.startup()
    await second.startup()
    try:
        await _until(lambda: len(backend.peek()) == 1)
        await asyncio.sleep(0.05)
        assert len(backend.peek()) == 1  # both poll, one enqueues
        await first.shutdown()  # steps down: the other takes over without waiting for the ttl
        await clock.advance(60)
        await _until(lambda: len(backend.peek()) == 2)
    finally:
        await second.shutdown()


@pytest.mark.parametrize("problem", ["arguments", "impossible"])
async def test_a_schedule_that_can_never_run_fails_at_startup(problem: str) -> None:
    if problem == "arguments":

        @job(name="tests.bad-schedule")
        @schedule(every=60)
        @dataclass(frozen=True)
        class Bad:
            required: int
    else:

        @job(name="tests.bad-schedule")
        @schedule(cron="0 0 31 2 *")
        @dataclass(frozen=True)
        class Bad:  # type: ignore[no-redef]
            pass

    @injectable()
    class Handler:
        @on_job(Bad)
        async def run(self, payload: Bad) -> None: ...

    @module(imports=[JobsModule.for_testing(jobs=[Bad])], providers=[Handler])
    class BadApp:
        pass

    app = LaurenFactory.create(BadApp)
    with pytest.raises(StartupError) as info:
        await app.startup()
    cause: BaseException | None = info.value
    while cause is not None and "jobs_bad_schedule" not in str(getattr(cause, "detail", "")):
        cause = cause.__cause__
    assert cause is not None, info.value
