"""Recurring schedule startup, persistence, and execution through the testing module."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from lauren import LaurenFactory, injectable, module
from lauren.scheduling import ManualClock

from lauren_jobs import (
    JobContext,
    JobQueue,
    JobsModule,
    JobsRuntime,
    JobState,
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
