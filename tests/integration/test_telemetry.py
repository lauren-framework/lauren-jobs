from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from lauren import injectable, module

from lauren_jobs import JobContext, JobQueue, JobsModule, job, on_job
from lauren_jobs.testing import JobsTester
from tests.support import started


@job(name="tests.telemetry")
@dataclass(frozen=True)
class TelemetryJob:
    value: str


class RecordingTelemetry:
    def __init__(self) -> None:
        self.enqueued_parent = "00-11111111111111111111111111111111-2222222222222222-01"
        self.captured = 0
        self.spans: list[tuple[str, dict[str, Any], str | None]] = []

    def capture_traceparent(self) -> str:
        self.captured += 1
        return self.enqueued_parent

    @contextmanager
    def job_span(self, name: str, attributes: dict[str, Any], traceparent: str | None):
        self.spans.append((name, attributes, traceparent))
        yield


@injectable()
class Calls:
    def __init__(self) -> None:
        self.seen: list[TelemetryJob] = []


@injectable()
class TelemetryHandler:
    def __init__(self, calls: Calls) -> None:
        self.calls = calls

    @on_job(TelemetryJob)
    async def run(self, payload: TelemetryJob, ctx: JobContext) -> None:
        assert ctx.traceparent == "00-11111111111111111111111111111111-2222222222222222-01"
        self.calls.seen.append(payload)


async def test_custom_telemetry_propagates_and_spans_job_execution() -> None:
    telemetry = RecordingTelemetry()
    jobs_module = JobsModule.for_testing(jobs=[TelemetryJob], telemetry=telemetry)

    @module(imports=[jobs_module], providers=[TelemetryHandler, Calls])
    class AppModule:
        pass

    async with started(AppModule) as app:
        queue = await app.container.resolve(JobQueue)
        calls = await app.container.resolve(Calls)
        ref = await queue.enqueue(TelemetryJob("hello"))
        record = await queue.get(ref.id)
        assert record is not None and record.traceparent == telemetry.enqueued_parent
        assert telemetry.captured == 1
        jobs = await app.container.resolve(JobsTester)
        assert await jobs.drain() == 1
        assert calls.seen == [TelemetryJob("hello")]

    assert len(telemetry.spans) == 1
    name, attributes, parent = telemetry.spans[0]
    assert name == "lauren_jobs.execute"
    assert parent == telemetry.enqueued_parent
    assert attributes["job.name"] == "tests.telemetry"
    assert attributes["messaging.destination.name"] == "default"
