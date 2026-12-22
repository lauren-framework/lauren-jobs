"""Direct unit coverage for JobQueue validation, inspection, and waiting."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, cast

import pytest
from lauren.scheduling import ManualClock

from lauren_jobs import JobQueue, JobState, MemoryJobBackend, job
from lauren_jobs._adapter import NullRequestContextAdapter
from lauren_jobs._registry import JobRegistry
from lauren_jobs._runtime import JobsRuntime
from lauren_jobs._settings import JobsSettings


@job(name="queue.example")
@dataclass
class Example:
    value: str


def make_queue() -> tuple[JobQueue, MemoryJobBackend]:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    settings = JobsSettings("default", 60, 1, clock, NullRequestContextAdapter())
    return JobQueue(JobsRuntime(settings, JobRegistry([Example]), backend)), backend


async def test_enqueue_rejects_non_string_unique_key() -> None:
    queue, _ = make_queue()
    with pytest.raises(TypeError, match="unique key must be a string"):
        await queue.enqueue(Example("x"), unique_key=cast(Any, 1))


async def test_enqueue_rejects_invalid_explicit_job_and_plain_dict() -> None:
    queue, _ = make_queue()
    with pytest.raises(TypeError, match="is not a Example"):
        await queue.enqueue({}, job=Example)
    with pytest.raises(TypeError, match="plain dict does not identify"):
        await queue.enqueue({})


async def test_get_returns_none_and_record_without_compiled_table() -> None:
    queue, _ = make_queue()
    assert await queue.get("missing") is None
    ref = await queue.enqueue(Example("valid"))
    record = await queue.get(ref.id)
    assert record is not None and record.payload is None


async def test_wait_validates_timeout_and_unknown_job() -> None:
    queue, _ = make_queue()
    for timeout in (-1, float("nan"), float("inf"), True, "1"):
        with pytest.raises(ValueError, match="finite number"):
            await queue.wait("missing", timeout=cast(Any, timeout))
    with pytest.raises(LookupError, match="unknown job 'missing'"):
        await queue.wait("missing")


async def test_wait_returns_terminal_record_and_times_out_pending_job() -> None:
    queue, backend = make_queue()
    ref = await queue.enqueue(Example("pending"))
    with pytest.raises(TimeoutError, match="did not finish within 0s"):
        await queue.wait(ref, timeout=0)
    assert await backend.cancel(ref.id)
    assert (await queue.wait(ref.id, timeout=1)).state is JobState.CANCELLED


async def test_enqueue_many_validates_schedule_options_and_job_type() -> None:
    queue, _ = make_queue()
    with pytest.raises(TypeError, match="is not a Other"):
        await queue.enqueue(Example("x"), job=type("Other", (), {}))
    with pytest.raises(ValueError, match="timezone-aware"):
        await queue.enqueue_many([Example("x")], run_at=datetime(2024, 1, 1))
    with pytest.raises(ValueError, match="not both"):
        await queue.enqueue_many([Example("x")], delay=1, run_at=datetime.now(UTC))


async def test_enqueue_many_empty_and_due_run_at_states() -> None:
    queue, _ = make_queue()
    assert await queue.enqueue_many([]) == []
    past = await queue.enqueue(Example("past"), run_at=datetime(2000, 1, 1, tzinfo=UTC))
    assert past.state is JobState.QUEUED
