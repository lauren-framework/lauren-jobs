"""The memory and inline backends against the shared contract suite, plus their extras."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest
from lauren.scheduling import ManualClock, SystemClock

from lauren_jobs import InlineJobBackend, JobBackend, JobEnvelope, JobState, MemoryJobBackend
from lauren_jobs._types import JobError
from lauren_jobs.testing import BACKEND_CONTRACT_CHECKS, run_backend_contract


def _env(job_id: str, clock: ManualClock, **kw: Any) -> JobEnvelope:
    return JobEnvelope(id=job_id, name="n", queue="q", payload=b"{}", enqueued_at=clock.now(), **kw)  # type: ignore[arg-type]


@pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
@pytest.mark.parametrize("backend_cls", [MemoryJobBackend, InlineJobBackend])
async def test_backend_contract(check: str, backend_cls: type) -> None:
    clock = ManualClock()
    await run_backend_contract(
        lambda: backend_cls(clock=clock), now=clock.now, advance=clock.advance, checks=[check]
    )


async def test_contract_without_advance_skips_time_dependent_checks() -> None:
    clock = ManualClock()
    await run_backend_contract(lambda: MemoryJobBackend(clock=clock), now=clock.now)


async def test_contract_rejects_unknown_check_names() -> None:
    with pytest.raises(ValueError, match="unknown contract check"):
        await run_backend_contract(MemoryJobBackend, now=lambda: datetime.now(UTC), checks=["nope"])


async def test_contract_reports_a_broken_backend() -> None:
    clock = ManualClock()

    class Lossy(MemoryJobBackend):
        async def complete(self, job_id, *, worker_id, attempt, result=None):  # type: ignore[no-untyped-def]
            return False  # never acknowledges

    with pytest.raises(AssertionError):
        await run_backend_contract(
            lambda: Lossy(clock=clock),
            now=clock.now,
            advance=clock.advance,
            checks=["basic_lifecycle"],
        )


def test_backends_satisfy_the_protocol_and_advertise_capabilities() -> None:
    assert isinstance(MemoryJobBackend(), JobBackend) and isinstance(InlineJobBackend(), JobBackend)
    assert (MemoryJobBackend.shared, MemoryJobBackend.supports_workers) == (False, True)
    assert (InlineJobBackend.shared, InlineJobBackend.supports_workers) == (False, False)
    assert "MemoryJobBackend" in repr(MemoryJobBackend())


def test_constructor_validation_and_clock_adoption() -> None:
    with pytest.raises(ValueError):
        MemoryJobBackend(max_finished=-1)
    with pytest.raises(ValueError):
        MemoryJobBackend(max_finished=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="mode"):
        InlineJobBackend(mode=cast(Any, "later"))
    own, other = ManualClock(), ManualClock()
    backend = MemoryJobBackend(clock=own)
    backend.use_clock(other)
    assert backend.clock is own  # an explicit clock is never replaced
    adopted = MemoryJobBackend()
    assert isinstance(adopted.clock, SystemClock)
    adopted.use_clock(other)
    assert adopted.clock is other


async def test_priority_then_fifo_and_queue_order() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    await backend.push(
        [
            _env("low", clock, priority=0),
            _env("high", clock, priority=5),
            _env("low2", clock, priority=0),
        ]
    )
    got = await backend.fetch(["q"], limit=3, lease=30, worker_id="w")
    assert [e.id for e in got] == ["high", "low", "low2"]
    assert [e.attempt for e in got] == [1, 1, 1]


async def test_finished_jobs_are_evicted_beyond_max_finished_but_dead_are_kept() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock, max_finished=2)
    await backend.push(
        [_env(f"j{i}", clock) for i in range(4)] + [_env("d", clock, max_attempts=1)]
    )
    for env in await backend.fetch(["q"], limit=10, lease=30, worker_id="w"):
        if env.id == "d":
            error = JobError(code="exception", type="E", message="m")
            assert (
                await backend.fail(env.id, worker_id="w", attempt=1, error=error, retry_at=None)
                is JobState.DEAD
            )
        else:
            assert await backend.complete(env.id, worker_id="w", attempt=1)
    assert await backend.get("j0") is None and await backend.get("j1") is None  # evicted
    assert await backend.get("j3") is not None
    assert [r.id for r in await backend.dead()] == ["d"]
    stats = await backend.stats()
    assert stats["q"]["succeeded"] == 2 and stats["q"]["dead"] == 1
    assert (await backend.stats("other")) == {}


async def test_peek_filters_by_state_and_inline_history_records_pushes() -> None:
    clock = ManualClock()
    backend = InlineJobBackend(clock=clock)
    await backend.push(
        [_env("a", clock), _env("b", clock, run_at=clock.now() + timedelta(seconds=5))]
    )
    assert [r.id for r in backend.peek(JobState.QUEUED)] == ["a"]
    assert [r.id for r in backend.peek(JobState.SCHEDULED)] == ["b"]
    assert {r.id for r in backend.peek()} == {"a", "b"}
    assert [e.id for e in backend.history] == ["a", "b"]


async def test_concurrent_fetchers_never_share_a_job() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    await backend.push([_env(f"j{i}", clock) for i in range(50)])

    async def grab(index: int) -> list[str]:
        out: list[str] = []
        while batch := await backend.fetch(["q"], limit=3, lease=30, worker_id=f"w{index}"):
            out.extend(e.id for e in batch)
            await asyncio.sleep(0)
        return out

    results = await asyncio.gather(*(grab(i) for i in range(8)))
    flat = [job_id for chunk in results for job_id in chunk]
    assert len(flat) == 50 and len(set(flat)) == 50


async def test_unique_push_ignores_duplicates_through_ttl_even_after_completion() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    first = _env("first", clock, unique_key="customer:1", unique_ttl=10)
    assert await backend.push_unique([first]) == ["first"]
    claimed = (await backend.fetch(["q"], limit=1, lease=20, worker_id="worker"))[0]
    assert await backend.complete(claimed.id, worker_id="worker", attempt=claimed.attempt)
    duplicate = _env("second", clock, unique_key="customer:1", unique_ttl=10)
    assert await backend.push_unique([duplicate]) == ["first"]
    await clock.advance(10)
    assert await backend.push_unique([duplicate]) == ["second"]


async def test_unique_reject_is_atomic_for_batches_and_duplicate_ids_still_rejected() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    first = _env("first", clock, unique_key="same", unique_ttl=20)
    assert await backend.push_unique([first]) == ["first"]
    new = _env("new", clock)
    reject = _env("reject", clock, unique_key="same", unique_ttl=20, unique_on_conflict="reject")
    with pytest.raises(ValueError, match="unique job conflict"):
        await backend.push_unique([new, reject])
    assert await backend.get("new") is None
    assert await backend.get("first") is not None


async def test_unique_batch_ignore_resolves_later_duplicate_to_first_id() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    a = _env("a", clock, unique_key="same", unique_ttl=20)
    b = _env("b", clock, unique_key="same", unique_ttl=20)
    assert await backend.push_unique([a, b]) == ["a", "a"]
    assert await backend.get("b") is None


async def test_max_concurrency_caps_running_jobs_per_type_without_blocking_other_types() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    await backend.push(
        [
            _env("limited-a", clock, max_concurrency=1, priority=10),
            _env("limited-b", clock, max_concurrency=1, priority=9),
            replace(_env("other", clock, max_concurrency=1, priority=0), name="other"),
        ]
    )
    first = await backend.fetch(["q"], limit=3, lease=30, worker_id="w1")
    assert {env.id for env in first} == {"limited-a", "other"}
    assert [env.id for env in await backend.fetch(["q"], limit=3, lease=30, worker_id="w2")] == []
    assert await backend.complete("limited-a", worker_id="w1", attempt=1)
    second = await backend.fetch(["q"], limit=3, lease=30, worker_id="w2")
    assert [env.id for env in second] == ["limited-b"]


async def test_schedule_occurrence_is_token_fenced_atomic_and_idempotent() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    occurrence = clock.now()
    env = _env("scheduled-once", clock)
    assert not await backend.persist_schedule_occurrence("s", occurrence, env, "wrong")
    assert await backend.acquire_scheduler_lease("leader", ttl=10)
    assert await backend.persist_schedule_occurrence("s", occurrence, env, "leader")
    assert await backend.persist_schedule_occurrence("s", occurrence, env, "leader")
    assert await backend.get_schedule_cursor("s") == occurrence
    assert len(backend.peek()) == 1
    assert not await backend.advance_schedule_cursor(
        "s", occurrence + timedelta(seconds=2), "stale"
    )
    assert await backend.advance_schedule_cursor("s", occurrence + timedelta(seconds=2), "leader")
    assert await backend.advance_schedule_cursor("s", occurrence, "leader")
    assert await backend.get_schedule_cursor("s") == occurrence + timedelta(seconds=2)
    assert await backend.persist_schedule_occurrence(
        "s", occurrence + timedelta(seconds=1), _env("stale", clock), "leader"
    )
    assert await backend.get("stale") is None
    assert await backend.release_scheduler_lease("leader")
    assert not await backend.persist_schedule_occurrence(
        "s", occurrence + timedelta(seconds=1), _env("next", clock), "leader"
    )


async def test_closed_uniqueness_windows_are_dropped() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend(clock=clock)
    for n in range(1000):
        await backend.push_unique([_env(f"a{n}", clock, unique_key=f"k{n}", unique_ttl=1)])
    await clock.advance(2)
    await backend.push_unique([_env("last", clock, unique_key="k", unique_ttl=1)])
    assert len(backend._unique) == 1
