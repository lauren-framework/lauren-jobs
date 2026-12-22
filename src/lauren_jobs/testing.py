"""Test helpers: the injectable :class:`JobsTester` and the backend contract suite.

``JobsModule.for_testing(jobs=[...])`` collects jobs in an inline backend and
registers a :class:`JobsTester`; a test then enqueues through the real code
under test and runs the real handlers, with DI, on demand::

    app = LaurenFactory.create(TestAppModule)
    async with AsyncTestClient(app) as client:
        jobs = await app.container.resolve(JobsTester)
        await client.post("/users", json={"name": "Ada"})
        assert [type(j.payload) for j in jobs.enqueued] == [SendWelcomeEmail]
        await jobs.drain()
        assert mailer.sent == ["ada@example.com"]

Third-party backends prove compliance with :func:`run_backend_contract`.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from lauren import Scope, injectable
from lauren.scheduling import ManualClock

from ._backend import JobBackend
from ._errors import JOBS_CONFIG, startup_error
from ._queue import JobQueue
from ._runtime import JobsRuntime
from ._types import JobEnvelope, JobError, JobErrorCode, JobRecord, JobState
from .backends import InlineJobBackend, MemoryJobBackend

# ---------------------------------------------------------------------------
# JobsTester
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EnqueuedJob:
    """One job a test enqueued, with its payload decoded (``None`` if it cannot be)."""

    id: str
    name: str
    queue: str
    payload: Any
    priority: int
    run_at: datetime | None
    enqueued_at: datetime
    request_id: str | None
    traceparent: str | None
    unique_key: str | None


@injectable(scope=Scope.SINGLETON)
class JobsTester:
    """Drive and inspect jobs in tests (registered by ``JobsModule.for_testing``).

    * ``enqueued``: every job enqueued so far, in order, with decoded payloads.
    * ``dead`` / ``succeeded`` / ``pending``: current records by state.
    * ``await drain()``: run every runnable job with its real handler, one at a
      time, in queue order; jobs due later (delays, retry backoff) stay put.
    * ``await run_scheduled(now=...)``: move the fake clock to ``now`` (or just
      promote what is due) and drain.
    * ``await fast_forward()``: keep advancing the fake clock to the next due
      job and draining until nothing is left (retries with backoff in one call).
    * ``clock``: the :class:`~lauren.scheduling.ManualClock`.
    """

    def __init__(self, runtime: JobsRuntime, queue: JobQueue) -> None:
        backend = runtime.backend
        if not isinstance(backend, InlineJobBackend):
            raise startup_error(
                JOBS_CONFIG,
                f"JobsTester needs the inline test backend (JobsModule.for_testing), got {backend!r}",
            )
        self._rt = runtime
        self._queue = queue
        self._backend: InlineJobBackend = backend

    @property
    def runtime(self) -> JobsRuntime:
        return self._rt

    @property
    def queue(self) -> JobQueue:
        return self._queue

    @property
    def clock(self) -> ManualClock:
        clock = self._rt.clock
        if not isinstance(clock, ManualClock):
            raise TypeError("this JobsTester was built with a clock that is not a ManualClock")
        return clock

    # -- inspection ------------------------------------------------------

    def _decode(self, name: str, payload_json: bytes) -> Any:
        binding = self._rt.table.get(name)
        if binding is None:
            return None
        try:
            return binding.decode(payload_json, 1)
        except Exception:
            return None

    def _records(self, state: JobState) -> list[JobRecord]:
        return [
            dataclasses.replace(record, payload=self._decode(record.name, record.payload_json))
            for record in self._backend.peek(state)
        ]

    @property
    def enqueued(self) -> list[EnqueuedJob]:
        """Every job enqueued so far (executed or not), oldest first."""
        return [
            EnqueuedJob(
                id=env.id,
                name=env.name,
                queue=env.queue,
                payload=self._decode(env.name, env.payload),
                priority=env.priority,
                run_at=env.run_at,
                enqueued_at=env.enqueued_at,
                request_id=env.request_id,
                traceparent=env.traceparent,
                unique_key=env.unique_key,
            )
            for env in self._backend.history
        ]

    @property
    def dead(self) -> list[JobRecord]:
        """Dead jobs (exhausted, discarded, undecodable), oldest first."""
        return self._records(JobState.DEAD)

    @property
    def succeeded(self) -> list[JobRecord]:
        return self._records(JobState.SUCCEEDED)

    @property
    def pending(self) -> list[JobRecord]:
        """Jobs waiting to run: ``queued`` first, then ``scheduled``."""
        return self._records(JobState.QUEUED) + self._records(JobState.SCHEDULED)

    async def get(self, job_id: str) -> JobRecord | None:
        return await self._queue.get(job_id)

    # -- driving ---------------------------------------------------------

    async def drain(self, *, max_jobs: int = 10_000) -> int:
        """Run every runnable job; return how many ran."""
        return await self._rt.drain(max_jobs=max_jobs)

    async def run_scheduled(self, now: datetime | None = None) -> int:
        """Advance the fake clock to ``now`` (never backwards), promote due jobs and drain."""
        if now is not None:
            if now.tzinfo is None:
                raise ValueError("now= must be timezone-aware")
            delta = (now - self.clock.now()).total_seconds()
            if delta < 0:
                raise ValueError(
                    f"now= {now.isoformat()} is before the fake clock ({self.clock.now().isoformat()})"
                )
            await self.clock.advance(delta)
        return await self.drain()

    async def fast_forward(self, *, max_steps: int = 1000) -> int:
        """Drain, then jump the clock to the next scheduled job and repeat until none is scheduled."""
        ran = await self.drain()
        for _ in range(max_steps):
            upcoming = [
                r.run_at for r in self._backend.peek(JobState.SCHEDULED) if r.run_at is not None
            ]
            if not upcoming:
                return ran
            target = min(upcoming)
            delta = max((target - self.clock.now()).total_seconds(), 0.0)
            await self.clock.advance(delta)
            ran += await self.drain()
        raise RuntimeError(f"fast_forward() still found scheduled jobs after {max_steps} steps")


# ---------------------------------------------------------------------------
# The backend contract suite
# ---------------------------------------------------------------------------

MakeBackend = Callable[[], JobBackend]
Advance = Callable[[float], Any]
Now = Callable[[], datetime]

_QUEUE = "default"
_WORKER_A = "worker-a"
_WORKER_B = "worker-b"


def _expect(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(f"JobBackend contract violated: {message}")


async def _advance(advance: Advance, seconds: float) -> None:
    result = advance(seconds)
    if inspect.isawaitable(result):
        await result


def _env(
    n: int,
    *,
    queue: str = _QUEUE,
    priority: int = 0,
    run_at: datetime | None = None,
    max_attempts: int = 3,
    now: datetime | None = None,
    name: str = "contract.job",
    **extra: Any,
) -> JobEnvelope:
    return JobEnvelope(
        id=f"job-{n:04d}",
        name=name,
        queue=queue,
        payload=b'{"n":%d}' % n,
        enqueued_at=now or datetime.now(UTC),
        max_attempts=max_attempts,
        priority=priority,
        run_at=run_at,
        **extra,
    )


def _err(code: str = JobErrorCode.EXCEPTION) -> JobError:
    return JobError(code=code, type="ContractError", message="boom")


async def _fetch_one(
    backend: JobBackend, worker: str = _WORKER_A, *, lease: float, queue: str = _QUEUE
) -> JobEnvelope | None:
    got = await backend.fetch([queue], limit=1, lease=lease, worker_id=worker)
    return got[0] if got else None


async def _basic_lifecycle(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    _expect(await backend.get("nope") is None, "get() of an unknown id returns None")
    await backend.push([_env(1, now=now())])
    record = await backend.get("job-0001")
    _expect(record is not None and record.state is JobState.QUEUED, "a pushed job is queued")
    got = await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ["job-0001"], "fetch() returns the pushed job")
    _expect(got[0].attempt == 1, "the first delivery has attempt 1")
    _expect(got[0].payload == b'{"n":1}', "the payload bytes round-trip untouched")
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.RUNNING and record.worker_id == _WORKER_A,
        "a fetched job is running, owned by the worker",
    )
    _expect(
        await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_B) == [],
        "a leased job is not delivered twice",
    )
    _expect(
        await backend.complete("job-0001", worker_id=_WORKER_A, attempt=1, result=b"ok"),
        "complete() by the lease holder succeeds",
    )
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.SUCCEEDED, "a completed job is succeeded"
    )
    _expect(
        not await backend.complete("job-0001", worker_id=_WORKER_A, attempt=1),
        "complete() twice is refused",
    )


async def _metadata_roundtrip(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    when = now()
    await backend.push(
        [
            _env(
                1,
                now=when,
                name="contract.meta",
                priority=7,
                max_attempts=9,
                request_id="req-1",
                traceparent="00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
                unique_key="u-1",
                lease=12.0,
            )
        ]
    )
    (got,) = await backend.fetch([_QUEUE], limit=1, lease=lease, worker_id=_WORKER_A)
    _expect(got.name == "contract.meta" and got.queue == _QUEUE, "name and queue round-trip")
    _expect(got.priority == 7 and got.max_attempts == 9, "priority and max_attempts round-trip")
    _expect(
        got.request_id == "req-1" and got.unique_key == "u-1",
        "request_id and unique_key round-trip",
    )
    _expect(
        got.traceparent is not None and got.traceparent.endswith("-01"), "traceparent round-trips"
    )
    _expect(got.enqueued_at == when, "enqueued_at round-trips")
    unicode_env = dataclasses.replace(_env(2, now=when), payload='{"s":"héllo ☃"}'.encode())
    await backend.push([unicode_env])
    (again,) = await backend.fetch([_QUEUE], limit=1, lease=lease, worker_id=_WORKER_A)
    _expect(again.payload == unicode_env.payload, "non-ASCII payloads round-trip byte for byte")


async def _ordering(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    t = now()
    await backend.push(
        [
            _env(1, now=t, priority=0),
            _env(2, now=t, priority=5),
            _env(3, now=t, priority=0),
            _env(4, now=t, priority=5),
            _env(5, now=t, priority=-1),
        ]
    )
    got = await backend.fetch([_QUEUE], limit=10, lease=lease, worker_id=_WORKER_A)
    _expect(
        [e.id for e in got] == ["job-0002", "job-0004", "job-0001", "job-0003", "job-0005"],
        f"higher priority first, then first-in first-out (got {[e.id for e in got]})",
    )


async def _queues_and_limit(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    t = now()
    await backend.push(
        [
            _env(1, now=t, queue="a"),
            _env(2, now=t, queue="b"),
            _env(3, now=t, queue="b"),
            _env(4, now=t, queue="c"),
        ]
    )
    got = await backend.fetch(["b", "a"], limit=2, lease=lease, worker_id=_WORKER_A)
    _expect(
        [e.id for e in got] == ["job-0002", "job-0003"],
        "queues are tried in the given order and limit caps the batch",
    )
    got = await backend.fetch(["b", "a"], limit=5, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ["job-0001"], "fetch only serves the requested queues")
    _expect(
        await backend.fetch(["zzz"], limit=5, lease=lease, worker_id=_WORKER_A) == [],
        "an unknown queue is simply empty",
    )
    _expect(
        await backend.fetch([], limit=5, lease=lease, worker_id=_WORKER_A) == [],
        "no queues, no jobs",
    )
    stats = await backend.stats()
    _expect(stats.get("c", {}).get("queued") == 1, "stats() counts queued jobs per queue")
    _expect(stats.get("b", {}).get("running") == 2, "stats() counts running jobs per queue")
    only = await backend.stats("a")
    _expect(set(only) == {"a"}, "stats(queue) reports only that queue")


async def _scheduled_promotion(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    if advance is None:
        return
    backend = make()
    due = now() + timedelta(seconds=lease)
    await backend.push([_env(1, now=now(), run_at=due), _env(2, now=now())])
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.SCHEDULED,
        "a job with a future run_at is scheduled",
    )
    got = await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_A)
    _expect(
        [e.id for e in got] == ["job-0002"], "a scheduled job is not fetched before it is promoted"
    )
    await backend.complete("job-0002", worker_id=_WORKER_A, attempt=1)
    _expect(await backend.promote_scheduled(now()) == 0, "nothing is due yet")
    await _advance(advance, lease * 1.5)
    _expect(
        await backend.promote_scheduled(now()) == 1,
        "promote_scheduled() reports how many jobs became due",
    )
    record = await backend.get("job-0001")
    _expect(record is not None and record.state is JobState.QUEUED, "a promoted job is queued")
    got = await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ["job-0001"], "a promoted job is fetched")
    _expect(await backend.promote_scheduled(now()) == 0, "promotion is idempotent")


async def _lease_expiry(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    if advance is None:
        return
    backend = make()
    await backend.push([_env(1, now=now(), max_attempts=3)])
    first = await _fetch_one(backend, _WORKER_A, lease=lease)
    _expect(first is not None and first.attempt == 1, "the first worker leases the job")
    await _advance(advance, lease * 1.5)
    second = await _fetch_one(backend, _WORKER_B, lease=lease)
    _expect(
        second is not None and second.id == "job-0001",
        "a job whose lease expired is delivered again",
    )
    _expect(second is not None and second.attempt == 2, "the redelivery counts as the next attempt")
    _expect(
        not await backend.complete("job-0001", worker_id=_WORKER_A, attempt=1),
        "the worker that lost its lease cannot complete the job",
    )
    _expect(
        await backend.fail("job-0001", worker_id=_WORKER_A, attempt=1, error=_err(), retry_at=None)
        is None,
        "the worker that lost its lease cannot fail the job",
    )
    result = await backend.heartbeat(["job-0001"], lease=lease, worker_id=_WORKER_A)
    _expect("job-0001" in result.lost, "a heartbeat from the old worker reports the lease as lost")
    _expect(
        await backend.complete("job-0001", worker_id=_WORKER_B, attempt=2),
        "the new lease holder completes it",
    )


async def _lease_expiry_exhausted(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    if advance is None:
        return
    backend = make()
    await backend.push([_env(1, now=now(), max_attempts=1)])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    await _advance(advance, lease * 1.5)
    _expect(
        await _fetch_one(backend, _WORKER_B, lease=lease) is None,
        "a job out of attempts is not delivered again",
    )
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.DEAD,
        "a job whose lease keeps expiring ends up dead",
    )
    _expect(
        record is not None
        and record.last_error is not None
        and record.last_error.code == JobErrorCode.LEASE_EXPIRED,
        "the dead job says why: lease_expired",
    )


async def _heartbeat(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    if advance is None:
        return
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    await _advance(advance, lease * 0.6)
    result = await backend.heartbeat(["job-0001", "ghost"], lease=lease, worker_id=_WORKER_A)
    _expect(
        "ghost" in result.lost and "job-0001" not in result.lost,
        "heartbeat() reports unknown ids as lost and keeps its own",
    )
    await _advance(advance, lease * 0.6)  # past the original lease, inside the extended one
    _expect(
        await _fetch_one(backend, _WORKER_B, lease=lease) is None, "a heartbeat extends the lease"
    )
    await _advance(advance, lease * 1.0)  # past the extended lease
    again = await _fetch_one(backend, _WORKER_B, lease=lease)
    _expect(
        again is not None and again.attempt == 2,
        "once the extended lease expires the job is redelivered",
    )
    stolen = await backend.heartbeat(["job-0001"], lease=lease, worker_id=_WORKER_A)
    _expect("job-0001" in stolen.lost, "another worker's job is reported as lost")


async def _fail_retry_dead(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    await backend.push([_env(1, now=now(), max_attempts=3)])
    first = await _fetch_one(backend, lease=lease)
    _expect(first is not None, "leased")
    retry_at = now() + timedelta(seconds=lease)
    state = await backend.fail(
        "job-0001", worker_id=_WORKER_A, attempt=1, error=_err(), retry_at=retry_at
    )
    _expect(
        state is JobState.SCHEDULED, f"a failure with a future retry_at is scheduled (got {state})"
    )
    record = await backend.get("job-0001")
    _expect(
        record is not None
        and record.last_error is not None
        and record.last_error.message == "boom"
        and record.attempt == 1,
        "the error and the attempt count are kept",
    )
    _expect(
        await _fetch_one(backend, lease=lease) is None, "a retry is not runnable before its time"
    )
    if advance is not None:
        await _advance(advance, lease * 1.5)
        await backend.promote_scheduled(now())
        again = await _fetch_one(backend, lease=lease)
        _expect(
            again is not None and again.attempt == 2, "after its time the retry runs as attempt 2"
        )
    else:
        await backend.cancel("job-0001")
        await backend.push([_env(2, now=now())])
        again = await _fetch_one(backend, lease=lease)
        _expect(again is not None, "leased")
    assert again is not None
    state = await backend.fail(
        again.id, worker_id=_WORKER_A, attempt=again.attempt, error=_err(), retry_at=None
    )
    _expect(state is JobState.DEAD, "a failure without retry_at is dead")
    dead = await backend.dead()
    _expect([r.id for r in dead] == [again.id], "dead() lists the dead job")
    due = await backend.fail(
        again.id, worker_id=_WORKER_A, attempt=again.attempt, error=_err(), retry_at=None
    )
    _expect(due is None, "a finished job cannot be failed again")


async def _retry_due_now(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, lease=lease) is not None, "leased")
    state = await backend.fail(
        "job-0001",
        worker_id=_WORKER_A,
        attempt=1,
        error=_err(),
        retry_at=now() - timedelta(seconds=1),
    )
    _expect(state is JobState.QUEUED, "a retry that is already due is queued")
    again = await _fetch_one(backend, lease=lease)
    _expect(again is not None and again.attempt == 2, "and runs right away as the next attempt")


async def _dead_and_requeue(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    t = now()
    await backend.push(
        [
            _env(1, now=t, name="a", max_attempts=1),
            _env(2, now=t, name="b", max_attempts=1),
            _env(3, now=t, name="a", max_attempts=1),
        ]
    )
    for env in await backend.fetch([_QUEUE], limit=3, lease=lease, worker_id=_WORKER_A):
        await backend.fail(
            env.id, worker_id=_WORKER_A, attempt=env.attempt, error=_err(), retry_at=None
        )
    dead = await backend.dead()
    _expect(
        [r.id for r in dead] == ["job-0003", "job-0002", "job-0001"]
        or {r.id for r in dead} == {"job-0001", "job-0002", "job-0003"},
        "dead() lists every dead job",
    )
    _expect(
        {r.id for r in await backend.dead(name="a")} == {"job-0001", "job-0003"},
        "dead(name=) filters by job name",
    )
    _expect(len(await backend.dead(limit=2)) == 2, "dead(limit=) caps the listing")
    _expect(
        await backend.requeue_dead(["job-0001", "job-0002", "nope"]) == 2,
        "requeue_dead() counts only dead jobs it moved",
    )
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.QUEUED and record.attempt == 0,
        "a requeued job is queued with a fresh attempt count",
    )
    _expect(
        {r.id for r in await backend.dead()} == {"job-0003"}, "requeued jobs leave the dead list"
    )
    again = await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_B)
    _expect(
        {e.id for e in again} == {"job-0001", "job-0002"} and all(e.attempt == 1 for e in again),
        "requeued jobs run again from attempt 1",
    )
    _expect(await backend.requeue_dead(["job-0001"]) == 0, "a job that is not dead is not requeued")


async def _cancel(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    t = now()
    await backend.push(
        [
            _env(1, now=t),
            _env(2, now=t, run_at=t + timedelta(hours=1)),
            _env(3, now=t),
            _env(4, now=t),
        ]
    )
    _expect(await backend.cancel("job-0001"), "a queued job can be cancelled")
    _expect(await backend.cancel("job-0002"), "a scheduled job can be cancelled")
    for job_id in ("job-0001", "job-0002"):
        record = await backend.get(job_id)
        _expect(
            record is not None and record.state is JobState.CANCELLED,
            "cancelled jobs are cancelled",
        )
    got = await backend.fetch([_QUEUE], limit=1, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ["job-0003"], "a cancelled job is never fetched")
    _expect(await backend.cancel("job-0003"), "a running job accepts a cancel request")
    record = await backend.get("job-0003")
    _expect(
        record is not None and record.state is JobState.RUNNING and record.cancel_requested,
        "the request flags the running job",
    )
    beat = await backend.heartbeat(["job-0003"], lease=lease, worker_id=_WORKER_A)
    _expect(
        "job-0003" in beat.cancel_requested, "the next heartbeat tells the worker it was cancelled"
    )
    state = await backend.fail(
        "job-0003",
        worker_id=_WORKER_A,
        attempt=1,
        error=_err(),
        retry_at=now() + timedelta(seconds=5),
    )
    _expect(
        state is JobState.CANCELLED,
        "a failure after a cancel request ends cancelled instead of retrying",
    )
    (other,) = await backend.fetch([_QUEUE], limit=1, lease=lease, worker_id=_WORKER_A)
    _expect(await backend.cancel(other.id), "a second running job is flagged too")
    _expect(
        await backend.complete(other.id, worker_id=_WORKER_A, attempt=1),
        "a job that finishes despite the request is succeeded",
    )
    _expect(not await backend.cancel(other.id), "a finished job cannot be cancelled")
    _expect(not await backend.cancel("ghost"), "an unknown job cannot be cancelled")


async def _release(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    _expect(
        await backend.release(["job-0001", "ghost"], worker_id=_WORKER_B) == 0,
        "only the lease holder can release",
    )
    _expect(
        await backend.release(["job-0001", "ghost"], worker_id=_WORKER_A) == 1,
        "release() counts the jobs it handed back",
    )
    record = await backend.get("job-0001")
    _expect(
        record is not None and record.state is JobState.QUEUED and record.attempt == 0,
        "a released job is queued and the delivery is not counted",
    )
    again = await _fetch_one(backend, _WORKER_B, lease=lease)
    _expect(again is not None and again.attempt == 1, "another worker takes it as attempt 1")
    _expect(
        not await backend.complete("job-0001", worker_id=_WORKER_A, attempt=1),
        "the releasing worker can no longer complete it",
    )


async def _fencing(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    _expect(
        not await backend.complete("job-0001", worker_id=_WORKER_B, attempt=1),
        "another worker cannot complete the job",
    )
    _expect(
        not await backend.complete("job-0001", worker_id=_WORKER_A, attempt=2),
        "a stale attempt cannot complete the job",
    )
    _expect(
        await backend.fail("job-0001", worker_id=_WORKER_B, attempt=1, error=_err(), retry_at=None)
        is None,
        "another worker cannot fail the job",
    )
    _expect(
        not await backend.complete("ghost", worker_id=_WORKER_A, attempt=1),
        "an unknown job cannot be completed",
    )
    record = await backend.get("job-0001")
    _expect(record is not None and record.state is JobState.RUNNING, "refused calls change nothing")


async def _concurrent_fetchers(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    total, fetchers = 60, 20
    t = now()
    await backend.push([_env(n, now=t) for n in range(total)])

    async def worker(index: int) -> list[str]:
        mine: list[str] = []
        while True:
            got = await backend.fetch([_QUEUE], limit=3, lease=lease, worker_id=f"w-{index}")
            if not got:
                return mine
            mine.extend(env.id for env in got)
            await asyncio.sleep(0)

    results = await asyncio.gather(*(worker(i) for i in range(fetchers)))
    flat = [job_id for chunk in results for job_id in chunk]
    _expect(len(flat) == len(set(flat)), "N concurrent fetchers never lease the same job")
    _expect(len(flat) == total, f"every job is leased exactly once (leased {len(flat)} of {total})")


async def _enqueue_validation(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    await backend.push([_env(1, now=now())])
    try:
        await backend.push([_env(1, now=now())])
    except ValueError:
        pass
    else:
        raise AssertionError(
            "JobBackend contract violated: pushing an id that already exists must raise ValueError"
        )
    await backend.push([])  # an empty batch is a no-op
    _expect(
        len(await backend.fetch([_QUEUE], limit=0, lease=lease, worker_id=_WORKER_A)) == 0,
        "fetch(limit=0) returns nothing",
    )


async def _fifo_within_a_batch(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    t = now()
    # Ids that sort backwards: neither they nor the shared timestamp may decide the order.
    ids = [f"job-{99 - n:02d}" for n in range(12)]
    await backend.push([dataclasses.replace(_env(0, now=t, priority=9), id=i) for i in ids])
    got = await backend.fetch([_QUEUE], limit=20, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ids, "jobs pushed together run in the order they were given")


async def _own_lease(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    if advance is None:
        return
    backend = make()
    await backend.push([_env(1, now=now(), lease=lease * 5)])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    await _advance(advance, lease * 1.5)
    _expect(
        await _fetch_one(backend, _WORKER_B, lease=lease) is None,
        "a job's own lease overrides the worker's",
    )
    await backend.heartbeat(["job-0001"], lease=lease, worker_id=_WORKER_A)
    await _advance(advance, lease * 1.5)
    _expect(
        await _fetch_one(backend, _WORKER_B, lease=lease) is None,
        "a heartbeat extends by the job's own lease too",
    )


async def _late_report(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    if advance is None:
        return
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, _WORKER_A, lease=lease) is not None, "leased")
    await _advance(advance, lease * 1.5)
    _expect(
        await backend.complete("job-0001", worker_id=_WORKER_A, attempt=1),
        "a late complete() still counts while nobody else took the job over",
    )


async def _error_text(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    await backend.push([_env(1, now=now())])
    _expect(await _fetch_one(backend, lease=lease) is not None, "leased")
    message = "nul \x00, surrogate \udc80, ☃"
    error = dataclasses.replace(_err(), message=message, traceback=message)
    state = await backend.fail(
        "job-0001", worker_id=_WORKER_A, attempt=1, error=error, retry_at=None
    )
    _expect(state is JobState.DEAD, "any error text can be recorded")
    record = await backend.get("job-0001")
    _expect(record is not None and record.last_error is not None, "the error is kept on the record")
    assert record is not None and record.last_error is not None
    _expect(record.last_error.message == message, "and its text round-trips")


async def _uniqueness(make: MakeBackend, now: Now, advance: Advance | None, lease: float) -> None:
    backend = make()
    t = now()

    def env(n: int, **kw: Any) -> JobEnvelope:
        return _env(n, now=t, unique_key="k", unique_ttl=600.0, **kw)

    _expect(
        await backend.push_unique([env(1), env(2), _env(3, now=t)])
        == ["job-0001", "job-0001", "job-0003"],
        "a duplicate resolves to the first job, inside one batch too",
    )
    _expect(await backend.get("job-0002") is None, "an ignored duplicate is not stored")
    try:
        await backend.push_unique([_env(4, now=t), env(5, unique_on_conflict="reject")])
    except ValueError:
        pass
    else:
        raise AssertionError(
            "JobBackend contract violated: on_conflict='reject' must raise ValueError"
        )
    _expect(await backend.get("job-0004") is None, "a rejected batch stores nothing")
    _expect(
        await backend.push_unique([env(6, name="contract.other")]) == ["job-0006"],
        "uniqueness is per job name",
    )
    got = await backend.fetch([_QUEUE], limit=1, lease=lease, worker_id=_WORKER_A)
    await backend.complete(got[0].id, worker_id=_WORKER_A, attempt=1)
    _expect(
        await backend.push_unique([env(7)]) == ["job-0001"],
        "a finished job still suppresses duplicates until the ttl ends",
    )
    racers = await asyncio.gather(
        *(
            backend.push_unique([_env(n, now=t, unique_key="race", unique_ttl=60.0)])
            for n in range(20, 30)
        )
    )
    _expect(len({ids[0] for ids in racers}) == 1, "concurrent duplicates agree on one job")
    if advance is None:
        return
    short = [_env(n, now=t, unique_key="short", unique_ttl=lease / 2) for n in (8, 10)]
    _expect(await backend.push_unique(short[:1]) == ["job-0008"], "a new key is free")
    await _advance(advance, lease)
    _expect(
        await backend.push_unique(short[1:]) == ["job-0010"], "after the ttl the key is free again"
    )


async def _concurrency_cap(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    t = now()
    await backend.push(
        [_env(n, now=t, name="capped", priority=5, max_concurrency=2) for n in range(1, 7)]
        + [_env(9, now=t, name="free")]
    )
    batches = await asyncio.gather(
        *(backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=f"w-{n}") for n in range(6))
    )
    held = {env.id: (env, f"w-{n}") for n, batch in enumerate(batches) for env in batch}
    _expect(
        sorted(held) == ["job-0001", "job-0002", "job-0009"],
        "max_concurrency holds across workers, oldest first, without blocking other job types "
        f"(got {sorted(held)})",
    )
    _expect(
        await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_A) == [],
        "a saturated job type is not leased",
    )
    first, owner = held["job-0001"]
    await backend.complete(first.id, worker_id=owner, attempt=1)
    got = await backend.fetch([_QUEUE], limit=5, lease=lease, worker_id=_WORKER_A)
    _expect([e.id for e in got] == ["job-0003"], "a finished job frees exactly one slot")


async def _scheduler_lease(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    wins = await asyncio.gather(
        *(backend.acquire_scheduler_lease(f"t-{n}", ttl=lease) for n in range(8))
    )
    _expect(sum(wins) == 1, "exactly one scheduler becomes the leader")
    leader = f"t-{wins.index(True)}"
    _expect(await backend.acquire_scheduler_lease(leader, ttl=lease), "the leader can stay leader")
    _expect(not await backend.acquire_scheduler_lease("x", ttl=lease), "others stay out")
    _expect(not await backend.renew_scheduler_lease("x", ttl=lease), "and cannot renew")
    _expect(not await backend.release_scheduler_lease("x"), "nor release")
    if advance is not None:
        await _advance(advance, lease * 1.5)
        _expect(
            await backend.acquire_scheduler_lease("x", ttl=lease), "an expired leader is replaced"
        )
        _expect(
            not await backend.renew_scheduler_lease(leader, ttl=lease), "the old leader is told"
        )
        leader = "x"
    _expect(await backend.release_scheduler_lease(leader), "the leader can step down")
    _expect(await backend.acquire_scheduler_lease("y", ttl=lease), "which frees the lease at once")


async def _schedule_occurrences(
    make: MakeBackend, now: Now, advance: Advance | None, lease: float
) -> None:
    backend = make()
    t = now()
    _expect(await backend.get_schedule_cursor("s") is None, "an unknown schedule has no cursor")
    _expect(
        not await backend.persist_schedule_occurrence("s", t, _env(1, now=t), "nobody"),
        "only the leader may enqueue an occurrence",
    )
    await backend.acquire_scheduler_lease("a", ttl=60.0)
    outcomes = await asyncio.gather(
        *(backend.persist_schedule_occurrence("s", t, _env(n, now=t), "a") for n in range(1, 6))
    )
    _expect(all(outcomes), "repeating an occurrence is accepted")
    got = await backend.fetch([_QUEUE], limit=9, lease=lease, worker_id=_WORKER_A)
    _expect(len(got) == 1, f"but enqueues one job (got {len(got)})")
    _expect(await backend.get_schedule_cursor("s") == t, "the cursor moved to the occurrence")
    _expect(
        await backend.advance_schedule_cursor("s", t - timedelta(hours=1), "a")
        and await backend.get_schedule_cursor("s") == t,
        "the cursor never moves backwards",
    )
    _expect(
        not await backend.advance_schedule_cursor("s", t + timedelta(hours=1), "b"),
        "a non-leader cannot move it",
    )


_Check = Callable[[MakeBackend, Now, "Advance | None", float], Awaitable[None]]

_CHECKS: dict[str, _Check] = {
    "basic_lifecycle": _basic_lifecycle,
    "metadata_roundtrip": _metadata_roundtrip,
    "ordering": _ordering,
    "queues_and_limit": _queues_and_limit,
    "scheduled_promotion": _scheduled_promotion,
    "lease_expiry": _lease_expiry,
    "lease_expiry_exhausted": _lease_expiry_exhausted,
    "heartbeat": _heartbeat,
    "fail_retry_dead": _fail_retry_dead,
    "retry_due_now": _retry_due_now,
    "dead_and_requeue": _dead_and_requeue,
    "cancel": _cancel,
    "release": _release,
    "fencing": _fencing,
    "concurrent_fetchers": _concurrent_fetchers,
    "enqueue_validation": _enqueue_validation,
    "fifo_within_a_batch": _fifo_within_a_batch,
    "own_lease": _own_lease,
    "late_report": _late_report,
    "error_text": _error_text,
    "uniqueness": _uniqueness,
    "concurrency_cap": _concurrency_cap,
    "scheduler_lease": _scheduler_lease,
    "schedule_occurrences": _schedule_occurrences,
}

#: Names of every contract check, for ``pytest.mark.parametrize``.
BACKEND_CONTRACT_CHECKS: tuple[str, ...] = tuple(_CHECKS)


async def run_backend_contract(
    make_backend: MakeBackend,
    *,
    now: Now,
    advance: Advance | None = None,
    lease: float = 30.0,
    checks: Iterable[str] | None = None,
) -> None:
    """Run the shared :class:`~lauren_jobs.JobBackend` contract against ``make_backend``.

    ``make_backend`` returns a fresh, empty backend on every call. ``now`` is the
    backend's own clock reading (aware UTC). ``advance(seconds)`` moves that clock
    forward (it may be async; a real-time backend passes ``asyncio.sleep`` together
    with a small ``lease``); without it the checks that need time to pass are skipped.
    ``checks`` selects checks by name (default: all of :data:`BACKEND_CONTRACT_CHECKS`).
    Raises ``AssertionError`` naming the broken rule::

        @pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
        async def test_memory_contract(check):
            clock = ManualClock()
            await run_backend_contract(
                lambda: MemoryJobBackend(clock=clock),
                now=clock.now,
                advance=clock.advance,
                checks=[check],
            )
    """
    selected = list(BACKEND_CONTRACT_CHECKS if checks is None else checks)
    unknown = [name for name in selected if name not in _CHECKS]
    if unknown:
        raise ValueError(
            f"unknown contract check(s) {unknown}; choose from {list(BACKEND_CONTRACT_CHECKS)}"
        )
    for name in selected:
        await _CHECKS[name](make_backend, now, advance, lease)


__all__ = [
    "BACKEND_CONTRACT_CHECKS",
    "EnqueuedJob",
    "JobsTester",
    "MemoryJobBackend",
    "run_backend_contract",
]
