"""The in-process backend: delays, retries, leases, dead letters (no persistence)."""

from __future__ import annotations

import heapq
import threading
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

from lauren.scheduling import Clock, SystemClock

from .._types import HeartbeatResult, JobEnvelope, JobError, JobErrorCode, JobRecord, JobState


@dataclass(slots=True)
class _Row:
    env: JobEnvelope
    seq: int
    state: JobState
    run_at: datetime | None
    attempt: int = 0
    version: int = 0
    started_at: datetime | None = None
    finished_at: datetime | None = None
    last_error: JobError | None = None
    worker_id: str | None = None
    lease_expires_at: datetime | None = None
    cancel_requested: bool = False
    result: bytes | None = None


@dataclass(slots=True)
class _Heaps:
    ready: dict[str, list[tuple[int, int, int, str]]] = field(default_factory=dict)
    scheduled: list[tuple[datetime, int, int, str]] = field(default_factory=list)
    leases: list[tuple[datetime, int, int, str]] = field(default_factory=list)


class MemoryJobBackend:
    """A thread-safe in-memory :class:`~lauren_jobs.JobBackend`.

    Good for development, tests and single-process apps (pair it with embedded
    workers). It is **not durable** and **not shared**: a restart loses every
    job, and a separate worker process sees an empty queue, so
    ``python -m lauren_jobs work`` refuses to run against it.

    Every call is atomic, so many fetchers never lease the same job. Time comes
    from ``clock`` (a :class:`~lauren.scheduling.Clock`; pass a ``ManualClock``
    in tests). Finished (succeeded / cancelled) jobs stay readable through
    ``get`` until ``max_finished`` newer ones push them out; dead jobs stay
    until requeued.
    """

    name = "memory"
    shared = False
    supports_workers = True

    def __init__(self, *, clock: Clock | None = None, max_finished: int = 10_000) -> None:
        if isinstance(max_finished, bool) or not isinstance(max_finished, int) or max_finished < 0:
            raise ValueError(f"max_finished must be an integer >= 0, got {max_finished!r}")
        self._clock: Clock = clock or SystemClock()
        self._clock_explicit = clock is not None
        self._max_finished = max_finished
        self._lock = threading.RLock()
        self._rows: dict[str, _Row] = {}
        self._heaps = _Heaps()
        self._finished: OrderedDict[str, None] = OrderedDict()
        self._dead: dict[str, None] = {}
        self._unique: dict[tuple[str, str], tuple[str, datetime]] = {}
        self._seq = 0
        self._ticket = 0
        self._scheduler_lease: tuple[str, datetime] | None = None
        self._schedule_cursors: dict[str, datetime] = {}
        self._schedule_occurrences: dict[tuple[str, datetime], str] = {}

    # -- clock -----------------------------------------------------------

    @property
    def clock(self) -> Clock:
        """The clock this backend reads time from."""
        return self._clock

    def set_keep_results(self, limit: int) -> None:
        """Set the bounded retention for terminal non-dead records."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValueError(f"keep_results must be an integer >= 0, got {limit!r}")
        with self._lock:
            self._max_finished = limit
            while len(self._finished) > limit:
                evicted, _ = self._finished.popitem(last=False)
                self._rows.pop(evicted, None)

    def use_clock(self, clock: Clock) -> None:
        """Adopt ``clock`` unless one was passed to the constructor (``JobsModule`` calls this)."""
        if not self._clock_explicit:
            self._clock = clock

    # -- internals (call with the lock held) -----------------------------

    def _next_ticket(self) -> int:
        self._ticket += 1
        return self._ticket

    def _enqueue_ready(self, row: _Row) -> None:
        row.state = JobState.QUEUED
        row.version += 1
        heap = self._heaps.ready.setdefault(row.env.queue, [])
        heapq.heappush(heap, (-row.env.priority, row.seq, row.version, row.env.id))

    def _enqueue_scheduled(self, row: _Row, run_at: datetime) -> None:
        row.state = JobState.SCHEDULED
        row.run_at = run_at
        row.version += 1
        heapq.heappush(self._heaps.scheduled, (run_at, row.seq, row.version, row.env.id))

    def _arm_lease(self, row: _Row, now: datetime, lease: float) -> None:
        row.lease_expires_at = now + timedelta(seconds=row.env.lease or lease)
        row.version += 1
        heapq.heappush(
            self._heaps.leases, (row.lease_expires_at, self._next_ticket(), row.version, row.env.id)
        )

    def _finish(self, row: _Row, state: JobState, now: datetime) -> None:
        row.state = state
        row.finished_at = now
        row.worker_id = None
        row.lease_expires_at = None
        row.version += 1
        if state is JobState.DEAD:
            self._dead[row.env.id] = None
            return
        self._finished[row.env.id] = None
        while len(self._finished) > self._max_finished:
            evicted, _ = self._finished.popitem(last=False)
            self._rows.pop(evicted, None)

    def _reclaim(self, now: datetime) -> None:
        leases = self._heaps.leases
        while leases and leases[0][0] <= now:
            _, _, version, job_id = heapq.heappop(leases)
            row = self._rows.get(job_id)
            if row is None or row.version != version or row.state is not JobState.RUNNING:
                continue
            row.last_error = JobError(
                code=JobErrorCode.LEASE_EXPIRED,
                type="LeaseExpired",
                message=f"the lease of attempt {row.attempt} expired on worker {row.worker_id}",
                at=now,
            )
            row.worker_id = None
            row.lease_expires_at = None
            if row.cancel_requested:
                self._finish(row, JobState.CANCELLED, now)
            elif row.attempt >= row.env.max_attempts:
                self._finish(row, JobState.DEAD, now)
            else:
                self._enqueue_ready(row)

    def _holds(self, row: _Row | None, worker_id: str, attempt: int) -> bool:
        return (
            row is not None
            and row.state is JobState.RUNNING
            and row.worker_id == worker_id
            and row.attempt == attempt
        )

    def _record(self, row: _Row) -> JobRecord:
        return JobRecord(
            id=row.env.id,
            name=row.env.name,
            queue=row.env.queue,
            state=row.state,
            attempt=row.attempt,
            max_attempts=row.env.max_attempts,
            priority=row.env.priority,
            enqueued_at=row.env.enqueued_at,
            run_at=row.run_at,
            started_at=row.started_at,
            finished_at=row.finished_at,
            last_error=row.last_error,
            worker_id=row.worker_id,
            lease_expires_at=row.lease_expires_at,
            cancel_requested=row.cancel_requested,
            payload_json=row.env.payload,
            result=row.result,
            request_id=row.env.request_id,
            traceparent=row.env.traceparent,
            payload_version=row.env.payload_version,
        )

    # -- JobBackend ------------------------------------------------------

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        with self._lock:
            now = self._clock.now()
            ids = [env.id for env in envelopes]
            if len(set(ids)) != len(ids) or any(job_id in self._rows for job_id in ids):
                raise ValueError("push() got a job id that already exists")
            for env in envelopes:
                self._seq += 1
                row = _Row(env=env, seq=self._seq, state=JobState.QUEUED, run_at=env.run_at)
                self._rows[env.id] = row
                if env.run_at is not None and env.run_at > now:
                    self._enqueue_scheduled(row, env.run_at)
                else:
                    self._enqueue_ready(row)

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        """Atomically enqueue unique jobs and return their inserted/existing IDs."""
        with self._lock:
            now = self._clock.now()
            resolved: list[str] = []
            additions: list[JobEnvelope] = []
            pending: dict[tuple[str, str], tuple[str, datetime]] = {}
            for env in envelopes:
                unique_key = env.unique_key
                unique_ttl = env.unique_ttl
                if unique_key is None or unique_ttl is None:
                    additions.append(env)
                    resolved.append(env.id)
                    continue
                key = (env.name, unique_key)
                current = pending.get(key) or self._unique.get(key)
                if current is not None and current[1] <= now:
                    self._unique.pop(key, None)
                    pending.pop(key, None)
                    current = None
                if current is not None:
                    if env.unique_on_conflict == "reject":
                        raise ValueError(
                            f"unique job conflict for {env.name!r} key {env.unique_key!r}"
                        )
                    resolved.append(current[0])
                    continue
                expires = now + timedelta(seconds=unique_ttl)
                pending[key] = (env.id, expires)
                additions.append(env)
                resolved.append(env.id)
            # Validate duplicate job IDs before mutating uniqueness slots.
            ids = [env.id for env in additions]
            if len(set(ids)) != len(ids) or any(job_id in self._rows for job_id in ids):
                raise ValueError("push() got a job id that already exists")
            await self.push(additions)
            self._unique.update(pending)
            return resolved

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        if limit < 1:
            return []
        with self._lock:
            now = self._clock.now()
            self._reclaim(now)
            leased: list[JobEnvelope] = []
            running_by_name: dict[str, int] = {}
            for existing in self._rows.values():
                if existing.state is JobState.RUNNING:
                    running_by_name[existing.env.name] = (
                        running_by_name.get(existing.env.name, 0) + 1
                    )
            for queue in dict.fromkeys(queues):
                heap = self._heaps.ready.get(queue)
                if heap is None:
                    continue
                deferred: list[tuple[int, int, int, str]] = []
                while heap and len(leased) < limit:
                    item = heapq.heappop(heap)
                    _, _, version, job_id = item
                    row = self._rows.get(job_id)
                    if row is None or row.version != version or row.state is not JobState.QUEUED:
                        continue
                    cap = row.env.max_concurrency
                    if cap is not None and running_by_name.get(row.env.name, 0) >= cap:
                        deferred.append(item)
                        continue
                    row.state = JobState.RUNNING
                    row.attempt += 1
                    row.worker_id = worker_id
                    row.started_at = now
                    self._arm_lease(row, now, lease)
                    leased.append(replace(row.env, attempt=row.attempt))
                    running_by_name[row.env.name] = running_by_name.get(row.env.name, 0) + 1
                for item in deferred:
                    heapq.heappush(heap, item)
            return leased

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        with self._lock:
            now = self._clock.now()
            cancel: set[str] = set()
            lost: set[str] = set()
            for job_id in job_ids:
                row = self._rows.get(job_id)
                if row is None or row.state is not JobState.RUNNING or row.worker_id != worker_id:
                    lost.add(job_id)
                    continue
                self._arm_lease(row, now, lease)
                if row.cancel_requested:
                    cancel.add(job_id)
            return HeartbeatResult(cancel_requested=frozenset(cancel), lost=frozenset(lost))

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        with self._lock:
            row = self._rows.get(job_id)
            if row is None or not self._holds(row, worker_id, attempt):
                return False
            row.result = result
            self._finish(row, JobState.SUCCEEDED, self._clock.now())
            return True

    async def fail(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt: int,
        error: JobError,
        retry_at: datetime | None,
    ) -> JobState | None:
        with self._lock:
            row = self._rows.get(job_id)
            if row is None or not self._holds(row, worker_id, attempt):
                return None
            now = self._clock.now()
            row.last_error = error
            row.worker_id = None
            row.lease_expires_at = None
            if row.cancel_requested:
                self._finish(row, JobState.CANCELLED, now)
            elif retry_at is None:
                self._finish(row, JobState.DEAD, now)
            elif retry_at > now:
                self._enqueue_scheduled(row, retry_at)
            else:
                self._enqueue_ready(row)
            return row.state

    async def release(self, job_ids: Sequence[str], *, worker_id: str) -> int:
        released = 0
        with self._lock:
            for job_id in job_ids:
                row = self._rows.get(job_id)
                if row is None or row.state is not JobState.RUNNING or row.worker_id != worker_id:
                    continue
                row.attempt = max(row.attempt - 1, 0)  # a hand-back is not a failed attempt
                row.worker_id = None
                row.lease_expires_at = None
                self._enqueue_ready(row)
                released += 1
        return released

    async def cancel(self, job_id: str) -> bool:
        with self._lock:
            row = self._rows.get(job_id)
            if row is None:
                return False
            if row.state in (JobState.SCHEDULED, JobState.QUEUED):
                self._finish(row, JobState.CANCELLED, self._clock.now())
                return True
            if row.state is JobState.RUNNING:
                row.cancel_requested = True
                return True
            return False

    async def get(self, job_id: str) -> JobRecord | None:
        with self._lock:
            row = self._rows.get(job_id)
            return None if row is None else self._record(row)

    async def promote_scheduled(self, now: datetime) -> int:
        with self._lock:
            self._reclaim(now)
            promoted = 0
            scheduled = self._heaps.scheduled
            while scheduled and scheduled[0][0] <= now:
                _, _, version, job_id = heapq.heappop(scheduled)
                row = self._rows.get(job_id)
                if row is None or row.version != version or row.state is not JobState.SCHEDULED:
                    continue
                self._enqueue_ready(row)
                promoted += 1
            return promoted

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        with self._lock:
            found: list[JobRecord] = []
            for job_id in reversed(self._dead):
                if len(found) >= limit:
                    break
                row = self._rows[job_id]
                if name is None or row.env.name == name:
                    found.append(self._record(row))
            return found

    async def purge_dead(self) -> int:
        """Remove all dead-letter records and return the number removed."""
        with self._lock:
            ids = tuple(self._dead)
            for job_id in ids:
                self._dead.pop(job_id, None)
                self._rows.pop(job_id, None)
            return len(ids)

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        with self._lock:
            requeued = 0
            for job_id in dict.fromkeys(job_ids):
                row = self._rows.get(job_id)
                if row is None or row.state is not JobState.DEAD:
                    continue
                self._dead.pop(job_id, None)
                row.attempt = 0
                row.finished_at = None
                row.run_at = None
                self._enqueue_ready(row)
                requeued += 1
            return requeued

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        with self._lock:
            counts: dict[str, dict[str, int]] = {}
            for row in self._rows.values():
                if queue is not None and row.env.queue != queue:
                    continue
                per_state = counts.setdefault(row.env.queue, {state.value: 0 for state in JobState})
                per_state[row.state.value] += 1
            return counts

    def peek(self, state: JobState | None = None) -> list[JobRecord]:
        """A synchronous snapshot of the stored jobs in enqueue order, optionally only those in ``state``.

        For tests and tooling (``await backend.get(...)`` is the protocol way); it never
        mutates anything and does not reclaim expired leases.
        """
        with self._lock:
            rows = sorted(self._rows.values(), key=lambda row: row.seq)
            return [self._record(row) for row in rows if state is None or row.state is state]

    def __repr__(self) -> str:
        return f"<MemoryJobBackend {len(self._rows)} job(s)>"

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        with self._lock:
            now = self._clock.now()
            if ttl <= 0 or (self._scheduler_lease and self._scheduler_lease[1] > now):
                return False
            self._scheduler_lease = (token, now + timedelta(seconds=ttl))
            return True

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        with self._lock:
            now = self._clock.now()
            if (
                ttl <= 0
                or not self._scheduler_lease
                or self._scheduler_lease[0] != token
                or self._scheduler_lease[1] <= now
            ):
                return False
            self._scheduler_lease = (token, now + timedelta(seconds=ttl))
            return True

    async def release_scheduler_lease(self, token: str) -> bool:
        with self._lock:
            if not self._scheduler_lease or self._scheduler_lease[0] != token:
                return False
            self._scheduler_lease = None
            return True

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        with self._lock:
            return self._schedule_cursors.get(schedule_id)

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None:
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        with self._lock:
            self._schedule_cursors[schedule_id] = occurrence

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        instant = occurrence.astimezone(UTC)
        with self._lock:
            lease = self._scheduler_lease
            if lease is None or lease[0] != token or lease[1] <= self._clock.now():
                return False
            self._schedule_cursors[schedule_id] = max(
                instant, self._schedule_cursors.get(schedule_id, instant)
            )
            return True

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        instant = occurrence.astimezone(UTC)
        with self._lock:
            lease = self._scheduler_lease
            if lease is None or lease[0] != token or lease[1] <= self._clock.now():
                return False
            key = (schedule_id, instant)
            if key in self._schedule_occurrences:
                return True
            if instant <= self._schedule_cursors.get(
                schedule_id, instant - timedelta(microseconds=1)
            ):
                return True
            if envelope.id in self._rows:
                self._schedule_occurrences[key] = envelope.id
            else:
                self._seq += 1
                row = _Row(
                    env=envelope, seq=self._seq, state=JobState.QUEUED, run_at=envelope.run_at
                )
                self._rows[envelope.id] = row
                if envelope.run_at is not None and envelope.run_at > self._clock.now():
                    self._enqueue_scheduled(row, envelope.run_at)
                else:
                    self._enqueue_ready(row)
                self._schedule_occurrences[key] = envelope.id
            self._schedule_cursors[schedule_id] = max(
                instant, self._schedule_cursors.get(schedule_id, instant)
            )
            return True
