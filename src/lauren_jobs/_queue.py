"""``JobQueue``: the injectable service application code enqueues through (public via ``lauren_jobs``)."""

from __future__ import annotations

import asyncio
import dataclasses
import math
import uuid
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from lauren import Scope, injectable

from ._codec import encode_payload, payload_kind
from ._runtime import JobsRuntime
from ._signals import JobCancelled, JobEnqueued
from ._types import JobEnvelope, JobRecord, JobRef, JobState


def _delay_seconds(delay: timedelta | float | int) -> float:
    if isinstance(delay, timedelta):
        seconds = delay.total_seconds()
    elif isinstance(delay, (int, float)) and not isinstance(delay, bool):
        seconds = float(delay)
    else:
        raise TypeError(f"delay= must be a timedelta or a number of seconds, got {delay!r}")
    if seconds < 0 or math.isnan(seconds) or math.isinf(seconds):
        raise ValueError(f"delay= must be a finite duration >= 0, got {delay!r}")
    return seconds


@injectable(scope=Scope.SINGLETON)
class JobQueue:
    """Enqueue, inspect and cancel jobs.

    Inject it wherever you need to defer work::

        @controller("/users")
        class UserController:
            def __init__(self, queue: JobQueue) -> None:
                self._queue = queue

            @post("/")
            async def create(self, body: Json[CreateUser]) -> UserOut:
                user = await self._users.create(body)
                ref = await self._queue.enqueue(
                    SendWelcomeEmail(user.id), delay=timedelta(seconds=30)
                )
                return UserOut.of(user, welcome_job_id=ref.id)

    Delivery is **at-least-once**: a job may run more than once (a worker that
    crashed mid-job, a lease that expired), so handlers must be idempotent.
    """

    def __init__(self, runtime: JobsRuntime) -> None:
        self._rt = runtime

    async def enqueue(
        self,
        payload: Any,
        *,
        job: type | None = None,
        delay: timedelta | float | None = None,
        run_at: datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
        unique_key: str | None = None,
        request_id: str | None = None,
        traceparent: str | None = None,
    ) -> JobRef:
        """Store one job and return its :class:`~lauren_jobs.JobRef`.

        ``type(payload)`` selects the job; pass ``job=`` for payload types whose
        instances do not identify their class (a ``TypedDict`` value is a plain
        ``dict``). ``delay`` (a ``timedelta`` or seconds) and ``run_at`` (an
        aware datetime) are mutually exclusive and make the job ``scheduled``
        until then. ``priority`` and ``queue`` override the ``@job`` defaults.
        ``unique_key`` overrides the key produced by ``@job(unique=...)``. When
        the job has no ``Unique`` policy this argument is recorded but not used
        for deduplication.
        ``request_id`` / ``traceparent`` default to those of the request being
        served (see :class:`~lauren_jobs.LaurenRequestContextAdapter`).

        Raises ``TypeError`` for a payload whose type is not a registered job,
        and ``ValueError`` for bad ``delay`` / ``run_at`` values.
        """
        (ref,) = await self.enqueue_many(
            [payload],
            job=job,
            delay=delay,
            run_at=run_at,
            priority=priority,
            queue=queue,
            unique_keys=None if unique_key is None else [unique_key],
            request_id=request_id,
            traceparent=traceparent,
        )
        return ref

    async def enqueue_many(
        self,
        payloads: Iterable[Any],
        *,
        job: type | None = None,
        delay: timedelta | float | None = None,
        run_at: datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
        unique_keys: list[str] | None = None,
        request_id: str | None = None,
        traceparent: str | None = None,
    ) -> list[JobRef]:
        """Store several jobs in one backend call; same options as :meth:`enqueue` for all of them."""
        rt = self._rt
        items = list(payloads)
        if unique_keys is not None and len(unique_keys) != len(items):
            raise ValueError("unique_keys must have one entry per payload")
        if delay is not None and run_at is not None:
            raise ValueError("pass delay= or run_at=, not both")
        if run_at is not None and (run_at.tzinfo is None or run_at.utcoffset() is None):
            raise ValueError("run_at= must be a timezone-aware datetime")
        if priority is not None and (isinstance(priority, bool) or not isinstance(priority, int)):
            raise TypeError(f"priority= must be an integer, got {priority!r}")
        if queue is not None and (
            not isinstance(queue, str) or not queue or any(ch.isspace() for ch in queue)
        ):
            raise ValueError(f"queue= must be a non-empty name without whitespace, got {queue!r}")
        now = rt.clock.now()
        due: datetime | None = None
        if delay is not None:
            due = now + timedelta(seconds=_delay_seconds(delay))
        elif run_at is not None:
            due = run_at.astimezone(UTC)
        captured = rt.adapter.capture()
        envelopes: list[JobEnvelope] = []
        for index, payload in enumerate(items):
            cls = self._job_type(payload, job)
            meta = rt.registry.meta_for(cls)
            key = None if unique_keys is None else unique_keys[index]
            if key is None and meta.unique is not None:
                key = meta.unique.key(payload)
            if key is not None and not isinstance(key, str):
                raise TypeError("unique key must be a string")
            envelopes.append(
                JobEnvelope(
                    id=uuid.uuid4().hex,
                    name=meta.name,
                    queue=queue or rt.registry.queue_for(cls),
                    payload=encode_payload(payload),
                    payload_version=meta.version,
                    max_concurrency=meta.max_concurrency,
                    enqueued_at=now,
                    max_attempts=meta.max_attempts,
                    priority=meta.priority if priority is None else priority,
                    run_at=due,
                    unique_key=key,
                    unique_ttl=None if meta.unique is None else meta.unique.ttl.total_seconds(),
                    unique_on_conflict="ignore" if meta.unique is None else meta.unique.on_conflict,
                    request_id=request_id if request_id is not None else captured.request_id,
                    traceparent=traceparent
                    if traceparent is not None
                    # A real tracer's current span beats the inbound header lauren parsed.
                    else (rt.telemetry.capture_traceparent() or captured.traceparent),
                    lease=meta.lease,
                )
            )
        if not envelopes:
            return []
        if any(env.unique_key is not None and env.unique_ttl is not None for env in envelopes):
            resolved_ids = await rt.backend.push_unique(envelopes)
        else:
            await rt.backend.push(envelopes)
            resolved_ids = [env.id for env in envelopes]
        refs: list[JobRef] = []
        for env, resolved_id in zip(envelopes, resolved_ids, strict=True):
            if resolved_id != env.id:
                existing = await rt.backend.get(resolved_id)
                refs.append(
                    JobRef(
                        id=resolved_id,
                        name=env.name if existing is None else existing.name,
                        queue=env.queue if existing is None else existing.queue,
                        state=(
                            JobState.SCHEDULED
                            if existing is None and env.run_at is not None and env.run_at > now
                            else JobState.QUEUED
                            if existing is None
                            else existing.state
                        ),
                    )
                )
                continue
            state = (
                JobState.SCHEDULED
                if env.run_at is not None and env.run_at > now
                else JobState.QUEUED
            )
            refs.append(JobRef(id=env.id, name=env.name, queue=env.queue, state=state))
            await rt.emit(
                JobEnqueued(
                    job_id=env.id,
                    name=env.name,
                    queue=env.queue,
                    request_id=env.request_id,
                    traceparent=env.traceparent,
                    run_at=env.run_at,
                )
            )
        rt.wake()
        await rt.run_inline_if_immediate()
        return refs

    def _job_type(self, payload: Any, job: type | None) -> type:
        if job is not None:
            kind = payload_kind(job)
            ok = isinstance(payload, Mapping) if kind == "typeddict" else isinstance(payload, job)
            if not ok:
                raise TypeError(f"payload {payload!r} is not a {job.__qualname__}")
            return job
        cls = type(payload)
        if cls is dict:
            raise TypeError(
                "a plain dict does not identify a job type: pass job=<TypedDict class> "
                "(TypedDict payloads are dicts at run time)"
            )
        return cls

    async def get(self, job_id: str) -> JobRecord | None:
        """The job's current record (state, attempts, last error, decoded payload), or ``None``."""
        record = await self._rt.backend.get(job_id)
        if record is None:
            return None
        decoded: Any = None
        table = self._rt._table
        binding = table.get(record.name) if table is not None else None
        if binding is not None:
            try:
                decoded = binding.decode(record.payload_json, record.payload_version)
            except Exception:
                decoded = (
                    None  # an undecodable payload is visible through payload_json and last_error
                )
        return dataclasses.replace(record, payload=decoded)

    async def cancel(self, job_id: str) -> bool:
        """Cancel a ``scheduled`` / ``queued`` job; ask a ``running`` one to stop (``ctx.cancelled``).

        ``False`` when the job is unknown or already finished.
        """
        rt = self._rt
        if not await rt.backend.cancel(job_id):
            return False
        record = await rt.backend.get(job_id)
        if record is not None and record.state is JobState.CANCELLED:
            await rt.emit(
                JobCancelled(
                    job_id=record.id,
                    name=record.name,
                    queue=record.queue,
                    request_id=record.request_id,
                    traceparent=record.traceparent,
                    attempt=record.attempt,
                )
            )
        return True

    async def wait(self, ref_or_id: JobRef | str, timeout: float | None = None) -> JobRecord:
        """Wait until a job reaches a terminal state; raise ``TimeoutError`` on timeout.

        ``timeout`` is seconds (``None`` waits indefinitely).
        """
        job_id = ref_or_id.id if isinstance(ref_or_id, JobRef) else ref_or_id
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout < 0
        ):
            raise ValueError("timeout must be a finite number >= 0 or None")
        initial = await self.get(job_id)
        if initial is None:
            raise LookupError(f"unknown job {job_id!r}")
        if initial.state.terminal:
            return initial

        async def poll() -> JobRecord:
            pause = 0.01
            while True:
                record = await self.get(job_id)
                if record is None:
                    raise LookupError(f"unknown job {job_id!r}")
                if record.state.terminal:
                    return record
                await asyncio.sleep(pause)
                pause = min(pause * 1.5, 0.5)  # do not hammer a remote backend for a long job

        if timeout is None:
            return await poll()
        try:
            return await asyncio.wait_for(poll(), timeout)
        except TimeoutError as exc:
            raise TimeoutError(f"job {job_id!r} did not finish within {timeout:g}s") from exc
