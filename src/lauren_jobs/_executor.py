"""Running one job: decode, resolve its handler in a fresh DI scope, time-box it, report (private).

``JobExecutor.execute`` is the only place a handler is invoked, whether a
long-running worker, ``jobs.drain()`` in tests or the inline backend asks for
it. It dispatches through the precompiled ``name -> JobBinding`` table: no
reflection per job.
"""

from __future__ import annotations

import asyncio
import enum
import functools
import traceback
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from typing import Any, TypeVar

import anyio
import anyio.to_thread

from ._adapter import RequestMeta
from ._context import JobContext
from ._errors import DiscardJob, JobTimeoutError, RetryJob
from ._handlers import JobBinding
from ._host import ExecutorHost
from ._signals import JobCancelled, JobDead, JobFailed, JobStarted, JobSucceeded
from ._types import HeartbeatResult, JobEnvelope, JobError, JobErrorCode, JobState

_MESSAGE_LIMIT = 1000
_TRACEBACK_LIMIT = 4000
#: Pauses (wall-clock seconds) between tries to report an outcome the backend did not accept.
_REPORT_RETRIES = (0.1, 0.5, 1.0)
_T = TypeVar("_T")


class Outcome(enum.Enum):
    """What happened to one execution, as the executor reports it."""

    SUCCEEDED = "succeeded"
    RETRY = "retry"
    DEAD = "dead"
    CANCELLED = "cancelled"
    LOST = "lost"


def _qualname(exc: BaseException) -> str:
    cls = type(exc)
    return (
        f"{cls.__module__}.{cls.__qualname__}" if cls.__module__ != "builtins" else cls.__qualname__
    )


def _traceback(exc: BaseException) -> str:
    text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    return text[-_TRACEBACK_LIMIT:]


class JobExecutor:
    """Executes leased envelopes against the runtime's table, backend and DI scopes."""

    def __init__(self, runtime: ExecutorHost) -> None:
        self._rt = runtime
        self._running: dict[str, JobContext] = {}

    # -- heartbeat feedback ----------------------------------------------

    def apply_heartbeat(self, result: HeartbeatResult) -> None:
        """Flag running jobs whose cancellation was requested or whose lease was lost."""
        for job_id in result.cancel_requested | result.lost:
            ctx = self._running.get(job_id)
            if ctx is not None:
                ctx._mark_cancelled()

    # -- the one entry point ---------------------------------------------

    async def execute(
        self,
        env: JobEnvelope,
        *,
        worker_id: str,
        lease: float,
        limiter: anyio.CapacityLimiter | None = None,
    ) -> Outcome:
        """Run ``env`` (already leased to ``worker_id``) and report the result to the backend."""
        rt = self._rt
        binding = rt.table.get(env.name)
        if binding is None:
            return await self._reject(
                env,
                worker_id,
                JobErrorCode.UNKNOWN_JOB,
                "UnknownJob",
                f"no handler is registered for job {env.name!r} (is this worker running an older release?)",
                reason="unknown_job",
            )
        try:
            payload = binding.decode(env.payload, env.payload_version)
        except Exception as exc:
            return await self._reject(
                env,
                worker_id,
                JobErrorCode.PAYLOAD_INVALID,
                _qualname(exc),
                str(exc)[:_MESSAGE_LIMIT],
                reason="payload_invalid",
            )

        async def beat() -> None:
            self.apply_heartbeat(
                await rt.backend.heartbeat([env.id], lease=lease, worker_id=worker_id)
            )

        ctx = JobContext(
            job_id=env.id,
            name=env.name,
            queue=env.queue,
            attempt=env.attempt,
            max_attempts=env.max_attempts,
            enqueued_at=env.enqueued_at,
            request_id=env.request_id,
            traceparent=env.traceparent,
            heartbeat=beat,
        )
        superseded = self._running.get(env.id)
        if superseded is not None:  # this worker lost the lease and won the job back
            superseded._mark_cancelled()
        self._running[env.id] = ctx
        started = rt.clock.monotonic()
        await rt.emit(
            JobStarted(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
                max_attempts=env.max_attempts,
            )
        )
        try:
            with rt.telemetry.job_span(
                "lauren_jobs.execute",
                {
                    "messaging.system": "lauren_jobs",
                    "messaging.destination.name": env.queue,
                    "job.id": env.id,
                    "job.name": env.name,
                    "job.attempt": env.attempt,
                    "job.max_attempts": env.max_attempts,
                    "worker.id": worker_id,
                },
                env.traceparent,
            ):
                await self._invoke(binding, payload, ctx, env, limiter)
        except Exception as exc:
            return await self._failed(binding, env, worker_id, exc, rt.clock.monotonic() - started)
        finally:
            if self._running.get(env.id) is ctx:  # a newer attempt may have taken the slot
                del self._running[env.id]
        return await self._succeeded(env, worker_id, rt.clock.monotonic() - started)

    # -- invoking the handler --------------------------------------------

    async def _invoke(
        self,
        binding: JobBinding,
        payload: Any,
        ctx: JobContext,
        env: JobEnvelope,
        limiter: anyio.CapacityLimiter | None,
    ) -> None:
        rt = self._rt
        async with rt.scope_factory(f"job:{binding.name}") as scope:
            handler = await scope.resolve(binding.token)
            method = getattr(handler, binding.method_name)
            args = (payload, ctx) if binding.wants_ctx else (payload,)
            meta = RequestMeta(env.request_id, env.traceparent, env.name, binding.handler_label)
            with rt.adapter.activate(meta):
                await self._run(binding, method, args, ctx, limiter)

    async def _run(
        self,
        binding: JobBinding,
        method: Any,
        args: tuple[Any, ...],
        ctx: JobContext,
        limiter: anyio.CapacityLimiter | None,
    ) -> None:
        """Call the handler as its own task so a timeout (on the job clock) can cancel it."""
        if binding.is_async:
            call = method(*args)
        else:
            call = anyio.to_thread.run_sync(
                functools.partial(method, *args), abandon_on_cancel=True, limiter=limiter
            )
        task: asyncio.Future[Any] = asyncio.ensure_future(call)
        timeout = binding.meta.timeout
        timer: asyncio.Future[None] | None = None
        waiting: set[asyncio.Future[Any]] = {task}
        if timeout is not None:
            timer = asyncio.ensure_future(self._rt.clock.sleep(timeout))
            waiting.add(timer)
        try:
            await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            # the worker is shutting down: take the handler down with us
            ctx._mark_cancelled()
            await self._stop(task, timer)
            raise
        if task.done():
            if timer is not None:
                timer.cancel()
            if task.cancelled():
                raise RuntimeError("the job handler was cancelled from inside")
            task.result()  # raises the handler's own exception
            return
        ctx._mark_cancelled()
        await self._stop(task, timer)
        assert timeout is not None
        raise JobTimeoutError(timeout)

    @staticmethod
    async def _stop(task: asyncio.Future[Any], timer: asyncio.Future[None] | None) -> None:
        if timer is not None:
            timer.cancel()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    # -- reporting -------------------------------------------------------

    @staticmethod
    async def _report(call: Callable[[], Awaitable[_T]]) -> _T:
        """Report an outcome, riding out a short backend outage.

        The lease is still being renewed, so trying again is cheaper than running
        a job that already finished a second time.
        """
        for delay in _REPORT_RETRIES:
            try:
                return await call()
            except Exception:
                await asyncio.sleep(delay)
        return await call()

    async def _succeeded(self, env: JobEnvelope, worker_id: str, duration: float) -> Outcome:
        rt = self._rt
        try:
            ok = await self._report(
                lambda: rt.backend.complete(env.id, worker_id=worker_id, attempt=env.attempt)
            )
        except Exception:
            await self._report_failed(env, "complete")
            return Outcome.LOST
        if not ok:
            rt.log_warn(
                f"job {env.name} {env.id}: finished but its lease was lost; it may run again",
                job_id=env.id,
            )
            return Outcome.LOST
        await rt.emit(
            JobSucceeded(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
                duration_s=duration,
            )
        )
        return Outcome.SUCCEEDED

    async def _failed(
        self, binding: JobBinding, env: JobEnvelope, worker_id: str, exc: Exception, duration: float
    ) -> Outcome:
        rt = self._rt
        meta = binding.meta
        retryable = False
        override: float | None = None
        reason = "not_retryable"
        if isinstance(exc, DiscardJob):
            code, reason = JobErrorCode.DISCARDED, "discarded"
        elif isinstance(exc, RetryJob):
            code, retryable, override = JobErrorCode.RETRY_REQUESTED, True, exc.after
        elif isinstance(exc, JobTimeoutError):
            code = JobErrorCode.TIMEOUT
            retryable = not meta.discard_on or not isinstance(exc, meta.discard_on)
        elif meta.discard_on and isinstance(exc, meta.discard_on):
            code, reason = JobErrorCode.EXCEPTION, "discarded"
        else:
            code = JobErrorCode.EXCEPTION
            retryable = isinstance(exc, meta.retry_on)
        now = rt.clock.now()
        error = JobError(
            code=code,
            type=_qualname(exc),
            message=(exc.message if isinstance(exc, RetryJob) else str(exc))[:_MESSAGE_LIMIT],
            traceback=_traceback(exc),
            at=now,
        )
        retry_at: datetime | None = None
        if retryable and env.attempt < env.max_attempts:
            delay = override if override is not None else meta.backoff.delay(env.attempt, rt.rng)
            retry_at = now + timedelta(seconds=delay)
        elif retryable:
            reason = "exhausted"
        try:
            state = await self._report(
                lambda: rt.backend.fail(
                    env.id, worker_id=worker_id, attempt=env.attempt, error=error, retry_at=retry_at
                )
            )
        except Exception:
            await self._report_failed(env, "fail")
            return Outcome.LOST
        if state is None:
            rt.log_warn(
                f"job {env.name} {env.id}: failed but its lease was lost; it may run again",
                job_id=env.id,
            )
            return Outcome.LOST
        if state is JobState.CANCELLED:
            await self._emit_cancelled(env)
            return Outcome.CANCELLED
        await rt.emit(
            JobFailed(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
                max_attempts=env.max_attempts,
                will_retry=retry_at is not None,
                retry_at=retry_at,
                error=error,
                duration_s=duration,
            )
        )
        if retry_at is not None:
            return Outcome.RETRY
        rt.log_error(
            f"job {env.name} {env.id} is dead after attempt {env.attempt}/{env.max_attempts} "
            f"({reason}): {error.type}: {error.message}",
            job_id=env.id,
        )
        await self._emit_dead(env, reason, error)
        return Outcome.DEAD

    async def _reject(
        self,
        env: JobEnvelope,
        worker_id: str,
        code: str,
        type_name: str,
        message: str,
        *,
        reason: str,
    ) -> Outcome:
        """Dead-letter a job that can never run (undecodable payload, unknown name)."""
        rt = self._rt
        error = JobError(code=code, type=type_name, message=message, at=rt.clock.now())
        try:
            state = await rt.backend.fail(
                env.id, worker_id=worker_id, attempt=env.attempt, error=error, retry_at=None
            )
        except Exception:
            await self._report_failed(env, "fail")
            return Outcome.LOST
        if state is None:
            return Outcome.LOST
        if state is JobState.CANCELLED:  # pragma: no cover - cancel raced a job that cannot run
            await self._emit_cancelled(env)
            return Outcome.CANCELLED
        rt.log_error(f"job {env.name} {env.id} is dead ({reason}): {message}", job_id=env.id)
        await rt.emit(
            JobFailed(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
                max_attempts=env.max_attempts,
                will_retry=False,
                error=error,
            )
        )
        await self._emit_dead(env, reason, error)
        return Outcome.DEAD

    async def _emit_dead(self, env: JobEnvelope, reason: str, error: JobError) -> None:
        await self._rt.emit(
            JobDead(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
                reason=reason,
                error=error,
            )
        )

    async def _emit_cancelled(self, env: JobEnvelope) -> None:
        await self._rt.emit(
            JobCancelled(
                job_id=env.id,
                name=env.name,
                queue=env.queue,
                request_id=env.request_id,
                traceparent=env.traceparent,
                attempt=env.attempt,
            )
        )

    async def _report_failed(self, env: JobEnvelope, call: str) -> None:
        self._rt.log_error(
            f"job {env.name} {env.id}: the backend rejected {call}(); the lease will expire and the job "
            "will be redelivered",
            job_id=env.id,
        )
