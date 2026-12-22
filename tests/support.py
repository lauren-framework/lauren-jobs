"""Shared job types, handlers and app builders for the test-suite."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal

from lauren import LaurenApp, LaurenFactory, Scope, injectable, module
from lauren.scheduling import ManualClock

from lauren_jobs import (
    Backoff,
    DiscardJob,
    JobContext,
    JobsModule,
    RetryJob,
    job,
    on_job,
)
from lauren_jobs.testing import JobsTester


@injectable(scope=Scope.SINGLETON)
class Recorder:
    """Collects what handlers saw; a singleton so tests can inspect it."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.events: list[Any] = []
        self.gate = asyncio.Event()
        self.started = asyncio.Event()
        self.cancel_seen: list[bool] = []


@job(name="tests.greet", queue="emails", max_attempts=3, backoff=Backoff.fixed(10.0))
@dataclass(frozen=True)
class Greet:
    who: str


@job(name="tests.flaky", max_attempts=4, backoff=Backoff.fixed(5.0))
@dataclass(frozen=True)
class Flaky:
    fail_times: int = 2


@job(name="tests.discard", max_attempts=5)
@dataclass(frozen=True)
class Discarded:
    reason: str = "gone"


@job(name="tests.retry-later", max_attempts=3, backoff=Backoff.fixed(1.0))
@dataclass(frozen=True)
class RetryLater:
    after: float = 120.0


@job(name="tests.slow", max_attempts=2, timeout=5.0, backoff=Backoff.fixed(1.0))
@dataclass(frozen=True)
class Slow:
    pass


@job(name="tests.blocking", max_attempts=1)
@dataclass(frozen=True)
class Blocking:
    """Waits on ``Recorder.gate`` (tests control when it finishes)."""


@job(name="tests.sync", max_attempts=2)
@dataclass(frozen=True)
class SyncJob:
    value: int


@job(name="tests.boom", max_attempts=2, backoff=Backoff.fixed(1.0))
@dataclass(frozen=True)
class Boom:
    pass


@job(name="tests.no-retry", max_attempts=5, retry_on=(ValueError,), discard_on=(KeyError,))
@dataclass(frozen=True)
class Picky:
    kind: str


@job(name="tests.defiant", max_attempts=3)
@dataclass(frozen=True)
class Defiant:
    """Waits for the gate, then fails: used to race a cancel against a failing job."""


@job(name="tests.self-cancel", max_attempts=1)
@dataclass(frozen=True)
class SelfCancel:
    pass


@job(name="tests.beater", max_attempts=1)
@dataclass(frozen=True)
class Beater:
    pass


@injectable(scope=Scope.REQUEST)
class UnitOfWork:
    """A request-scoped provider: a fresh instance (and teardown) per job."""

    created = 0
    closed = 0

    def __init__(self) -> None:
        type(self).created += 1
        self.ident = type(self).created

    async def aclose(self) -> None:
        type(self).closed += 1


@injectable()
class Handlers:
    def __init__(self, rec: Recorder) -> None:
        self.rec = rec

    @on_job(Greet)
    async def greet(self, payload: Greet, ctx: JobContext) -> None:
        self.rec.calls.append((payload.who, ctx.attempt))

    @on_job(Flaky)
    async def flaky(self, payload: Flaky, ctx: JobContext) -> None:
        self.rec.calls.append(("flaky", ctx.attempt))
        if ctx.attempt <= payload.fail_times:
            raise RuntimeError(f"attempt {ctx.attempt} failed")

    @on_job(Discarded)
    async def discard(self, payload: Discarded) -> None:
        raise DiscardJob(payload.reason)

    @on_job(RetryLater)
    async def retry_later(self, payload: RetryLater, ctx: JobContext) -> None:
        self.rec.calls.append(("retry-later", ctx.attempt))
        if ctx.attempt == 1:
            raise RetryJob("not yet", after=payload.after)

    @on_job(Slow)
    async def slow(self, payload: Slow, ctx: JobContext) -> None:
        self.rec.calls.append(("slow", ctx.attempt))
        self.rec.started.set()
        try:
            await asyncio.Event().wait()
        finally:
            self.rec.cancel_seen.append(ctx.cancelled)

    @on_job(Blocking)
    async def blocking(self, payload: Blocking, ctx: JobContext) -> None:
        self.rec.started.set()
        try:
            await self.rec.gate.wait()
        finally:
            self.rec.cancel_seen.append(ctx.cancelled)
        self.rec.calls.append(("blocking", ctx.attempt))

    @on_job(SyncJob)
    def sync(self, payload: SyncJob) -> None:
        self.rec.calls.append((f"sync:{payload.value}", 1))

    @on_job(Boom)
    async def boom(self, payload: Boom) -> None:
        raise ValueError("kaboom")

    @on_job(Defiant)
    async def defiant(self, payload: Defiant) -> None:
        self.rec.started.set()
        await self.rec.gate.wait()
        raise RuntimeError("defiant")

    @on_job(SelfCancel)
    async def self_cancel(self, payload: SelfCancel) -> None:
        raise asyncio.CancelledError

    @on_job(Beater)
    async def beater(self, payload: Beater, ctx: JobContext) -> None:
        self.rec.started.set()
        await self.rec.gate.wait()
        await ctx.heartbeat()
        self.rec.cancel_seen.append(ctx.cancelled)

    @on_job(Picky)
    async def picky(self, payload: Picky) -> None:
        raise {"value": ValueError, "key": KeyError, "other": RuntimeError}[payload.kind]("x")


ALL_JOBS = (
    Greet,
    Flaky,
    Discarded,
    RetryLater,
    Slow,
    Blocking,
    SyncJob,
    Boom,
    Picky,
    Defiant,
    SelfCancel,
    Beater,
)


def build_module(
    *jobs: type,
    mode: Literal["collect", "immediate"] = "collect",
    clock: ManualClock | None = None,
    **kw: Any,
) -> type:
    """An app module with ``JobsModule.for_testing`` and the standard handlers."""

    @module(
        imports=[JobsModule.for_testing(jobs=jobs or ALL_JOBS, mode=mode, clock=clock, **kw)],  # type: ignore[arg-type]
        providers=[Handlers, Recorder, UnitOfWork],
    )
    class SupportApp:
        pass

    return SupportApp


@asynccontextmanager
async def started(module_cls: type) -> AsyncGenerator[LaurenApp, None]:
    app = LaurenFactory.create(module_cls)
    await app.startup()
    try:
        yield app
    finally:
        await app.shutdown()


async def get_jobs(app: LaurenApp) -> JobsTester:
    return await app.container.resolve(JobsTester)
