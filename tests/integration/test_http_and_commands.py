"""HTTP enqueue through a controller, and the ``jobs:*`` commands."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

import pytest
from lauren import LaurenFactory, controller, injectable, module, post
from lauren.testing import AsyncTestClient

from lauren_jobs import (
    JobQueue,
    JobsModule,
    JobsRuntime,
    JobState,
    MemoryJobBackend,
    RequestMeta,
)
from lauren_jobs._module import JobsAdminModule
from lauren_jobs.testing import JobsTester
from tests.support import (
    ALL_JOBS,
    Flaky,
    Greet,
    Handlers,
    Recorder,
    build_module,
    get_jobs,
    started,
)


@dataclass
class _Signup:
    name: str


@controller("/users")
class UserController:
    def __init__(self, queue: JobQueue) -> None:
        self._queue = queue

    @cast(Any, post("/"))
    async def create(self, body: _Signup) -> dict[str, str]:
        ref = await self._queue.enqueue(
            Greet(body.name), request_id="req-123", traceparent="00-aa-bb-01"
        )
        return {"job_id": ref.id, "state": ref.state.value}


def _http_module() -> type:
    @module(
        imports=[JobsModule.for_testing(jobs=ALL_JOBS)],
        providers=[Handlers, Recorder],
        controllers=[UserController],
    )
    class HttpApp:
        pass

    return HttpApp


async def test_http_handler_enqueues_and_drain_runs_it_with_correlation_ids() -> None:
    app = LaurenFactory.create(_http_module())
    async with AsyncTestClient(app) as client:
        jobs = await app.container.resolve(JobsTester)
        rec = await app.container.resolve(Recorder)
        response = await client.post("/users/", json={"name": "Ada"})
        assert response.status_code == 201 or response.status_code == 200
        body = response.json()
        assert body["state"] == "queued"
        assert [type(j.payload) for j in jobs.enqueued] == [Greet]
        (item,) = jobs.enqueued
        assert (item.request_id, item.traceparent) == ("req-123", "00-aa-bb-01")
        assert rec.calls == []
        await jobs.drain()
        assert rec.calls == [("Ada", 1)]
        record = await jobs.get(body["job_id"])
        assert record is not None and record.state is JobState.SUCCEEDED
        assert record.request_id == "req-123"


async def test_request_context_adapter_captures_and_activates() -> None:
    import contextlib
    import contextvars

    current: contextvars.ContextVar[RequestMeta] = contextvars.ContextVar("cur")
    activated: list[RequestMeta] = []

    class Adapter:
        def capture(self) -> RequestMeta:
            return current.get(RequestMeta())

        @contextlib.contextmanager
        def activate(self, meta: RequestMeta):  # type: ignore[no-untyped-def]
            token = current.set(meta)
            activated.append(meta)
            try:
                yield
            finally:
                current.reset(token)

    @module(
        imports=[JobsModule.for_root(jobs=ALL_JOBS, request_context=Adapter())],
        providers=[Handlers, Recorder],
    )
    class AdapterApp:
        pass

    async with started(AdapterApp) as app:
        queue = await app.container.resolve(JobQueue)
        rt = await app.container.resolve(JobsRuntime)
        token = current.set(RequestMeta("rid-9", "00-tp-01"))
        try:
            ref = await queue.enqueue(Greet("x"))
        finally:
            current.reset(token)
        record = await queue.get(ref.id)
        assert record is not None and (record.request_id, record.traceparent) == (
            "rid-9",
            "00-tp-01",
        )
        await rt.drain()
        # activate() also learns which job and handler it wraps
        assert activated == [RequestMeta("rid-9", "00-tp-01", "tests.greet", "Handlers.greet")]
        assert current.get(RequestMeta()) == RequestMeta()  # restored after the job


async def test_jobs_commands_status_dead_retry_cancel() -> None:
    app = LaurenFactory.create(build_module())
    ctx = app.context()
    async with ctx:
        jobs = await app.container.resolve(JobsTester)
        queue = await app.container.resolve(JobQueue)
        ok = await queue.enqueue(Greet("ok"))
        dead = await queue.enqueue(Flaky(fail_times=99))
        waiting = await queue.enqueue(Greet("later"), delay=3600)

        status = await ctx.run_command("jobs:status")
        assert status.exit_code == 0
        assert (
            "emails: scheduled=1  queued=1" in status.stdout
            and "default: queued=1" in status.stdout
        )
        only = await ctx.run_command("jobs:status", "--queue", "default")
        assert "emails" not in only.stdout

        assert (await ctx.run_command("jobs:cancel", waiting.id)).exit_code == 0
        await jobs.drain()
        await jobs.fast_forward()
        listing = await ctx.run_command("jobs:dead")
        assert dead.id in listing.stdout and "tests.flaky" in listing.stdout
        none = await ctx.run_command("jobs:dead", "--name", "tests.greet")
        assert "no dead jobs" in none.stdout

        missing = await ctx.run_command("jobs:cancel", "nope")
        assert missing.exit_code == 1 and "unknown or already finished" in missing.stderr

        retried = await ctx.run_command("jobs:retry-dead", "--id", dead.id)
        assert "requeued 1" in retried.stdout
        record = await queue.get(dead.id)
        assert record is not None and record.state is JobState.QUEUED
        await jobs.fast_forward()
        by_name = await ctx.run_command("jobs:retry-dead", "--name", "tests.flaky")
        assert "requeued 1" in by_name.stdout
        await jobs.fast_forward()  # dies again
        declined = await ctx.run_command("jobs:retry-dead")
        assert declined.exit_code == 1  # confirmation required (non-interactive: declined)
        everything = await ctx.run_command("jobs:retry-dead", "--yes")
        assert everything.exit_code == 0 and "requeued 1" in everything.stdout
        assert (await queue.get(ok.id)).state is JobState.SUCCEEDED  # type: ignore[union-attr]


async def test_jobs_status_on_an_empty_queue() -> None:
    app = LaurenFactory.create(build_module())
    async with app.context() as ctx:
        result = await ctx.run_command("jobs:status")
        assert result.exit_code == 0 and "no jobs" in result.stdout
        dead = await ctx.run_command("jobs:dead")
        assert "no dead jobs" in dead.stdout


async def test_jobs_work_command_runs_until_empty_and_rejects_inline_backends() -> None:
    from lauren.scheduling import ManualClock

    clock = ManualClock()

    @module(
        imports=[
            JobsModule.for_root(backend=MemoryJobBackend(clock=clock), jobs=ALL_JOBS, clock=clock)
        ],
        providers=[Handlers, Recorder],
    )
    class WorkApp:
        pass

    app = LaurenFactory.create(WorkApp)
    async with app.context() as ctx:
        queue = await app.container.resolve(JobQueue)
        rec = await app.container.resolve(Recorder)
        await queue.enqueue_many([Greet("a"), Greet("b")])
        result = await ctx.run_command(
            "jobs:work", "--stop-when-empty", "--concurrency", "2", "--queues", "emails"
        )
        assert result.exit_code == 0, result.stderr
        assert "2 job(s) processed" in result.stdout
        assert "private to this process" in result.stderr  # memory backend warning
        assert len(rec.calls) == 2

    inline = LaurenFactory.create(build_module())
    async with inline.context() as ctx:
        refused = await ctx.run_command("jobs:work", "--stop-when-empty")
        assert refused.exit_code == 2 and "does not support workers" in refused.stderr


async def test_injectable_service_can_enqueue_from_a_provider() -> None:
    @injectable()
    class Signups:
        def __init__(self, queue: JobQueue) -> None:
            self.queue = queue

        async def signup(self, name: str) -> str:
            return (await self.queue.enqueue(Greet(name))).id

    @module(
        imports=[JobsModule.for_testing(jobs=ALL_JOBS)], providers=[Handlers, Recorder, Signups]
    )
    class SvcApp:
        pass

    async with started(SvcApp) as app:
        svc = await app.container.resolve(Signups)
        job_id = await svc.signup("grace")
        assert (await get_jobs(app)).pending[0].id == job_id


async def test_admin_module_purges_dead_jobs() -> None:
    jobs_module = JobsModule.for_testing(jobs=ALL_JOBS)

    @module(
        imports=[jobs_module, JobsAdminModule.for_root(jobs_module)], providers=[Handlers, Recorder]
    )
    class AdminApp:
        pass

    app = LaurenFactory.create(AdminApp)
    async with app.context() as ctx:
        queue = await app.container.resolve(JobQueue)
        dead_ref = await queue.enqueue(Flaky(fail_times=99))
        tester = await app.container.resolve(JobsTester)
        await tester.drain()
        await tester.fast_forward()
        assert (await queue.get(dead_ref.id)).state is JobState.DEAD  # type: ignore[union-attr]
        result = await ctx.run_command("jobs:purge-dead")
        assert result.exit_code == 0 and "purged 1" in result.stdout
        assert await queue.get(dead_ref.id) is None


async def test_queue_wait_returns_terminal_record_and_times_out() -> None:
    app = LaurenFactory.create(build_module())
    async with app.context():
        queue = await app.container.resolve(JobQueue)
        ref = await queue.enqueue(Greet("wait"))
        with pytest.raises(TimeoutError):
            await queue.wait(ref, timeout=0)
        jobs = await app.container.resolve(JobsTester)
        await jobs.drain()
        record = await queue.wait(ref.id, timeout=0.1)
        assert record.id == ref.id and record.state is JobState.SUCCEEDED


async def test_jobs_commands_cover_empty_dead_listing_and_confirmation() -> None:
    app = LaurenFactory.create(build_module())
    async with app.context() as ctx:
        listing = await ctx.run_command("jobs:dead", "--limit", "1")
        assert listing.exit_code == 0 and listing.stdout.strip() == "no dead jobs"

        declined = await ctx.run_command("jobs:retry-dead")
        assert declined.exit_code == 1

        confirmed = await ctx.run_command("jobs:retry-dead", "--yes")
        assert confirmed.exit_code == 0 and "requeued 0 job(s)" in confirmed.stdout


async def test_retry_dead_command_requeues_all_dead_jobs_with_yes() -> None:
    app = LaurenFactory.create(build_module())
    async with app.context() as ctx:
        queue = await app.container.resolve(JobQueue)
        dead_ref = await queue.enqueue(Flaky(fail_times=99))
        jobs = await app.container.resolve(JobsTester)
        await jobs.drain()
        await jobs.fast_forward()
        record = await queue.get(dead_ref.id)
        assert record is not None and record.state is JobState.DEAD

        result = await ctx.run_command("jobs:retry-dead", "--yes")
        assert result.exit_code == 0 and "requeued 1 job(s)" in result.stdout
        record = await queue.get(dead_ref.id)
        assert record is not None and record.state is JobState.QUEUED
