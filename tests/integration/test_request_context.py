"""A job continues the request that enqueued it (lauren's request context, by default)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

import pytest
from lauren import LaurenFactory, controller, current_context, injectable, module, post
from lauren.testing import AsyncTestClient

from lauren_jobs import (
    JobContext,
    JobQueue,
    JobsModule,
    LaurenRequestContextAdapter,
    MemoryJobBackend,
    NullRequestContextAdapter,
    RequestContextAdapter,
    RequestMeta,
    job,
    on_job,
)
from lauren_jobs.testing import JobsTester

TRACE = "4bf92f3577b34da6a3ce929d0e0e4736"
INBOUND = f"00-{TRACE}-00f067aa0ba902b7-01"


@job(name="tests.context")
@dataclass(frozen=True)
class Traced:
    pass


@injectable()
class Seen:
    def __init__(self) -> None:
        self.contexts: list[tuple[Any, JobContext]] = []


@injectable()
class TracedHandler:
    def __init__(self, seen: Seen) -> None:
        self._seen = seen

    @on_job(Traced)
    async def run(self, payload: Traced, ctx: JobContext) -> None:
        self._seen.contexts.append((current_context(), ctx))


@controller("/")
class Controller:
    def __init__(self, queue: JobQueue) -> None:
        self._queue = queue

    @cast(Any, post("/"))
    async def enqueue(self) -> dict[str, str]:
        return {"id": (await self._queue.enqueue(Traced())).id}


async def _run(jobs_module: type) -> tuple[Any, JobContext]:
    @module(imports=[jobs_module], controllers=[Controller], providers=[TracedHandler, Seen])
    class ContextApp:
        pass

    app = LaurenFactory.create(ContextApp)
    await app.startup()
    try:
        client = AsyncTestClient(app)
        response = await client.post(
            "/", headers={"x-request-id": "req-42", "traceparent": INBOUND}
        )
        assert response.status_code == 200, response.text
        tester = await app.container.resolve(JobsTester)
        assert await tester.drain() == 1
        (seen,) = (await app.container.resolve(Seen)).contexts
        return seen
    finally:
        await app.shutdown()


async def test_request_id_and_trace_reach_the_handler() -> None:
    context, ctx = await _run(JobsModule.for_testing(jobs=[Traced]))
    assert ctx.request_id == "req-42"
    assert ctx.traceparent is not None and ctx.traceparent.split("-")[1] == TRACE
    assert ctx.traceparent != INBOUND  # a new span of the same trace
    assert context.kind == "job"
    assert context.request_id == "req-42"
    assert context.trace.trace_id == TRACE
    assert context.path == "tests.context"
    assert "TracedHandler" in context.handler
    assert current_context() is None  # nothing leaks out of the job


async def test_a_job_enqueued_outside_a_request_gets_its_own_context() -> None:
    @module(imports=[JobsModule.for_testing(jobs=[Traced])], providers=[TracedHandler, Seen])
    class ScriptApp:
        pass

    app = LaurenFactory.create(ScriptApp)
    await app.startup()
    try:
        await (await app.container.resolve(JobQueue)).enqueue(Traced())
        await (await app.container.resolve(JobsTester)).drain()
        ((context, ctx),) = (await app.container.resolve(Seen)).contexts
        assert ctx.request_id is None and ctx.traceparent is None
        assert context.kind == "job" and context.request_id
    finally:
        await app.shutdown()


def test_adapters_satisfy_the_protocol_and_are_inert_without_an_app() -> None:
    for adapter in (LaurenRequestContextAdapter(), NullRequestContextAdapter()):
        assert isinstance(adapter, RequestContextAdapter)
        assert adapter.capture() == RequestMeta()
        with adapter.activate(RequestMeta("r")):
            assert current_context() is None


async def test_the_null_adapter_opts_out() -> None:
    from lauren_jobs import JobsRuntime

    jobs = JobsModule.for_root(
        jobs=[Traced], backend=MemoryJobBackend(), request_context=NullRequestContextAdapter()
    )

    @module(imports=[jobs], controllers=[Controller], providers=[TracedHandler, Seen])
    class NullApp:
        pass

    app = LaurenFactory.create(NullApp)
    await app.startup()
    try:
        await AsyncTestClient(app).post(
            "/", headers={"x-request-id": "req-42", "traceparent": INBOUND}
        )
        assert await (await app.container.resolve(JobsRuntime)).drain() == 1
        ((context, ctx),) = (await app.container.resolve(Seen)).contexts
        assert context is None
        assert ctx.request_id is None and ctx.traceparent is None
    finally:
        await app.shutdown()


@pytest.mark.parametrize("traceparent", ["garbage", "00-0-0-00"])
async def test_an_invalid_stored_traceparent_does_not_stop_the_job(traceparent: str) -> None:
    @module(imports=[JobsModule.for_testing(jobs=[Traced])], providers=[TracedHandler, Seen])
    class BadTraceApp:
        pass

    app = LaurenFactory.create(BadTraceApp)
    await app.startup()
    try:
        await (await app.container.resolve(JobQueue)).enqueue(Traced(), traceparent=traceparent)
        assert await (await app.container.resolve(JobsTester)).drain() == 1
        ((context, _),) = (await app.container.resolve(Seen)).contexts
        assert context.trace is None
    finally:
        await app.shutdown()
