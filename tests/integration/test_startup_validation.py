"""Misconfiguration fails at startup (never at the first enqueue) with a stable ``reason``."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest
from lauren import LaurenFactory, StartupError, injectable, module
from lauren.exceptions import ModuleExportViolation
from lauren.scheduling import ManualClock

from lauren_jobs import (
    JobContext,
    JobQueue,
    JobsModule,
    JobsRuntime,
    MemoryJobBackend,
    Workers,
    job,
    on_job,
    validate_jobs,
)
from tests.support import Greet, Handlers, Recorder, started


@job(name="v.a")
@dataclass(frozen=True)
class A:
    x: int


@job(name="v.b")
@dataclass(frozen=True)
class B:
    x: int


class NotAJob:
    pass


async def _reason(module_cls: type) -> str:
    app = LaurenFactory.create(module_cls)
    with pytest.raises(StartupError) as info:
        await app.startup()
    return str(info.value.detail["reason"])


def _app(*providers: Any, jobs: Any = (A,), **kw: Any) -> type:
    @module(imports=[JobsModule.for_testing(jobs=jobs, **kw)], providers=list(providers))
    class V:
        pass

    return V


async def test_missing_handler() -> None:
    assert await _reason(_app()) == "jobs_missing_handler"


async def test_ambiguous_handler() -> None:
    @injectable()
    class One:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

    @injectable()
    class Two:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

    assert await _reason(_app(One, Two)) == "jobs_ambiguous_handler"


async def test_handler_for_unlisted_type() -> None:
    @injectable()
    class H:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

        @on_job(B)
        async def b(self, payload: B) -> None: ...

    assert await _reason(_app(H)) == "jobs_unregistered_type"


@pytest.mark.parametrize(
    "build",
    [
        "no_param",
        "wrong_annotation",
        "no_annotation",
        "extra_param",
        "bad_ctx",
        "kwonly",
        "staticmethod",
    ],
)
async def test_bad_handler_signature(build: str) -> None:
    if build == "no_param":

        @injectable()
        class H:
            @on_job(A)
            async def a(self) -> None: ...

    elif build == "wrong_annotation":

        @injectable()
        class H:  # type: ignore[no-redef]
            @on_job(A)
            async def a(self, payload: B) -> None: ...

    elif build == "no_annotation":

        @injectable()
        class H:  # type: ignore[no-redef]
            @on_job(A)
            async def a(self, payload) -> None: ...  # type: ignore[no-untyped-def]

    elif build == "extra_param":

        @injectable()
        class H:  # type: ignore[no-redef]
            @on_job(A)
            async def a(self, payload: A, ctx: JobContext, more: int) -> None: ...

    elif build == "bad_ctx":

        @injectable()
        class H:  # type: ignore[no-redef]
            @on_job(A)
            async def a(self, payload: A, ctx: int) -> None: ...

    elif build == "kwonly":

        @injectable()
        class H:  # type: ignore[no-redef]
            @on_job(A)
            async def a(self, *, payload: A) -> None: ...

    else:

        @injectable()
        class H:  # type: ignore[no-redef]
            @staticmethod
            @on_job(A)
            def a(payload: A) -> None: ...

    # a staticmethod wrapper cannot be decorated by on_job: building it already failed
    assert await _reason(_app(H)) == "jobs_bad_handler_signature"


async def test_payload_that_cannot_be_decoded() -> None:
    @job(name="v.bad")
    class Plain:  # not a dataclass / TypedDict / msgspec / pydantic
        pass

    @injectable()
    class H:
        @on_job(Plain)
        async def a(self, payload: Plain) -> None: ...

    assert await _reason(_app(H, jobs=[Plain])) == "jobs_bad_payload"


async def test_embedded_workers_with_inline_backend_fails_at_startup() -> None:
    @injectable()
    class H:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

    @module(
        imports=[JobsModule.for_testing(jobs=[A])],
        providers=[H],
    )
    class Fine:
        pass

    from lauren_jobs import InlineJobBackend

    with pytest.raises(StartupError) as info:
        JobsModule.for_root(backend=InlineJobBackend(), jobs=[A], embedded_workers=Workers())
    assert info.value.detail["reason"] == "jobs_config"

    async with started(Fine):
        pass


async def test_for_root_async_checks_embedded_workers_against_the_backend() -> None:
    from lauren_jobs import InlineJobBackend

    @injectable()
    class H:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

    @module(
        imports=[
            JobsModule.for_root_async(
                backend_factory=lambda: InlineJobBackend(), jobs=[A], embedded_workers=Workers()
            )
        ],
        providers=[H],
    )
    class Late:
        pass

    assert await _reason(Late) == "jobs_config"


async def test_for_root_async_builds_the_backend_through_di() -> None:
    @injectable()
    class Cfg:
        lease_hint = 5

    calls: list[Any] = []

    async def make(cfg: Cfg) -> MemoryJobBackend:
        calls.append(cfg)
        return MemoryJobBackend()

    @injectable()
    class H:
        @on_job(A)
        async def a(self, payload: A) -> None: ...

    @module(
        providers=[Cfg],
        exports=[Cfg],
    )
    class ConfigModule:
        pass

    @module(
        imports=[
            ConfigModule,
            JobsModule.for_root_async(
                backend_factory=make, injects=[Cfg], imports=[ConfigModule], jobs=[A]
            ),
        ],
        providers=[H],
    )
    class AsyncApp:
        pass

    async with started(AsyncApp) as app:
        queue = await app.container.resolve(JobQueue)
        ref = await queue.enqueue(A(1))
        assert (await queue.get(ref.id)) is not None
        assert len(calls) == 1 and isinstance(calls[0], Cfg)


def test_validate_jobs_fails_fast_without_starting() -> None:
    app = LaurenFactory.create(_app())
    with pytest.raises(StartupError) as info:
        validate_jobs(app)
    assert info.value.detail["reason"] == "jobs_missing_handler"


def test_validate_jobs_returns_the_table() -> None:
    @injectable()
    class GreetOnly:
        @on_job(Greet)
        async def greet(self, payload: Greet, ctx: JobContext) -> None: ...

    @module(imports=[JobsModule.for_testing(jobs=[Greet])], providers=[GreetOnly])
    class Good:
        pass

    app = LaurenFactory.create(Good)
    table = validate_jobs(app)
    binding = table.get("tests.greet")
    assert (
        binding is not None and binding.queue == "emails" and binding.wants_ctx and binding.is_async
    )
    assert "tests.greet" in table and len(table) == 1 and table.queues == ("emails",)
    assert "tests.greet" in repr(table)


def test_validate_jobs_requires_exactly_one_jobs_module() -> None:
    @module(providers=[])
    class Bare:
        pass

    with pytest.raises(StartupError) as info:
        validate_jobs(LaurenFactory.create(Bare))
    assert info.value.detail["reason"] == "jobs_config"

    @module(imports=[JobsModule.for_testing(jobs=[]), JobsModule.for_testing(jobs=[])])
    class Twice:
        pass

    with pytest.raises(ModuleExportViolation):  # core refuses a provider declared by two modules
        LaurenFactory.create(Twice)


async def test_unique_declaration_logs_a_warning_and_is_not_enforced() -> None:
    from datetime import timedelta

    from lauren_jobs import Unique

    @job(name="v.unique", unique=Unique(key=lambda p: f"k{p.x}", ttl=timedelta(hours=1)))
    @dataclass(frozen=True)
    class U:
        x: int

    @injectable()
    class H:
        def __init__(self) -> None:
            self.seen: list[int] = []

        @on_job(U)
        async def u(self, payload: U) -> None:
            self.seen.append(payload.x)

    @module(imports=[JobsModule.for_testing(jobs=[U])], providers=[H])
    class UApp:
        pass

    async with started(UApp) as app:
        queue = await app.container.resolve(JobQueue)
        first = await queue.enqueue(U(1))
        second = await queue.enqueue(U(1))
        assert first.id == second.id  # duplicate unique keys resolve to the active job
        rt = await app.container.resolve(JobsRuntime)
        assert rt.attached
        (record,) = [r for r in rt.backend.peek() if r.id == first.id]  # type: ignore[attr-defined]
        assert record.name == "v.unique"
        env = next(e for e in rt.backend.history if e.id == first.id)  # type: ignore[attr-defined]
        assert env.unique_key == "k1"


async def test_runtime_that_was_never_attached_explains_itself() -> None:
    clock = ManualClock()

    @module(
        imports=[JobsModule.for_root(jobs=[Greet], clock=clock)], providers=[Handlers, Recorder]
    )
    class Lazy:
        pass

    app = LaurenFactory.create(Lazy)
    rt = await app.container.resolve(JobsRuntime)
    assert rt.attached is False
    with pytest.raises(StartupError) as info:
        _ = rt.app
    assert "attach_signals" in str(info.value)
    with pytest.raises(StartupError):
        _ = rt.table
