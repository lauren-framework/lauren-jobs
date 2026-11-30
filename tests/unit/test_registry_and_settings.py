from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast

import pytest
from lauren import StartupError
from lauren.scheduling import ManualClock

from lauren_jobs import (
    InlineJobBackend,
    JobRegistry,
    JobsModule,
    MemoryJobBackend,
    NullRequestContextAdapter,
    RequestMeta,
    WorkerOptions,
    Workers,
    job,
)
from lauren_jobs._settings import JobsSettings
from lauren_jobs._worker import QueuePicker, wait_event_or_sleep


@job(name="r.one", queue="alpha")
@dataclass(frozen=True)
class One:
    x: int


@job(name="r.two")
@dataclass(frozen=True)
class Two:
    x: int


@dataclass
class Undecorated:
    x: int


@dataclass(frozen=True)
class Child(One):
    pass


def _reason(exc: StartupError) -> str:
    return str(exc.detail["reason"])


def test_registry_basics() -> None:
    registry = JobRegistry([One, Two, One], default_queue="main")
    assert len(registry) == 2 and One in registry and Undecorated not in registry
    assert list(registry) == [One, Two]
    assert registry.names == ("r.one", "r.two")
    assert registry.queue_for(One) == "alpha" and registry.queue_for(Two) == "main"
    assert registry.queues == ("main", "alpha")
    assert registry.type_for("r.two") is Two and registry.type_for("zzz") is None
    assert registry.meta_for(One).name == "r.one" and registry.default_queue == "main"
    assert "2" in repr(registry) or "r.one" in repr(registry)
    with pytest.raises(TypeError):
        registry.meta_for(Undecorated)


def test_registry_rejects_unregistered_inherited_and_duplicate_names() -> None:
    with pytest.raises(StartupError) as info:
        JobRegistry([Undecorated])
    assert _reason(info.value) == "jobs_unregistered_type" and "decorate it with @job" in str(
        info.value
    )
    with pytest.raises(StartupError) as inherited:
        JobRegistry([Child])
    assert _reason(inherited.value) == "jobs_unregistered_type" and "inherits @job" in str(
        inherited.value
    )

    @job(name="r.one")
    @dataclass
    class Clash:
        x: int

    with pytest.raises(StartupError) as dup:
        JobRegistry([One, Clash])
    assert _reason(dup.value) == "jobs_duplicate_name"


@pytest.mark.parametrize(
    "kwargs",
    [
        {"concurrency": 0},
        {"concurrency": True},
        {"lease": 0},
        {"lease": float("nan")},
        {"poll_interval": -1},
        {"drain_timeout": -1},
        {"drain_timeout": True},
        {"thread_limit": 0},
        {"queues": "emails"},
        {"queues": []},
        {"queues": ["bad queue"]},
        {"queues": {"a": 0}},
        {"queues": {"a": True}},
    ],
)
def test_workers_validation(kwargs: dict[str, Any]) -> None:
    with pytest.raises(StartupError) as info:
        Workers(**kwargs)  # type: ignore[arg-type]
    assert _reason(info.value) == "jobs_config"


def test_workers_weights_and_options_resolution() -> None:
    assert Workers().weights() is None
    assert Workers(queues=["a", "b"]).weights() == (("a", 1), ("b", 1))
    assert Workers(queues={"a": 3, "b": 1}).weights() == (("a", 3), ("b", 1))
    settings = JobsSettings(
        default_queue="default",
        lease=60.0,
        poll_interval=1.0,
        clock=ManualClock(),
        request_context=NullRequestContextAdapter(),
    )
    options = WorkerOptions.resolve(Workers(concurrency=5, drain_timeout=3), settings, ["x", "y"])
    assert (
        options.queues == (("x", 1), ("y", 1))
        and options.lease == 60.0
        and options.concurrency == 5
    )
    assert options.drain_timeout == 3.0 and options.stop_when_empty is False
    pinned = WorkerOptions.resolve(
        Workers(queues={"q": 2}, lease=9.0, stop_when_empty=True), settings, ["x"]
    )
    assert pinned.queues == (("q", 2),) and pinned.lease == 9.0 and pinned.stop_when_empty


@pytest.mark.parametrize(
    "kwargs",
    [
        {"default_queue": ""},
        {"default_queue": "a b"},
        {"lease": 0},
        {"lease": True},
        {"poll_interval": -2},
        {"embedded_workers": "yes"},
        {"request_context": object()},
        {"backend": object()},
    ],
)
def test_for_root_validation(kwargs: dict[str, Any]) -> None:
    with pytest.raises(StartupError) as info:
        JobsModule.for_root(**kwargs)  # type: ignore[arg-type]
    assert _reason(info.value) == "jobs_config"


def test_for_root_rejects_embedded_workers_on_an_inline_backend() -> None:
    with pytest.raises(StartupError, match="cannot serve long-running"):
        JobsModule.for_root(backend=InlineJobBackend(), embedded_workers=Workers())
    with pytest.raises(StartupError):
        JobsModule.for_root_async(backend_factory=cast(Any, "nope"))


def test_for_root_adopts_the_given_clock_and_defaults_to_memory() -> None:
    clock = ManualClock()
    backend = MemoryJobBackend()
    module_cls = JobsModule.for_root(backend=backend, clock=clock)
    assert backend.clock is clock and module_cls.__name__ == "JobsModule"
    JobsModule.for_root()  # default backend: builds without error


def test_null_request_context_adapter() -> None:
    adapter = NullRequestContextAdapter()
    assert adapter.capture() == RequestMeta(None, None)
    with adapter.activate(RequestMeta("r", "t")):
        pass


def test_queue_picker_is_weighted_but_never_starves() -> None:
    picker = QueuePicker([("heavy", 5), ("light", 1)], random.Random(7))
    firsts = [picker.order()[0] for _ in range(2000)]
    heavy = firsts.count("heavy")
    assert 0.7 * 2000 < heavy < 0.95 * 2000 and "light" in firsts
    assert QueuePicker([("only", 1)]).order() == ["only"]
    assert sorted(picker.order()) == ["heavy", "light"]


async def test_wait_event_or_sleep() -> None:
    clock = ManualClock()
    event = asyncio.Event()
    event.set()
    assert await wait_event_or_sleep(clock, event, 10.0) is True  # already set

    event.clear()
    waiter = asyncio.ensure_future(wait_event_or_sleep(clock, event, 10.0))
    await asyncio.sleep(0)
    event.set()
    assert await asyncio.wait_for(waiter, 5) is True

    event.clear()
    waiter = asyncio.ensure_future(wait_event_or_sleep(clock, event, 10.0))
    await asyncio.sleep(0)
    await clock.advance(10.0)
    assert await asyncio.wait_for(waiter, 5) is False  # timed out on the virtual clock


async def test_negative_delays_are_rejected_by_the_queue() -> None:
    from lauren_jobs import JobQueue
    from tests.support import Greet, build_module, started

    async with started(build_module()) as app:
        queue = await app.container.resolve(JobQueue)
        for bad in (-1, float("nan"), float("inf")):
            with pytest.raises(ValueError):
                await queue.enqueue(Greet("x"), delay=bad)
        with pytest.raises(TypeError):
            await queue.enqueue(Greet("x"), delay="soon")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="not both"):
            await queue.enqueue(Greet("x"), delay=1, run_at=datetime_aware())
        with pytest.raises(ValueError, match="timezone-aware"):
            await queue.enqueue(Greet("x"), run_at=datetime_naive())
        with pytest.raises(TypeError):
            await queue.enqueue(object())
        with pytest.raises(TypeError):
            await queue.enqueue(Undecorated(1))
        with pytest.raises(ValueError):
            await queue.enqueue_many([Greet("a")], unique_keys=["x", "y"])
        assert await queue.enqueue_many([]) == []
        assert (
            await queue.enqueue(Greet("ok"), delay=timedelta(seconds=1))
        ).state.value == "scheduled"


def datetime_aware():  # type: ignore[no-untyped-def]
    from datetime import UTC, datetime

    return datetime(2030, 1, 1, tzinfo=UTC)


def datetime_naive():  # type: ignore[no-untyped-def]
    from datetime import datetime

    return datetime(2030, 1, 1)
