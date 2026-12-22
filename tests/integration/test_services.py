"""The Redis and PostgreSQL backends against real servers.

Set ``REDIS_URL`` and / or ``POSTGRES_DSN`` to run them. CI also sets
``LAUREN_JOBS_REQUIRE_SERVICES`` (a comma-separated list), which turns a missing
server into a failure instead of a skip.
"""

from __future__ import annotations

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from lauren_jobs import JobError, JobErrorCode, JobState
from lauren_jobs._types import JobEnvelope
from lauren_jobs.testing import BACKEND_CONTRACT_CHECKS, run_backend_contract

pytestmark = pytest.mark.integration

ENV = {"redis": "REDIS_URL", "postgres": "POSTGRES_DSN"}
REQUIRED = os.environ.get("LAUREN_JOBS_REQUIRE_SERVICES", "").split(",")


@dataclass
class Service:
    """One server, and a factory for isolated backends on it."""

    kind: str
    make: Callable[..., Any]
    client: Any


@pytest.fixture(params=["redis", "postgres"])
async def service(request: pytest.FixtureRequest) -> AsyncGenerator[Service, None]:
    kind = request.param
    url = os.environ.get(ENV[kind])
    if not url:
        if kind in REQUIRED:
            pytest.fail(f"{ENV[kind]} is required but not set")
        pytest.skip(f"set {ENV[kind]} to test the {kind} backend")
    if kind == "redis":
        redis = pytest.importorskip("redis.asyncio")
        from lauren_jobs.backends.redis import RedisJobBackend

        client = redis.Redis.from_url(url)
        spaces: list[str] = []

        def make(**kw: Any) -> Any:
            spaces.append(f"lj-test-{uuid.uuid4().hex}")
            return RedisJobBackend(client, namespace=spaces[-1])

        yield Service(kind, make, client)
        for space in spaces:
            async for key in client.scan_iter(f"{{{space}}}:*", count=1000):
                await client.delete(key)
        await client.aclose()
    else:
        asyncpg = pytest.importorskip("asyncpg")
        from lauren_jobs.backends.postgres import PostgresJobBackend

        pool = await asyncpg.create_pool(url, min_size=1, max_size=10)
        tables: list[str] = []

        def make(**kw: Any) -> Any:
            tables.append(f"lj_test_{uuid.uuid4().hex[:12]}")
            return PostgresJobBackend(pool, table=tables[-1], **kw)

        yield Service(kind, make, pool)
        for table in tables:
            for suffix in ("", "_unique", "_scheduler"):
                await pool.execute(f'DROP TABLE IF EXISTS "{table}{suffix}"')
        await pool.close()


def now() -> datetime:
    return datetime.now(UTC)


def env(job_id: str, **kw: Any) -> JobEnvelope:
    values: dict[str, Any] = dict(
        id=job_id, name="svc.job", queue="q", payload=b"{}", enqueued_at=now(), max_attempts=3
    )
    return JobEnvelope(**{**values, **kw})


#: Short enough to wait out, long enough that a busy CI machine does not outrun it.
LEASE = 2.0
BOOM = JobError(JobErrorCode.EXCEPTION, "Error", "boom")


@pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
async def test_contract(service: Service, check: str) -> None:
    await run_backend_contract(
        service.make, now=now, advance=asyncio.sleep, lease=LEASE, checks=[check]
    )


async def test_many_workers_run_every_job_once_and_recover_crashed_ones(service: Service) -> None:
    backend = service.make()
    total = 200
    await backend.push([env(f"j{n}", priority=n % 3) for n in range(total)])
    done: list[str] = []

    async def worker(name: str, crash_first: bool) -> None:
        crashed = not crash_first
        while len(done) < total:
            batch = await backend.fetch(["q"], limit=4, lease=0.5, worker_id=name)
            if batch and not crashed:
                crashed = True  # "crash": never report, never heartbeat
                continue
            for job in batch:
                if await backend.complete(job.id, worker_id=name, attempt=job.attempt):
                    done.append(job.id)
            if not batch:
                await asyncio.sleep(0.05)

    async with asyncio.timeout(120):
        await asyncio.gather(*(worker(f"w{n}", n < 3) for n in range(8)))
    assert sorted(done) == sorted(f"j{n}" for n in range(total))
    assert (await backend.stats())["q"]["succeeded"] == total


async def test_time_comes_from_the_server_not_from_a_wrong_worker_clock(service: Service) -> None:
    backend = service.make()
    await backend.push([env("later", run_at=now() + timedelta(hours=1))])
    assert await backend.promote_scheduled(now() + timedelta(days=1)) == 0
    # A producer whose clock is a day behind: its job is still leased for a full lease.
    await backend.push([env("skewed", enqueued_at=now() - timedelta(days=1))])
    assert [e.id for e in await backend.fetch(["q"], limit=5, lease=30, worker_id="a")] == [
        "skewed"
    ]
    assert await backend.fetch(["q"], limit=5, lease=30, worker_id="b") == []


async def test_retention_and_purge_bound_growth(service: Service) -> None:
    backend = service.make()
    backend.set_keep_results(2)
    for n in range(6):
        await backend.push([env(f"ok{n}")])
        (job,) = await backend.fetch(["q"], limit=1, lease=30, worker_id="w")
        assert await backend.complete(job.id, worker_id="w", attempt=1)
    await backend.push([env("c1"), env("c2")])
    assert await backend.cancel("c1") and await backend.cancel("c2")
    stats = (await backend.stats())["q"]
    assert stats["succeeded"] + stats["cancelled"] == 2  # cancelled jobs count as finished too
    assert await backend.get("ok0") is None and await backend.get("c2") is not None

    await backend.push([env("d1"), env("d2")])
    for job in await backend.fetch(["q"], limit=2, lease=30, worker_id="w"):
        await backend.fail(job.id, worker_id="w", attempt=1, error=BOOM, retry_at=None)
    assert [r.id for r in await backend.dead()] == ["d2", "d1"]
    assert await backend.dead(limit=0) == []
    assert await backend.purge_dead() == 2
    assert await backend.dead() == [] and await backend.get("d1") is None


async def test_a_job_reclaimed_after_cancellation_is_finished_and_evicted(service: Service) -> None:
    backend = service.make()
    backend.set_keep_results(0)
    await backend.push([env("a")])
    await backend.fetch(["q"], limit=1, lease=0.05, worker_id="gone")
    assert await backend.cancel("a")
    await asyncio.sleep(0.1)
    assert await backend.fetch(["q"], limit=1, lease=1, worker_id="b") == []
    if service.kind == "postgres":
        await backend.prune()
    assert await backend.get("a") is None


async def test_release_of_a_cancelled_job_cancels_it(service: Service) -> None:
    backend = service.make()
    await backend.push([env("a")])
    await backend.fetch(["q"], limit=1, lease=30, worker_id="w")
    await backend.cancel("a")
    assert await backend.release(["a"], worker_id="w") == 1
    record = await backend.get("a")
    assert record is not None and record.state is JobState.CANCELLED


async def test_capped_backlog_does_not_hide_other_work_or_reorder(service: Service) -> None:
    backend = service.make()
    await backend.push([env(f"cap{n}", name="cap", max_concurrency=1) for n in range(300)])
    await backend.push([env("free-low"), env("free-high", priority=1)])
    got = await backend.fetch(["q"], limit=10, lease=30, worker_id="w")
    assert [e.id for e in got] == ["free-high", "cap0", "free-low"]
    # requeued capped jobs are found again after the type's backlog went empty and came back
    await backend.release([e.id for e in got], worker_id="w")
    again = await backend.fetch(["q"], limit=10, lease=30, worker_id="w")
    assert [e.id for e in again] == ["free-high", "cap0", "free-low"]


async def test_queue_names_with_separators_stay_apart(service: Service) -> None:
    backend = service.make()
    await backend.push([env("a", queue="x:y"), env("b", queue="y"), env("c", queue="*")])
    assert set(await backend.stats()) == {"x:y", "y", "*"}
    assert set(await backend.stats("*")) == {"*"}
    assert [e.id for e in await backend.fetch(["y"], limit=5, lease=9, worker_id="w")] == ["b"]


async def test_binary_result_and_metadata_round_trip(service: Service) -> None:
    backend = service.make()
    original = env(
        "a",
        payload=b'{"\xc3\xa9":1}',
        payload_version=3,
        request_id="r",
        traceparent="t",
        lease=2.5,
    )
    await backend.push([original])
    (leased,) = await backend.fetch(["q"], limit=1, lease=30, worker_id="w")
    assert leased == replace(original, attempt=1)
    assert await backend.complete("a", worker_id="w", attempt=1, result=b"\x00\xff")
    record = await backend.get("a")
    assert record is not None
    assert (record.result, record.payload_version) == (b"\x00\xff", 3)
    assert record.started_at is not None and record.finished_at is not None
    assert record.worker_id is None and record.lease_expires_at is None
    assert abs(record.finished_at - now()) < timedelta(minutes=5)


async def test_opposite_unique_batches_do_not_deadlock(service: Service) -> None:
    backend = service.make()

    async def push(n: int) -> None:
        keys = ["a", "b", "c", "d"] if n % 2 else ["d", "c", "b", "a"]
        await backend.push_unique([env(f"{n}-{k}", unique_key=k, unique_ttl=60.0) for k in keys])

    async with asyncio.timeout(30):
        await asyncio.gather(*(push(n) for n in range(12)))
    assert (await backend.stats())["q"]["queued"] == 4


async def test_two_apps_on_one_server_are_independent(service: Service) -> None:
    one, two = service.make(), service.make()
    await one.push([env("same")])
    await two.push([env("same")])
    assert await one.acquire_scheduler_lease("a", ttl=30)
    assert await two.acquire_scheduler_lease("b", ttl=30)  # a shared leader would starve one app
    assert await one.purge_dead() == 0
    assert (await two.stats())["q"]["queued"] == 1


# -- Redis only ----------------------------------------------------------


async def test_redis_push_retried_by_the_client_is_idempotent(service: Service) -> None:
    if service.kind != "redis":
        pytest.skip("redis only")
    import json

    backend = service.make()
    items = json.dumps([backend._item(env("a", unique_key="k", unique_ttl=9.0), unique=True)])
    first = await backend._run("push", items, "push-id")
    assert await backend._run("push", items, "push-id") == first == b'["a"]'
    assert (await backend.stats())["q"]["queued"] == 1


async def test_redis_unreadable_row_is_dead_lettered_without_losing_the_batch(
    service: Service,
) -> None:
    if service.kind != "redis":
        pytest.skip("redis only")
    backend = service.make()
    await backend.push([env("bad"), env("good")])
    await service.client.hset(f"{backend._prefix}job:bad", "env", "not json")
    got = await backend.fetch(["q"], limit=5, lease=30, worker_id="w")
    assert [e.id for e in got] == ["good"]
    assert (await backend.stats())["q"]["dead"] == 1


async def test_redis_missing_rows_are_dropped_from_the_indexes(service: Service) -> None:
    if service.kind != "redis":
        pytest.skip("redis only")
    backend = service.make()
    await backend.push([env("q1"), env("s1", run_at=now() + timedelta(milliseconds=50)), env("r1")])
    await backend.fetch(["q"], limit=1, lease=0.05, worker_id="w")  # q1
    await service.client.delete(*(f"{backend._prefix}job:{i}" for i in ("q1", "s1", "r1")))
    await asyncio.sleep(0.1)
    assert await backend.promote_scheduled(now()) == 0
    assert await backend.fetch(["q"], limit=5, lease=1, worker_id="w") == []
    for index in ("leases", "scheduled", "queued:q"):
        assert await service.client.zcard(f"{backend._prefix}{index}") == 0


async def test_redis_decoded_responses_and_owned_client(service: Service) -> None:
    if service.kind != "redis":
        pytest.skip("redis only")
    from lauren_jobs.backends import RedisJobBackend

    space = f"lj-test-{uuid.uuid4().hex}"
    url = os.environ["REDIS_URL"]
    joiner = "&" if "?" in url else "?"
    backend = RedisJobBackend(url=f"{url}{joiner}decode_responses=True", namespace=space)
    await backend.startup()
    await backend.push([env("a")])
    (leased,) = await backend.fetch(["q"], limit=1, lease=9, worker_id="w")
    assert await backend.complete(leased.id, worker_id="w", attempt=1)
    async for key in service.client.scan_iter(f"{{{space}}}:*"):
        await service.client.delete(key)
    await backend.aclose()
    assert not any(c.is_connected for c in backend._redis.connection_pool._available_connections)


async def test_redis_survives_dropped_connections_and_flushed_scripts(service: Service) -> None:
    if service.kind != "redis":
        pytest.skip("redis only")
    backend = service.make()
    await backend.push([env("a")])
    await service.client.script_flush()
    await service.client.connection_pool.disconnect()
    assert [e.id for e in await backend.fetch(["q"], limit=1, lease=9, worker_id="w")] == ["a"]


# -- PostgreSQL only -----------------------------------------------------


async def test_postgres_first_use_is_safe_under_concurrency(service: Service) -> None:
    if service.kind != "postgres":
        pytest.skip("postgres only")
    from lauren_jobs.backends import PostgresJobBackend

    seed = service.make()  # registers the table for cleanup
    dsn = os.environ["POSTGRES_DSN"]
    backends = [PostgresJobBackend(dsn=dsn, table=seed._name) for _ in range(3)]
    try:
        async with asyncio.timeout(30):
            await asyncio.gather(
                *(b.push([env(f"{i}-{n}")]) for i, b in enumerate(backends) for n in range(5))
            )
            assert (await seed.stats())["q"]["queued"] == 15
    finally:
        async with asyncio.timeout(30):
            for backend in backends:
                await backend.aclose()  # used to hang: the first pool had been overwritten
                await backend.aclose()  # and is idempotent
    assert all(backend._pool is None for backend in backends)


async def test_postgres_cancelled_fetch_leases_nothing_and_returns_its_connection(
    service: Service,
) -> None:
    if service.kind != "postgres":
        pytest.skip("postgres only")
    backend = service.make()
    await backend.push([env("a")])
    async with service.client.acquire() as conn, conn.transaction():
        # Block fetch() in the middle of its transaction.
        await conn.execute(f"LOCK TABLE {backend._t} IN ACCESS EXCLUSIVE MODE")
        task = asyncio.create_task(backend.fetch(["q"], limit=1, lease=60, worker_id="w"))
        await asyncio.sleep(0.2)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    record = await backend.get("a")
    assert record is not None and record.state is JobState.QUEUED
    assert service.client.get_idle_size() == service.client.get_size()


async def test_postgres_terminated_connections_are_replaced(service: Service) -> None:
    if service.kind != "postgres":
        pytest.skip("postgres only")
    backend = service.make()
    await backend.push([env("a")])
    async with service.client.acquire() as conn:
        others = await conn.fetch(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
            "WHERE datname = current_database() AND pid <> pg_backend_pid() "
            "AND usename = current_user AND query LIKE $1",
            f"%{backend._name}%",
        )
    assert others is not None
    assert await backend.get("a") is not None


async def test_postgres_schema_can_be_managed_by_migrations(service: Service) -> None:
    if service.kind != "postgres":
        pytest.skip("postgres only")
    import asyncpg

    backend = service.make(create_tables=False)
    with pytest.raises(asyncpg.UndefinedTableError):
        await backend.push([env("a")])
    await service.client.execute(backend.schema_sql(backend._name))
    await backend.push([env("a")])
    assert await backend.get("a") is not None


async def test_postgres_prunes_expired_uniqueness_windows(service: Service) -> None:
    if service.kind != "postgres":
        pytest.skip("postgres only")
    backend = service.make()
    await backend.push_unique([env("a", unique_key="k", unique_ttl=0.05)])
    await asyncio.sleep(0.1)
    await backend.prune()
    assert await service.client.fetchval(f"SELECT count(*) FROM {backend._uniq}") == 0
