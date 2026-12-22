"""Redis backend contract tests; requires a local Redis server and redis extra."""

from __future__ import annotations

import asyncio
import hashlib
import os
import uuid
from datetime import UTC, datetime

import pytest

redis = pytest.importorskip("redis.asyncio", reason="install lauren-jobs[redis]")
from lauren_jobs._types import JobEnvelope, JobError, JobErrorCode, JobState  # noqa: E402
from lauren_jobs.backends.redis import RedisJobBackend  # noqa: E402
from lauren_jobs.testing import BACKEND_CONTRACT_CHECKS, run_backend_contract  # noqa: E402

REDIS_URL = os.getenv("LAUREN_JOBS_REDIS_URL", "redis://localhost:6379/15")


@pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
async def test_redis_backend_contract(check: str) -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"

    def make() -> RedisJobBackend:
        return RedisJobBackend(client, namespace=namespace)

    try:
        await run_backend_contract(
            make,
            now=lambda: datetime.now(UTC),
            advance=asyncio.sleep,
            lease=60.0
            if check == "concurrent_fetchers"
            else 30.0
            if check == "queues_and_limit"
            else 2.0
            if check == "heartbeat"
            else 0.1,
            checks=[check],
        )
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()


def _envelope(
    job_id: str, *, key: str | None = None, max_concurrency: int | None = None
) -> JobEnvelope:
    return JobEnvelope(
        id=job_id,
        name="UniqueJob",
        queue="default",
        payload=b"{}",
        enqueued_at=datetime.now(UTC),
        max_attempts=1,
        unique_key=key,
        unique_ttl=30 if key is not None else None,
        max_concurrency=max_concurrency,
    )


async def test_redis_uniqueness_retention_and_dead_purge() -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"
    backend = RedisJobBackend(client, namespace=namespace)
    backend.set_keep_results(1)
    try:
        first = _envelope("unique-one", key="same")
        assert await backend.push_unique([first]) == [first.id]
        duplicate = _envelope("unique-two", key="same")
        assert await backend.push_unique([duplicate]) == [first.id]
        assert await backend.get(duplicate.id) is None

        # A colliding regular push must not remove the original job's queue index.
        with pytest.raises(ValueError, match="already exists"):
            await backend.push([first])
        (leased,) = await backend.fetch(["default"], limit=1, lease=30, worker_id="worker")
        assert leased.id == first.id
        assert await backend.complete(first.id, worker_id="worker", attempt=1)
        assert await backend.get(first.id) is not None

        second = _envelope("unique-three")
        await backend.push([second])
        (leased,) = await backend.fetch(["default"], limit=1, lease=30, worker_id="worker")
        assert await backend.complete(leased.id, worker_id="worker", attempt=1)
        assert await backend.get(first.id) is None
        assert await backend.get(second.id) is not None

        third = _envelope("dead-one")
        await backend.push([third])
        (leased_dead,) = await backend.fetch(["default"], limit=1, lease=30, worker_id="worker")
        state = await backend.fail(
            leased_dead.id,
            worker_id="worker",
            attempt=1,
            error=JobError(JobErrorCode.EXCEPTION, "Error", "failed"),
            retry_at=None,
        )
        assert state is JobState.DEAD
        assert await backend.purge_dead() == 1
        assert await backend.get(third.id) is None
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()


async def test_redis_push_unique_batch_conflicts_are_atomic() -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"
    backend = RedisJobBackend(client, namespace=namespace)
    try:
        first = _envelope("batch-first", key="shared")
        ignored = _envelope("batch-ignored", key="shared")
        assert await backend.push_unique([first, ignored]) == [first.id, first.id]
        assert await backend.get(ignored.id) is None

        atomic_first = _envelope("atomic-first")
        atomic_reject = JobEnvelope(
            id="atomic-reject",
            name="UniqueJob",
            queue="default",
            payload=b"{}",
            enqueued_at=datetime.now(UTC),
            max_attempts=1,
            unique_key="shared",
            unique_ttl=30,
            unique_on_conflict="reject",
        )
        with pytest.raises(ValueError, match="unique job conflict"):
            await backend.push_unique([atomic_first, atomic_reject])
        assert await backend.get(atomic_first.id) is None
        assert await backend.get(atomic_reject.id) is None
        assert await backend.get(first.id) is not None
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()


async def test_redis_push_unique_expires_after_configured_ttl() -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"
    backend = RedisJobBackend(client, namespace=namespace)
    try:
        first = JobEnvelope(
            id="ttl-first",
            name="UniqueJob",
            queue="default",
            payload=b"{}",
            enqueued_at=datetime.now(UTC),
            max_attempts=1,
            unique_key="ttl-key",
            unique_ttl=1,
        )
        assert await backend.push_unique([first]) == [first.id]
        key_digest = hashlib.sha256(b"UniqueJob\\0ttl-key").hexdigest()
        ttl_ms = await client.pttl(f"{namespace}:unique:{key_digest}")
        assert 0 < ttl_ms <= 1000
        await asyncio.sleep(1.1)
        replacement = _envelope("ttl-replacement", key="ttl-key")
        assert await backend.push_unique([replacement]) == [replacement.id]
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()


async def test_redis_fences_expired_worker_and_roundtrips_binary_result() -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"
    backend = RedisJobBackend(client, namespace=namespace)
    try:
        original = _envelope("fenced-result")
        from dataclasses import replace

        original = replace(original, max_attempts=2)
        await backend.push([original])
        (old_lease,) = await backend.fetch(["default"], limit=1, lease=0.05, worker_id="old-worker")
        await asyncio.sleep(0.1)
        (new_lease,) = await backend.fetch(["default"], limit=1, lease=30, worker_id="new-worker")
        assert new_lease.attempt == old_lease.attempt + 1
        assert not await backend.complete(
            original.id, worker_id="old-worker", attempt=old_lease.attempt
        )
        assert (
            await backend.heartbeat([original.id], lease=30, worker_id="old-worker")
        ).lost == frozenset({original.id})
        result = bytes((0, 255)) + b"binary-result"
        assert await backend.complete(
            original.id,
            worker_id="new-worker",
            attempt=new_lease.attempt,
            result=result,
        )
        record = await backend.get(original.id)
        assert record is not None and record.result == result
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()


async def test_redis_fetch_enforces_max_concurrency_and_releases_slots() -> None:
    client = redis.Redis.from_url(REDIS_URL)
    try:
        await client.ping()
    except Exception as exc:
        await client.aclose()
        pytest.skip(f"local Redis unavailable at {REDIS_URL}: {exc}")
    namespace = f"lauren-jobs-test:{uuid.uuid4().hex}"
    backend = RedisJobBackend(client, namespace=namespace)
    try:
        await backend.push(
            [
                _envelope("cap-one", max_concurrency=1),
                _envelope("cap-two", max_concurrency=1),
            ]
        )
        first_batch, second_batch = await asyncio.gather(
            backend.fetch(["default"], limit=2, lease=30, worker_id="worker-a"),
            backend.fetch(["default"], limit=2, lease=30, worker_id="worker-b"),
        )
        assert len(first_batch) + len(second_batch) == 1
        first = (first_batch + second_batch)[0]
        first_worker = "worker-a" if first_batch else "worker-b"
        assert first.id == "cap-one"
        assert await backend.complete(first.id, worker_id=first_worker, attempt=1)
        (second,) = await backend.fetch(["default"], limit=2, lease=30, worker_id="worker-b")
        assert second.id == "cap-two"
    finally:
        for key in await client.keys(f"{namespace}:*"):
            await client.delete(key)
        await client.aclose()
