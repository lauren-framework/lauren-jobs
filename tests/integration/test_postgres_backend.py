"""PostgreSQL JobBackend contract; requires POSTGRES_DSN and asyncpg."""

from __future__ import annotations

import asyncio
import os
import uuid
from datetime import UTC, datetime

import pytest

from lauren_jobs._types import JobEnvelope

pytestmark = pytest.mark.integration


@pytest.mark.asyncio
async def test_postgres_backend_contract() -> None:
    dsn = os.environ.get("POSTGRES_DSN")
    if not dsn:
        pytest.skip("POSTGRES_DSN is not configured")
    pytest.importorskip("asyncpg")
    from lauren_jobs.backends.postgres import PostgresJobBackend, asyncpg
    from lauren_jobs.testing import run_backend_contract

    pool = await asyncpg.create_pool(dsn, min_size=0, max_size=10)
    backends: list[PostgresJobBackend] = []

    def make_backend() -> PostgresJobBackend:
        backend = PostgresJobBackend(pool, table="lj_contract_" + uuid.uuid4().hex[:12])
        backends.append(backend)
        return backend

    try:
        await run_backend_contract(
            make_backend,
            now=lambda: datetime.now(UTC),
            advance=asyncio.sleep,
            lease=30.0,
        )
    finally:
        for backend in backends:
            async with backend._connection() as conn:
                await conn.execute(f"DROP TABLE IF EXISTS {backend._table}")
        await pool.close()


@pytest.mark.asyncio
async def test_postgres_max_concurrency_admission_and_lease_reclaim() -> None:
    dsn = os.environ.get("POSTGRES_DSN")
    if not dsn:
        pytest.skip("POSTGRES_DSN is not configured")
    pytest.importorskip("asyncpg")
    from lauren_jobs.backends.postgres import PostgresJobBackend

    backend = PostgresJobBackend(dsn=dsn, table="lj_cap_" + uuid.uuid4().hex[:12])
    now = datetime.now(UTC)
    await backend.push(
        [
            JobEnvelope(
                id=f"limited-{i}",
                name="limited",
                queue="q",
                payload=b"{}",
                enqueued_at=now,
                max_concurrency=1,
            )
            for i in range(3)
        ]
    )
    try:
        first_batch, second_batch = await asyncio.gather(
            backend.fetch(["q"], limit=3, lease=60, worker_id="one"),
            backend.fetch(["q"], limit=3, lease=60, worker_id="two"),
        )
        assert len(first_batch) + len(second_batch) == 1
        first = (first_batch + second_batch)[0]
        assert first.id == "limited-0"
        async with backend._connection() as conn:
            await conn.execute(
                f"UPDATE {backend._table} SET lease_expires_at=$1 WHERE id=$2",
                datetime.now(UTC),
                first.id,
            )
        reclaimed = await backend.fetch(["q"], limit=3, lease=60, worker_id="two")
        assert [e.id for e in reclaimed] == ["limited-1"]
    finally:
        async with backend._connection() as conn:
            await conn.execute(f"DROP TABLE IF EXISTS {backend._table}")
        if backend._pool is not None:
            await backend._pool.close()
