from __future__ import annotations

import json
import sys
import types
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any

import pytest

# The backend only needs asyncpg when it creates a pool. Inject the minimal optional
# module so these tests exercise it regardless of whether the postgres extra is installed.
sys.modules.setdefault("asyncpg", types.ModuleType("asyncpg"))

from lauren_jobs._types import JobState  # noqa: E402
from lauren_jobs.backends.postgres import PostgresJobBackend  # noqa: E402


class FakeConnection:
    def __init__(self) -> None:
        self.executions: list[tuple[str, tuple[Any, ...]]] = []
        self.rows: dict[str, dict[str, Any]] = {}

    async def execute(self, query: str, *args: Any) -> str:
        self.executions.append((query, args))
        return "UPDATE 0"

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self.executions.append((query, args))
        return self.rows.get(args[0]) if args else None

    async def fetch(self, query: str, *args: Any) -> list[Any]:
        self.executions.append((query, args))
        return []

    @asynccontextmanager
    async def transaction(self):
        yield self


class FakePool:
    def __init__(self, conn: FakeConnection | None = None) -> None:
        self.conn = conn or FakeConnection()
        self.acquired = 0
        self.released = 0
        self.closed = False

    async def acquire(self) -> FakeConnection:
        self.acquired += 1
        return self.conn

    async def release(self, conn: FakeConnection) -> None:
        assert conn is self.conn
        self.released += 1

    async def close(self) -> None:
        self.closed = True


def test_capabilities_table_validation_and_injected_pool_ownership() -> None:
    pool = FakePool()
    backend = PostgresJobBackend(pool=pool)
    assert backend.name == "postgres"
    assert backend.shared and backend.supports_workers
    with pytest.raises(ValueError, match="simple SQL identifier"):
        PostgresJobBackend(pool=pool, table="bad; drop table jobs")


async def test_initialize_creates_table_index_once_and_close_keeps_injected_pool() -> None:
    pool = FakePool()
    backend = PostgresJobBackend(pool=pool, table="jobs")
    await backend.initialize()
    assert backend._ready
    assert len(pool.conn.executions) == 2
    assert "CREATE TABLE IF NOT EXISTS jobs" in pool.conn.executions[0][0]
    assert "CREATE INDEX IF NOT EXISTS jobs_fetch_idx" in pool.conn.executions[1][0]
    await backend.close()
    assert not pool.closed
    assert pool.acquired == pool.released == 1


async def test_ensure_without_pool_or_dsn_fails_cleanly() -> None:
    backend = PostgresJobBackend()
    with pytest.raises(ValueError, match="provide a PostgreSQL pool or dsn"):
        await backend.get("missing")


def test_record_decodes_dict_and_json_rows_and_optional_error_fields() -> None:
    backend = PostgresJobBackend(pool=FakePool())
    now = datetime.now(UTC)
    data = {
        "id": "j",
        "name": "Example",
        "queue": "q",
        "payload": "eyJ4IjoxfQ==",
        "enqueued_at": now.isoformat(),
        "max_attempts": 4,
        "priority": 3,
        "result": "6162",
        "cancel_requested": True,
        "payload_version": "2",
        "last_error": {"code": "oops", "type": "ValueError", "message": "bad"},
    }
    for encoded in (data, json.dumps(data)):
        record = backend._record(
            {
                "data": encoded,
                "state": "dead",
                "attempt": 2,
                "finished_at": now,
                "worker_id": "w",
                "lease_expires_at": now,
            }
        )
        assert record.state is JobState.DEAD
        assert record.payload_json == b'{"x":1}'
        assert record.result == b"ab"
        assert record.cancel_requested
        assert record.payload_version == 2
        assert record.last_error is not None and record.last_error.at is None


async def test_push_rejects_duplicate_ids_before_writing_and_releases_connection() -> None:
    from lauren_jobs._types import JobEnvelope

    now = datetime.now(UTC)
    env = JobEnvelope("same", "N", "q", b"{}", now)
    pool = FakePool()
    backend = PostgresJobBackend(pool=pool)
    await backend.initialize()
    setup_count = len(pool.conn.executions)
    with pytest.raises(ValueError, match="duplicate job id"):
        await backend.push([env, env])
    assert len(pool.conn.executions) == setup_count
    assert pool.acquired == pool.released == 1


async def test_empty_fetch_returns_without_database_transaction() -> None:
    pool = FakePool()
    backend = PostgresJobBackend(pool=pool)
    await backend.initialize()
    setup_count = len(pool.conn.executions)
    assert await backend.fetch([], limit=1, lease=20, worker_id="w") == []
    assert len(pool.conn.executions) == setup_count


class ScriptedConnection(FakeConnection):
    """Fake asyncpg connection whose query responses can be scripted by operation."""

    def __init__(self) -> None:
        super().__init__()
        self.fetch_rows: list[Any] = []
        self.fetchone_rows: list[Any] = []
        self.execute_result = "UPDATE 0"

    async def execute(self, query: str, *args: Any) -> str:
        self.executions.append((query, args))
        return self.execute_result

    async def fetch(self, query: str, *args: Any) -> list[Any]:
        self.executions.append((query, args))
        return self.fetch_rows.pop(0) if self.fetch_rows else []

    async def fetchrow(self, query: str, *args: Any) -> Any:
        self.executions.append((query, args))
        return self.fetchone_rows.pop(0) if self.fetchone_rows else None


def _row(
    env: Any, *, state: str = "queued", attempt: int = 0, worker: str | None = None
) -> dict[str, Any]:
    return {
        "id": env.id,
        "queue": env.queue,
        "state": state,
        "attempt": attempt,
        "data": PostgresJobBackend._data(env),
        "finished_at": None,
        "worker_id": worker,
        "lease_expires_at": None,
    }


async def test_owned_pool_is_created_on_demand_and_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    import lauren_jobs.backends.postgres as postgres

    pool = FakePool()
    calls: list[str] = []

    async def create_pool(dsn: str) -> FakePool:
        calls.append(dsn)
        return pool

    monkeypatch.setattr(postgres.asyncpg, "create_pool", create_pool, raising=False)
    backend = PostgresJobBackend(dsn="postgres://fake")
    await backend.initialize()
    await backend.close()
    assert calls == ["postgres://fake"]
    assert pool.closed and backend._pool is None and not backend._ready


async def test_push_unique_inserts_and_returns_existing_or_rejects() -> None:
    from lauren_jobs._types import JobEnvelope

    conn = ScriptedConnection()
    backend = PostgresJobBackend(pool=FakePool(conn))
    now = datetime.now(UTC)
    env = JobEnvelope("u1", "N", "q", b"{}", now, unique_key="key", unique_ttl=30)
    assert await backend.push_unique([env]) == ["u1"]
    assert any("pg_advisory_xact_lock" in q for q, _ in conn.executions)
    conn.fetchone_rows.append({"id": "prior"})
    assert await backend.push_unique([env]) == ["prior"]
    rejecting = JobEnvelope(
        "u2", "N", "q", b"{}", now, unique_key="key", unique_on_conflict="reject"
    )
    conn.fetchone_rows.append({"id": "prior"})
    with pytest.raises(ValueError, match="active unique job"):
        await backend.push_unique([rejecting])


async def test_fetch_leases_rows_enforces_concurrency_and_limit() -> None:
    from lauren_jobs._types import JobEnvelope

    conn = ScriptedConnection()
    backend = PostgresJobBackend(pool=FakePool(conn))
    await backend.initialize()
    now = datetime.now(UTC)
    one = JobEnvelope("a", "A", "q", b'{"a":1}', now, lease=9)
    two = JobEnvelope("b", "B", "q", b"{}", now, max_concurrency=1)
    conn.fetch_rows = [[{"name": "B", "n": 1}], [_row(one), _row(two)]]
    fetched = await backend.fetch(["q"], limit=2, lease=30, worker_id="worker")
    assert [e.id for e in fetched] == ["a"]
    assert fetched[0].attempt == 1 and fetched[0].payload == b'{"a":1}'
    updates = [args for query, args in conn.executions if "SET state='running'" in query]
    assert len(updates) == 1 and updates[0][1] == "worker"


async def test_transition_complete_fail_and_cancel_paths() -> None:
    from lauren_jobs._types import JobError

    conn = ScriptedConnection()
    backend = PostgresJobBackend(pool=FakePool(conn))
    await backend.initialize()
    now = datetime.now(UTC)
    env = __import__("lauren_jobs._types", fromlist=["JobEnvelope"]).JobEnvelope(
        "x", "N", "q", b"{}", now
    )
    running = _row(env, state="running", attempt=1, worker="w")
    conn.fetchone_rows.append(running)
    assert await backend.complete("x", worker_id="w", attempt=1, result=b"ok")
    conn.fetchone_rows.append(None)
    assert not await backend.complete("x", worker_id="w", attempt=1)
    conn.fetchone_rows.append(running)
    assert (
        await backend.fail(
            "x", worker_id="w", attempt=1, error=JobError("x", "E", "bad"), retry_at=None
        )
        is JobState.DEAD
    )
    conn.fetchone_rows.append({**running, "data": {**running["data"], "cancel_requested": True}})
    assert await backend._transition("x", "w", 1, "queued")
    assert any("SET state=$2" in q for q, _ in conn.executions)


async def test_heartbeat_cancel_lost_cancel_and_scheduled_maintenance() -> None:
    from lauren_jobs._types import JobEnvelope

    conn = ScriptedConnection()
    backend = PostgresJobBackend(pool=FakePool(conn))
    await backend.initialize()
    now = datetime.now(UTC)
    env = JobEnvelope("x", "N", "q", b"{}", now)
    conn.fetchone_rows = [{"attempt": 1}, {"data": {"cancel_requested": True}}, None, None]
    result = await backend.heartbeat(["x", "missing"], lease=5, worker_id="w")
    assert result.cancel_requested == frozenset({"x"}) and result.lost == frozenset({"missing"})
    conn.fetchone_rows.append(_row(env, state="scheduled"))
    assert await backend.cancel("x")
    conn.fetchone_rows.append(None)
    assert not await backend.cancel("missing")
    conn.execute_result = "UPDATE 3"
    assert await backend.promote_scheduled(now) == 3
    assert await backend.requeue_dead(["x", "x"]) == 3


async def test_dead_stats_and_get_mapping() -> None:
    from lauren_jobs._types import JobEnvelope

    conn = ScriptedConnection()
    backend = PostgresJobBackend(pool=FakePool(conn))
    await backend.initialize()
    env = JobEnvelope("x", "N", "q", b"{}", datetime.now(UTC))
    row = _row(env, state="dead", attempt=2)
    conn.fetch_rows = [[row], [{"queue": "q", "state": "dead", "n": 2}]]
    assert (await backend.dead(name="N"))[0].id == "x"
    assert await backend.stats() == {
        "q": {"scheduled": 0, "queued": 0, "running": 0, "succeeded": 0, "dead": 2, "cancelled": 0}
    }
    conn.fetchone_rows.append(row)
    record = await backend.get("x")
    assert record is not None and record.state is JobState.DEAD
