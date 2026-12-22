"""PostgreSQL-backed shared job storage using asyncpg (``pip install "lauren-jobs[postgres]"``).

Rows are leased with ``FOR UPDATE SKIP LOCKED``, so workers neither block each
other nor receive the same delivery. Leases, due times and uniqueness windows are
measured with the **database clock**: a worker whose own clock is wrong cannot
steal a lease or start a job early. Every operation is one transaction; a caller
cancelled half-way leaves nothing leased.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any

from .._types import HeartbeatResult, JobEnvelope, JobError, JobRecord, JobState
from ._shared import check_keep_results, require_aware, unique_digest

try:
    import asyncpg
except ImportError as exc:  # pragma: no cover - optional extra
    raise ImportError("PostgresJobBackend requires asyncpg; install lauren-jobs[postgres]") from exc

#: PostgreSQL truncates identifiers at 63 bytes; the longest suffix added below is 13.
_TABLE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,49}\Z")
_BATCH = 500
_PRUNE_EVERY = 100
_LEADER = "leader"

_ENVELOPE_COLUMNS = (
    "id, name, queue, payload, enqueued_at, max_attempts, priority, run_at, attempt, unique_key, "
    "request_id, traceparent, lease_seconds, unique_ttl, unique_on_conflict, v, payload_version, "
    "max_concurrency"
)


class PostgresJobBackend:
    """A durable, shared backend on PostgreSQL 14 or newer; pass an ``asyncpg`` pool or a ``dsn``.

    A pool created from ``dsn`` is closed with the app; an injected ``pool`` stays
    yours. ``table`` names the job table; ``<table>_unique`` and
    ``<table>_scheduler`` sit beside it, so apps using different tables are fully
    independent. The tables are created on first use. Pass ``create_tables=False``
    when the application role may not run DDL, and apply :meth:`schema_sql` from a
    migration instead.
    """

    name = "postgres"
    shared = True
    supports_workers = True

    def __init__(
        self,
        pool: Any = None,
        *,
        dsn: str | None = None,
        table: str = "lauren_jobs",
        create_tables: bool = True,
    ) -> None:
        if (pool is None) == (not dsn):
            raise ValueError("provide a PostgreSQL pool or dsn (exactly one)")
        if not isinstance(table, str) or not _TABLE_NAME.match(table):
            raise ValueError(
                "table must be a simple SQL identifier (ASCII letters, digits and underscores, at "
                f"most 50 characters, not starting with a digit), got {table!r}"
            )
        self._pool = pool
        self._owns_pool = pool is None
        self._dsn = dsn
        self._name = table
        self._t = f'"{table}"'
        self._uniq = f'"{table}_unique"'
        self._sched = f'"{table}_scheduler"'
        self._create_tables = create_tables
        self._ready = False
        self._setup = asyncio.Lock()
        self._keep_results = 10_000
        self._until_prune = 1  # the first finished job prunes, so short-lived workers do it too

    def set_keep_results(self, limit: int) -> None:
        """Set the number of succeeded/cancelled job records retained."""
        self._keep_results = check_keep_results(limit)
        self._until_prune = 1

    # -- lifecycle -------------------------------------------------------

    @classmethod
    def schema_sql(cls, table: str = "lauren_jobs") -> str:
        """The DDL this backend needs, for deployments that run migrations themselves."""
        if not _TABLE_NAME.match(table):
            raise ValueError(f"table must be a simple SQL identifier, got {table!r}")
        return f"""
CREATE TABLE IF NOT EXISTS "{table}" (
    id text PRIMARY KEY,
    seq bigint GENERATED ALWAYS AS IDENTITY,
    name text NOT NULL,
    queue text NOT NULL,
    state text NOT NULL,
    priority bigint NOT NULL,
    payload bytea NOT NULL,
    payload_version integer NOT NULL,
    v integer NOT NULL,
    enqueued_at timestamptz NOT NULL,
    run_at timestamptz,
    started_at timestamptz,
    finished_at timestamptz,
    attempt integer NOT NULL,
    max_attempts integer NOT NULL,
    max_concurrency integer,
    lease_seconds double precision,
    worker_id text,
    lease_expires_at timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    last_error text,
    result bytea,
    unique_key text,
    unique_ttl double precision,
    unique_on_conflict text NOT NULL,
    request_id text,
    traceparent text
);
CREATE INDEX IF NOT EXISTS "{table}_ready" ON "{table}" (queue, priority DESC, seq)
    WHERE state = 'queued' AND max_concurrency IS NULL;
CREATE INDEX IF NOT EXISTS "{table}_capped" ON "{table}" (queue, name, priority DESC, seq)
    WHERE state = 'queued' AND max_concurrency IS NOT NULL;
CREATE INDEX IF NOT EXISTS "{table}_due" ON "{table}" (run_at) WHERE state = 'scheduled';
CREATE INDEX IF NOT EXISTS "{table}_leases" ON "{table}" (lease_expires_at)
    WHERE state = 'running';
CREATE INDEX IF NOT EXISTS "{table}_finished" ON "{table}" (finished_at DESC, seq DESC)
    WHERE state IN ('succeeded', 'cancelled');
CREATE INDEX IF NOT EXISTS "{table}_dead" ON "{table}" (finished_at DESC, seq DESC)
    WHERE state = 'dead';
CREATE TABLE IF NOT EXISTS "{table}_unique" (
    digest text PRIMARY KEY,
    job_id text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS "{table}_unique_exp" ON "{table}_unique" (expires_at);
CREATE TABLE IF NOT EXISTS "{table}_scheduler" (
    id text PRIMARY KEY,
    token text,
    expires_at timestamptz,
    occurrence timestamptz
);
"""

    async def _ensure(self) -> Any:
        """The pool, connected and with its tables in place."""
        if self._ready:
            return self._pool
        async with self._setup:  # concurrent first calls must not build two pools
            if self._ready:
                return self._pool
            if self._pool is None:
                self._pool = await asyncpg.create_pool(
                    self._dsn, min_size=1, max_size=10, command_timeout=60
                )
            if self._create_tables:
                async with self._pool.acquire() as conn, conn.transaction():
                    # CREATE ... IF NOT EXISTS still races between processes: serialise it.
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        f"lauren-jobs:ddl:{self._name}",
                    )
                    if await conn.fetchval("SELECT to_regclass($1)", self._sched) is None:
                        await conn.execute(self.schema_sql(self._name))
            self._ready = True
            return self._pool

    async def initialize(self) -> None:
        """Connect and create the tables and indexes (safe to repeat)."""
        await self._ensure()

    async def startup(self) -> None:
        """Connect when the app starts, so a bad DSN or missing privilege fails there."""
        await self._ensure()

    async def aclose(self) -> None:
        """Close the pool this backend created; an injected pool stays open."""
        async with self._setup:
            if self._owns_pool and self._pool is not None:
                pool, self._pool, self._ready = self._pool, None, False
                await pool.close()

    @asynccontextmanager
    async def _connection(self) -> AsyncGenerator[Any, None]:
        pool = await self._ensure()
        async with pool.acquire() as conn:
            yield conn

    @asynccontextmanager
    async def _transaction(self) -> AsyncGenerator[Any, None]:
        # READ COMMITTED explicitly: each statement after taking a lock must see fresh rows.
        async with self._connection() as conn, conn.transaction(isolation="read_committed"):
            yield conn

    # -- encoding --------------------------------------------------------

    @staticmethod
    def _envelope(row: Any) -> JobEnvelope:
        return JobEnvelope(
            id=row["id"],
            name=row["name"],
            queue=row["queue"],
            payload=bytes(row["payload"]),
            enqueued_at=row["enqueued_at"],
            max_attempts=row["max_attempts"],
            priority=row["priority"],
            run_at=row["run_at"],
            attempt=row["attempt"],
            unique_key=row["unique_key"],
            request_id=row["request_id"],
            traceparent=row["traceparent"],
            lease=row["lease_seconds"],
            unique_ttl=row["unique_ttl"],
            unique_on_conflict=row["unique_on_conflict"],
            v=row["v"],
            payload_version=row["payload_version"],
            max_concurrency=row["max_concurrency"],
        )

    @staticmethod
    def _record(row: Any) -> JobRecord:
        error: JobError | None = None
        if row["last_error"]:
            data = json.loads(row["last_error"])
            at = data.get("at")
            error = JobError(
                data["code"],
                data["type"],
                data["message"],
                data.get("traceback"),
                None if at is None else datetime.fromisoformat(at),
            )
        return JobRecord(
            id=row["id"],
            name=row["name"],
            queue=row["queue"],
            state=JobState(row["state"]),
            attempt=row["attempt"],
            max_attempts=row["max_attempts"],
            priority=row["priority"],
            enqueued_at=row["enqueued_at"],
            run_at=row["run_at"],
            started_at=row["started_at"],
            finished_at=row["finished_at"],
            last_error=error,
            worker_id=row["worker_id"],
            lease_expires_at=row["lease_expires_at"],
            cancel_requested=row["cancel_requested"],
            payload_json=bytes(row["payload"]),
            result=None if row["result"] is None else bytes(row["result"]),
            request_id=row["request_id"],
            traceparent=row["traceparent"],
            payload_version=row["payload_version"],
        )

    # -- enqueueing ------------------------------------------------------

    async def _insert(self, conn: Any, envelopes: Sequence[JobEnvelope]) -> None:
        try:
            await conn.executemany(
                f"INSERT INTO {self._t} ({_ENVELOPE_COLUMNS}, state) VALUES "
                "($1, $2, $3, $4, $5, $6, $7, $8::timestamptz, $9, $10, $11, $12, $13, $14, $15, $16, "
                "$17, $18, CASE WHEN $8::timestamptz > now() THEN 'scheduled' ELSE 'queued' END)",
                [
                    (
                        env.id,
                        env.name,
                        env.queue,
                        env.payload,
                        env.enqueued_at,
                        env.max_attempts,
                        env.priority,
                        env.run_at,
                        env.attempt,
                        env.unique_key,
                        env.request_id,
                        env.traceparent,
                        env.lease,
                        env.unique_ttl,
                        env.unique_on_conflict,
                        env.v,
                        env.payload_version,
                        env.max_concurrency,
                    )
                    for env in envelopes
                ],
            )
        except asyncpg.UniqueViolationError as exc:
            raise ValueError("push() got a job id that already exists") from exc

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        if envelopes:
            async with self._transaction() as conn:
                await self._insert(conn, envelopes)

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        """Atomically enqueue a batch with TTL-scoped ``(job name, key)`` uniqueness."""
        if not envelopes:
            return []
        digests = [unique_digest(env) for env in envelopes]
        resolved = [env.id for env in envelopes]
        # Claim in digest order: two batches with the same keys then never deadlock.
        order = sorted(
            (digest, index) for index, digest in enumerate(digests) if digest is not None
        )
        async with self._transaction() as conn:
            for digest, index in order:
                env = envelopes[index]
                owner = await self._claim(conn, digest, env)
                if owner != env.id:
                    if env.unique_on_conflict == "reject":
                        raise ValueError(
                            f"unique job conflict for {env.name!r} key {env.unique_key!r}"
                        )
                    resolved[index] = owner
            await self._insert(
                conn,
                [env for env, owner in zip(envelopes, resolved, strict=True) if owner == env.id],
            )
        await self._maybe_prune()
        return resolved

    async def _claim(self, conn: Any, digest: str, env: JobEnvelope) -> str:
        """Open the uniqueness window for ``env``, or return the job that already holds it."""
        while True:
            owner = await conn.fetchval(
                f"INSERT INTO {self._uniq} AS u (digest, job_id, expires_at) "
                "VALUES ($1, $2, clock_timestamp() + make_interval(secs => $3)) "
                "ON CONFLICT (digest) DO UPDATE SET job_id = EXCLUDED.job_id, "
                "expires_at = EXCLUDED.expires_at WHERE u.expires_at <= clock_timestamp() "
                "RETURNING job_id",
                digest,
                env.id,
                env.unique_ttl,
            )
            if owner is None:
                owner = await conn.fetchval(
                    f"SELECT job_id FROM {self._uniq} WHERE digest = $1", digest
                )
            if owner is not None:  # None: the window expired and was pruned in between
                return str(owner)

    # -- leasing ---------------------------------------------------------

    async def _reclaim(self, conn: Any) -> None:
        await conn.execute(
            f"""
WITH expired AS MATERIALIZED (
    SELECT id FROM {self._t} WHERE state = 'running' AND lease_expires_at <= now()
    ORDER BY lease_expires_at LIMIT 100 FOR UPDATE SKIP LOCKED
)
UPDATE {self._t} AS j SET
    state = CASE WHEN j.cancel_requested THEN 'cancelled'
        WHEN j.attempt >= j.max_attempts THEN 'dead' ELSE 'queued' END,
    finished_at = CASE WHEN j.cancel_requested OR j.attempt >= j.max_attempts THEN now() END,
    last_error = json_build_object('code', 'lease_expired', 'type', 'LeaseExpired', 'at', now(),
        'message', 'the lease of attempt ' || j.attempt || ' expired on worker '
            || COALESCE(j.worker_id, '?'))::text,
    worker_id = NULL, lease_expires_at = NULL
FROM expired WHERE j.id = expired.id"""
        )

    async def _capped_names(self, conn: Any, queue: str) -> list[str]:
        """Job types with a ``max_concurrency`` waiting in ``queue`` (one index probe per type)."""
        waiting = (
            f"SELECT name FROM {self._t} WHERE queue = $1 AND state = 'queued' "
            "AND max_concurrency IS NOT NULL"
        )
        rows = await conn.fetch(
            f"WITH RECURSIVE n AS ((({waiting}) ORDER BY name LIMIT 1) UNION ALL "
            f"SELECT ({waiting} AND name > n.name ORDER BY name LIMIT 1) FROM n "
            "WHERE n.name IS NOT NULL) SELECT name FROM n WHERE name IS NOT NULL",
            queue,
        )
        return [row["name"] for row in rows]

    async def _candidates(self, conn: Any, queue: str, limit: int) -> list[str]:
        """Lock and return the ids to lease from one queue, best first."""
        columns = f"SELECT id, priority, seq, max_concurrency FROM {self._t}"
        capped = await self._capped_names(conn, queue)
        if capped:
            # Counting running jobs and leasing another must be one step across workers.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"lauren-jobs:cap:{self._name}",
            )
        rows = list(
            await conn.fetch(
                f"{columns} WHERE queue = $1 AND state = 'queued' AND max_concurrency IS NULL "
                "ORDER BY priority DESC, seq LIMIT $2 FOR UPDATE SKIP LOCKED",
                queue,
                limit,
            )
        )
        for name in capped:
            running = await conn.fetchval(
                f"SELECT count(*) FROM {self._t} WHERE state = 'running' AND name = $1", name
            )
            waiting = await conn.fetch(
                f"{columns} WHERE queue = $1 AND name = $2 AND state = 'queued' "
                "AND max_concurrency IS NOT NULL "
                "ORDER BY priority DESC, seq LIMIT $3 FOR UPDATE SKIP LOCKED",
                queue,
                name,
                limit,
            )
            for row in waiting:
                if running >= row["max_concurrency"]:
                    break
                rows.append(row)
                running += 1
        rows.sort(key=lambda row: (-row["priority"], row["seq"]))
        return [row["id"] for row in rows[:limit]]

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        if limit < 1 or not queues:
            return []
        leased: list[JobEnvelope] = []
        async with self._transaction() as conn:
            await self._reclaim(conn)
            for queue in dict.fromkeys(queues):
                if len(leased) >= limit:
                    break
                ids = await self._candidates(conn, queue, limit - len(leased))
                if not ids:
                    continue
                rows = await conn.fetch(
                    f"UPDATE {self._t} SET state = 'running', attempt = attempt + 1, worker_id = $2, "
                    "started_at = clock_timestamp(), lease_expires_at = clock_timestamp() "
                    "+ make_interval(secs => COALESCE(lease_seconds, $3)) "
                    f"WHERE id = ANY($1::text[]) RETURNING {_ENVELOPE_COLUMNS}",
                    ids,
                    worker_id,
                    float(lease),
                )
                by_id = {row["id"]: row for row in rows}
                leased.extend(self._envelope(by_id[job_id]) for job_id in ids)
        return leased

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        if not job_ids:
            return HeartbeatResult()
        async with self._connection() as conn:
            rows = await conn.fetch(
                f"UPDATE {self._t} SET lease_expires_at = clock_timestamp() "
                "+ make_interval(secs => COALESCE(lease_seconds, $3)) "
                "WHERE id = ANY($1::text[]) AND state = 'running' AND worker_id = $2 "
                "RETURNING id, cancel_requested",
                list(job_ids),
                worker_id,
                float(lease),
            )
        held = {row["id"]: row["cancel_requested"] for row in rows}
        return HeartbeatResult(
            cancel_requested=frozenset(job_id for job_id, flag in held.items() if flag),
            lost=frozenset(job_id for job_id in job_ids if job_id not in held),
        )

    # -- finishing -------------------------------------------------------

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        async with self._connection() as conn:
            done = await conn.fetchval(
                f"UPDATE {self._t} SET state = 'succeeded', finished_at = now(), worker_id = NULL, "
                "lease_expires_at = NULL, result = $4 "
                "WHERE id = $1 AND state = 'running' AND worker_id = $2 AND attempt = $3 RETURNING id",
                job_id,
                worker_id,
                attempt,
                result,
            )
        if done is None:
            return False
        await self._maybe_prune()
        return True

    async def fail(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt: int,
        error: JobError,
        retry_at: datetime | None,
    ) -> JobState | None:
        # ASCII JSON in a text column: a NUL byte in a message stays the escape \\u0000,
        # which jsonb would reject (and the failure could then never be recorded).
        data = json.dumps(
            {
                "code": error.code,
                "type": error.type,
                "message": error.message,
                "traceback": error.traceback,
                "at": None if error.at is None else error.at.isoformat(),
            }
        )
        async with self._connection() as conn:
            state = await conn.fetchval(
                f"""
UPDATE {self._t} SET
    state = CASE WHEN cancel_requested THEN 'cancelled' WHEN $5::timestamptz IS NULL THEN 'dead'
        WHEN $5::timestamptz > now() THEN 'scheduled' ELSE 'queued' END,
    finished_at = CASE WHEN cancel_requested OR $5::timestamptz IS NULL THEN now() END,
    run_at = COALESCE($5::timestamptz, run_at),
    last_error = $4, worker_id = NULL, lease_expires_at = NULL
WHERE id = $1 AND state = 'running' AND worker_id = $2 AND attempt = $3
RETURNING state""",
                job_id,
                worker_id,
                attempt,
                data,
                retry_at,
            )
        return None if state is None else JobState(state)

    async def release(self, job_ids: Sequence[str], *, worker_id: str) -> int:
        if not job_ids:
            return 0
        async with self._connection() as conn:
            rows = await conn.fetch(
                f"UPDATE {self._t} SET "
                "state = CASE WHEN cancel_requested THEN 'cancelled' ELSE 'queued' END, "
                "finished_at = CASE WHEN cancel_requested THEN now() END, "
                "attempt = GREATEST(attempt - 1, 0), worker_id = NULL, lease_expires_at = NULL "
                "WHERE id = ANY($1::text[]) AND state = 'running' AND worker_id = $2 RETURNING id",
                list(job_ids),
                worker_id,
            )
        return len(rows)

    async def cancel(self, job_id: str) -> bool:
        async with self._connection() as conn:
            state = await conn.fetchval(
                f"UPDATE {self._t} SET "
                "cancel_requested = cancel_requested OR state = 'running', "
                "finished_at = CASE WHEN state = 'running' THEN NULL ELSE now() END, "
                "state = CASE WHEN state = 'running' THEN state ELSE 'cancelled' END "
                "WHERE id = $1 AND state IN ('queued', 'scheduled', 'running') RETURNING state",
                job_id,
            )
        if state == JobState.CANCELLED.value:
            await self._maybe_prune()
        return state is not None

    async def _maybe_prune(self) -> None:
        """Every so often, drop finished jobs beyond ``keep_results`` and closed uniqueness windows."""
        self._until_prune -= 1
        if self._until_prune > 0:
            return
        self._until_prune = max(1, min(_PRUNE_EVERY, self._keep_results // 10))
        # Housekeeping only: its failure must not turn a recorded result into an error.
        with contextlib.suppress(asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
            await self.prune()

    async def prune(self) -> int:
        """Apply retention now; return how many finished jobs were removed."""
        removed = 0
        while True:
            async with self._connection() as conn:
                rows = await conn.fetch(
                    f"WITH old AS MATERIALIZED (SELECT id FROM {self._t} "
                    "WHERE state IN ('succeeded', 'cancelled') ORDER BY finished_at DESC, seq DESC "
                    f"OFFSET $1 LIMIT {_BATCH} FOR UPDATE SKIP LOCKED) "
                    f"DELETE FROM {self._t} AS j USING old WHERE j.id = old.id RETURNING j.id",
                    self._keep_results,
                )
                windows = await conn.fetch(
                    f"WITH old AS MATERIALIZED (SELECT digest FROM {self._uniq} "
                    f"WHERE expires_at <= now() LIMIT {_BATCH} FOR UPDATE SKIP LOCKED) "
                    f"DELETE FROM {self._uniq} AS u USING old WHERE u.digest = old.digest "
                    "RETURNING u.digest"
                )
            removed += len(rows)
            if len(rows) < _BATCH and len(windows) < _BATCH:
                return removed

    # -- inspection and maintenance --------------------------------------

    async def get(self, job_id: str) -> JobRecord | None:
        async with self._connection() as conn:
            row = await conn.fetchrow(f"SELECT * FROM {self._t} WHERE id = $1", job_id)
        return None if row is None else self._record(row)

    async def promote_scheduled(self, now: datetime) -> int:
        """Queue due jobs: due by ``now`` *and* by the database clock, so a fast worker clock is harmless."""
        total = 0
        while True:
            async with self._transaction() as conn:
                if total == 0:
                    await self._reclaim(conn)
                rows = await conn.fetch(
                    f"WITH due AS MATERIALIZED (SELECT id FROM {self._t} "
                    "WHERE state = 'scheduled' AND run_at <= LEAST($1::timestamptz, now()) "
                    f"ORDER BY run_at LIMIT {_BATCH} FOR UPDATE SKIP LOCKED) "
                    f"UPDATE {self._t} AS j SET state = 'queued' FROM due WHERE j.id = due.id "
                    "RETURNING j.id",
                    now,
                )
            total += len(rows)
            if len(rows) < _BATCH:
                return total

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        async with self._connection() as conn:
            rows = await conn.fetch(
                f"SELECT * FROM {self._t} WHERE state = 'dead' AND ($1::text IS NULL OR name = $1) "
                "ORDER BY finished_at DESC, seq DESC LIMIT $2",
                name,
                max(limit, 0),
            )
        return [self._record(row) for row in rows]

    async def purge_dead(self) -> int:
        """Remove dead-letter records and return the number deleted."""
        async with self._connection() as conn:
            status = await conn.execute(f"DELETE FROM {self._t} WHERE state = 'dead'")
        return int(status.split()[-1])

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        async with self._connection() as conn:
            status = await conn.execute(
                f"UPDATE {self._t} SET state = 'queued', attempt = 0, finished_at = NULL, "
                "started_at = NULL, run_at = NULL, cancel_requested = false "
                "WHERE id = ANY($1::text[]) AND state = 'dead'",
                list(set(job_ids)),
            )
        return int(status.split()[-1])

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        async with self._connection() as conn:
            rows = await conn.fetch(
                f"SELECT queue, state, count(*) AS n FROM {self._t} "
                "WHERE ($1::text IS NULL OR queue = $1) GROUP BY queue, state",
                queue,
            )
        counts: dict[str, dict[str, int]] = {}
        for row in rows:
            per_state = counts.setdefault(row["queue"], {item.value: 0 for item in JobState})
            per_state[row["state"]] = row["n"]
        return counts

    # -- recurring schedules ---------------------------------------------

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        if ttl <= 0:
            return False
        async with self._connection() as conn:
            row = await conn.fetchval(
                f"INSERT INTO {self._sched} AS s (id, token, expires_at) "
                "VALUES ($1, $2, clock_timestamp() + make_interval(secs => $3)) "
                "ON CONFLICT (id) DO UPDATE SET token = EXCLUDED.token, "
                "expires_at = EXCLUDED.expires_at WHERE s.token IS NULL OR s.token = EXCLUDED.token "
                "OR s.expires_at <= clock_timestamp() RETURNING id",
                _LEADER,
                token,
                float(ttl),
            )
        return row is not None

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        if ttl <= 0:
            return False
        async with self._connection() as conn:
            row = await conn.fetchval(
                f"UPDATE {self._sched} "
                "SET expires_at = clock_timestamp() + make_interval(secs => $3) "
                "WHERE id = $1 AND token = $2 AND expires_at > clock_timestamp() RETURNING id",
                _LEADER,
                token,
                float(ttl),
            )
        return row is not None

    async def release_scheduler_lease(self, token: str) -> bool:
        async with self._connection() as conn:
            row = await conn.fetchval(
                f"UPDATE {self._sched} SET token = NULL, expires_at = NULL "
                "WHERE id = $1 AND token = $2 RETURNING id",
                _LEADER,
                token,
            )
        return row is not None

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        async with self._connection() as conn:
            value: datetime | None = await conn.fetchval(
                f"SELECT occurrence FROM {self._sched} WHERE id = $1", f"cursor:{schedule_id}"
            )
        return value

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None:
        instant = require_aware(occurrence)
        async with self._connection() as conn:
            await conn.execute(
                f"INSERT INTO {self._sched} (id, occurrence) VALUES ($1, $2) "
                "ON CONFLICT (id) DO UPDATE SET occurrence = EXCLUDED.occurrence",
                f"cursor:{schedule_id}",
                instant,
            )

    async def _advance(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope | None, token: str
    ) -> bool:
        instant = require_aware(occurrence)
        async with self._transaction() as conn:
            # The row lock keeps leadership ours until this transaction ends.
            leading = await conn.fetchval(
                f"SELECT id FROM {self._sched} WHERE id = $1 AND token = $2 "
                "AND expires_at > clock_timestamp() FOR UPDATE",
                _LEADER,
                token,
            )
            if leading is None:
                return False
            moved = await conn.fetchval(
                f"INSERT INTO {self._sched} AS s (id, occurrence) VALUES ($1, $2) "
                "ON CONFLICT (id) DO UPDATE SET occurrence = EXCLUDED.occurrence "
                "WHERE s.occurrence < EXCLUDED.occurrence RETURNING id",
                f"cursor:{schedule_id}",
                instant,
            )
            if moved is not None and envelope is not None:
                await self._insert(conn, [envelope])
        return True

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        return await self._advance(schedule_id, occurrence, None, token)

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        return await self._advance(schedule_id, occurrence, envelope, token)
