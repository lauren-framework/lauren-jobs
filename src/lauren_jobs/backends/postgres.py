"""PostgreSQL-backed shared job storage using asyncpg.

Install ``lauren-jobs[postgres]``. Rows are locked with ``FOR UPDATE SKIP LOCKED``
when leased, so independent workers cannot receive the same delivery.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from .._types import HeartbeatResult, JobEnvelope, JobError, JobRecord, JobState

try:
    import asyncpg
except ImportError as exc:  # pragma: no cover - optional extra
    raise ImportError("PostgresJobBackend requires asyncpg; install lauren-jobs[postgres]") from exc


class PostgresJobBackend:
    """Durable backend backed by a PostgreSQL table; accepts a pool or DSN."""

    name = "postgres"
    shared = True
    supports_workers = True

    def __init__(
        self, pool: Any = None, *, dsn: str | None = None, table: str = "lauren_jobs"
    ) -> None:
        if not table.replace("_", "").isalnum():
            raise ValueError("table must be a simple SQL identifier")
        self._pool = pool
        self._owns_pool = pool is None
        self._dsn = dsn
        self._table = table
        self._ready = False

    @asynccontextmanager
    async def _connection(self) -> Any:
        if self._pool is None:
            if not self._dsn:
                raise ValueError("provide a PostgreSQL pool or dsn")
            self._pool = await asyncpg.create_pool(self._dsn)
        conn = await self._pool.acquire()
        try:
            yield conn
        finally:
            await self._pool.release(conn)

    async def close(self) -> None:
        """Close an internally-created pool; injected pools remain caller-owned."""
        if self._owns_pool and self._pool is not None:
            await self._pool.close()
            self._pool = None
            self._ready = False

    async def initialize(self) -> None:
        """Create the durable job table and its scheduling index (safe to repeat)."""
        async with self._connection() as conn:
            await conn.execute(f"""CREATE TABLE IF NOT EXISTS {self._table} (
                id text PRIMARY KEY, queue text NOT NULL, state text NOT NULL,
                data jsonb NOT NULL, priority integer NOT NULL, enqueued_at timestamptz NOT NULL,
                run_at timestamptz, worker_id text, lease_expires_at timestamptz,
                attempt integer NOT NULL DEFAULT 0, finished_at timestamptz,
                unique_name text, unique_key text, unique_until timestamptz)""")
            await conn.execute(
                f"CREATE INDEX IF NOT EXISTS {self._table}_fetch_idx ON {self._table}(queue,state,priority DESC,enqueued_at)"
            )
        self._ready = True

    async def _ensure(self) -> None:
        if not self._ready:
            await self.initialize()

    @staticmethod
    def _data(env: JobEnvelope) -> dict[str, Any]:
        return {
            "id": env.id,
            "name": env.name,
            "queue": env.queue,
            "payload": base64.b64encode(env.payload).decode("ascii"),
            "enqueued_at": env.enqueued_at.isoformat(),
            "run_at": env.run_at.isoformat() if env.run_at else None,
            "attempt": env.attempt,
            "max_attempts": env.max_attempts,
            "priority": env.priority,
            "unique_key": env.unique_key,
            "unique_ttl": env.unique_ttl,
            "unique_on_conflict": env.unique_on_conflict,
            "request_id": env.request_id,
            "traceparent": env.traceparent,
            "lease": env.lease,
            "v": env.v,
            "payload_version": env.payload_version,
            "max_concurrency": env.max_concurrency,
        }

    def _record(self, row: Any) -> JobRecord:
        d = row["data"] if isinstance(row["data"], dict) else json.loads(row["data"])
        err = d.get("last_error")
        error = (
            JobError(
                err["code"],
                err["type"],
                err["message"],
                err.get("traceback"),
                datetime.fromisoformat(err["at"]) if err.get("at") else None,
            )
            if err
            else None
        )
        return JobRecord(
            d["id"],
            d["name"],
            d["queue"],
            JobState(row["state"]),
            row["attempt"],
            d["max_attempts"],
            d["priority"],
            datetime.fromisoformat(d["enqueued_at"]),
            datetime.fromisoformat(d["run_at"]) if d.get("run_at") else None,
            datetime.fromisoformat(d["started_at"]) if d.get("started_at") else None,
            row["finished_at"],
            error,
            row["worker_id"],
            row["lease_expires_at"],
            bool(d.get("cancel_requested")),
            base64.b64decode(d["payload"]),
            bytes.fromhex(d["result"]) if d.get("result") else None,
            d.get("request_id"),
            d.get("traceparent"),
            payload_version=int(d.get("payload_version", 1)),
        )

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        await self._ensure()
        if len({e.id for e in envelopes}) != len(envelopes):
            raise ValueError("duplicate job id")
        async with self._connection() as c, c.transaction():
            now = datetime.now(UTC)
            for e in envelopes:
                state = JobState.SCHEDULED if e.run_at and e.run_at > now else JobState.QUEUED
                try:
                    await c.execute(
                        f"INSERT INTO {self._table}(id,queue,state,data,priority,enqueued_at,run_at,attempt,unique_name,unique_key,unique_until) VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8,$9,$10,$11)",
                        e.id,
                        e.queue,
                        state.value,
                        json.dumps(self._data(e)),
                        e.priority,
                        e.enqueued_at,
                        e.run_at,
                        e.attempt,
                        e.name,
                        e.unique_key,
                        now + timedelta(seconds=e.unique_ttl) if e.unique_ttl else None,
                    )
                except asyncpg.UniqueViolationError as exc:
                    raise ValueError(f"job id already exists: {e.id}") from exc

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        await self._ensure()
        ids = []
        async with self._connection() as c, c.transaction():
            for e in envelopes:
                if e.unique_key:
                    await c.execute(
                        "SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))",
                        e.name,
                        e.unique_key,
                    )
                old = (
                    await c.fetchrow(
                        f"SELECT id FROM {self._table} WHERE unique_name=$1 AND unique_key=$2 AND unique_until>now() AND state IN ('queued','scheduled','running') FOR UPDATE",
                        e.name,
                        e.unique_key,
                    )
                    if e.unique_key
                    else None
                )
                if old:
                    if e.unique_on_conflict == "reject":
                        raise ValueError("active unique job already exists")
                    ids.append(old["id"])
                    continue
                now = datetime.now(UTC)
                state = JobState.SCHEDULED if e.run_at and e.run_at > now else JobState.QUEUED
                await c.execute(
                    f"INSERT INTO {self._table}(id,queue,state,data,priority,enqueued_at,run_at,attempt,unique_name,unique_key,unique_until) VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8,$9,$10,$11)",
                    e.id,
                    e.queue,
                    state.value,
                    json.dumps(self._data(e)),
                    e.priority,
                    e.enqueued_at,
                    e.run_at,
                    e.attempt,
                    e.name,
                    e.unique_key,
                    now + timedelta(seconds=e.unique_ttl) if e.unique_ttl else None,
                )
                ids.append(e.id)
        return ids

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        await self._ensure()
        if limit <= 0 or not queues:
            return []
        now = datetime.now(UTC)
        out = []
        async with self._connection() as c, c.transaction():
            # Serialize admission decisions across workers; predicate counts are not row-locked.
            await c.execute("SELECT pg_advisory_xact_lock(hashtext($1))", self._table + ":fetch")
            await c.execute(
                f"UPDATE {self._table} SET state=CASE WHEN COALESCE((data->>'cancel_requested')::boolean,false) THEN 'cancelled' WHEN attempt >= (data->>'max_attempts')::int THEN 'dead' ELSE 'queued' END, worker_id=NULL, lease_expires_at=NULL, finished_at=CASE WHEN COALESCE((data->>'cancel_requested')::boolean,false) OR attempt >= (data->>'max_attempts')::int THEN $1 ELSE NULL END, data=data || jsonb_build_object('last_error',jsonb_build_object('code','lease_expired','type','LeaseExpired','message','job lease expired','at',$1)) WHERE state='running' AND lease_expires_at <= $1",
                now,
            )
            running = await c.fetch(
                f"SELECT data->>'name' AS name,count(*) AS n FROM {self._table} WHERE state='running' GROUP BY data->>'name'"
            )
            running_by_name = {r["name"]: r["n"] for r in running}
            rows = await c.fetch(
                f"SELECT * FROM {self._table} WHERE queue=ANY($1::text[]) AND state='queued' ORDER BY array_position($1::text[],queue), priority DESC,enqueued_at FOR UPDATE SKIP LOCKED",
                list(queues),
            )
            for r in rows:
                if len(out) >= limit:
                    break
                d = r["data"] if isinstance(r["data"], dict) else json.loads(r["data"])
                name = d["name"]
                cap = d.get("max_concurrency")
                if cap is not None and running_by_name.get(name, 0) >= cap:
                    continue
                d["attempt"] = r["attempt"] + 1
                d["started_at"] = now.isoformat()
                await c.execute(
                    f"UPDATE {self._table} SET state='running',attempt=attempt+1,worker_id=$2,lease_expires_at=$3,data=$4::jsonb WHERE id=$1",
                    r["id"],
                    worker_id,
                    now + timedelta(seconds=d.get("lease") or lease),
                    json.dumps(d),
                )
                out.append(
                    JobEnvelope(
                        id=d["id"],
                        name=d["name"],
                        queue=d["queue"],
                        payload=base64.b64decode(d["payload"]),
                        enqueued_at=datetime.fromisoformat(d["enqueued_at"]),
                        max_attempts=d["max_attempts"],
                        priority=d["priority"],
                        run_at=datetime.fromisoformat(d["run_at"]) if d.get("run_at") else None,
                        attempt=d["attempt"],
                        unique_key=d.get("unique_key"),
                        request_id=d.get("request_id"),
                        traceparent=d.get("traceparent"),
                        lease=d.get("lease"),
                        unique_ttl=d.get("unique_ttl"),
                        unique_on_conflict=d.get("unique_on_conflict", "ignore"),
                        v=d["v"],
                        payload_version=int(d.get("payload_version", 1)),
                        max_concurrency=d.get("max_concurrency"),
                    )
                )
                running_by_name[name] = running_by_name.get(name, 0) + 1
        return out

    async def get(self, job_id: str) -> JobRecord | None:
        await self._ensure()
        async with self._connection() as c:
            r = await c.fetchrow(f"SELECT * FROM {self._table} WHERE id=$1", job_id)
        return self._record(r) if r else None

    async def _transition(
        self,
        jid: str,
        worker: str,
        attempt: int,
        state: str,
        *,
        data_update: dict[str, Any] | None = None,
        run_at: datetime | None = None,
        finished: datetime | None = None,
        attempt_count: int | None = None,
    ) -> JobState | None:
        await self._ensure()
        async with self._connection() as c, c.transaction():
            r = await c.fetchrow(f"SELECT * FROM {self._table} WHERE id=$1 FOR UPDATE", jid)
            if (
                not r
                or r["state"] != "running"
                or r["worker_id"] != worker
                or r["attempt"] != attempt
            ):
                return None
            d = r["data"] if isinstance(r["data"], dict) else json.loads(r["data"])
            d.update(data_update or {})
            target = (
                JobState.CANCELLED.value
                if d.get("cancel_requested") and state in ("queued", "scheduled", "dead")
                else state
            )
            await c.execute(
                f"UPDATE {self._table} SET state=$2,data=$3::jsonb,worker_id=NULL,lease_expires_at=NULL,run_at=$4,finished_at=$5,attempt=COALESCE($6,attempt) WHERE id=$1",
                jid,
                target,
                json.dumps(d),
                run_at,
                finished,
                attempt_count,
            )
            return JobState(target)

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        state = await self._transition(
            job_id,
            worker_id,
            attempt,
            "succeeded",
            data_update={"result": result.hex() if result is not None else None},
            finished=datetime.now(UTC),
        )
        return state == JobState.SUCCEEDED

    async def fail(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt: int,
        error: JobError,
        retry_at: datetime | None,
    ) -> JobState | None:
        now = datetime.now(UTC)
        state = (
            JobState.DEAD
            if retry_at is None
            else JobState.SCHEDULED
            if retry_at > now
            else JobState.QUEUED
        )
        data = {
            "last_error": {
                "code": error.code,
                "type": error.type,
                "message": error.message,
                "traceback": error.traceback,
                "at": error.at.isoformat() if error.at else None,
            }
        }
        return await self._transition(
            job_id,
            worker_id,
            attempt,
            state.value,
            data_update=data,
            run_at=retry_at,
            finished=now if state is JobState.DEAD else None,
        )

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        cancel = set()
        lost = set()
        now = datetime.now(UTC)
        await self._ensure()
        async with self._connection() as c:
            for jid in job_ids:
                current = await c.fetchrow(f"SELECT attempt FROM {self._table} WHERE id=$1", jid)
                r = await c.fetchrow(
                    f"UPDATE {self._table} SET lease_expires_at=$4 WHERE id=$1 AND state='running' AND worker_id=$2 AND attempt=$3 RETURNING data",
                    jid,
                    worker_id,
                    current["attempt"] if current else -1,
                    now + timedelta(seconds=lease),
                )
                if not r:
                    lost.add(jid)
                elif (r["data"] if isinstance(r["data"], dict) else json.loads(r["data"])).get(
                    "cancel_requested"
                ):
                    cancel.add(jid)
        return HeartbeatResult(frozenset(cancel), frozenset(lost))

    async def release(self, job_ids: Sequence[str], *, worker_id: str) -> int:
        n = 0
        for jid in job_ids:
            r = await self.get(jid)
            if (
                r
                and r.state is JobState.RUNNING
                and r.worker_id == worker_id
                and await self._transition(
                    jid,
                    worker_id,
                    r.attempt,
                    "queued",
                    data_update={"attempt": max(0, r.attempt - 1)},
                    attempt_count=max(0, r.attempt - 1),
                )
            ):
                n += 1
        return n

    async def cancel(self, job_id: str) -> bool:
        await self._ensure()
        async with self._connection() as c, c.transaction():
            r = await c.fetchrow(f"SELECT * FROM {self._table} WHERE id=$1 FOR UPDATE", job_id)
            if not r:
                return False
            d = r["data"] if isinstance(r["data"], dict) else json.loads(r["data"])
            if r["state"] == "running":
                d["cancel_requested"] = True
                await c.execute(
                    f"UPDATE {self._table} SET data=$2::jsonb WHERE id=$1", job_id, json.dumps(d)
                )
                return True
            if r["state"] not in ("queued", "scheduled"):
                return False
            await c.execute(
                f"UPDATE {self._table} SET state='cancelled',finished_at=$2 WHERE id=$1",
                job_id,
                datetime.now(UTC),
            )
            return True

    async def promote_scheduled(self, now: datetime) -> int:
        await self._ensure()
        async with self._connection() as c:
            r = await c.execute(
                f"UPDATE {self._table} SET state='queued' WHERE state='scheduled' AND run_at<=$1",
                now,
            )
        return int(r.split()[-1])

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        await self._ensure()
        async with self._connection() as c:
            rows = await c.fetch(
                f"SELECT * FROM {self._table} WHERE state='dead' AND ($1::text IS NULL OR data->>'name'=$1) ORDER BY finished_at DESC LIMIT $2",
                name,
                limit,
            )
        return [self._record(r) for r in rows]

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        await self._ensure()
        async with self._connection() as c:
            r = await c.execute(
                f"UPDATE {self._table} SET state='queued',attempt=0,finished_at=NULL WHERE id=ANY($1::text[]) AND state='dead'",
                list(set(job_ids)),
            )
        return int(r.split()[-1])

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        await self._ensure()
        async with self._connection() as c:
            rows = await c.fetch(
                f"SELECT queue,state,count(*) n FROM {self._table} WHERE ($1::text IS NULL OR queue=$1) GROUP BY queue,state",
                queue,
            )
        out = {}
        for r in rows:
            out.setdefault(r["queue"], {s.value: 0 for s in JobState})[r["state"]] = r["n"]
        return out

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        await self._ensure()
        async with self._connection() as c, c.transaction():
            await c.execute(
                "CREATE TABLE IF NOT EXISTS lauren_jobs_scheduler (id text PRIMARY KEY, token text, expires_at timestamptz, cursor timestamptz)"
            )
            row = await c.fetchrow(
                "SELECT token,expires_at FROM lauren_jobs_scheduler WHERE id='leader' FOR UPDATE"
            )
            if row and row["expires_at"] and row["expires_at"] > datetime.now(UTC):
                return False
            await c.execute(
                "INSERT INTO lauren_jobs_scheduler(id,token,expires_at) VALUES('leader',$1,$2) ON CONFLICT(id) DO UPDATE SET token=$1,expires_at=$2",
                token,
                datetime.now(UTC) + timedelta(seconds=ttl),
            )
            return True

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        await self._ensure()
        async with self._connection() as c:
            result = await c.execute(
                "UPDATE lauren_jobs_scheduler SET expires_at=$2 WHERE id='leader' AND token=$1 AND expires_at>now()",
                token,
                datetime.now(UTC) + timedelta(seconds=ttl),
            )
        return result.endswith("1")

    async def release_scheduler_lease(self, token: str) -> bool:
        await self._ensure()
        async with self._connection() as c:
            result = await c.execute(
                "UPDATE lauren_jobs_scheduler SET token=NULL,expires_at=NULL WHERE id='leader' AND token=$1",
                token,
            )
        return result.endswith("1")

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        await self._ensure()
        async with self._connection() as c:
            row = await c.fetchrow(
                "SELECT cursor FROM lauren_jobs_scheduler WHERE id=$1", "cursor:" + schedule_id
            )
        return row["cursor"] if row else None

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None:
        await self._ensure()
        async with self._connection() as c:
            await c.execute(
                "INSERT INTO lauren_jobs_scheduler(id,cursor) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET cursor=GREATEST(lauren_jobs_scheduler.cursor,EXCLUDED.cursor)",
                "cursor:" + schedule_id,
                occurrence,
            )

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        await self._ensure()
        async with self._connection() as c, c.transaction():
            lease = await c.fetchrow(
                "SELECT token,expires_at FROM lauren_jobs_scheduler WHERE id='leader' FOR UPDATE"
            )
            if (
                not lease
                or lease["token"] != token
                or not lease["expires_at"]
                or lease["expires_at"] <= datetime.now(UTC)
            ):
                return False
            cursor = await c.fetchrow(
                "SELECT cursor FROM lauren_jobs_scheduler WHERE id=$1 FOR UPDATE",
                "cursor:" + schedule_id,
            )
            if cursor and cursor["cursor"] and cursor["cursor"] >= occurrence.astimezone(UTC):
                return True
            sid = "occurrence:" + schedule_id + ":" + occurrence.astimezone(UTC).isoformat()
            prior = await c.fetchrow(
                "SELECT id FROM lauren_jobs_scheduler WHERE id=$1 FOR UPDATE", sid
            )
            if not prior:
                state = (
                    JobState.SCHEDULED
                    if envelope.run_at and envelope.run_at > datetime.now(UTC)
                    else JobState.QUEUED
                )
                await c.execute(
                    f"INSERT INTO {self._table}(id,queue,state,data,priority,enqueued_at,run_at,attempt) VALUES($1,$2,$3,$4::jsonb,$5,$6,$7,$8) ON CONFLICT(id) DO NOTHING",
                    envelope.id,
                    envelope.queue,
                    state.value,
                    json.dumps(self._data(envelope)),
                    envelope.priority,
                    envelope.enqueued_at,
                    envelope.run_at,
                    envelope.attempt,
                )
                await c.execute(
                    "INSERT INTO lauren_jobs_scheduler(id,token) VALUES($1,$2)", sid, envelope.id
                )
            await c.execute(
                "INSERT INTO lauren_jobs_scheduler(id,cursor) VALUES($1,$2) ON CONFLICT(id) DO UPDATE SET cursor=GREATEST(lauren_jobs_scheduler.cursor,EXCLUDED.cursor)",
                "cursor:" + schedule_id,
                occurrence,
            )
            return True

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        await self._ensure()
        async with self._connection() as c, c.transaction():
            lease = await c.fetchrow(
                "SELECT token,expires_at FROM lauren_jobs_scheduler WHERE id='leader' FOR UPDATE"
            )
            if (
                not lease
                or lease["token"] != token
                or not lease["expires_at"]
                or lease["expires_at"] <= datetime.now(UTC)
            ):
                return False
            await c.execute(
                "INSERT INTO lauren_jobs_scheduler(id,cursor) VALUES($1,$2) "
                "ON CONFLICT(id) DO UPDATE SET cursor=GREATEST(lauren_jobs_scheduler.cursor,EXCLUDED.cursor)",
                "cursor:" + schedule_id,
                occurrence.astimezone(UTC),
            )
            return True
