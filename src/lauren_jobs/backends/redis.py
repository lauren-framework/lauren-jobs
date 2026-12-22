"""Redis-backed shared job storage.

Requires the optional ``redis`` package (redis-py). State-changing operations use
Redis Lua scripts so competing worker processes cannot lease or finish the same
attempt concurrently.
"""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from .._types import HeartbeatResult, JobEnvelope, JobError, JobRecord, JobState

try:
    from redis.asyncio import Redis
except ImportError as exc:  # pragma: no cover - depends on optional extra
    raise ImportError("RedisJobBackend requires redis-py; install lauren-jobs[redis]") from exc


_PUSH_UNIQUE = """
local items=cjson.decode(ARGV[2]); local chosen={}; local resolved={}; local pending={}; local ids={}
for i,item in ipairs(items) do
  if ids[item.id] then return 'DUPLICATE_ID' end
  ids[item.id]=true
  local rowkey=ARGV[1]..':job:'..item.id
  if redis.call('EXISTS',rowkey)==1 then return 'DUPLICATE_ID' end
  local uid=item.unique_id
  if uid and uid ~= cjson.null then
    local ukey=ARGV[1]..':unique:'..uid
    local existing=chosen[ukey] or redis.call('GET',ukey)
    if existing then
      if item.conflict=='reject' then return 'UNIQUE_CONFLICT' end
      resolved[i]=existing
    else
      chosen[ukey]=item.id
      pending[#pending+1]={i=i,item=item,ukey=ukey}
      resolved[i]=item.id
    end
  else
    resolved[i]=item.id
    pending[#pending+1]={i=i,item=item}
  end
end
for _,entry in ipairs(pending) do
  local item=entry.item; local rowkey=ARGV[1]..':job:'..item.id
  redis.call('SET',rowkey,item.row)
  redis.call('ZADD',ARGV[1]..':idx:'..item.state..':'..item.queue,item.score,item.id)
  if entry.ukey then redis.call('SET',entry.ukey,item.id,'PX',item.ttl) end
end
return cjson.encode(resolved)
"""

_PUSH = """
local items=cjson.decode(ARGV[2]); local ids={}
for _,item in ipairs(items) do
  if ids[item.id] or redis.call('EXISTS',ARGV[1]..':job:'..item.id)==1 then return 'DUPLICATE_ID' end
  ids[item.id]=true
end
for _,item in ipairs(items) do
  redis.call('SET',ARGV[1]..':job:'..item.id,item.row)
  redis.call('ZADD',ARGV[1]..':idx:'..item.state..':'..item.queue,item.score,item.id)
end
return 'OK'
"""


# Atomic state transition; the row, fencing token and both indexes change together.
_MUTATE = """
local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
local r=cjson.decode(raw)
if r.state ~= ARGV[1] then return 0 end
if ARGV[2] ~= '' and (r.worker_id ~= ARGV[2] or tonumber(r.attempt) ~= tonumber(ARGV[3]) or not r.lease_expires_at or r.lease_expires_at == cjson.null or r.lease_expires_at <= ARGV[16]) then return 0 end
redis.call('ZREM', KEYS[2], r.id)
local old=r.state; r.state=ARGV[4]
if r.cancel_requested and (ARGV[4] == 'queued' or ARGV[4] == 'scheduled' or ARGV[4] == 'dead') then
  r.state='cancelled'; if ARGV[8] == '' then ARGV[8]=ARGV[11] end
end
if r.state ~= 'running' then r.worker_id=cjson.null elseif ARGV[5] ~= '' then r.worker_id=ARGV[5] end
if ARGV[6] ~= '' then r.attempt=tonumber(ARGV[6]) end
if ARGV[7] ~= '' then r.lease_expires_at=ARGV[7] end
if ARGV[8] ~= '' then r.finished_at=ARGV[8] end
if ARGV[9] ~= '' then r.result=ARGV[9] end
if ARGV[10] ~= '' then r.last_error=cjson.decode(ARGV[10]) end
if ARGV[11] ~= '' then r.run_at=ARGV[11] end
redis.call('SET',KEYS[1],cjson.encode(r))
if ARGV[12] ~= '' and r.state ~= 'cancelled' then redis.call('ZADD',KEYS[3],tonumber(ARGV[12]),r.id) end
if r.state == 'succeeded' or r.state == 'cancelled' then
  redis.call('ZADD',KEYS[4],tonumber(ARGV[15]),r.id)
  local excess=redis.call('ZCARD',KEYS[4])-tonumber(ARGV[13])
  if excess > 0 then
    local evicted=redis.call('ZRANGE',KEYS[4],0,excess-1)
    for _,id in ipairs(evicted) do
      redis.call('ZREM',KEYS[4],id)
      redis.call('DEL',ARGV[14]..id)
    end
  end
end
return 1
"""
_HEARTBEAT = """
local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
local r=cjson.decode(raw)
if r.state ~= 'running' or r.worker_id ~= ARGV[1] or tonumber(r.attempt) ~= tonumber(ARGV[2]) or not r.lease_expires_at or r.lease_expires_at == cjson.null or r.lease_expires_at <= ARGV[4] then return 0 end
r.lease_expires_at=ARGV[3]; redis.call('SET',KEYS[1],cjson.encode(r)); return r.cancel_requested and 2 or 1
"""
_RECLAIM = """
local raw=redis.call('GET',KEYS[1]); if not raw then return 0 end
local r=cjson.decode(raw)
if r.state ~= 'running' or not r.lease_expires_at or r.lease_expires_at > ARGV[1] then return 0 end
redis.call('ZREM',KEYS[2],r.id)
r.worker_id=cjson.null; r.lease_expires_at=cjson.null
r.last_error={code='lease_expired',type='LeaseExpired',message='job lease expired',at=ARGV[1]}
if r.cancel_requested then r.state='cancelled'; r.finished_at=ARGV[1]
elseif tonumber(r.attempt) >= tonumber(r.max_attempts) then r.state='dead'; r.finished_at=ARGV[1]
else r.state='queued'; r.finished_at=cjson.null; redis.call('ZADD',KEYS[3],0,r.id) end
redis.call('SET',KEYS[1],cjson.encode(r)); return 1
"""


# Admission and lease transition happen atomically, preventing workers from
# racing past a per-job-type concurrency cap.
_FETCH = """
local queued=ARGV[1]..':idx:queued:'..ARGV[2]
local running_prefix=ARGV[1]..':idx:running:'
local ids=redis.call('ZRANGE',queued,0,-1)
local running={}
for _,key in ipairs(redis.call('KEYS',running_prefix..'*')) do
  for _,id in ipairs(redis.call('ZRANGE',key,0,-1)) do
    local raw=redis.call('GET',ARGV[1]..':job:'..id)
    if raw then local r=cjson.decode(raw); running[r.name]=(running[r.name] or 0)+1 end
  end
end
local out={}
for _,id in ipairs(ids) do
  if #out < tonumber(ARGV[3]) then
    local rowkey=ARGV[1]..':job:'..id
    local raw=redis.call('GET',rowkey)
    if raw then
      local r=cjson.decode(raw); local cap=tonumber(r.max_concurrency)
      if not cap or cap <= 0 or (running[r.name] or 0) < cap then
        redis.call('ZREM',queued,id)
        r.state='running'; r.worker_id=ARGV[4]
        r.attempt=tonumber(r.attempt)+1
        r.started_at=ARGV[5]; r.lease_expires_at=ARGV[6]
        redis.call('SET',rowkey,cjson.encode(r))
        redis.call('ZADD',ARGV[1]..':idx:running:'..ARGV[2],ARGV[7],id)
        running[r.name]=(running[r.name] or 0)+1
        out[#out+1]=cjson.encode(r)
      end
    end
  end
end
return out
"""


def _dt(value: str | None) -> datetime | None:
    return None if value is None else datetime.fromisoformat(value)


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


class RedisJobBackend:
    """A shared Redis backend. Pass an ``redis.asyncio.Redis`` client or URL."""

    name = "redis"
    shared = True
    supports_workers = True

    def __init__(
        self, client: Any = None, *, url: str | None = None, namespace: str = "lauren-jobs"
    ) -> None:
        if client is None:
            if not url:
                raise ValueError("provide a Redis client or url")
            client = Redis.from_url(url)
        self._redis: Any = client
        self._ns = namespace.rstrip(":")
        self._keep_results = 10_000

    def set_keep_results(self, limit: int) -> None:
        """Set the number of succeeded/cancelled job records retained."""
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
            raise ValueError(f"keep_results must be an integer >= 0, got {limit!r}")
        self._keep_results = limit

    def _row(self, job_id: str) -> str:
        return f"{self._ns}:job:{job_id}"

    def _index(self, state: str, queue: str = "*") -> str:
        return f"{self._ns}:idx:{state}:{queue}"

    @staticmethod
    def _serialize(env: JobEnvelope, state: JobState) -> dict[str, Any]:
        return dict(
            id=env.id,
            name=env.name,
            queue=env.queue,
            payload=base64.b64encode(env.payload).decode("ascii"),
            payload_encoding="base64",
            state=state.value,
            attempt=env.attempt,
            max_attempts=env.max_attempts,
            priority=env.priority,
            enqueued_at=_iso(env.enqueued_at),
            run_at=_iso(env.run_at),
            started_at=None,
            finished_at=None,
            last_error=None,
            worker_id=None,
            lease_expires_at=None,
            cancel_requested=False,
            result=None,
            request_id=env.request_id,
            traceparent=env.traceparent,
            lease=env.lease,
            unique_key=env.unique_key,
            unique_ttl=env.unique_ttl,
            unique_on_conflict=env.unique_on_conflict,
            v=env.v,
            payload_version=env.payload_version,
            max_concurrency=env.max_concurrency,
        )

    @staticmethod
    def _record(r: dict[str, Any]) -> JobRecord:
        err = r.get("last_error")
        error = (
            None
            if err is None
            else JobError(
                err["code"], err["type"], err["message"], err.get("traceback"), _dt(err.get("at"))
            )
        )
        payload = r["payload"]
        result = r.get("result")

        def decode(value: str) -> bytes:
            if r.get("payload_encoding") == "base64":
                return base64.b64decode(value)
            return value.encode()

        return JobRecord(
            id=r["id"],
            name=r["name"],
            queue=r["queue"],
            state=JobState(r["state"]),
            attempt=int(r["attempt"]),
            max_attempts=int(r["max_attempts"]),
            priority=int(r["priority"]),
            enqueued_at=datetime.fromisoformat(r["enqueued_at"]),
            run_at=_dt(r.get("run_at")),
            started_at=_dt(r.get("started_at")),
            finished_at=_dt(r.get("finished_at")),
            last_error=error,
            worker_id=r.get("worker_id"),
            lease_expires_at=_dt(r.get("lease_expires_at")),
            cancel_requested=bool(r.get("cancel_requested")),
            payload_json=decode(payload),
            result=None if result is None else base64.b64decode(result),
            request_id=r.get("request_id"),
            traceparent=r.get("traceparent"),
            payload_version=int(r.get("payload_version", 1)),
        )

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        ids = [e.id for e in envelopes]
        if len(set(ids)) != len(ids):
            raise ValueError("push() got a job id that already exists")
        items = []
        for env in envelopes:
            run_at = env.run_at
            state = (
                JobState.SCHEDULED
                if run_at is not None and run_at > env.enqueued_at
                else JobState.QUEUED
            )
            due = (
                run_at.timestamp()
                if run_at is not None and state is JobState.SCHEDULED
                else -env.priority * 1_000_000_000_000 + env.enqueued_at.timestamp()
            )
            items.append(
                {
                    "id": env.id,
                    "row": json.dumps(self._serialize(env, state)),
                    "state": state.value,
                    "queue": env.queue,
                    "score": due,
                }
            )
        result = await self._redis.eval(
            _PUSH, 0, self._ns, json.dumps(items, separators=(",", ":"))
        )
        if isinstance(result, bytes):
            result = result.decode()
        if result == "DUPLICATE_ID":
            raise ValueError("push() got a job id that already exists")

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        """Atomically enqueue a batch with TTL-scoped ``(job name, key)`` uniqueness."""
        if not envelopes:
            return []
        items: list[dict[str, Any]] = []
        for env in envelopes:
            run_at = env.run_at
            state = (
                JobState.SCHEDULED
                if run_at is not None and run_at > env.enqueued_at
                else JobState.QUEUED
            )
            score = (
                run_at.timestamp()
                if run_at is not None and state is JobState.SCHEDULED
                else -env.priority * 1_000_000_000_000 + env.enqueued_at.timestamp()
            )
            unique_id = (
                hashlib.sha256(f"{env.name}\\0{env.unique_key}".encode()).hexdigest()
                if env.unique_key is not None and env.unique_ttl is not None
                else None
            )
            items.append(
                {
                    "id": env.id,
                    "row": json.dumps(self._serialize(env, state)),
                    "state": state.value,
                    "queue": env.queue,
                    "score": score,
                    "unique_id": unique_id,
                    "ttl": max(1, round((env.unique_ttl or 1) * 1000)),
                    "conflict": env.unique_on_conflict,
                }
            )
        response = await self._redis.eval(
            _PUSH_UNIQUE, 0, self._ns, json.dumps(items, separators=(",", ":"))
        )
        if isinstance(response, bytes):
            response = response.decode()
        if response == "DUPLICATE_ID":
            raise ValueError("push() got a job id that already exists")
        if response == "UNIQUE_CONFLICT":
            raise ValueError("unique job conflict in push_unique() batch")
        return [str(item) for item in json.loads(response)]

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        if limit <= 0:
            return []
        out = []
        now = datetime.now(UTC)
        await self._reclaim_expired(now)
        for queue in dict.fromkeys(queues):
            started = _iso(now)
            # The Lua script accounts for existing runners and leases only jobs
            # whose name still has an available concurrency slot.
            rows = await self._redis.eval(
                _FETCH,
                0,
                self._ns,
                queue,
                limit - len(out),
                worker_id,
                started,
                _iso(now + timedelta(seconds=lease)),
                now.timestamp(),
            )
            for raw in rows:
                row = json.loads(raw)
                row["payload"] = base64.b64decode(row["payload"])
                row["enqueued_at"] = datetime.fromisoformat(row["enqueued_at"])
                row["run_at"] = _dt(row.get("run_at"))
                envelope_data = {
                    k: v for k, v in row.items() if k in JobEnvelope.__dataclass_fields__
                }
                out.append(JobEnvelope(**envelope_data))
        return out

    async def _transition(
        self,
        jid: str,
        old: str,
        new: str,
        *,
        worker: str = "",
        assign_worker: str = "",
        attempt: int = 0,
        new_attempt: int | None = None,
        lease_expires_at: str | None = None,
        finished_at: str | None = None,
        result: str | None = None,
        error: dict[str, Any] | None = None,
        run_at: str | None = None,
    ) -> bool:
        raw = await self._redis.get(self._row(jid))
        if raw is None:
            return False
        r = json.loads(raw)
        queue = r["queue"]
        if new in ("queued", "scheduled"):
            if run_at:
                score = datetime.fromisoformat(run_at).timestamp()
            else:
                score = (
                    -int(r["priority"]) * 1_000_000_000_000
                    + datetime.fromisoformat(r["enqueued_at"]).timestamp()
                )
        else:
            score = datetime.now(UTC).timestamp() if new == "running" else None
        args = [
            old,
            worker,
            str(attempt),
            new,
            assign_worker,
            str(new_attempt) if new_attempt is not None else "",
            lease_expires_at or "",
            finished_at or "",
            result or "",
            json.dumps(error) if error else "",
            run_at or "",
            str(score) if score is not None else "",
            str(self._keep_results),
            f"{self._ns}:job:",
            str(datetime.fromisoformat(finished_at).timestamp()) if finished_at else "0",
            _iso(datetime.now(UTC)),
        ]
        return bool(
            await self._redis.eval(
                _MUTATE,
                4,
                self._row(jid),
                self._index(old, queue),
                self._index(new, queue),
                f"{self._ns}:finished",
                *args,
            )
        )

    async def _reclaim_expired(self, now: datetime) -> None:
        # Running index members are examined and reclaimed atomically by Lua.
        for key in await self._redis.keys(f"{self._ns}:idx:running:*"):
            for jid in await self._redis.zrange(key, 0, -1):
                jid = jid.decode() if isinstance(jid, bytes) else jid
                raw = await self._redis.get(self._row(jid))
                if raw:
                    r = json.loads(raw)
                    state = (
                        "cancelled"
                        if r.get("cancel_requested")
                        else "dead"
                        if int(r["attempt"]) >= int(r["max_attempts"])
                        else "queued"
                    )
                    await self._redis.eval(
                        _RECLAIM, 3, self._row(jid), key, self._index(state, r["queue"]), _iso(now)
                    )

    async def get(self, job_id: str) -> JobRecord | None:
        raw = await self._redis.get(self._row(job_id))
        return None if raw is None else self._record(json.loads(raw))

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        result = {}
        for state in JobState:
            for q in await self._redis.keys(f"{self._ns}:idx:{state.value}:{queue or '*'}"):
                label = q.decode().rsplit(":", 1)[-1]
                result.setdefault(label, {s.value: 0 for s in JobState})[
                    state.value
                ] = await self._redis.zcard(q)
        return result

    async def _change(
        self,
        job_id: str,
        old: JobState,
        new: JobState,
        worker: str = "",
        attempt: int = 0,
        **updates: Any,
    ) -> bool:
        return await self._transition(
            job_id,
            old.value,
            new.value,
            worker=worker,
            attempt=attempt,
            new_attempt=updates.get(
                "attempt", 0 if old is JobState.DEAD and new is JobState.QUEUED else None
            ),
            lease_expires_at=_iso(updates["lease_expires_at"])
            if isinstance(updates.get("lease_expires_at"), datetime)
            else updates.get("lease_expires_at"),
            finished_at=_iso(updates.get("finished_at"))
            if isinstance(updates.get("finished_at"), datetime)
            else updates.get("finished_at"),
            result=updates.get("result"),
        )

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        return await self._transition(
            job_id,
            "running",
            "succeeded",
            worker=worker_id,
            attempt=attempt,
            finished_at=_iso(datetime.now(UTC)),
            result=None if result is None else base64.b64encode(result).decode(),
        )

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
                    "running",
                    "queued",
                    worker=worker_id,
                    attempt=r.attempt,
                    new_attempt=max(r.attempt - 1, 0),
                    lease_expires_at="",
                )
            ):
                n += 1
        return n

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        cancel = set()
        lost = set()
        expires = _iso(datetime.now(UTC) + timedelta(seconds=lease))
        for jid in job_ids:
            r = await self.get(jid)
            if r is None:
                lost.add(jid)
                continue
            status = await self._redis.eval(
                _HEARTBEAT,
                1,
                self._row(jid),
                worker_id,
                str(r.attempt),
                expires,
                _iso(datetime.now(UTC)),
            )
            if status == 0:
                lost.add(jid)
            elif status == 2:
                cancel.add(jid)
        return HeartbeatResult(frozenset(cancel), frozenset(lost))

    async def cancel(self, job_id: str) -> bool:
        r = await self.get(job_id)
        if r is None:
            return False
        if r.state is JobState.RUNNING:
            await self._redis.eval(
                "local x=redis.call('GET',KEYS[1]); if not x then return 0 end; local r=cjson.decode(x); if r.state~='running' then return 0 end; r.cancel_requested=true; redis.call('SET',KEYS[1],cjson.encode(r)); return 1",
                1,
                self._row(job_id),
            )
            return True
        if r.state in (JobState.QUEUED, JobState.SCHEDULED):
            return await self._change(
                job_id, r.state, JobState.CANCELLED, finished_at=_iso(datetime.now(UTC))
            )
        return False

    async def promote_scheduled(self, now: datetime) -> int:
        count = 0
        for key in await self._redis.keys(f"{self._ns}:idx:scheduled:*"):
            for raw in await self._redis.zrangebyscore(key, "-inf", now.timestamp()):
                jid = raw.decode() if isinstance(raw, bytes) else raw
                if await self._change(jid, JobState.SCHEDULED, JobState.QUEUED):
                    count += 1
        return count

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
        error_data = {
            "code": error.code,
            "type": error.type,
            "message": error.message,
            "traceback": error.traceback,
            "at": _iso(error.at),
        }
        ok = await self._transition(
            job_id,
            "running",
            state.value,
            worker=worker_id,
            attempt=attempt,
            finished_at=_iso(now) if state is JobState.DEAD else "",
            error=error_data,
            run_at=_iso(retry_at) if retry_at else "",
        )
        if not ok:
            return None
        record = await self.get(job_id)
        return None if record is None else record.state

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        result = []
        for key in await self._redis.keys(f"{self._ns}:job:*"):
            raw = await self._redis.get(key)
            if raw:
                r = json.loads(raw)
                if r["state"] == "dead" and (name is None or r["name"] == name):
                    result.append(self._record(r))
        return sorted(result, key=lambda r: r.finished_at or r.enqueued_at, reverse=True)[:limit]

    async def purge_dead(self) -> int:
        """Remove dead-letter records and return the number deleted."""
        ids: list[str] = []
        for key in await self._redis.keys(f"{self._ns}:job:*"):
            raw = await self._redis.get(key)
            if not raw:
                continue
            row = json.loads(raw)
            if row.get("state") == "dead":
                ids.append(row["id"])
        if ids:
            await self._redis.delete(*(self._row(job_id) for job_id in ids))
        return len(ids)

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        n = 0
        for jid in dict.fromkeys(job_ids):
            if await self._change(
                jid, JobState.DEAD, JobState.QUEUED, attempt=0, finished_at=None, run_at=None
            ):
                n += 1
        return n

    # Scheduler state is namespaced separately from job rows. Lease updates are
    # token-checked so an expired leader can never release a successor's lease.
    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        key = f"{self._ns}:scheduler:leader"
        return bool(await self._redis.set(key, token, nx=True, px=max(1, round(ttl * 1000))))

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        script = "local v=redis.call('GET',KEYS[1]); if v==ARGV[1] then redis.call('PEXPIRE',KEYS[1],ARGV[2]); return 1 end; return 0"
        return bool(
            await self._redis.eval(
                script, 1, f"{self._ns}:scheduler:leader", token, max(1, round(ttl * 1000))
            )
        )

    async def release_scheduler_lease(self, token: str) -> bool:
        script = "if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end; return 0"
        return bool(await self._redis.eval(script, 1, f"{self._ns}:scheduler:leader", token))

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        value = await self._redis.get(f"{self._ns}:scheduler:cursor:{schedule_id}")
        if value is None:
            return None
        return datetime.fromisoformat(value.decode() if isinstance(value, bytes) else value)

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None:
        await self._redis.set(
            f"{self._ns}:scheduler:cursor:{schedule_id}", occurrence.astimezone(UTC).isoformat()
        )

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        run_at = envelope.run_at
        state = (
            JobState.SCHEDULED
            if run_at is not None and run_at > envelope.enqueued_at
            else JobState.QUEUED
        )
        score = (
            run_at.timestamp()
            if state is JobState.SCHEDULED and run_at
            else -envelope.priority * 1_000_000_000_000 + envelope.enqueued_at.timestamp()
        )
        identity = occurrence.astimezone(UTC).isoformat()
        row = json.dumps(self._serialize(envelope, state))
        script = """
local lease=KEYS[1]; if redis.call('GET',lease)~=ARGV[1] then return 0 end
local marker=KEYS[4]; if redis.call('EXISTS',marker)==1 then return 1 end
local cursor=redis.call('GET',KEYS[3]); if not cursor or ARGV[3]>cursor then
 if redis.call('EXISTS',KEYS[2])==0 then redis.call('SET',KEYS[2],ARGV[4]); redis.call('ZADD',KEYS[5],ARGV[5],ARGV[6]) end
 redis.call('SET',marker,ARGV[6]); redis.call('SET',KEYS[3],ARGV[3])
end
return 1
"""
        result = await self._redis.eval(
            script,
            5,
            f"{self._ns}:scheduler:leader",
            f"{self._ns}:job:{envelope.id}",
            f"{self._ns}:scheduler:cursor:{schedule_id}",
            f"{self._ns}:scheduler:occurrence:{schedule_id}:{identity}",
            f"{self._ns}:idx:{state.value}:{envelope.queue}",
            token,
            identity,
            row,
            score,
            envelope.id,
        )
        return bool(result)

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        if occurrence.tzinfo is None or occurrence.utcoffset() is None:
            raise ValueError("occurrence must be timezone-aware")
        script = """
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
local old=redis.call('GET',KEYS[2]); if not old or ARGV[2]>old then redis.call('SET',KEYS[2],ARGV[2]) end
return 1
"""
        return bool(
            await self._redis.eval(
                script,
                2,
                f"{self._ns}:scheduler:leader",
                f"{self._ns}:scheduler:cursor:{schedule_id}",
                token,
                occurrence.astimezone(UTC).isoformat(),
            )
        )
