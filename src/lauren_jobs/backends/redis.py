"""Redis-backed shared job storage (``pip install "lauren-jobs[redis]"``).

Every state change is one Lua script, so a job row, its indexes and the counters
always move together and competing workers can neither lease nor finish the same
attempt twice. Leases, due times and uniqueness windows are measured with the
**Redis server's clock**: a worker whose own clock is wrong cannot steal a lease
or start a job early.

Layout (every key starts with ``{namespace}:``; the braces keep a namespace in
one Redis Cluster slot):

* ``job:<id>``: a hash with the immutable envelope (``env``, JSON) and the live state.
* ``queued:<queue>`` / ``capped:<queue> <name>``: ready jobs, one sorted set per
  queue plus one per ``max_concurrency`` job type, so a saturated type is skipped
  without scanning its backlog. Members are ``<sequence>:<id>`` with score
  ``-priority``: priority first, then exact enqueue order.
* ``scheduled``, ``leases``, ``dead``, ``finished``: sorted sets by time.
* ``running:<name>``: ids being executed, per job type.
* ``counts``: job counts per state and queue. ``unique:<digest>``: open uniqueness windows.
"""

from __future__ import annotations

import base64
import binascii
import json
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

from .._types import HeartbeatResult, JobEnvelope, JobError, JobErrorCode, JobRecord, JobState
from ._shared import (
    check_keep_results,
    envelope_from_json,
    envelope_to_json,
    require_aware,
    unique_digest,
)

try:
    from redis.asyncio import Redis
except ImportError as exc:  # pragma: no cover - depends on optional extra
    raise ImportError("RedisJobBackend requires redis-py; install lauren-jobs[redis]") from exc

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_US = timedelta(microseconds=1)
_BATCH = 500
_PAGE = 200

# KEYS[1] is always the key prefix; ARGV[1] is always the number of finished jobs to keep.
_PRELUDE = """
local P = KEYS[1]
local KEEP = tonumber(ARGV[1])
local time = redis.call('TIME')
local NOW = tonumber(time[1]) * 1000000 + tonumber(time[2])
local FIELDS = {'state','queue','name','prio','seq','cap','attempt','maxa','worker','lease','cancel'}

local function str(n) return string.format('%.0f', n) end

local function count(state, queue, delta)
  local field = state .. ' ' .. queue
  if redis.call('HINCRBY', P .. 'counts', field, delta) == 0 then
    redis.call('HDEL', P .. 'counts', field)
  end
end

local function load(id)
  local values = redis.call('HMGET', P .. 'job:' .. id, unpack(FIELDS))
  if not values[1] then return nil end
  local job = {id = id}
  for i, field in ipairs(FIELDS) do job[field] = values[i] or '' end
  return job
end

local function ready_key(job)
  if job.cap ~= '' then return P .. 'capped:' .. job.queue .. ' ' .. job.name end
  return P .. 'queued:' .. job.queue
end

local function leave(job)
  if job.state == 'queued' then
    local key = ready_key(job)
    redis.call('ZREM', key, job.seq .. ':' .. job.id)
    if job.cap ~= '' and redis.call('EXISTS', key) == 0 then
      redis.call('SREM', P .. 'capnames:' .. job.queue, job.name)
    end
  elseif job.state == 'running' then
    redis.call('ZREM', P .. 'leases', job.id)
    redis.call('SREM', P .. 'running:' .. job.name, job.id)
  elseif job.state == 'scheduled' or job.state == 'dead' then
    redis.call('ZREM', P .. job.state, job.id)
  else
    redis.call('ZREM', P .. 'finished', job.id)
  end
  count(job.state, job.queue, -1)
end

local function trim()
  local excess = redis.call('ZCARD', P .. 'finished') - KEEP
  if excess <= 0 then return end
  for _, id in ipairs(redis.call('ZRANGE', P .. 'finished', 0, math.min(excess, 1000) - 1)) do
    local job = load(id)
    if job then leave(job) else redis.call('ZREM', P .. 'finished', id) end
    redis.call('DEL', P .. 'job:' .. id)
  end
end

-- Put a job (already out of its old index) into `state`; `at` is a due time or lease deadline.
local function enter(job, state, at)
  local row = P .. 'job:' .. job.id
  job.state = state
  redis.call('HSET', row, 'state', state)
  count(state, job.queue, 1)
  if state == 'queued' then
    redis.call('ZADD', ready_key(job), str(-tonumber(job.prio)), job.seq .. ':' .. job.id)
    if job.cap ~= '' then redis.call('SADD', P .. 'capnames:' .. job.queue, job.name) end
  elseif state == 'scheduled' then
    redis.call('HSET', row, 'runat', str(at))
    redis.call('ZADD', P .. 'scheduled', str(at), job.id)
  elseif state == 'running' then
    redis.call('HSET', row, 'expires', str(at))
    redis.call('ZADD', P .. 'leases', str(at), job.id)
    redis.call('SADD', P .. 'running:' .. job.name, job.id)
  else
    redis.call('HSET', row, 'finished', str(NOW))
    if state == 'dead' then
      redis.call('ZADD', P .. 'dead', str(NOW), job.id)
    else
      redis.call('ZADD', P .. 'finished', str(NOW), job.id)
    end
  end
  if state ~= 'running' then redis.call('HDEL', row, 'worker', 'expires') end
  if state == 'succeeded' or state == 'cancelled' then trim() end
end

local function reclaim()
  local expired = redis.call('ZRANGEBYSCORE', P .. 'leases', '-inf', str(NOW), 'LIMIT', 0, 100)
  for _, id in ipairs(expired) do
    local job = load(id)
    if not job then
      redis.call('ZREM', P .. 'leases', id)
    else
      leave(job)
      redis.call('HSET', P .. 'job:' .. id, 'error', cjson.encode({
        code = 'lease_expired', type = 'LeaseExpired', at = str(NOW),
        message = 'the lease of attempt ' .. job.attempt .. ' expired on worker ' .. job.worker}))
      if job.cancel == '1' then enter(job, 'cancelled')
      elseif tonumber(job.attempt) >= tonumber(job.maxa) then enter(job, 'dead')
      else enter(job, 'queued') end
    end
  end
end

local function insert(item)
  local job = {id = item.id, queue = item.queue, name = item.name, prio = item.prio,
    cap = item.cap, seq = string.format('%016.0f', redis.call('INCR', P .. 'seq'))}
  redis.call('HSET', P .. 'job:' .. item.id, 'env', item.env, 'queue', item.queue,
    'name', item.name, 'prio', item.prio, 'cap', item.cap, 'maxa', item.maxa,
    'lease', item.lease, 'attempt', item.attempt, 'seq', job.seq, 'runat', item.runat)
  if item.runat ~= '' and tonumber(item.runat) > NOW then
    enter(job, 'scheduled', tonumber(item.runat))
  else
    enter(job, 'queued')
  end
end
"""

# ARGV: keep, items (JSON), push id. Nothing is written unless the whole batch is acceptable.
# The outcome is remembered for a minute, so a network retry inside redis-py is idempotent.
_PUSH = """
local memory = P .. 'push:' .. ARGV[3]
local done = redis.call('GET', memory)
if done then return done end
local items = cjson.decode(ARGV[2])
local resolved, additions, claimed, ids = {}, {}, {}, {}
for i, item in ipairs(items) do
  local existing = nil
  if item.unique ~= '' then
    existing = claimed[item.unique] or redis.call('GET', P .. 'unique:' .. item.unique)
  end
  if existing then
    if item.conflict == 'reject' then return 'UNIQUE_CONFLICT' end
    resolved[i] = existing
  else
    if ids[item.id] or redis.call('EXISTS', P .. 'job:' .. item.id) == 1 then
      return 'DUPLICATE_ID'
    end
    ids[item.id] = true
    if item.unique ~= '' then claimed[item.unique] = item.id end
    resolved[i] = item.id
    additions[#additions + 1] = item
  end
end
for _, item in ipairs(additions) do
  insert(item)
  if item.unique ~= '' then
    redis.call('SET', P .. 'unique:' .. item.unique, item.id, 'PX', item.ttl)
  end
end
local out = cjson.encode(resolved)
redis.call('SET', memory, out, 'PX', 60000)
return out
"""

# ARGV: keep, limit, lease (us), worker, queues (JSON). Returns {id, env, attempt, ...} flattened.
_FETCH = """
reclaim()
local limit, out = tonumber(ARGV[2]), {}
local function head(key)
  local item = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  if not item[1] then return nil end
  return {key = key, member = item[1], score = tonumber(item[2])}
end
for _, queue in ipairs(cjson.decode(ARGV[5])) do
  local heads = {}
  heads[#heads + 1] = head(P .. 'queued:' .. queue)
  for _, name in ipairs(redis.call('SMEMBERS', P .. 'capnames:' .. queue)) do
    heads[#heads + 1] = head(P .. 'capped:' .. queue .. ' ' .. name)
  end
  while #out < limit * 3 and #heads > 0 do
    local best = 1
    for i = 2, #heads do
      if heads[i].score < heads[best].score
        or (heads[i].score == heads[best].score and heads[i].member < heads[best].member) then
        best = i
      end
    end
    local pick = heads[best]
    local id = string.sub(pick.member, 18)
    local job = load(id)
    local open = true
    if not job then
      redis.call('ZREM', pick.key, pick.member)
    elseif job.cap ~= '' and redis.call('SCARD', P .. 'running:' .. job.name) >= tonumber(job.cap) then
      open = false
    else
      leave(job)
      job.attempt = str(tonumber(job.attempt) + 1)
      redis.call('HSET', P .. 'job:' .. id, 'attempt', job.attempt, 'worker', ARGV[4],
        'started', str(NOW))
      local lease = tonumber(job.lease ~= '' and job.lease or ARGV[3])
      enter(job, 'running', NOW + lease)
      out[#out + 1] = id
      out[#out + 1] = redis.call('HGET', P .. 'job:' .. id, 'env')
      out[#out + 1] = job.attempt
    end
    local following = open and head(pick.key) or nil
    if following then heads[best] = following else table.remove(heads, best) end
  end
end
return out
"""

# ARGV: keep, lease (us), worker, ids... Returns 0 (lost), 1 (extended), 2 (extended, cancel).
_HEARTBEAT = """
local out = {}
for i = 4, #ARGV do
  local job = load(ARGV[i])
  if not job or job.state ~= 'running' or job.worker ~= ARGV[3] then
    out[#out + 1] = 0
  else
    local expires = str(NOW + tonumber(job.lease ~= '' and job.lease or ARGV[2]))
    redis.call('HSET', P .. 'job:' .. job.id, 'expires', expires)
    redis.call('ZADD', P .. 'leases', expires, job.id)
    out[#out + 1] = job.cancel == '1' and 2 or 1
  end
end
return out
"""

# ARGV: keep, id, worker, attempt, 'complete' | 'fail', result | error, retry_at (us or '').
_FINISH = """
local job = load(ARGV[2])
if not job or job.state ~= 'running' or job.worker ~= ARGV[3]
  or tonumber(job.attempt) ~= tonumber(ARGV[4]) then return '' end
local row = P .. 'job:' .. job.id
leave(job)
if ARGV[5] == 'complete' then
  if ARGV[6] ~= '' then redis.call('HSET', row, 'result', ARGV[6]) end
  enter(job, 'succeeded')
  return 'succeeded'
end
redis.call('HSET', row, 'error', ARGV[6])
if job.cancel == '1' then enter(job, 'cancelled')
elseif ARGV[7] == '' then enter(job, 'dead')
elseif tonumber(ARGV[7]) > NOW then enter(job, 'scheduled', tonumber(ARGV[7]))
else
  redis.call('HSET', row, 'runat', ARGV[7])
  enter(job, 'queued')
end
return job.state
"""

# ARGV: keep, worker, ids...
_RELEASE = """
local n = 0
for i = 3, #ARGV do
  local job = load(ARGV[i])
  if job and job.state == 'running' and job.worker == ARGV[2] then
    leave(job)
    redis.call('HSET', P .. 'job:' .. job.id, 'attempt', str(math.max(tonumber(job.attempt) - 1, 0)))
    enter(job, job.cancel == '1' and 'cancelled' or 'queued')
    n = n + 1
  end
end
return n
"""

# ARGV: keep, id.
_CANCEL = """
local job = load(ARGV[2])
if not job then return 0 end
if job.state == 'running' then
  redis.call('HSET', P .. 'job:' .. job.id, 'cancel', '1')
  return 1
end
if job.state ~= 'queued' and job.state ~= 'scheduled' then return 0 end
leave(job)
enter(job, 'cancelled')
return 1
"""

# ARGV: keep, now (us), batch size.
_PROMOTE = """
reclaim()
local due = math.min(NOW, tonumber(ARGV[2]))
local ids = redis.call('ZRANGEBYSCORE', P .. 'scheduled', '-inf', str(due), 'LIMIT', 0, ARGV[3])
local n = 0
for _, id in ipairs(ids) do
  local job = load(id)
  if job then
    leave(job)
    enter(job, 'queued')
    n = n + 1
  else
    redis.call('ZREM', P .. 'scheduled', id)
  end
end
return {n, #ids}
"""

# ARGV: keep, ids...
_REQUEUE = """
local n = 0
for i = 2, #ARGV do
  local job = load(ARGV[i])
  if job and job.state == 'dead' then
    leave(job)
    redis.call('HSET', P .. 'job:' .. job.id, 'attempt', '0', 'runat', '')
    redis.call('HDEL', P .. 'job:' .. job.id, 'finished', 'cancel', 'started')
    enter(job, 'queued')
    n = n + 1
  end
end
return n
"""

# ARGV: keep, batch size.
_PURGE = """
local n = 0
for _, id in ipairs(redis.call('ZRANGE', P .. 'dead', 0, tonumber(ARGV[2]) - 1)) do
  local job = load(id)
  if job then leave(job) else redis.call('ZREM', P .. 'dead', id) end
  redis.call('DEL', P .. 'job:' .. id)
  n = n + 1
end
return n
"""

# ARGV: keep, 'acquire' | 'renew' | 'release', token, ttl (ms).
_LEADER = """
local key = P .. 'scheduler:leader'
local holder = redis.call('GET', key)
if ARGV[2] == 'acquire' then
  if holder and holder ~= ARGV[3] then return 0 end
  redis.call('SET', key, ARGV[3], 'PX', ARGV[4])
  return 1
end
if holder ~= ARGV[3] then return 0 end
if ARGV[2] == 'renew' then redis.call('PEXPIRE', key, ARGV[4]) else redis.call('DEL', key) end
return 1
"""

# ARGV: keep, token, schedule id, occurrence (us), item (JSON or '').
_OCCURRENCE = """
if redis.call('GET', P .. 'scheduler:leader') ~= ARGV[2] then return 0 end
local cursor = redis.call('HGET', P .. 'scheduler:cursors', ARGV[3])
if cursor and tonumber(cursor) >= tonumber(ARGV[4]) then return 1 end
if ARGV[5] ~= '' then
  local item = cjson.decode(ARGV[5])
  if redis.call('EXISTS', P .. 'job:' .. item.id) == 0 then insert(item) end
end
redis.call('HSET', P .. 'scheduler:cursors', ARGV[3], ARGV[4])
return 1
"""

_SCRIPTS = {
    "push": _PUSH,
    "fetch": _FETCH,
    "heartbeat": _HEARTBEAT,
    "finish": _FINISH,
    "release": _RELEASE,
    "cancel": _CANCEL,
    "promote": _PROMOTE,
    "requeue": _REQUEUE,
    "purge": _PURGE,
    "leader": _LEADER,
    "occurrence": _OCCURRENCE,
}


def _to_us(value: datetime) -> int:
    return (value - _EPOCH) // _US


def _from_us(value: str | None) -> datetime | None:
    return _EPOCH + int(value) * _US if value else None


def _text(value: Any) -> str:
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


class RedisJobBackend:
    """A durable, shared backend on Redis 6.2 or newer; pass a ``redis.asyncio.Redis`` client or a ``url``.

    A client created from ``url`` is closed with the app; an injected ``client``
    stays yours. ``namespace`` prefixes every key, so several apps can share one
    database. Durability is Redis's own: enable AOF persistence and use
    ``maxmemory-policy noeviction``, or jobs can be lost by Redis itself.
    """

    name = "redis"
    shared = True
    supports_workers = True

    def __init__(
        self, client: Any = None, *, url: str | None = None, namespace: str = "lauren-jobs"
    ) -> None:
        if (client is None) == (not url):
            raise ValueError("provide a Redis client or url (exactly one)")
        name = namespace.rstrip(":") if isinstance(namespace, str) else ""
        if not name or any(ch.isspace() or ch in "{}" for ch in name):
            raise ValueError(
                f"namespace must be a non-empty string without whitespace or braces, got {namespace!r}"
            )
        self._owns_client = client is None
        if url:
            # Query-string options in the URL win over these defaults.
            client = Redis.from_url(
                url, socket_connect_timeout=10, socket_timeout=30, health_check_interval=30
            )
        self._redis: Any = client
        self._prefix = f"{{{name}}}:"
        self._keep_results = 10_000
        self._scripts = {
            key: client.register_script(_PRELUDE + body) for key, body in _SCRIPTS.items()
        }

    def set_keep_results(self, limit: int) -> None:
        """Set the number of succeeded/cancelled job records retained."""
        self._keep_results = check_keep_results(limit)

    async def startup(self) -> None:
        """Check the connection when the app starts, so a bad URL fails there."""
        await self._redis.ping()

    async def aclose(self) -> None:
        """Close the client this backend created (an injected client stays open)."""
        if self._owns_client:
            await self._redis.aclose()

    async def _run(self, script: str, *args: Any) -> Any:
        return await self._scripts[script](keys=[self._prefix], args=[self._keep_results, *args])

    # -- encoding --------------------------------------------------------

    @staticmethod
    def _item(env: JobEnvelope, *, unique: bool = False) -> dict[str, str]:
        digest = unique_digest(env) if unique else None
        return {
            "id": env.id,
            "queue": env.queue,
            "name": env.name,
            "env": envelope_to_json(env),
            "prio": str(env.priority),
            "cap": "" if env.max_concurrency is None else str(env.max_concurrency),
            "maxa": str(env.max_attempts),
            "attempt": str(env.attempt),
            "lease": "" if env.lease is None else str(max(1, round(env.lease * 1_000_000))),
            "runat": "" if env.run_at is None else str(_to_us(env.run_at)),
            "unique": digest or "",
            "ttl": str(max(1, round((env.unique_ttl or 0) * 1000))),
            "conflict": env.unique_on_conflict,
        }

    @staticmethod
    def _record(row: Mapping[str, str]) -> JobRecord:
        env = envelope_from_json(row["env"])
        raw_error = row.get("error")
        error: JobError | None = None
        if raw_error:
            data = json.loads(raw_error)
            error = JobError(
                data["code"],
                data["type"],
                data["message"],
                data.get("traceback"),
                _from_us(data.get("at")),
            )
        result = row.get("result")
        return JobRecord(
            id=env.id,
            name=env.name,
            queue=env.queue,
            state=JobState(row["state"]),
            attempt=int(row["attempt"]),
            max_attempts=env.max_attempts,
            priority=env.priority,
            enqueued_at=env.enqueued_at,
            run_at=_from_us(row.get("runat")),
            started_at=_from_us(row.get("started")),
            finished_at=_from_us(row.get("finished")),
            last_error=error,
            worker_id=row.get("worker"),
            lease_expires_at=_from_us(row.get("expires")),
            cancel_requested=row.get("cancel") == "1",
            payload_json=env.payload,
            result=None if result is None else base64.b64decode(result),
            request_id=env.request_id,
            traceparent=env.traceparent,
            payload_version=env.payload_version,
        )

    async def _load(self, job_id: str) -> dict[str, str] | None:
        raw = await self._redis.hgetall(f"{self._prefix}job:{job_id}")
        return {_text(k): _text(v) for k, v in raw.items()} if raw else None

    # -- JobBackend ------------------------------------------------------

    async def _push(self, envelopes: Sequence[JobEnvelope], *, unique: bool) -> list[str]:
        if not envelopes:
            return []
        items = [self._item(env, unique=unique) for env in envelopes]
        # The push id makes a transparent network retry by redis-py return the first outcome.
        outcome = _text(await self._run("push", json.dumps(items), uuid.uuid4().hex))
        if outcome == "DUPLICATE_ID":
            raise ValueError("push() got a job id that already exists")
        if outcome == "UNIQUE_CONFLICT":
            raise ValueError("unique job conflict: a job with the same name and key exists")
        return [str(item) for item in json.loads(outcome)]

    async def push(self, envelopes: Sequence[JobEnvelope]) -> None:
        await self._push(envelopes, unique=False)

    async def push_unique(self, envelopes: Sequence[JobEnvelope]) -> list[str]:
        """Atomically enqueue a batch with TTL-scoped ``(job name, key)`` uniqueness."""
        return await self._push(envelopes, unique=True)

    async def fetch(
        self, queues: Sequence[str], *, limit: int, lease: float, worker_id: str
    ) -> list[JobEnvelope]:
        if limit < 1 or not queues:
            return []
        rows = await self._run(
            "fetch",
            limit,
            max(1, round(lease * 1_000_000)),
            worker_id,
            json.dumps(list(dict.fromkeys(queues))),
        )
        leased: list[JobEnvelope] = []
        for job_id, env, attempt in zip(rows[::3], rows[1::3], rows[2::3], strict=True):
            try:
                leased.append(envelope_from_json(_text(env), attempt=int(attempt)))
            except (ValueError, KeyError, TypeError, binascii.Error) as exc:
                # One unreadable row must not take the rest of the batch down with it.
                await self.fail(
                    _text(job_id),
                    worker_id=worker_id,
                    attempt=int(attempt),
                    error=JobError(
                        JobErrorCode.PAYLOAD_INVALID, type(exc).__name__, "unreadable job envelope"
                    ),
                    retry_at=None,
                )
        return leased

    async def heartbeat(
        self, job_ids: Sequence[str], *, lease: float, worker_id: str
    ) -> HeartbeatResult:
        if not job_ids:
            return HeartbeatResult()
        codes = await self._run("heartbeat", max(1, round(lease * 1_000_000)), worker_id, *job_ids)
        pairs = list(zip(job_ids, (int(code) for code in codes), strict=True))
        return HeartbeatResult(
            cancel_requested=frozenset(job_id for job_id, code in pairs if code == 2),
            lost=frozenset(job_id for job_id, code in pairs if code == 0),
        )

    async def complete(
        self, job_id: str, *, worker_id: str, attempt: int, result: bytes | None = None
    ) -> bool:
        encoded = "" if result is None else base64.b64encode(result).decode("ascii")
        state = await self._run("finish", job_id, worker_id, attempt, "complete", encoded, "")
        return _text(state) == JobState.SUCCEEDED.value

    async def fail(
        self,
        job_id: str,
        *,
        worker_id: str,
        attempt: int,
        error: JobError,
        retry_at: datetime | None,
    ) -> JobState | None:
        data = {
            "code": error.code,
            "type": error.type,
            "message": error.message,
            "traceback": error.traceback,
            "at": None if error.at is None else str(_to_us(error.at)),
        }
        state = _text(
            await self._run(
                "finish",
                job_id,
                worker_id,
                attempt,
                "fail",
                json.dumps(data),
                "" if retry_at is None else _to_us(retry_at),
            )
        )
        return JobState(state) if state else None

    async def release(self, job_ids: Sequence[str], *, worker_id: str) -> int:
        return int(await self._run("release", worker_id, *job_ids)) if job_ids else 0

    async def cancel(self, job_id: str) -> bool:
        return bool(await self._run("cancel", job_id))

    async def get(self, job_id: str) -> JobRecord | None:
        row = await self._load(job_id)
        return None if row is None else self._record(row)

    async def promote_scheduled(self, now: datetime) -> int:
        """Queue due jobs: due by ``now`` *and* by the Redis clock, so a fast worker clock is harmless."""
        total = 0
        while True:
            promoted, seen = await self._run("promote", _to_us(now), _BATCH)
            total += int(promoted)
            if int(seen) < _BATCH:
                return total

    async def dead(self, *, name: str | None = None, limit: int = 100) -> list[JobRecord]:
        found: list[JobRecord] = []
        start = 0
        while len(found) < limit:
            ids = await self._redis.zrevrange(f"{self._prefix}dead", start, start + _PAGE - 1)
            for job_id in ids:
                row = await self._load(_text(job_id))
                if row is None or row["state"] != JobState.DEAD.value:
                    continue
                if name is None or row["name"] == name:
                    found.append(self._record(row))
                    if len(found) >= limit:
                        break
            if len(ids) < _PAGE:
                break
            start += _PAGE
        return found

    async def purge_dead(self) -> int:
        """Remove dead-letter records and return the number deleted."""
        total = 0
        while True:
            removed = int(await self._run("purge", _BATCH))
            total += removed
            if removed < _BATCH:
                return total

    async def requeue_dead(self, job_ids: Sequence[str]) -> int:
        ids = list(dict.fromkeys(job_ids))
        total = 0
        for start in range(0, len(ids), _BATCH):
            total += int(await self._run("requeue", *ids[start : start + _BATCH]))
        return total

    async def stats(self, queue: str | None = None) -> Mapping[str, Mapping[str, int]]:
        counts: dict[str, dict[str, int]] = {}
        for raw_field, raw_count in (await self._redis.hgetall(f"{self._prefix}counts")).items():
            state, _, label = _text(raw_field).partition(" ")
            if queue is None or label == queue:
                per_state = counts.setdefault(label, {item.value: 0 for item in JobState})
                per_state[state] = int(raw_count)
        return counts

    # -- recurring schedules ---------------------------------------------

    async def _leader(self, action: str, token: str, ttl: float = 0.001) -> bool:
        if ttl <= 0:
            return False
        return bool(await self._run("leader", action, token, max(1, round(ttl * 1000))))

    async def acquire_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        return await self._leader("acquire", token, ttl)

    async def renew_scheduler_lease(self, token: str, *, ttl: float) -> bool:
        return await self._leader("renew", token, ttl)

    async def release_scheduler_lease(self, token: str) -> bool:
        return await self._leader("release", token)

    async def get_schedule_cursor(self, schedule_id: str) -> datetime | None:
        value = await self._redis.hget(f"{self._prefix}scheduler:cursors", schedule_id)
        return None if value is None else _from_us(_text(value))

    async def set_schedule_cursor(self, schedule_id: str, occurrence: datetime) -> None:
        instant = require_aware(occurrence)
        await self._redis.hset(
            f"{self._prefix}scheduler:cursors", schedule_id, str(_to_us(instant))
        )

    async def advance_schedule_cursor(
        self, schedule_id: str, occurrence: datetime, token: str
    ) -> bool:
        instant = _to_us(require_aware(occurrence))
        return bool(await self._run("occurrence", token, schedule_id, instant, ""))

    async def persist_schedule_occurrence(
        self, schedule_id: str, occurrence: datetime, envelope: JobEnvelope, token: str
    ) -> bool:
        instant = _to_us(require_aware(occurrence))
        item = json.dumps(self._item(envelope))
        return bool(await self._run("occurrence", token, schedule_id, instant, item))
