# Backends

A backend stores jobs and owns the state machine. It must give **at-least-once** delivery: a job
leased by a worker that then crashes is delivered again after the lease expires.

| Backend | Install | Shared across processes | Durable | Use |
|---|---|---|---|---|
| `MemoryJobBackend` | built in | no | no | Development, single-process apps with embedded workers |
| `InlineJobBackend` | built in | no | no | Tests (`JobsModule.for_testing()`) |
| `RedisJobBackend` | `lauren-jobs[redis]` | yes | as durable as your Redis | Production, high throughput |
| `PostgresJobBackend` | `lauren-jobs[postgres]` | yes | yes | Production, when you already run PostgreSQL |

## `RedisJobBackend`

```python
from lauren_jobs import JobsModule
from lauren_jobs.backends.redis import RedisJobBackend

backend = RedisJobBackend(url="redis://localhost:6379/0", namespace="shop")
JobsModule.for_root(backend=backend, jobs=[SendWelcomeEmail])
```

Pass either `url=` or an existing `redis.asyncio.Redis` client, not both. A client built from `url`
is closed with the app; one you pass in stays yours. The app fails at startup when Redis does not
answer. CI tests Redis 6.2, 7 and 8.

- **Isolation.** `namespace` prefixes every key. Give each application (and each environment that
  shares a database) its own. All keys of a namespace share one hash slot.
- **Durability is Redis's.** Turn on AOF persistence and set `maxmemory-policy noeviction`. With an
  evicting policy or without persistence, Redis itself can drop jobs, and no client can prevent it.
- **Failover.** Redis replicates asynchronously, so a failover can lose the last writes: a
  just-enqueued job can vanish and a finished job can run again.

## `PostgresJobBackend`

```python
from lauren_jobs import JobsModule
from lauren_jobs.backends.postgres import PostgresJobBackend

backend = PostgresJobBackend(dsn="postgres://localhost/shop", table="shop_jobs")
JobsModule.for_root(backend=backend, jobs=[SendWelcomeEmail])
```

Pass either `dsn=` or an existing `asyncpg` pool. A pool built from `dsn` (1 to 10 connections) is
closed with the app; one you pass in stays yours. CI tests PostgreSQL 14, 16 and 18.

- **Tables.** `<table>`, `<table>_unique` and `<table>_scheduler` are created on first use. `table`
  must be a plain identifier of at most 50 characters; put a schema on the connection's
  `search_path` instead. Applications that use different tables are independent.
- **Migrations.** When the application role may not run DDL, pass `create_tables=False` and apply the
  output of `PostgresJobBackend.schema_sql("shop_jobs")` from your own migration.
- **PgBouncer.** In transaction pooling mode, create the pool yourself with
  `asyncpg.create_pool(dsn, statement_cache_size=0)`.
- **Transactional enqueue is not available.** `enqueue` commits in its own transaction. Enqueue after
  your business transaction commits, or write an outbox row and enqueue from there.
- **Idle latency.** Workers in other processes find new jobs by polling (`poll_interval`, 1 second by
  default); there is no `LISTEN`/`NOTIFY`.

## What both shared backends guarantee

- Leases, delays, uniqueness windows and leadership are timed by the **server's** clock, so a wrong
  clock on one worker cannot expire another worker's lease. `run_at` and retry times are computed by
  the application, so keep its clock roughly right. `clock=` does not affect these backends.
- Claiming, finishing, retrying, uniqueness and `max_concurrency` are atomic across processes.
- A result reported by a worker that lost its lease to another one changes nothing.

## Retention

`JobsModule.for_root(keep_results=10_000)` keeps that many finished (succeeded and cancelled) jobs
readable; older ones are deleted. `PostgresJobBackend` deletes in batches, so the count can be exceeded
for a while. **Dead jobs are never deleted automatically**: watch `jobs:status`, replay them with
`jobs:retry-dead` or remove them with `jobs:purge-dead`.

Payloads, results and tracebacks are stored as they are. Anyone who can read the store can read them,
so enqueue ids rather than secrets or personal data. Stored data is JSON and never unpickled.

## `MemoryJobBackend`

```python
from lauren_jobs import MemoryJobBackend

MemoryJobBackend(clock=None, max_finished=10_000)
```

Thread-safe and atomic per call, with every feature of the shared backends. A restart loses every job
and another process sees an empty queue, so `python -m lauren_jobs work` refuses it.
`JobsModule.for_root()` without `backend=` creates one.

## `InlineJobBackend`

A memory backend for tests. `mode="collect"` keeps jobs queued until `await jobs.drain()`;
`mode="immediate"` runs them inside `enqueue`. It keeps every pushed envelope in `history` and says
`supports_workers = False`, so embedded workers are rejected at startup.

## Writing a backend

Implement the [`JobBackend`](../generated-reference/index.md) protocol: `name`, `shared`,
`supports_workers` and these methods, all `async`:

| Group | Methods |
|---|---|
| Enqueue | `push`, `push_unique` |
| Work | `fetch`, `heartbeat`, `complete`, `fail`, `release`, `promote_scheduled` |
| Inspect and operate | `get`, `cancel`, `dead`, `requeue_dead`, `stats` |
| Recurring schedules | `acquire_scheduler_lease`, `renew_scheduler_lease`, `release_scheduler_lease`, `get_schedule_cursor`, `set_schedule_cursor`, `advance_schedule_cursor`, `persist_schedule_occurrence` |

Optional hooks, called when present: `startup()` and `aclose()` (sync or async), `use_clock(clock)`,
`set_keep_results(count)` and `purge_dead()`. A backend that misses a method fails at startup with
reason `jobs_config`.

`shared` says whether other processes see the same jobs (a worker process needs this);
`supports_workers` says whether long-running workers may fetch from it.

### The contract suite

`lauren_jobs.testing.run_backend_contract` checks a backend against every rule:

```python
import pytest
from lauren.scheduling import ManualClock
from lauren_jobs.testing import BACKEND_CONTRACT_CHECKS, run_backend_contract


@pytest.mark.parametrize("check", BACKEND_CONTRACT_CHECKS)
async def test_my_backend(check: str) -> None:
    clock = ManualClock()
    await run_backend_contract(
        lambda: MyBackend(clock=clock), now=clock.now, advance=clock.advance, checks=[check]
    )
```

`make_backend` returns a fresh, empty backend each call; `now` is the backend's own clock; `advance`
moves it (a real-time backend passes `asyncio.sleep` with a small `lease`); without `advance` the checks
that need time to pass are skipped. It raises `AssertionError` naming the broken rule.
