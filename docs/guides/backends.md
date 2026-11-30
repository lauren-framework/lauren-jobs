# Backends

A backend stores jobs and owns the state machine. It must give **at-least-once** delivery: a job
leased by a worker that then crashes is delivered again after the lease expires.

| Backend | Release | Shared across processes | Durable | Use |
|---|---|---|---|---|
| `MemoryJobBackend` | 0.1.0 | no | no | Development, single-process apps with embedded workers |
| `InlineJobBackend` | 0.1.0 | no | no | Tests (`JobsModule.for_testing()`) |
| `RedisJobBackend` | 0.2.0 | yes | yes | Planned |
| `PostgresJobBackend` | 0.3.0 | yes | yes | Planned |

## `MemoryJobBackend`

```python
MemoryJobBackend(*, clock=None, max_finished=10_000)
```

Thread-safe and atomic per call. Supports delays, retries, leases, cancellation and dead jobs. A
restart loses every job and another process sees an empty queue, so `python -m lauren_jobs work`
refuses it. Finished (succeeded and cancelled) jobs stay readable until `max_finished` newer ones push
them out; dead jobs stay until requeued. `JobsModule.for_root()` without `backend=` creates one.

## `InlineJobBackend`

A memory backend for tests. `mode="collect"` keeps jobs queued until `await jobs.drain()`;
`mode="immediate"` runs them inside `enqueue`. It keeps every pushed envelope in `history` and says
`supports_workers = False`, so embedded workers are rejected at startup.

## The `JobBackend` protocol

```python
class JobBackend(Protocol):
    name: str
    shared: bool
    supports_workers: bool

    async def push(self, envelopes) -> None
    async def fetch(self, queues, *, limit, lease, worker_id) -> list[JobEnvelope]
    async def heartbeat(self, job_ids, *, lease, worker_id) -> HeartbeatResult
    async def complete(self, job_id, *, worker_id, attempt, result=None) -> bool
    async def fail(self, job_id, *, worker_id, attempt, error, retry_at) -> JobState | None
    async def release(self, job_ids, *, worker_id) -> int
    async def cancel(self, job_id) -> bool
    async def get(self, job_id) -> JobRecord | None
    async def promote_scheduled(self, now) -> int
    async def dead(self, *, name=None, limit=100) -> list[JobRecord]
    async def requeue_dead(self, job_ids) -> int
    async def stats(self, queue=None) -> Mapping[str, Mapping[str, int]]
```

Rules a backend must honour: higher `priority` first, then first in first out, within a queue; expired
leases are redelivered (or dead-lettered once `attempt` reached `max_attempts`); calls on a leased job
are fenced by `worker_id` and `attempt`; no two concurrent fetchers get the same job. Optional hooks
the runtime calls when present: `startup()` and `aclose()` (sync or async), and `use_clock(clock)` when
the module is given a `clock=`.

`shared` says whether other processes see the same jobs (a worker process needs this);
`supports_workers` says whether long-running workers may fetch from it.

## The contract suite

`lauren_jobs.testing.run_backend_contract` checks a backend against every rule above:

```python
import pytest
from lauren.scheduling import ManualClock
from lauren_jobs import MemoryJobBackend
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
