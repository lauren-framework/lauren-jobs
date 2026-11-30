# Testing

`JobsModule.for_testing(jobs=[...])` swaps the backend for an `InlineJobBackend` and the clock for a
`ManualClock`, and registers a `JobsTester`. Handlers run for real, with real DI, when you ask.

```python
from lauren import LaurenFactory, module
from lauren_jobs import JobsModule
from lauren_jobs.testing import JobsTester


@module(
    imports=[JobsModule.for_testing(jobs=[SendWelcomeEmail])], providers=[EmailJobs, FakeMailer]
)
class TestAppModule: ...


async def test_welcome_email() -> None:
    app = LaurenFactory.create(TestAppModule)
    await app.startup()
    try:
        jobs = await app.container.resolve(JobsTester)
        queue = await app.container.resolve(JobQueue)
        await queue.enqueue(SendWelcomeEmail(user_id=1))
        assert [type(j.payload) for j in jobs.enqueued] == [SendWelcomeEmail]
        assert await jobs.drain() == 1
        assert jobs.succeeded and not jobs.dead
    finally:
        await app.shutdown()
```

## `JobsTester`

| Member | Meaning |
|---|---|
| `enqueued` | Every job enqueued so far, in order, payloads decoded |
| `succeeded`, `dead`, `pending` | Current records by state (`pending` = queued then scheduled) |
| `await drain()` | Run every runnable job, one at a time; returns how many ran |
| `await run_scheduled(now=None)` | Move the fake clock to `now` (never backwards), promote due jobs, drain |
| `await fast_forward()` | Keep advancing to the next scheduled job and draining until none is left |
| `clock` | The `ManualClock` |
| `await get(job_id)` | `JobRecord` or `None` |

Delays and retry backoff never wait: advance the clock or call `fast_forward()`.

```python
# fails twice, succeeds on the third attempt
await queue.enqueue(Flaky())
await jobs.fast_forward()
assert jobs.succeeded[0].attempt == 3
```

`mode="immediate"` (`JobsModule.for_testing(jobs=[...], mode="immediate")`) runs each job inside
`await queue.enqueue(...)`. A handler's failure is recorded on the job and never raised into `enqueue`.
Pass `clock=` to share one `ManualClock` with the rest of the test.

## Testing signals and request scope

Register listeners on `app.signals` before enqueueing (`JobFailed(will_retry=True)` twice, then
`JobSucceeded`). A `Scope.REQUEST` provider injected into a handler is created per job and torn down
after it, provided the handler class itself is `@injectable(scope=Scope.REQUEST)`.

## Testing a backend

See [Backends](backends.md#the-contract-suite).
