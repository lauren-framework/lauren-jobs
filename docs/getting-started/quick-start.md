# Quick Start

A job, its handler, a module with an embedded worker, and one enqueue. The script is complete and
runnable (it is executed by the test suite):

<!-- quickstart -->
```python
import asyncio
from dataclasses import dataclass

from lauren import LaurenFactory, injectable, module
from lauren_jobs import (
    JobContext,
    JobQueue,
    JobSucceeded,
    JobsModule,
    MemoryJobBackend,
    Workers,
    job,
    on_job,
)


@job(queue="emails", max_attempts=3)
@dataclass(frozen=True)
class SendWelcomeEmail:
    user_id: int


@injectable()
class Mailbox:
    """Stands in for a real mailer: records what would have been sent."""

    def __init__(self) -> None:
        self.sent: list[int] = []
        self.done = asyncio.Event()


@injectable()
class EmailJobs:
    def __init__(self, mailbox: Mailbox) -> None:
        self._mailbox = mailbox

    @on_job(SendWelcomeEmail)
    async def send_welcome(self, job: SendWelcomeEmail, ctx: JobContext) -> None:
        self._mailbox.sent.append(job.user_id)


@module(
    imports=[
        JobsModule.for_root(
            backend=MemoryJobBackend(),
            jobs=[SendWelcomeEmail],
            embedded_workers=Workers(queues=["emails"], concurrency=2),
        )
    ],
    providers=[Mailbox, EmailJobs],
)
class AppModule: ...


async def main() -> None:
    app = LaurenFactory.create(AppModule)
    await app.startup()  # validates every job <-> handler binding and starts the workers
    try:
        queue = await app.container.resolve(JobQueue)
        mailbox = await app.container.resolve(Mailbox)

        async def on_succeeded(event: JobSucceeded) -> None:
            mailbox.done.set()

        app.signals.on(JobSucceeded)(on_succeeded)
        ref = await queue.enqueue(SendWelcomeEmail(user_id=42))
        await asyncio.wait_for(mailbox.done.wait(), timeout=30)
        record = await queue.get(ref.id)
        assert mailbox.sent == [42]
        assert record is not None and record.state == "succeeded"
        print("welcome email job", record.state)
    finally:
        await app.shutdown()


asyncio.run(main())
```

## What happened

1. `@job(...)` marked `SendWelcomeEmail` as a job and attached its options. The payload is plain
   data.
2. `@on_job(SendWelcomeEmail)` marked `EmailJobs.send_welcome` as its handler. `EmailJobs` is an
   ordinary provider, so `Mailbox` is constructor-injected.
3. `JobsModule.for_root(jobs=[...])` is the explicit allow-list. `app.startup()` checked that each
   listed job has exactly one handler with a valid signature and a decodable payload type.
4. `embedded_workers=Workers(...)` started a worker inside this process as a hosted service.
5. `queue.enqueue(...)` stored the job; the worker leased it, ran the handler in a fresh DI scope
   and marked it `succeeded`.

`MemoryJobBackend` is not durable: a restart loses its jobs. It is the default for development and
single-process apps. For production choose Redis or PostgreSQL: see
[Backends](../guides/backends.md).

## What's next

- [Defining jobs](../guides/defining-jobs.md)
- [Workers](../guides/workers.md)
- [Testing](../guides/testing.md)
