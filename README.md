<p align="center">
  <img src="https://raw.githubusercontent.com/lauren-framework/lauren-assets/refs/heads/main/framework/lauren-logo-only.png" width=40%></img>
</p>
<div align="center">
  <h1><i>lauren-jobs</i></h1>
</div>
<p align="center">
    <em>Durable background jobs for Lauren — typed payloads, DI-aware handlers, retries, leases, schedules and Redis / PostgreSQL backends.</em>
</p>
<p align="center">
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/tests.yml?query=branch%3Amain+event%3Apush">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/tests.yml/badge.svg?branch=main&event=push" alt="Test">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/lint.yml?query=branch%3Amain+event%3Apush">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/lint.yml/badge.svg?branch=main&event=push" alt="Lint">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/actions/workflows/codeql.yml?query=branch%3Amain">
    <img src="https://github.com/lauren-framework/lauren-jobs/actions/workflows/codeql.yml/badge.svg?branch=main" alt="CodeQL">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/v/lauren-jobs?color=%2334D058&label=pypi%20package" alt="Package version">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/pyversions/lauren-jobs.svg?color=%2334D058" alt="Supported Python versions">
</a>
<a href="https://pypi.org/project/lauren-jobs">
    <img src="https://img.shields.io/pypi/dm/lauren-jobs.svg?color=%2334D058&label=downloads" alt="Downloads">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/blob/main/LICENSE">
    <img src="https://img.shields.io/github/license/lauren-framework/lauren-jobs.svg?color=%2334D058" alt="License">
</a>
<a href="https://github.com/astral-sh/ruff">
    <img src="https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json" alt="Ruff">
</a>
<a href="https://github.com/astral-sh/ty">
    <img src="https://img.shields.io/badge/types-ty-261230.svg" alt="Checked with ty">
</a>
<a href="https://github.com/j178/prek">
    <img src="https://img.shields.io/badge/pre--commit-prek-FAB040.svg?logo=pre-commit&logoColor=white" alt="prek">
</a>
<a href="https://github.com/lauren-framework/lauren-jobs/stargazers">
    <img src="https://img.shields.io/github/stars/lauren-framework/lauren-jobs.svg?style=social&label=Star" alt="GitHub Stars">
</a>
</p>

---

**Documentation**: <a href="https://github.com/lauren-framework/lauren-jobs/tree/main/docs" target="_blank">https://github.com/lauren-framework/lauren-jobs/tree/main/docs</a>

**Source Code**: <a href="https://github.com/lauren-framework/lauren-jobs" target="_blank">https://github.com/lauren-framework/lauren-jobs</a>

---

## For AI Agents & Coding Assistants

### Install all skills in one command

```bash
# Claude Code, Cursor, Copilot, Continue, Codex CLI — auto-detected
npx skills add lauren-framework/lauren-jobs
```

This copies all SKILL.md context packs into your agent's global skills
directory (`~/.claude/skills/`, `~/.cursor/skills/`, etc.).

| Resource | What it contains |
|---|---|
| [`llms.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms.txt) | 2 KB package overview — start here |
| [`llms-full.txt`](https://raw.githubusercontent.com/lauren-framework/lauren-jobs/refs/heads/main/llms-full.txt) | Complete API reference — all symbols, signatures, common errors |
| [`AGENTS.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/AGENTS.md) | Agent rules, by-task lookup, file ownership, common errors, definition of done |
| [`CLAUDE.md`](https://github.com/lauren-framework/lauren-jobs/blob/main/CLAUDE.md) | Conventions, commands, golden rules |
| [`skills/`](https://github.com/lauren-framework/lauren-jobs/tree/main/skills/) | Copy-paste skill guides for common tasks |

---

## Installation

```bash
pip install lauren-jobs              # in-memory backend
pip install "lauren-jobs[redis]"     # + RedisJobBackend
pip install "lauren-jobs[postgres]"  # + PostgresJobBackend
pip install "lauren-jobs[otel]"      # + OpenTelemetry spans
```

Requires Python 3.11+ and `lauren>=1.14.0`. The only other runtime dependency is `anyio`.

## What it is

`lauren-jobs` moves work that must survive a restart, be retried or run later out of the
request path. The same `AppModule` serves HTTP and runs workers.

- **Typed payloads and DI-aware handlers**: ordinary `@injectable` methods, validated at startup.
- **Retries** with backoff, timeouts, a dead-letter state, leases and graceful drain.
- **Recurring jobs** with cron or intervals, a leader lease and failover.
- **Uniqueness** windows and per-job-type **concurrency limits**, atomic across processes.
- **Redis, PostgreSQL and in-memory backends** behind one protocol and one contract suite.
- **Request correlation**: a job keeps the request id and trace of the request that enqueued it.
- **Workers** embedded in the web process or separate: `python -m lauren_jobs work app.main:AppModule`.

> **Delivery is at-least-once.** A job may run more than once (a worker crashed mid-job, a lease
> expired). Make handlers idempotent. See the checklist in the
> [defining jobs guide](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/defining-jobs.md#idempotency-checklist).

## Quick start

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

`app.startup()` validates every job to handler binding (a missing or ambiguous handler, a bad
signature or an undecodable payload type raises `StartupError` there, never at the first
enqueue) and starts the embedded workers.

## Going to production

Swap the backend; jobs and handlers do not change:

```python
from lauren_jobs import JobsModule, Workers
from lauren_jobs.backends.redis import RedisJobBackend

JobsModule.for_root(
    backend=RedisJobBackend(url="redis://localhost:6379/0", namespace="shop"),
    jobs=[SendWelcomeEmail],
    embedded_workers=Workers(concurrency=4),  # or run `python -m lauren_jobs work ...`
)
```

Read [Backends](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/backends.md)
first: it covers Redis persistence, PostgreSQL migrations, retention and what is stored.

Not available: enqueueing inside your own database transaction, and push wake-ups for idle workers in
other processes (they poll).

## Documentation

[Getting started](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/getting-started/index.md) ·
[Defining jobs](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/defining-jobs.md) ·
[Workers](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/workers.md) ·
[Scheduling](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/scheduling.md) ·
[Backends](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/backends.md) ·
[Testing](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/guides/testing.md) ·
[API reference](https://github.com/lauren-framework/lauren-jobs/blob/main/docs/reference/index.md)

## Contributing

See [CONTRIBUTING.md](https://github.com/lauren-framework/lauren-jobs/blob/main/CONTRIBUTING.md) and
[SECURITY.md](https://github.com/lauren-framework/lauren-jobs/blob/main/SECURITY.md). Do not run the
full test suite locally: run the test files that cover your change, and let GitHub Actions run the rest.

## License

MIT, see [LICENSE](https://github.com/lauren-framework/lauren-jobs/blob/main/LICENSE).
