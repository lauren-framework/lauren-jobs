"""The ``jobs:*`` commands, discovered by lauren's command runner (private).

Run them with ``python -m lauren exec app.main:AppModule jobs:status`` (or
``lauren exec`` when lauren-cli is installed), or from a test with
``await ctx.run_command("jobs:status")``.
"""

from __future__ import annotations

import asyncio
from typing import Annotated

from lauren import Scope, injectable
from lauren.commands import CommandContext, Opt, command

from ._queue import JobQueue
from ._runtime import JobsRuntime

_DEAD_LISTING_LIMIT = 50


def _split_queues(value: str) -> list[str] | None:
    names = [part.strip() for part in value.split(",") if part.strip()]
    return names or None


@injectable(scope=Scope.SINGLETON)
class JobsCommands:
    """``jobs:work``, ``jobs:status``, ``jobs:dead``, ``jobs:retry-dead`` and ``jobs:cancel``."""

    def __init__(self, runtime: JobsRuntime, queue: JobQueue) -> None:
        self._rt = runtime
        self._queue = queue

    @command("jobs:work", help="Run a job worker until SIGINT / SIGTERM, then drain gracefully.")
    async def work(
        self,
        ctx: CommandContext,
        *,
        queues: Annotated[
            str, Opt(help="comma-separated queues to serve (default: every job queue)")
        ] = "",
        concurrency: Annotated[int, Opt(short="-c", help="jobs to run at once (default: 2)")] = 0,
        drain_timeout: Annotated[
            float, Opt(help="seconds to wait for running jobs on shutdown (default: 30)")
        ] = -1.0,
        lease: Annotated[
            float, Opt(help="seconds a fetched job stays leased (default: the module's lease)")
        ] = 0.0,
        stop_when_empty: Annotated[bool, Opt(help="exit as soon as nothing is runnable")] = False,
    ) -> int:
        rt = self._rt
        if not rt.backend.supports_workers:
            ctx.error(f"the {rt.backend.name!r} backend does not support workers")
            return 2
        if not rt.backend.shared:
            ctx.error(
                f"warning: the {rt.backend.name!r} backend is private to this process, so only jobs enqueued "
                "by this very process can run (use a shared backend for a separate worker process)"
            )
        names = _split_queues(queues)
        options = rt.worker_options(
            queues=names,
            concurrency=concurrency or None,
            lease=lease or None,
            drain_timeout=drain_timeout if drain_timeout >= 0 else None,
            stop_when_empty=stop_when_empty or None,
        )
        ctx.echo(
            f"worker serving {', '.join(q for q, _ in options.queues)} "
            f"(concurrency {options.concurrency}, lease {options.lease:g}s)"
        )
        supervisor = rt.new_supervisor(options)
        try:
            report = await supervisor.run()
        except asyncio.CancelledError:
            # SIGINT / SIGTERM cancelled this command: drain what runs, hand the rest back, then stop.
            supervisor.request_stop()
            raise
        ctx.echo(f"worker stopped: {report.processed} job(s) processed, {report.released} released")
        return 0

    @command("jobs:status", help="Show job counts per queue and state.")
    async def status(
        self,
        ctx: CommandContext,
        *,
        queue: Annotated[str, Opt(help="only this queue")] = "",
    ) -> int:
        stats = await self._rt.stats(queue or None)
        if not stats:
            ctx.echo("no jobs")
            return 0
        for name in sorted(stats):
            states = stats[name]
            counts = "  ".join(f"{state}={count}" for state, count in states.items() if count)
            ctx.echo(f"{name}: {counts or 'empty'}")
        return 0

    @command("jobs:dead", help="List dead jobs (newest first).")
    async def dead(
        self,
        ctx: CommandContext,
        *,
        name: Annotated[str, Opt(help="only this job name")] = "",
        limit: Annotated[int, Opt(help="how many to show")] = _DEAD_LISTING_LIMIT,
    ) -> int:
        records = await self._rt.dead_jobs(name=name or None, limit=limit)
        if not records:
            ctx.echo("no dead jobs")
            return 0
        for record in records:
            error = record.last_error
            detail = f"{error.code}: {error.message}" if error is not None else "-"
            ctx.echo(
                f"{record.id}  {record.name}  queue={record.queue}  attempts={record.attempt}  {detail}"
            )
        return 0

    @command(
        "jobs:retry-dead", help="Requeue dead jobs by --id, by --name, or all of them (with --yes)."
    )
    async def retry_dead(
        self,
        ctx: CommandContext,
        *,
        name: Annotated[str, Opt(help="requeue the dead jobs of this name")] = "",
        id: Annotated[tuple[str, ...], Opt(help="requeue this job id (repeatable)")] = (),
    ) -> int:
        if not name and not id and not ctx.confirm("Requeue EVERY dead job?"):
            return 1
        count = await self._rt.retry_dead(name=name or None, ids=tuple(id))
        ctx.echo(f"requeued {count} job(s)")
        return 0

    @command("jobs:cancel", help="Cancel a scheduled or queued job (flag a running one).")
    async def cancel(self, ctx: CommandContext, job_id: str) -> int:
        if await self._queue.cancel(job_id):
            ctx.echo(f"cancelled {job_id}")
            return 0
        ctx.error(f"job {job_id} is unknown or already finished")
        return 1


@injectable(scope=Scope.SINGLETON)
class JobsAdminCommands:
    """Operational commands kept separate from the ordinary jobs command set."""

    def __init__(self, runtime: JobsRuntime) -> None:
        self._rt = runtime

    @command("jobs:purge-dead", help="Permanently remove dead-letter jobs from the backend.")
    async def purge_dead(self, ctx: CommandContext) -> int:
        purge = getattr(self._rt.backend, "purge_dead", None)
        if not callable(purge):
            ctx.error(f"the {self._rt.backend.name!r} backend does not support purging dead jobs")
            return 2
        count = await purge()
        ctx.echo(f"purged {count} dead job(s)")
        return 0
