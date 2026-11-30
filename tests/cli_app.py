"""A tiny worker application used by the CLI tests and the subprocess e2e test.

It seeds jobs at startup (the memory backend is private to the process, so the process that
works the queue must also be the one that fills it) and appends one line per handled job to
the file named by ``LAUREN_JOBS_TEST_OUT``.
"""

from __future__ import annotations

import asyncio
import os
from dataclasses import dataclass
from pathlib import Path

from lauren import injectable, module, post_construct

from lauren_jobs import JobContext, JobQueue, JobsModule, MemoryJobBackend, job, on_job


def _out() -> Path:
    return Path(os.environ["LAUREN_JOBS_TEST_OUT"])


@job(name="cli.note", max_attempts=2)
@dataclass(frozen=True)
class Note:
    text: str


@job(name="cli.hold", max_attempts=1)
@dataclass(frozen=True)
class Hold:
    """Runs until a ``release`` file appears next to the output file."""


@injectable()
class NoteJobs:
    @on_job(Note)
    async def note(self, payload: Note, ctx: JobContext) -> None:
        with _out().open("a", encoding="utf-8") as fh:
            fh.write(f"note:{payload.text}:{ctx.attempt}\n")

    @on_job(Hold)
    async def hold(self, payload: Hold) -> None:
        out = _out()
        release = out.with_name("release")
        with out.open("a", encoding="utf-8") as fh:
            fh.write("hold:started\n")
        for _ in range(1200):  # at most 60 s
            if release.exists():
                break
            await asyncio.sleep(0.05)
        with out.open("a", encoding="utf-8") as fh:
            fh.write("hold:finished\n")


@injectable()
class Seeder:
    def __init__(self, queue: JobQueue) -> None:
        self._queue = queue

    @post_construct
    async def seed(self) -> None:
        for text in os.environ.get("LAUREN_JOBS_TEST_NOTES", "a,b").split(","):
            if text:
                await self._queue.enqueue(Note(text))
        if os.environ.get("LAUREN_JOBS_TEST_HOLD"):
            await self._queue.enqueue(Hold())


def build_module() -> type:
    """A fresh application module (and so a fresh in-memory backend) on every call."""

    @module(
        imports=[JobsModule.for_root(backend=MemoryJobBackend(), jobs=[Note, Hold])],
        providers=[NoteJobs, Seeder],
    )
    class AppModule:
        pass

    return AppModule


AppModule = build_module()


@module(
    imports=[JobsModule.for_root(backend=MemoryJobBackend(), jobs=[Note])],
    providers=[],  # no handler for Note: startup must fail
)
class BrokenModule:
    pass
