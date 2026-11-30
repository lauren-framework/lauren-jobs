"""``python -m lauren_jobs work app.main:AppModule``: a worker process for a Lauren app (private)."""

from __future__ import annotations

import argparse
import asyncio
import importlib
import sys
from collections.abc import Sequence
from typing import Any, TextIO

from lauren import LaurenApp, LaurenFactory
from lauren.context import ApplicationContext
from lauren.exceptions import LaurenError

from ._runtime import JobsRuntime, validate_jobs

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_USAGE = 2


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m lauren_jobs",
        description="Run lauren-jobs workers for a Lauren application (the same module that serves HTTP).",
    )
    sub = parser.add_subparsers(dest="action", required=True)
    work = sub.add_parser("work", help="run a worker until SIGINT / SIGTERM, then drain gracefully")
    work.add_argument(
        "target", help="pkg.module:attr, a @module class, a LaurenApp or a zero-argument factory"
    )
    work.add_argument(
        "--queues", default="", help="comma-separated queues to serve (default: every job queue)"
    )
    work.add_argument(
        "-c", "--concurrency", type=int, default=0, help="jobs to run at once (default: 2)"
    )
    work.add_argument(
        "--drain-timeout",
        type=float,
        default=-1.0,
        help="seconds to wait for running jobs on shutdown (default: 30)",
    )
    work.add_argument(
        "--lease",
        type=float,
        default=0.0,
        help="seconds a fetched job stays leased (default: the module's lease)",
    )
    work.add_argument(
        "--stop-when-empty", action="store_true", help="exit as soon as nothing is runnable"
    )
    work.add_argument(
        "--allow-private-backend",
        action="store_true",
        help="run even though the backend is private to this process (single-process smoke runs)",
    )
    return parser


def _load(target: str) -> ApplicationContext:
    module_name, _, attr = target.partition(":")
    if not module_name or not attr:
        raise ValueError(f"target must look like 'pkg.module:attr', got {target!r}")
    obj: Any = importlib.import_module(module_name)
    for part in attr.split("."):
        obj = getattr(obj, part)
    if isinstance(obj, ApplicationContext):
        return obj
    if isinstance(obj, LaurenApp):
        return obj.context()
    if isinstance(obj, type):
        return LaurenFactory.create_context(obj)
    if callable(obj):
        return _load_result(obj())
    raise TypeError(
        f"{target} is not a @module class, LaurenApp, ApplicationContext or factory (got {obj!r})"
    )


def _load_result(obj: Any) -> ApplicationContext:
    if isinstance(obj, ApplicationContext):
        return obj
    if isinstance(obj, LaurenApp):
        return obj.context()
    if isinstance(obj, type):
        return LaurenFactory.create_context(obj)
    raise TypeError(
        f"the factory returned {obj!r}, expected a @module class, LaurenApp or ApplicationContext"
    )


async def _work(args: argparse.Namespace, out: TextIO, err: TextIO) -> int:
    try:
        ctx = _load(args.target)
        validate_jobs(ctx.app)  # fail before a single @post_construct hook has run
    except (LaurenError, ValueError, TypeError, ImportError, AttributeError) as exc:
        err.write(f"error: {type(exc).__name__}: {exc}\n")
        return EXIT_ERROR
    try:
        return await _serve(ctx, args, out, err)
    except LaurenError as exc:
        err.write(f"error: {type(exc).__name__}: {exc}\n")
        return EXIT_ERROR


async def _serve(
    ctx: ApplicationContext, args: argparse.Namespace, out: TextIO, err: TextIO
) -> int:
    async with ctx:
        runtime: JobsRuntime = ctx.get(JobsRuntime)
        backend = runtime.backend
        if not backend.supports_workers:
            err.write(f"error: the {backend.name!r} backend does not support workers\n")
            return EXIT_USAGE
        if not backend.shared and not args.allow_private_backend:
            err.write(
                f"error: the {backend.name!r} backend lives inside the process that enqueues, so a "
                "separate worker process would never see its jobs; configure a shared backend (Redis, "
                "Postgres), run embedded workers in the web process, or pass --allow-private-backend "
                "for a single-process smoke run\n"
            )
            return EXIT_USAGE
        queues = [q.strip() for q in args.queues.split(",") if q.strip()]
        options = runtime.worker_options(
            queues=queues or None,
            concurrency=args.concurrency or None,
            lease=args.lease or None,
            drain_timeout=args.drain_timeout if args.drain_timeout >= 0 else None,
            stop_when_empty=args.stop_when_empty or None,
        )
        out.write(
            f"worker serving {', '.join(q for q, _ in options.queues)} "
            f"(concurrency {options.concurrency}, lease {options.lease:g}s); "
            "Ctrl-C / SIGTERM to drain and stop\n"
        )
        out.flush()
        report = await runtime.serve(options, until=ctx.wait_for_shutdown_signal())
        out.write(
            f"worker stopped: {report.processed} job(s) processed, {report.released} released\n"
        )
    return EXIT_OK


def main(
    argv: Sequence[str] | None = None, *, stdout: TextIO | None = None, stderr: TextIO | None = None
) -> int:
    """Entry point of ``python -m lauren_jobs``; returns the process exit code."""
    out = stdout or sys.stdout
    err = stderr or sys.stderr
    try:
        args = _parser().parse_args(list(argv) if argv is not None else None)
    except SystemExit as exc:
        return exc.code if isinstance(exc.code, int) else EXIT_USAGE
    try:
        return asyncio.run(_work(args, out, err))
    except KeyboardInterrupt:  # pragma: no cover - a signal handler could not be installed
        return 130
