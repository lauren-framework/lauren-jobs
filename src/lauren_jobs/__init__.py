"""lauren-jobs: durable background jobs for the Lauren web framework.

Typed job payloads, DI-aware handlers on ordinary ``@injectable`` providers,
retries with backoff, timeouts, dead letters, leases and graceful draining, run
by workers that reuse your application module unchanged::

    @job(queue="emails", max_attempts=5)
    @dataclass(frozen=True)
    class SendWelcomeEmail:
        user_id: int

    @injectable()
    class EmailJobs:
        @on_job(SendWelcomeEmail)
        async def send(self, job: SendWelcomeEmail, ctx: JobContext) -> None: ...

    @module(imports=[JobsModule.for_root(jobs=[SendWelcomeEmail])], providers=[EmailJobs])
    class AppModule: ...

Delivery is **at-least-once**: make handlers idempotent.
"""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from ._adapter import NullRequestContextAdapter, RequestContextAdapter, RequestMeta
from ._backend import JobBackend
from ._backoff import Backoff
from ._context import JobContext
from ._errors import DiscardJob, JobTimeoutError, RetryJob
from ._handlers import JobBinding, JobTable, OnJobMeta, on_job
from ._job import JobMeta, Unique, job
from ._module import JobsModule
from ._queue import JobQueue
from ._registry import JobRegistry
from ._runtime import JobsRuntime, attach_signals, validate_jobs
from ._settings import JobsSettings, Workers
from ._signals import (
    JobCancelled,
    JobDead,
    JobEnqueued,
    JobEvent,
    JobFailed,
    JobStarted,
    JobSucceeded,
)
from ._types import (
    HeartbeatResult,
    JobEnvelope,
    JobError,
    JobErrorCode,
    JobRecord,
    JobRef,
    JobState,
)
from ._worker import WorkerOptions, WorkerReport, WorkerSupervisor
from .backends import InlineJobBackend, MemoryJobBackend

__all__ = [
    # defining jobs
    "job",
    "on_job",
    "JobMeta",
    "OnJobMeta",
    "Unique",
    "Backoff",
    "JobContext",
    # control flow
    "RetryJob",
    "DiscardJob",
    "JobTimeoutError",
    # enqueueing and inspecting
    "JobQueue",
    "JobRef",
    "JobRecord",
    "JobState",
    "JobError",
    "JobErrorCode",
    "JobRegistry",
    # module wiring
    "JobsModule",
    "JobsSettings",
    "Workers",
    "validate_jobs",
    "attach_signals",
    # runtime and workers
    "JobsRuntime",
    "JobTable",
    "JobBinding",
    "WorkerOptions",
    "WorkerSupervisor",
    "WorkerReport",
    # backends
    "JobBackend",
    "JobEnvelope",
    "HeartbeatResult",
    "MemoryJobBackend",
    "InlineJobBackend",
    # signals
    "JobEvent",
    "JobEnqueued",
    "JobStarted",
    "JobSucceeded",
    "JobFailed",
    "JobDead",
    "JobCancelled",
    # request-context seam
    "RequestContextAdapter",
    "RequestMeta",
    "NullRequestContextAdapter",
]

try:
    __version__: str = version("lauren-jobs")
except PackageNotFoundError:  # pragma: no cover - running from a source tree without metadata
    __version__ = "0.0.0+unknown"
