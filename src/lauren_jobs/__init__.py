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

from ._adapter import (
    LaurenRequestContextAdapter,
    NullRequestContextAdapter,
    RequestContextAdapter,
    RequestMeta,
)
from ._backend import JobBackend
from ._backoff import Backoff
from ._context import JobContext
from ._errors import DiscardJob, JobTimeoutError, RetryJob
from ._handlers import JobBinding, JobTable, OnJobMeta, on_job
from ._job import JobMeta, Unique, job
from ._module import JobsAdminModule, JobsModule
from ._queue import JobQueue
from ._registry import JobRegistry
from ._runtime import JobsRuntime, attach_signals, validate_jobs
from ._schedule import Schedule, get_schedule, schedule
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
from ._telemetry import JobsTelemetry, NullJobsTelemetry, OpenTelemetryJobsTelemetry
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
    "Backoff",
    "DiscardJob",
    "HeartbeatResult",
    "InlineJobBackend",
    # backends
    "JobBackend",
    "JobBinding",
    "JobCancelled",
    "JobContext",
    "JobDead",
    "JobEnqueued",
    "JobEnvelope",
    "JobError",
    "JobErrorCode",
    # signals
    "JobEvent",
    "JobFailed",
    "JobMeta",
    # enqueueing and inspecting
    "JobQueue",
    "JobRecord",
    "JobRef",
    "JobRegistry",
    "JobStarted",
    "JobState",
    "JobSucceeded",
    "JobTable",
    "JobTimeoutError",
    "JobsAdminModule",
    # module wiring
    "JobsModule",
    # runtime and workers
    "JobsRuntime",
    "JobsSettings",
    "JobsTelemetry",
    "LaurenRequestContextAdapter",
    "MemoryJobBackend",
    "NullJobsTelemetry",
    "NullRequestContextAdapter",
    "OnJobMeta",
    "OpenTelemetryJobsTelemetry",
    # request-context seam
    "RequestContextAdapter",
    "RequestMeta",
    # control flow
    "RetryJob",
    "Schedule",
    "Unique",
    "WorkerOptions",
    "WorkerReport",
    "WorkerSupervisor",
    "Workers",
    "attach_signals",
    "get_schedule",
    # defining jobs
    "job",
    "on_job",
    "schedule",
    "validate_jobs",
]

try:
    __version__: str = version("lauren-jobs")
except PackageNotFoundError:  # pragma: no cover - running from a source tree without metadata
    __version__ = "0.0.0+unknown"
