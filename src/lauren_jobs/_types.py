"""Job states, the envelope that travels through backends, and the records read back (private)."""

from __future__ import annotations

import enum
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

#: Version of the envelope wire format (``JobEnvelope.to_wire``).
ENVELOPE_VERSION = 1


class JobState(enum.StrEnum):
    """Where a job is in its life.

    ``scheduled -> queued -> running -> succeeded``. A failed attempt that will
    be retried goes back to ``scheduled`` (with ``attempt >= 1`` and a
    ``last_error``); an exhausted or discarded job is ``dead``; ``cancelled``
    is reachable from any non-terminal state.
    """

    SCHEDULED = "scheduled"
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    DEAD = "dead"
    CANCELLED = "cancelled"

    @property
    def terminal(self) -> bool:
        """``True`` for ``succeeded``, ``dead`` (until requeued) and ``cancelled``."""
        return self in (JobState.SUCCEEDED, JobState.DEAD, JobState.CANCELLED)


class JobErrorCode:
    """Stable ``JobError.code`` values."""

    EXCEPTION = "exception"
    TIMEOUT = "timeout"
    PAYLOAD_INVALID = "payload_invalid"
    UNKNOWN_JOB = "unknown_job"
    DISCARDED = "discarded"
    RETRY_REQUESTED = "retry_requested"
    LEASE_EXPIRED = "lease_expired"


@dataclass(frozen=True, slots=True)
class JobError:
    """A summary of why an attempt failed (what ``JobRecord.last_error`` holds).

    ``code`` is one of :class:`JobErrorCode`; ``type`` the exception class path,
    ``message`` its text and ``traceback`` a truncated formatted traceback.
    """

    code: str
    type: str
    message: str
    traceback: str | None = None
    at: datetime | None = None


@dataclass(frozen=True, slots=True)
class JobRef:
    """What ``JobQueue.enqueue`` returns: enough to look the job up later."""

    id: str
    name: str
    queue: str
    state: JobState


@dataclass(frozen=True, slots=True)
class HeartbeatResult:
    """What a backend reports back from a lease heartbeat.

    ``cancel_requested``: ids whose cancellation was requested (cooperative
    cancel of a running job). ``lost``: ids this worker no longer holds (the
    lease expired and the job went elsewhere, or it already finished).
    """

    cancel_requested: frozenset[str] = frozenset()
    lost: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class JobEnvelope:
    """The unit a backend stores and hands to workers.

    ``payload`` is the compact JSON of the payload object. ``attempt`` is 0 until
    a worker leases the job, then the number of this delivery (1-based).
    ``max_attempts`` lives here so a backend can dead-letter a job whose lease
    keeps expiring without knowing the registry. ``run_at`` (aware UTC) is when
    the job becomes runnable; ``None`` means now.
    """

    id: str
    name: str
    queue: str
    payload: bytes
    enqueued_at: datetime
    max_attempts: int = 1
    priority: int = 0
    run_at: datetime | None = None
    attempt: int = 0
    unique_key: str | None = None
    request_id: str | None = None
    traceparent: str | None = None
    lease: float | None = None
    unique_ttl: float | None = None
    unique_on_conflict: str = "ignore"
    v: int = ENVELOPE_VERSION
    payload_version: int = 1
    max_concurrency: int | None = None

    def to_wire(self) -> bytes:
        """The envelope as JSON bytes: ``{v, id, name, payload, meta{...}}``."""
        body: dict[str, Any] = {
            "v": self.v,
            "id": self.id,
            "name": self.name,
            "payload": json.loads(self.payload),
            "payload_version": self.payload_version,
            "max_concurrency": self.max_concurrency,
            "meta": {
                "queue": self.queue,
                "priority": self.priority,
                "max_attempts": self.max_attempts,
                "run_at": None if self.run_at is None else self.run_at.isoformat(),
                "lease": self.lease,
                "request_id": self.request_id,
                "traceparent": self.traceparent,
                "enqueued_at": self.enqueued_at.isoformat(),
                "attempt": self.attempt,
                "unique_key": self.unique_key,
                "unique_ttl": self.unique_ttl,
                "unique_on_conflict": self.unique_on_conflict,
            },
        }
        return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_wire(cls, data: bytes | str) -> JobEnvelope:
        """Parse :meth:`to_wire` output; raises ``ValueError`` for anything malformed."""
        try:
            body = json.loads(data)
            meta = body["meta"]
            version = int(body["v"])
            if version != ENVELOPE_VERSION:
                raise ValueError(f"unsupported envelope version {version}")
            run_at = meta.get("run_at")
            return cls(
                id=str(body["id"]),
                name=str(body["name"]),
                queue=str(meta["queue"]),
                payload=json.dumps(
                    body["payload"], separators=(",", ":"), ensure_ascii=False
                ).encode("utf-8"),
                enqueued_at=datetime.fromisoformat(meta["enqueued_at"]),
                max_attempts=int(meta["max_attempts"]),
                priority=int(meta.get("priority", 0)),
                run_at=None if run_at is None else datetime.fromisoformat(run_at),
                attempt=int(meta.get("attempt", 0)),
                unique_key=meta.get("unique_key"),
                unique_ttl=meta.get("unique_ttl"),
                unique_on_conflict=meta.get("unique_on_conflict", "ignore"),
                request_id=meta.get("request_id"),
                traceparent=meta.get("traceparent"),
                lease=meta.get("lease"),
                v=version,
                payload_version=int(body.get("payload_version", 1)),
                max_concurrency=body.get("max_concurrency"),
            )
        except (KeyError, TypeError, AttributeError) as exc:
            raise ValueError(f"malformed job envelope: {exc!r}") from exc


@dataclass(frozen=True, slots=True)
class JobRecord:
    """A job as a backend (or ``JobQueue.get``) reports it.

    ``payload`` is the decoded payload object when the job's type is known to
    the caller (``JobQueue.get``, the test helpers) and ``None`` when it is not
    (a backend reading on its own); ``payload_json`` is always the raw JSON.
    """

    id: str
    name: str
    queue: str
    state: JobState
    attempt: int
    max_attempts: int
    priority: int
    enqueued_at: datetime
    run_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    last_error: JobError | None
    worker_id: str | None
    lease_expires_at: datetime | None
    cancel_requested: bool
    payload_json: bytes
    result: bytes | None = None
    request_id: str | None = None
    traceparent: str | None = None
    payload: Any = None
    payload_version: int = 1
