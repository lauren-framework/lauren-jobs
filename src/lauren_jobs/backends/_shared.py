"""Helpers the durable backends share: envelope JSON, uniqueness digests, argument checks (private)."""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from .._types import JobEnvelope


def check_keep_results(limit: Any) -> int:
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
        raise ValueError(f"keep_results must be an integer >= 0, got {limit!r}")
    return limit


def require_aware(occurrence: datetime) -> datetime:
    """``occurrence`` in UTC (``ValueError`` for a naive datetime)."""
    if occurrence.tzinfo is None or occurrence.utcoffset() is None:
        raise ValueError("occurrence must be timezone-aware")
    return occurrence.astimezone(UTC)


def unique_digest(env: JobEnvelope) -> str | None:
    """A fixed-size identity for ``(job name, unique key)``, or ``None`` when the job is not unique.

    Hashing keeps index entries small and accepts any key text.
    """
    if env.unique_key is None or env.unique_ttl is None:
        return None
    identity = json.dumps([env.name, env.unique_key]).encode("ascii")
    return hashlib.sha256(identity).hexdigest()


def envelope_to_json(env: JobEnvelope) -> str:
    """Every envelope field as ASCII JSON; the payload bytes survive untouched (base64)."""
    return json.dumps(
        {
            "v": env.v,
            "id": env.id,
            "name": env.name,
            "queue": env.queue,
            "payload": base64.b64encode(env.payload).decode("ascii"),
            "payload_version": env.payload_version,
            "enqueued_at": env.enqueued_at.isoformat(),
            "run_at": None if env.run_at is None else env.run_at.isoformat(),
            "max_attempts": env.max_attempts,
            "priority": env.priority,
            "attempt": env.attempt,
            "lease": env.lease,
            "max_concurrency": env.max_concurrency,
            "unique_key": env.unique_key,
            "unique_ttl": env.unique_ttl,
            "unique_on_conflict": env.unique_on_conflict,
            "request_id": env.request_id,
            "traceparent": env.traceparent,
        },
        separators=(",", ":"),
    )


def envelope_from_json(text: str, *, attempt: int | None = None) -> JobEnvelope:
    """The inverse of :func:`envelope_to_json`; raises ``ValueError`` / ``KeyError`` / ``TypeError``."""
    data = json.loads(text)
    run_at = data["run_at"]
    return JobEnvelope(
        id=data["id"],
        name=data["name"],
        queue=data["queue"],
        payload=base64.b64decode(data["payload"], validate=True),
        enqueued_at=datetime.fromisoformat(data["enqueued_at"]),
        max_attempts=data["max_attempts"],
        priority=data["priority"],
        run_at=None if run_at is None else datetime.fromisoformat(run_at),
        attempt=data["attempt"] if attempt is None else attempt,
        unique_key=data["unique_key"],
        request_id=data["request_id"],
        traceparent=data["traceparent"],
        lease=data["lease"],
        unique_ttl=data["unique_ttl"],
        unique_on_conflict=data["unique_on_conflict"],
        v=data["v"],
        payload_version=data["payload_version"],
        max_concurrency=data["max_concurrency"],
    )
