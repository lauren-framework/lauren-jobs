"""Deterministic Redis backend checks; no external Redis service is required."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from importlib.util import find_spec

import pytest

from lauren_jobs._types import JobEnvelope, JobState

if find_spec("redis") is None:
    pytestmark = pytest.mark.skip(reason="install lauren-jobs[redis] to test the optional backend")
else:
    from lauren_jobs.backends.redis import RedisJobBackend


def _env(job_id: str, *, priority: int = 0, queue: str = "default") -> JobEnvelope:
    return JobEnvelope(id=job_id, name="Example", queue=queue, payload=b"{}", enqueued_at=datetime(2025, 1, 1, tzinfo=UTC), priority=priority)


def test_record_roundtrip_preserves_envelope_metadata() -> None:
    backend = RedisJobBackend(client=object())
    row = backend._serialize(_env("j-1", priority=5), JobState.QUEUED)
    record = backend._record(row)
    assert (record.id, record.queue, record.priority) == ("j-1", "default", 5)
    assert record.payload_json == b"{}"


def test_stored_row_has_all_lifecycle_fields() -> None:
    backend = RedisJobBackend(client=object())
    row = backend._serialize(_env("j-2"), JobState.SCHEDULED)
    assert json.loads(json.dumps(row)) == row
    assert row["state"] == JobState.SCHEDULED.value
    assert row["attempt"] == 0
    assert row["cancel_requested"] is False
    assert row["worker_id"] is None


def test_completion_transition_script_checks_owner_and_attempt() -> None:
    from lauren_jobs.backends.redis import _MUTATE
    assert "r.worker_id ~= ARGV[2]" in _MUTATE
    assert "tonumber(r.attempt) ~= tonumber(ARGV[3])" in _MUTATE
    assert "redis.call('ZREM'" in _MUTATE


def test_payload_and_result_are_binary_safe() -> None:
    from dataclasses import replace
    backend = RedisJobBackend(client=object())
    row = backend._serialize(replace(_env("binary"), payload=b"\x00\xff"), JobState.QUEUED)
    row["result"] = "AP8="
    record = backend._record(row)
    assert record.payload_json == b"\x00\xff"
    assert record.result == b"\x00\xff"


def test_lease_helpers_are_fenced_and_reclaim_expired_rows() -> None:
    from lauren_jobs.backends.redis import _HEARTBEAT, _RECLAIM
    assert "tonumber(r.attempt) ~= tonumber(ARGV[2])" in _HEARTBEAT
    assert "r.lease_expires_at > ARGV[1]" in _RECLAIM


def test_scheduler_scripts_use_token_fencing_and_cursor_is_namespaced() -> None:
    import inspect

    from lauren_jobs.backends.redis import RedisJobBackend
    source = inspect.getsource(RedisJobBackend)
    assert "redis.call('GET',KEYS[1])==ARGV[1]" in source
    assert ":scheduler:cursor:" in source
    assert "nx=True" in source
