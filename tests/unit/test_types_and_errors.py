from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any, cast

import pytest

from lauren_jobs import (
    DiscardJob,
    JobEnvelope,
    JobState,
    JobTimeoutError,
    RetryJob,
)
from lauren_jobs._errors import STARTUP_REASONS, startup_error, to_seconds

NOW = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


def test_terminal_states() -> None:
    assert {s for s in JobState if s.terminal} == {
        JobState.SUCCEEDED,
        JobState.DEAD,
        JobState.CANCELLED,
    }
    assert str(JobState.QUEUED) == "queued"


def test_envelope_wire_round_trip() -> None:
    env = JobEnvelope(
        id="abc",
        name="n",
        queue="q",
        payload=json.dumps({"a": [1, "é"]}).encode(),
        enqueued_at=NOW,
        max_attempts=4,
        priority=2,
        run_at=NOW + timedelta(seconds=9),
        attempt=1,
        unique_key="k",
        request_id="r",
        traceparent="00-x-y-01",
        lease=12.0,
    )
    wire = env.to_wire()
    body = json.loads(wire)
    assert set(body) == {"v", "id", "name", "payload", "payload_version", "max_concurrency", "meta"}
    assert body["payload"] == {"a": [1, "é"]}
    assert body["meta"]["request_id"] == "r" and body["meta"]["traceparent"] == "00-x-y-01"
    back = JobEnvelope.from_wire(wire)
    assert back.id == "abc" and back.run_at == env.run_at and back.enqueued_at == NOW
    assert json.loads(back.payload) == {"a": [1, "é"]}
    assert (back.queue, back.max_attempts, back.priority, back.attempt, back.lease) == (
        "q",
        4,
        2,
        1,
        12.0,
    )
    assert (back.unique_key, back.request_id, back.traceparent) == ("k", "r", "00-x-y-01")
    assert JobEnvelope.from_wire(wire.decode()).id == "abc"  # str input too


def test_envelope_without_run_at_round_trips() -> None:
    env = JobEnvelope(id="i", name="n", queue="q", payload=b"{}", enqueued_at=NOW)
    assert JobEnvelope.from_wire(env.to_wire()).run_at is None


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        b"{}",
        b'{"v": 1, "id": "i"}',
        b'{"v": 99, "id": "i", "name": "n", "payload": {}, "meta": {}}',
        b"[]",
    ],
)
def test_malformed_envelopes_raise_value_error(data: bytes) -> None:
    with pytest.raises(ValueError):
        JobEnvelope.from_wire(data)


def test_to_seconds() -> None:
    assert to_seconds(None, what="x") is None
    assert to_seconds(timedelta(minutes=2), what="x") == 120.0
    assert to_seconds(3, what="x") == 3.0
    for bad in ("5", True, [1]):
        with pytest.raises(TypeError):
            to_seconds(cast(Any, bad), what="x")
    for bad_value in (-1, float("nan"), float("inf"), timedelta(seconds=-1)):
        with pytest.raises(ValueError):
            to_seconds(bad_value, what="x")


def test_control_flow_exceptions() -> None:
    retry = RetryJob("later", after=timedelta(minutes=5))
    assert retry.after == 300.0 and retry.message == "later" and str(retry) == "later"
    assert RetryJob().after is None
    assert DiscardJob("gone").reason == "gone" and DiscardJob().reason == "discarded"
    timeout = JobTimeoutError(2.5)
    assert timeout.timeout == 2.5 and "2.5s" in str(timeout)
    for exc in (retry, DiscardJob(), timeout):
        assert isinstance(exc, Exception)


def test_startup_error_carries_a_stable_reason() -> None:
    err = startup_error("jobs_config", "boom", extra=1)
    assert err.detail["reason"] == "jobs_config" and err.detail["extra"] == 1
    assert len(STARTUP_REASONS) == len(set(STARTUP_REASONS)) and all(
        r.startswith("jobs_") for r in STARTUP_REASONS
    )
