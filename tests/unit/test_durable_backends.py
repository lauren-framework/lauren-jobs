"""What the Redis and PostgreSQL backends decide without a server (see test_services.py for the rest)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from lauren_jobs import JobEnvelope
from lauren_jobs.backends import _shared

pytestmark = pytest.mark.unit

ENV = JobEnvelope(
    id="j",
    name="N",
    queue="q",
    payload=b"\x00\xff",
    enqueued_at=datetime(2025, 1, 1, tzinfo=UTC),
    max_attempts=4,
    priority=-3,
    run_at=datetime(2025, 1, 2, tzinfo=UTC),
    unique_key="k",
    unique_ttl=5.0,
    unique_on_conflict="reject",
    request_id="r",
    traceparent="t",
    lease=2.5,
    payload_version=7,
    max_concurrency=2,
)


def test_envelope_json_round_trips_every_field() -> None:
    text = _shared.envelope_to_json(ENV)
    assert text.isascii()
    assert _shared.envelope_from_json(text) == ENV
    assert _shared.envelope_from_json(text, attempt=3).attempt == 3


@pytest.mark.parametrize("text", ["", "[]", "{}", '{"payload": "*"}'])
def test_malformed_envelopes_raise_ordinary_errors(text: str) -> None:
    with pytest.raises((ValueError, KeyError, TypeError)):
        _shared.envelope_from_json(text)


def test_unique_digest_separates_name_and_key() -> None:
    from dataclasses import replace

    one = _shared.unique_digest(replace(ENV, name="a", unique_key="b c"))
    two = _shared.unique_digest(replace(ENV, name="a b", unique_key="c"))
    assert one != two and one is not None and len(one) == 64
    assert _shared.unique_digest(replace(ENV, unique_ttl=None)) is None
    assert _shared.unique_digest(replace(ENV, unique_key="\udc80\x00")) is not None


def test_argument_checks() -> None:
    assert _shared.check_keep_results(0) == 0
    for bad in (-1, True, 1.5):
        with pytest.raises(ValueError, match="keep_results"):
            _shared.check_keep_results(bad)
    with pytest.raises(ValueError, match="timezone-aware"):
        _shared.require_aware(datetime(2025, 1, 1))


# -- PostgreSQL ----------------------------------------------------------


@pytest.mark.parametrize(
    "table",
    ["", "1jobs", "jobs; drop table x", 'jobs"', "jobs.x", "jöbs", "jobs\n", "x" * 51, None],
)
def test_postgres_rejects_anything_but_a_plain_table_name(table: Any) -> None:
    postgres = pytest.importorskip("lauren_jobs.backends.postgres", exc_type=ImportError)
    with pytest.raises(ValueError, match="simple SQL identifier"):
        postgres.PostgresJobBackend(dsn="postgres://x", table=table)
    if isinstance(table, str):
        with pytest.raises(ValueError, match="simple SQL identifier"):
            postgres.PostgresJobBackend.schema_sql(table)


def test_postgres_needs_exactly_one_connection_source() -> None:
    postgres = pytest.importorskip("lauren_jobs.backends.postgres", exc_type=ImportError)
    for kwargs in ({}, {"pool": object(), "dsn": "postgres://x"}):
        with pytest.raises(ValueError, match="pool or dsn"):
            postgres.PostgresJobBackend(**kwargs)


class _Pool:
    """The slice of an asyncpg pool that setup and shutdown touch."""

    def __init__(self) -> None:
        self.closed = 0

    async def close(self) -> None:
        self.closed += 1


async def test_postgres_builds_one_pool_and_closes_only_its_own(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    postgres = pytest.importorskip("lauren_jobs.backends.postgres", exc_type=ImportError)
    pools: list[_Pool] = []

    async def create_pool(dsn: str, **_: Any) -> _Pool:
        await asyncio.sleep(0)
        pools.append(_Pool())
        return pools[-1]

    monkeypatch.setattr(postgres.asyncpg, "create_pool", create_pool)
    backend = postgres.PostgresJobBackend(dsn="postgres://x", create_tables=False)
    await asyncio.gather(*(backend.startup() for _ in range(5)), backend.initialize())
    assert len(pools) == 1
    await backend.aclose()
    await backend.aclose()
    assert pools[0].closed == 1

    mine = _Pool()
    injected = postgres.PostgresJobBackend(mine, create_tables=False)
    await injected.startup()
    await injected.aclose()
    assert mine.closed == 0


# -- Redis ---------------------------------------------------------------


def test_redis_validates_its_connection_and_namespace() -> None:
    redis = pytest.importorskip("lauren_jobs.backends.redis", exc_type=ImportError)
    with pytest.raises(ValueError, match="client or url"):
        redis.RedisJobBackend()
    for namespace in ("", ":", "a b", "{a}", None):
        with pytest.raises(ValueError, match="namespace"):
            redis.RedisJobBackend(url="redis://localhost", namespace=namespace)
    backend = redis.RedisJobBackend(url="redis://localhost", namespace="app:")
    assert backend._prefix == "{app}:"  # one Redis Cluster slot


def test_redis_times_are_exact_microseconds() -> None:
    redis = pytest.importorskip("lauren_jobs.backends.redis", exc_type=ImportError)
    instant = datetime(2071, 5, 6, 7, 8, 9, 123457, tzinfo=UTC)
    assert redis._from_us(str(redis._to_us(instant))) == instant
    assert redis._from_us(None) is None and redis._from_us("") is None
    assert redis._to_us(instant + timedelta(microseconds=1)) - redis._to_us(instant) == 1


def test_redis_record_survives_an_error_without_a_time() -> None:
    redis = pytest.importorskip("lauren_jobs.backends.redis", exc_type=ImportError)
    record = redis.RedisJobBackend._record(
        {
            "env": _shared.envelope_to_json(ENV),
            "state": "dead",
            "attempt": "2",
            "error": json.dumps({"code": "x", "type": "E", "message": "m", "at": None}),
        }
    )
    assert record.last_error is not None and record.last_error.at is None
    assert record.payload_json == b"\x00\xff"


def test_unknown_backend_names_are_attribute_errors() -> None:
    import lauren_jobs.backends as backends

    with pytest.raises(AttributeError, match="NoSuchBackend"):
        _ = backends.NoSuchBackend
