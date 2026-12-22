from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, cast

import pytest
from lauren.exceptions import DecoratorUsageError

from lauren_jobs import Backoff, JobMeta, Unique, job
from lauren_jobs._job import get_job_meta


def test_bare_usage_is_rejected() -> None:
    with pytest.raises(DecoratorUsageError):

        @job  # type: ignore[call-overload,misc]
        @dataclass
        class Bare:
            x: int


def test_positional_arguments_are_rejected() -> None:
    with pytest.raises(DecoratorUsageError, match="keyword options only"):
        job("emails")  # type: ignore[call-overload]


def test_metadata_is_attached_to_the_same_object() -> None:
    @dataclass(frozen=True)
    class Payload:
        x: int

    decorated = job(queue="q", max_attempts=7, timeout=timedelta(seconds=90), priority=3, lease=45)(
        Payload
    )
    assert decorated is Payload
    meta = get_job_meta(Payload)
    assert isinstance(meta, JobMeta)
    assert (meta.queue, meta.max_attempts, meta.timeout, meta.priority, meta.lease) == (
        "q",
        7,
        90.0,
        3,
        45.0,
    )
    assert meta.retry_on == (Exception,) and meta.discard_on == ()
    assert isinstance(meta.backoff, Backoff)
    assert meta.name.endswith("Payload") and "<locals>" not in meta.name
    assert Payload.__dict__["__lauren_job__"] is meta


def test_name_can_be_pinned() -> None:
    @job(name="welcome-email")
    @dataclass
    class Welcome:
        x: int

    meta = get_job_meta(Welcome)
    assert meta is not None and meta.name == "welcome-email"


def test_subclass_of_a_job_is_not_a_job_unless_redecorated() -> None:
    @job(name="base")
    @dataclass
    class Base:
        x: int

    @dataclass
    class Child(Base):
        pass

    assert get_job_meta(Base) is not None
    assert get_job_meta(Child) is None  # strict inheritance: read from cls.__dict__ only
    assert job(name="child")(Child) is Child
    child_meta = get_job_meta(Child)
    base_meta = get_job_meta(Base)
    assert child_meta is not None and child_meta.name == "child"
    assert base_meta is not None and base_meta.name == "base"


def test_get_job_meta_on_non_classes() -> None:
    assert get_job_meta(42) is None
    assert get_job_meta(None) is None


def test_retry_and_discard_accept_single_classes_or_tuples() -> None:
    @job(retry_on=ValueError, discard_on=(KeyError, TypeError))
    @dataclass
    class P:
        x: int

    meta = get_job_meta(P)
    assert meta is not None
    assert meta.retry_on == (ValueError,) and meta.discard_on == (KeyError, TypeError)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"name": ""},
        {"name": " padded "},
        {"name": "has space"},
        {"name": "x" * 300},
        {"name": 5},
        {"queue": "bad queue"},
        {"max_attempts": 0},
        {"max_attempts": True},
        {"max_attempts": 1.5},
        {"priority": "high"},
        {"priority": True},
        {"backoff": 5},
        {"unique": "k"},
        {"timeout": 0},
        {"timeout": -1},
        {"timeout": "30"},
        {"timeout": float("inf")},
        {"timeout": True},
        {"lease": 0},
        {"retry_on": (int,)},
        {"retry_on": (ValueError, "x")},
        {"discard_on": KeyboardInterrupt},
    ],
)
def test_invalid_options_are_rejected_at_decoration_time(kwargs: dict[str, Any]) -> None:
    with pytest.raises(DecoratorUsageError):
        job(**kwargs)  # type: ignore[arg-type]


def test_decorating_a_non_class_is_rejected() -> None:
    with pytest.raises(DecoratorUsageError):
        job()(cast(Any, lambda: None))


def test_unique_validates_its_arguments() -> None:
    ok = Unique(key=lambda p: "k", ttl=timedelta(minutes=1))
    assert ok.on_conflict == "ignore"
    assert Unique(key=str, ttl=timedelta(seconds=1), on_conflict="reject").on_conflict == "reject"
    with pytest.raises(DecoratorUsageError):
        Unique(key=cast(Any, "nope"), ttl=timedelta(seconds=1))
    with pytest.raises(DecoratorUsageError):
        Unique(key=str, ttl=timedelta(0))
    with pytest.raises(DecoratorUsageError):
        Unique(key=str, ttl=cast(Any, 60))
    with pytest.raises(DecoratorUsageError):
        Unique(key=str, ttl=timedelta(seconds=1), on_conflict=cast(Any, "explode"))
