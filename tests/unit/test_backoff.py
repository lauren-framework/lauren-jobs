from __future__ import annotations

import random
from typing import Any

import pytest
from lauren.exceptions import DecoratorUsageError

from lauren_jobs import Backoff


def test_exponential_growth_and_cap_without_jitter() -> None:
    backoff = Backoff.exponential(initial=2.0, factor=2.0, max=20.0, jitter=0.0)
    assert [backoff.delay(n) for n in range(1, 7)] == [2.0, 4.0, 8.0, 16.0, 20.0, 20.0]
    assert backoff.delay(0) == 2.0  # clamped to the first attempt


def test_huge_attempt_numbers_do_not_overflow() -> None:
    backoff = Backoff.exponential(initial=1.0, factor=10.0, max=300.0, jitter=0.0)
    assert backoff.delay(10_000) == 300.0


def test_jitter_stays_within_bounds_and_below_max() -> None:
    backoff = Backoff.exponential(initial=10.0, factor=2.0, max=100.0, jitter=0.25)
    rng = random.Random(1234)
    for attempt in range(1, 9):
        base = min(10.0 * 2.0 ** (attempt - 1), 100.0)
        for _ in range(200):
            value = backoff.delay(attempt, rng)
            assert base * 0.75 - 1e-9 <= value <= min(base * 1.25, 100.0) + 1e-9
    assert len({backoff.delay(3, rng) for _ in range(20)}) > 1  # actually jittered


def test_default_rng_is_used_when_none_given() -> None:
    backoff = Backoff.exponential(initial=10.0, jitter=0.5)
    assert 5.0 <= backoff.delay(1) <= 15.0


def test_fixed_backoff() -> None:
    assert [Backoff.fixed(30.0).delay(n) for n in (1, 2, 9)] == [30.0, 30.0, 30.0]
    jittery = Backoff.fixed(10.0, jitter=0.5)
    assert all(5.0 <= jittery.delay(1) <= 10.0 for _ in range(50))  # never above max


@pytest.mark.parametrize(
    "kwargs",
    [
        {"initial": 0},
        {"initial": -1.0},
        {"initial": float("nan")},
        {"initial": True},
        {"initial": "1"},
        {"factor": 0.5},
        {"initial": 10.0, "max": 5.0},
        {"jitter": 1.5},
        {"jitter": -0.1},
        {"jitter": float("inf")},
        {"jitter": True},
    ],
)
def test_exponential_rejects_bad_values(kwargs: dict[str, Any]) -> None:
    with pytest.raises(DecoratorUsageError):
        Backoff.exponential(**kwargs)  # type: ignore[arg-type]


def test_fixed_rejects_bad_values() -> None:
    with pytest.raises(DecoratorUsageError):
        Backoff.fixed(0)
    with pytest.raises(DecoratorUsageError):
        Backoff.fixed(5.0, jitter=2.0)
