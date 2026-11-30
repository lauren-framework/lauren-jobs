from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

import pytest
from lauren.exceptions import DecoratorUsageError

from lauren_jobs import OnJobMeta, on_job


@dataclass
class P:
    x: int


def test_attaches_metadata_and_returns_the_same_function() -> None:
    async def handler(self, payload: P) -> None: ...  # type: ignore[no-untyped-def]

    assert on_job(P)(handler) is handler
    assert cast(Any, handler).__lauren_on_job__ == OnJobMeta(P)


def test_bare_usage_is_rejected() -> None:
    with pytest.raises(DecoratorUsageError, match="@on_job"):

        @on_job  # type: ignore[arg-type]
        async def handler(self, payload: P) -> None: ...  # type: ignore[no-untyped-def]


@pytest.mark.parametrize("target", [None, 5, "P", staticmethod(lambda p: None)])
def test_requires_the_job_class(target: object) -> None:
    with pytest.raises(DecoratorUsageError):
        on_job(target)


def test_one_handler_serves_one_job_type() -> None:
    async def handler(self, payload: P) -> None: ...  # type: ignore[no-untyped-def]

    on_job(P)(handler)
    with pytest.raises(DecoratorUsageError, match="already has an @on_job"):
        on_job(P)(handler)


def test_rejects_static_methods_generators_and_non_callables() -> None:
    with pytest.raises(DecoratorUsageError):
        on_job(P)(staticmethod(lambda p: None))  # type: ignore[type-var]
    with pytest.raises(DecoratorUsageError):
        on_job(P)(classmethod(lambda cls, p: None))  # type: ignore[type-var]

    def gen(self, payload: P):  # type: ignore[no-untyped-def]
        yield 1

    async def agen(self, payload: P):  # type: ignore[no-untyped-def]
        yield 1

    with pytest.raises(DecoratorUsageError, match="generator"):
        on_job(P)(gen)
    with pytest.raises(DecoratorUsageError, match="generator"):
        on_job(P)(agen)
    with pytest.raises(DecoratorUsageError):
        on_job(P)(42)  # type: ignore[type-var]
