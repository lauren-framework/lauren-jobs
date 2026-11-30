"""The seam for request-context propagation (private; public via ``lauren_jobs``).

Core's request-context / ``traceparent`` machinery (F18) is not in lauren 1.13,
so today nothing fills ``request_id`` / ``traceparent`` automatically: the
default adapter is a no-op, and callers may pass both to
``JobQueue.enqueue(..., request_id=..., traceparent=...)``. When core ships a
context API, an adapter implementing :class:`RequestContextAdapter` plugs in
through ``JobsModule.for_root(request_context=...)`` without touching the
envelope: ``capture`` runs in the enqueuing process, ``activate`` wraps each
execution in the worker.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol, runtime_checkable


@dataclass(frozen=True, slots=True)
class RequestMeta:
    """The correlation data a job carries from the request that enqueued it."""

    request_id: str | None = None
    traceparent: str | None = None


@runtime_checkable
class RequestContextAdapter(Protocol):
    """Reads correlation data at enqueue time and re-establishes it around a job run."""

    def capture(self) -> RequestMeta:
        """The current request's ids (empty ``RequestMeta`` outside a request)."""
        ...

    def activate(self, meta: RequestMeta) -> AbstractContextManager[None]:
        """A context manager that makes ``meta`` current while a job executes."""
        ...


class NullRequestContextAdapter:
    """The default adapter: captures nothing, activates nothing."""

    def capture(self) -> RequestMeta:
        return RequestMeta()

    @contextlib.contextmanager
    def activate(self, meta: RequestMeta) -> Iterator[None]:
        yield
