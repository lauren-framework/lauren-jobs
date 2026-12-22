"""Request-context propagation (private; public via ``lauren_jobs``).

A job continues the request that enqueued it: ``capture`` runs in the enqueuing
process and stores the request id and W3C ``traceparent`` on the envelope;
``activate`` wraps each execution in the worker. The default adapter uses
lauren's own request context, so ``lauren.current_context()`` and lauren's
logging work inside a handler as they do inside a request.
"""

from __future__ import annotations

import contextlib
from collections.abc import Generator
from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

from lauren import current_context

if TYPE_CHECKING:
    from lauren import LaurenApp


@dataclass(frozen=True, slots=True)
class RequestMeta:
    """The correlation data a job carries from the request that enqueued it.

    ``job_name`` and ``handler`` describe the running job; they are set for
    ``activate`` only.
    """

    request_id: str | None = None
    traceparent: str | None = None
    job_name: str | None = None
    handler: str | None = None


@runtime_checkable
class RequestContextAdapter(Protocol):
    """Reads correlation data at enqueue time and re-establishes it around a job run.

    An adapter with a ``bind(app)`` method is given the app when it starts.
    """

    def capture(self) -> RequestMeta:
        """The current request's ids (empty ``RequestMeta`` outside a request)."""

    def activate(self, meta: RequestMeta) -> AbstractContextManager[None]:
        """A context manager that makes ``meta`` current while a job executes."""


class LaurenRequestContextAdapter:
    """The default adapter: lauren's request context (``kind="job"`` while a job runs).

    ``capture`` reads the request id and trace of the current
    :class:`lauren.RequestContext`. ``activate`` opens
    ``app.context_scope("job", ...)`` with them; a job enqueued outside a request
    gets a fresh request id on first use.
    """

    def __init__(self) -> None:
        self._app: LaurenApp | None = None

    def bind(self, app: LaurenApp) -> None:
        """Remember the app whose observability settings the job contexts use."""
        self._app = app

    def capture(self) -> RequestMeta:
        context = current_context()
        if context is None:
            return RequestMeta()
        trace = context.trace
        return RequestMeta(
            request_id=context.request_id,
            traceparent=None if trace is None else trace.child().to_headers()["traceparent"],
        )

    @contextlib.contextmanager
    def activate(self, meta: RequestMeta) -> Generator[None, None, None]:
        if self._app is None:
            yield
            return
        with self._app.context_scope(
            "job",
            name=meta.job_name or "",
            request_id=meta.request_id,
            traceparent=meta.traceparent,
            handler=meta.handler,
        ):
            yield


class NullRequestContextAdapter:
    """Opts out: captures nothing, activates nothing."""

    def capture(self) -> RequestMeta:
        return RequestMeta()

    @contextlib.contextmanager
    def activate(self, meta: RequestMeta) -> Generator[None, None, None]:
        yield
