"""Optional OpenTelemetry integration (private; public via ``lauren_jobs``)."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class JobsTelemetry(Protocol):
    """Tracer operations used by the queue and executor."""

    def capture_traceparent(self) -> str | None: ...

    def job_span(self, name: str, attributes: dict[str, Any], traceparent: str | None) -> Any: ...


class NullJobsTelemetry:
    """No-op default; importing lauren_jobs does not require OpenTelemetry."""

    def capture_traceparent(self) -> None:
        return None

    @contextmanager
    def job_span(
        self, name: str, attributes: dict[str, Any], traceparent: str | None
    ) -> Generator[None, None, None]:
        yield


class OpenTelemetryJobsTelemetry:
    """Bridge job enqueue and execution to the OpenTelemetry API.

    Requires ``lauren-jobs[otel]``. The parent trace is propagated using W3C
    ``traceparent``; execution spans include stable job identity attributes.
    """

    def __init__(self, *, tracer_name: str = "lauren_jobs") -> None:
        try:
            from opentelemetry import context, propagate, trace
            from opentelemetry.trace import SpanKind
        except ImportError as exc:  # pragma: no cover - optional extra
            raise ImportError(
                "OpenTelemetryJobsTelemetry requires opentelemetry-api; install lauren-jobs[otel]"
            ) from exc
        self._context = context
        self._propagate = propagate
        self._trace = trace
        self._span_kind = SpanKind
        self._tracer = trace.get_tracer(tracer_name)

    def capture_traceparent(self) -> str | None:
        carrier: dict[str, str] = {}
        self._propagate.inject(carrier)
        return carrier.get("traceparent")

    @contextmanager
    def job_span(
        self, name: str, attributes: dict[str, Any], traceparent: str | None
    ) -> Generator[None, None, None]:
        carrier = {} if traceparent is None else {"traceparent": traceparent}
        parent = self._propagate.extract(carrier)
        with self._tracer.start_as_current_span(
            name,
            context=parent,
            kind=self._span_kind.CONSUMER,
            attributes=attributes,
            record_exception=True,
            set_status_on_exception=True,
        ):
            yield


__all__ = ["JobsTelemetry", "NullJobsTelemetry", "OpenTelemetryJobsTelemetry"]
