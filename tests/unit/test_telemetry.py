from __future__ import annotations

from contextlib import contextmanager
from typing import Any, cast

import pytest

from lauren_jobs import JobsTelemetry, NullJobsTelemetry, OpenTelemetryJobsTelemetry


def test_noop_telemetry_needs_no_optional_dependency() -> None:
    telemetry = NullJobsTelemetry()
    assert telemetry.capture_traceparent() is None
    with telemetry.job_span("job", {}, None):
        pass


def test_opentelemetry_is_constructible_when_extra_is_installed() -> None:
    try:
        telemetry = OpenTelemetryJobsTelemetry()
    except ImportError as exc:
        assert "lauren-jobs[otel]" in str(exc)
    else:
        assert telemetry.capture_traceparent() is None
        with telemetry.job_span("job", {"job.name": "test"}, None):
            pass


def test_custom_telemetry_contract_shape() -> None:
    class Custom:
        def capture_traceparent(self) -> str:
            return "00-abc-def-01"

        @contextmanager
        def job_span(self, name, attributes, traceparent):
            yield

    telemetry = Custom()
    assert telemetry.capture_traceparent().startswith("00-")
    with telemetry.job_span("job", {}, telemetry.capture_traceparent()):
        pass
    assert isinstance(telemetry, JobsTelemetry)


def test_opentelemetry_import_error_explains_optional_extra(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import builtins

    original_import = builtins.__import__

    def without_opentelemetry(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "opentelemetry" or name.startswith("opentelemetry."):
            raise ImportError("simulated missing optional dependency")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_opentelemetry)
    with pytest.raises(ImportError, match=r"requires opentelemetry-api.*lauren-jobs\[otel\]"):
        OpenTelemetryJobsTelemetry()


def test_opentelemetry_captures_parent_and_records_consumer_span(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from contextlib import nullcontext
    from types import SimpleNamespace

    calls: dict[str, Any] = {}
    parent = object()
    span_kind = object()

    class Tracer:
        def start_as_current_span(self, name: str, **kwargs: object):
            calls["span"] = (name, kwargs)
            return nullcontext()

    tracer = Tracer()
    fake_trace = SimpleNamespace(
        get_tracer=lambda name: (calls.setdefault("tracer_name", name), tracer)[1]
    )
    fake_propagate = SimpleNamespace(
        inject=lambda carrier: carrier.update(traceparent="00-parent-span-01"),
        extract=lambda carrier: (calls.setdefault("carrier", carrier.copy()), parent)[1],
    )
    fake_context = SimpleNamespace()
    fake_kind = SimpleNamespace(CONSUMER=span_kind)
    import sys
    from types import ModuleType

    api = cast(Any, ModuleType("opentelemetry"))
    api.context = fake_context
    api.propagate = fake_propagate
    api.trace = fake_trace
    trace_module = cast(Any, ModuleType("opentelemetry.trace"))
    trace_module.SpanKind = fake_kind
    monkeypatch.setitem(sys.modules, "opentelemetry", api)
    monkeypatch.setitem(sys.modules, "opentelemetry.trace", trace_module)
    telemetry = OpenTelemetryJobsTelemetry(tracer_name="unit-test")
    assert calls["tracer_name"] == "unit-test"
    assert telemetry.capture_traceparent() == "00-parent-span-01"
    attributes = {"job.name": "task"}
    with telemetry.job_span("task", attributes, "00-parent-span-01"):
        pass
    assert calls["carrier"] == {"traceparent": "00-parent-span-01"}
    name, options = calls["span"]
    assert name == "task"
    assert options == {
        "context": parent,
        "kind": span_kind,
        "attributes": attributes,
        "record_exception": True,
        "set_status_on_exception": True,
    }


def test_package_import_does_not_import_opentelemetry() -> None:
    import subprocess
    import sys

    script = """
import builtins
original = builtins.__import__
def guarded(name, *args, **kwargs):
    if name == 'opentelemetry' or name.startswith('opentelemetry.'):
        raise AssertionError('optional OpenTelemetry imported during package import')
    return original(name, *args, **kwargs)
builtins.__import__ = guarded
import lauren_jobs
assert lauren_jobs.NullJobsTelemetry().capture_traceparent() is None
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
