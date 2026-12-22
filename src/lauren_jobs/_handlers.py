"""``@on_job`` and the startup pass that binds every job to exactly one handler (private).

The decorator only validates its argument and attaches an :class:`OnJobMeta` to
the method (``__lauren_on_job__``). Once the app is built, :func:`compile_table`
walks the container's providers, finds the marked methods (first definition in
the MRO wins, like a route, so an undecorated override drops the marker),
checks every binding and compiles the ``name -> JobBinding`` table the worker
dispatches from. Nothing is reflected at run time.
"""

from __future__ import annotations

import inspect
import typing
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Any, TypeVar

from lauren.exceptions import DecoratorUsageError

from ._codec import compile_decoder, payload_kind
from ._context import JobContext
from ._errors import (
    JOBS_AMBIGUOUS_HANDLER,
    JOBS_BAD_HANDLER_SIGNATURE,
    JOBS_BAD_PAYLOAD,
    JOBS_MISSING_HANDLER,
    JOBS_UNREGISTERED_TYPE,
    startup_error,
)
from ._job import JobMeta
from ._registry import JobRegistry

F = TypeVar("F")

#: Marker attribute set on a handler method by :func:`on_job`.
ON_JOB_META = "__lauren_on_job__"


@dataclass(frozen=True, slots=True)
class OnJobMeta:
    """The job type an ``@on_job`` method handles."""

    job_type: type


def on_job(job_type: Any = None) -> Callable[[F], F]:
    """Mark a method of an ``@injectable`` class as the handler of ``job_type``.

    ::

        @injectable()
        class EmailJobs:
            def __init__(self, mailer: Mailer) -> None: ...

            @on_job(SendWelcomeEmail)
            async def send_welcome(self, job: SendWelcomeEmail, ctx: JobContext) -> None: ...

    The first parameter after ``self`` is annotated with the job type; an
    optional second one is ``ctx: JobContext``; nothing else is allowed. The
    method may be sync (it runs on a worker thread) or async. Exactly one
    handler per job type is allowed; this is checked, with the rest of the
    wiring, at startup. Must be called with the job class.
    """
    if inspect.isfunction(job_type) or isinstance(job_type, (staticmethod, classmethod)):
        raise DecoratorUsageError(
            "@on_job must be called with the job class: write @on_job(MyJob)",
            detail={
                "decorator": "on_job",
                "target": getattr(job_type, "__qualname__", repr(job_type)),
            },
        )
    if not isinstance(job_type, type):
        raise DecoratorUsageError(
            f"@on_job takes the job payload class, got {job_type!r}: write @on_job(MyJob)",
            detail={"decorator": "on_job", "got": repr(job_type)},
        )
    meta = OnJobMeta(job_type)

    def decorator(fn: F) -> F:
        target: Any = fn
        if isinstance(fn, (staticmethod, classmethod)) or not callable(target):
            raise DecoratorUsageError(
                f"@on_job decorates an instance method of an @injectable class, got {fn!r}",
                detail={"decorator": "on_job", "target": repr(fn)},
            )
        if getattr(target, ON_JOB_META, None) is not None:
            raise DecoratorUsageError(
                f"{getattr(target, '__qualname__', target)} already has an @on_job; "
                "a handler serves exactly one job type",
                detail={
                    "decorator": "on_job",
                    "target": getattr(target, "__qualname__", repr(target)),
                },
            )
        if inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target):
            raise DecoratorUsageError(
                f"{getattr(target, '__qualname__', target)} is a generator; a job handler must be a "
                "plain or async method",
                detail={
                    "decorator": "on_job",
                    "target": getattr(target, "__qualname__", repr(target)),
                },
            )
        setattr(target, ON_JOB_META, meta)
        return fn

    return decorator


# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HandlerEntry:
    """One marked method found on a provider."""

    token: Any
    owner: type
    attr_name: str
    func: Any
    meta: OnJobMeta

    @property
    def label(self) -> str:
        return f"{self.owner.__qualname__}.{self.attr_name}"


def _marker_of(attr: Any) -> tuple[Any, OnJobMeta | None]:
    func = attr.__func__ if isinstance(attr, (staticmethod, classmethod)) else attr
    meta = getattr(func, ON_JOB_META, None) if callable(func) else None
    return attr, meta if isinstance(meta, OnJobMeta) else None


def discover_handlers(providers: Iterable[Any]) -> list[HandlerEntry]:
    """Every ``@on_job`` method on the providers' classes, in provider order.

    The first definition along the MRO decides: an override without the marker
    removes the handler, exactly as for routes. A class registered under two
    tokens is scanned once.
    """
    entries: list[HandlerEntry] = []
    scanned: set[type] = set()
    for provider in providers:
        if (
            provider.provider_kind not in (None, "class")
            or provider.is_function_provider
            or provider.multi
        ):
            continue
        impl = provider.factory if provider.provider_kind == "class" else provider.cls
        if not isinstance(impl, type) or impl in scanned:
            continue
        scanned.add(impl)
        decided: set[str] = set()
        for klass in impl.__mro__:
            if klass is object:
                continue
            for attr_name, attr in vars(klass).items():
                if attr_name in decided:
                    continue
                decided.add(attr_name)
                raw, meta = _marker_of(attr)
                if meta is not None:
                    entries.append(HandlerEntry(provider.cls, impl, attr_name, raw, meta))
    return entries


# ---------------------------------------------------------------------------
# Signature validation
# ---------------------------------------------------------------------------


def _hints(func: Any) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
    """``(resolved, raw)`` annotations; ``resolved`` is empty when a name cannot be resolved."""
    raw: Mapping[str, Any] = getattr(func, "__annotations__", {}) or {}
    try:
        resolved = typing.get_type_hints(func, include_extras=False)
    except Exception:  # unresolved forward reference (a locally defined type): fall back to raw
        resolved = {}
    return resolved, raw


def _names_type(annotation: Any, expected: type) -> bool:
    """Whether ``annotation`` (an object or an unresolved string) names ``expected``."""
    if isinstance(annotation, type):
        return annotation is expected
    if isinstance(annotation, str):
        text = annotation.strip().strip("'\"")
        short = expected.__qualname__.rsplit("<locals>.", 1)[-1]
        return text in {
            expected.__name__,
            short,
            f"{expected.__module__}.{short}",
        } or text.endswith(f".{expected.__name__}")
    return False


def check_signature(entry: HandlerEntry, job_type: type) -> tuple[bool, bool]:
    """Validate ``entry`` against ``job_type``; return ``(wants_ctx, is_async)``."""
    func = entry.func
    label = entry.label

    def bad(message: str) -> Exception:
        return startup_error(
            JOBS_BAD_HANDLER_SIGNATURE,
            f"{label}: {message}; a handler is `async def name(self, job: {job_type.__name__}"
            f"[, ctx: JobContext])`",
            handler=label,
            job=job_type.__qualname__,
        )

    if isinstance(func, (staticmethod, classmethod)):
        raise bad("must be an instance method, not a staticmethod / classmethod")
    try:
        parameters = list(inspect.signature(func).parameters.values())
    except (TypeError, ValueError) as exc:  # pragma: no cover - callables without a signature
        raise bad(f"its signature cannot be read ({exc})") from exc
    params = parameters[1:]  # drop self
    if not params:
        raise bad("it takes no job parameter")
    for param in params:
        if param.kind not in (param.POSITIONAL_ONLY, param.POSITIONAL_OR_KEYWORD):
            raise bad(f"parameter {param.name!r} must be a plain positional parameter")
    if len(params) > 2:
        raise bad(
            f"it takes {len(params)} parameters but only the job and an optional JobContext are allowed"
        )
    resolved, raw = _hints(func)

    def annotation(param: inspect.Parameter) -> Any:
        return resolved.get(param.name, raw.get(param.name, inspect.Parameter.empty))

    first = annotation(params[0])
    if first is inspect.Parameter.empty or not _names_type(first, job_type):
        raise bad(
            f"parameter {params[0].name!r} must be annotated with the job type {job_type.__name__}"
            + ("" if first is inspect.Parameter.empty else f" (got {first!r})")
        )
    wants_ctx = len(params) == 2
    if wants_ctx:
        second = annotation(params[1])
        if second is inspect.Parameter.empty or not _names_type(second, JobContext):
            raise bad(f"parameter {params[1].name!r} must be annotated `JobContext`")
    return wants_ctx, inspect.iscoroutinefunction(func)


# ---------------------------------------------------------------------------
# The compiled table
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class JobBinding:
    """Everything the worker needs to run one job type, compiled at startup."""

    name: str
    job_type: type
    meta: JobMeta
    queue: str
    token: Any
    method_name: str
    wants_ctx: bool
    is_async: bool
    decode: Callable[[bytes, int], Any]
    handler_label: str


class JobTable:
    """``name -> JobBinding``: the only structure the worker looks at per job."""

    __slots__ = ("_bindings",)

    def __init__(self, bindings: Iterable[JobBinding]) -> None:
        self._bindings: dict[str, JobBinding] = {b.name: b for b in bindings}

    def get(self, name: str) -> JobBinding | None:
        return self._bindings.get(name)

    @property
    def bindings(self) -> tuple[JobBinding, ...]:
        return tuple(self._bindings.values())

    @property
    def queues(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(b.queue for b in self._bindings.values()))

    def __len__(self) -> int:
        return len(self._bindings)

    def __contains__(self, name: object) -> bool:
        return name in self._bindings

    def __repr__(self) -> str:
        return f"<JobTable {', '.join(self._bindings) or 'empty'}>"


def compile_table(
    providers: Iterable[Any],
    registry: JobRegistry,
    *,
    type_compiler: Any,
) -> JobTable:
    """Bind every registered job to its single handler and compile its decoder.

    Raises ``StartupError`` (``detail["reason"]`` in the ``jobs_*`` family) for an
    unlisted handler target, a job with zero or several handlers, a malformed
    handler signature or a payload type that cannot be decoded.
    """
    by_type: dict[type, list[HandlerEntry]] = {}
    for entry in discover_handlers(providers):
        target = entry.meta.job_type
        if target not in registry:
            raise startup_error(
                JOBS_UNREGISTERED_TYPE,
                f"{entry.label} handles {target.__qualname__}, which is not listed in "
                "JobsModule.for_root(jobs=[...]); add it (or remove the handler)",
                handler=entry.label,
                job=target.__qualname__,
            )
        by_type.setdefault(target, []).append(entry)

    bindings: list[JobBinding] = []
    for job_type in registry:
        meta = registry.meta_for(job_type)
        handlers = by_type.get(job_type, [])
        if not handlers:
            raise startup_error(
                JOBS_MISSING_HANDLER,
                f"job {meta.name!r} ({job_type.__qualname__}) has no @on_job handler: add a method decorated "
                f"@on_job({job_type.__name__}) to an @injectable provider that a module registers",
                job=job_type.__qualname__,
                name=meta.name,
            )
        if len(handlers) > 1:
            labels = [h.label for h in handlers]
            raise startup_error(
                JOBS_AMBIGUOUS_HANDLER,
                f"job {meta.name!r} has {len(handlers)} handlers ({', '.join(labels)}); keep exactly one",
                job=job_type.__qualname__,
                name=meta.name,
                handlers=labels,
            )
        entry = handlers[0]
        wants_ctx, is_async = check_signature(entry, job_type)
        kind = payload_kind(job_type)
        if kind is None:
            raise startup_error(
                JOBS_BAD_PAYLOAD,
                f"{job_type.__qualname__} cannot be a job payload: use a dataclass, TypedDict, "
                "msgspec.Struct or pydantic model",
                job=job_type.__qualname__,
            )
        try:
            decode = compile_decoder(type_compiler, job_type, meta.version, meta.upgrades)
        except Exception as exc:
            raise startup_error(
                JOBS_BAD_PAYLOAD,
                f"{job_type.__qualname__} cannot be decoded: {exc}",
                job=job_type.__qualname__,
            ) from exc
        bindings.append(
            JobBinding(
                name=meta.name,
                job_type=job_type,
                meta=meta,
                queue=registry.queue_for(job_type),
                token=entry.token,
                method_name=entry.attr_name,
                wants_ctx=wants_ctx,
                is_async=is_async,
                decode=decode,
                handler_label=entry.label,
            )
        )
    return JobTable(bindings)


__all__ = [
    "ON_JOB_META",
    "HandlerEntry",
    "JobBinding",
    "JobTable",
    "OnJobMeta",
    "check_signature",
    "compile_table",
    "discover_handlers",
    "on_job",
]
