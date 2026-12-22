"""The allow-list of job types an app declares (private; ``JobRegistry`` is public)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Any

from ._errors import JOBS_DUPLICATE_NAME, JOBS_UNREGISTERED_TYPE, startup_error
from ._job import JobMeta, get_job_meta


def _label(cls: Any) -> str:
    return getattr(cls, "__qualname__", repr(cls))


class JobRegistry:
    """The job types listed in ``JobsModule.for_root(jobs=[...])``, validated once.

    Every entry must carry its own ``@job(...)`` (a subclass of a job payload is
    not a job unless it is decorated again) and names must be unique. The
    registry is immutable data, exported by ``JobsModule`` so providers can read
    job metadata; it holds no per-app state.
    """

    __slots__ = ("_by_name", "_by_type", "_default_queue")

    def __init__(self, job_types: Iterable[type], *, default_queue: str = "default") -> None:
        self._default_queue = default_queue
        self._by_type: dict[type, JobMeta] = {}
        self._by_name: dict[str, type] = {}
        for cls in job_types:
            if cls in self._by_type:
                continue
            meta = get_job_meta(cls)
            if meta is None:
                inherited = getattr(cls, "__lauren_job__", None) is not None
                hint = (
                    " (it inherits @job from a base class; decorate the subclass again)"
                    if inherited
                    else " (decorate it with @job(...))"
                )
                raise startup_error(
                    JOBS_UNREGISTERED_TYPE,
                    f"{_label(cls)} is listed in JobsModule jobs=[...] but is not a job{hint}",
                    type=_label(cls),
                )
            other = self._by_name.get(meta.name)
            if other is not None:
                raise startup_error(
                    JOBS_DUPLICATE_NAME,
                    f"{_label(other)} and {_label(cls)} are both named {meta.name!r}; "
                    "pin distinct names with @job(name=...)",
                    name=meta.name,
                    types=[_label(other), _label(cls)],
                )
            self._by_type[cls] = meta
            self._by_name[meta.name] = cls

    @property
    def default_queue(self) -> str:
        """The queue jobs without an explicit ``queue=`` go to."""
        return self._default_queue

    def meta_for(self, job_type: type) -> JobMeta:
        """The :class:`~lauren_jobs.JobMeta` of ``job_type``; ``TypeError`` if it is not registered."""
        try:
            return self._by_type[job_type]
        except KeyError:
            raise TypeError(
                f"{_label(job_type)} is not a registered job: decorate it with @job(...) and list it in "
                "JobsModule.for_root(jobs=[...])"
            ) from None

    def queue_for(self, job_type: type) -> str:
        """The queue ``job_type`` is enqueued on by default."""
        return self.meta_for(job_type).queue or self._default_queue

    def type_for(self, name: str) -> type | None:
        """The job type pinned to wire ``name``, or ``None``."""
        return self._by_name.get(name)

    @property
    def names(self) -> tuple[str, ...]:
        """Every job name, in registration order."""
        return tuple(self._by_name)

    @property
    def queues(self) -> tuple[str, ...]:
        """Every queue a registered job uses (the default queue included), in first-use order."""
        seen = dict.fromkeys([self._default_queue])
        seen.update(
            dict.fromkeys(meta.queue or self._default_queue for meta in self._by_type.values())
        )
        return tuple(seen)

    def __iter__(self) -> Iterator[type]:
        return iter(self._by_type)

    def __contains__(self, job_type: object) -> bool:
        return job_type in self._by_type

    def __len__(self) -> int:
        return len(self._by_type)

    def __repr__(self) -> str:
        return f"<JobRegistry {', '.join(self._by_name) or 'empty'}>"
