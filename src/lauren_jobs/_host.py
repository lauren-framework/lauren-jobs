"""The slice of ``JobsRuntime`` the executor depends on (private).

``JobExecutor`` and ``WorkerSupervisor`` are built *by* the runtime and need
to call back into it. Typing that edge with ``JobsRuntime`` itself makes
``_runtime`` and ``_executor`` / ``_worker`` import each other (even behind
``TYPE_CHECKING``), which static analysis reports as a module cycle. This leaf
module breaks the cycle: the runtime satisfies the protocol structurally and
nothing here imports it.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Protocol

from lauren.scheduling import Clock

from ._adapter import RequestContextAdapter
from ._backend import JobBackend
from ._handlers import JobTable
from ._signals import JobEvent
from ._telemetry import JobsTelemetry

if TYPE_CHECKING:
    from lauren.context import OperationScope


class ExecutorHost(Protocol):
    """What :class:`~lauren_jobs._executor.JobExecutor` reads from its runtime."""

    @property
    def telemetry(self) -> JobsTelemetry: ...

    @property
    def rng(self) -> random.Random: ...

    @property
    def backend(self) -> JobBackend: ...

    @property
    def clock(self) -> Clock: ...

    @property
    def adapter(self) -> RequestContextAdapter: ...

    @property
    def table(self) -> JobTable: ...

    @property
    def scope_factory(self) -> Callable[..., OperationScope]: ...

    def log_warn(self, message: str, **fields: Any) -> None: ...

    def log_error(self, message: str, **fields: Any) -> None: ...

    async def emit(self, event: JobEvent) -> None: ...
