"""Configuration dataclass for lauren-jobs."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass
class JobsConfig:
    """Configuration for :class:`~lauren_jobs.JobsService`.

    The fields are intentionally small: this is the package scaffold, and the
    job model (retries, leases, schedules, backends) is added as the service
    grows. Keep the dataclass plain — it is a wire type and must not depend on
    the DI container.
    """

    example_setting: str = "default"
