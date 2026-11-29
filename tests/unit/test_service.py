"""Unit tests for JobsService.

These tests instantiate the service directly without the DI container.
"""

from __future__ import annotations

from lauren_jobs._config import JobsConfig
from lauren_jobs._service import JobsService


class TestJobsService:
    def test_service_initialises_with_default_config(self) -> None:
        cfg = JobsConfig()
        svc = JobsService(cfg)
        assert svc is not None

    # TODO: add tests for each public method
