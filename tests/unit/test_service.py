"""Unit tests for JobsService.

These tests instantiate the service directly without the DI container.
"""

from __future__ import annotations

import pytest

from lauren_jobs._config import JobsConfig
from lauren_jobs._service import JobsService

pytestmark = pytest.mark.unit


class TestJobsService:
    def test_service_exposes_the_config_it_was_given(self) -> None:
        cfg = JobsConfig(example_setting="custom")
        svc = JobsService(cfg)
        assert svc.config is cfg
        assert svc.config.example_setting == "custom"

    def test_service_uses_defaults_when_constructed_with_default_config(self) -> None:
        svc = JobsService(JobsConfig())
        assert svc.config.example_setting == "default"
