"""Unit tests for JobsConfig."""

from __future__ import annotations

import pytest

from lauren_jobs import JobsConfig

pytestmark = pytest.mark.unit


class TestJobsConfig:
    def test_defaults(self) -> None:
        assert JobsConfig().example_setting == "default"

    def test_overrides(self) -> None:
        assert JobsConfig(example_setting="custom").example_setting == "custom"

    def test_instances_are_independent(self) -> None:
        first = JobsConfig()
        second = JobsConfig(example_setting="other")
        assert first.example_setting != second.example_setting
