"""Unit tests for JobsModule.

The integration suite proves the module wires into a real Lauren app; these
tests pin the factory's own contract without starting a container.
"""

from __future__ import annotations

import pytest

from lauren_jobs import JobsConfig, JobsModule

pytestmark = pytest.mark.unit


class TestJobsModule:
    def test_for_root_returns_a_module_class(self) -> None:
        wired = JobsModule.for_root()
        assert isinstance(wired, type)
        assert wired.__name__ == "JobsModule"

    def test_for_root_accepts_config(self) -> None:
        wired = JobsModule.for_root(JobsConfig(example_setting="custom"))
        assert isinstance(wired, type)

    def test_for_testing_returns_a_module_class(self) -> None:
        wired = JobsModule.for_testing()
        assert isinstance(wired, type)
        assert wired.__name__ == "JobsModule"

    def test_each_call_builds_a_fresh_module(self) -> None:
        assert JobsModule.for_root() is not JobsModule.for_root()
