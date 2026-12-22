"""The JobsModule factory's own contract, without starting a container."""

from __future__ import annotations

import pytest

from lauren_jobs import JobsAdminModule, JobsModule

pytestmark = pytest.mark.unit


def test_factories_return_fresh_module_classes() -> None:
    for factory in (JobsModule.for_root, JobsModule.for_testing):
        wired = factory()
        assert isinstance(wired, type) and wired.__name__ == "JobsModule"
        assert factory() is not wired


def test_admin_module_has_a_stable_name() -> None:
    assert JobsAdminModule.for_root(JobsModule.for_root()).__name__ == "JobsAdminModule"
