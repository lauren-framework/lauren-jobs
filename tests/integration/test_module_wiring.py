"""Integration tests for JobsModule wiring.

These tests build a real app with LaurenFactory and hit routes via TestClient.
"""

from __future__ import annotations

import pytest
from lauren import LaurenFactory, controller, get, module
from lauren.testing import TestClient

from lauren_jobs import JobsConfig, JobsModule
from lauren_jobs._service import JobsService

pytestmark = pytest.mark.integration


@controller("/probe")
class ProbeController:
    def __init__(self, svc: JobsService) -> None:
        self.svc = svc

    # lauren's route decorator annotation rejects methods returning a plain dict.
    @get("/")  # ty: ignore[invalid-argument-type]
    def health(self) -> dict:
        return {"ok": True, "setting": self.svc.config.example_setting}


class TestJobsModuleWiring:
    def test_for_root_wires_service(self) -> None:
        @module(
            imports=[JobsModule.for_root()],
            controllers=[ProbeController],
        )
        class AppModule:
            pass

        client = TestClient(LaurenFactory.create(AppModule))
        r = client.get("/probe/")
        assert r.status_code == 200
        assert r.json() == {"ok": True, "setting": "default"}

    def test_for_root_passes_config_through_to_the_service(self) -> None:
        @module(
            imports=[JobsModule.for_root(JobsConfig(example_setting="custom"))],
            controllers=[ProbeController],
        )
        class AppModule:
            pass

        client = TestClient(LaurenFactory.create(AppModule))
        r = client.get("/probe/")
        assert r.status_code == 200
        assert r.json() == {"ok": True, "setting": "custom"}

    def test_for_testing_wires_service(self) -> None:
        @module(
            imports=[JobsModule.for_testing()],
            controllers=[ProbeController],
        )
        class TestAppModule:
            pass

        client = TestClient(LaurenFactory.create(TestAppModule))
        r = client.get("/probe/")
        assert r.status_code == 200
        assert r.json() == {"ok": True, "setting": "default"}
