"""Integration tests for JobsModule wiring.

These tests build a real app with LaurenFactory and hit routes via TestClient.
"""

from __future__ import annotations

from lauren import LaurenFactory, controller, get, module
from lauren.testing import TestClient

from lauren_jobs import JobsModule
from lauren_jobs._service import JobsService


@controller("/probe")
class ProbeController:
    def __init__(self, svc: JobsService) -> None:
        self.svc = svc

    @get("/")
    def health(self) -> dict:
        return {"ok": True}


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
        assert r.json() == {"ok": True}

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
