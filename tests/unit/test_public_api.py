"""Unit tests for the public package surface and its version fallback."""

from __future__ import annotations

import importlib
import importlib.metadata

import pytest

import lauren_jobs

pytestmark = pytest.mark.unit


class TestPublicSurface:
    def test_all_names_are_importable(self) -> None:
        assert set(lauren_jobs.__all__) == {"JobsConfig", "JobsModule", "JobsService"}
        for name in lauren_jobs.__all__:
            assert getattr(lauren_jobs, name) is not None

    def test_version_is_a_string(self) -> None:
        assert isinstance(lauren_jobs.__version__, str)
        assert lauren_jobs.__version__

    def test_version_falls_back_when_metadata_is_missing(self, monkeypatch) -> None:
        def missing(name: str) -> str:
            raise importlib.metadata.PackageNotFoundError(name)

        with monkeypatch.context() as patch:
            patch.setattr(importlib.metadata, "version", missing)
            reloaded = importlib.reload(lauren_jobs)
            assert reloaded.__version__ == "0.0.0+unknown"

        # Leave the module in its normal, metadata-backed state for other tests.
        importlib.reload(lauren_jobs)
