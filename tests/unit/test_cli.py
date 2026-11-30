"""``python -m lauren_jobs work`` driven in-process (the subprocess variants live in tests/e2e)."""

from __future__ import annotations

import io
import runpy
import sys
from pathlib import Path

import pytest
from lauren import LaurenFactory

from lauren_jobs._cli import EXIT_ERROR, EXIT_OK, EXIT_USAGE, main
from tests import cli_app


@pytest.fixture
def out_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = tmp_path / "out.txt"
    monkeypatch.setenv("LAUREN_JOBS_TEST_OUT", str(path))
    monkeypatch.setenv("LAUREN_JOBS_TEST_NOTES", "a,b")
    monkeypatch.delenv("LAUREN_JOBS_TEST_HOLD", raising=False)
    return path


def _run(*argv: str) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    code = main(list(argv), stdout=out, stderr=err)
    return code, out.getvalue(), err.getvalue()


def test_work_runs_jobs_for_every_kind_of_target(out_file: Path) -> None:
    flags = [
        "--allow-private-backend",
        "--stop-when-empty",
        "-c",
        "3",
        "--lease",
        "30",
        "--queues",
        "default",
    ]
    code, stdout, stderr = _run("work", "tests.cli_app:AppModule", *flags)
    assert code == EXIT_OK, stderr
    assert "2 job(s) processed, 0 released" in stdout and "concurrency 3" in stdout
    assert sorted(out_file.read_text().split()) == ["note:a:1", "note:b:1"]

    out_file.unlink()
    for target in ("tests.cli_app:build_module",):  # a zero-argument factory returning a module
        code, stdout, stderr = _run("work", target, "--allow-private-backend", "--stop-when-empty")
        assert code == EXIT_OK, stderr


def test_work_accepts_an_app_or_a_context_object(
    out_file: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = LaurenFactory.create(cli_app.build_module())
    monkeypatch.setattr(cli_app, "PREBUILT_APP", app, raising=False)
    code, stdout, _ = _run(
        "work", "tests.cli_app:PREBUILT_APP", "--allow-private-backend", "--stop-when-empty"
    )
    assert code == EXIT_OK and "2 job(s) processed" in stdout

    monkeypatch.setattr(
        cli_app,
        "PREBUILT_CTX",
        LaurenFactory.create(cli_app.build_module()).context(),
        raising=False,
    )
    code, stdout, _ = _run(
        "work", "tests.cli_app:PREBUILT_CTX", "--allow-private-backend", "--stop-when-empty"
    )
    assert code == EXIT_OK and "2 job(s) processed" in stdout

    monkeypatch.setattr(
        cli_app, "make_app", lambda: LaurenFactory.create(cli_app.build_module()), raising=False
    )
    code, _, _ = _run(
        "work", "tests.cli_app:make_app", "--allow-private-backend", "--stop-when-empty"
    )
    assert code == EXIT_OK

    monkeypatch.setattr(
        cli_app,
        "make_ctx",
        lambda: LaurenFactory.create(cli_app.build_module()).context(),
        raising=False,
    )
    code, _, _ = _run(
        "work", "tests.cli_app:make_ctx", "--allow-private-backend", "--stop-when-empty"
    )
    assert code == EXIT_OK

    monkeypatch.setattr(cli_app, "make_bad", lambda: 42, raising=False)
    code, _, err = _run("work", "tests.cli_app:make_bad")
    assert code == EXIT_ERROR and "factory returned" in err


def test_a_private_backend_needs_the_explicit_flag(out_file: Path) -> None:
    code, _, stderr = _run("work", "tests.cli_app:AppModule", "--stop-when-empty")
    assert code == EXIT_USAGE and "lives inside the process" in stderr
    assert not out_file.exists()


@pytest.mark.parametrize(
    ("target", "needle"),
    [
        ("nocolon", "pkg.module:attr"),
        ("tests.cli_app:Missing", "Missing"),
        ("no_such_module_xyz:App", "no_such_module_xyz"),
        ("tests.cli_app:BrokenModule", "no @on_job handler"),
        ("tests.cli_app:Note", "not decorated with @module"),
        ("os:sep", "not a @module class"),
    ],
)
def test_bad_targets_fail_with_a_message(out_file: Path, target: str, needle: str) -> None:
    code, _, stderr = _run("work", target, "--allow-private-backend")
    assert code == EXIT_ERROR and needle in stderr


def test_bad_arguments_are_a_usage_error() -> None:
    assert _run()[0] == EXIT_USAGE
    assert _run("work")[0] == EXIT_USAGE
    assert _run("work", "x:y", "--concurrency", "many")[0] == EXIT_USAGE


def test_python_dash_m_entry_point(out_file: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "lauren_jobs",
            "work",
            "tests.cli_app:AppModule",
            "--allow-private-backend",
            "--stop-when-empty",
        ],
    )
    sys.modules.pop("lauren_jobs.__main__", None)
    with pytest.raises(SystemExit) as info:
        runpy.run_module("lauren_jobs", run_name="__main__")
    assert info.value.code == EXIT_OK
