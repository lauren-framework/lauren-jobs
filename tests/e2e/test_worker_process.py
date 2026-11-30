"""Subprocess end-to-end tests: a real ``python -m lauren_jobs work`` process."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _spawn(out: Path, *args: str, **env: str) -> subprocess.Popen[str]:
    full_env = {
        **os.environ,
        "LAUREN_JOBS_TEST_OUT": str(out),
        "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(ROOT)]),
        **env,
    }
    return subprocess.Popen(
        [sys.executable, "-m", "lauren_jobs", "work", "tests.cli_app:AppModule", *args],
        env=full_env,
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def _wait_for(path: Path, text: str, timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists() and text in path.read_text(encoding="utf-8"):
            return
        time.sleep(0.05)
    raise AssertionError(f"{text!r} never appeared in {path}")


def test_worker_process_runs_every_job_and_exits_when_empty(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    proc = _spawn(
        out, "--allow-private-backend", "--stop-when-empty", LAUREN_JOBS_TEST_NOTES="a,b,c"
    )
    stdout, stderr = proc.communicate(timeout=120)
    assert proc.returncode == 0, stderr
    assert sorted(out.read_text(encoding="utf-8").split()) == ["note:a:1", "note:b:1", "note:c:1"]
    assert "3 job(s) processed" in stdout


def test_worker_process_refuses_a_private_backend(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    proc = _spawn(out, "--stop-when-empty")
    _, stderr = proc.communicate(timeout=120)
    assert proc.returncode == 2
    assert "private" in stderr or "lives inside the process" in stderr
    assert not out.exists()  # nothing ran


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_sigterm_drains_the_running_job_before_exiting(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    proc = _spawn(
        out,
        "--allow-private-backend",
        "--drain-timeout",
        "60",
        LAUREN_JOBS_TEST_NOTES="",
        LAUREN_JOBS_TEST_HOLD="1",
    )
    try:
        _wait_for(out, "hold:started")
        proc.send_signal(signal.SIGTERM)
        time.sleep(0.3)
        assert proc.poll() is None  # still draining: the job has not finished
        (tmp_path / "release").write_text("go", encoding="utf-8")
        stdout, stderr = proc.communicate(timeout=120)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    assert proc.returncode == 0, stderr
    assert "hold:finished" in out.read_text(encoding="utf-8")
    assert "1 job(s) processed, 0 released" in stdout


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX signals")
def test_sigterm_past_the_drain_timeout_releases_the_job(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    proc = _spawn(
        out,
        "--allow-private-backend",
        "--drain-timeout",
        "0.2",
        LAUREN_JOBS_TEST_NOTES="",
        LAUREN_JOBS_TEST_HOLD="1",
    )
    try:
        _wait_for(out, "hold:started")
        proc.send_signal(signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=120)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    assert proc.returncode == 0, stderr
    assert "hold:finished" not in out.read_text(encoding="utf-8")
    assert "0 job(s) processed, 1 released" in stdout


def test_misconfigured_app_fails_before_serving(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    env = {
        **os.environ,
        "LAUREN_JOBS_TEST_OUT": str(out),
        "PYTHONPATH": os.pathsep.join([str(ROOT / "src"), str(ROOT)]),
    }
    proc = subprocess.run(
        [sys.executable, "-m", "lauren_jobs", "work", "tests.cli_app:BrokenModule"],
        env=env,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 1
    assert "no @on_job handler" in proc.stderr
