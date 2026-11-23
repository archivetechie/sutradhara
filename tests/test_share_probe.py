"""Real FIFO deadlines, helper ownership and strict site probe configuration."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

import sutradhara.share_probe as probe
import sutradhara_receive.transient as transient


def test_transient_reexports() -> None:
    assert probe.TRANSIENT_SHARE_ERRNOS is transient.TRANSIENT_SHARE_ERRNOS
    assert probe.ShareTransientError is transient.ShareTransientError
    assert probe.is_transient_share_error is transient.is_transient_share_error


def test_probe_success_failure_and_empty(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    empty = tmp_path / "empty"
    full = tmp_path / "full"
    empty.write_bytes(b"")
    full.write_bytes(b"sentinel")
    assert probe.probe_share([])

    # The sentinel open/read must never happen in the parent.
    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("parent touched sentinel")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", forbidden)
        assert probe.probe_share([empty, str(full)])
    missing = tmp_path / "missing"
    assert not probe.probe_share([full, missing])
    assert not missing.exists()
    assert not probe.probe_share([tmp_path])
    with monkeypatch.context() as patch:
        patch.setattr(probe, "_READ_SENTINELS", "raise SystemExit(7)")
        assert not probe.probe_share([full])
    with monkeypatch.context() as patch:
        patch.setattr(probe.sys, "executable", str(missing))
        assert not probe.probe_share([full])
    with monkeypatch.context() as patch:

        def no_thread(self: threading.Thread) -> None:
            raise RuntimeError("thread unavailable")

        patch.setattr(threading.Thread, "start", no_thread)
        assert not probe.probe_share([full])
    assert probe.probe_share([full])


@pytest.mark.parametrize("timeout", [0.2, None], ids=["short", "default"])
def test_probe_hung_child_returns_before_deadline(tmp_path: Path, timeout: float | None) -> None:
    fifo = tmp_path / "sentinel.fifo"
    os.mkfifo(fifo)
    script = """
import json, sys, time
from sutradhara.share_probe import probe_share
start = time.monotonic()
result = probe_share([sys.argv[1]], **json.loads(sys.argv[2]))
print(json.dumps([result, time.monotonic() - start]), flush=True)
"""
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            script,
            str(fifo),
            json.dumps({} if timeout is None else {"timeout_s": timeout}),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    watchdog = False
    try:
        output, errors = process.communicate(timeout=25)
    except subprocess.TimeoutExpired:
        watchdog = True
        # Release the real blocked FIFO, including for the unbounded-wait mutant.
        fd = os.open(fifo, os.O_RDWR | os.O_NONBLOCK)
        try:
            os.write(fd, b"x")
            output, errors = process.communicate(timeout=5)
        finally:
            os.close(fd)
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)
    assert not watchdog, "outer 25-second watchdog fired"
    assert process.returncode == 0, errors
    result, elapsed = json.loads(output)
    assert elapsed < (20 if timeout is None else timeout), (
        f"probe exceeded total deadline: {elapsed}"
    )
    assert result is False


def test_probe_reaps_and_bounds_children(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    full = tmp_path / "sentinel"
    full.write_bytes(b"x")
    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    processes: list[subprocess.Popen[bytes]] = []
    descriptors: list[int] = []
    original_popen = probe.subprocess.Popen
    original_pipe = os.pipe
    original_open = os.open

    def tracked_pipe() -> tuple[int, int]:
        pair = original_pipe()
        descriptors.extend(pair)
        return pair

    def tracked_open(path: object, flags: int, *args: object, **kwargs: object) -> int:
        fd = original_open(path, flags, *args, **kwargs)
        if path == os.devnull:
            descriptors.append(fd)
        return fd

    def tracked(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = original_popen(*args, **kwargs)
        processes.append(process)
        assert sum(p.poll() is None for p in processes) <= 1
        return process

    monkeypatch.setattr(probe.subprocess, "Popen", tracked)
    monkeypatch.setattr(os, "pipe", tracked_pipe)
    monkeypatch.setattr(os, "open", tracked_open)
    for _ in range(3):
        assert probe.probe_share([full], 0.5)
        assert not probe.probe_share([fifo], 0.2)
        assert probe._active is None
        assert all(p.returncode is not None for p in processes)
    with ThreadPoolExecutor(max_workers=4) as executor:
        outcomes = list(executor.map(lambda _: probe.probe_share([fifo], 0.2), range(12)))
    assert not any(outcomes)
    assert probe._active is None
    assert all(p.returncode is not None for p in processes)
    for fd in set(descriptors):
        with pytest.raises(OSError, match="Bad file descriptor"):
            os.fstat(fd)

    # Startup delayed past deadline still owns the slot. Completion/reaping
    # happens autonomously, without another probe to trigger cleanup.
    release = threading.Event()
    entered = threading.Event()

    def delayed(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        entered.set()
        assert release.wait(5)
        return tracked(*args, **kwargs)

    monkeypatch.setattr(probe.subprocess, "Popen", delayed)
    started = time.monotonic()
    assert not probe.probe_share([fifo], 0.2)
    assert time.monotonic() - started < 0.3
    assert entered.is_set()
    helper = probe._active
    assert helper is not None
    count = len(processes)
    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            assert not any(executor.map(lambda _: probe.probe_share([full], 0.2), range(12)))
        assert len(processes) == count
    finally:
        release.set()
    assert helper.done.wait(5)
    assert probe._active is None
    assert processes[-1].returncode is not None
    with pytest.raises(ChildProcessError):
        os.waitpid(processes[-1].pid, os.WNOHANG)
    for fd in set(descriptors):
        with pytest.raises(OSError, match="Bad file descriptor"):
            os.fstat(fd)


def test_probe_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS", raising=False)
    monkeypatch.delenv("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", raising=False)
    assert probe._probe_configuration() == ((), 20)
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", '["/share/a:b", "/previews/sentinel"]')
    monkeypatch.setenv("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", "0.2")
    assert probe._probe_configuration() == ((Path("/share/a:b"), Path("/previews/sentinel")), 0.2)
    for raw in (
        "",
        "[]",
        "null",
        "{}",
        '"/share/sentinel"',
        '[""]',
        '["relative"]',
        "[3]",
        '["/"]',
        '["/a\\u0000b"]',
    ):
        monkeypatch.setenv("SUTRA_SHARE_SENTINELS", raw)
        with pytest.raises(ValueError, match="SUTRA_SHARE_SENTINELS"):
            probe._probe_configuration()
    monkeypatch.delenv("SUTRA_SHARE_SENTINELS")
    for raw in ("", "true", "abc", "nan", "inf", "-inf", "0", "-1", "20.1"):
        monkeypatch.setenv("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", raw)
        with pytest.raises(ValueError, match="SUTRA_SHARE_PROBE_TIMEOUT_SECONDS"):
            probe._probe_configuration()
    for value in (True, False, "1", None, float("nan"), float("inf"), -1, 0, 20.1, 10**1000):
        with pytest.raises(ValueError, match="timeout"):
            probe.probe_share([], value)
