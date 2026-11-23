"""Real FIFO deadlines, helper ownership and strict site probe configuration."""

from __future__ import annotations

import builtins
import io
import json
import os
import subprocess
import sys
import threading
import time
from collections import UserList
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

    # Trap every real parent file-access route, allowing only Popen's local
    # redirection and already-open pipe descriptors.
    def guarded(original):
        def checked(file, *args, **kwargs):
            if isinstance(file, int) or file == os.devnull:
                return original(file, *args, **kwargs)
            raise AssertionError("parent touched sentinel")

        return checked

    with monkeypatch.context() as patch:
        for owner in (builtins, io, os, Path):
            patch.setattr(owner, "open", guarded(owner.open))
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

        def no_thread(*args: object) -> None:
            raise RuntimeError("thread unavailable")

        patch.setattr(probe._thread, "start_new_thread", no_thread)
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
    assert probe._probe_configuration() == (("/share/a:b", "/previews/sentinel"), 0.2)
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


@pytest.mark.parametrize("mode", ["ignored-sigchld", "missing", "wrong"])
def test_probe_requires_child_acknowledgement(tmp_path: Path, mode: str) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    script = """
import json, signal, sys
import sutradhara.share_probe as probe
mode, path = sys.argv[1:]
paths = [path]
if mode == "ignored-sigchld":
    signal.signal(signal.SIGCHLD, signal.SIG_IGN)
    paths.append(path + ".missing")
else:
    probe._READ_SENTINELS = "pass" if mode == "missing" else "import os; os.write(1, b'wrong')"
print(json.dumps(probe.probe_share(paths)), flush=True)
"""
    result = subprocess.run(
        [sys.executable, "-c", script, mode, str(full)],
        capture_output=True,
        text=True,
        timeout=25,
    )
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout) is False, (
        "probe accepted a child without positive acknowledgement"
    )


@pytest.mark.parametrize("kind", ["path", "sequence"])
def test_probe_preparation_within_deadline(
    tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")

    class SlowPath(type(full)):
        def __str__(self) -> str:
            time.sleep(0.2)
            return super().__str__()

    materialisations: list[int] = []
    materialised_at: list[float] = []

    class SlowSequence:
        def __len__(self) -> int:
            time.sleep(0.2)
            return 1

        def __getitem__(self, index: int) -> Path:
            if index != 0:
                materialised_at.append(time.monotonic())
                raise IndexError(index)
            materialisations.append(threading.get_ident())
            time.sleep(0.2)
            return full

    if kind == "sequence":
        deadlines: list[float] = []
        original_helper = probe._Helper

        def recorded_helper(*, deadline: float):
            deadlines.append(deadline)
            return original_helper(deadline=deadline)

        monkeypatch.setattr(probe, "_Helper", recorded_helper)
        caller = threading.get_ident()
        try:
            probe.probe_share(SlowSequence(), 0.03)
            returned_at = time.monotonic()
            assert materialisations == [caller], "sequence was not materialised once on the caller"
            assert len(materialised_at) == 1
            assert returned_at - materialised_at[0] < 0.12, (
                "probe exceeded post-materialisation deadline"
            )
            assert len(deadlines) == 1
            assert deadlines[0] >= materialised_at[0] + 0.03, (
                "deadline started before materialisation"
            )
        finally:
            helper = probe._active
            if helper is not None:
                assert helper.done.wait(3)
        return

    paths = [SlowPath(full)] if kind == "path" else SlowSequence()
    started = time.monotonic()
    try:
        result = probe.probe_share(paths, 0.03)
        elapsed = time.monotonic() - started
        assert elapsed < 0.12, "path preparation escaped probe deadline"
        assert not result
    finally:
        helper = probe._active
        if helper is not None:
            assert helper.done.wait(3)


def test_probe_start_within_deadline(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    original_start = probe._thread.start_new_thread
    launches: list[float] = []

    def recorded_start(*args, **kwargs):
        identifier = original_start(*args, **kwargs)
        launches.append(time.monotonic())
        return identifier

    monkeypatch.setattr(probe._thread, "start_new_thread", recorded_start)
    started = time.monotonic()
    probe.probe_share([full], 0.1)
    assert len(launches) == 1
    assert launches[0] < started + 0.1, "native launch finished after probe deadline"
    assert time.monotonic() - started < 0.2, "reader thread startup escaped probe deadline"


def test_probe_cancelled_when_start_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import _thread

    fifo = tmp_path / "fifo"
    os.mkfifo(fifo)
    ready = threading.Event()
    processes: list[subprocess.Popen[bytes]] = []
    original_popen = subprocess.Popen
    original_start = threading.Thread.start
    original_native_start = _thread.start_new_thread

    def tracked(*args: object, **kwargs: object) -> subprocess.Popen[bytes]:
        process = original_popen(*args, **kwargs)
        processes.append(process)
        ready.set()
        return process

    def interrupted_start(self: threading.Thread) -> None:
        original_start(self)
        assert ready.wait(3)
        raise KeyboardInterrupt

    def interrupted_native_start(*args: object, **kwargs: object) -> int:
        original_native_start(*args, **kwargs)
        assert ready.wait(3)
        raise KeyboardInterrupt

    monkeypatch.setattr(subprocess, "Popen", tracked)
    monkeypatch.setattr(threading.Thread, "start", interrupted_start)
    monkeypatch.setattr(_thread, "start_new_thread", interrupted_native_start)
    helper = None
    try:
        with pytest.raises(KeyboardInterrupt):
            probe.probe_share([fifo], 0.2)
        helper = probe._active
        time.sleep(0.25)
        assert processes
        assert all(p.poll() is not None for p in processes), (
            "interrupted startup left a live reader past deadline"
        )
        assert probe._active is None
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=3)
        if helper is not None:
            assert helper.done.wait(3)


@pytest.mark.parametrize("suffix", ["/", "/."])
def test_configuration_refuses_directory_suffix(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, suffix: str
) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([str(full) + suffix]))
    with pytest.raises(ValueError, match="SUTRA_SHARE_SENTINELS"):
        probe._probe_configuration()


def test_configuration_preserves_literal_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    literal = str(tmp_path) + "/./sentinel"
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", json.dumps([literal]))
    paths, _ = probe._probe_configuration()
    assert str(paths[0]) == literal, "configuration normalized the sentinel path"


def test_probe_requires_regular_file() -> None:
    assert not probe.probe_share(["/dev/null"]), "probe accepted a nonregular sentinel"


def test_probe_rejects_zero_read_from_nonempty_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    prefix = """
import builtins
original_open = builtins.open
class EmptyRead:
    def __init__(self, *args, **kwargs):
        self.file = original_open(*args, **kwargs)
    def __enter__(self):
        return self
    def __exit__(self, *args):
        self.file.close()
    def fileno(self):
        return self.file.fileno()
    def read(self, size):
        return b''
builtins.open = EmptyRead
"""
    monkeypatch.setattr(probe, "_READ_SENTINELS", prefix + probe._READ_SENTINELS)
    assert not probe.probe_share([full]), "probe accepted an empty read from a nonempty file"


@pytest.mark.parametrize("side", ["before", "after"])
def test_interrupted_launch_releases_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, side: str
) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    native = probe._thread.start_new_thread
    popen = subprocess.Popen
    entered = threading.Event()
    release = threading.Event()
    helpers = []
    worker_done = threading.Event()

    def delayed_popen(*args, **kwargs):
        process = popen(*args, **kwargs)
        entered.set()
        assert release.wait(3)
        return process

    def interrupted(function, args):
        helpers.append(args[0])
        if side == "after":

            def owned():
                try:
                    function(*args)
                finally:
                    worker_done.set()

            native(owned, ())
            assert entered.wait(3)
        raise KeyboardInterrupt("injected launch interrupt")

    try:
        with monkeypatch.context() as patch:
            patch.setattr(probe._thread, "start_new_thread", interrupted)
            patch.setattr(subprocess, "Popen", delayed_popen)
            with pytest.raises(KeyboardInterrupt, match="injected launch interrupt"):
                probe.probe_share([full], 0.05)
            helper = helpers[0]
            if side == "before":
                assert probe._active is None, "unstarted launch kept the probe slot"
                assert helper.done.is_set()
            else:
                assert probe._active is helper, "started worker lost ownership before cleanup"
                assert not helper.done.is_set()
    finally:
        release.set()
        if helpers and side == "after":
            assert worker_done.wait(3)
            assert helpers[0].done.wait(3)
        # The unfixed before-launch case has no worker to clean up its slot.
        if helpers and side == "before" and probe._active is helpers[0]:
            with probe._ownership:
                probe._active = None
    assert probe.probe_share([full], 1), "probe did not recover after interrupted launch"


def test_revoked_late_worker_preserves_new_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    full = tmp_path / "full"
    full.write_bytes(b"x")
    native = probe._thread.start_new_thread
    release_old = threading.Event()
    old_done = threading.Event()
    old_entered = threading.Event()
    new_entered = threading.Event()
    release_new = threading.Event()
    old_helpers = []
    outcome = []
    caller = None
    popen = subprocess.Popen

    def interrupted(function, args):
        old_helpers.append(args[0])

        def late():
            old_entered.set()
            try:
                assert release_old.wait(3)
                function(*args)
            finally:
                old_done.set()

        native(late, ())
        assert old_entered.wait(3)
        raise KeyboardInterrupt

    def delayed_popen(*args, **kwargs):
        process = popen(*args, **kwargs)
        new_entered.set()
        assert release_new.wait(3)
        return process

    try:
        with monkeypatch.context() as patch:
            patch.setattr(probe._thread, "start_new_thread", interrupted)
            with pytest.raises(KeyboardInterrupt):
                probe.probe_share([full], 0.05)
        assert probe._active is None, "unstarted launch kept the probe slot"
        with monkeypatch.context() as patch:
            patch.setattr(subprocess, "Popen", delayed_popen)
            caller = threading.Thread(target=lambda: outcome.append(probe.probe_share([full], 2)))
            caller.start()
            assert new_entered.wait(3)
            new_helper = probe._active
            assert new_helper is not None
            release_old.set()
            assert old_done.wait(3)
            assert probe._active is new_helper, "revoked worker cleared a newer probe slot"
            release_new.set()
            caller.join(3)
            assert not caller.is_alive()
        assert outcome == [True]
        assert probe.probe_share([full], 1)
    finally:
        release_old.set()
        release_new.set()
        assert old_done.wait(3)
        if caller is not None:
            caller.join(3)
        if old_helpers and probe._active is old_helpers[0]:
            assert old_helpers[0].done.wait(3)


def test_empty_user_list_bypasses_occupied_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    helper = probe._Helper(deadline=time.monotonic() + 1)

    def forbidden(*args, **kwargs):
        raise AssertionError("empty sequence launched a worker")

    with monkeypatch.context() as patch:
        patch.setattr(probe, "_active", helper)
        patch.setattr(probe._thread, "start_new_thread", forbidden)
        assert probe.probe_share(UserList()), "empty sequence was refused by an occupied slot"
        assert probe._active is helper


def test_falsy_nonempty_sequence_probes_child(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class EqualType(type):
        def __eq__(cls, other):
            return True

    class FalsyList(list, metaclass=EqualType):
        def __bool__(self):
            return False

    launches = []
    popen = subprocess.Popen

    def tracked(*args, **kwargs):
        launches.append(args[0])
        return popen(*args, **kwargs)

    monkeypatch.setattr(subprocess, "Popen", tracked)
    result = probe.probe_share(FalsyList([tmp_path / "missing"]), 1)
    assert len(launches) == 1, "nonempty falsy sequence skipped the child"
    assert result is False


def test_public_probe_configuration_alias(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SUTRA_SHARE_SENTINELS", '["/share/./sentinel", "/preview/sentinel"]')
    monkeypatch.setenv("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", "0.2")
    assert probe.probe_configuration is probe._probe_configuration
    assert (
        probe.probe_configuration()
        == probe._probe_configuration()
        == (("/share/./sentinel", "/preview/sentinel"), 0.2)
    )
