"""Bounded child-only sentinel reads for the pre-archive share boundary.

A daemon thread owns startup and exact-child reaping, including after timeout.
An unreaped helper retains its slot: callers cannot accumulate stuck readers.

probe_share is not safe against asynchronous exceptions. A KeyboardInterrupt, or any exception raised by a Python signal handler in the calling thread just after the slot lock is acquired, leaves the slot lock held. Later probes in that process return False, and a probe running on another thread may block in its cleanup. A process that probes must use signal handlers that do not raise, or the default SIGTERM. A CLI must exit on KeyboardInterrupt.
"""

from __future__ import annotations

import _thread
import json
import math
import os
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from pathlib import Path

from sutradhara_receive.transient import (
    TRANSIENT_SHARE_ERRNOS as TRANSIENT_SHARE_ERRNOS,
)
from sutradhara_receive.transient import (
    ShareTransientError as ShareTransientError,
)
from sutradhara_receive.transient import (
    is_transient_share_error as is_transient_share_error,
)

_ACK = b"sutradhara-share-read-ok\n"
_READ_SENTINELS = f"""
import os, stat, sys
for path in sys.argv[1:]:
    with open(path, 'rb', buffering=0) as sentinel:
        info = os.fstat(sentinel.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise OSError("sentinel is not a regular file")
        if not sentinel.read(1) and info.st_size != 0:
            raise OSError("empty read from nonempty sentinel")
os.write(1, {_ACK!r})
"""


@dataclass
class _Helper:
    deadline: float
    done: threading.Event = field(default_factory=threading.Event)
    cancelled: threading.Event = field(default_factory=threading.Event)
    process: subprocess.Popen[bytes] | None = None
    successful: bool = False
    started: bool = False


_ownership = threading.Lock()
_active: _Helper | None = None


def _timeout(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("share probe timeout must be finite, positive and at most 20 seconds")
    try:
        seconds = float(value)
    except OverflowError as exc:
        raise ValueError(
            "share probe timeout must be finite, positive and at most 20 seconds"
        ) from exc
    if not math.isfinite(seconds) or not 0 < seconds <= 20:
        raise ValueError("share probe timeout must be finite, positive and at most 20 seconds")
    return seconds


def probe_configuration() -> tuple[tuple[str, ...], float]:
    """Parse site configuration without resolving or accessing any share path.

    Callers pass the returned strings to probe_share unchanged, never wrapped
    in Path.
    """
    raw_timeout = os.environ.get("SUTRA_SHARE_PROBE_TIMEOUT_SECONDS", "20")
    try:
        seconds = _timeout(float(raw_timeout))
    except ValueError as exc:
        raise ValueError("invalid SUTRA_SHARE_PROBE_TIMEOUT_SECONDS") from exc
    raw = os.environ.get("SUTRA_SHARE_SENTINELS")
    if raw is None:
        return (), seconds
    try:
        paths = json.loads(raw)
    except (ValueError, TypeError) as exc:
        raise ValueError(
            "SUTRA_SHARE_SENTINELS must be a nonempty JSON array of absolute filenames"
        ) from exc
    if (
        not isinstance(paths, list)
        or not paths
        or any(
            not isinstance(path, str)
            or not path
            or "\0" in path
            or not Path(path).is_absolute()
            or path.endswith(("/", "/."))
            for path in paths
        )
    ):
        raise ValueError(
            "SUTRA_SHARE_SENTINELS must be a nonempty JSON array of absolute filenames"
        )
    return tuple(paths), seconds


_probe_configuration = probe_configuration


def _kill(helper: _Helper) -> None:
    """Signal only this helper; its owning thread performs the wait."""
    process = helper.process
    if process is not None:
        with suppress(ProcessLookupError):
            process.kill()


def _run_helper(helper: _Helper, paths: tuple[Path | str, ...]) -> None:
    global _active
    with _ownership:
        # A cancelled launch may have been replaced before this thread ran.
        if _active is not helper:
            return
        helper.started = True
    try:
        # Path conversion stays with the reader, inside the read deadline.
        filenames = tuple(str(path) for path in paths)
        if helper.cancelled.is_set() or time.monotonic() >= helper.deadline:
            return
        if not filenames:
            helper.successful = True
            return
        process = subprocess.Popen(
            [sys.executable, "-I", "-c", _READ_SENTINELS, *filenames],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
        )
        helper.process = process
        # Covers cancellation during Popen startup, before publication.
        if helper.cancelled.is_set() or time.monotonic() >= helper.deadline:
            _kill(helper)
        if process.stdout is None:
            return
        acknowledgement = process.stdout.read(len(_ACK) + 1)
        status = process.wait()
        helper.successful = (
            acknowledgement == _ACK
            and status == 0
            and not helper.cancelled.is_set()
            and time.monotonic() < helper.deadline
        )
    except (OSError, ValueError):
        helper.successful = False
    finally:
        owned_process = helper.process
        if owned_process is not None:
            # Only this owner waits. A kernel-blocked child retains the slot
            # until it can be reaped, even if the caller has already returned.
            try:
                if owned_process.poll() is None:
                    _kill(helper)
                owned_process.wait()
            finally:
                if owned_process.stdout is not None:
                    owned_process.stdout.close()
        with _ownership:
            _active = None
            helper.done.set()


def probe_share(paths: Sequence[Path | str], timeout_s: float = 20) -> bool:
    """Read every sentinel in one child within one startup/read/cleanup budget."""
    global _active
    paths = tuple(paths)
    seconds = _timeout(timeout_s)
    deadline = time.monotonic() + seconds
    if not paths:
        return True
    helper = _Helper(deadline=deadline)
    claimed = False
    # Arm cancellation before publishing ownership or launching the helper.
    try:
        if not _ownership.acquire(blocking=False):
            return False
        try:
            if _active is not None or time.monotonic() >= deadline:
                return False
            claimed = True
            _active = helper
        finally:
            _ownership.release()
        try:
            # Native creation stays on the caller; worker admission and launch
            # cancellation arbitrate ownership under the same lock.
            _thread.start_new_thread(_run_helper, (helper, paths))
        except RuntimeError:
            return False
        # Reserve part of the same deadline for ordinary signal delivery/reap.
        cleanup = min(0.05, seconds / 4)
        finished = helper.done.wait(max(0.0, deadline - time.monotonic() - cleanup))
        if finished:
            return helper.successful and time.monotonic() < deadline
        return False
    finally:
        if claimed:
            with _ownership:
                if not helper.done.is_set():
                    helper.cancelled.set()
                    if not helper.started and _active is helper:
                        _active = None
                        helper.done.set()
            if not helper.done.is_set():
                _kill(helper)
                helper.done.wait(max(0.0, deadline - time.monotonic()))
