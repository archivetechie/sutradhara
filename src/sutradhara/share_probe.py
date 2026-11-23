"""Bounded child-only sentinel reads for the pre-archive share boundary.

A daemon thread owns startup and exact-child reaping, including after timeout.
An unreaped helper retains its slot: callers cannot accumulate stuck readers.
"""

from __future__ import annotations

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

_READ_SENTINELS = """
import sys
for path in sys.argv[1:]:
    with open(path, 'rb', buffering=0) as sentinel:
        sentinel.read(1)
"""


@dataclass
class _Helper:
    done: threading.Event = field(default_factory=threading.Event)
    cancelled: threading.Event = field(default_factory=threading.Event)
    process: subprocess.Popen[bytes] | None = None
    successful: bool = False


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


def _probe_configuration() -> tuple[tuple[Path, ...], float]:
    """Parse site configuration without resolving or accessing any share path."""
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
            or not Path(path).name
            for path in paths
        )
    ):
        raise ValueError(
            "SUTRA_SHARE_SENTINELS must be a nonempty JSON array of absolute filenames"
        )
    return tuple(Path(path) for path in paths), seconds


def _kill(helper: _Helper) -> None:
    """Signal only this helper; its owning thread performs the wait."""
    process = helper.process
    if process is not None:
        with suppress(ProcessLookupError):
            process.kill()


def _run_helper(helper: _Helper, paths: tuple[str, ...]) -> None:
    global _active
    try:
        process = subprocess.Popen(
            [sys.executable, "-I", "-c", _READ_SENTINELS, *paths],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        helper.process = process
        # Covers timeout during Popen startup, before the caller could signal.
        if helper.cancelled.is_set():
            _kill(helper)
        helper.successful = process.wait() == 0 and not helper.cancelled.is_set()
    except (OSError, ValueError):
        helper.successful = False
    finally:
        with _ownership:
            _active = None
            helper.done.set()


def probe_share(paths: Sequence[Path | str], timeout_s: float = 20) -> bool:
    """Read every sentinel in one child within one startup/read/cleanup budget."""
    global _active
    seconds = _timeout(timeout_s)
    deadline = time.monotonic() + seconds
    if not paths:
        return True
    filenames = tuple(str(path) for path in paths)
    if not _ownership.acquire(blocking=False):
        return False
    helper = _Helper()
    try:
        if _active is not None or time.monotonic() >= deadline:
            return False
        _active = helper
        try:
            threading.Thread(target=_run_helper, args=(helper, filenames), daemon=True).start()
        except RuntimeError:
            _active = None
            return False
    finally:
        _ownership.release()
    # Reserve part of the same deadline for ordinary signal delivery and reap.
    cleanup = min(0.05, seconds / 4)
    try:
        finished = helper.done.wait(max(0.0, deadline - time.monotonic() - cleanup))
        if finished:
            return helper.successful and time.monotonic() < deadline
        return False
    finally:
        if not helper.done.is_set():
            helper.cancelled.set()
            _kill(helper)
            helper.done.wait(max(0.0, deadline - time.monotonic()))
