"""Keep live batch work directories locked and sweep marked leftovers at worker start.

The temporary directory follows Python's normal TMPDIR selection. Identity comes
from the directory's device/inode marker, and liveness from its descriptor lock.
"""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
import stat
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

from sutradhara.structured_logs import emit_structured_event

_MARKER = ".sutradhara-work"
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW


def _identity(info: os.stat_result) -> bytes:
    """Encode the descriptor's identity in the marker's fixed ASCII format."""
    return f"{info.st_dev}:{info.st_ino}".encode("ascii")


@contextmanager
def bundle_work_dir(prefix: str) -> Iterator[str]:
    """Hold the directory lock through normal cleanup; degrade safely if marking fails."""
    directory = tempfile.TemporaryDirectory(prefix=prefix)
    descriptor = None
    try:
        try:
            descriptor = os.open(directory.name, _DIRECTORY_FLAGS)
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            marker = os.open(
                _MARKER,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                dir_fd=descriptor,
            )
            with os.fdopen(marker, "wb") as handle:
                handle.write(_identity(os.fstat(descriptor)))
        except OSError as exc:
            if descriptor is not None:
                with suppress(OSError):
                    os.unlink(_MARKER, dir_fd=descriptor)
            emit_structured_event("bundle_work_dir_unlocked", path=directory.name, error=str(exc))
        yield directory.name
    finally:
        try:
            directory.cleanup()
        finally:
            if descriptor is not None:
                os.close(descriptor)


def _marker_matches(descriptor: int, identity: bytes) -> bool:
    """Read only a regular marker through the directory, without following or blocking."""
    try:
        marker = os.open(_MARKER, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=descriptor)
    except OSError as exc:
        if exc.errno in {errno.ENOENT, errno.ELOOP}:
            return False
        raise
    try:
        return stat.S_ISREG(os.fstat(marker).st_mode) and os.read(marker, 64) == identity
    finally:
        os.close(marker)


def _sweep_one(path: Path) -> str | None:
    """Return the reason to leave a candidate, or remove it while its lock is held."""
    before = path.lstat()
    if not stat.S_ISDIR(before.st_mode):
        return "not-a-folder"
    if before.st_uid != os.geteuid():
        return "not-ours"
    descriptor = os.open(path, _DIRECTORY_FLAGS)
    try:
        identity = _identity(before)
        if _identity(os.fstat(descriptor)) != identity:
            return "changed"
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in {errno.EACCES, errno.EAGAIN}:
                return "in-use"
            raise
        if not _marker_matches(descriptor, identity):
            return "no-marker"
        try:
            after = path.lstat()
        except FileNotFoundError:
            return "changed"
        if _identity(after) != identity:
            return "changed"
        shutil.rmtree(path)
        return None
    finally:
        os.close(descriptor)


def _error_reason(error: OSError) -> str:
    """Use a symbolic errno when available, retaining an unknown numeric value."""
    code = error.errno
    name = errno.errorcode.get(code) if code is not None else None
    return f"error:{name or code}"


def sweep_leftover_work_dirs() -> list[str]:
    """Remove only this version's unlocked, identity-checked batch work directories."""
    removed = []
    try:
        root = Path(tempfile.gettempdir())
        with os.scandir(root) as entries:
            for entry in entries:
                if not entry.name.startswith("sutradhara-bundle-"):
                    continue
                path = root / entry.name
                try:
                    reason = _sweep_one(path)
                except OSError as exc:
                    reason = _error_reason(exc)
                if reason is None:
                    removed.append(str(path))
                    emit_structured_event("bundle_work_dir_swept", path=str(path))
                else:
                    emit_structured_event("bundle_work_dir_left", path=str(path), reason=reason)
    except OSError as exc:
        emit_structured_event(
            "bundle_work_dir_left",
            path=tempfile.tempdir,
            reason=_error_reason(exc),
        )
    return removed
