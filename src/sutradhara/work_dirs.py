"""Keep live batch work directories locked and sweep marked leftovers at worker start.

The work root follows SUTRA_BUNDLE_WORK_DIR or Python's normal TMPDIR selection. Identity comes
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

from sutradhara.api.sources import DEFAULT_LANDING_ROOT as _DEFAULT_GRPC_LANDING_ROOT
from sutradhara.structured_logs import emit_structured_event

_MARKER = ".sutradhara-work"
DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_DIRECTORY_FLAGS = DIRECTORY_FLAGS


def work_root() -> Path:
    """Select the same validated root for batch makers and the worker's sweep."""
    value = os.environ.get("SUTRA_BUNDLE_WORK_DIR")
    if not value:
        return Path(tempfile.gettempdir())
    root = Path(value)
    if (
        not root.is_absolute()
        or ".." in root.parts
        or os.path.islink(root)
        or not os.path.isdir(root)
    ):
        raise ValueError(
            "SUTRA_BUNDLE_WORK_DIR must be an absolute existing directory "
            f"that is not a symbolic link and has no '..' component, not {value!r}"
        )
    areas = [("default gRPC landing", _DEFAULT_GRPC_LANDING_ROOT)]
    for setting in (
        "SUTRA_RECEIVE_LANDING_ROOT",
        "SUTRADHARA_RETENTION_LANDING_ROOTS",
        "SUTRADHARA_RETENTION_TOMBSTONE_ROOT",
        "SUTRA_INCOMING_ROOT",
        "SUTRA_SHARE_ROOT",
    ):
        raw = os.environ.get(setting, "")
        values = raw.split(os.pathsep) if setting == "SUTRADHARA_RETENTION_LANDING_ROOTS" else [raw]
        areas.extend((setting, Path(area)) for area in values if area)
    real_root = Path(os.path.realpath(root))
    for setting, area in areas:
        real_area = Path(os.path.realpath(area))
        if real_root.is_relative_to(real_area):
            raise ValueError(
                f"SUTRA_BUNDLE_WORK_DIR must not be at or beneath {setting} ({area}), not {value!r}"
            )
    return root


def _identity(info: os.stat_result) -> bytes:
    """Encode the descriptor's identity in the marker's fixed ASCII format."""
    return f"{info.st_dev}:{info.st_ino}".encode("ascii")


@contextmanager
def bundle_work_dir(prefix: str) -> Iterator[str]:
    """Hold the directory lock through normal cleanup; degrade safely if marking fails."""
    directory = tempfile.TemporaryDirectory(prefix=prefix, dir=work_root())
    descriptor = None
    marker_created = False
    try:
        try:
            descriptor = os.open(directory.name, _DIRECTORY_FLAGS)
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            marker = os.open(
                _MARKER,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                dir_fd=descriptor,
            )
            marker_created = True
            with os.fdopen(marker, "wb") as handle:
                handle.write(_identity(os.fstat(descriptor)))
        except OSError as exc:
            if marker_created and descriptor is not None:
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


def marker_matches(descriptor: int) -> bool:
    """Check that the marker belongs to this open work directory and service user."""
    info = os.fstat(descriptor)
    return info.st_uid == os.geteuid() and _marker_matches(descriptor, _identity(info))


def _sweep_one(root: int, name: str) -> str | None:
    """Return the reason to leave a candidate, or remove it while its lock is held."""
    before = os.stat(name, dir_fd=root, follow_symlinks=False)
    if not stat.S_ISDIR(before.st_mode):
        return "not-a-folder"
    if before.st_uid != os.geteuid():
        return "not-ours"
    descriptor = os.open(name, _DIRECTORY_FLAGS, dir_fd=root)
    try:
        identity = _identity(os.fstat(descriptor))
        if identity != _identity(before):
            return "changed"
        try:
            fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            if exc.errno in {errno.EACCES, errno.EAGAIN}:
                return "in-use"
            raise
        if not _marker_matches(descriptor, identity):
            return "no-marker"
        if not getattr(shutil.rmtree, "avoids_symlink_attacks", False):
            raise OSError(errno.ENOTSUP, "descriptor-relative safe removal is unavailable")
        try:
            after = os.stat(name, dir_fd=root, follow_symlinks=False)
        except FileNotFoundError:
            return "changed"
        if _identity(after) != identity:
            return "changed"
        # A writer of the work root can still rename another entry into this name
        # between the recheck and removal: POSIX has no compare-and-unlink.
        # The root descriptor binds ancestor resolution, not that residual window.
        shutil.rmtree(name, dir_fd=root)
        return None
    finally:
        os.close(descriptor)


def _error_reason(error: OSError | RecursionError) -> str:
    """Use a symbolic errno when available, retaining an unknown numeric value."""
    if isinstance(error, RecursionError):
        return "error:RecursionError"
    code = error.errno
    name = errno.errorcode.get(code) if code is not None else None
    return f"error:{name or code}"


def sweep_leftover_work_dirs() -> list[str]:
    """Remove only this version's unlocked, identity-checked batch work directories."""
    removed = []
    root = None
    try:
        try:
            root = work_root()
        except ValueError as exc:
            emit_structured_event(
                "bundle_work_dir_left",
                path=os.environ.get("SUTRA_BUNDLE_WORK_DIR"),
                reason="invalid-setting",
                error=str(exc),
            )
            return []
        descriptor = os.open(root, _DIRECTORY_FLAGS)
        try:
            with os.scandir(descriptor) as entries:
                for entry in entries:
                    if not entry.name.startswith("sutradhara-bundle-"):
                        continue
                    path = root / entry.name
                    try:
                        reason = _sweep_one(descriptor, entry.name)
                    except (OSError, RecursionError) as exc:
                        emit_structured_event(
                            "bundle_work_dir_left",
                            path=str(path),
                            reason=_error_reason(exc),
                            error=str(exc),
                        )
                        continue
                    if reason is None:
                        removed.append(str(path))
                        emit_structured_event("bundle_work_dir_swept", path=str(path))
                    else:
                        emit_structured_event("bundle_work_dir_left", path=str(path), reason=reason)
        finally:
            os.close(descriptor)
    except (OSError, RecursionError) as exc:
        emit_structured_event(
            "bundle_work_dir_left",
            path=None if root is None else str(root),
            reason=_error_reason(exc),
            error=str(exc),
        )
    return removed
