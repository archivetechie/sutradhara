"""The file-system facts of the hand-over.

Where a path lives (its file-system type, its device, and whether its inode
numbers are the server's), a rename that never replaces, whether a name is
safe on the team's share, and the name of a delivery's date folder. This module
moves one directory and deletes nothing.

Callers reach every function through the module, so a test can replace one.
"""

from __future__ import annotations

import ctypes
import datetime as dt
import errno
import fcntl
import os
import re
import stat
import struct
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, ParamSpec, TypeVar

from sutradhara.site_zone import site_zone
from sutradhara_receive.transient import TRANSIENT_SHARE_ERRNOS, ShareTransientError

# /usr/include/linux/magic.h
CIFS_MAGICS = frozenset({0xFF534D42, 0xFE534D42})
LOCAL_MAGICS = frozenset({0x58465342, 0xEF53})

# /usr/include/linux/fcntl.h and fs.h
AT_FDCWD = -100
RENAME_NOREPLACE = 1

SHARE_KIND_VARIABLE = "SUTRA_SHARE_KIND"
_DATE_FORMAT_VARIABLE = "SUTRA_HANDOVER_DATE_FORMAT"
_DATE_FORMAT_DEFAULT = "%Y-%b-%d"

# ``%b`` is always one of these, whatever the process's locale.
_MONTHS = ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec")
_DATE_DIRECTIVES = {
    "Y": "[0-9]{4}",
    "m": "[0-9]{2}",
    "d": "[0-9]{2}",
    "b": "|".join(_MONTHS),
}

_MOUNTINFO = "/proc/self/mountinfo"
_STATFS_BUFFER_BYTES = 512
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_CIFS_QUERY_INFO = 0xC018CF07
_ALL_INFO_SIZE = 16384
_WINDOWS_RESERVED_CHARACTERS = frozenset('<>:"|?*')
_DOS_DEVICE_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"COM{number}" for number in range(1, 10)}
    | {f"LPT{number}" for number in range(1, 10)}
)
_MAX_COMPONENT_BYTES = 200


@dataclass(frozen=True)
class ShareMount:
    magic: int
    device: int


@dataclass(frozen=True)
class FolderIdentity:
    inode: int
    created: int | None


@dataclass(frozen=True)
class ShareIdentity:
    """What a path's file system is, and whether its inode numbers can be trusted."""

    magic: int
    device: int
    server_inodes: bool


def storage_kind() -> Literal["cifs", "local"]:
    """The site's declared storage under the held folder and the team's folder."""
    value = os.environ.get(SHARE_KIND_VARIABLE)
    if value is None or value == "cifs":
        return "cifs"
    if value == "local":
        return "local"
    raise ValueError("SUTRA_SHARE_KIND must be 'cifs' or 'local'")


def date_folder(value: dt.datetime | dt.date) -> str:
    """The name of the date folder for a delivery's day; the only place one is formatted.

    A time is the day it falls on in the site's zone: a zoned one is converted, and
    one with no zone is UTC. A plain date (the day an intake id names) is formatted
    as it is. The zone and the format are each read once per call.
    """
    tokens = _date_format()
    if isinstance(value, dt.datetime):
        # A value with no zone is given UTC, never read as the process's local time.
        moment = value if value.tzinfo is not None else value.replace(tzinfo=dt.UTC)
        day = moment.astimezone(site_zone()).date()
    else:
        day = value
    return _render_date(tokens, day)


def _date_format() -> tuple[str, tuple[tuple[str, str], ...]]:
    """Read the format once: the text as set, and its literal and directive parts."""
    value = os.environ.get(_DATE_FORMAT_VARIABLE)
    if value is None:
        value = _DATE_FORMAT_DEFAULT
    parts: list[tuple[str, str]] = []
    index = 0
    while index < len(value):
        character = value[index]
        if character != "%":
            parts.append(("text", character))
            index += 1
            continue
        directive = value[index + 1 : index + 2]
        if directive == "%":
            parts.append(("text", "%"))
        elif directive in _DATE_DIRECTIVES:
            parts.append(("directive", directive))
        else:
            raise _date_format_error(value)
        index += 2
    return value, tuple(parts)


def _date_format_error(value: str) -> ValueError:
    return ValueError(
        f"{_DATE_FORMAT_VARIABLE} must hold only %Y, %m, %d, %b, %% and literal text, "
        f"and give a safe folder name; got {value!r}"
    )


def _render_date(tokens: tuple[str, tuple[tuple[str, str], ...]], day: dt.date) -> str:
    value, parts = tokens
    fields = {
        "Y": f"{day.year:04d}",
        "m": f"{day.month:02d}",
        "d": f"{day.day:02d}",
        "b": _MONTHS[day.month - 1],
    }
    name = "".join(text if kind == "text" else fields[text] for kind, text in parts)
    if not safe_component(name):
        raise _date_format_error(value)
    return name


def _names_its_date(name: str) -> bool:
    """Whether ``name`` is a date folder's name under the site's format.

    It is one only when the date it parses to formats back to exactly ``name``;
    a part of the date the format does not show takes a fixed value both ways.
    """
    tokens = _date_format()
    pattern = "".join(
        re.escape(text) if kind == "text" else f"({_DATE_DIRECTIVES[text]})"
        for kind, text in tokens[1]
    )
    match = re.fullmatch(pattern, name)
    if match is None:
        return False
    read: dict[str, str] = {}
    directives = [text for kind, text in tokens[1] if kind == "directive"]
    for directive, found in zip(directives, match.groups(), strict=True):
        read.setdefault(directive, found)
    month = int(read["m"]) if "m" in read else _MONTHS.index(read.get("b", "Jan")) + 1
    try:
        day = dt.date(int(read.get("Y", "2000")), month, int(read.get("d", "01")))
    except ValueError:
        return False
    return _render_date(tokens, day) == name


class _MountMismatch(OSError):
    """Observed mount facts disagree. A native EXDEV is a lookup error instead."""

    def __init__(self, message: str) -> None:
        super().__init__(errno.EXDEV, message)


_P = ParamSpec("_P")
_T = TypeVar("_T")


def _transient_cause(error: BaseException) -> ShareTransientError | None:
    """Preserve genuine share faults without testing paths or native messages as text."""
    pending = [error]
    seen: set[int] = set()
    while pending:
        exc = pending.pop()
        if id(exc) in seen:
            continue
        seen.add(id(exc))
        if isinstance(exc, ShareTransientError) or (
            isinstance(exc, OSError) and exc.errno in TRANSIENT_SHARE_ERRNOS
        ):
            return ShareTransientError("transient directory read failure")
        for link in (exc.__cause__, exc.__context__):
            if link is not None:
                pending.append(link)
    return None


def _read(call: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs) -> _T:
    """Keep filesystem names out of the share classifier, including both exception links."""
    try:
        return call(*args, **kwargs)
    except (OSError, ShareTransientError) as exc:
        number = exc.errno if isinstance(exc, OSError) else None
        cause = _transient_cause(exc)
    # Raising inside the handler would expose the original via __context__ even from None.
    raise OSError(number, "directory read failed") from cause


def share_mount(path: Path | str) -> ShareMount:
    """The filesystem and device, independent of mount options."""
    name = os.fspath(path)
    return ShareMount(_read(_statfs_magic, name), _read(os.stat, name).st_dev)


def share_identity(path: Path | str) -> ShareIdentity:
    """Read the ``statfs`` type, the device and the mount's inode-number source."""
    name = os.fspath(path)
    mount = share_mount(name)
    return ShareIdentity(
        magic=mount.magic,
        device=mount.device,
        server_inodes="serverino" in _mount_options(name),
    )


def _mount_id(fd: int) -> int:
    info = _read(Path(f"/proc/self/fdinfo/{fd}").read_bytes)
    ids = [line for line in info.split(b"\n") if line.startswith(b"mnt_id:")]
    match = re.fullmatch(rb"mnt_id:\s+([0-9]{1,20})\s*", ids[0]) if len(ids) == 1 else None
    if match is None:
        raise OSError(errno.EPROTO, "missing or ambiguous mount ID")
    return int(match[1])


def _fstatfs_magic(fd: int) -> int:
    fstatfs = _libc().fstatfs
    fstatfs.argtypes = [ctypes.c_int, ctypes.c_void_p]
    fstatfs.restype = ctypes.c_int
    buffer = ctypes.create_string_buffer(_STATFS_BUFFER_BYTES)
    if fstatfs(fd, buffer) != 0:
        number = ctypes.get_errno()
        raise OSError(number, "cannot read directory filesystem")
    return ctypes.c_long.from_buffer(buffer).value & 0xFFFFFFFF


def _check_path(fd: int, expected: str) -> None:
    if _read(os.readlink, f"/proc/self/fd/{fd}") != expected:
        raise OSError(errno.EPROTO, "directory path changed")


def _check_cifs_fd(fd: int, device: int, mount_id: int) -> None:
    if (
        _fstatfs_magic(fd) not in CIFS_MAGICS
        or _read(os.fstat, fd).st_dev != device
        or _mount_id(fd) != mount_id
    ):
        raise _MountMismatch("directory is outside the admitted mount")


def _full_share_source(source: str) -> bool:
    parts = source.split("/")
    return (
        len(parts) == 4
        and parts[:2] == ["", ""]
        and all(
            part not in {"", ".", ".."} and "\\" not in part and "\0" not in part
            for part in parts[2:]
        )
    )


def _share_relative_name(name: str, device: int, mount_id: int) -> tuple[str, ...]:
    """Use only the admitted mount's full-share mapping, even below a junction."""
    try:
        name.encode("utf-8")
    except UnicodeError:
        raise OSError(errno.EPROTO, "unencodable directory name") from None
    if (
        not name.startswith("/")
        or "\0" in name
        or "\\" in name
        or any(part in {"", ".", ".."} for part in name[1:].split("/"))
    ):
        raise OSError(errno.EPROTO, "ambiguous directory name")
    point: str | None = None
    parent_id = ""
    # Only a single autofs trigger can share the point with its CIFS child.
    # Keep its ID until we know the parent, regardless of mountinfo row order.
    points: dict[str, str | None] = {}
    mounts = _read(open, _MOUNTINFO, encoding="utf-8", errors="surrogateescape")
    try:
        for line in iter(lambda: _read(mounts.readline), ""):
            before, sep, after = line.rstrip("\n").partition(" - ")
            fields = before.split(" ")
            if not sep or len(fields) < 6:
                continue
            candidate = _unescape_mount_field(fields[4])
            if fields[0] != str(mount_id):
                trigger = (
                    candidate not in points
                    and after.partition(" ")[0] == "autofs"
                    and fields[0].isdecimal()
                )
                points[candidate] = fields[0] if trigger else None
                continue
            if point is not None:
                raise OSError(errno.EPROTO, "ambiguous mount ID")
            point = candidate
            parent_id = fields[1]
            if fields[2] != f"{os.major(device)}:{os.minor(device)}":
                raise _MountMismatch("mount device changed")
            server = after.split(" ", 2)
            if (
                len(server) != 3
                or server[0] not in {"cifs", "smb3"}
                or _unescape_mount_field(fields[3]) != "/"
                or not _full_share_source(_unescape_mount_field(server[1]))
            ):
                raise OSError(errno.EPROTO, "cannot prove a full share")
    finally:
        _read(mounts.close)
    if (
        point is None
        or (point in points and points[point] != parent_id)
        or not point.startswith("/")
        or not _is_under(name, point)
        or name == point
        or (point != "/" and point.endswith("/"))
    ):
        raise OSError(errno.EPROTO, "cannot map directory to the admitted share")
    return tuple(name.removeprefix(point).lstrip("/").split("/"))


def _query_folder(fd: int, name: str, expected: tuple[str, ...]) -> FolderIdentity:
    """One FILE_ALL_INFORMATION reply supplies all type, identity and name facts."""
    data = bytearray(24 + _ALL_INFO_SIZE)
    struct.pack_into("=6I", data, 0, 1, 18, 0, 0, _ALL_INFO_SIZE, 0)
    _check_path(fd, name)
    try:
        _read(fcntl.ioctl, fd, _CIFS_QUERY_INFO, data, True)
    finally:
        _check_path(fd, name)
    if len(data) < 24:
        raise OSError(errno.EPROTO, "short query header")
    length = struct.unpack_from("=I", data, 16)[0]
    if not 100 <= length < _ALL_INFO_SIZE or 24 + length > len(data):
        raise OSError(errno.EPROTO, "invalid query length")
    body = memoryview(data)[24 : 24 + length]
    attributes = struct.unpack_from("<I", body, 32)[0]
    if attributes & 0x410 != 0x10 or body[60] or body[61] != 1:
        raise OSError(errno.EPROTO, "invalid directory attributes")
    inode = struct.unpack_from("<Q", body, 64)[0]
    created = struct.unpack_from("<Q", body, 0)[0]
    if inode in (0, 2**64 - 1) or created in (0, 2**64 - 1):
        raise OSError(errno.EPROTO, "invalid folder identity")
    size = struct.unpack_from("<I", body, 96)[0]
    if size:
        if size % 2 or size > length - 100:
            raise OSError(errno.EPROTO, "invalid file name length")
        try:
            returned = bytes(body[100 : 100 + size]).decode("utf-16le")
        except UnicodeError:
            raise OSError(errno.EPROTO, "invalid file name") from None
        if returned.casefold().split("\\") != ["", *(part.casefold() for part in expected)]:
            raise OSError(errno.EPROTO, "query returned a different directory")
    return FolderIdentity(inode, created)


def folder_identity(
    path: Path | str, kind: str, expected_device: int, *, share_root_fd: int | None = None
) -> FolderIdentity | None:
    """None means present but not a directory. Only a lookup miss raises FileNotFoundError."""
    name = os.fspath(path)
    if kind == "local":
        found = _read(os.lstat, path)
        if not stat.S_ISDIR(found.st_mode):
            return None
        if found.st_dev != expected_device:
            raise _MountMismatch("directory is on a different device")
        return FolderIdentity(found.st_ino, None)
    if kind != "cifs" or share_root_fd is None:
        raise OSError(errno.EINVAL, "CIFS requires an open share root")
    # A missing fdinfo, mount table or dentry link cannot establish absence.
    looking_up = False
    try:
        mount_id = _mount_id(share_root_fd)
        _check_cifs_fd(share_root_fd, expected_device, mount_id)
        expected = _share_relative_name(name, expected_device, mount_id)
        looking_up = True
        try:
            fd = _read(os.open, path, _DIRECTORY_FLAGS)
        except OSError as exc:
            if exc.errno in {errno.ENOTDIR, errno.ELOOP}:
                return None
            raise
        looking_up = False
        try:
            _check_cifs_fd(fd, expected_device, mount_id)
            return _query_folder(fd, name, expected)
        finally:
            _read(os.close, fd)
    except FileNotFoundError as exc:
        if looking_up:
            raise
        # OSError(ENOENT, ...) would construct another FileNotFoundError.
        unreadable = OSError("directory identity unavailable")
        unreadable.errno = exc.errno
        raise unreadable from exc


def _cifs_listing(path: Path, device: int, mount_id: int) -> list[str]:
    """Read to EOF on a newly opened, verified parent."""
    fd = _read(os.open, path, _DIRECTORY_FLAGS)
    try:
        _check_cifs_fd(fd, device, mount_id)
        _check_path(fd, os.fspath(path))
        names = _read(os.listdir, fd)
        _check_path(fd, os.fspath(path))
        return names
    finally:
        _read(os.close, fd)


def rename_noreplace(source: Path | str, destination: Path | str) -> None:
    """Rename with ``RENAME_NOREPLACE``; there is no fallback of any kind."""
    try:
        renameat2 = _libc().renameat2
    except AttributeError:
        raise OSError(errno.ENOSYS, "renameat2 is not available in this C library") from None
    renameat2.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    renameat2.restype = ctypes.c_int
    result = renameat2(
        AT_FDCWD,
        os.fsencode(source),
        AT_FDCWD,
        os.fsencode(destination),
        RENAME_NOREPLACE,
    )
    if result != 0:
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number), os.fspath(source), None, os.fspath(destination))


def safe_component(name: str) -> bool:
    """Whether ``name`` is one path component the Windows server stores as written."""
    if not name or name in {".", ".."}:
        return False
    if name.startswith(".") or name.endswith("."):
        return False
    if name.startswith(" ") or name.endswith(" "):
        return False
    if any(
        character in "/\\"
        or character in _WINDOWS_RESERVED_CHARACTERS
        or unicodedata.category(character) == "Cc"
        for character in name
    ):
        return False
    try:
        encoded = name.encode("utf-8")
    except UnicodeEncodeError:
        return False
    if len(encoded) > _MAX_COMPONENT_BYTES:
        return False
    return name.split(".", 1)[0].upper() not in _DOS_DEVICE_NAMES


def _libc() -> ctypes.CDLL:
    return ctypes.CDLL(None, use_errno=True)


def _statfs_magic(name: str) -> int:
    """``f_type`` of ``statfs(2)``; ``os.statvfs`` does not carry it."""
    statfs = _libc().statfs
    statfs.argtypes = [ctypes.c_char_p, ctypes.c_void_p]
    statfs.restype = ctypes.c_int
    # f_type is the first member of struct statfs, a long on every Linux ABI.
    buffer = ctypes.create_string_buffer(_STATFS_BUFFER_BYTES)
    if statfs(os.fsencode(name), buffer) != 0:
        number = ctypes.get_errno()
        raise OSError(number, os.strerror(number), name)
    return ctypes.c_long.from_buffer(buffer).value & 0xFFFFFFFF


def _mount_options(name: str) -> frozenset[str]:
    """Options of the mount holding ``name``: the longest mount point above it."""
    resolved = os.path.realpath(name)
    best_length = -1
    best: frozenset[str] = frozenset()
    with open(_MOUNTINFO, encoding="utf-8", errors="surrogateescape") as mounts:
        for line in mounts:
            before, separator, after = line.rstrip("\n").partition(" - ")
            fields = before.split(" ")
            if not separator or len(fields) < 6:
                continue
            mount_point = _unescape_mount_field(fields[4])
            if not _is_under(resolved, mount_point):
                continue
            # A later line at the same mount point is mounted over the earlier.
            if len(mount_point) < best_length:
                continue
            best_length = len(mount_point)
            super_options = after.split(" ", 2)[2] if len(after.split(" ", 2)) > 2 else ""
            best = frozenset(fields[5].split(",")) | frozenset(super_options.split(","))
    return best


def _is_under(path: str, mount_point: str) -> bool:
    if mount_point == "/":
        return True
    return path == mount_point or path.startswith(mount_point.rstrip("/") + "/")


def _unescape_mount_field(value: str) -> str:
    """Undo the kernel's octal escapes for space, tab, newline and backslash."""
    result: list[str] = []
    index = 0
    while index < len(value):
        digits = value[index + 1 : index + 4]
        if value[index] == "\\" and len(digits) == 3 and all(d in "01234567" for d in digits):
            result.append(chr(int(digits, 8)))
            index += 4
        else:
            result.append(value[index])
            index += 1
    return "".join(result)
