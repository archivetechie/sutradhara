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
import os
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from sutradhara.site_zone import site_zone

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
_WINDOWS_RESERVED_CHARACTERS = frozenset('<>:"|?*')
_DOS_DEVICE_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL"}
    | {f"COM{number}" for number in range(1, 10)}
    | {f"LPT{number}" for number in range(1, 10)}
)
_MAX_COMPONENT_BYTES = 200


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


def share_identity(path: Path | str) -> ShareIdentity:
    """Read the ``statfs`` type, the device and the mount's inode-number source."""
    name = os.fspath(path)
    return ShareIdentity(
        magic=_statfs_magic(name),
        device=os.stat(name).st_dev,
        server_inodes="serverino" in _mount_options(name),
    )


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
