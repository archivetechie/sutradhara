"""Constrain receive staging cleanup to regular files with receive temporary names.

The name and no-follow stat are observations before unlink, not ownership proofs:
replacement at that name can race unlink. Descriptor-relative operations refuse
visible directory links; a server-side link presented as a directory is invisible.
"""

from __future__ import annotations

import datetime as dt
import errno
import logging
import os
import re
import stat
import uuid
from pathlib import Path

TEMP_NAME = re.compile(r"[0-9a-f]{32}\.tmp")
LOG = logging.getLogger(__name__)


def new_temp_name() -> str:
    """Return the receive writer's temporary name, recognized by the cleanup."""
    return f"{uuid.uuid4().hex}.tmp"


def log_link(path: Path) -> None:
    """Report a visible link without resolving its target."""
    LOG.warning("incoming guard left a link in place: %s", path)


def open_child_directory(parent_fd: int, name: str, path: Path) -> int:
    """Open a search-only parent for staging, logging any refused visible link.

    The caller owns the returned descriptor. All open/stat errors propagate;
    in particular ENOTDIR needs a no-follow stat to distinguish a Linux link.
    """
    try:
        return os.open(name, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno not in {errno.ENOTDIR, errno.ELOOP}:
            raise
        st = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        if stat.S_ISLNK(st.st_mode):
            log_link(path)
        raise


def open_incoming(parent_fd: int, path: Path, *, log_entry: bool = True) -> int:
    """Open staging without following links; the caller owns the descriptor.

    Missing staging raises FileNotFoundError. A refused entry is classified and
    raises NotADirectoryError naming the display path. Sweep callers silence only
    non-link refusals, matching their preliminary directory check.
    """
    try:
        return os.open(".incoming", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)
    except OSError as exc:
        if exc.errno not in {errno.ENOTDIR, errno.ELOOP}:
            raise
        st = os.stat(".incoming", dir_fd=parent_fd, follow_symlinks=False)
        if stat.S_ISLNK(st.st_mode):
            log_link(path)
        elif log_entry:
            LOG.warning("incoming guard left an entry in place: %s", path)
        raise NotADirectoryError(errno.ENOTDIR, os.strerror(errno.ENOTDIR), str(path)) from exc


def clear_incoming(fd: int, path: Path, *, cutoff: dt.datetime | None = None) -> None:
    """Unlink observed regular receive temporary files, preserving everything else."""
    with os.scandir(fd) as entries:
        for entry in entries:
            name = entry.name
            try:
                st = os.stat(name, dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            old = cutoff is None or dt.datetime.fromtimestamp(st.st_mtime, tz=dt.UTC) < cutoff
            if TEMP_NAME.fullmatch(name) and stat.S_ISREG(st.st_mode):
                if old:
                    try:
                        os.unlink(name, dir_fd=fd)
                    except FileNotFoundError:
                        pass
                    except IsADirectoryError:
                        LOG.warning("incoming guard left an entry in place: %s", path / name)
            else:
                LOG.warning("incoming guard left an entry in place: %s", path / name)
