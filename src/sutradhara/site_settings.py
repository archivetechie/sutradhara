"""Read-only site settings and preview capability for the console."""

from __future__ import annotations

import logging
import os
import re
import shutil
import threading
from pathlib import Path

LOG = logging.getLogger(__name__)
# Same default as the window writer in cli/archive.py.
_WINDOW_LOG_DEFAULT = "/var/lib/sutradhara/window.jsonl"
_LOADER_DEFAULT = "the administrator"
_warned_opens = False
_warning_lock = threading.Lock()


def window_opens() -> str | None:
    """Return a configured local wall time, never an inferred schedule."""
    global _warned_opens
    value = os.environ.get("SUTRA_WINDOW_OPENS", "")
    if re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]", value):
        return value
    with _warning_lock:
        if not _warned_opens:
            LOG.warning("SUTRA_WINDOW_OPENS is unset or invalid, expected HH:MM")
            _warned_opens = True
    return None


def tape_loader_label() -> str:
    """Who the team should ask to load a blank tape."""
    return os.environ.get("SUTRA_TAPE_LOADER_LABEL", "").strip() or _LOADER_DEFAULT


def window_log_path() -> Path | None:
    """The window writer requires an absolute log path."""
    path = Path(os.environ.get("SUTRA_WINDOW_LOG_PATH", _WINDOW_LOG_DEFAULT))
    return path if path.is_absolute() else None


def preview_tools_available() -> bool:
    """Check the same executables as the preview job, without starting either."""
    return shutil.which("ffmpeg") is not None and shutil.which("ffprobe") is not None
