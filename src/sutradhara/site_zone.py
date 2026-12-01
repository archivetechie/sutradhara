"""The site's time zone, read from one setting."""

from __future__ import annotations

import os
from zoneinfo import ZoneInfo


def site_zone() -> ZoneInfo:
    """Return the site's time zone from ``SUTRA_WINDOW_TIMEZONE`` (default ``Asia/Kolkata``).

    An empty, unknown or malformed name raises ``ValueError``.
    """
    value = os.environ.get("SUTRA_WINDOW_TIMEZONE")
    if value is None:
        value = "Asia/Kolkata"
    try:
        if not value:
            raise ValueError("empty")
        return ZoneInfo(value)
    except (KeyError, ValueError, OSError) as exc:
        # An unknown name is ZoneInfoNotFoundError (a KeyError), a malformed
        # one ValueError, a directory's name OSError.
        raise ValueError(
            f"SUTRA_WINDOW_TIMEZONE must be an IANA time zone name; got {value!r}"
        ) from exc
