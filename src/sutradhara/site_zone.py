"""The site's time zone: one setting, read by one function.

The archive window, its report, the hand-over's date folders, a delivery's id
and the date labels of its bag all mean the same wall clock, so they read the same
variable here and nowhere else.
"""

from __future__ import annotations

import os
from zoneinfo import ZoneInfo

_SITE_ZONE_VARIABLE = "SUTRA_WINDOW_TIMEZONE"
_SITE_ZONE_DEFAULT = "Asia/Kolkata"


def site_zone() -> ZoneInfo:
    """The site's IANA time zone, or its default; an invalid name is a ``ValueError``."""
    value = os.environ.get(_SITE_ZONE_VARIABLE)
    if value is None:
        value = _SITE_ZONE_DEFAULT
    try:
        if not value:
            raise ValueError("empty")
        return ZoneInfo(value)
    except (KeyError, ValueError, OSError) as exc:
        # An unknown name is ZoneInfoNotFoundError (a KeyError), a malformed
        # one ValueError, a directory's name OSError.
        raise ValueError(
            f"{_SITE_ZONE_VARIABLE} must be an IANA time zone name; got {value!r}"
        ) from exc
