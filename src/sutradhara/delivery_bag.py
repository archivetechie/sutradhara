"""Each obligated delivery on tape as a whole BagIt bag.

A delivery's originals are archived as ``<intake_id>/data/<stored member path>``.
This module gives the delivery's ``bag-info.txt`` the receive's start in site
time.
"""

from __future__ import annotations

import datetime as dt
from typing import cast

from sutradhara.archive_bundle import _as_utc
from sutradhara.site_zone import site_zone

_BAGGING_TIMEZONE_LABEL = "Bagging-Timezone"
_RECEIVE_STARTED_LABEL = "Receive-Started"


def _receive_start_labels(instant: dt.datetime) -> tuple[dt.datetime, dict[str, str]]:
    """Return a receive's start for ``bag_info_metadata`` and the labels to add to its result.

    The start is converted to the site zone, so ``Bagging-Date`` is the site
    date; ``Bagging-Timezone`` names that zone and ``Receive-Started`` carries
    the same instant to the second with its offset. A zone-less instant is UTC.
    An invalid zone setting never fails a receive: the instant is returned as
    given and no label is added.
    """
    try:
        zone = site_zone()
    except ValueError:
        return instant, {}
    local = cast(dt.datetime, _as_utc(instant)).astimezone(zone)
    return local, {
        _BAGGING_TIMEZONE_LABEL: zone.key,
        _RECEIVE_STARTED_LABEL: local.isoformat(timespec="seconds"),
    }
