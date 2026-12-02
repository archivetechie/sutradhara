"""Receive bags use one start instant in the caller's or computer's zone."""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from sutradhara_receive import core


@pytest.fixture
def computer_zone() -> Iterator[Callable[[str], None]]:
    """Set the computer's zone and restore libc's view after the test."""
    with pytest.MonkeyPatch.context() as patch:

        def apply(name: str) -> None:
            patch.setenv("TZ", name)
            time.tzset()

        yield apply
    time.tzset()


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
@pytest.mark.parametrize(
    ("zone", "prefix", "day", "offset", "started"),
    [
        (
            "Asia/Kolkata",
            "20261202-0030-op-",
            "2026-12-02",
            "+05:30",
            "2026-12-02T00:30:00+05:30",
        ),
        (
            "UTC",
            "20261201-1900-op-",
            "2026-12-01",
            "+00:00",
            "2026-12-01T19:00:00+00:00",
        ),
    ],
)
def test_edge_receive_dates_its_bag_in_the_computers_zone(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
    zone: str,
    prefix: str,
    day: str,
    offset: str,
    started: str,
) -> None:
    """An edge receive dates both its id and its bag in the computer's zone."""
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    computer_zone(zone)
    source = tmp_path / "card"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")

    result = core.receive_source(
        source,
        landing=tmp_path / "landing",
        source_kind="card",
        operator="op",
        now=dt.datetime(2026, 12, 1, 19, 0, tzinfo=dt.UTC),
    )

    assert result.intake_id.startswith(prefix)
    labels = dict(line.split(": ", 1) for line in result.bag_info_path.read_text().splitlines())
    assert labels["Bagging-Date"] == day
    assert labels["Bagging-Timezone"] == offset
    assert labels["Receive-Started"] == started


@pytest.mark.parametrize(
    ("instant", "offset_seconds", "day", "offset", "started"),
    [
        ("2026-12-01T19:00:00+00:00", 19800, "2026-12-02", "+05:30", "2026-12-02T00:30:00+05:30"),
        ("2026-12-01T19:00:00+00:00", 0, "2026-12-01", "+00:00", "2026-12-01T19:00:00+00:00"),
        ("2026-12-01T19:00:00+00:00", -28800, "2026-12-01", "-08:00", "2026-12-01T11:00:00-08:00"),
        (
            "2026-07-01T06:59:59.999999+00:00",
            -25200,
            "2026-06-30",
            "-07:00",
            "2026-06-30T23:59:59-07:00",
        ),
        (
            "2026-12-01T18:38:50+00:00",
            19270,
            "2026-12-02",
            "+05:21:10",
            "2026-12-02T00:00:00+05:21:10",
        ),
        (
            "2026-12-01T00:10:00+00:00",
            -1521,
            "2026-11-30",
            "-00:25:21",
            "2026-11-30T23:44:39-00:25:21",
        ),
    ],
    ids=["positive", "utc", "negative", "subsecond", "offset-seconds", "negative-subhour"],
)
def test_bag_date_labels_with_numeric_offset(instant, offset_seconds, day, offset, started) -> None:
    """The cross-language table pins date boundaries, truncation and signed offset seconds."""
    labels = core._bag_date_labels(
        dt.datetime.fromisoformat(instant), dt.timezone(dt.timedelta(seconds=offset_seconds))
    )
    assert labels == {
        "Bagging-Date": day,
        "Bagging-Timezone": offset,
        "Receive-Started": started,
    }


@pytest.mark.parametrize(
    ("instant", "zone", "day", "started"),
    [
        ("2026-12-01T19:00:00+00:00", "Asia/Kolkata", "2026-12-02", "2026-12-02T00:30:00+05:30"),
        (
            "2026-07-01T19:00:00+00:00",
            "America/Los_Angeles",
            "2026-07-01",
            "2026-07-01T12:00:00-07:00",
        ),
    ],
)
def test_bag_date_labels_with_iana_zone(instant, zone, day, started) -> None:
    """Server callers keep the IANA key, including a zone's seasonal offset."""
    assert core._bag_date_labels(dt.datetime.fromisoformat(instant), ZoneInfo(zone)) == {
        "Bagging-Date": day,
        "Bagging-Timezone": zone,
        "Receive-Started": started,
    }


def test_bag_date_labels_default_to_computer_zone(computer_zone) -> None:
    """The default is the computer's numeric offset, even when TZ names an IANA zone."""
    computer_zone("Asia/Kolkata")
    assert core._bag_date_labels(dt.datetime(2026, 12, 1, 19, tzinfo=dt.UTC), None) == {
        "Bagging-Date": "2026-12-02",
        "Bagging-Timezone": "+05:30",
        "Receive-Started": "2026-12-02T00:30:00+05:30",
    }


def test_bag_date_labels_refuse_a_zone_less_start() -> None:
    """A naive start must not silently acquire the computer's zone."""
    with pytest.raises(
        ValueError, match="a receive's start needs a time that carries its time zone"
    ):
        core._bag_date_labels(dt.datetime(2026, 12, 1, 19), dt.UTC)
