"""Registration records when a delivery's receive first started, once.

Each case registers through ``sutra intake watch --once``, the command the
landing watcher runs, on a catalogue the real migrations built.
"""

from __future__ import annotations

import datetime as dt
import json
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from sutradhara import intake as intake_module
from sutradhara import intake_adopt as adopt
from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import session_scope
from sutradhara.cli.main import cli
from sutradhara.grpc.store import GrpcIntake
from sutradhara.site_zone import site_zone
from sutradhara_receive import ReceiveError, core, receive_source
from sutradhara_receive.core import format_intake_id
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_delivery_journey import _catalogue_snapshot, _receive_events
from tests.test_intake_adopt import _tree
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template
from tests.test_intake_watch import c1_committed_bag as c1_committed_bag
from tests.test_receive_dates import computer_zone as computer_zone

_ZONE_SETTING = "SUTRA_WINDOW_TIMEZONE"
OLD = "20261201-ops-0123456789abcdef0123456789abcdef"


@pytest.fixture(autouse=True)
def _site_in_kolkata(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every case here names the site's zone, so an id's day does not follow the host."""
    monkeypatch.setenv(_ZONE_SETTING, "Asia/Kolkata")


def _site_minter(operator: str, now: dt.datetime, _landing_root: Path) -> str:
    """Date an id as a server path does: the receive's start in the site's zone."""
    return format_intake_id(operator, now, site_zone(), "kmtx")


def _watch(landing: Path, cache: Path, *, exit_code: int = 0) -> list[dict[str, Any]]:
    """One pass of the watcher's own command; its JSON lines. It exits 1 when it quarantines."""
    result = CliRunner().invoke(
        cli,
        [
            "intake",
            "watch",
            "--once",
            "--landing-root",
            str(landing),
            "--cache-root",
            str(cache),
            "--settle-seconds",
            "0",
            "--stable-polls",
            "1",
            "--validation-attempts",
            "1",
            "--json-lines",
            "--cloud-backend",
            "none",
        ],
    )
    assert result.exit_code == exit_code, result.output
    return [json.loads(line) for line in result.output.splitlines()]


def _utc(value: dt.datetime | None) -> dt.datetime | None:
    """SQLite returns a stored UTC time without its zone."""
    if value is None or value.tzinfo is not None:
        return value
    return value.replace(tzinfo=dt.UTC)


def _start(engine: Engine, intake_id: str) -> dt.datetime | None:
    with session_scope(engine) as session:
        row = session.get(Intake, intake_id)
        assert row is not None
        assert row.status == "registered"
        return _utc(row.receive_started_at)


def _intake_row(db: Path, intake_id: str) -> tuple[Any, ...]:
    with sqlite3.connect(db) as conn:
        row = conn.execute("SELECT * FROM intake WHERE intake_id=?", (intake_id,)).fetchone()
    assert row is not None
    return tuple(row)


def _sentinel_time(root: Path) -> dt.datetime:
    return dt.datetime.fromisoformat(json.loads((root / "intake.json").read_text())["created_at"])


@pytest.mark.parametrize(
    ("instant", "prefix"),
    [
        (dt.datetime(2026, 12, 1, 6, 0, tzinfo=dt.UTC), "20261201-1130-"),
        (dt.datetime(2026, 12, 1, 19, 0, tzinfo=dt.UTC), "20261202-0030-"),
    ],
)
def test_adopted_folder_gets_its_sentinel_time(
    adopt_site, monkeypatch, instant: dt.datetime, prefix: str
) -> None:
    """(i) Adopt writes the instant its id is minted from; registration stores it."""
    site = adopt_site

    class Pinned(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return instant

    # Adoption reads its clock through its module's ``dt``, as ``tests/test_delivery_bag.py`` pins it.
    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, timedelta=dt.timedelta, datetime=Pinned)
    )
    adopted = adopt.adopt_intake(site.source, **site.kwargs())
    assert adopted.intake_id.startswith(prefix)
    written = _sentinel_time(adopted.path)
    assert written == instant
    assert written.utcoffset() == dt.timedelta(0)
    assert f"{written.astimezone(site_zone()):%Y%m%d}-" == adopted.intake_id[:9]
    events = _watch(site.landing, site.previews)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(site.engine, adopted.intake_id) == written
    stored = _intake_row(site.db, adopted.intake_id)
    # A second pass changes nothing.
    _watch(site.landing, site.previews)
    assert _intake_row(site.db, adopted.intake_id) == stored
    assert _start(site.engine, adopted.intake_id) == written


def test_grpc_delivery_gets_the_stream_start_not_the_sentinel(c1_committed_bag) -> None:
    """(ii) The sentinel holds the stream's first start; registration takes the row's."""
    bag = c1_committed_bag
    with session_scope(bag.engine) as session:
        delivery = session.get(GrpcIntake, bag.intake_id)
        assert delivery is not None
        stream_start = _utc(delivery.created_at)
    assembled = _sentinel_time(bag.root)
    assert stream_start is not None
    assert assembled == stream_start, "the sentinel holds the stream's start"
    sentinel_path = bag.root / "intake.json"
    sentinel = json.loads(sentinel_path.read_text())
    assembled = stream_start + dt.timedelta(seconds=1)
    sentinel["created_at"] = assembled.isoformat()
    sentinel_path.write_text(json.dumps(sentinel))
    events = _watch(bag.landing, bag.cache)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(bag.engine, bag.intake_id) == stream_start
    assert _start(bag.engine, bag.intake_id) != assembled
    with session_scope(bag.engine) as session:
        before = session.get(Intake, bag.intake_id).receive_started_at
    _watch(bag.landing, bag.cache)
    with session_scope(bag.engine) as session:
        assert session.get(Intake, bag.intake_id).receive_started_at == before


def test_s3_mac_stream_start_agrees_through_catalogue(c1_committed_bag, monkeypatch) -> None:
    """The real stream, watcher column, Activity and both catalogue GETs share one instant."""
    bag = c1_committed_bag
    with session_scope(bag.engine) as session:
        stream_start = _utc(session.get(GrpcIntake, bag.intake_id).created_at)
    assert stream_start is not None
    assert _sentinel_time(bag.root) == stream_start
    events = _watch(bag.landing, bag.cache)
    assert [event["event"] for event in events] == ["intake-registered"]
    stored = _start(bag.engine, bag.intake_id)
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(bag.landing))
    app = make_api_app(bag.engine)
    app.state.activity_now = stream_start + dt.timedelta(minutes=1)
    with TestClient(app, headers=auth_headers("viewer")) as client:
        before = _catalogue_snapshot(bag.engine), _tree(bag.landing)
        activity = client.get("/api/activity").json()["intakes"]
        listing = client.get("/api/ui/intakes").json()["intakes"]
        detail = client.get(f"/api/ui/intakes/{bag.intake_id}").json()
        after = _catalogue_snapshot(bag.engine), _tree(bag.landing)
    active = next(row for row in activity if row["intakeId"] == bag.intake_id)
    listed = next(row for row in listing if row["intake_id"] == bag.intake_id)
    starts = {
        "list": [dt.datetime.fromisoformat(at) for at in _receive_events(listed)],
        "detail": [dt.datetime.fromisoformat(at) for at in _receive_events(detail)],
    }
    assert before == after, "GETs changed catalogue values or delivery files"
    assert stored == dt.datetime.fromisoformat(active["startedAt"]) == stream_start
    assert starts == {"list": [stream_start], "detail": [stream_start]}


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_a_resume_keeps_its_first_start(
    adopt_site, tmp_path: Path, monkeypatch, computer_zone, native: bool
) -> None:
    """A resumed receive preserves all four recorded start texts and registers the first start."""
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    computer_zone("Asia/Kolkata")
    site = adopt_site
    source = tmp_path / "card"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    crashed = []

    def crash_once(_payload: Path, _receipts: tuple[Any, ...]) -> None:
        if not crashed:
            crashed.append(True)
            raise ReceiveError("simulated crash")

    with pytest.raises(ReceiveError):
        receive_source(
            source,
            landing=site.landing,
            source_kind="card",
            operator="op",
            artifactclass="original",
            now=dt.datetime(2026, 12, 1, 10, 0, tzinfo=dt.UTC),
            after_copy_hook=crash_once,
            intake_id_minter=_site_minter,
        )
    failed_id = "20261201-1530-op-kmtx"
    receiving = json.loads((site.landing / failed_id / ".receiving.json").read_text())
    assert receiving["started_at"] == "2026-12-01T10:00:00+00:00"
    assert receiving["bagging_date"] == "2026-12-01"
    assert receiving["bagging_timezone"] == "+05:30"
    assert receiving["receive_started"] == "2026-12-01T15:30:00+05:30"

    resumed = receive_source(
        None,
        landing=site.landing,
        source_kind="card",
        operator="ignored",
        resume=failed_id,
        now=dt.datetime(2026, 12, 1, 19, 0, tzinfo=dt.UTC),
    )

    assert resumed.intake_id == failed_id
    sentinel = json.loads(resumed.sentinel_path.read_text())
    assert sentinel["created_at"] == "2026-12-01T10:00:00+00:00"
    lines = resumed.bag_info_path.read_text().splitlines()
    assert "Bagging-Date: 2026-12-01" in lines
    assert "Bagging-Timezone: +05:30" in lines
    assert "Receive-Started: 2026-12-01T15:30:00+05:30" in lines
    events = _watch(site.landing, site.previews)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(site.engine, failed_id) == dt.datetime(2026, 12, 1, 10, 0, tzinfo=dt.UTC)


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_a_resume_without_its_record_keeps_the_resumes_time(
    adopt_site, tmp_path: Path, monkeypatch, native: bool
) -> None:
    """(iii) A resume rewrites the sentinel's time: one that left the id's day is not counted."""
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    site = adopt_site
    source = tmp_path / "card"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    crashed = []

    def crash_once(_payload: Path, _receipts: tuple[Any, ...]) -> None:
        if not crashed:
            crashed.append(True)
            raise ReceiveError("simulated crash")

    with pytest.raises(ReceiveError):
        receive_source(
            source,
            landing=site.landing,
            source_kind="card",
            operator="op",
            artifactclass="original",
            now=dt.datetime(2026, 12, 1, 10, 0, tzinfo=dt.UTC),
            after_copy_hook=crash_once,
            intake_id_minter=_site_minter,
        )
    failed_id = next(
        path.name for path in site.landing.iterdir() if path.name.startswith("20261201-")
    )
    receiving_path = site.landing / failed_id / ".receiving.json"
    receiving = json.loads(receiving_path.read_text())
    for key in ("bagging_date", "bagging_timezone", "receive_started"):
        receiving.pop(key, None)
    receiving_path.write_text(json.dumps(receiving))
    resumed = receive_source(
        None,
        landing=site.landing,
        source_kind="card",
        operator="ignored",
        resume=failed_id,
        now=dt.datetime(2026, 12, 2, 1, 0, tzinfo=dt.UTC),
    )
    assert resumed.intake_id == failed_id
    assert _sentinel_time(resumed.intake_dir) == dt.datetime(2026, 12, 2, 1, 0, tzinfo=dt.UTC)
    events = _watch(site.landing, site.previews)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(site.engine, failed_id) is None
    stored = _intake_row(site.db, failed_id)
    _watch(site.landing, site.previews)
    assert _intake_row(site.db, failed_id) == stored


@pytest.mark.parametrize(
    ("started", "intake_id", "stored"),
    [
        (dt.datetime(2026, 12, 1, 6, 0, tzinfo=dt.UTC), "20261201-1130-op-kmtx", True),
        # From 18:30 UTC the id names the site's next day, and so does the start
        # read at the site: it is stored.
        (dt.datetime(2026, 12, 1, 23, 0, tzinfo=dt.UTC), "20261202-0430-op-kmtx", True),
    ],
)
def test_uninterrupted_receive_gets_its_start(
    adopt_site, tmp_path: Path, started: dt.datetime, intake_id: str, stored: bool
) -> None:
    """The same route with no resume: the sentinel's time is the first start and is stored."""
    site = adopt_site
    source = tmp_path / "card"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    received = receive_source(
        source,
        landing=site.landing,
        source_kind="card",
        operator="op",
        artifactclass="original",
        now=started,
        intake_id_minter=_site_minter,
    )
    assert received.intake_id == intake_id
    events = _watch(site.landing, site.previews)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(site.engine, received.intake_id) == (started if stored else None)


@pytest.mark.parametrize(
    ("intake_id", "expected"),
    [
        ("20261201-ops-0123456789abcdef0123456789abcdef", dt.date(2026, 12, 1)),
        ("20240229-x", dt.date(2024, 2, 29)),
        ("20261201-", dt.date(2026, 12, 1)),
        ("20261301-ops", None),
        ("20260230-ops", None),
        ("20261201_ops", None),
        ("20261201", None),
        ("2026120-ops", None),
        ("2026\uff11201-ops", None),
        ("+0261201-ops", None),
        ("delivery", None),
        ("", None),
    ],
)
def test_the_day_an_id_names(intake_id: str, expected: dt.date | None) -> None:
    """R1b: eight digits forming a valid date, then a hyphen; nothing else is a day."""
    assert intake_module._intake_id_day(intake_id) == expected


@pytest.mark.parametrize(
    ("written", "counted"),
    [
        ("2026-12-01T06:00:00+00:00", True),
        ("2026-12-01T06:00:00Z", True),
        # The site's day of 1 Dec runs from 18:30 UTC on 30 Nov to 18:30 UTC on 1 Dec.
        ("2026-11-30T18:30:00+00:00", True),
        ("2026-11-30T23:59:59+00:00", True),
        ("2026-12-01T18:29:59.999999+00:00", True),
        ("2026-11-30T18:29:59.999999+00:00", False),
        ("2026-12-01T18:30:00+00:00", False),
        ("2026-12-01T23:59:59.999999+00:00", False),
        ("2026-12-02T00:00:00+00:00", False),
        ("2026-12-01T06:00:00", False),
        ("2026-12-01T06:00:00+05:30", False),
        ("2026-12-01", False),
        ("yesterday", False),
        (None, False),
        (20261201, False),
    ],
)
def test_the_sentinel_time_counts_only_in_utc_on_the_ids_site_day(
    written: Any, counted: bool
) -> None:
    found = intake_module._sentinel_receive_start("20261201-ops-abc", {"created_at": written})
    if counted:
        assert found == dt.datetime.fromisoformat(written)
        assert found.utcoffset() == dt.timedelta(0)
    else:
        assert found is None
    assert intake_module._sentinel_receive_start("delivery", {"created_at": written}) is None


@pytest.mark.parametrize(
    ("intake_id", "written", "counted"),
    [
        (OLD, "2026-12-01T00:00:00+00:00", True),
        (OLD, "2026-12-01T23:59:59.999999+00:00", True),
        (OLD, "2026-11-30T18:30:00+00:00", False),
        (OLD, "2026-12-02T00:00:00+00:00", False),
        ("20261201-ops-" + "0" * 32, "2026-12-01T20:00:00+00:00", True),
        ("20261201-ops-" + "0" * 31, "2026-12-01T20:00:00+00:00", False),
        ("20261201-ops-" + "0123456789ABCDEF" * 2, "2026-12-01T20:00:00+00:00", False),
    ],
)
def test_an_id_in_the_older_form_names_a_utc_day(
    intake_id: str, written: str, counted: bool
) -> None:
    """Only a last part of 32 lower-case hex digits names an older UTC day."""
    assert (
        intake_module._sentinel_receive_start(intake_id, {"created_at": written}) is not None
    ) is counted


@pytest.mark.parametrize(
    ("zone", "intake_id", "written", "counted"),
    [
        ("UTC", "20261201-ops-abc", "2026-12-01T23:59:59+00:00", True),
        ("UTC", "20261201-ops-abc", "2026-11-30T23:59:59+00:00", False),
        ("Nowhere/Zone", "20261201-ops-abc", "2026-12-01T06:00:00+00:00", False),
        ("", "20261201-ops-abc", "2026-12-01T06:00:00+00:00", False),
        ("Nowhere/Zone", OLD, "2026-12-01T06:00:00+00:00", True),
    ],
)
def test_the_ids_day_is_read_in_the_zone_setting(
    monkeypatch: pytest.MonkeyPatch, zone: str, intake_id: str, written: str, counted: bool
) -> None:
    """An invalid site zone counts nothing for a site-dated id and leaves old ids readable."""
    monkeypatch.setenv(_ZONE_SETTING, zone)
    assert (
        intake_module._sentinel_receive_start(intake_id, {"created_at": written}) is not None
    ) is counted


def test_a_later_registration_never_overwrites_the_start(adopt_site, tmp_path: Path) -> None:
    """The start is written once: a quarantined delivery, repaired and registered, keeps it.

    This test supplies a repaired or legacy sentinel carrying a later start on the
    same UTC day; registration must preserve the original catalog start.
    """
    site = adopt_site
    source = tmp_path / "card"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    first = dt.datetime(2026, 12, 1, 6, 0, tzinfo=dt.UTC)
    later = dt.datetime(2026, 12, 1, 9, 0, tzinfo=dt.UTC)
    received = receive_source(
        source,
        landing=site.landing,
        source_kind="card",
        operator="op",
        artifactclass="original",
        now=first,
        intake_id_minter=_site_minter,
    )
    clip = received.intake_dir / "data" / "clip.mov"
    clip.write_bytes(b"VIDEO")
    events = _watch(site.landing, site.previews, exit_code=1)
    assert [event["event"] for event in events] == ["intake-quarantined"]
    with session_scope(site.engine) as session:
        row = session.get(Intake, received.intake_id)
        assert row.status == "quarantined"
        assert _utc(row.receive_started_at) == first
    # The repair: the payload as received, no marker, and a repaired sentinel with a later start.
    clip.write_bytes(b"video")
    (received.intake_dir / "intake.quarantined.json").unlink()
    sentinel_path = received.intake_dir / "intake.json"
    sentinel = json.loads(sentinel_path.read_text())
    sentinel["created_at"] = later.isoformat()
    sentinel_path.write_text(json.dumps(sentinel))
    assert intake_module._sentinel_receive_start(received.intake_id, sentinel) == later
    events = _watch(site.landing, site.previews)
    assert [event["event"] for event in events] == ["intake-registered"]
    assert _start(site.engine, received.intake_id) == first
