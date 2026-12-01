"""Each obligated delivery on tape is a whole BagIt bag (order BAG-ON-TAPE)."""

from __future__ import annotations

import datetime as dt
import hashlib
from types import SimpleNamespace

import pytest

from sutradhara import intake_adopt as adopt
from sutradhara.grpc.assembly import assemble_committed_bag
from sutradhara_receive import bag_info_metadata, read_bag_info, validate_bag
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import post, receive_body
from tests.api.test_incoming_routes import site as site
from tests.test_grpc_assembly import _entry, _facts, _row
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

_ZONE_SETTING = "SUTRA_WINDOW_TIMEZONE"
_STARTED_UTC = dt.datetime(2026, 12, 1, 20, 0, tzinfo=dt.UTC)
_SITE_LABELS = ("Bagging-Date", "Bagging-Timezone", "Receive-Started")


def _assembled_labels(tmp_path, created_at: dt.datetime) -> dict[str, str]:
    """Commit one gRPC delivery as ``tests/test_grpc_assembly.py`` does; return its bag-info."""
    intake_dir = tmp_path / "landing" / "intake-1"
    (intake_dir / "data").mkdir(parents=True)
    payload = b"video"
    (intake_dir / "data" / "clip.mov").write_bytes(payload)
    row = _row(tmp_path, intake_dir)
    row.created_at = created_at
    assemble_committed_bag(
        intake_dir,
        row=row,
        files=[_entry("clip.mov", hashlib.sha256(payload).hexdigest(), len(payload))],
        receive_facts=_facts(skipped_count=0, package_profile_version=""),
        package_indexes=[],
    )
    assert validate_bag(intake_dir).valid
    return read_bag_info(intake_dir / "bag-info.txt")


def _base_labels() -> dict[str, str]:
    """The labels the base writes for ``_assembled_labels``' delivery (UTC ``Bagging-Date``)."""
    return bag_info_metadata(
        intake_id="intake-1",
        source_kind="card",
        operator="ada",
        source_ref="card-a",
        artifactclass="video-master",
        label="Card A",
        started_at=_STARTED_UTC,
        file_count=1,
        total_bytes=len(b"video"),
        skipped_count=0,
    )


def test_t1_grpc_bag_info_carries_the_receive_start_in_site_time(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(_ZONE_SETTING, raising=False)
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert labels["Receive-Started"] == "2026-12-02T01:30:00+05:30"
    assert labels["Bagging-Date"] == "2026-12-02"
    assert labels["Bagging-Timezone"] == "Asia/Kolkata"
    base = _base_labels()
    assert base["Bagging-Date"] == "2026-12-01"
    # Every other label, and no further label, is as at the base.
    assert {key: value for key, value in labels.items() if key not in _SITE_LABELS} == {
        key: value for key, value in base.items() if key != "Bagging-Date"
    }


def test_t1_grpc_bag_info_follows_the_zone_setting(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(_ZONE_SETTING, "UTC")
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert labels["Bagging-Date"] == "2026-12-01"
    assert labels["Bagging-Timezone"] == "UTC"
    assert labels["Receive-Started"] == "2026-12-01T20:00:00+00:00"


def test_t1_invalid_zone_keeps_the_utc_date_and_adds_no_label(tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(_ZONE_SETTING, "Nowhere/Zone")
    labels = _assembled_labels(tmp_path, _STARTED_UTC)

    assert "Receive-Started" not in labels
    assert "Bagging-Timezone" not in labels
    assert labels == _base_labels()


def test_t1_zone_less_start_is_utc(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv(_ZONE_SETTING, raising=False)
    aware = _assembled_labels(tmp_path / "aware", _STARTED_UTC)
    zone_less = _assembled_labels(tmp_path / "zone-less", _STARTED_UTC.replace(tzinfo=None))

    assert zone_less == aware
    assert zone_less["Receive-Started"] == "2026-12-02T01:30:00+05:30"


@pytest.mark.parametrize(
    ("zone", "expected"),
    [
        (None, ("2026-12-02", "Asia/Kolkata", "2026-12-02T01:30:00+05:30")),
        ("UTC", ("2026-12-01", "UTC", "2026-12-01T20:00:00+00:00")),
        ("Nowhere/Zone", ("2026-12-01", None, None)),
    ],
)
def test_t1_adopt_writes_the_same_labels_from_its_now(client, site, monkeypatch, zone, expected):
    if zone is None:
        monkeypatch.delenv(_ZONE_SETTING, raising=False)
    else:
        monkeypatch.setenv(_ZONE_SETTING, zone)
    body = receive_body(client, site)

    class Pinned(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return _STARTED_UTC

    # Adoption reads its clock through its module's ``dt``, as ``tests/test_intake_adopt.py`` pins it.
    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, timedelta=dt.timedelta, datetime=Pinned)
    )
    response = post(client, body)
    assert response.status_code == 200, response.text
    intake_id = response.json()["intake_id"]
    # The id's day stays the UTC day of the same instant.
    assert intake_id.startswith("20261201-")
    package = site.landing / intake_id
    assert validate_bag(package).valid
    labels = read_bag_info(package / "bag-info.txt")
    assert (
        labels["Bagging-Date"],
        labels.get("Bagging-Timezone"),
        labels.get("Receive-Started"),
    ) == expected
