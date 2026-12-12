"""NAME-CHECK-1 through the console Receive: a name any delivery has ever had is refused."""

from __future__ import annotations

import datetime as dt
import json
import uuid

import pytest
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api import routes_incoming as incoming
from sutradhara.catalog.models import Intake
from sutradhara.grpc import store as grpc_store
from sutradhara_receive import read_bag_info
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import (
    assert_failed,
    assert_free,
    enrich,
    folder,
    other_folder,
    post,
    queue_result,
    receive_body,
    records,
    short_refusal,
)
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import site as site
from tests.test_intake_adopt import _watch
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

LIST = "/api/ui/incoming-folders"
NAME_TAKEN = {
    "code": "name_taken",
    "reason": "That name is already in use",
    "next_action": "",
    "problems": [],
    "problem_count": 0,
    "problem_reasons": [],
}


def _landed(site):
    return sorted(path.name for path in site.landing.iterdir())


def _adopt(client, body):
    response = post(client, body)
    assert response.status_code == 202, response.text
    payload = queue_result(response)
    assert payload["state"] == "done", payload
    return payload["intake_id"]


def _assert_name_taken(client, site, app, body):
    source = site.source.parent / body["folder_id"]
    held = len(records(site))
    landed = _landed(site)
    response = post(client, body)
    assert response.status_code == 202, response.text
    assert_failed(response, "name_taken")
    assert incoming._refusal("name_taken") == NAME_TAKEN
    assert source.is_dir()
    assert _landed(site) == landed
    assert len(records(site)) == held
    assert_free(app)


def _row(site, identifier, label):
    with Session(site.engine) as session, session.begin():
        session.add(
            Intake(
                intake_id=identifier,
                operator="op",
                source_kind="card",
                artifactclass="original",
                label=label,
            )
        )


def _desk(site, label, state):
    """A desk (gRPC) receive's row, with no folder in the landing root."""
    identifier = f"20260101-desk-{uuid.uuid4().hex}"
    with Session(site.engine) as session, session.begin():
        grpc_store.insert_intake(
            session,
            intake_id=identifier,
            operator="op",
            device_id="fixture",
            idempotency_key=uuid.uuid4().hex,
            source_plan_digest="a" * 64,
            artifactclass="original",
            source_kind="card",
            source_ref=None,
            label=label,
            landing_root=str(site.landing),
        )
        session.flush()
        if state != "streaming":
            grpc_store.set_state(session, identifier, state)
    return identifier


@pytest.mark.parametrize("arm", ["registered", "handed_over", "quarantined"])
def test_catalogued_delivery_holds_its_name_whatever_its_state(client, site, app, arm):
    """T1, part (a): the row alone holds the name once its folder has left the landing root."""
    identifier = _adopt(client, receive_body(client, site, name="Wedding 12"))
    package = site.landing / identifier
    if arm == "quarantined":
        clip = package / "data" / "clip.mov"
        assert clip.read_bytes() == b"original bytes"
        clip.write_bytes(b"changed! bytes")
    _watch(site)
    with Session(site.engine) as session, session.begin():
        intake = session.get(Intake, identifier)
        assert intake.label == "Wedding 12"
        assert intake.status == ("quarantined" if arm == "quarantined" else "registered")
        if arm == "handed_over":
            intake.retention_state = "handed_over"
    package.rename(site.team / identifier)
    assert identifier not in _landed(site)
    _assert_name_taken(client, site, app, other_folder(client, site) | {"name": "WEDDING 12"})


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ("Cafe\u0301 Night", "Caf\u00e9 night"),
        ("Caf\u00e9 night", "Cafe\u0301 Night"),
        ("H\u0302\u0331", "h\u0302\u0331"),
    ],
    ids=["decomposed-first", "composed-first", "two-marks"],
)
def test_names_equal_after_normalisation_and_case_folding_clash(client, site, app, first, second):
    """T2: the key is NFC(casefold(NFD(name))), on both sides."""
    _adopt(client, receive_body(client, site, name=first))
    _assert_name_taken(client, site, app, other_folder(client, site) | {"name": second})


@pytest.mark.parametrize("state", ["streaming", "committed"])
def test_desk_receive_holds_its_name_unless_aborted(client, site, app, state):
    """T3, part (b): a gRPC row that was not aborted holds its label, with no folder."""
    _desk(site, "Desk Card 7", state)
    assert _landed(site) == []
    _assert_name_taken(client, site, app, receive_body(client, site, name="desk card 7"))


def test_desk_receive_keeps_its_name_beside_an_unlabelled_catalogue_row(client, site, app):
    """T3, arm three: an intake row of the same id with no label does not hide the gRPC label."""
    identifier = _desk(site, "Desk Card 8", "committed")
    _row(site, identifier, None)
    _assert_name_taken(client, site, app, receive_body(client, site, name="desk card 8"))


def test_adopted_delivery_not_yet_registered_holds_its_name(client, site, app):
    """T4, part (c), arm one: the landing folder's bag-info Label."""
    identifier = _adopt(client, receive_body(client, site, name="River Song"))
    with Session(site.engine) as session:
        assert session.get(Intake, identifier) is None
    _assert_name_taken(client, site, app, other_folder(client, site) | {"name": "river SONG"})


def test_receive_still_copying_holds_the_name_it_will_be_registered_under(client, site, app):
    """T4, arm two: only `.receiving.json`, whose label is stripped as registration strips it."""
    child = site.landing / f"20260101-copying-{uuid.uuid4().hex}"
    child.mkdir()
    (child / ".receiving.json").write_text(json.dumps({"label": " Disk Nine "}), encoding="utf-8")
    _assert_name_taken(client, site, app, receive_body(client, site, name="disk nine"))


def test_landing_child_that_cannot_be_read_holds_no_name(client, site, app):
    """T4, arm three: an unreadable bag-info and a `.receiving.json` that is no object."""
    child = site.landing / "broken"
    (child / "bag-info.txt").mkdir(parents=True)
    (child / ".receiving.json").write_text("[]", encoding="utf-8")
    _adopt(client, receive_body(client, site, name="Unrelated name"))
    assert_free(app)


def test_aborted_desk_receive_and_its_leftover_folder_hold_no_name(client, site, app):
    """T5: neither the aborted row nor the landing child named by its id."""
    identifier = _desk(site, "Old Card", "aborted")
    child = site.landing / identifier
    child.mkdir()
    (child / ".receiving.json").write_text(json.dumps({"label": "Old Card"}), encoding="utf-8")
    response = post(client, receive_body(client, site, name="old card"))
    assert response.status_code == 202, response.text
    assert queue_result(response)["state"] == "done"
    assert_free(app)


@pytest.mark.parametrize(
    ("name", "stored"),
    [("", "Finished Folder"), ("  Spaced  ", "Spaced")],
    ids=["empty", "spaced"],
)
def test_effective_name_is_the_trimmed_name_or_the_folders_own(client, site, app, name, stored):
    """T6: an empty name takes the folder's own; spaces around a name are not stored."""
    assert site.source.name == "Finished Folder"
    response = post(client, receive_body(client, site, name=name))
    assert response.status_code == 202, response.text
    payload = queue_result(response)
    assert payload["state"] == "done", payload
    package = site.landing / payload["intake_id"]
    assert read_bag_info(package / "bag-info.txt")["Label"] == stored
    assert [event.event for event in _watch(site)] == ["intake-registered"]
    with Session(site.engine) as session:
        assert session.get(Intake, payload["intake_id"]).label == stored
    assert_free(app)


def test_folders_own_name_must_meet_the_naming_rule(client, site, app):
    """T6, arm three: the naming rule runs on the effective name."""
    site.source = site.source.rename(site.source.parent / "CON")
    body = receive_body(client, site, name="")
    held = len(records(site))
    response = post(client, body)
    assert response.status_code == 202, response.text
    assert queue_result(response) == short_refusal("name_invalid", body["folder_id"])
    assert site.source.is_dir()
    assert _landed(site) == []
    assert len(records(site)) == held
    assert_free(app)


def test_listing_does_not_check_the_name(client, site):
    """T9 (R1): inspection has no name check, so a folder named like a delivery is ready."""
    identifier = _adopt(client, other_folder(client, site) | {"name": "Finished Folder"})
    assert [event.event for event in _watch(site)] == ["intake-registered"]
    with Session(site.engine) as session:
        assert session.get(Intake, identifier).label == "Finished Folder"
    response = client.get(LIST)
    assert response.status_code == 200, response.text
    rows = {row["id"]: row for row in response.json()["folders"]}
    assert rows["Finished Folder"]["state"] == "unchecked"
    assert enrich(client, "Finished Folder")["state"] == "ready"


def test_name_taken_keeps_the_folders_settle_age(client, site, app, monkeypatch):
    """T10: the refusal is about the name, not the folder, so the folder stays ready."""
    _row(site, "20260101-holder-" + "b" * 32, "Taken Name")
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", "300")
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    monkeypatch.setattr(incoming, "_now", lambda: now)
    assert folder(client, site)["state"] == "still_being_written"
    now += dt.timedelta(seconds=300)
    assert folder(client, site)["state"] == "ready"
    _assert_name_taken(client, site, app, receive_body(client, site, name="taken name"))
    assert folder(client, site)["state"] == "ready"


def test_desk_receive_holds_its_label_in_the_form_it_is_registered_under(client, site, app):
    """T11 (FR1-1): a desk row stores its label as sent; the bag stores it stripped."""
    _desk(site, " Desk Card 9 ", "committed")
    assert _landed(site) == []
    _assert_name_taken(client, site, app, receive_body(client, site, name="desk card 9"))


def test_receive_still_copying_holds_a_line_break_as_the_space_the_bag_stores(client, site, app):
    """T12 (FR1-1): the bag writers store each line break of a label as one space."""
    child = site.landing / f"20260101-copying-{uuid.uuid4().hex}"
    child.mkdir()
    (child / ".receiving.json").write_text(json.dumps({"label": "Disk\nTen"}), encoding="utf-8")
    _assert_name_taken(client, site, app, receive_body(client, site, name="disk ten"))


def test_receive_finishing_between_the_two_reads_holds_its_name(client, site, app, monkeypatch):
    """T13 (FR1-2): bag-info is published before the marker goes, so the marker is read first."""
    child = site.landing / f"20260101-finishing-{uuid.uuid4().hex}"
    child.mkdir()
    marker = child / ".receiving.json"
    marker.write_text(json.dumps({"label": "Tape Eleven"}), encoding="utf-8")
    body = receive_body(client, site, name="tape eleven")
    real = adopt.read_bag_info
    finished = []

    def finishing(path):
        try:
            return real(path)
        finally:
            if path.parent.name == child.name and marker.exists():
                (child / "bag-info.txt").write_text("Label: Tape Eleven\n", encoding="utf-8")
                marker.unlink()
                finished.append(path)

    monkeypatch.setattr(adopt, "read_bag_info", finishing)
    _assert_name_taken(client, site, app, body)
    assert finished == [child / "bag-info.txt"]


def test_marker_that_cannot_be_decoded_holds_no_name(client, site, app):
    """T14 (FR1-3): a marker nested too deep to decode gives no label and fails no Receive."""
    child = site.landing / "deep"
    child.mkdir()
    (child / ".receiving.json").write_text("[" * 200_000, encoding="utf-8")
    _adopt(client, receive_body(client, site, name="Unrelated name"))
    assert_free(app)
