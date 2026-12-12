"""Exercise the hand-over's durable reservations and the files at its renaming lock."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import os
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara import handover_fs, retention, retention_journal
from sutradhara.api import delivery_journey
from sutradhara.api.app import create_app
from sutradhara.api.identity import OVERSIGHT_GROUP
from sutradhara.catalog.models import Intake, RetentionEvent
from sutradhara.catalog.types import RetentionState
from tests import test_handover_gate as gate
from tests import test_handover_move as moves
from tests.test_handover_move import catalog_template as catalog_template
from tests.test_handover_move import site as site


def _reservation(site: moves.Site, identifier: str = "delivery") -> Path:
    attempts = [
        detail
        for action, detail in moves._events(site, identifier)
        if action == "handover_attempted"
    ]
    assert len(attempts) == 1
    return Path(attempts[0]["destination_path"])


def _check_move(
    site: moves.Site, result: retention.HandoverResult, destination: Path, payload: bytes
) -> None:
    identifier = result.intake_id
    assert result.handed_over
    assert result.destination_path == str(destination)
    assert _reservation(site, identifier) == destination
    assert moves._state(site, identifier) == RetentionState.HANDED_OVER
    assert moves._actions(site, identifier).count("staging_handed_over") == 1
    assert not (site.held / identifier / "data").exists()
    assert (destination / "clip.mov").read_bytes() == payload
    receipt = moves._receipt(site, identifier)
    assert receipt["intake_id"] == identifier
    assert receipt["destination_path"] == str(destination)
    (entry,) = receipt["files"]
    assert entry["as_received_path"] == "clip.mov"
    assert entry["member_name"] == f"{identifier}/data/clip.mov"
    assert entry["size_bytes"] == len(identifier.encode())
    assert entry["sha256"] == hashlib.sha256(identifier.encode()).hexdigest()


@pytest.mark.parametrize("denied", [False, True], ids=["control", "denied"])
def test_reserved_destination(
    site: moves.Site, monkeypatch: pytest.MonkeyPatch, denied: bool
) -> None:
    day = site.team / gate.DAY
    (day / "Camera").mkdir(parents=True)
    first = day / "Camera (a-delivery)"
    second = day / "Camera (a-delivery) (b-delivery)"
    moves._deliver(site, "a-delivery", label="Camera")
    moves._deliver(site, "b-delivery", label=first.name)
    source = site.held / "a-delivery" / "data"
    real = handover_fs.rename_noreplace

    def refuse_first(src: Path, dest: Path) -> None:
        if src == source:
            raise OSError(errno.EACCES, "refused for this pass")
        real(src, dest)

    with monkeypatch.context() as patch, Session(site.engine) as session:
        if denied:
            patch.setattr(handover_fs, "rename_noreplace", refuse_first)
        a, b = moves._batch(session).results
    assert (a.intake_id, b.intake_id) == ("a-delivery", "b-delivery")
    assert _reservation(site, a.intake_id) == first
    assert _reservation(site, b.intake_id) == second
    _check_move(site, b, second, b"b-delivery")
    if denied:
        assert not a.handed_over
        assert a.destination_path is None
        assert a.reason == "handover-rename:EACCES"
        assert a.reasons == (a.reason,)
        assert moves._state(site, a.intake_id) == RetentionState.RELEASED
        assert (source / "clip.mov").read_bytes() == b"a-delivery"
        assert not (source.parent / "handed-over.json").exists()
        assert not first.exists()
        a = moves._handover(site, a.intake_id)
    _check_move(site, a, first, b"a-delivery")
    assert (second / "clip.mov").read_bytes() == b"b-delivery"


def test_catch_up_respects_reservation(site: moves.Site, monkeypatch: pytest.MonkeyPatch) -> None:
    flat = moves._handed_over_flat(site, monkeypatch)
    moves._deliver(site, "another", label="DELIVERY")
    moves._attempted(site, monkeypatch, "another")
    destination = site.team / gate.DAY / "DELIVERY"
    assert _reservation(site, "another") == destination
    before = moves._team_tree(site)
    for options in ((), ("--apply",)):
        result = moves._catch_up(site, monkeypatch, *options)
        assert result.output.splitlines() == ["delivery: left: taken", "left: 1"]
        assert result.exit_code == 1
        assert moves._team_tree(site) == before
        assert (flat / "clip.mov").read_bytes() == b"delivery"
        assert "handover_relocated" not in moves._actions(site)
    _check_move(site, moves._handover(site, "another"), destination, b"another")
    assert (flat / "clip.mov").read_bytes() == b"delivery"


def _intact_delivery(site: moves.Site) -> Path:
    moves._deliver(site)
    root = site.held / "delivery"
    data = root / "data"
    assert (data / "clip.mov").read_bytes() == b"delivery"
    manifest = f"{hashlib.sha256(b'delivery').hexdigest()}  data/clip.mov\n".encode()
    (root / "manifest-sha256.txt").write_bytes(manifest)
    with Session(site.engine) as session:
        intake = session.get(Intake, "delivery")
        assert intake is not None
        intake.manifest_digest = hashlib.sha256(manifest).hexdigest()
        session.commit()
    return data


def _journey(site: moves.Site) -> dict[str, object]:
    with Session(site.engine) as session:
        intake = session.get(Intake, "delivery")
        assert intake is not None
        return delivery_journey._journey_payload(session, intake).fields


def _check_hold(
    site: moves.Site, result: retention.HandoverResult, reason: str, files: dict[str, bytes]
) -> Path:
    assert not result.handed_over
    assert result.reason == reason
    assert result.reasons == (reason,)
    assert result.destination_path is None
    destination = _reservation(site)
    assert destination == site.team / gate.DAY / "delivery"
    assert not destination.exists()
    root = site.held / "delivery"
    data = root / "data"
    assert data.is_dir()
    assert {
        p.relative_to(data).as_posix(): p.read_bytes() for p in data.rglob("*") if p.is_file()
    } == files
    assert not (root / "handed-over.json").exists()
    assert not list(root.glob("handed-over.json.*.tmp"))
    assert moves._state(site) == RetentionState.RELEASED
    assert moves._actions(site) == ["handover_attempted", "staging_purge_held"]
    with Session(site.engine) as session:
        latest = session.scalars(
            select(RetentionEvent)
            .where(RetentionEvent.intake_id == "delivery")
            .order_by(RetentionEvent.event_id.desc())
        ).first()
        assert latest is not None
        assert latest.action == "staging_purge_held"
        assert latest.operation_id == "handover:delivery"
        assert latest.detail == {"reasons": [reason]}
    fields = _journey(site)
    assert fields["journey_stage"] == "needs_attention"
    assert fields["attention"] == {
        "code": "handover_held",
        "reason": "The hand-over has not been confirmed.",
        "next_action": "Ask the archive administrator to review the recorded reason.",
        "holds": [reason],
    }
    assert fields["handed_over_at"] is None
    assert fields["handover_path"] is None
    return destination


def _check_done(
    site: moves.Site, result: retention.HandoverResult, destination: Path, payload: bytes
) -> None:
    _check_move(site, result, destination, payload)
    fields = _journey(site)
    assert fields["journey_stage"] == "done"
    assert fields["handed_over_at"] is not None
    assert fields["handover_path"] == f"{site.team.name}/{gate.DAY}/delivery"


@pytest.mark.parametrize("case", ["missing", "extra", "size", "control", "same-size"])
def test_after_release(site: moves.Site, case: str) -> None:
    data = _intact_delivery(site)
    clip = data / "clip.mov"
    later = data / "later.mov"
    files = {"clip.mov": b"delivery"}
    if case == "missing":
        clip.unlink()
        del files["clip.mov"]
    elif case == "extra":
        later.write_bytes(b"another")
        files["later.mov"] = b"another"
    elif case == "size":
        clip.write_bytes(b"longer-edit")
        files["clip.mov"] = b"longer-edit"
    elif case == "same-size":
        clip.write_bytes(b"modified")
        files["clip.mov"] = b"modified"

    result = moves._handover(site)
    if case in {"control", "same-size"}:
        _check_done(site, result, site.team / gate.DAY / "delivery", files["clip.mov"])
        return

    differences = {
        "missing": 'Missing 1 (first "clip.mov"). Extra 0 (first none). Different size 0 (first none).',
        "extra": 'Missing 0 (first none). Extra 1 (first "later.mov"). Different size 0 (first none).',
        "size": 'Missing 0 (first none). Extra 0 (first none). Different size 1 (first "clip.mov").',
    }
    reason = "Held files differ from the catalogue. " + differences[case]
    destination = _check_hold(site, result, reason, files)
    events = moves._events(site)
    _check_hold(site, moves._handover(site), reason, files)
    assert moves._events(site) == events
    if case == "extra":
        later.unlink()
    else:
        clip.write_bytes(b"delivery")
    _check_done(site, moves._handover(site), destination, b"delivery")


def test_inventory_at_rename_lock(site: moves.Site, monkeypatch: pytest.MonkeyPatch) -> None:
    data = _intact_delivery(site)

    def change_files() -> None:
        (data / "clip.mov").unlink()
        (data / "z.mov").write_bytes(b"z")
        (data / "nested").mkdir()
        (data / "nested" / "a.mov").write_bytes(b"a")

    locks = moves._before_lock(monkeypatch, {2: change_files})
    result = moves._handover(site)
    _check_hold(
        site,
        result,
        'Held files differ from the catalogue. Missing 1 (first "clip.mov"). '
        'Extra 2 (first "nested/a.mov"). Different size 0 (first none).',
        {"z.mov": b"z", "nested/a.mov": b"a"},
    )
    assert locks == [1, 2]


def test_slow_validation_keeps_witness_window(
    site: moves.Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    _intact_delivery(site)
    now = dt.datetime.now(dt.UTC)
    monkeypatch.setattr(retention, "_utcnow", lambda: now)
    witnesses = gate._witnesses(monkeypatch)
    real = retention._HandoverMove.validate

    def slow(*args: Any, **kwargs: Any) -> Any:
        nonlocal now
        checked = real(*args, **kwargs)
        now += retention.WITNESS_MAX_AGE + dt.timedelta(seconds=1)
        return checked

    monkeypatch.setattr(retention._HandoverMove, "validate", slow)
    with Session(site.engine) as session:
        (result,) = moves._batch(session).results
    assert result.handed_over, (result, witnesses)
    assert len(witnesses) == 1
    assert moves._actions(site) == ["handover_attempted", "staging_handed_over"]
    _check_done(site, result, site.team / gate.DAY / "delivery", b"delivery")


def _fail_scan(patch: pytest.MonkeyPatch, directory: Path, number: int) -> None:
    directory.mkdir()
    real = os.scandir

    def scan(path: Any = ".") -> Any:
        if path == directory:
            raise OSError(number, os.strerror(number), str(directory))
        return real(path)

    patch.setattr(os, "scandir", scan)


def test_unreadable_byte_name_reaches_list_and_journal(
    site: moves.Site, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    data = _intact_delivery(site)
    with monkeypatch.context() as patch:
        _fail_scan(patch, data / os.fsdecode(b"bad-\xff"), errno.EACCES)
        result = moves._handover(site)

    with Session(site.engine) as session:
        hold = session.scalars(
            select(RetentionEvent).where(RetentionEvent.action == "staging_purge_held")
        ).one()
        hold_id = hold.event_id
        assert hold.detail is not None
        (reason,) = hold.detail["reasons"]
    assert reason.isascii()
    assert reason == r'Cannot check the held files. Could not inspect "bad-\udcff" (EACCES).'
    destination = _check_hold(site, result, reason, {"clip.mov": b"delivery"})
    with TestClient(create_app(site.engine, ensure_schema=False)) as client:
        response = client.get("/api/ui/intakes", headers={"X-Authentik-Groups": OVERSIGHT_GROUP})
    assert response.status_code == 200
    (row,) = response.json()["intakes"]
    assert row["attention"]["holds"] == [reason]

    # A successful retry puts a real completion after the hold in the hash chain.
    _check_done(site, moves._handover(site), destination, b"delivery")
    journal = tmp_path / "journal"
    replica = retention_journal.LocalAppendOnlyDestination(tmp_path / "replica")
    exported = retention_journal.export_journal(
        site.engine, journal_dir=journal, destination=replica
    )
    assert exported.state.retention_event_cursor > hold_id
    checked = retention_journal.check_journal(site.engine, journal_dir=journal, destination=replica)
    assert not checked.issues
    assert checked.state == exported.state


def test_unreadable_error_token_does_not_end_batch(
    site: moves.Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    data = _intact_delivery(site)
    moves._deliver(site, "second")
    with monkeypatch.context() as patch, Session(site.engine) as session:
        _fail_scan(patch, data / "copy (os error 5)", errno.EACCES)
        batch = moves._batch(session)
    assert batch.share_fault is None
    first, second = batch.results
    assert (first.intake_id, second.intake_id) == ("delivery", "second")
    reason = 'Cannot check the held files. Could not inspect "copy (os error 5)" (EACCES).'
    _check_hold(site, first, reason, {"clip.mov": b"delivery"})
    _check_move(site, second, site.team / gate.DAY / "second", b"second")


def test_walk_eio_ends_batch(site: moves.Site, monkeypatch: pytest.MonkeyPatch) -> None:
    data = _intact_delivery(site)
    moves._deliver(site, "second")
    _fail_scan(monkeypatch, data / "folder", errno.EIO)
    with Session(site.engine) as session:
        batch = moves._batch(session)
    assert batch.share_fault == "delivery"
    assert batch.results == ()
    assert moves._actions(site) == ["handover_attempted"]
    assert moves._actions(site, "second") == []
    assert moves._handover(site).reason == "share-transient"
