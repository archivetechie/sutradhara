"""U5-5b: the recorded file-number refusal explains the stopped hand-over."""

from __future__ import annotations

import datetime as dt
import errno
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select
from sqlalchemy.orm import Session

from sutradhara import handover_fs
from sutradhara.catalog.models import Intake, RetentionEvent
from sutradhara.catalog.session import make_engine, session_scope
from sutradhara.catalog.types import RetentionState
from tests import test_archive_report as reports
from tests import test_handover_move as moves
from tests.api.conftest import api_engine as api_engine
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_delivery_journey import TIMES, _event, _s1_now
from tests.test_archive_report import world as world
from tests.test_handover_move import catalog_template as catalog_template
from tests.test_handover_move import site as site
from tests.test_occurrence_coverage import _intake

H = "handover-share:no-server-inodes"
R = "The archive could not confirm the folder at the earlier check."
A = "Ask the archive administrator to check the latest hand-over."
DENIED = "handover-identity:EACCES"
CURRENT = (
    "The archive could not confirm the folder. Ask the archive administrator to check the share."
)


def _deny_read(monkeypatch: pytest.MonkeyPatch, target: Path) -> None:
    real = handover_fs.folder_identity

    def denied(
        path: Path, kind: str, expected_device: int, *, share_root_fd: int | None = None
    ) -> handover_fs.FolderIdentity | None:
        if path == target:
            assert kind == "cifs"
            raise PermissionError(errno.EACCES, "READ_CONTROL")
        return real(path, kind, expected_device, share_root_fd=share_root_fd)

    monkeypatch.setattr(handover_fs, "folder_identity", denied)


@pytest.mark.parametrize("case", ["list", "detail"])
def test_journey(api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    _s1_now(monkeypatch)
    reasons = (
        [H]
        if case == "list"
        else ["handover-rename:EBUSY", "handover-destination:taken", H, "unknown /private/secret"]
    )
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.retention_state = RetentionState.RELEASED
        intake.released_at = TIMES[4]
        _event(
            session, intake, action="staging_purge_held", at=TIMES[5], detail={"reasons": reasons}
        )
        _event(
            session,
            intake,
            action="staging_purge_held",
            at=TIMES[6],
            operation="purge:delivery",
            detail={"reasons": ["purge-only"]},
        )
    with TestClient(make_api_app(api_engine)) as client:
        response = client.get(
            "/api/ui/intakes?limit=200" if case == "list" else "/api/ui/intakes/delivery",
            headers=auth_headers("viewer"),
        )
    assert response.status_code == 200
    payload = response.json()
    row = (
        next(row for row in payload["intakes"] if row["intake_id"] == "delivery")
        if case == "list"
        else payload
    )
    assert row["journey_stage"] == "needs_attention"
    assert row["stage_started_at"] == TIMES[5].isoformat()
    assert row["stage_detail"] is None
    assert row["handed_over_at"] is None
    assert row["handover_path"] is None
    attention = row["attention"]
    assert attention["code"] == "handover_held"
    assert attention["holds"] == ([H] if case == "list" else [*reasons[:-1], "unknown <path>"])
    assert attention["reason"] == R
    assert attention["next_action"] == A


def _report_hold(world: reports._World, reasons: list[str], *, masked: bool = False) -> dt.datetime:
    at = world.now - dt.timedelta(hours=1)
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            intake = session.get(Intake, "d-released")
            assert intake is not None
            intake.released_at = world.now - dt.timedelta(hours=3)
            _event(session, intake, action="staging_purge_held", at=at, detail={"reasons": reasons})
            if masked:
                _event(
                    session,
                    intake,
                    action="staging_purge_held",
                    at=world.now - dt.timedelta(minutes=30),
                    operation="purge:d-released",
                    detail={"reasons": ["purge-only"]},
                )
    finally:
        engine.dispose()
    return at


def _released_lines(world: reports._World, text: str) -> list[str]:
    section = world.section("5. Deliveries held", text)
    start = section.index("Wednesday (d-released): released, waiting for hand-over")
    return section[
        start : next(
            (i for i in range(start + 1, len(section)) if not section[i].startswith("reason: ")),
            len(section),
        )
    ]


@pytest.mark.parametrize("case", ["report", "masked"])
def test_report(world: reports._World, case: str) -> None:
    masked = case == "masked"
    _report_hold(world, ["handover-rename:EACCES", H] if masked else [H], masked=masked)
    before = (world.db_path.read_bytes(), world.log_path.read_bytes())
    text = world.render()
    lines = _released_lines(world, text)
    assert (world.db_path.read_bytes(), world.log_path.read_bytes()) == before
    expected = [
        "Wednesday (d-released): released, waiting for hand-over",
        *(["reason: handover-rename:EACCES"] if masked else []),
        f"reason: {H} {R} {A}",
    ]
    assert lines == expected
    kept = [line for line in text.splitlines() if not reports.KIT_DROPS.search(line)]
    assert f"      reason: {H} {R} {A}" in kept


def test_malformed_masked_report(world: reports._World) -> None:
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            intake = session.get(Intake, "d-released")
            assert intake is not None
            intake.released_at = world.now - dt.timedelta(hours=3)
            session.add(
                RetentionEvent(
                    intake_id=intake.intake_id,
                    subject_type="intake",
                    subject_id=intake.intake_id,
                    action="staging_purge_held",
                    operation_id=f"handover:{intake.intake_id}",
                    actor="test",
                    at=world.now - dt.timedelta(hours=1),
                    detail=["bad"],
                )
            )
            _event(
                session,
                intake,
                action="staging_purge_held",
                at=world.now - dt.timedelta(minutes=30),
                operation="purge:d-released",
                detail={"reasons": ["purge-only"]},
            )
    finally:
        engine.dispose()
    before = (world.db_path.read_bytes(), world.log_path.read_bytes())
    text = world.render()
    assert (world.db_path.read_bytes(), world.log_path.read_bytes()) == before
    section = world.section("5. Deliveries held", text)
    assert not any("unavailable" in line for line in section), section
    assert _released_lines(world, text) == [
        "Wednesday (d-released): released, waiting for hand-over",
        "reason: purge-only",
    ]
    assert R not in text
    assert A not in text


def test_run(site: moves.Site, monkeypatch: pytest.MonkeyPatch) -> None:
    moves._deliver(site)
    clip = site.held / "delivery" / "data" / "clip.mov"
    original = (clip.read_bytes(), clip.stat().st_ino)
    moves._cifs(monkeypatch)
    _deny_read(monkeypatch, clip.parent)
    outputs = []
    for _ in range(2):
        result = moves._run_cli(site, monkeypatch, "handover", "run")
        outputs.append(result.output.splitlines())
        assert result.exit_code == 0, result.output
        assert moves._state(site) == RetentionState.RELEASED
        assert (clip.read_bytes(), clip.stat().st_ino) == original
        assert not moves._team_tree(site)
        assert not (site.held / "delivery" / "handed-over.json").exists()
        assert moves._events(site) == [("staging_purge_held", {"reasons": [DENIED]})]
    with Session(site.engine) as session:
        events = list(session.scalars(select(RetentionEvent)))
        assert len(events) == 1
        assert events[0].operation_id == "handover:delivery"
    assert outputs == [[f"delivery: held: {DENIED} {CURRENT}"]] * 2


@pytest.mark.parametrize("case", ["plan", "apply"])
def test_date_folders(site: moves.Site, monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    moves._cifs(monkeypatch)
    flat = moves._handed_over_flat(site, monkeypatch)
    _deny_read(monkeypatch, flat)
    before = (moves._catalogue(site), moves._team_tree(site))
    result = moves._catch_up(site, monkeypatch, *(["--apply"] if case == "apply" else []))
    lines = result.output.splitlines()
    assert result.exit_code == 1, result.output
    assert (moves._catalogue(site), moves._team_tree(site)) == before
    assert moves._state(site) == RetentionState.HANDED_OVER
    assert lines == [f"delivery: left: {DENIED} {CURRENT}", "left: 1"]


def test_resolve(site: moves.Site, monkeypatch: pytest.MonkeyPatch) -> None:
    moves._cifs(monkeypatch)
    moves._unresolved(site, monkeypatch)
    renames = moves._renames(monkeypatch)
    moves._replace_identity(monkeypatch, server_inodes=False)
    before = moves._events(site)
    result = moves._run_cli(
        site,
        monkeypatch,
        "handover",
        "resolve",
        "delivery",
        "--reason",
        "moved by hand",
        "--moved-by-team",
    )
    lines = result.output.splitlines()
    assert result.exit_code == 0, result.output
    assert moves._events(site)[:-2] == before
    assert moves._actions(site)[-2:] == ["handover_resolved", "staging_handed_over"]
    assert moves._state(site) == RetentionState.HANDED_OVER
    assert moves._receipt(site)["destination_path"] == before[0][1]["destination_path"]
    assert renames == []
    assert lines == ["delivery: resolved (moved-by-team)"]


def test_control(world: reports._World) -> None:
    at = _report_hold(world, [H])
    engine = make_engine(world.url)
    try:
        with session_scope(engine) as session:
            intake = session.get(Intake, "d-released")
            assert intake is not None
            _event(
                session,
                intake,
                action="staging_purge_held",
                at=at,
                detail={"reasons": ["other:no-server-inodes"]},
            )
        text = world.render()
        lines = _released_lines(world, text)
        assert lines == [
            "Wednesday (d-released): released, waiting for hand-over",
            "reason: other:no-server-inodes",
        ]
        assert R not in text
        assert A not in text
        with session_scope(engine) as session:
            intake = session.get(Intake, "d-released")
            assert intake is not None
            intake.released_at = at
            _event(session, intake, action="staging_purge_held", at=at, detail={"reasons": [H]})
        text = world.render()
        lines = _released_lines(world, text)
        assert lines == [
            "Wednesday (d-released): released, waiting for hand-over",
            f"reason: {H}",
        ]
        assert R not in text
        assert A not in text
    finally:
        engine.dispose()
