"""HTTP proofs of catalogue journey evidence, precedence, and disclosure boundaries."""

from __future__ import annotations

import contextlib
import datetime as dt
import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from sutradhara.api.store import DEVICE_RECEIVE_ENDPOINT, IdempotencyRecord
from sutradhara.catalog.models import Intake, RetentionEvent
from sutradhara.catalog.session import locator_key, session_scope
from sutradhara.catalog.types import BackendKind
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_activity_route import _insert_intake
from tests.test_intake_adopt import _tree
from tests.test_occurrence_coverage import _copy, _intake, _item, _member, _receipt
from tests.test_retention import _add_pool

BASE = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
TIMES = [BASE + dt.timedelta(hours=i) for i in range(8)]
JOURNEY_KEYS = {
    "journey_stage",
    "stage_started_at",
    "stage_due_at",
    "copy_index",
    "copy_count",
    "stage_detail",
    "tape_written_at",
    "tape_checked_at",
    "tape_media_ids",
    "handed_over_at",
    "handover_path",
    "source_label",
    "source_paths",
    "attention",
    "history",
}


TEXT = {
    "check_failed": (
        "This delivery failed its intake checks. No files were registered from this attempt.",
        "Ask the archive administrator to review the failure before receiving it again.",
    ),
    "held_for_review": (
        "A bundle member of this delivery is marked for review.",
        "Ask the archive administrator to review it.",
    ),
    "handover_unresolved": (
        "The move of the team's copy into the team's folder could not be confirmed.",
        "Ask the archive administrator to investigate the hand-over.",
    ),
    "taken": (
        "The last hand-over attempt found a destination name in use.",
        "Ask the archive administrator to check the destination before anything is moved.",
    ),
    "unsafe-name": (
        "The last hand-over attempt could not choose a safe folder name from the delivery's label or number.",
        "Ask the archive administrator.",
    ),
    "EBUSY": (
        "Folder in use on the share; will retry.",
        "Nothing to do now: the next hand-over pass tries again. If it stays held, close any file or window open inside the folder.",
    ),
    "EACCES": (
        "The file server refused the move: usually a file or window open inside the folder, otherwise a rights problem; will retry.",
        "Close any file or window open inside the folder. If it stays held, ask the archive administrator to check the rights.",
    ),
    "other": (
        "The hand-over has not been confirmed.",
        "Ask the archive administrator to review the recorded reason.",
    ),
}


def _event(
    session: Any,
    intake: Intake,
    *,
    action: str = "staging_handed_over",
    at: dt.datetime = TIMES[5],
    operation: str | None = None,
    detail: dict[str, Any] | None = None,
) -> RetentionEvent:
    row = RetentionEvent(
        intake_id=intake.intake_id,
        subject_type="intake",
        subject_id=intake.intake_id,
        action=action,
        operation_id=operation or f"handover:{intake.intake_id}",
        actor="test",
        at=at,
        detail=detail,
    )
    session.add(row)
    session.flush()
    return row


def _tape_copy(session: Any, member: Any, pool: Any, tape_id: str | None = "tape-a") -> Any:
    copy = _copy(session, member, pool)
    copy.first_observed_at = TIMES[2]
    if tape_id is not None:
        copy.native_locator = {**copy.native_locator, "tape_uuid": tape_id}
        copy.native_locator_key = locator_key(copy.native_locator)
    session.flush()
    return copy


def _both(client: TestClient, intake_id: str, *, observe: bool = False) -> dict[str, Any]:
    listing = client.get("/api/ui/intakes?limit=200", headers=auth_headers("viewer"))
    detail = client.get(f"/api/ui/intakes/{intake_id}", headers=auth_headers("viewer"))
    assert listing.status_code == detail.status_code == 200
    row = next(row for row in listing.json()["intakes"] if row["intake_id"] == intake_id)
    if observe:
        for route, payload in (("list", row), ("detail", detail.json())):
            print(
                "DELIV_S1_ROUTE",
                json.dumps(
                    {
                        "intake": intake_id,
                        "route": route,
                        "stage": payload["journey_stage"],
                        "attention": payload["attention"],
                        "started": payload.get("stage_started_at"),
                        "copy_index": payload.get("copy_index"),
                        "copy_count": payload.get("copy_count"),
                    },
                    sort_keys=True,
                ),
            )
    assert {key: row[key] for key in JOURNEY_KEYS} == {
        key: detail.json()[key] for key in JOURNEY_KEYS
    }
    return row


def _catalogue_snapshot(engine: Engine) -> tuple[str, ...]:
    """Keep every catalogue row value, including tables outside the intake projection."""
    with contextlib.closing(sqlite3.connect(engine.url.database)) as connection:
        return tuple(connection.iterdump())


def _receive_events(payload: dict[str, Any]) -> list[str]:
    """Retain missing and duplicate starts instead of inventing a display time."""
    return [event["at"] for event in payload["history"] if event["kind"] == "copy_in_started"]


@pytest.mark.parametrize(
    ("kind", "stored", "grpc"),
    [
        ("share", TIMES[1], None),
        ("card", TIMES[1], None),
        ("quarantined", TIMES[1], None),
        ("unequal-mac", TIMES[1], BASE),
        ("equal-mac", BASE, BASE),
        ("empty-mac", None, BASE),
        ("sentinel-only", None, None),
        ("neither", None, None),
        ("empty-quarantined", None, None),
    ],
)
def test_s3_catalogue_receive_start_sources(api_engine, tmp_path, monkeypatch, kind, stored, grpc):
    """Both catalogue routes project one stored start; gRPC always wins for Mac rows."""
    # The midnight-UTC sentinel must be valid on the ID's 1 December day.
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    identifier = "20261201-ada-s3"
    root = tmp_path / "landing"
    child = root / identifier
    child.mkdir(parents=True)
    if kind in {"sentinel-only", "empty-quarantined"}:
        (child / "intake.json").write_text(
            json.dumps({"intake_id": identifier, "created_at": BASE.isoformat()})
        )
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(root))
    with session_scope(api_engine) as session:
        session.add(
            Intake(
                intake_id=identifier,
                operator="ada",
                source_kind="card" if kind == "card" or grpc is not None else "share",
                artifactclass="s-masters",
                status="quarantined" if "quarantined" in kind else "registered",
                quarantined_at=TIMES[2] if "quarantined" in kind else None,
                registered_at=None if "quarantined" in kind else TIMES[2],
                receive_started_at=stored,
            )
        )
    if grpc is not None:
        _insert_intake(api_engine, root, intake_id=identifier, created_at=grpc)
    app = make_api_app(api_engine)
    app.state.activity_now = TIMES[3]
    with TestClient(app, headers=auth_headers("viewer")) as client:
        before = _catalogue_snapshot(api_engine), _tree(root)
        listing = client.get("/api/ui/intakes").json()["intakes"]
        detail = client.get(f"/api/ui/intakes/{identifier}").json()
        activity = client.get("/api/activity").json()["intakes"]
        after = _catalogue_snapshot(api_engine), _tree(root)
    starts = {
        "list": _receive_events(next(row for row in listing if row["intake_id"] == identifier)),
        "detail": _receive_events(detail),
    }
    actual = {
        route: [dt.datetime.fromisoformat(at) for at in events] for route, events in starts.items()
    }
    chosen = grpc if grpc is not None else stored
    expected = [chosen] if chosen is not None else []
    print("DELIV_S3_TB", kind, actual, "expected", expected)
    assert before == after, "catalogue/activity GETs changed stored rows or the delivery tree"
    if grpc is not None:
        row = next(row for row in activity if row["intakeId"] == identifier)
        assert dt.datetime.fromisoformat(row["startedAt"]) == grpc
    assert actual == {"list": expected, "detail": expected}


@pytest.mark.parametrize(
    ("case", "stage", "code", "cover", "clean"),
    [
        ("plain", None, None, False, False),
        ("waiting", "waiting_to_batch", None, False, False),
        ("written", "on_tape", None, True, False),
        ("checked", "tape_checked", None, True, True),
        ("released", "on_tape", None, True, False),
        ("released-held", "needs_attention", "handover_held", True, False),
        ("held-EBUSY", "handing_over", None, True, False),
        ("held-EACCES", "handing_over", None, True, False),
        ("held-unsafe-name", "needs_attention", "handover_held", True, False),
        ("held-other", "needs_attention", "handover_held", True, False),
        ("hold-equal", "on_tape", None, True, False),
        ("hold-purge", "on_tape", None, True, False),
        ("hold-null-release", "on_tape", None, True, False),
        ("review", "needs_attention", "held_for_review", True, True),
        ("unresolved", "needs_attention", "handover_unresolved", True, True),
        ("done", "done", None, True, True),
        ("abandoned", None, None, True, True),
        ("tombstoned", None, None, True, True),
        ("purged", None, None, True, True),
        ("quarantine", "needs_attention", "check_failed", False, False),
        ("quarantine-obligated", "needs_attention", "check_failed", False, False),
        ("receiving", None, None, False, False),
        ("verifying", None, None, False, False),
    ],
)
def test_stage_table(
    api_engine: Engine, case: str, stage: str | None, code: str | None, cover: bool, clean: bool
) -> None:
    """Every stage-table row is evaluated through both production routes."""
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session, case)
        intake.registered_at = TIMES[1]
        intake.created_at = BASE
        intake.updated_at = TIMES[7]  # Never a milestone source.
        if case in {"plain", "quarantine"}:
            intake.handover_team_root = None
        if case.startswith("quarantine"):
            intake.status = "quarantined"
            intake.registered_at = None
            intake.quarantined_at = TIMES[1]
            # Quarantine must beat even handed_over when there is an obligation.
            if case == "quarantine-obligated":
                intake.retention_state = "handed_over"
        elif case in {"receiving", "verifying"}:
            intake.status = case
            intake.registered_at = None
        if cover or case == "waiting":
            pool = _add_pool(
                session, artifactclass="original", pool_id="tape", kind=BackendKind.REM_TAPE
            )
            item = _item(session, intake, "clip.mov")
        if cover:
            member = _member(session, item)
            member.added_at = TIMES[2]
            copy = _tape_copy(session, member, pool)
            if clean:
                _receipt(session, copy, TIMES[3])
            if case in {"review", "unresolved", "done", "abandoned", "tombstoned", "purged"}:
                _member(session, item, status="held", quarantine=True)
        if case == "released" or case.startswith(("released-", "held-", "hold-")):
            intake.retention_state = "released"
            intake.released_at = None if case == "hold-null-release" else TIMES[4]
            if case != "released":
                _event(
                    session,
                    intake,
                    action="staging_purge_held",
                    at=TIMES[4] if case == "hold-equal" else TIMES[5],
                    operation=f"purge:{case}" if case == "hold-purge" else None,
                    detail={"reasons": ["handover-destination:unsafe-name"]},
                )
            if case == "released-held" or case.startswith("held-"):
                reason = (
                    "handover-destination:taken"
                    if case == "released-held"
                    else (
                        "handover-destination:unsafe-name"
                        if case == "held-unsafe-name"
                        else "unknown /secret/path"
                    )
                )
                if case in {"held-EBUSY", "held-EACCES"}:
                    reason = f"handover-rename:{case.removeprefix('held-')}"
                # The higher event id wins this tie. A newer purge hold cannot win.
                _event(
                    session,
                    intake,
                    action="staging_purge_held",
                    at=TIMES[5],
                    detail={"reasons": [reason]},
                )
                _event(
                    session,
                    intake,
                    action="staging_purge_held",
                    at=TIMES[6],
                    operation=f"purge:{case}",
                    detail={"reasons": ["purge-only"]},
                )
        if case in {"abandoned", "tombstoned", "purged"}:
            intake.retention_state = case
            if case == "tombstoned":
                intake.staging_tombstoned_at = TIMES[4]
                intake.staging_tombstone_path = "/private/tombstone"
            elif case == "purged":
                intake.staging_deleted_at = TIMES[4]
        if case == "unresolved":
            intake.retention_state = "handover_unresolved"
        if case == "done":
            intake.retention_state = "handed_over"
            _event(
                session, intake, detail={"destination_path": "/team/Delivery", "outcome": "moved"}
            )
    row = _both(TestClient(app), case)
    assert row["journey_stage"] == stage
    expected_attention = None
    if code:
        text_key = code
        holds = []
        if code == "handover_held":
            text_key = (
                "taken"
                if case == "released-held"
                else "unsafe-name"
                if case == "held-unsafe-name"
                else "other"
            )
            holds = (
                [f"handover-destination:{text_key}"] if text_key != "other" else ["unknown <path>"]
            )
            if case in {"held-EBUSY", "held-EACCES"}:
                text_key = case.removeprefix("held-")
                holds = [f"handover-rename:{text_key}"]
        reason, next_action = TEXT[text_key]
        expected_attention = {
            "code": code,
            "reason": reason,
            "next_action": next_action,
            "holds": holds,
        }
    assert row["attention"] == expected_attention
    if case in {"held-EBUSY", "held-EACCES"}:
        reason, next_action = TEXT[case.removeprefix("held-")]
        assert row["stage_detail"] == {
            "reason": reason,
            "next_action": next_action,
            "tape_safe": False,
        }
        assert row["stage_started_at"] == TIMES[5].isoformat()
    else:
        assert row["stage_detail"] is None
    assert row["stage_due_at"] is None
    assert row["copy_index"] is row["copy_count"] is None
    assert row["tape_written_at"] == (TIMES[2].isoformat() if cover else None)
    assert row["tape_checked_at"] == (TIMES[3].isoformat() if clean else None)
    assert row["tape_media_ids"] == (["tape-a"] if cover else [])
    history = []
    if case.startswith("quarantine"):
        history.append({"kind": "check_failed", "at": TIMES[1].isoformat()})
    elif case not in {"receiving", "verifying"}:
        history.append({"kind": "checked", "at": TIMES[1].isoformat()})
    if cover:
        history.append({"kind": "batched", "at": TIMES[2].isoformat()})
        history.append({"kind": "tape_written", "at": TIMES[2].isoformat()})
    if clean:
        history.append({"kind": "tape_checked", "at": TIMES[3].isoformat()})
    if case == "done":
        history.append({"kind": "handed_over", "at": TIMES[5].isoformat()})
    assert row["history"] == history
    assert row["handed_over_at"] == (TIMES[5].isoformat() if case == "done" else None)
    assert row["handover_path"] == ("team/Delivery" if case == "done" else None)
    assert row["source_label"] is None
    assert row["source_paths"] == []


@pytest.mark.parametrize("outcome", ["moved", "recovered", "moved-by-team"])
def test_completion_paths(api_engine: Engine, outcome: str) -> None:
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session, outcome)
        intake.retention_state = "handed_over"
        intake.handover_team_root = "/private/share/Team"
        _event(
            session,
            intake,
            detail={"destination_path": "/private/share/Team/Delivery/nested", "outcome": outcome},
        )
    row = _both(TestClient(app), outcome)
    assert row["handover_path"] == "Team/Delivery/nested"
    assert row["handed_over_at"] == TIMES[5].isoformat()


@pytest.mark.parametrize(
    ("root", "destination"),
    [
        ("/team", "/team/../secret"),
        ("/", "/delivery"),
        ("/team", "/team-other/delivery"),
        ("/team", "/elsewhere/delivery"),
        ("/team", None),
        ("/team", 7),
        ("relative", "relative/delivery"),
        ("/team", "/team/delivery\\secret"),
    ],
)
def test_invalid_completion_paths(api_engine: Engine, root: str, destination: Any) -> None:
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.handover_team_root = root
        _event(session, intake, detail={"destination_path": destination})
    row = _both(TestClient(app), "delivery")
    assert row["handover_path"] is None
    assert row["handed_over_at"] == TIMES[5].isoformat()


def _intent(
    session: Any,
    intake_id: str,
    label: str | None,
    *,
    at: dt.datetime = BASE,
    endpoint: str = DEVICE_RECEIVE_ENDPOINT,
) -> None:
    session.add(
        IdempotencyRecord(
            operator_username="other",
            endpoint=endpoint,
            idempotency_key=f"{intake_id}-{len(session.new)}-{session.query(IdempotencyRecord).count()}",
            request_hash="0" * 64,
            status="committed",
            intake_id=intake_id,
            card_label=label,
            created_at=at,
        )
    )
    session.flush()


@pytest.mark.parametrize(
    ("case", "label", "source_ref", "expected_label", "expected_paths"),
    [
        ("absolute", "/private/card", "/private/card/DCIM", None, None),
        ("backslash", "card\\label", "safe/nested", None, ["safe/nested"]),
        ("nested", "Camera A", "safe/nested", "Camera A", ["safe/nested"]),
        ("whole", "Camera A", None, "Camera A", []),
        ("empty", "Camera A", "", "Camera A", []),
        ("no-agent", None, None, None, []),
        ("share", None, None, "delivery-folder", []),
        ("noncanonical", "Camera A", "safe/../nested", "Camera A", None),
    ],
)
def test_disclosure_and_sources(
    api_engine: Engine,
    tmp_path: Path,
    case: str,
    label: str | None,
    source_ref: str | None,
    expected_label: str | None,
    expected_paths: list[str] | None,
) -> None:
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session, case)
        intake.handover_team_root = str(tmp_path / "Team")
        intake.retention_state = "handed_over"
        intake.registered_at = TIMES[1]
        _event(
            session,
            intake,
            detail={"destination_path": str(tmp_path / "Team" / "Delivery"), "outcome": "moved"},
        )
        if case == "share":
            intake.source_kind = "share"
            intake.source_ref = str(tmp_path / "delivery-folder")
        if case not in {"no-agent", "share"}:
            _intent(session, case, "old label", at=BASE - dt.timedelta(hours=1))
            _intent(session, case, "tie loser")
            _intent(session, case, label)
            _intent(session, case, "wrong endpoint", at=TIMES[1], endpoint="POST /other")
    if case not in {"no-agent", "share"}:
        _insert_intake(api_engine, tmp_path, intake_id=case, created_at=BASE, source_ref=source_ref)
    client = TestClient(app)
    listing = client.get("/api/ui/intakes", headers=auth_headers("viewer"))
    detail = client.get(f"/api/ui/intakes/{case}", headers=auth_headers("viewer"))
    assert str(tmp_path) not in json.dumps([listing.json(), detail.json()])
    row = _both(client, case)
    assert row["source_label"] == expected_label
    assert row["source_paths"] == expected_paths
    assert row["handover_path"] == "Team/Delivery"
    assert row["history"] == (
        [{"kind": "copy_in_started", "at": BASE.isoformat()}]
        if case not in {"no-agent", "share"}
        else []
    ) + [
        {"kind": "checked", "at": TIMES[1].isoformat()},
        {"kind": "handed_over", "at": TIMES[5].isoformat()},
    ]


def test_media_ids_partial_cover_and_malformed_copies(api_engine: Engine) -> None:
    """Only safe Remanence identities count; media problems cannot change coverage clocks."""
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        pools = [
            _add_pool(session, artifactclass="original", pool_id=name, kind=kind)
            for name, kind in [
                ("rem", BackendKind.REM_TAPE),
                ("memory", BackendKind.MEMORY),
                ("d2", BackendKind.D2_TAPE),
            ]
        ]
        item = _item(session, intake, "covered.mov")
        _item(session, intake, "uncovered.mov")
        for i, pool in enumerate(pools):
            copy = _tape_copy(
                session, _member(session, item), pool, tape_id="z-tape" if i == 0 else "not-rem"
            )
            if i == 2:
                copy.native_locator = {**copy.native_locator, "volume_uuid": "d2-volume"}
                copy.native_locator_key = locator_key(copy.native_locator)
            _receipt(session, copy, TIMES[3])
        for media_id in ["a:tape.1", "z-tape"]:
            copy = _tape_copy(session, _member(session, item), pools[0], media_id)
            _receipt(session, copy, TIMES[3])
    client = TestClient(app)
    before = _both(client, "delivery")
    assert before["tape_media_ids"] == ["a:tape.1", "z-tape"]
    assert before["tape_written_at"] is before["tape_checked_at"] is None
    with session_scope(api_engine) as session:
        intake = session.get(Intake, "delivery")
        item = intake.items[0]
        for media_id in [None, "/private/tape", "x" * 129]:
            copy = _tape_copy(
                session, _member(session, item), session.get(type(pools[0]), "rem"), media_id
            )
            _receipt(session, copy, TIMES[3])
    after = _both(client, "delivery")
    assert after["tape_media_ids"] == ["a:tape.1", "z-tape"]
    assert after["tape_written_at"] == before["tape_written_at"]
    assert after["tape_checked_at"] == before["tape_checked_at"]


def test_page_batches_preserve_delivery_evidence(api_engine: Engine) -> None:
    """The page's aggregate queries cannot mix evidence between deliveries."""
    from sqlalchemy import event

    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        pool = _add_pool(
            session, artifactclass="original", pool_id="tape", kind=BackendKind.REM_TAPE
        )
        for index in range(50):
            intake = _intake(session, f"batch-{index:02}")
            intake.created_at = BASE + dt.timedelta(minutes=index)
            intake.registered_at = TIMES[1]
            item = _item(session, intake, "shared-name.mov")
            # Same hash and received name: only the delivery-qualified member covers.
            if index % 2 == 0:
                copy = _tape_copy(session, _member(session, item), pool, f"tape-{index:02}")
                _receipt(session, copy, TIMES[3])
    statements: list[str] = []

    def count(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        statements.append(statement)

    counts = []
    event.listen(api_engine, "before_cursor_execute", count)
    try:
        client = TestClient(app)
        for limit in (10, 50):
            statements.clear()
            response = client.get(f"/api/ui/intakes?limit={limit}", headers=auth_headers("viewer"))
            assert response.status_code == 200
            counts.append(len(statements))
            rows = response.json()["intakes"]
            assert len(rows) == limit
            for row in rows:
                index = int(row["intake_id"].split("-")[1])
                covered = index % 2 == 0
                assert row["journey_stage"] == ("tape_checked" if covered else "waiting_to_batch")
                assert row["tape_media_ids"] == ([f"tape-{index:02}"] if covered else [])
                assert row["tape_written_at"] == (TIMES[2].isoformat() if covered else None)
                assert row["tape_checked_at"] == (TIMES[3].isoformat() if covered else None)
    finally:
        event.remove(api_engine, "before_cursor_execute", count)
    # A page may need an extra ORM select-in chunk, but not a query per delivery.
    assert abs(counts[1] - counts[0]) <= 2, counts


def test_history_ties_follow_contract_kind_order(api_engine: Engine, tmp_path: Path) -> None:
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.registered_at = BASE
        intake.quarantined_at = BASE
        intake.retention_state = "handed_over"
        pool = _add_pool(
            session, artifactclass="original", pool_id="tape", kind=BackendKind.REM_TAPE
        )
        member = _member(session, _item(session, intake, "clip.mov"))
        member.added_at = BASE
        copy = _tape_copy(session, member, pool)
        copy.first_observed_at = BASE
        _receipt(session, copy, BASE)
        _event(session, intake, at=BASE, detail={"destination_path": "/team/Delivery"})
    _insert_intake(api_engine, tmp_path, intake_id="delivery", source_ref=None, created_at=BASE)
    row = _both(TestClient(app), "delivery")
    assert row["history"] == [
        {"kind": kind, "at": BASE.isoformat()}
        for kind in (
            "copy_in_started",
            "check_failed",
            "checked",
            "batched",
            "tape_written",
            "tape_checked",
            "handed_over",
        )
    ]


@pytest.mark.parametrize("relocations", [1, 2])
def test_relocation_is_the_current_handover_path(api_engine: Engine, relocations: int) -> None:
    """T8: the console shows where the delivery is now; the hand-over's time does not move."""
    app = make_api_app(api_engine)
    flat = "/private/share/Team/Delivery"
    dated = "/private/share/Team/2026-Dec-01/Delivery"
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.retention_state = "handed_over"
        intake.handover_team_root = "/private/share/Team"
        _event(session, intake, detail={"destination_path": flat, "outcome": "moved"})
        # Recorded newest first, so that insertion order alone cannot pick the answer.
        if relocations == 2:
            _event(
                session,
                intake,
                action="handover_relocated",
                at=TIMES[7],
                operation="handover-relocate:delivery:second",
                detail={"source_path": dated, "destination_path": dated + " (again)"},
            )
        _event(
            session,
            intake,
            action="handover_relocated",
            at=TIMES[6],
            operation="handover-relocate:delivery:first",
            detail={"source_path": flat, "destination_path": dated},
        )
    row = _both(TestClient(app), "delivery")
    expected = "Team/2026-Dec-01/Delivery" + (" (again)" if relocations == 2 else "")
    assert row["handover_path"] == expected
    assert row["handed_over_at"] == TIMES[5].isoformat()
    assert row["journey_stage"] == "done"
    assert [item["kind"] for item in row["history"]].count("handed_over") == 1


def test_relocation_without_a_completion_shows_no_path(api_engine: Engine) -> None:
    """A relocation alone is no hand-over: the path follows the completion's existence."""
    app = make_api_app(api_engine)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.handover_team_root = "/private/share/Team"
        _event(
            session,
            intake,
            action="handover_relocated",
            operation="handover-relocate:delivery:first",
            detail={
                "source_path": "/private/share/Team/Delivery",
                "destination_path": "/private/share/Team/2026-Dec-01/Delivery",
            },
        )
    row = _both(TestClient(app), "delivery")
    assert row["handover_path"] is None
    assert row["handed_over_at"] is None


def _s1_now(monkeypatch: pytest.MonkeyPatch, at: dt.datetime = TIMES[7]) -> None:
    """Use one fixed snapshot clock without requiring the new module on the base."""
    from sutradhara import retention
    from sutradhara.api import delivery_journey

    monkeypatch.setattr(retention, "_utcnow", lambda: at)
    monkeypatch.setattr(delivery_journey, "_utcnow", lambda: at, raising=False)


def _s1_bundle(
    session: Any,
    item: Any,
    pools: list[Any],
    *,
    status: str = "sealed",
    identifier: str | None = None,
    opened_at: dt.datetime = BASE,
    added_at: dt.datetime = TIMES[1],
) -> Any:
    """Freeze real pool representations; never use the incidental seeded basis."""
    from sutradhara.catalog.models import Bundle, BundleMember
    from sutradhara.occurrence import obligated_member_name
    from tests.bundle_group_helpers import bundle_kwargs

    identifier = identifier or f"s1-bundle-{item.id}-{session.query(Bundle).count()}"
    basis = [{"pool": pool.id, "representation": pool.representation} for pool in pools]
    bundle = Bundle(
        id=identifier,
        **bundle_kwargs(basis=basis),
        status=status,
        opened_at=opened_at,
        sealed_at=TIMES[2] if status == "sealed" else None,
        flushed_at=TIMES[2] if status == "flushing" else None,
        held_at=TIMES[2] if status == "held" else None,
    )
    member = BundleMember(
        bundle_id=identifier,
        logical_asset_hash=item.logical_asset_hash,
        artifactclass=item.artifactclass,
        member_path=obligated_member_name(
            item.intake_id, item.item_metadata.get("stored_member_path", item.as_received_path)
        ),
        size_bytes=item.size_bytes,
        file_sha256=item.logical_asset_hash,
        added_at=added_at,
    )
    session.add(bundle)
    session.flush()
    session.add(member)
    session.flush()
    return member


def _s1_job(
    session: Any,
    bundle: Any,
    *,
    repair: bool = False,
    status: str = "running",
    started_at: dt.datetime = TIMES[1],
    finished_at: dt.datetime | None = None,
    by_params: bool = False,
) -> Any:
    from sutradhara.jobs.models import Job

    job = Job(
        kind="bundle-repair" if repair else "bundle-sweep",
        status=status,
        attempts=1,
        params={"bundle_id": bundle.id} if repair and by_params else {},
        recon_target_key=bundle.id if repair and not by_params else None,
        recon_domain="bundle_copy" if repair and not by_params else None,
        started_at=started_at,
        finished_at=finished_at,
    )
    session.add(job)
    session.flush()
    if not repair and status == "running":
        bundle.claimed_by = "test-host:42"
        bundle.claim_job_id = job.id
        bundle.claim_job_attempt = job.attempts
        session.flush()
    return job


def _s1_issue(
    session: Any,
    monkeypatch: pytest.MonkeyPatch,
    member: Any,
    pool: Any,
    *,
    at: dt.datetime = TIMES[3],
    job: Any = None,
    job_attempt: int | None = None,
) -> Any:
    """Use the real immutable writer with its clock pinned before insertion."""
    import hashlib
    from types import SimpleNamespace

    from sutradhara import bundle_copy_ledger

    class Clock:
        @staticmethod
        def now(_zone: Any) -> dt.datetime:
            return at

    with monkeypatch.context() as clock:
        clock.setattr(bundle_copy_ledger, "dt", SimpleNamespace(datetime=Clock, UTC=dt.UTC))
        return bundle_copy_ledger.record_attempt(
            session,
            bundle_id=member.bundle_id,
            pool_id=pool.id,
            backend_id=pool.backend_id,
            generation=0,
            object_name=f"{member.bundle_id}-{pool.id}",
            digest=hashlib.sha256(member.bundle_id.encode()).digest(),
            size_bytes=member.size_bytes,
            member_layout={
                "members": [{"member_path": member.member_path, "size_bytes": member.size_bytes}],
                "blob_roots": [],
            },
            job_id=job.id if job is not None else None,
            job_attempt=(job.attempts if job_attempt is None else job_attempt)
            if job is not None
            else None,
            issued_by="test-host:42",
        )


def _s1_resolution(
    session: Any,
    monkeypatch: pytest.MonkeyPatch,
    issue: Any,
    *,
    at: dt.datetime,
    outcome: str = "landed",
    copy: Any = None,
    learned_by: str = "write-response",
) -> Any:
    from types import SimpleNamespace

    from sutradhara import bundle_copy_ledger

    class Clock:
        @staticmethod
        def now(_zone: Any) -> dt.datetime:
            return at

    with monkeypatch.context() as clock:
        clock.setattr(bundle_copy_ledger, "dt", SimpleNamespace(datetime=Clock, UTC=dt.UTC))
        return bundle_copy_ledger.record_resolution(
            session,
            attempt_id=issue.id,
            outcome=outcome,
            learned_by=learned_by,
            copy_id=copy.id if copy is not None else None,
            observed_hash=b"x" * 32 if outcome == "conflict" else None,
            job_id=issue.job_id,
            job_attempt=issue.job_attempt,
            resolved_by="test-host:42",
        )


def _s1_ambiguous(api_engine: Engine, monkeypatch: pytest.MonkeyPatch, *, repair: bool) -> str:
    from sqlalchemy import select

    from sutradhara.catalog.models import ArtifactClassPool, Bundle

    _s1_now(monkeypatch)
    identifier = "ambiguous-repair" if repair else "ambiguous-flush"
    with session_scope(api_engine) as session:
        intake = _intake(session, identifier)
        intake.registered_at = BASE
        item = _item(session, intake, "ambiguous.mov")
        pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
        member = _s1_bundle(session, item, pools, status="sealed" if repair else "flushing")
        bundle = session.get(Bundle, member.bundle_id)
        job = _s1_job(session, bundle, repair=repair)
        for pool, at in zip(pools, (TIMES[3], TIMES[4]), strict=True):
            _s1_issue(session, monkeypatch, member, pool, at=at, job=job)
        if not repair:
            membership = session.scalar(
                select(ArtifactClassPool).where(
                    ArtifactClassPool.artifactclass == "original", ArtifactClassPool.pool_id == "b"
                )
            )
            membership.active = False
    return identifier


def test_ambiguous_flush_journey(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    """A hidden second frozen target still prevents current-write attribution."""
    identifier = _s1_ambiguous(api_engine, monkeypatch, repair=False)
    row = _both(TestClient(make_api_app(api_engine)), identifier, observe=True)
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] is None
    assert row["copy_index"] is None
    assert row["copy_count"] is None


def test_ambiguous_repair_journey(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    """Two unresolved repair issues show work without inventing a pool witness."""
    identifier = _s1_ambiguous(api_engine, monkeypatch, repair=True)
    row = _both(TestClient(make_api_app(api_engine)), identifier, observe=True)
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] is None
    assert row["copy_index"] is None
    assert row["copy_count"] is None


def test_missing_condition_after_deadline_journey(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A non-preview obligation remains a release hold after the preview exemption."""
    from sutradhara import retention
    from sutradhara.jobs.reconcilers.derivation import make_target_key
    from sutradhara.occurrence import preview_deadline
    from tests.test_retention import _add_condition

    now = BASE + dt.timedelta(days=2)
    _s1_now(monkeypatch, now)
    with session_scope(api_engine) as session:
        intake = _intake(session, "missing-index")
        intake.artifactclass = "s-masters"
        intake.requested_profile = "hd-review"
        intake.registered_at = BASE
        item = _item(session, intake, "missing.mov", artifactclass="s-masters", size=2_000_000)
        pool = _add_pool(session, artifactclass="s-masters", pool_id="a")
        member = _s1_bundle(session, item, [pool])
        issue = _s1_issue(session, monkeypatch, member, pool, at=TIMES[1])
        copy = _tape_copy(session, member, pool, None)
        _s1_resolution(session, monkeypatch, issue, at=TIMES[2], copy=copy)
        _receipt(session, copy, TIMES[3])
        _add_condition(session, make_target_key(item.id, "transcode"), "satisfied")
        deadline = preview_deadline(session, intake)
        assert deadline == TIMES[3] + dt.timedelta(days=1)
        assert now > deadline
        holds = retention._obligated_profile_holds(session, intake)
        assert holds == ["derivation:pfr-index:missing-condition:1"]
        print("DELIV_S1_GATE", json.dumps({"intake": intake.intake_id, "holds": holds}))
    row = _both(TestClient(make_api_app(api_engine)), "missing-index", observe=True)
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"] == {
        "code": "preview_not_started",
        "reason": "Previews for some files of this delivery have not been started, and the hand-over waits for them.",
        "next_action": "Ask the archive administrator.",
        "holds": ["derivation:pfr-index:missing-condition:1"],
    }
    assert row["stage_started_at"] is None


def test_handed_over_blocked_preview_journey(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same handed-over fixture distinguishes gate and display selection."""
    from sutradhara import retention
    from sutradhara.jobs.reconcilers.derivation import (
        derivation_entries_for_intake,
        make_target_key,
    )
    from tests.test_retention import _add_condition

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session, "done-preview")
        intake.artifactclass = "pre-archive-backup"
        intake.requested_profile = "seg-preview"
        intake.registered_at = BASE
        intake.retention_state = "handed_over"
        item = _item(
            session, intake, "done.mov", artifactclass="pre-archive-backup", size=2_000_000
        )
        key = make_target_key(item.id, "transcode")
        _add_condition(session, key, "blocked")
        _event(session, intake, at=TIMES[5], detail={"destination_path": "/team/Done"})
        default = [
            make_target_key(item_id, entry.job_kind)
            for item_id, entry in derivation_entries_for_intake(
                session, intake, now=TIMES[7], with_deadline=False
            )
        ]
        display = [
            make_target_key(item_id, entry.job_kind)
            for item_id, entry in derivation_entries_for_intake(
                session, intake, now=TIMES[7], with_window=False
            )
        ]
        assert key not in default
        assert key in display
        assert retention._obligated_profile_holds(session, intake) == []
        print("DELIV_S1_P38", json.dumps({"key": key, "default": default, "display": display}))
    row = _both(TestClient(make_api_app(api_engine)), "done-preview", observe=True)
    assert row["journey_stage"] == "done"
    assert (row["attention"] or {}).get("code") == "preview_blocked"
    assert row["attention"] == {
        "code": "preview_blocked",
        "reason": "Previews for some files of this delivery could not be made.",
        "next_action": "Ask the archive administrator.",
        "holds": [],
    }
    assert row["stage_started_at"] == TIMES[5].isoformat()


def _s1_landed(session: Any, monkeypatch: pytest.MonkeyPatch, member: Any, pool: Any) -> Any:
    """Keep issue, observation, landed resolution and later receipts distinctly dated."""
    issue = _s1_issue(session, monkeypatch, member, pool, at=TIMES[1])
    copy = _copy(session, member, pool)
    copy.first_observed_at = TIMES[2]
    copy.last_measured_at = TIMES[2]
    copy.health_changed_at = TIMES[2]
    _s1_resolution(session, monkeypatch, issue, at=TIMES[2] + dt.timedelta(minutes=30), copy=copy)
    return copy


def _s1_cells(
    api_engine: Engine, identifier: str = "delivery", *, now: dt.datetime = TIMES[7]
) -> Any:
    from sutradhara.api import delivery_journey as journey
    from sutradhara.api import delivery_stage as stage
    from sutradhara.occurrence import coverage_times

    with session_scope(api_engine) as session:
        intake = session.get(Intake, identifier)
        facts = journey._load_cell_facts(session, (intake,))[identifier]
        cells = tuple(stage.classify_cell(value, now) for value in facts)
        aggregate = stage.aggregate(
            cells, coverage_times(session, intake).checked_at, intake.registered_at
        )
    return facts, cells, aggregate


@pytest.mark.parametrize("failure", ["digest", "backend", "kind"])
def test_s1_affirmative_receipt_failures(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Defensive receipts isolate each affirmative predicate while placement still covers."""
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.registered_at = BASE
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, _item(session, intake, "clip.mov"), [pool])
        copy = _s1_landed(session, monkeypatch, member, pool)
        overrides = (
            {"measured_digest": b"x" * 32}
            if failure == "digest"
            else {"backend_ok": False}
            if failure == "backend"
            else {"failure_kind": "read-error"}
        )
        _receipt(session, copy, TIMES[4], **overrides)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"] == {
        "code": "tape_check_failed",
        "reason": "A tape copy of this delivery failed its read-back check.",
        "next_action": "Ask the archive administrator.",
        "holds": [],
    }
    assert row["stage_started_at"] == TIMES[4].isoformat()
    assert "tape_checked" not in [event["kind"] for event in row["history"]]
    assert _s1_cells(api_engine)[1][0].kind == "fault"


@pytest.mark.parametrize(
    "case",
    [
        "receiptless",
        "wrong-copy",
        "invalidation",
        "clean",
        "clean-negative",
        "clean-failure-clean",
        "failed-clean",
    ],
)
def test_s1_current_receipts_and_historical_clocks(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from sutradhara.backend.port import VerifyResult
    from sutradhara.evidence_recorder import record_measured, record_unmeasured_promotion

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.registered_at = BASE
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, _item(session, intake, "clip.mov"), [pool])
        copy = _s1_landed(session, monkeypatch, member, pool)
        if case in {"clean", "clean-negative", "clean-failure-clean", "invalidation"}:
            record_measured(
                session,
                copy,
                VerifyResult(ok=True, measured=True, actual_hash=copy.integrity_hash),
                source="fanout",
                execution_id="first-clean",
                measured_at=TIMES[3],
            )
        if case == "wrong-copy":
            donor = _intake(session, "donor")
            donor_member = _s1_bundle(session, _item(session, donor, "other.mov"), [pool])
            donor_copy = _s1_landed(session, monkeypatch, donor_member, pool)
            _receipt(session, donor_copy, TIMES[3])
        elif case == "invalidation":
            receipt, job = record_unmeasured_promotion(
                session,
                copy,
                VerifyResult(ok=True, measured=False),
                source="verify-job",
                execution_id="invalidate",
                checked_at=TIMES[4],
            )
            assert receipt.failure_kind == "measurement-invalidated"
            assert job.kind == "verify"
            assert job.params["copy_id"] == copy.id
            assert copy.last_measured_digest is copy.last_measured_at is None
        elif case == "clean-negative":
            # Deliberately inconsistent: latest negative evidence must win even
            # while the old measurement projection still satisfies coverage.
            _receipt(session, copy, TIMES[4], failed=True)
        elif case in {"clean-failure-clean", "failed-clean"}:
            record_measured(
                session,
                copy,
                VerifyResult(ok=False, measured=True, actual_hash=b"x" * 32),
                source="fanout",
                execution_id="failed",
                measured_at=TIMES[4],
            )
            record_measured(
                session,
                copy,
                VerifyResult(ok=True, measured=True, actual_hash=copy.integrity_hash),
                source="fanout",
                execution_id="restored",
                measured_at=TIMES[5],
            )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    expected_stage = (
        "needs_attention"
        if case == "clean-negative"
        else "tape_checked"
        if case in {"clean", "clean-failure-clean", "failed-clean"}
        else "on_tape"
    )
    assert row["journey_stage"] == expected_stage
    expected_clock = (
        TIMES[5]
        if case == "failed-clean"
        else TIMES[3]
        if expected_stage == "tape_checked"
        else TIMES[4]
        if case == "clean-negative"
        else TIMES[2]
    )
    assert row["stage_started_at"] == expected_clock.isoformat()
    history = {event["kind"]: event["at"] for event in row["history"]}
    if case in {"clean", "clean-negative", "clean-failure-clean", "failed-clean"}:
        historical = TIMES[5] if case == "failed-clean" else TIMES[3]
        assert history["tape_checked"] == historical.isoformat()
    else:
        assert "tape_checked" not in history
    _facts, cells, _aggregate = _s1_cells(api_engine)
    if case == "clean-failure-clean":
        checked_cell = cells[0]
        assert checked_cell.kind == "checked"
        assert checked_cell.time == TIMES[5]
    elif case == "invalidation":
        assert cells[0].kind == "written"


@pytest.mark.parametrize("sibling", ["receiptless", "failed"])
@pytest.mark.parametrize("reverse", [False, True])
def test_s1_checked_copy_beats_redundant_siblings(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, sibling: str, reverse: bool
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        item = _item(session, intake, "clip.mov")
        for kind in (sibling, "clean") if reverse else ("clean", sibling):
            member = _s1_bundle(session, item, [pool])
            copy = _s1_landed(session, monkeypatch, member, pool)
            if kind == "clean":
                _receipt(session, copy, TIMES[3])
                _receipt(session, copy, TIMES[5])
            elif kind == "failed":
                _receipt(session, copy, TIMES[4], failed=True)
        _s1_bundle(session, item, [pool], status="open", opened_at=TIMES[6])
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "tape_checked"
    assert row["stage_started_at"] == TIMES[3].isoformat()
    assert row["attention"] is None
    assert _s1_cells(api_engine)[1][0].time == TIMES[3]


@pytest.mark.parametrize("case", ["flushing-failed-read", "unmeasured-negative"])
def test_s1_committed_failure_and_receiptless_suspect(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from types import SimpleNamespace

    from sutradhara.backend import factory
    from sutradhara.backend.port import VerifyResult
    from sutradhara.catalog.models import Bundle, VerifyReceipt
    from sutradhara.evidence_recorder import record_measured
    from sutradhara.jobs.engine import run_one, submit
    from sutradhara.jobs.handlers import verify

    _s1_now(monkeypatch)

    class NegativeBackend:
        def verify(self, _locator: Any) -> VerifyResult:
            return VerifyResult(ok=False, measured=False)

    class Clock:
        @staticmethod
        def now(_zone: Any) -> dt.datetime:
            return TIMES[4]

    with session_scope(api_engine) as session:
        intake = _intake(session)
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(
            session,
            _item(session, intake, "clip.mov"),
            [pool],
            status="flushing" if case == "flushing-failed-read" else "sealed",
        )
        copy = _s1_landed(session, monkeypatch, member, pool)
        if case == "flushing-failed-read":
            _s1_job(session, session.get(Bundle, member.bundle_id))
            record_measured(
                session,
                copy,
                VerifyResult(ok=False, measured=True, actual_hash=copy.integrity_hash),
                source="fanout",
                execution_id="failed-read",
                measured_at=TIMES[4],
            )
        else:
            monkeypatch.setattr(factory, "backend_from_row", lambda _row: NegativeBackend())
            monkeypatch.setattr(verify, "dt", SimpleNamespace(datetime=Clock, UTC=dt.UTC))
            job = submit(session, "verify", {"copy_id": copy.id})
            assert run_one(session, job.id).ok
            assert session.query(VerifyReceipt).count() == 0
            assert copy.health == "suspect"
            # Align this historical fixture's trigger clock with its pinned
            # handler clock; T3 separately exercises the real SQLite clock.
            copy.health_changed_at = TIMES[4]
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "tape_check_failed"
    expected = (
        "A tape copy of this delivery failed its read-back check."
        if case == "flushing-failed-read"
        else "A tape copy of this delivery needs an integrity check."
    )
    assert row["attention"]["reason"] == expected
    assert row["stage_started_at"] == TIMES[4].isoformat()
    assert row["tape_checked_at"] is None


def test_fr1_repeat_unmeasured_negative_keeps_fault_clock_unknown(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A later receiptless check cannot date the original health transition."""
    from sutradhara.api.delivery_stage import utc
    from sutradhara.catalog.models import Copy, VerifyReceipt
    from sutradhara.catalog.types import CopyHealth

    _s1_now(monkeypatch)
    first = TIMES[4] + dt.timedelta(microseconds=125000)
    second = TIMES[5] + dt.timedelta(microseconds=250000)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        copy_id = _s1_landed(session, monkeypatch, _s1_bundle(session, item, [pool]), pool).id
    with session_scope(api_engine) as session:
        copy = session.get(Copy, copy_id)
        # These are the two assignments made by an unmeasured negative verify.
        copy.last_checked_at = first
        copy.health = CopyHealth.SUSPECT
        session.flush()
        session.refresh(copy)
        assert copy.health == CopyHealth.SUSPECT
        # Align the real trigger's whole-second stamp to the pinned check,
        # as in the existing receiptless-fault fixture above.
        copy.health_changed_at = first.replace(microsecond=0)
    client = TestClient(make_api_app(api_engine))
    row = _both(client, "delivery", observe=True)
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "tape_check_failed"
    assert row["stage_started_at"] == first.isoformat()
    with session_scope(api_engine) as session:
        copy = session.get(Copy, copy_id)
        copy.last_checked_at = second
        copy.health = CopyHealth.SUSPECT
    with session_scope(api_engine) as session:
        copy = session.get(Copy, copy_id)
        assert utc(copy.health_changed_at) == first.replace(microsecond=0)
        assert utc(copy.last_checked_at) == second
        assert session.query(VerifyReceipt).count() == 0
    row = _both(client, "delivery", observe=True)
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "tape_check_failed"
    assert row["stage_started_at"] is None


@pytest.mark.parametrize("coverage", ["receiptless", "clean", "quarantined"])
def test_s1_released_wait_current_safety(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, coverage: str
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.retention_state = "released"
        intake.released_at = TIMES[4]
        item = _item(session, intake, "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        copy = _s1_landed(session, monkeypatch, _s1_bundle(session, item, [pool]), pool)
        if coverage != "receiptless":
            _receipt(session, copy, TIMES[3])
        if coverage == "quarantined":
            member = _s1_bundle(session, item, [pool], status="held", opened_at=TIMES[4])
            bundle = session.get(Bundle, member.bundle_id)
            bundle.review_summary = {
                "quarantined_members": [
                    {"member_path": member.member_path, "artifactclass": member.artifactclass}
                ]
            }
            bundle.held_at = TIMES[4]
        _event(
            session,
            intake,
            action="staging_purge_held",
            at=TIMES[5],
            detail={"reasons": ["handover-rename:EBUSY"]},
        )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "handing_over"
    assert row["stage_started_at"] == TIMES[5].isoformat()
    reason, action = TEXT["EBUSY"]
    assert row["stage_detail"] == {
        "reason": reason,
        "next_action": action,
        "tape_safe": coverage == "clean",
    }
    assert row["tape_checked_at"] == (None if coverage == "receiptless" else TIMES[3].isoformat())
    if coverage != "receiptless":
        assert {event["kind"]: event["at"] for event in row["history"]}["tape_checked"] == TIMES[
            3
        ].isoformat()


def test_s1_empty_and_missing_rule_deliveries(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        for identifier, registered in (("empty-a", TIMES[1]), ("empty-b", TIMES[2])):
            intake = _intake(session, identifier)
            intake.registered_at = registered
        missing = _intake(session, "no-rule")
        _item(session, missing, "unruled.mov")
    client = TestClient(make_api_app(api_engine))
    for identifier, registered in (("empty-a", TIMES[1]), ("empty-b", TIMES[2])):
        row = _both(client, identifier)
        assert row["journey_stage"] == "waiting_to_batch"
        assert row["stage_started_at"] == registered.isoformat()
        assert row["tape_checked_at"] is None
    row = _both(client, "no-rule")
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "no_tape_rule"
    assert row["tape_checked_at"] is None


@pytest.mark.parametrize("repair", [False, True])
@pytest.mark.parametrize("pool_index", [0, 1])
def test_s1_attributed_write_and_losing_pool(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, repair: bool, pool_index: int
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        item = _item(session, intake, "clip.mov")
        pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
        member = _s1_bundle(session, item, pools, status="sealed" if repair else "flushing")
        bundle = session.get(Bundle, member.bundle_id)
        job = _s1_job(session, bundle, repair=repair)
        if pool_index:
            _copy(session, member, pools[0])
        issue = _s1_issue(session, monkeypatch, member, pools[pool_index], job=job)
        issue_id = issue.id
    _, cells, aggregate = _s1_cells(api_engine)
    current = next(cell for cell in cells if cell.pool_id == pools[pool_index].id)
    assert current.kind == "writing"
    assert current.issue_id == issue_id
    assert current.time == TIMES[3]
    if pool_index == 0:
        assert next(cell for cell in cells if cell.pool_id == "b").kind == "retry"
    assert aggregate.time == TIMES[3]
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] == TIMES[3].isoformat()
    assert row["copy_index"] == (None if repair else pool_index + 1)
    assert row["copy_count"] == (None if repair else 2)


@pytest.mark.parametrize("repair", [False, True])
def test_s1_later_resolved_issue_prevents_attribution(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, repair: bool
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
        member = _s1_bundle(session, item, pools, status="sealed" if repair else "flushing")
        job = _s1_job(session, session.get(Bundle, member.bundle_id), repair=repair)
        _s1_issue(session, monkeypatch, member, pools[0], at=TIMES[4], job=job)
        later = _s1_issue(session, monkeypatch, member, pools[1], at=TIMES[3], job=job)
        _s1_resolution(session, monkeypatch, later, at=TIMES[5], outcome="not-landed")
    _, cells, _ = _s1_cells(api_engine)
    assert all(cell.issue_id is None for cell in cells)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("waiting_retry" if repair else "writing")
    assert row["copy_index"] is None
    assert row["copy_count"] is None
    assert row["stage_started_at"] == (TIMES[4].isoformat() if repair else None)


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("older_earlier", [False, True])
def test_s1_two_repairs_share_one_cell(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, reverse: bool, older_earlier: bool
) -> None:
    from dataclasses import replace

    from sutradhara.api import delivery_stage as stage
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        members = {}
        for index in [1, 0] if reverse else [0, 1]:
            name, opened = (("older", BASE), ("newer", TIMES[1]))[index]
            members[index] = _s1_bundle(session, item, [pool], identifier=name, opened_at=opened)
        early_id = None
        for index in (0, 1):
            member = members[index]
            job = _s1_job(session, session.get(Bundle, member.bundle_id), repair=True)
            early = (index == 0) == older_earlier
            issue = _s1_issue(
                session, monkeypatch, member, pool, at=TIMES[3 if early else 4], job=job
            )
            if early:
                early_id = issue.id
    facts, cells, aggregate = _s1_cells(api_engine)
    for members in (facts[0].members, tuple(reversed(facts[0].members))):
        cell = stage.classify_cell(replace(facts[0], members=members), TIMES[7])
        assert cell.issue_id == early_id
        assert cell.time == TIMES[3]
    assert cells[0].issue_id == early_id
    assert aggregate.time == TIMES[3]
    assert aggregate.copy_index is aggregate.copy_count is None
    print(
        "DELIV_S1_TWO_REPAIRS",
        json.dumps(
            {
                "reverse_members": reverse,
                "older_earlier": older_earlier,
                "issue_id": early_id,
                "at": cells[0].time.isoformat(),
            }
        ),
    )
    row = _both(TestClient(make_api_app(api_engine)), "delivery", observe=True)
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] == TIMES[3].isoformat()
    assert row["copy_index"] is None
    assert row["copy_count"] is None


@pytest.mark.parametrize("repair", [False, True])
@pytest.mark.parametrize("alongside", [False, True])
def test_s1_fenced_obligation_is_still_outstanding(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, repair: bool, alongside: bool
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pools = [_add_pool(session, artifactclass="original", pool_id="a")]
        pools[0].accepts_writes = False
        if alongside:
            pools.append(_add_pool(session, artifactclass="original", pool_id="b"))
        member = _s1_bundle(session, item, pools, status="sealed" if repair else "flushing")
        job = _s1_job(session, session.get(Bundle, member.bundle_id), repair=repair)
        if alongside:
            _s1_issue(session, monkeypatch, member, pools[1], job=job)
    _, cells, _ = _s1_cells(api_engine)
    assert next(cell for cell in cells if cell.pool_id == "a").kind == "retry"
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("writing" if alongside else "waiting_retry")
    assert row["stage_started_at"] == (TIMES[3].isoformat() if alongside else None)
    assert row["stage_detail"] is None
    assert row["copy_index"] == (2 if alongside and not repair else None)
    assert row["copy_count"] == (2 if alongside and not repair else None)


@pytest.mark.parametrize("reverse", [False, True])
def test_s1_idle_sealed_missing_then_written(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, reverse: bool
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pools = {
            p: _add_pool(session, artifactclass="original", pool_id=p)
            for p in (["b", "a"] if reverse else ["a", "b"])
        }
        member = _s1_bundle(session, item, [pools["a"], pools["b"]])
        _copy(session, member, pools["a"])
        member_id = member.id
    client = TestClient(make_api_app(api_engine))
    row = _both(client, "delivery")
    assert row["journey_stage"] == "waiting_retry"
    assert row["stage_detail"] is None
    _, cells, _ = _s1_cells(api_engine)
    assert {cell.pool_id: cell.kind for cell in cells} == {"a": "written", "b": "retry"}
    from sutradhara.catalog.models import BundleMember, Pool

    with session_scope(api_engine) as session:
        _copy(session, session.get(BundleMember, member_id), session.get(Pool, "b"))
    row = _both(client, "delivery")
    assert row["journey_stage"] == "on_tape"
    assert row["tape_checked_at"] is None


@pytest.mark.parametrize("status", ["open", "flushing"])
@pytest.mark.parametrize("offset", [-1, 0, 1])
def test_s1_sweep_strict_start_routes(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, status: str, offset: int
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status=status)
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 7200
        _s1_job(
            session,
            bundle,
            status="failed",
            started_at=TIMES[2] + dt.timedelta(microseconds=offset),
            finished_at=TIMES[5],
        )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    expected = (
        "needs_attention" if offset > 0 else ("in_batch" if status == "open" else "waiting_retry")
    )
    assert row["journey_stage"] == expected
    assert row["stage_due_at"] == (TIMES[2].isoformat() if expected == "in_batch" else None)
    if offset > 0:
        assert row["attention"]["code"] == "batch_overdue"
        assert row["stage_started_at"] == TIMES[5].isoformat()
    else:
        assert row["attention"] is None


@pytest.mark.parametrize("exclude", ["absent", None, "listed", "invalid-string", 23, [23]])
def test_fr1_sweep_exclusions(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, exclude: Any
) -> None:
    """A bare succeeded sweep is no failure witness, regardless of exclusions."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 7200
        job = _s1_job(
            session, bundle, status="succeeded", started_at=TIMES[3], finished_at=TIMES[5]
        )
        if exclude != "absent":
            job.params = {"exclude": [bundle.id] if exclude == "listed" else exclude}
    row = _both(TestClient(make_api_app(api_engine)), "delivery", observe=True)
    assert row["journey_stage"] == "in_batch"
    assert row["attention"] is None
    assert row["stage_started_at"] == TIMES[1].isoformat()
    assert row["stage_due_at"] == TIMES[2].isoformat()


def test_fr1_unrepresentable_batch_due_routes(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An accepted huge age leaves both GETs with an unknown batch due time."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 10**12
        _s1_job(session, bundle, status="succeeded", started_at=TIMES[3], finished_at=TIMES[5])
    row = _both(TestClient(make_api_app(api_engine)), "delivery", observe=True)
    assert row["journey_stage"] == "in_batch"
    assert row["stage_due_at"] is None
    assert row["attention"] is None


@pytest.mark.parametrize(
    "reasons",
    [
        None,
        [],
        "handover-rename:EBUSY",
        [23],
        ["unknown /private/secret"],
        ["handover-rename:EBUSY", "handover-destination:taken"],
        ["handover-rename:EACCES", "unknown"],
    ],
)
def test_s1_actionable_raw_holds(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, reasons: Any
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.retention_state = "released"
        intake.released_at = TIMES[4]
        _event(
            session,
            intake,
            action="staging_purge_held",
            detail={} if reasons is None else {"reasons": reasons},
        )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "handover_held"
    text_key = (
        "taken"
        if isinstance(reasons, list) and "handover-destination:taken" in reasons
        else "other"
    )
    assert (row["attention"]["reason"], row["attention"]["next_action"]) == TEXT[text_key]
    assert row["stage_started_at"] == TIMES[5].isoformat()
    assert row["stage_detail"] is None
    assert "/private/secret" not in json.dumps(row["attention"])


@pytest.mark.parametrize("at", [TIMES[2], TIMES[3], TIMES[4]])
def test_s1_reservation_relative_to_check(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, at: dt.datetime
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        item = _item(session, intake, "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        _receipt(
            session,
            _s1_landed(session, monkeypatch, _s1_bundle(session, item, [pool]), pool),
            TIMES[3],
        )
        _event(session, intake, action="handover_attempted", at=at)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("handing_over" if at > TIMES[3] else "tape_checked")
    assert row["stage_started_at"] == max(at, TIMES[3]).isoformat()
    assert row["attention"] is None
    assert row["stage_detail"] == (
        {"reason": None, "next_action": None, "tape_safe": True} if at > TIMES[3] else None
    )


def _s1_profile_delivery(
    session: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    identifier: str = "delivery",
    profile: str = "seg-preview",
    released: bool = False,
) -> tuple[Any, Any]:
    artifactclass = "pre-archive-backup" if profile == "seg-preview" else "original"
    intake = _intake(session, identifier)
    intake.artifactclass = artifactclass
    intake.requested_profile = profile
    intake.registered_at = BASE
    if released:
        intake.retention_state = "released"
        intake.released_at = TIMES[4]
    item = _item(session, intake, "clip.mov", artifactclass=artifactclass, size=2_000_000)
    pool = _add_pool(session, artifactclass=artifactclass, pool_id="a")
    copy = _s1_landed(session, monkeypatch, _s1_bundle(session, item, [pool]), pool)
    _receipt(session, copy, TIMES[3])
    return intake, item


@pytest.mark.parametrize("matching", [False, True])
def test_s1_released_preview_reservation(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, matching: bool
) -> None:
    from sutradhara import retention
    from sutradhara.api import delivery_journey as journey
    from sutradhara.jobs.reconcilers.derivation import (
        derivation_entries_for_intake,
        make_target_key,
    )
    from tests.test_retention import _add_condition

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake, item = _s1_profile_delivery(session, monkeypatch, released=True)
        key = make_target_key(item.id, "transcode")
        item_id = item.id
        _event(
            session,
            intake,
            action="handover_attempted",
            operation="handover:delivery" if matching else "different:delivery",
        )
        display = derivation_entries_for_intake(session, intake, now=TIMES[7], with_window=False)
        assert key in [make_target_key(i, entry.job_kind) for i, entry in display]
        assert retention._obligated_profile_holds(session, intake) == []
        preview = journey._preview_facts(
            session,
            (intake,),
            now=TIMES[7],
            any_attempt={intake.intake_id},
            step_four={intake.intake_id},
        )[intake.intake_id]
        assert preview.holds == ()
    client = TestClient(make_api_app(api_engine))
    expected_stage, expected_time = (
        ("handing_over", TIMES[5]) if matching else ("tape_checked", TIMES[3])
    )
    row = _both(client, "delivery")
    assert row["journey_stage"] == expected_stage
    assert row["stage_started_at"] == expected_time.isoformat()
    assert row["attention"] is None
    with session_scope(api_engine) as session:
        _add_condition(session, make_target_key(item_id, "transcode"), "blocked")
        intake = session.get(Intake, "delivery")
        assert retention._obligated_profile_holds(session, intake) == []
        assert (
            journey._preview_facts(
                session, (intake,), now=TIMES[7], any_attempt={"delivery"}, step_four={"delivery"}
            )["delivery"].holds
            == ()
        )
    row = _both(client, "delivery")
    assert row["journey_stage"] == expected_stage
    assert row["stage_started_at"] == expected_time.isoformat()
    assert row["attention"] == {
        "code": "preview_blocked",
        "reason": "Previews for some files of this delivery could not be made.",
        "next_action": "Ask the archive administrator.",
        "holds": [],
    }


@pytest.mark.parametrize(
    "condition", [None, "open", "backoff", "suppressed", "blocked", "satisfied"]
)
@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("running", [False, True])
def test_s1_preview_progress_and_overlay(
    api_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    condition: str | None,
    expired: bool,
    running: bool,
) -> None:
    from sutradhara import retention
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.reconcilers.derivation import make_target_key
    from tests.test_retention import _add_condition

    now = TIMES[3] + dt.timedelta(days=1) if expired else TIMES[7]
    _s1_now(monkeypatch, now)
    with session_scope(api_engine) as session:
        intake, item = _s1_profile_delivery(session, monkeypatch)
        key = make_target_key(item.id, "transcode")
        if condition is not None:
            _add_condition(session, key, condition)
        if running:
            session.add(
                Job(
                    kind="transcode",
                    status="running",
                    attempts=1,
                    params={},
                    recon_domain="derivation",
                    recon_target_key=key,
                    started_at=TIMES[4],
                )
            )
            session.flush()
        gate = retention._obligated_profile_holds(session, intake)
    held = condition != "satisfied" and condition != "blocked" and not expired
    expected_holds = [f"derivation:transcode:{condition or 'missing-condition'}:1"] if held else []
    assert gate == expected_holds
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    stage = (
        "needs_attention"
        if held and condition == "suppressed"
        else "making_previews"
        if held or running
        else "tape_checked"
    )
    assert row["journey_stage"] == stage
    if stage == "making_previews":
        assert row["stage_started_at"] is None
        assert row["stage_detail"] == {
            "reason": "Making previews" if running else "Waiting to make previews",
            "next_action": None,
            "tape_safe": True,
        }
    elif stage == "tape_checked":
        assert row["stage_started_at"] == TIMES[3].isoformat()
    code = (
        "preview_blocked"
        if condition == "blocked" or stage == "needs_attention"
        else "preview_overdue"
        if expired and condition != "satisfied"
        else None
    )
    assert (row["attention"] or {}).get("code") == code
    if code:
        assert (
            row["attention"]["holds"] == (["preview-running:1"] if running else []) + expected_holds
        )


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("tie", [False, True])
def test_s1_grouped_blocked_conditions_keep_witness(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, reverse: bool, tie: bool
) -> None:
    from sqlalchemy import select

    from sutradhara import retention
    from sutradhara.api import delivery_journey as journey
    from sutradhara.jobs.models import ReconciliationCondition
    from sutradhara.jobs.reconcilers.derivation import make_target_key
    from tests.test_handover_gate import _profile
    from tests.test_retention import _add_condition

    _profile(monkeypatch)
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake, first = _s1_profile_delivery(session, monkeypatch, profile="gate-test")
        from sutradhara.catalog.models import Pool

        pool = session.get(Pool, "a")
        second = _item(session, intake, "second.mov", size=2_000_000)
        _receipt(
            session,
            _s1_landed(session, monkeypatch, _s1_bundle(session, second, [pool]), pool),
            TIMES[3],
        )
        identifiers = [first.id, second.id]
        for index in [1, 0] if reverse else [0, 1]:
            key = make_target_key(identifiers[index], "index")
            _add_condition(session, key, "blocked")
            row = session.scalar(
                select(ReconciliationCondition).where(ReconciliationCondition.target_key == key)
            )
            row.id = 101 + index * 10
            row.updated_at = TIMES[4] if tie or index == 0 else TIMES[5]
            _add_condition(session, make_target_key(identifiers[index], "transcode"), "satisfied")
        assert retention._obligated_profile_holds(session, intake) == ["derivation:index:blocked:2"]
        preview = journey._preview_facts(
            session, (intake,), now=TIMES[7], any_attempt=set(), step_four={"delivery"}
        )["delivery"]
        assert preview.blocked_id == (101 if tie else 111)
        assert preview.blocked_at.replace(tzinfo=dt.UTC) == TIMES[4 if tie else 5]
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "needs_attention"
    assert row["stage_started_at"] == TIMES[4 if tie else 5].isoformat()
    assert row["attention"]["holds"] == ["derivation:index:blocked:2"]


@pytest.mark.parametrize(
    "case", ["measured", "legacy", "initially-missing", "deleted", "recovered-lost", "pending"]
)
def test_s1_persisted_loss_bounds(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from sutradhara.api import delivery_stage as stage
    from sutradhara.backend.memory import MemoryBackend
    from sutradhara.backend.port import VerifyResult
    from sutradhara.catalog.models import Backend, Bundle, Copy
    from sutradhara.catalog.types import CopyHealth
    from sutradhara.evidence_recorder import record_measured, record_unmeasured_promotion
    from sutradhara.scrub import scrub_backend

    snapshot = TIMES[7]
    _s1_now(monkeypatch, snapshot)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool])
        copy = _s1_landed(session, monkeypatch, member, pool)
        if case in {"measured", "recovered-lost", "pending"}:
            if case == "recovered-lost":
                record_measured(
                    session,
                    copy,
                    VerifyResult(ok=False, measured=True, actual_hash=b"x" * 32),
                    source="fanout",
                    execution_id="old-failure",
                    measured_at=TIMES[2],
                )
            record_measured(
                session,
                copy,
                VerifyResult(ok=True, measured=True, actual_hash=copy.integrity_hash),
                source="fanout",
                execution_id="good",
                measured_at=TIMES[3],
            )
        else:
            copy.last_checked_at = None
        if case == "initially-missing":
            copy.health = CopyHealth.MISSING
            session.flush()
        if case == "deleted":
            copy.deleted_at = TIMES[5]
        if case == "pending":
            record_unmeasured_promotion(
                session,
                copy,
                VerifyResult(ok=True, measured=False),
                source="verify-job",
                execution_id="pending",
                checked_at=TIMES[4],
            )
        copy.health_changed_at = TIMES[2]
        copy_id, backend_id = copy.id, pool.backend_id
        _s1_job(
            session,
            session.get(Bundle, member.bundle_id),
            repair=True,
            status="failed",
            started_at=TIMES[5],
            finished_at=TIMES[6],
        )
    if case in {"measured", "legacy", "recovered-lost"}:
        with session_scope(api_engine) as session:
            copy = session.get(Copy, copy_id)
            assert copy.health == CopyHealth.OK
            assert copy.last_checked_at == (
                None if case == "legacy" else TIMES[3].replace(tzinfo=None)
            )
            report = scrub_backend(
                session,
                session.get(Backend, backend_id),
                MemoryBackend("empty"),
                now=TIMES[6],
                run_id="s1-scrub",
            )
            assert report.copies_marked_missing == 1
        with session_scope(api_engine) as session:
            copy = session.get(Copy, copy_id)
            assert copy.health == CopyHealth.MISSING
            assert copy.last_checked_at == (
                None if case == "legacy" else TIMES[3].replace(tzinfo=None)
            )
            loss = stage.utc(copy.health_changed_at)
            assert loss > TIMES[2]
            assert loss.microsecond == 0
        snapshot = loss + dt.timedelta(seconds=2)
        _s1_now(monkeypatch, snapshot)
    facts, cells, _ = _s1_cells(api_engine, now=snapshot)
    assert facts[0].activation is None
    bound = facts[0].members[0].deficiency
    if case in {"measured", "recovered-lost"}:
        assert bound == stage.Bound(loss, whole_seconds=True)
    elif case == "deleted":
        assert bound == stage.Bound(TIMES[5])
    else:
        assert bound is None
    assert cells[0].kind == ("written" if case == "pending" else "retry")
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("on_tape" if case == "pending" else "waiting_retry")
    assert row["attention"] is None


@pytest.mark.parametrize("history", ["continuous", "reenabled", "backfilled", "new-pool"])
@pytest.mark.parametrize("by_params", [False, True])
def test_s1_policy_activation_is_unknown(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, history: str, by_params: bool
) -> None:
    from sqlalchemy import select

    from sutradhara.artifactclass_policy import (
        apply_artifactclass_policy,
        parse_artifactclass_policy,
    )
    from sutradhara.catalog.models import ArtifactClassPool, Bundle

    def policy(active: bool) -> Any:
        return parse_artifactclass_policy(
            """ruleset = "original"
expect = "messy"
[[placements]]
pool = "a"
role = "plain"
[[placements]]
pool = "b"
role = "plain"
active = """
            + str(active).lower()
            + """
[bundling]
target_gb = 1
max_age = "1h"
[restore]
preference = ["a", "b"]
[durability]
min_copies = 1
min_impl_families = 1
"""
        )

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pools = [_add_pool(session, artifactclass="original", pool_id=p) for p in ("a", "b")]
        apply_artifactclass_policy(session, "original", policy(True))
        membership = session.scalar(
            select(ArtifactClassPool).where(ArtifactClassPool.pool_id == "b")
        )
        membership.created_at = TIMES[1] if history != "new-pool" else TIMES[6]
        member = _s1_bundle(session, item, pools)
        _receipt(session, _s1_landed(session, monkeypatch, member, pools[0]), TIMES[3])
        bundle = session.get(Bundle, member.bundle_id)
        if history == "backfilled":
            bundle.group_basis = {**bundle.group_basis, "basis_source": "backfilled"}
        if history == "reenabled":
            apply_artifactclass_policy(session, "original", policy(False))
            assert not membership.active
        _s1_job(
            session,
            bundle,
            repair=True,
            by_params=by_params,
            status="failed",
            started_at=TIMES[4],
            finished_at=TIMES[5],
        )
        if history == "reenabled":
            apply_artifactclass_policy(session, "original", policy(True))
            assert membership.active
            assert membership.created_at == TIMES[1]
    facts, cells, _ = _s1_cells(api_engine)
    assert all(value.activation is None for value in facts)
    assert next(cell for cell in cells if cell.pool_id == "b").kind == "retry"
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "waiting_retry"
    assert row["attention"] is None


def test_s1_profiled_page_query_contract(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from collections import Counter

    from sqlalchemy import event

    from sutradhara.api import delivery_journey as journey
    from sutradhara.jobs.reconcilers.derivation import make_target_key
    from tests.test_retention import _add_condition

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        pool = _add_pool(session, artifactclass="pre-archive-backup", pool_id="a")
        for index in range(50):
            intake = _intake(session, f"profile-{index:02}")
            intake.created_at = BASE + dt.timedelta(minutes=index)
            intake.registered_at = BASE
            intake.artifactclass = "pre-archive-backup"
            intake.requested_profile = "seg-preview"
            item = _item(
                session, intake, "shared.mov", artifactclass="pre-archive-backup", size=2_000_000
            )
            member = _s1_bundle(session, item, [pool])
            _receipt(session, _s1_landed(session, monkeypatch, member, pool), TIMES[3])
            if index % 2:
                intake.retention_state = "handed_over"
                _event(session, intake, at=TIMES[5])
            if index % 3 == 0:
                _add_condition(session, make_target_key(item.id, "transcode"), "blocked")
    calls: dict[str, Counter[str]] = {"selector": Counter(), "deadline": Counter()}
    statements: Counter[str] = Counter()
    category = "residual"
    original_selector, original_deadline = (
        journey.derivation_entries_for_intake,
        journey.preview_deadline,
    )

    def select_entries(session: Any, intake: Any, **kwargs: Any) -> Any:
        nonlocal category
        assert kwargs["with_window"] is False
        calls["selector"][intake.intake_id] += 1
        previous, category = category, "selector"
        try:
            return original_selector(session, intake, **kwargs)
        finally:
            category = previous

    def deadline(session: Any, intake: Any) -> Any:
        nonlocal category
        calls["deadline"][intake.intake_id] += 1
        previous, category = category, "deadline"
        try:
            return original_deadline(session, intake)
        finally:
            category = previous

    def count(_conn: Any, _cursor: Any, _statement: str, *_args: Any) -> None:
        statements[category] += 1

    monkeypatch.setattr(journey, "derivation_entries_for_intake", select_entries)
    monkeypatch.setattr(journey, "preview_deadline", deadline)
    event.listen(api_engine, "before_cursor_execute", count)
    measurements = []
    try:
        client = TestClient(make_api_app(api_engine))
        for limit in (10, 50):
            statements.clear()
            for values in calls.values():
                values.clear()
            response = client.get(f"/api/ui/intakes?limit={limit}", headers=auth_headers("viewer"))
            assert response.status_code == 200
            rows = response.json()["intakes"]
            assert len(rows) == limit
            assert calls["selector"] == Counter({row["intake_id"]: 1 for row in rows})
            assert all(value == 1 for value in calls["deadline"].values())
            expected_deadlines = 0
            for row in rows:
                index = int(row["intake_id"].split("-")[1])
                blocked, done = index % 3 == 0, index % 2 == 1
                assert row["journey_stage"] == (
                    "done" if done else "tape_checked" if blocked else "making_previews"
                )
                assert (row["attention"] or {}).get("code") == (
                    "preview_blocked" if blocked else None
                )
                assert calls["deadline"][row["intake_id"]] == (0 if blocked else 1)
                expected_deadlines += not blocked
            measurement = {
                "limit": limit,
                "selector_calls": sum(calls["selector"].values()),
                "deadline_calls": sum(calls["deadline"].values()),
                "sql": dict(statements),
                "total_sql": sum(statements.values()),
            }
            assert measurement["deadline_calls"] == expected_deadlines
            measurements.append(measurement)
            print("DELIV_S1_PROFILE_PAGE", json.dumps(measurement, sort_keys=True))
    finally:
        event.remove(api_engine, "before_cursor_execute", count)
    assert abs(measurements[1]["sql"]["residual"] - measurements[0]["sql"]["residual"]) <= 2, (
        measurements
    )


@pytest.mark.parametrize("repair", [False, True])
@pytest.mark.parametrize("visible_b", [False, True])
def test_s1_ambiguous_cells(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, repair: bool, visible_b: bool
) -> None:
    from dataclasses import replace

    from sqlalchemy import select

    from sutradhara.api import delivery_stage as stage
    from sutradhara.catalog.models import ArtifactClassPool

    identifier = _s1_ambiguous(api_engine, monkeypatch, repair=repair)
    with session_scope(api_engine) as session:
        membership = session.scalar(
            select(ArtifactClassPool).where(ArtifactClassPool.pool_id == "b")
        )
        membership.active = visible_b
    facts, cells, aggregate = _s1_cells(api_engine, identifier)
    assert len(cells) == (2 if visible_b else 1)
    for value in facts:
        for issues in (value.issues, tuple(reversed(value.issues))):
            cell = stage.classify_cell(replace(value, issues=issues), TIMES[7])
            assert cell.kind == "writing"
            assert cell.issue_id is cell.time is cell.copy_index is cell.copy_count is None
    assert aggregate.stage == "writing"
    assert stage.aggregate(tuple(reversed(cells)), None, BASE) == aggregate
    row = _both(TestClient(make_api_app(api_engine)), identifier)
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] is row["copy_index"] is row["copy_count"] is None


@pytest.mark.parametrize("repair", [False, True])
@pytest.mark.parametrize("clock", ["no-start", "rollback"])
def test_fr1_ambiguous_live_work_without_clock(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, repair: bool, clock: str
) -> None:
    """Ambiguity identifies implicated pools without a usable execution clock."""
    from sqlalchemy import select

    from sutradhara.catalog.models import Bundle
    from sutradhara.jobs.models import Job

    identifier = _s1_ambiguous(api_engine, monkeypatch, repair=repair)
    with session_scope(api_engine) as session:
        job = session.scalar(select(Job).where(Job.status == "running"))
        bundle = session.scalar(select(Bundle))
        job.started_at = None if clock == "no-start" else TIMES[5]
        if not repair:
            bundle.flushed_at = job.started_at
    row = _both(TestClient(make_api_app(api_engine)), identifier, observe=True)
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] is row["copy_index"] is row["copy_count"] is None


@pytest.mark.parametrize(
    "case",
    [
        "preparing",
        "foreground",
        "foreground-reclaimed",
        "dead",
        "mismatched",
        "prior-flush",
        "prior-repair",
        "unknown-basis",
        "duplicate-basis",
        "drifted-basis",
    ],
)
def test_s1_claims_and_basis(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(
            session, item, [pool], status="sealed" if case == "prior-repair" else "flushing"
        )
        bundle = session.get(Bundle, member.bundle_id)
        job = _s1_job(session, bundle, repair=case == "prior-repair")
        if case != "preparing":
            _s1_issue(
                session,
                monkeypatch,
                member,
                pool,
                job=None if case == "foreground-reclaimed" else job,
                job_attempt=0 if case.startswith("prior-") else None,
            )
        if case in {"foreground", "foreground-reclaimed"}:
            bundle.claim_job_id = bundle.claim_job_attempt = None
            bundle.claimed_by = "foreground:1"
            if case == "foreground-reclaimed":
                # The reclaimed command shares the old process identity and
                # preserves the flush clock; neither identifies this issue.
                bundle.claimed_by = "test-host:42"
                assert bundle.flushed_at.replace(tzinfo=dt.UTC) < TIMES[3]
        if case == "dead":
            job.status = "failed"
        if case == "mismatched":
            bundle.claim_job_attempt = 2
        if case == "unknown-basis":
            bundle.group_basis = {
                "basis": [{"pool": "unknown", "representation": pool.representation}]
            }
        if case == "duplicate-basis":
            bundle.group_basis = {**bundle.group_basis, "basis": bundle.group_basis["basis"] * 2}
        if case == "drifted-basis":
            bundle.group_basis = {"basis": [{"pool": pool.id, "representation": "different"}]}
    facts, cells, _ = _s1_cells(api_engine)
    expected_stage = (
        "waiting_retry" if case in {"dead", "mismatched", "prior-repair"} else "writing"
    )
    attributed = case in {"unknown-basis", "duplicate-basis", "drifted-basis"}
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == expected_stage
    assert row["copy_index"] is row["copy_count"] is None
    assert row["stage_started_at"] == (
        TIMES[3].isoformat() if attributed or expected_stage == "waiting_retry" else None
    )
    assert cells[0].issue_id is not None if attributed else cells[0].issue_id is None
    if attributed:
        assert facts[0].members[0].basis is None


@pytest.mark.parametrize("taken", [False, True])
def test_s1_nonpreview_mode_and_own_attention(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, taken: bool
) -> None:
    from sutradhara import retention
    from sutradhara.api import delivery_journey as journey
    from sutradhara.jobs.reconcilers.derivation import (
        derivation_entries_for_intake,
        make_target_key,
    )
    from tests.test_handover_gate import _profile
    from tests.test_retention import _add_condition

    _profile(monkeypatch)
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake, item = _s1_profile_delivery(
            session, monkeypatch, profile="seg-preview" if taken else "gate-test", released=True
        )
        key = make_target_key(item.id, "transcode")
        _add_condition(session, key, "blocked")
        if taken:
            _event(
                session,
                intake,
                action="staging_purge_held",
                detail={"reasons": ["handover-destination:taken"]},
            )
        else:
            _add_condition(session, make_target_key(item.id, "index"), "satisfied")
            _event(session, intake, action="handover_attempted")
            entries = derivation_entries_for_intake(
                session, intake, now=TIMES[7], with_deadline=False
            )
            transcode = next(
                entry
                for identifier, entry in entries
                if make_target_key(identifier, entry.job_kind) == key
            )
            assert transcode.params.get("mode") != "preview"
            assert any(fact.kind == "preview-v1" for fact in transcode.produces)
            print(
                "DELIV_S1_P48",
                json.dumps(
                    {
                        "gate_keys": [
                            make_target_key(identifier, entry.job_kind)
                            for identifier, entry in entries
                        ],
                        "transcode_key": key,
                    }
                ),
            )
        assert retention._obligated_profile_holds(session, intake) == []
        admitted: list[tuple[str, str, bool]] = []
        reduce_holds = journey._reduce_profile_holds

        def observe_admission(entries: Any, conditions: Any, **kwargs: Any) -> Any:
            admitted.extend(entries)
            return reduce_holds(entries, conditions, **kwargs)

        with monkeypatch.context() as traced:
            traced.setattr(journey, "_reduce_profile_holds", observe_admission)
            preview = journey._preview_facts(
                session,
                (intake,),
                now=TIMES[7],
                any_attempt=set() if taken else {"delivery"},
                step_four={"delivery"},
            )["delivery"]
        assert (key, "transcode", True) in admitted
        print("DELIV_S1_ADMITTED", json.dumps({"taken": taken, "entries": admitted}))
        assert preview.holds == ()
        assert preview.overlay == "preview_blocked"
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("needs_attention" if taken else "handing_over")
    assert row["stage_started_at"] == TIMES[5].isoformat()
    if taken:
        reason, action = TEXT["taken"]
        assert row["attention"] == {
            "code": "handover_held",
            "reason": reason,
            "next_action": action,
            "holds": ["handover-destination:taken"],
        }
    else:
        assert row["attention"] == {
            "code": "preview_blocked",
            "reason": "Previews for some files of this delivery could not be made.",
            "next_action": "Ask the archive administrator.",
            "holds": [],
        }


def test_s1_wire_stage_union(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.catalog.models import Bundle
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.reconcilers.derivation import make_target_key

    allowed = {
        None,
        "needs_attention",
        "waiting_to_batch",
        "in_batch",
        "writing",
        "waiting_retry",
        "on_tape",
        "tape_checked",
        "making_previews",
        "handing_over",
        "done",
    }
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        for expected in sorted(stage for stage in allowed if stage is not None):
            intake = _intake(session, expected)
            intake.registered_at = BASE
            if expected == "done":
                intake.retention_state = "handed_over"
                continue
            if expected == "handing_over":
                intake.retention_state = "released"
                intake.released_at = TIMES[4]
                _event(
                    session,
                    intake,
                    action="staging_purge_held",
                    detail={"reasons": ["handover-rename:EBUSY"]},
                )
                continue
            if expected == "needs_attention":
                intake.status = "quarantined"
                intake.quarantined_at = TIMES[1]
                continue
            if expected == "waiting_to_batch":
                continue
            item = _item(session, intake, expected + ".mov")
            status = (
                "open"
                if expected == "in_batch"
                else "flushing"
                if expected == "writing"
                else "sealed"
            )
            member = _s1_bundle(session, item, [pool], status=status)
            bundle = session.get(Bundle, member.bundle_id)
            if expected == "writing":
                _s1_job(session, bundle)
            if expected in {"on_tape", "tape_checked", "making_previews"}:
                copy = _s1_landed(session, monkeypatch, member, pool)
                if expected != "on_tape":
                    _receipt(session, copy, TIMES[3])
            if expected == "making_previews":
                session.add(
                    Job(
                        kind="transcode",
                        status="running",
                        attempts=1,
                        params={},
                        recon_domain="derivation",
                        recon_target_key=make_target_key(item.id, "transcode"),
                    )
                )
        plain = _intake(session, "untracked")
        plain.handover_team_root = None
    client = TestClient(make_api_app(api_engine))
    observed = set()
    for expected in allowed:
        row = _both(client, "untracked" if expected is None else expected)
        actual = row["journey_stage"]
        assert actual in allowed
        assert actual == expected
        observed.add(actual)
        assert row.keys() >= JOURNEY_KEYS
        if expected != "in_batch":
            assert row["stage_due_at"] is None
        assert row["copy_index"] is row["copy_count"] is None
        if expected not in {"making_previews", "handing_over"}:
            assert row["stage_detail"] is None
        if expected == "done":
            assert row["stage_started_at"] is None
    assert observed == allowed
    assert "waiting_for_tape" not in observed


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize(
    "case", ["open-checked", "held-unbatched", "mixed-classes", "missing-rule"]
)
def test_s1_mixed_original_cells(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, reverse: bool, case: str
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.registered_at = BASE
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        other_pool = (
            _add_pool(session, artifactclass="second", pool_id="b")
            if case == "mixed-classes"
            else pool
        )
        for index in [1, 0] if reverse else [0, 1]:
            artifactclass = (
                "second" if index == 1 and case in {"mixed-classes", "missing-rule"} else "original"
            )
            item = _item(session, intake, f"clip-{index}.mov", artifactclass=artifactclass)
            if index == 1 and case in {"held-unbatched", "missing-rule"}:
                continue
            status = (
                "open"
                if case == "open-checked" and index == 0
                else "held"
                if case == "held-unbatched"
                else "sealed"
            )
            target = pool if index == 0 else other_pool
            member = _s1_bundle(session, item, [target], status=status)
            if status == "open":
                session.get(Bundle, member.bundle_id).max_age_seconds = 10800
            if status == "sealed":
                _receipt(
                    session, _s1_landed(session, monkeypatch, member, target), TIMES[3 + index]
                )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    expected = {
        "open-checked": "in_batch",
        "held-unbatched": "needs_attention",
        "mixed-classes": "tape_checked",
        "missing-rule": "needs_attention",
    }[case]
    assert row["journey_stage"] == expected
    if case == "open-checked":
        assert row["stage_started_at"] == TIMES[1].isoformat()
        assert row["stage_due_at"] == TIMES[3].isoformat()
    elif case == "mixed-classes":
        assert row["stage_started_at"] == TIMES[4].isoformat()
    else:
        assert row["attention"]["code"] == (
            "batch_held_other" if case == "held-unbatched" else "no_tape_rule"
        )


@pytest.mark.parametrize("witness", ["repair", "conflict"])
def test_s1_older_relevant_work_beats_newer_open(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, witness: str
) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        old = _s1_bundle(session, item, [pool], identifier="old")
        _s1_bundle(session, item, [pool], status="open", identifier="new", opened_at=TIMES[5])
        job = _s1_job(session, session.get(Bundle, old.bundle_id), repair=True)
        issue = _s1_issue(session, monkeypatch, old, pool, job=job)
        if witness == "conflict":
            _s1_resolution(session, monkeypatch, issue, at=TIMES[4], outcome="conflict")
    _, cells, _ = _s1_cells(api_engine)
    assert cells[0].bundle_id == "old"
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("writing" if witness == "repair" else "needs_attention")
    assert row["stage_started_at"] == TIMES[3 if witness == "repair" else 4].isoformat()


@pytest.mark.parametrize("fault", [False, True])
def test_s1_preview_overlay_null_and_owned_fault(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, fault: bool
) -> None:
    from sutradhara.jobs.models import Job
    from sutradhara.jobs.reconcilers.derivation import make_target_key
    from tests.test_retention import _add_condition

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake, item = _s1_profile_delivery(session, monkeypatch)
        key = make_target_key(item.id, "transcode")
        _add_condition(session, key, "blocked")
        session.add(
            Job(
                kind="transcode",
                status="running",
                attempts=1,
                params={},
                recon_domain="derivation",
                recon_target_key=key,
            )
        )
        if fault:
            _member(session, item, status="held", quarantine=True)
        else:
            intake.handover_team_root = None
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == ("needs_attention" if fault else None)
    assert (row["attention"] or {}).get("code") == ("held_for_review" if fault else None)
    if fault:
        assert row["attention"]["holds"] == []


def test_s1_open_to_live_flush(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        bundle_id = bundle.id
        _s1_job(session, bundle, status="failed", started_at=TIMES[2], finished_at=TIMES[3])
    client = TestClient(make_api_app(api_engine))
    assert _both(client, "delivery")["attention"]["code"] == "batch_overdue"
    with session_scope(api_engine) as session:
        bundle = session.get(Bundle, bundle_id)
        bundle.status = "flushing"
        bundle.flushed_at = TIMES[4]
        _s1_job(session, bundle, started_at=TIMES[4])
    row = _both(client, "delivery")
    assert row["journey_stage"] == "writing"
    assert row["stage_started_at"] is row["stage_due_at"] is None
    assert row["copy_index"] is row["copy_count"] is None
    assert row["attention"] is None


@pytest.mark.parametrize("matching", [False, True])
def test_s1_unresolved_event_clock(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, matching: bool
) -> None:
    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.retention_state = "handover_unresolved"
        _event(
            session,
            intake,
            action="handover_unresolved",
            at=TIMES[4],
            operation="handover:delivery" if matching else "different:delivery",
        )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["journey_stage"] == "needs_attention"
    assert row["attention"]["code"] == "handover_unresolved"
    assert row["stage_started_at"] == (TIMES[4].isoformat() if matching else None)


def _mb_attempt(
    session: Any,
    job: Any,
    detail: Any,
    *,
    number: int = 1,
    outcome: str = "succeeded",
    at: dt.datetime = TIMES[6],
) -> Any:
    """Persist sweep evidence independently of the live Job's clocks/status."""
    from sutradhara.jobs.models import JobAttempt

    attempt = JobAttempt(
        job_id=job.id,
        job_kind=job.kind,
        attempt_number=number,
        outcome=outcome,
        started_at=at,
        finished_at=at + dt.timedelta(minutes=1),
        detail=detail,
    )
    session.add(attempt)
    session.flush()
    return attempt


def test_mb_three_batch_waiting(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    """A wrote, B is writing, C waits: a one-batch pass proves no C failure."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        intake = _intake(session)
        intake.registered_at = BASE
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        bundles = {}
        for name, status in (("A", "sealed"), ("B", "flushing"), ("C", "open")):
            item = _item(session, intake, f"{name}.mov")
            member = _s1_bundle(session, item, [pool], status=status, identifier=name)
            bundle = session.get(Bundle, name)
            bundle.max_age_seconds = 3600
            bundles[name] = bundle
            if name == "A":
                _tape_copy(session, member, pool)
        completed = _s1_job(
            session, bundles["A"], status="succeeded", started_at=TIMES[3], finished_at=TIMES[4]
        )
        _mb_attempt(
            session,
            completed,
            {"observations": [{"selected": ["A"], "flushed": ["A"], "failures": []}]},
        )
        _s1_job(session, bundles["B"], started_at=TIMES[5])
    before = _catalogue_snapshot(api_engine)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["attention"] is None
    assert row["journey_stage"] == "in_batch"
    _, cells, _ = _s1_cells(api_engine)
    assert {cell.bundle_id: (cell.kind, cell.code) for cell in cells} == {
        "A": ("written", None),
        "B": ("writing", None),
        "C": ("in_batch", None),
    }
    assert _catalogue_snapshot(api_engine) == before


@pytest.mark.parametrize("job_status", ["succeeded", "failed"])
@pytest.mark.parametrize(
    ("status", "clock"),
    [
        ("open", "after"),
        ("open", "before"),
        ("open", "unknown"),
        ("open", "overflow"),
        ("flushing", "after"),
        ("flushing", "before"),
        ("flushing", "unknown"),
    ],
)
def test_mb_selected_failure(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, job_status: str, status: str, clock: str
) -> None:
    """Selected failures need Job clocks but no due/claim-time prerequisites."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status=status)
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = {
            "after": 3600,
            "before": 8 * 3600,
            "unknown": 0,
            "overflow": 10**12,
        }[clock]
        if status == "flushing" and clock == "unknown":
            bundle.flushed_at = None
        job = _s1_job(
            session,
            bundle,
            status=job_status,
            started_at=TIMES[3] if clock == "after" else TIMES[1],
            finished_at=TIMES[5],
        )
        _mb_attempt(
            session,
            job,
            {
                "observations": [
                    {
                        "selected": [bundle.id],
                        "flushed": [],
                        "failures": [
                            {"id": bundle.id, "reason": "fixture failure", "kind": "flush"}
                        ],
                    }
                ]
            },
        )
        job_id = job.id
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["attention"] is not None
    assert row["attention"] == {
        "code": "batch_overdue",
        "reason": "A tape sweep failed before this batch was written.",
        "next_action": "Ask the archive administrator.",
        "holds": [],
    }
    assert row["journey_stage"] == "needs_attention"
    assert row["stage_started_at"] == TIMES[5].isoformat()
    assert row["stage_due_at"] is None
    _, cells, _ = _s1_cells(api_engine)
    assert (cells[0].witness_id, cells[0].time) == (job_id, TIMES[5])


def test_mb_selected_failure_recovery(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    """A later live claim and then checked placement supersede old sweep failure."""
    from sutradhara.catalog.models import Bundle, BundleMember, Pool

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 0
        job = _s1_job(session, bundle, status="succeeded", finished_at=TIMES[3])
        _mb_attempt(
            session,
            job,
            {
                "observations": [
                    {
                        "selected": [bundle.id],
                        "failures": [{"id": bundle.id}],
                        "flushed": [],
                    }
                ]
            },
        )
        bundle_id, member_id = bundle.id, member.id
    client = TestClient(make_api_app(api_engine))
    assert (_both(client, "delivery")["attention"] or {}).get("code") == "batch_overdue"
    with session_scope(api_engine) as session:
        bundle = session.get(Bundle, bundle_id)
        bundle.status, bundle.flushed_at = "flushing", TIMES[4]
        _s1_job(session, bundle, started_at=TIMES[4])
    row = _both(client, "delivery")
    assert row["attention"] is None
    assert row["journey_stage"] == "writing"
    with session_scope(api_engine) as session:
        bundle = session.get(Bundle, bundle_id)
        bundle.status, bundle.sealed_at = "sealed", TIMES[5]
        copy = _tape_copy(session, session.get(BundleMember, member_id), session.get(Pool, "a"))
        _receipt(session, copy, TIMES[6])
    row = _both(client, "delivery")
    assert row["attention"] is None
    assert row["journey_stage"] == "tape_checked"


@pytest.mark.parametrize("job_status", ["succeeded", "failed"])
@pytest.mark.parametrize("status", ["open", "flushing"])
@pytest.mark.parametrize(
    ("detail", "failed_fault", "succeeded_fault"),
    [
        pytest.param("absent", True, False, id="absent"),
        pytest.param({"observations": []}, True, False, id="empty-stream"),
        pytest.param(
            {"observations": [None, 42, "noise", {"other": []}]}, True, False, id="no-selection"
        ),
        pytest.param(
            {"observations": [{"selected": [], "failures": []}]}, False, False, id="empty-selection"
        ),
        pytest.param(
            {"observations": [{"selected": ["other"], "failures": []}]},
            False,
            False,
            id="other-batch",
        ),
        pytest.param(
            {
                "observations": [
                    {"selected": ["mb-target"], "failures": [], "flushed": ["mb-target"]}
                ]
            },
            False,
            False,
            id="flushed",
        ),
        pytest.param(
            {"observations": [{"selected": ["mb-target"], "failed": ["mb-target"]}]},
            False,
            False,
            id="failed-is-not-failures",
        ),
        pytest.param(
            {"observations": [{"selected": ["other"], "failures": [{"id": "mb-target"}]}]},
            False,
            False,
            id="failure-without-selection",
        ),
        pytest.param(
            {
                "observations": [
                    {
                        "selected": ["mb-target"],
                        "failures": [{"id": "mb-target"}],
                        "flushed": ["mb-target"],
                    }
                ]
            },
            True,
            True,
            id="no-flushed-veto",
        ),
    ],
)
def test_mb_observation_attribution(
    api_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
    job_status: str,
    status: str,
    detail: Any,
    failed_fault: bool,
    succeeded_fault: bool,
) -> None:
    """Known nonfailures never fall back to broad due-batch attention."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status=status, identifier="mb-target")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(session, bundle, status=job_status, started_at=TIMES[3], finished_at=TIMES[5])
        if detail != "absent":
            _mb_attempt(session, job, detail)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    fault = failed_fault if job_status == "failed" else succeeded_fault
    if fault:
        assert (row["attention"] or {}).get("code") == "batch_overdue"
        assert row["stage_started_at"] == TIMES[5].isoformat()
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == ("in_batch" if status == "open" else "waiting_retry")


@pytest.mark.parametrize(
    ("detail", "fault"),
    [
        (None, True),
        ([], True),
        ("unreadable detail", True),
        ({"observations": 42}, True),
        ({"observations": "unreadable stream"}, True),
        ({"observations": {"selected": ["mb-target"]}}, True),
        ({"observations": None}, True),
        ({"observations": [{"selected": None}]}, False),
        ({"observations": [{"selected": ["mb-target"], "failures": None}]}, False),
        ({"observations": [{"selected": ["mb-target"], "failures": "mb-target"}]}, False),
        ({"observations": [{"selected": ["mb-target"], "failures": [None, 1, {"id": 1}]}]}, False),
        ({"observations": [{"selected": "mb-target", "failures": [{"id": "mb-target"}]}]}, False),
    ],
)
def test_mb_unreadable_observations(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, detail: Any, fault: bool
) -> None:
    """Unreadable streams are absent; an existing selection dict stays present."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open", identifier="mb-target")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(session, bundle, status="failed", started_at=TIMES[3], finished_at=TIMES[5])
        _mb_attempt(session, job, detail)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    if fault:
        assert (row["attention"] or {}).get("code") == "batch_overdue"
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == "in_batch"


@pytest.mark.parametrize("evidence", ["absent", "selected-failure"])
@pytest.mark.parametrize(
    "exclude", ["absent", None, "listed", "invalid-string", 23, [23], ["other"]]
)
def test_mb_exclusion_controls(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, evidence: str, exclude: Any
) -> None:
    """Both warning paths retain exclusions, with affirmative unexcluded controls."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(
            session,
            bundle,
            status="failed" if evidence == "absent" else "succeeded",
            started_at=TIMES[3],
            finished_at=TIMES[5],
        )
        if exclude != "absent":
            job.params = {"exclude": [bundle.id] if exclude == "listed" else exclude}
        if evidence == "selected-failure":
            _mb_attempt(
                session,
                job,
                {
                    "observations": [
                        {
                            "selected": [bundle.id],
                            "failures": [{"id": bundle.id}],
                        }
                    ]
                },
            )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    if exclude is None or exclude == "absent" or exclude == ["other"]:
        assert (row["attention"] or {}).get("code") == "batch_overdue"
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == "in_batch"


@pytest.mark.parametrize(
    ("status", "guard", "fault"),
    [
        ("open", "after", True),
        ("open", "now-equal", False),
        ("open", "future", False),
        ("open", "zero-age", False),
        ("open", "overflow", False),
        ("flushing", "after", True),
        ("flushing", "no-flush-clock", False),
        ("flushing", "live", False),
    ],
)
def test_mb_fallback_clock_guards(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, status: str, guard: str, fault: bool
) -> None:
    """Failed/no-selection still requires the old interval and claim evidence."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch, TIMES[2] if guard == "now-equal" else TIMES[7])
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status=status)
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = {"zero-age": 0, "future": 8 * 3600, "overflow": 10**12}.get(
            guard, 7200
        )
        if guard == "no-flush-clock":
            bundle.flushed_at = None
        if guard == "live":
            _s1_job(session, bundle, started_at=TIMES[4])
        # A future Job clock isolates now > due from the strict Job start guard.
        _s1_job(session, bundle, status="failed", started_at=TIMES[3], finished_at=TIMES[5])
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    if fault:
        assert (row["attention"] or {}).get("code") == "batch_overdue"
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == (
            "writing" if guard == "live" else "in_batch" if status == "open" else "waiting_retry"
        )


@pytest.mark.parametrize(
    ("case", "job_status", "fault"),
    [
        ("newest-clear", "failed", False),
        ("newest-failed", "succeeded", True),
        ("last-clear", "failed", False),
        ("last-failed", "succeeded", True),
        ("newest-absent", "succeeded", False),
        ("newest-unreadable", "failed", True),
        ("newest-empty", "failed", False),
        ("last-empty", "failed", False),
    ],
)
def test_mb_selection_reader_order(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, case: str, job_status: str, fault: bool
) -> None:
    """Disagreeing persisted attempts/observations pin P15's two ordering rules."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(session, bundle, status=job_status, started_at=TIMES[3], finished_at=TIMES[5])
        failure = {"selected": [bundle.id], "failures": [{"id": bundle.id}]}
        clear = {"selected": ["other"], "failures": []}
        empty = {"selected": [], "failures": []}
        histories = {
            "newest-clear": [{"observations": [failure]}, {"observations": [clear]}],
            "newest-failed": [{"observations": [clear]}, {"observations": [failure]}],
            "last-clear": [{"observations": [failure, None, clear, {"noise": 1}]}],
            "last-failed": [{"observations": [clear, 42, failure, {"noise": 1}]}],
            "newest-absent": [{"observations": [failure]}, {"observations": [{"noise": 1}]}],
            "newest-unreadable": [{"observations": [clear]}, {"observations": 42}],
            "newest-empty": [{"observations": [failure]}, {"observations": [empty]}],
            "last-empty": [{"observations": [failure, empty]}],
        }
        for index, detail in enumerate(histories[case]):
            _mb_attempt(
                session,
                job,
                detail,
                number=9 - index,
                outcome="cancelled",
                at=TIMES[6] if index == 0 else BASE,
            )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    if fault:
        assert (row["attention"] or {}).get("code") == "batch_overdue"
        assert row["stage_started_at"] == TIMES[5].isoformat()
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == "in_batch"


@pytest.mark.parametrize("tied", [False, True])
def test_mb_job_witness_order(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, tied: bool
) -> None:
    """Attempt clocks never choose the witness; equal Job finishes prefer lower id."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        jobs = []
        for finish, attempt_at in (
            (TIMES[4], TIMES[7]),
            (TIMES[5], BASE),
            (TIMES[5] if tied else TIMES[4], TIMES[6]),
        ):
            job = _s1_job(
                session, bundle, status="succeeded", started_at=TIMES[3], finished_at=finish
            )
            _mb_attempt(
                session,
                job,
                {
                    "observations": [
                        {
                            "selected": [bundle.id],
                            "failures": [{"id": bundle.id}],
                        }
                    ]
                },
                at=attempt_at,
            )
            jobs.append(job.id)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert (row["attention"] or {}).get("code") == "batch_overdue"
    assert row["stage_started_at"] == TIMES[5].isoformat()
    _, cells, _ = _s1_cells(api_engine)
    assert (cells[0].witness_id, cells[0].time) == (jobs[1], TIMES[5])


@pytest.mark.parametrize("guard", ["running", "pending", "cancelled", "no-start", "no-finish"])
def test_mb_selected_failure_common_guards(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, guard: str
) -> None:
    """Even recorded selected failure cannot turn unfinished Jobs into witnesses."""
    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status="open")
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(
            session,
            bundle,
            status=guard if guard in {"running", "pending", "cancelled"} else "failed",
            started_at=TIMES[3],
            finished_at=TIMES[5],
        )
        if guard == "no-start":
            job.started_at = None
        if guard == "no-finish":
            job.finished_at = None
        _mb_attempt(
            session,
            job,
            {
                "observations": [
                    {
                        "selected": [bundle.id],
                        "failures": [{"id": bundle.id}],
                    }
                ]
            },
        )
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    assert row["attention"] is None
    assert row["journey_stage"] == "in_batch"


def test_mb_attempts_are_batched(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    """Ten and fifty deliveries/sweep Jobs each use one attempt-history query."""
    from sqlalchemy import event

    from sutradhara.catalog.models import Bundle

    _s1_now(monkeypatch)
    with session_scope(api_engine) as session:
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        for index in range(50):
            item = _item(session, _intake(session, f"mb-{index:02}"), f"clip-{index}.mov")
            member = _s1_bundle(session, item, [pool], status="flushing")
            bundle = session.get(Bundle, member.bundle_id)
            bundle.max_age_seconds = 3600
            job = _s1_job(
                session, bundle, status="succeeded", started_at=TIMES[3], finished_at=TIMES[5]
            )
            _mb_attempt(session, job, {"observations": [{"selected": [], "failures": []}]})
    statements = []

    def count(_conn: Any, _cursor: Any, statement: str, *_args: Any) -> None:
        if "from job_attempt" in statement.lower():
            statements.append(statement)

    event.listen(api_engine, "before_cursor_execute", count)
    try:
        client = TestClient(make_api_app(api_engine))
        for limit in (10, 50):
            statements.clear()
            response = client.get(f"/api/ui/intakes?limit={limit}", headers=auth_headers("viewer"))
            assert response.status_code == 200
            rows = response.json()["intakes"]
            assert len(rows) == limit
            assert all(row["attention"] is None for row in rows)
            assert len(statements) == 1, statements
    finally:
        event.remove(api_engine, "before_cursor_execute", count)


@pytest.mark.parametrize("status", ["open", "flushing"])
@pytest.mark.parametrize("case", ["past", "boundary", "live", "sweep"])
def test_bs_age_backstop_routes(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, status: str, case: str
) -> None:
    """Both GETs distinguish old waiting from sweep failure and preserve live work."""
    from sutradhara.catalog.models import Bundle

    cutoff = BASE + dt.timedelta(hours=25)  # Due at hour one, then the 24-hour backstop.
    now = cutoff if case == "boundary" else cutoff + dt.timedelta(microseconds=1)
    _s1_now(monkeypatch, now)
    with session_scope(api_engine) as session:
        item = _item(session, _intake(session), "clip.mov")
        pool = _add_pool(session, artifactclass="original", pool_id="a")
        member = _s1_bundle(session, item, [pool], status=status)
        bundle = session.get(Bundle, member.bundle_id)
        bundle.max_age_seconds = 3600
        job = _s1_job(
            session, bundle, status="succeeded", started_at=TIMES[3], finished_at=TIMES[5]
        )
        if case == "live":
            _s1_job(session, bundle, started_at=TIMES[6])
        if case == "sweep":
            _mb_attempt(
                session,
                job,
                {
                    "observations": [
                        {
                            "selected": [bundle.id],
                            "failures": [{"id": bundle.id}],
                        }
                    ]
                },
            )
        job_id = job.id
    before = _catalogue_snapshot(api_engine)
    row = _both(TestClient(make_api_app(api_engine)), "delivery")
    if case in {"past", "sweep"}:
        assert row["attention"] == {
            "code": "batch_overdue",
            "reason": "Waiting for tape for over a day."
            if case == "past"
            else "A tape sweep failed before this batch was written.",
            "next_action": "Ask the archive administrator.",
            "holds": [],
        }
        assert row["journey_stage"] == "needs_attention"
        expected_time = cutoff if case == "past" else TIMES[5]
        assert row["stage_started_at"] == expected_time.isoformat()
        assert row["stage_due_at"] is None
        _, cells, _ = _s1_cells(api_engine, now=now)
        assert (cells[0].time, cells[0].witness_id) == (
            expected_time,
            None if case == "past" else job_id,
        )
    else:
        assert row["attention"] is None
        assert row["journey_stage"] == (
            "in_batch" if status == "open" else "writing" if case == "live" else "waiting_retry"
        )
    assert _catalogue_snapshot(api_engine) == before
