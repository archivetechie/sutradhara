"""HTTP proofs of catalogue journey evidence, precedence, and disclosure boundaries."""

from __future__ import annotations

import datetime as dt
import json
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
from tests.test_occurrence_coverage import _copy, _intake, _item, _member, _receipt
from tests.test_retention import _add_pool

BASE = dt.datetime(2026, 12, 1, tzinfo=dt.UTC)
TIMES = [BASE + dt.timedelta(hours=i) for i in range(8)]
JOURNEY_KEYS = {
    "journey_stage",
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


def _both(client: TestClient, intake_id: str) -> dict[str, Any]:
    listing = client.get("/api/ui/intakes?limit=200", headers=auth_headers("viewer"))
    detail = client.get(f"/api/ui/intakes/{intake_id}", headers=auth_headers("viewer"))
    assert listing.status_code == detail.status_code == 200
    row = next(row for row in listing.json()["intakes"] if row["intake_id"] == intake_id)
    assert {key: row[key] for key in JOURNEY_KEYS} == {
        key: detail.json()[key] for key in JOURNEY_KEYS
    }
    return row


@pytest.mark.parametrize(
    ("case", "stage", "code", "cover", "clean"),
    [
        ("plain", None, None, False, False),
        ("waiting", "waiting_for_tape", None, False, False),
        ("written", "on_tape", None, True, False),
        ("checked", "tape_checked", None, True, True),
        ("released", "on_tape", None, True, False),
        ("released-held", "needs_attention", "handover_held", True, False),
        ("held-EBUSY", "needs_attention", "handover_held", True, False),
        ("held-EACCES", "needs_attention", "handover_held", True, False),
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
        if cover:
            pool = _add_pool(
                session, artifactclass="original", pool_id="tape", kind=BackendKind.REM_TAPE
            )
            item = _item(session, intake, "clip.mov")
            copy = _tape_copy(session, _member(session, item), pool)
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
            if code == "handover_held":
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
    assert row["tape_written_at"] == (TIMES[2].isoformat() if cover else None)
    assert row["tape_checked_at"] == (TIMES[3].isoformat() if clean else None)
    assert row["tape_media_ids"] == (["tape-a"] if cover else [])
    history = []
    if case.startswith("quarantine"):
        history.append({"kind": "check_failed", "at": TIMES[1].isoformat()})
    elif case not in {"receiving", "verifying"}:
        history.append({"kind": "checked", "at": TIMES[1].isoformat()})
    if cover:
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
                assert row["journey_stage"] == ("tape_checked" if covered else "waiting_for_tape")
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
        copy = _tape_copy(session, _member(session, _item(session, intake, "clip.mov")), pool)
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
