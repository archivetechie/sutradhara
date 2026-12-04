"""HTTP tests for ``GET /api/activity`` on the operator-console API."""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine

from sutradhara.catalog.session import session_scope
from sutradhara.grpc import store as grpc_store
from tests.api.conftest import auth_headers, make_api_app

BERLIN_SUMMER = dt.timezone(dt.timedelta(hours=2))


@pytest.fixture(autouse=True)
def _pin_activity_landing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "activity-landing"
    root.mkdir()
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(root))


def test_activity_route_viewer_gets_contract_shape(api_engine: Engine, tmp_path: Path) -> None:
    now = dt.datetime(2026, 7, 2, 12, 0, tzinfo=BERLIN_SUMMER)
    _insert_intake(
        api_engine,
        tmp_path,
        intake_id="intake-1",
        operator="ada",
        device_id="mac-1",
        card_id="card-1",
        source_ref="DCIM/100APPLE",
        label="Morning shoot",
        state="committed",
        created_at=dt.datetime(2026, 7, 2, 7, 0, tzinfo=dt.UTC),
    )
    _write_receipts(tmp_path, "intake-1", [5])
    _write_marker(
        tmp_path,
        "intake-1",
        "intake.verified.json",
        {"status": "registered", "registered_at": "2026-07-02T08:30:00+00:00"},
    )
    app = make_api_app(api_engine)
    app.state.activity_now = now
    client = TestClient(app)

    response = client.get("/api/activity", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert response.json() == {
        "summary": {
            "receivesToday": 1,
            "bytesVerifiedToday": 5,
            "openDiscrepancies": 0,
        },
        "intakes": [
            {
                "intakeId": "intake-1",
                "batchLabel": "Morning shoot",
                "sourceLabel": "card-1",
                "deviceId": "mac-1",
                "operator": "ada",
                "artifactclass": "s-masters",
                "status": "verified",
                "startedAt": "2026-07-02T07:00:00+00:00",
                "completedAt": "2026-07-02T08:30:00+00:00",
                "bytesTotal": 5,
                "bytesReceived": 5,
                "errors": [],
                "journeyStage": None,
                "progress": None,
                "checkPass": None,
                "attention": None,
            }
        ],
    }


def test_activity_route_requires_view_capability(api_engine: Engine) -> None:
    app = make_api_app(api_engine)
    app.state.activity_now = dt.datetime(2026, 7, 2, 12, 0, tzinfo=BERLIN_SUMMER)
    client = TestClient(app)

    response = client.get(
        "/api/activity",
        headers={
            "X-Authentik-Username": "ada",
            "X-Authentik-Name": "Ada Operator",
            "X-Authentik-Groups": "",
        },
    )

    assert response.status_code == 403
    assert response.json() == {"error": "forbidden", "detail": "operator has no sutradhara role"}


def test_activity_route_validates_days_range(api_engine: Engine) -> None:
    app = make_api_app(api_engine)
    app.state.activity_now = dt.datetime(2026, 7, 2, 12, 0, tzinfo=BERLIN_SUMMER)
    client = TestClient(app)

    too_low = client.get("/api/activity", headers=auth_headers("viewer"), params={"days": 0})
    too_high = client.get("/api/activity", headers=auth_headers("viewer"), params={"days": 31})

    assert too_low.status_code == 400
    assert too_low.json() == {"error": "bad_request", "detail": "days must be between 1 and 30"}
    assert too_high.status_code == 400
    assert too_high.json() == {"error": "bad_request", "detail": "days must be between 1 and 30"}


def test_activity_route_is_cross_operator_read_model(
    api_engine: Engine,
    tmp_path: Path,
) -> None:
    now = dt.datetime(2026, 7, 2, 12, 0, tzinfo=BERLIN_SUMMER)
    _insert_intake(
        api_engine,
        tmp_path,
        intake_id="ada-intake",
        operator="ada",
        created_at=dt.datetime(2026, 7, 2, 7, 0, tzinfo=dt.UTC),
    )
    _insert_intake(
        api_engine,
        tmp_path,
        intake_id="other-intake",
        operator="other",
        device_id="mac-2",
        card_id="card-2",
        created_at=dt.datetime(2026, 7, 2, 8, 0, tzinfo=dt.UTC),
    )
    app = make_api_app(api_engine)
    app.state.activity_now = now
    client = TestClient(app)

    response = client.get("/api/activity", headers=auth_headers("viewer"))

    assert response.status_code == 200
    assert {row["operator"] for row in response.json()["intakes"]} == {"ada", "other"}


def _insert_intake(
    engine: Engine,
    landing_root: Path,
    *,
    intake_id: str,
    operator: str = "ada",
    device_id: str = "mac-1",
    card_id: str | None = "card-1",
    source_kind: str = "card",
    source_ref: str | None = "card-1",
    label: str | None = "Batch",
    artifactclass: str = "s-masters",
    state: str = "streaming",
    created_at: dt.datetime,
) -> None:
    with session_scope(engine) as session:
        row = grpc_store.insert_intake(
            session,
            intake_id=intake_id,
            operator=operator,
            device_id=device_id,
            idempotency_key=f"key-{intake_id}",
            source_plan_digest=f"{intake_id}".encode().hex().ljust(64, "0")[:64],
            artifactclass=artifactclass,
            source_kind=source_kind,
            source_ref=source_ref,
            label=label,
            landing_root=str(landing_root),
        )
        row.state = state
        row.card_id = card_id
        row.created_at = created_at
        row.updated_at = created_at + dt.timedelta(minutes=10)


def _write_receipts(landing_root: Path, intake_id: str, sizes: list[int]) -> None:
    intake_dir = landing_root / intake_id
    intake_dir.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(
            {
                "relpath": f"clip-{index}.mov",
                "server_sha256": f"{index}".zfill(64),
                "bytes": size,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        for index, size in enumerate(sizes)
    ]
    (intake_dir / "receive-receipts.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_marker(
    landing_root: Path,
    intake_id: str,
    marker_name: str,
    payload: dict[str, object],
) -> None:
    intake_dir = landing_root / intake_id
    intake_dir.mkdir(parents=True, exist_ok=True)
    (intake_dir / marker_name).write_text(json.dumps(payload), encoding="utf-8")


def test_activity_progress_for_every_viewer(
    api_engine: Engine, tmp_path: Path, monkeypatch
) -> None:
    """Live cross-operator progress matches the owner route without its host path."""
    from sutradhara.api import activity
    from sutradhara.catalog.models import Intake
    from sutradhara.grpc.progress import ReceiveProgressRegistry
    from sutradhara.verification_progress import (
        VERIFICATION_PROGRESS_NAME,
        write_verification_progress,
    )

    app = make_api_app(api_engine)
    now = dt.datetime(2026, 12, 1, 12, tzinfo=dt.UTC)
    app.state.activity_now = now
    registry = ReceiveProgressRegistry()
    app.state.grpc_progress_registry = registry
    active = {
        "stream": "streaming",
        "commit": "committing",
        "check": "committed",
        "zero": "committed",
        "admitted": "committed",
    }
    for identifier, state in active.items():
        _insert_intake(
            api_engine,
            tmp_path,
            intake_id=identifier,
            operator="other",
            state=state,
            source_ref=None,
            created_at=now - dt.timedelta(minutes=1),
        )
    for identifier in ("stream", "commit"):
        registry.start(identifier, planned_bytes_total=100)
        registry.update_file(
            identifier, relpath="private/card/clip.mov", bytes_received=25, bytes_total=100
        )
    _write_receipts(tmp_path, "check", [5, 7])
    write_verification_progress(
        tmp_path / "check", state="running", bytes_verified=6, bytes_total=24
    )
    _write_receipts(tmp_path, "zero", [0])
    (tmp_path / "zero" / VERIFICATION_PROGRESS_NAME).write_text("{}", encoding="utf-8")
    with session_scope(api_engine) as session:
        session.add(
            Intake(
                intake_id="admitted",
                operator="other",
                source_kind="card",
                artifactclass="s-masters",
                status="registered",
                registered_at=now,
            )
        )
        for index in range(201):
            row = grpc_store.insert_intake(
                session,
                intake_id=f"filler-{index:03}",
                operator="other",
                device_id="test-device",
                idempotency_key=f"fill-{index}",
                source_plan_digest="0" * 64,
                artifactclass="s-masters",
                source_kind="card",
                source_ref=None,
                label=None,
                landing_root=str(tmp_path),
            )
            row.state = "aborted"
            row.created_at = now - dt.timedelta(hours=1)
    terminal = {
        "verified": "committed",
        "quarantined": "committed",
        "discrepancy": "committed",
        "aborted": "aborted",
    }
    for identifier, state in terminal.items():
        _insert_intake(
            api_engine,
            tmp_path,
            intake_id=identifier,
            operator="other",
            state=state,
            source_ref=None,
            created_at=now,
        )
        if identifier != "aborted":
            _write_marker(tmp_path, identifier, f"intake.{identifier}.json", {"status": identifier})
    _insert_intake(
        api_engine,
        tmp_path,
        intake_id="capped",
        operator="other",
        created_at=now - dt.timedelta(hours=2),
    )
    registry.start("capped", planned_bytes_total=100)
    registry.update_file("capped", relpath="hidden.mov", bytes_received=50, bytes_total=100)
    original_progress = activity._receive_progress_payload
    progress_calls = []

    def recorded_progress(row, status, progress_registry):
        progress_calls.append(row.intake_id)
        return original_progress(row, status, progress_registry)

    monkeypatch.setattr(activity, "_receive_progress_payload", recorded_progress)
    client = TestClient(app)
    response = client.get("/api/activity", headers=auth_headers("viewer"))
    assert response.status_code == 200
    rows = {row["intakeId"]: row for row in response.json()["intakes"]}
    # First assertion detects loss of the live registry in the prescribed mutation.
    assert rows["stream"]["progress"]["bytesReceived"] == 25
    assert rows["commit"]["progress"]["bytesReceived"] == 25
    keys = {"bytesReceived", "bytesTotal", "verificationBytesVerified", "verificationBytesTotal"}
    own = client.get(
        "/api/intake/stream/status",
        headers={**auth_headers("operator"), "X-Authentik-Username": "other"},
    )
    assert own.status_code == 200
    assert rows["stream"]["progress"] == {key: own.json()[key] for key in keys}
    assert (
        client.get("/api/intake/stream/status", headers=auth_headers("viewer")).status_code == 403
    )
    assert rows["stream"]["journeyStage"] == rows["commit"]["journeyStage"] == "copying_in"
    assert rows["stream"]["progress"] == {
        "bytesReceived": 25,
        "bytesTotal": 100,
        "verificationBytesVerified": None,
        "verificationBytesTotal": None,
    }
    assert rows["check"]["status"] == "verifying"
    assert rows["check"]["journeyStage"] == "checking"
    assert rows["check"]["progress"] == {
        "bytesReceived": 12,
        "bytesTotal": 12,
        "verificationBytesVerified": 6,
        "verificationBytesTotal": 24,
    }
    assert rows["zero"]["progress"] == dict.fromkeys(keys, 0)
    assert rows["admitted"]["status"] == "verifying"
    assert rows["admitted"]["journeyStage"] == "checking"
    assert rows["admitted"]["progress"] == dict.fromkeys(keys)
    catalogue = client.get("/api/ui/intakes", headers=auth_headers("viewer"))
    assert catalogue.status_code == 200
    admitted = next(row for row in catalogue.json()["intakes"] if row["intake_id"] == "admitted")
    # Presence in the catalogue governs even with null journey_stage, before its marker exists.
    assert admitted["status"] == "registered"
    assert admitted["journey_stage"] is None
    for identifier in terminal:
        assert rows[identifier]["journeyStage"] is None
        assert rows[identifier]["progress"] is None
    assert len(rows) == 200
    assert "capped" not in rows
    assert set(progress_calls) == set(active)
    assert len(progress_calls) == len(active)
    for identifier in active:
        progress = rows[identifier]["progress"]
        assert set(progress) == keys
        assert all(value is None or type(value) is int for value in progress.values())
        assert str(tmp_path) not in json.dumps(progress)
        assert "private/card" not in json.dumps(progress)
    assert response.json()["summary"] == {
        "receivesToday": 211,
        "bytesVerifiedToday": None,
        "openDiscrepancies": 2,
    }
