"""Whole-catalogue journey filters for the console intake list (order U3-S4).

Real catalogue rows cover late attention and preview overlays. A git-show base
route supplies the unfiltered byte/SQL oracle without copying its implementation.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event

from sutradhara import retention
from sutradhara.api import delivery_journey, routes_intake_archive
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import IntakeStatus, RetentionState
from sutradhara.jobs.models import ReconciliationCondition
from sutradhara.jobs.reconcilers.derivation import make_target_key
from tests.api.conftest import auth_headers, make_api_app, seed_artifactclass
from tests.api.test_intake_archive_readmodel import _add_asset, _add_intake, _add_item, _digest

STAGES = (
    "copying_in",
    "checking",
    "waiting_to_batch",
    "in_batch",
    "writing",
    "waiting_retry",
    "on_tape",
    "tape_checked",
    "making_previews",
    "handing_over",
    "done",
    "needs_attention",
    "not_tracked",
)


@pytest.fixture
def catalogue(api_engine: Engine, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """Place tracked and untracked rows ahead of two older quarantined deliveries."""
    now = dt.datetime.now(dt.UTC)
    monkeypatch.setattr(retention, "_utcnow", lambda: now)
    monkeypatch.setattr(delivery_journey, "_utcnow", lambda: now)
    seed_artifactclass(api_engine, "pre-archive-backup")
    with session_scope(api_engine) as session:
        for identifier, age, status, state, tracked in (
            ("new-null", 0, IntakeStatus.REGISTERED, RetentionState.HELD, False),
            ("new-done", 1, IntakeStatus.REGISTERED, RetentionState.HANDED_OVER, True),
            ("waiting-b", 2, IntakeStatus.REGISTERED, RetentionState.HELD, True),
            ("waiting-a", 2, IntakeStatus.REGISTERED, RetentionState.HELD, True),
            ("overlay", 3, IntakeStatus.REGISTERED, RetentionState.HANDED_OVER, True),
            ("attention-recent", 4, IntakeStatus.QUARANTINED, RetentionState.HELD, False),
            ("attention-old", 10, IntakeStatus.QUARANTINED, RetentionState.HELD, False),
        ):
            intake = _add_intake(
                session,
                identifier,
                artifactclass="pre-archive-backup",
                created_at=now - dt.timedelta(days=age),
                status=status,
            )
            intake.retention_state = state
            intake.handover_team_root = "/team" if tracked else None
            if status == IntakeStatus.QUARANTINED:
                intake.quarantined_at = intake.created_at
            if identifier == "overlay":
                intake.requested_profile = "seg-preview"
                digest = _digest("overlay.mov")
                _add_asset(session, digest, size=2_000_000)
                item = _add_item(
                    session,
                    intake_id=identifier,
                    digest=digest,
                    artifactclass=intake.artifactclass,
                    virtual_path="overlay.mov",
                    as_received_path="overlay.mov",
                    created_at=intake.created_at,
                )
                session.add(
                    ReconciliationCondition(
                        domain="derivation",
                        target_key=make_target_key(item.id, "transcode"),
                        observed_state="missing",
                        condition="blocked",
                    )
                )
    with TestClient(make_api_app(api_engine)) as client:
        yield client


def _get(client: TestClient, query: str = "") -> dict[str, Any]:
    response = client.get(f"/api/ui/intakes{query}", headers=auth_headers("viewer"))
    assert response.status_code == 200, response.text
    return response.json()


def _ids(body: dict[str, Any]) -> list[str]:
    return [row["intake_id"] for row in body["intakes"]]


def test_older_attention_is_filtered_before_limit(catalogue: TestClient) -> None:
    """The newest page hides all attention; filtering must search beyond that page."""
    assert _ids(_get(catalogue, "?limit=2")) == ["new-null", "new-done"]
    body = _get(catalogue, "?journey_stage=needs_attention&limit=2")
    assert _ids(body) == ["overlay", "attention-recent"]
    assert body["total"] == 3
    assert body["truncated"] is True
    body = _get(catalogue, "?journey_stage=needs_attention&limit=3")
    assert _ids(body) == ["overlay", "attention-recent", "attention-old"]
    assert body["total"] == 3
    assert body["truncated"] is False


def test_attention_overlay_matches_even_when_stage_is_done(catalogue: TestClient) -> None:
    body = _get(catalogue, "?journey_stage=needs_attention")
    assert _ids(body) == ["overlay", "attention-recent", "attention-old"]
    assert body["total"] == 3
    assert body["truncated"] is False
    overlay = body["intakes"][0]
    assert overlay["journey_stage"] == "done"
    assert overlay["attention"]["code"] == "preview_blocked"


def test_not_tracked_matches_null(catalogue: TestClient) -> None:
    body = _get(catalogue, "?journey_stage=not_tracked")
    assert _ids(body) == ["new-null"]
    assert body["intakes"][0]["journey_stage"] is None
    assert body["total"] == 1
    assert body["truncated"] is False


def test_exact_stage_and_newest_first_tie_order(catalogue: TestClient) -> None:
    body = _get(catalogue, "?journey_stage=waiting_to_batch&limit=1")
    assert _ids(body) == ["waiting-b"]
    assert body["intakes"][0]["journey_stage"] == "waiting_to_batch"
    assert body["total"] == 2
    assert body["truncated"] is True


def test_journey_combines_with_days(catalogue: TestClient) -> None:
    body = _get(catalogue, "?journey_stage=needs_attention&days=7")
    assert _ids(body) == ["overlay", "attention-recent"]
    assert body["total"] == 2
    assert body["truncated"] is False


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("status=registered", ["overlay"]),
        ("stage=registered_unarchived", ["overlay"]),
        ("stage=archived", []),
    ],
)
def test_journey_combines_with_stored_filters(
    catalogue: TestClient, query: str, expected: list[str]
) -> None:
    body = _get(catalogue, f"?journey_stage=needs_attention&{query}&limit=1")
    assert _ids(body) == expected
    assert body["total"] == len(expected)
    assert body["truncated"] is False


def test_every_filter_uses_emitted_fields(
    catalogue: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The route matches the payload contract, including an empty non-null attention."""
    project = routes_intake_archive._journey_payloads
    for selected in STAGES:

        def emitted(session: Any, intakes: Any, selected: str = selected) -> Any:
            journeys = project(session, intakes)
            for intake_id, journey in journeys.items():
                journey.fields["journey_stage"] = (
                    (None if selected == "not_tracked" else selected)
                    if intake_id == "attention-old"
                    else "done"
                    if selected != "done"
                    else "writing"
                )
                journey.fields["attention"] = None
                if selected == "needs_attention" and intake_id == "attention-old":
                    journey.fields["journey_stage"] = "done"
                    journey.fields["attention"] = {}
            return journeys

        monkeypatch.setattr(routes_intake_archive, "_journey_payloads", emitted)
        body = _get(catalogue, f"?journey_stage={selected}&limit=1")
        assert _ids(body) == ["attention-old"], selected
        assert body["total"] == 1
        assert body["truncated"] is False


@pytest.mark.parametrize("value", ["unknown", "DONE", "null"])
def test_bad_journey_stage_is_bad_request(catalogue: TestClient, value: str) -> None:
    response = catalogue.get(
        "/api/ui/intakes", params={"journey_stage": value}, headers=auth_headers("viewer")
    )
    assert response.status_code == 400
    assert response.json()["detail"] == {
        "error": "bad_request",
        "detail": f"unknown journey_stage {value!r}",
    }


def test_only_returned_rows_get_full_payloads(
    catalogue: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = routes_intake_archive._journey_payloads
    novelty = routes_intake_archive.novelty_summaries
    render = routes_intake_archive._intake_payload
    batches: list[list[str]] = []
    novel: list[list[str]] = []
    rendered: list[str] = []
    computed: dict[str, Any] = {}

    def journeys(session: Any, intakes: Any) -> Any:
        batches.append([intake.intake_id for intake in intakes])
        computed.update(project(session, intakes))
        return computed

    def summaries(session: Any, ids: list[str]) -> Any:
        novel.append(ids)
        return novelty(session, ids)

    def payload(session: Any, intake: Any, **kwargs: Any) -> Any:
        rendered.append(intake.intake_id)
        assert kwargs["journey"] is computed[intake.intake_id]
        return render(session, intake, **kwargs)

    monkeypatch.setattr(routes_intake_archive, "_journey_payloads", journeys)
    monkeypatch.setattr(routes_intake_archive, "novelty_summaries", summaries)
    monkeypatch.setattr(routes_intake_archive, "_intake_payload", payload)
    body = _get(catalogue, "?journey_stage=needs_attention&days=7&limit=1")
    assert _ids(body) == ["overlay"]
    assert body["total"] == 2
    assert batches == [
        ["new-null", "new-done", "waiting-b", "waiting-a", "overlay", "attention-recent"]
    ]
    assert novel == [["overlay"]]
    assert rendered == ["overlay"]


def test_unfiltered_bytes_and_sql_equal_base(
    catalogue: TestClient, api_engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Compare HTTP bytes and ordered SQL/parameters with the untouched base module."""
    snapshot = tmp_path / "base_routes.py"
    snapshot.write_bytes(
        subprocess.check_output(
            ["git", "show", "a132c06:src/sutradhara/api/routes_intake_archive.py"],
            cwd=Path(__file__).resolve().parents[2],
        )
    )
    name = "_u3_s4_base_routes"
    spec = importlib.util.spec_from_file_location(name, snapshot)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, name, module)
    spec.loader.exec_module(module)
    app = make_api_app(api_engine)
    app.router.routes = [
        route for route in app.router.routes if getattr(route, "path", None) != "/api/ui/intakes"
    ]
    app.router.routes.extend(
        route for route in module.router.routes if route.path == "/api/ui/intakes"
    )
    statements: list[tuple[str, Any]] = []

    def record(conn: Any, cursor: Any, sql: str, params: Any, context: Any, many: bool) -> None:
        statements.append((sql, params))

    event.listen(api_engine, "before_cursor_execute", record)
    try:
        with TestClient(app) as base:
            for query in ("", "?limit=2", "?limit=999", "?status=quarantined", "?stage=archived"):
                statements.clear()
                expected = base.get(f"/api/ui/intakes{query}", headers=auth_headers("viewer"))
                base_sql = list(statements)
                statements.clear()
                actual = catalogue.get(f"/api/ui/intakes{query}", headers=auth_headers("viewer"))
                assert actual.status_code == expected.status_code == 200
                assert actual.content == expected.content, query
                assert statements == base_sql, query
    finally:
        event.remove(api_engine, "before_cursor_execute", record)
