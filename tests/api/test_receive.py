"""End-to-end receive route tests with injected Authentik headers."""

from __future__ import annotations

import datetime as dt
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select

from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import session_scope
from sutradhara_receive import core as receive_core
from tests.api.conftest import make_api_app, post_headers


def test_viewer_cannot_post_receive(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _prepare_roots(tmp_path, monkeypatch)
    client = TestClient(make_api_app(api_engine))

    response = client.post(
        "/api/receive",
        headers=post_headers("viewer"),
        json={
            "sourceId": "card-a",
            "landingId": "main",
            "artifactclass": "s-masters",
            "idempotencyKey": str(uuid4()),
        },
    )

    assert response.status_code == 403
    assert response.json()["error"] == "forbidden"


def test_operator_receive_stamps_header_operator_and_ignores_body_operator(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _prepare_roots(tmp_path, monkeypatch)
    client = TestClient(make_api_app(api_engine))

    response = client.post(
        "/api/receive",
        headers=post_headers("operator"),
        json={
            "sourceId": "card-a",
            "landingId": "main",
            "artifactclass": "s-masters",
            "label": "MSR Day 1",
            "operator": "attacker",
            "idempotencyKey": str(uuid4()),
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["intakeId"]
    assert body["status"] == "received"
    with session_scope(api_engine) as session:
        intake = session.scalars(select(Intake)).one()
        assert intake.intake_id == body["intakeId"]
        assert intake.operator == "ada"
        assert intake.label == "MSR Day 1"
        assert intake.artifactclass == "s-masters"


@pytest.fixture
def computer_zone() -> Iterator[Callable[[str], None]]:
    """Set this process's own time zone (`TZ`), and put it back afterwards."""
    with pytest.MonkeyPatch.context() as patch:

        def apply(name: str) -> None:
            patch.setenv("TZ", name)
            time.tzset()

        yield apply
    time.tzset()


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_receive_mints_past_an_id_the_catalogue_holds(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
) -> None:
    _prepare_roots(tmp_path, monkeypatch)
    drawn = _pin_minting(monkeypatch, computer_zone, native, ["bbbb", "cccc"])
    _plant_intake(api_engine, "20261202-0000-ada-bbbb")
    client = TestClient(make_api_app(api_engine))

    response = client.post(
        "/api/receive",
        headers=post_headers("operator"),
        json={
            "sourceId": "card-a",
            "landingId": "main",
            "artifactclass": "s-masters",
            "idempotencyKey": str(uuid4()),
        },
    )

    assert response.status_code == 200
    assert response.json()["intakeId"] == "20261202-0000-ada-cccc"
    assert drawn == ["bbbb", "cccc"]
    with session_scope(api_engine) as session:
        operators = {row.intake_id: row.operator for row in session.scalars(select(Intake))}
    assert operators == {"20261202-0000-ada-bbbb": "op", "20261202-0000-ada-cccc": "ada"}
    landing = tmp_path / "landings" / "main"
    assert [entry.name for entry in landing.iterdir()] == ["20261202-0000-ada-cccc"]


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_receive_without_a_free_id_is_refused_and_frees_the_key(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
) -> None:
    _prepare_roots(tmp_path, monkeypatch)
    drawn = _pin_minting(monkeypatch, computer_zone, native, None)
    _plant_intake(api_engine, "20261202-0000-ada-bbbb")
    client = TestClient(make_api_app(api_engine))
    body = {
        "sourceId": "card-a",
        "landingId": "main",
        "artifactclass": "s-masters",
        "idempotencyKey": str(uuid4()),
    }

    refused = client.post("/api/receive", headers=post_headers("operator"), json=body)

    assert refused.status_code == 400
    assert refused.json()["error"] == "validation_error"
    assert "could not mint unique intake id" in refused.json()["detail"]
    assert len(drawn) == 100
    landing = tmp_path / "landings" / "main"
    assert list(landing.iterdir()) == []

    with session_scope(api_engine) as session:
        session.delete(session.get(Intake, "20261202-0000-ada-bbbb"))
    accepted = client.post("/api/receive", headers=post_headers("operator"), json=body)

    assert accepted.status_code == 200
    assert accepted.json()["intakeId"] == "20261202-0000-ada-bbbb"
    with session_scope(api_engine) as session:
        assert session.scalars(select(Intake)).one().operator == "ada"


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_receive_dates_its_bag_in_the_site_zone(
    api_engine: Engine,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
) -> None:
    """The console's bag uses the site's day even when its computer uses UTC."""
    _prepare_roots(tmp_path, monkeypatch)
    _pin_minting(monkeypatch, computer_zone, native, ["kmtx"])
    client = TestClient(make_api_app(api_engine))

    response = client.post(
        "/api/receive",
        headers=post_headers("operator"),
        json={
            "sourceId": "card-a",
            "landingId": "main",
            "artifactclass": "s-masters",
            "idempotencyKey": str(uuid4()),
        },
    )

    assert response.status_code == 200
    assert response.json()["intakeId"] == "20261202-0000-ada-kmtx"
    bag = tmp_path / "landings" / "main" / response.json()["intakeId"]
    lines = (bag / "bag-info.txt").read_text().splitlines()
    assert "Bagging-Date: 2026-12-02" in lines
    assert lines[-2:] == [
        "Bagging-Timezone: Asia/Kolkata",
        "Receive-Started: 2026-12-02T00:00:00+05:30",
    ]
    validation = receive_core.validate_bag(bag)
    assert validation.valid, validation.details()


def _pin_minting(
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
    suffixes: list[str] | None,
) -> list[str]:
    """Pin the route, the clocks and the draws; `None` draws `bbbb` every time."""
    if not native:
        monkeypatch.setattr(receive_core, "_native", None)
    else:
        assert receive_core._native is not None
    computer_zone("UTC")
    monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE", raising=False)
    monkeypatch.setattr(
        receive_core, "_utcnow", lambda: dt.datetime(2026, 12, 1, 18, 30, tzinfo=dt.UTC)
    )
    drawn: list[str] = []
    pending = iter(suffixes) if suffixes is not None else None

    def draw() -> str:
        drawn.append("bbbb" if pending is None else next(pending))
        return drawn[-1]

    monkeypatch.setattr(receive_core, "_draw_intake_id_suffix", draw)
    return drawn


def _plant_intake(engine: Engine, intake_id: str) -> None:
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id=intake_id, operator="op", source_kind="card", artifactclass="s-masters"
            )
        )


def _prepare_roots(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    sources = tmp_path / "sources"
    landings = tmp_path / "landings"
    (sources / "card-a").mkdir(parents=True)
    (sources / "card-a" / "clip.mov").write_bytes(b"video")
    (landings / "main").mkdir(parents=True)
    monkeypatch.setenv("SUTRA_RECEIVE_SOURCE_ROOT", str(sources))
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(landings))
