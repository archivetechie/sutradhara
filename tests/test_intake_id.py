"""The delivery id: `YYYYMMDD-HHMM-<operator slug>-<4 letters>` in site time.

Server paths (StartIntake, adoption, POST /api/receive) date the id in the
site's zone and refuse a candidate the landing folder or the catalogue already
holds; edge programs date it in the computer's own zone and check the landing
folder only.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import grpc
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select

from sutradhara import intake_adopt as adopt
from sutradhara._proto import intake_pb2
from sutradhara.catalog.models import Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.grpc import servicer as servicer_module
from sutradhara.grpc import store
from sutradhara.grpc.servicer import GrpcIntakeConfig, IntakeServicer
from sutradhara_receive import core, receive_source
from tests.api.conftest import make_api_app, post_headers, seed_artifactclass
from tests.test_grpc_servicer import _authorize_receive_intent, _FakeContext
from tests.test_intake_adopt import _tree
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

ALPHABET = "bcdfghjkmnpqrstvwxz"
SUFFIX = "[bcdfghjkmnpqrstvwxz]{4}"
FINGERPRINT = "AA" * 32
ZONE_VARIABLE = "SUTRA_WINDOW_TIMEZONE"


@pytest.fixture
def engine() -> Iterator[Engine]:
    eng = make_engine("sqlite:///:memory:")
    create_all(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def computer_zone() -> Iterator[Callable[[str], None]]:
    """Set this process's own time zone (`TZ`), and put it back afterwards."""
    with pytest.MonkeyPatch.context() as patch:

        def apply(name: str) -> None:
            patch.setenv("TZ", name)
            time.tzset()

        yield apply
    time.tzset()


@pytest.fixture
def start_site(engine: Engine, tmp_path: Path) -> SimpleNamespace:
    """An enrolled device, an empty landing root and a servicer over both."""
    with session_scope(engine) as session:
        store.record_device_enrollment(
            session, device_id="mac-1", cert_fingerprint=FINGERPRINT, operator="ada"
        )
    landing = tmp_path / "landing"
    landing.mkdir()
    service = IntakeServicer(
        GrpcIntakeConfig(engine=engine, landing_root=landing, validate_artifactclass=False)
    )
    return SimpleNamespace(engine=engine, landing=landing, service=service)


class _Refused(Exception):
    def __init__(self, code: grpc.StatusCode, details: str) -> None:
        super().__init__(details)
        self.code = code
        self.details = details


class _RefusingContext(_FakeContext):
    def abort(self, code: grpc.StatusCode, details: str) -> None:
        raise _Refused(code, details)


def _start(site: SimpleNamespace, key: str = "key-1") -> str:
    _authorize_receive_intent(site.engine, key=key, device_id="mac-1")
    response = site.service.StartIntake(
        intake_pb2.StartIntakeRequest(
            idempotency_key=key,
            artifactclass="video-master",
            source_kind="card",
            source_ref="card-a",
            label="Card A",
            source_plan_digest="a" * 64,
        ),
        _RefusingContext("mac-1", FINGERPRINT),
    )
    return str(response.intake_id)


def _pin_start_clock(monkeypatch: pytest.MonkeyPatch, now: dt.datetime) -> None:
    monkeypatch.setattr(
        servicer_module,
        "dt",
        SimpleNamespace(UTC=dt.UTC, datetime=SimpleNamespace(now=lambda tz: now)),
    )


def _pin_draws(monkeypatch: pytest.MonkeyPatch, *suffixes: str) -> list[str]:
    drawn: list[str] = []
    pending = iter(suffixes)

    def draw() -> str:
        drawn.append(next(pending))
        return drawn[-1]

    monkeypatch.setattr(core, "_draw_intake_id_suffix", draw)
    return drawn


def test_server_minter_form_and_alphabet(
    engine: Engine, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv(ZONE_VARIABLE, raising=False)
    landing = tmp_path / "landing"
    landing.mkdir()
    now = dt.datetime(2026, 12, 1, 6, 30, tzinfo=dt.UTC)

    seen: list[set[str]] = [set() for _ in range(4)]
    for _ in range(2000):
        minted = servicer_module._mint_intake_id("Ada Human", now, landing, engine)
        assert re.fullmatch(rf"20261201-1200-ada-human-{SUFFIX}", minted), minted
        for position, letter in enumerate(minted[-4:]):
            seen[position].add(letter)
    assert seen == [set(ALPHABET)] * 4
    assert core.INTAKE_ID_ALPHABET == "bcdfghjkmnpqrstvwxz"
    assert core.INTAKE_ID_SUFFIX_LENGTH == 4
    assert list(landing.iterdir()) == []


@pytest.mark.parametrize(
    ("site_zone", "instant", "prefix"),
    [
        ("Asia/Kolkata", dt.datetime(2026, 12, 1, 18, 29, 59, tzinfo=dt.UTC), "20261201-2359-ada-"),
        ("Asia/Kolkata", dt.datetime(2026, 12, 1, 18, 30, 0, tzinfo=dt.UTC), "20261202-0000-ada-"),
        ("UTC", dt.datetime(2026, 12, 1, 18, 30, 0, tzinfo=dt.UTC), "20261201-1830-ada-"),
    ],
    ids=["site-2359", "site-midnight", "utc-site"],
)
def test_start_intake_dates_id_in_site_zone(
    start_site: SimpleNamespace,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    site_zone: str,
    instant: dt.datetime,
    prefix: str,
) -> None:
    computer_zone("UTC")
    monkeypatch.setenv(ZONE_VARIABLE, site_zone)
    _pin_start_clock(monkeypatch, instant)

    intake_id = _start(start_site)

    assert re.fullmatch(re.escape(prefix) + SUFFIX, intake_id), intake_id
    receiving = json.loads((start_site.landing / intake_id / ".receiving.json").read_text())
    assert receiving["intake_id"] == intake_id
    assert receiving["started_at"] == instant.isoformat()
    assert dt.datetime.fromisoformat(receiving["started_at"]).utcoffset() == dt.timedelta(0)


def test_the_stream_row_takes_the_ids_reading(
    start_site: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The id, row timestamps and receiving marker all use the stream's first clock reading."""
    monkeypatch.delenv(ZONE_VARIABLE, raising=False)
    first = dt.datetime(2026, 12, 1, 18, 29, 59, 999999, tzinfo=dt.UTC)
    later = dt.datetime(2026, 12, 1, 18, 30, 0, 1, tzinfo=dt.UTC)
    _pin_start_clock(monkeypatch, first)
    monkeypatch.setattr(store, "_utcnow", lambda: later)

    intake_id = _start(start_site)

    assert intake_id.startswith("20261201-2359-ada-")
    with session_scope(start_site.engine) as session:
        row = session.get(store.GrpcIntake, intake_id)
        assert row is not None
        for timestamp in (row.created_at, row.updated_at):
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=dt.UTC)
            assert timestamp == first
    receiving = json.loads((start_site.landing / intake_id / ".receiving.json").read_text())
    assert receiving["started_at"] == first.isoformat()


@pytest.mark.parametrize("plant", ["intake", "grpc_intake", "landing", "dangling"])
def test_start_intake_skips_a_taken_id(
    start_site: SimpleNamespace, monkeypatch: pytest.MonkeyPatch, plant: str
) -> None:
    site = start_site
    monkeypatch.delenv(ZONE_VARIABLE, raising=False)
    _pin_start_clock(monkeypatch, dt.datetime(2026, 12, 1, 6, 30, tzinfo=dt.UTC))
    taken = "20261201-1200-ada-bbbb"
    entry = site.landing / taken
    if plant == "intake":
        with session_scope(site.engine) as session:
            session.add(
                Intake(intake_id=taken, operator="op", source_kind="card", artifactclass="original")
            )
    elif plant == "grpc_intake":
        with session_scope(site.engine) as session:
            session.add(
                store.GrpcIntake(
                    intake_id=taken,
                    operator="op",
                    device_id="fixture",
                    state="streaming",
                    idempotency_key="fixture",
                    source_plan_digest="a" * 64,
                    artifactclass="original",
                    source_kind="card",
                    landing_root=str(site.landing),
                )
            )
    elif plant == "landing":
        entry.mkdir()
        (entry / "kept.mov").write_bytes(b"someone else's delivery")
    else:
        entry.symlink_to("absent")
    before = _tree(site.landing)
    drawn = _pin_draws(monkeypatch, "bbbb", "cccc")

    intake_id = _start(site)

    assert intake_id == "20261201-1200-ada-cccc"
    assert drawn == ["bbbb", "cccc"]
    after = _tree(site.landing)
    assert {name: found for name, found in after.items() if name in before} == before
    assert (site.landing / intake_id / ".receiving.json").is_file()
    with session_scope(site.engine) as session:
        rows = {row.intake_id: row.operator for row in session.scalars(select(Intake))}
        grpc_rows = {
            row.intake_id: (row.operator, row.device_id, row.state, row.idempotency_key)
            for row in session.scalars(select(store.GrpcIntake))
        }
    assert rows == ({taken: "op"} if plant == "intake" else {})
    expected = {intake_id: ("ada", "mac-1", "streaming", "key-1")}
    if plant == "grpc_intake":
        expected[taken] = ("op", "fixture", "streaming", "fixture")
    assert grpc_rows == expected
    if plant == "dangling":
        assert entry.is_symlink()
        assert not entry.exists()


def test_start_intake_leaves_a_folder_it_did_not_make(
    start_site: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = start_site
    name = "20261201-1200-ada-bbbb"
    planted = site.landing / name
    planted.mkdir()
    (planted / "kept.mov").write_bytes(b"someone else's delivery")
    before = _tree(site.landing)
    monkeypatch.setattr(servicer_module, "_mint_intake_id", lambda *args: name)

    with pytest.raises(FileExistsError):
        _start(site)

    assert _tree(site.landing) == before
    assert (planted / "kept.mov").read_bytes() == b"someone else's delivery"


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
@pytest.mark.parametrize(
    ("zone", "prefix"),
    [("Asia/Kolkata", "20261202-0015-op-name-"), ("UTC", "20261201-1845-op-name-")],
    ids=["kolkata", "utc"],
)
def test_edge_receive_dates_id_in_computer_zone(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
    zone: str,
    prefix: str,
) -> None:
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    monkeypatch.setenv(ZONE_VARIABLE, "America/New_York")
    computer_zone(zone)
    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    landing = tmp_path / "landing"

    result = receive_source(
        source,
        landing=landing,
        source_kind="card",
        operator="Op/../Name",
        now=dt.datetime(2026, 12, 1, 18, 45, tzinfo=dt.UTC),
    )

    assert re.fullmatch(re.escape(prefix) + SUFFIX, result.intake_id), result.intake_id
    assert result.intake_dir == landing.resolve() / result.intake_id
    assert [entry.name for entry in landing.iterdir()] == [result.intake_id]


@pytest.mark.parametrize("native", [False, True], ids=["python", "native"])
def test_edge_receive_refuses_a_zone_less_start(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    computer_zone: Callable[[str], None],
    native: bool,
) -> None:
    if not native:
        monkeypatch.setattr(core, "_native", None)
    else:
        assert core._native is not None
    computer_zone("Asia/Kolkata")
    source = tmp_path / "source"
    source.mkdir()
    (source / "clip.mov").write_bytes(b"video")
    landing = tmp_path / "landing"
    landing.mkdir()

    with pytest.raises(ValueError, match="carries its time zone"):
        receive_source(
            source,
            landing=landing,
            source_kind="card",
            operator="Op/../Name",
            now=dt.datetime(2026, 12, 1, 18, 45),
        )

    assert list(landing.iterdir()) == []


def test_bad_site_zone_refuses_start_intake(
    start_site: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = start_site
    monkeypatch.setenv(ZONE_VARIABLE, "Nowhere/Zone")

    with pytest.raises(_Refused) as refused:
        _start(site)

    assert refused.value.code == grpc.StatusCode.FAILED_PRECONDITION
    assert ZONE_VARIABLE in refused.value.details
    assert list(site.landing.iterdir()) == []
    with session_scope(site.engine) as session:
        assert list(session.scalars(select(store.GrpcIntake))) == []


def test_bad_site_zone_refuses_adoption(adopt_site, monkeypatch: pytest.MonkeyPatch) -> None:
    site = adopt_site
    monkeypatch.setenv(ZONE_VARIABLE, "Nowhere/Zone")
    before = _tree(site.share)

    with pytest.raises(adopt.AdoptionRefused) as refused:
        adopt.adopt_intake(site.source, **site.kwargs())

    assert refused.value.code == "configuration"
    assert ZONE_VARIABLE in str(refused.value)
    assert _tree(site.share) == before
    assert (site.source / "clip.mov").read_bytes() == b"original bytes"
    assert list(site.landing.iterdir()) == []


def test_bad_site_zone_refuses_post_receive_and_frees_the_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    api_engine = make_engine(f"sqlite:///{tmp_path / 'api.db'}")
    create_all(api_engine)
    seed_artifactclass(api_engine, "s-masters")
    sources = tmp_path / "sources"
    landing = tmp_path / "landings" / "main"
    (sources / "card-a").mkdir(parents=True)
    (sources / "card-a" / "clip.mov").write_bytes(b"video")
    landing.mkdir(parents=True)
    monkeypatch.setenv("SUTRA_RECEIVE_SOURCE_ROOT", str(sources))
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(landing.parent))
    body = {
        "sourceId": "card-a",
        "landingId": "main",
        "artifactclass": "s-masters",
        "idempotencyKey": str(uuid4()),
    }
    try:
        client = TestClient(make_api_app(api_engine))
        monkeypatch.setenv(ZONE_VARIABLE, "Nowhere/Zone")

        refused = client.post("/api/receive", headers=post_headers("operator"), json=body)

        assert refused.status_code == 400
        assert refused.json()["error"] == "validation_error"
        assert ZONE_VARIABLE in refused.json()["detail"]
        assert list(landing.iterdir()) == []
        with session_scope(api_engine) as session:
            assert list(session.scalars(select(Intake))) == []

        monkeypatch.delenv(ZONE_VARIABLE)
        accepted = client.post("/api/receive", headers=post_headers("operator"), json=body)

        assert accepted.status_code == 200
        intake_id = accepted.json()["intakeId"]
        assert re.fullmatch(rf"\d{{8}}-\d{{4}}-ada-{SUFFIX}", intake_id), intake_id
        assert [entry.name for entry in landing.iterdir()] == [intake_id]
    finally:
        api_engine.dispose()
