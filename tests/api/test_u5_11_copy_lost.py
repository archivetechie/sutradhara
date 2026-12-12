"""Loss of an original tape copy in the delivery read model."""

from __future__ import annotations

import logging
import sqlite3
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from typing import Any
from unittest.mock import Mock

import grpc
import pytest
from fastapi import Request
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, select
from sqlalchemy.orm import Session

from sutradhara._proto import layer5_pb2 as pb
from sutradhara._proto import layer5_pb2_grpc
from sutradhara.api import delivery_journey as journey
from sutradhara.catalog.models import (
    ArtifactClassPolicyRecord,
    AssetLocator,
    BundleMember,
    Copy,
    IngestItem,
    Intake,
    Pool,
)
from sutradhara.catalog.session import session_scope
from sutradhara.catalog.types import BackendKind, CopyHealth, RetentionState
from sutradhara.occurrence import _covering_copy_ids_for_intakes, obligated_member_name
from tests.api.conftest import make_api_app, seed_artifactclass
from tests.api.test_delivery_journey import (
    JOURNEY_KEYS,
    TIMES,
    _both,
    _catalogue_snapshot,
    _tape_copy,
)
from tests.api.test_library_readmodel import _FakeLibraryClient, _UnavailableRpcError
from tests.api.test_u3_s4_journey_filter import _get, _ids
from tests.api.test_u5_17_held_bag_file import INFO, _alert, _evidence, _handover, _primary
from tests.test_occurrence_coverage import _intake, _item, _member, _receipt
from tests.test_retention import _add_pool

TAPE = "ab" * 16
OTHER = "cd" * 16
FILTER = "?journey_stage=needs_attention&limit=1"
RETIRED = pb.Tape(tape_uuid=bytes.fromhex(TAPE), state=pb.Tape.TAPE_STATE_RETIRED)
PRESENT = pb.Tape(tape_uuid=bytes.fromhex(TAPE), state=pb.Tape.TAPE_STATE_SEALED)


class _Catalog(_FakeLibraryClient):
    def __init__(self, *tapes: pb.Tape, down: bool = False) -> None:
        super().__init__({})
        self.response = pb.ListTapesResponse(tapes=tapes)
        self.down = down
        self.calls: list[tuple[pb.ListTapesRequest, float | None]] = []

    def ListTapes(
        self, request: pb.ListTapesRequest, timeout: float | None = None
    ) -> pb.ListTapesResponse:
        self.calls.append((request, timeout))
        if self.down:
            raise _UnavailableRpcError("private RPC detail")
        return self.response

    def check_calls(self, count: int) -> None:
        assert self.calls == [(pb.ListTapesRequest(kind="all"), 3.0)] * count


@contextmanager
def _reads(engine: Engine, catalog: _Catalog) -> Iterator[TestClient]:
    app = make_api_app(engine)
    app.state.remanence_catalog_client = catalog
    before = _catalogue_snapshot(engine)
    with TestClient(app) as client:
        yield client
    assert _catalogue_snapshot(engine) == before


def _pool(session: Session) -> Pool:
    return _add_pool(session, artifactclass="original", pool_id="tape", kind=BackendKind.REM_TAPE)


def _delivery(
    session: Session, identifier: str = "delivery", *, handed_over: bool = True
) -> IngestItem:
    intake = _intake(session, identifier)
    intake.registered_at = TIMES[1]
    if handed_over:
        _handover(session, identifier)
    return _item(session, intake, "shared.mov")


def _record(session: Session, item: IngestItem, pool: Pool, tape: str = TAPE) -> Copy:
    copy: Copy = _tape_copy(session, _member(session, item), pool, tape)
    _receipt(session, copy, TIMES[3])
    return copy


@pytest.fixture
def engine(api_engine: Engine) -> Engine:
    seed_artifactclass(api_engine, "original")
    with session_scope(api_engine) as session:
        policy = session.get(ArtifactClassPolicyRecord, "original")
        assert policy is not None
        policy.min_copies = 1
    return api_engine


def _seed(engine: Engine, *, count: int = 1, handed_over: bool = True) -> None:
    with session_scope(engine) as session:
        pool = _pool(session)
        item = _delivery(session, handed_over=handed_over)
        for _ in range(count):
            _record(session, item, pool)


def _loss(row: dict[str, Any], count: int = 1) -> None:
    reason = (
        "1 tape copy of this delivery is on a tape the archive no longer holds."
        if count == 1
        else f"{count} tape copies of this delivery are on a tape the archive no longer holds."
    )
    assert (row["journey_stage"], row["attention"]) == (
        "needs_attention",
        {
            "code": "copy_lost",
            "reason": reason,
            "next_action": "Ask the archive administrator to make a new tape copy.",
            "holds": [],
        },
    )
    assert row["stage_detail"] == {"reason": None, "next_action": None, "tape_safe": False}
    assert row["stage_detail"]["tape_safe"] is False
    assert "tape_safe" not in row
    for key in ("stage_started_at", "stage_due_at", "copy_index", "copy_count"):
        assert row[key] is None


def _single(
    engine: Engine,
    catalog: _Catalog,
    *,
    count: int = 1,
    missing: bool = False,
    handed_over: bool = True,
    media: tuple[str, ...] = (TAPE,),
) -> None:
    with _reads(engine, catalog) as client:
        row = _both(client, "delivery", observe=True)
        page = _get(client, FILTER)
        done = _get(client, "?journey_stage=done")
    _loss(row, count)
    assert (_ids(page), page["total"], page["truncated"]) == (["delivery"], 1, False)
    assert {k: page["intakes"][0][k] for k in JOURNEY_KEYS} == {k: row[k] for k in JOURNEY_KEYS}
    assert _ids(done) == []
    assert done["total"] == 0
    if missing:
        assert row["tape_media_ids"] == []
        assert row["tape_checked_at"] is row["tape_written_at"] is None
        assert row["archived"] is False
        assert row["archive_state"] == "none"
        assert row["source_release_safe"] is True
        assert row["handover_path"] == "team/delivery"
        assert row["handed_over_at"] == TIMES[5].isoformat()
        assert {"kind": "handed_over", "at": row["handed_over_at"]} in row["history"]
    else:
        _evidence(row, handed_over=handed_over)
        assert row["tape_media_ids"] == list(media)
        assert row["tape_written_at"] == TIMES[2].isoformat()
        assert row["tape_checked_at"] == TIMES[3].isoformat()
    catalog.check_calls(0 if missing else 1)


def test_retired(engine: Engine) -> None:
    _seed(engine)
    with session_scope(engine) as session:
        intake = session.scalars(select(Intake)).one()
        assert journey._journey_payload(session, intake).fields["journey_stage"] == "done"
    _single(engine, _Catalog(RETIRED))


def test_absent(engine: Engine) -> None:
    _seed(engine)
    _single(engine, _Catalog())


def test_catalog_switch(engine: Engine, monkeypatch: pytest.MonkeyPatch) -> None:
    _seed(engine)
    held, empty = _Catalog(PRESENT), _Catalog()
    fetch = journey._fetch_tapes

    def switch_during_fetch(request: Request, *args: Any, **kwargs: Any) -> dict[str, int] | None:
        # Switch after the cache key is chosen, then restore it before the detail read.
        with monkeypatch.context() as change:
            change.setattr(request.app.state, "remanence_catalog_client", empty)
            return fetch(request, *args, **kwargs)

    monkeypatch.setattr(journey, "_fetch_tapes", switch_during_fetch)
    with _reads(engine, held) as client:
        row = _both(client, "delivery", observe=True)
        assert (row["journey_stage"], row["attention"]) == ("done", None)
        _evidence(row)
        assert _get(client, FILTER)["total"] == 0
    held.check_calls(1)
    empty.check_calls(0)


def test_copy_id_variable_limit(engine: Engine) -> None:
    limit = 64
    with session_scope(engine) as session:
        pool = _pool(session)
        item = _delivery(session)
        for _ in range(limit):
            _record(session, item, pool)
        _record(session, item, pool).health = CopyHealth.MISSING

    @event.listens_for(engine, "connect")
    def lower_limit(connection: sqlite3.Connection, record: Any) -> None:
        connection.setlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER, limit)

    engine.dispose()  # Reconnect to the seeded file with the lower limit.
    _single(engine, _Catalog(PRESENT))


def test_missing(engine: Engine) -> None:
    _seed(engine)
    with session_scope(engine) as session:
        copy = session.scalars(select(Copy)).one()
        copy.health = CopyHealth.MISSING
        copy.last_measured_digest = copy.last_measured_at = None
        session.flush()
        intake = session.scalars(select(Intake)).one()
        assert _covering_copy_ids_for_intakes(session, [intake]) == {"delivery": ()}
    catalog = _Catalog(down=True)
    _single(engine, catalog, missing=True)
    with session_scope(engine) as session:
        pool = session.scalars(select(Pool)).one()
        _record(session, _delivery(session, "other"), pool)
    with _reads(engine, catalog) as client:
        _loss(_both(client, "delivery"))
        assert _both(client, "other")["journey_stage"] == "done"
        assert _ids(_get(client, FILTER)) == ["delivery"]
    catalog.check_calls(1)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == journey.__name__ and record.levelno == logging.WARNING
    ]


def test_down(engine: Engine, caplog: pytest.LogCaptureFixture) -> None:
    _seed(engine)
    catalog = _Catalog(down=True)
    with _reads(engine, catalog) as client:
        row = _both(client, "delivery")
        assert (row["journey_stage"], row["attention"], row["stage_detail"]) == ("done", None, None)
        _evidence(row)
        assert _get(client, FILTER)["total"] == 0
    catalog.check_calls(1)
    (warning,) = _warnings(caplog)
    assert "private" not in warning
    assert TAPE not in warning


def test_plural(engine: Engine) -> None:
    _seed(engine, count=2)
    _single(engine, _Catalog(RETIRED), count=2)


def test_page(engine: Engine) -> None:
    with session_scope(engine) as session:
        pool = _pool(session)
        for name in ("one", "two", "three"):
            _record(session, _delivery(session, name), pool)
    catalog = _Catalog(RETIRED)
    with _reads(engine, catalog) as client:
        page = _get(client)
        catalog.check_calls(1)
        assert set(_ids(page)) == {"one", "two", "three"}
        for row in page["intakes"]:
            _loss(row)
            _evidence(row)
        limited = _get(client, FILTER)
        assert _ids(limited) == _ids(page)[:1]
        assert limited["total"] == 3
        assert limited["truncated"] is True
        _loss(limited["intakes"][0])
    catalog.check_calls(1)


def test_loss_over_bag(engine: Engine) -> None:
    _seed(engine)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        tag = _member(session, item, name=f"delivery/{INFO}", status="held")
        tag.source_metadata = {"delivery_tag": {"intake_id": "delivery", "file": INFO}}
    present = _Catalog(PRESENT)
    with _reads(engine, present) as client:
        _alert(_both(client, "delivery"))
    _single(engine, _Catalog(RETIRED))
    present.check_calls(1)


def test_checked(engine: Engine) -> None:
    _seed(engine, handed_over=False)
    _single(engine, _Catalog(RETIRED), handed_over=False)


def test_existing_attention(engine: Engine) -> None:
    _seed(engine, handed_over=False)
    with session_scope(engine) as session:
        session.scalars(select(Intake)).one().retention_state = RetentionState.HANDOVER_UNRESOLVED
    catalog = _Catalog(RETIRED)
    with _reads(engine, catalog) as client:
        row = _both(client, "delivery")
        _primary(row, "handover_unresolved")
        assert row["stage_detail"] is None
    with session_scope(engine) as session:
        _handover(session, "delivery")
    _single(engine, _Catalog(RETIRED))
    catalog.check_calls(1)


def test_scope(engine: Engine) -> None:
    with session_scope(engine) as session:
        pool = _pool(session)
        memory = _add_pool(session, artifactclass="original", pool_id="memory")
        item = _delivery(session)
        _record(session, item, memory)
        _record(session, item, pool, TAPE.upper())
        _tape_copy(session, _member(session, item, name="other/data/shared.mov"), pool, TAPE)
        _tape_copy(session, _member(session, item, name=f"delivery/{INFO}"), pool, TAPE)
        unmeasured = _tape_copy(session, _member(session, item), pool, TAPE)
        unmeasured.last_measured_digest = unmeasured.last_measured_at = None
        for health in (CopyHealth.OK, CopyHealth.MISSING):
            deleted = _tape_copy(session, _member(session, item), pool, TAPE)
            deleted.health = health
            deleted.deleted_at = TIMES[4]
            _tape_copy(
                session, _member(session, item, status="flushing"), pool, TAPE
            ).health = health
        _tape_copy(session, _member(session, item), memory, TAPE).health = CopyHealth.MISSING
    catalog = _Catalog(
        RETIRED, pb.Tape(tape_uuid=bytes.fromhex(OTHER), state=pb.Tape.TAPE_STATE_READY)
    )
    with _reads(engine, catalog) as client:
        row = _both(client, "delivery")
        assert (row["journey_stage"], row["attention"]) == ("done", None)
        assert row["tape_media_ids"] == [TAPE.upper()]
        assert _get(client, FILTER)["total"] == 0
    catalog.check_calls(0)
    with session_scope(engine) as session:
        item = session.scalars(select(IngestItem)).one()
        second = _item(session, session.scalars(select(Intake)).one(), "second.mov")
        pool = session.scalars(select(Pool).where(Pool.id == "tape")).one()
        memory = session.scalars(select(Pool).where(Pool.id == "memory")).one()
        _record(session, second, memory)
        _record(session, item, pool, OTHER)
        lost = _record(session, item, pool)
        path = obligated_member_name("delivery", second.as_received_path)
        session.add(
            BundleMember(
                bundle_id=lost.bundle_id,
                logical_asset_hash=second.logical_asset_hash,
                artifactclass="original",
                member_path=path,
                size_bytes=second.size_bytes,
                file_sha256=second.logical_asset_hash,
            )
        )
        session.add(
            AssetLocator(
                bundle_id=lost.bundle_id,
                logical_asset_hash=second.logical_asset_hash,
                member_path=path,
                pool_id=pool.id,
                copy_id=lost.id,
                native_locator=lost.native_locator,
                representation="raw-bytes",
            )
        )
    _single(engine, catalog, media=(TAPE.upper(), TAPE, OTHER))


def _bound(app: Any) -> Session:
    session = Session(app.state.engine)
    journey.bind_tape_request(session, Request({"type": "http", "app": app}))
    return session


def test_listing_cache(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    now = 0.0
    monkeypatch.setattr(journey, "monotonic", lambda: now)
    app = make_api_app(api_engine)
    catalog = _Catalog(
        RETIRED, pb.Tape(tape_uuid=bytes.fromhex(OTHER), state=pb.Tape.TAPE_STATE_FAILED)
    )
    app.state.remanence_catalog_client = catalog
    with _bound(app) as session:

        def lost(*ids: str) -> set[int]:
            return journey._lost_tape_copies(
                session, {n: (uuid, None) for n, uuid in enumerate(ids)}
            )

        assert lost(TAPE) == {0}
        now = 59.99
        assert lost(OTHER, TAPE) == {1}
        catalog.check_calls(1)
        now = 60
        catalog.down = True
        assert lost(TAPE) == set()
        now = 119.99
        assert lost(TAPE, OTHER) == set()
        catalog.check_calls(2)
        assert len(_warnings(caplog)) == 1
        now = 120
        catalog.down = False
        catalog.response.Clear()
        assert lost(OTHER) == {0}
        catalog.check_calls(3)
        # Discarded pre-failure candidates cannot prove absence.
        catalog.response.tapes.append(PRESENT)
        assert lost(TAPE) == set()
        assert lost(TAPE, OTHER) == {1}
        catalog.check_calls(4)
        new = "12" * 16
        catalog.response.Clear()
        assert lost(new) == {0}
        assert lost(TAPE, OTHER, new) == {0, 1, 2}
        catalog.check_calls(5)
        replacement = _Catalog(PRESENT)
        app.state.remanence_catalog_client = replacement
        assert lost(TAPE) == set()
        replacement.check_calls(1)
        app.state.remanence_catalog_client = catalog
        assert lost(OTHER) == {0}
        assert lost(new) == {0}
        catalog.check_calls(7)


def test_listing_cache_concurrent(api_engine: Engine) -> None:
    app = make_api_app(api_engine)
    catalog = _Catalog(RETIRED)
    app.state.remanence_catalog_client = catalog
    start = Barrier(4)

    def read(index: int) -> set[int]:
        with _bound(app) as session:
            start.wait(timeout=10)
            return journey._lost_tape_copies(session, {index: (TAPE, None)})

    with ThreadPoolExecutor(max_workers=4) as executor:
        assert list(executor.map(read, range(4))) == [{0}, {1}, {2}, {3}]
    catalog.check_calls(1)
    other = make_api_app(api_engine)
    other.state.remanence_catalog_client = catalog
    with _bound(other) as session:
        assert journey._lost_tape_copies(session, {1: (TAPE, None)}) == {1}
    catalog.check_calls(2)


def test_listing_cache_incomplete(api_engine: Engine, caplog: pytest.LogCaptureFixture) -> None:
    app = make_api_app(api_engine)
    partial = _Catalog(RETIRED)
    partial.response.next_page_token.value = b"private"
    with _bound(app) as session:
        for index, catalog in enumerate(
            (partial, _Catalog(RETIRED, pb.Tape(tape_uuid=b"short")), _Catalog(RETIRED, PRESENT)),
            start=1,
        ):
            app.state.remanence_catalog_client = catalog
            for uuid in (TAPE, OTHER):
                assert journey._lost_tape_copies(session, {1: (uuid, None)}) == set()
            catalog.check_calls(1)
            assert len(_warnings(caplog)) == index
        duplicate = _Catalog(RETIRED, RETIRED)
        app.state.remanence_catalog_client = duplicate
        assert journey._lost_tape_copies(session, {1: (TAPE, None)}) == {1}
        duplicate.check_calls(1)


def test_listing_cache_endpoints(
    api_engine: Engine, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    app = make_api_app(api_engine)
    catalog = _Catalog(RETIRED)
    app.state.remanence_tape_catalog = [PRESENT]
    app.state.log_store_client = catalog
    channel = Mock()
    connect = Mock(return_value=channel)
    monkeypatch.setattr(grpc, "insecure_channel", connect)
    monkeypatch.setattr(
        layer5_pb2_grpc, "LibraryServiceStub", lambda channel: _FakeLibraryClient({})
    )
    monkeypatch.setattr(layer5_pb2_grpc, "CatalogStub", lambda channel: catalog)
    a, b = "unix:/fake.sock", "unix:/another.sock"
    candidates: dict[int, tuple[str, str | None]] = {
        1: (TAPE, a),
        2: (TAPE, b),
        3: (OTHER, None),
        4: (OTHER, ""),
    }
    with _bound(app) as session:
        assert journey._lost_tape_copies(session, candidates) == set()
        assert len(_warnings(caplog)) == 1
        # The backend is visible only in this uncommitted transaction.
        _pool(session)
        app.state.remanence_library_client = _FakeLibraryClient({})
        assert journey._lost_tape_copies(session, candidates) == set()
        connect.assert_not_called()
        del app.state.remanence_library_client
        assert journey._lost_tape_copies(session, candidates) == {1}
        assert journey._lost_tape_copies(session, candidates) == {1}
        assert connect.call_args.args == (a,)
        channel.close.assert_called_once_with()
        app.state.remanence_endpoint = b
        assert journey._lost_tape_copies(session, candidates) == {2}
        assert connect.call_args.args == (b,)
        catalog.down = True
        app.state.remanence_endpoint = a
        assert journey._lost_tape_copies(session, candidates) == set()
        assert channel.close.call_count == 3
        app.state.remanence_endpoint = "invalid"
        before = len(_warnings(caplog))
        for _ in range(2):
            assert journey._lost_tape_copies(session, {1: (TAPE, "invalid")}) == set()
        assert len(_warnings(caplog)) == before + 1
        assert connect.call_count == 3
        catalog.check_calls(3)
