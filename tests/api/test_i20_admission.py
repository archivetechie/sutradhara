"""Find admission against a file-backed catalogue with a concurrent writer."""

from __future__ import annotations

import datetime as dt
import hashlib
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import ANY, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete, event, func, select, update

from sutradhara.api import routes_backup_restore as routes
from sutradhara.api.app import create_app
from sutradhara.catalog.models import AssetDerivation, IngestItem, Intake
from sutradhara.catalog.session import make_engine, rotate_find_catalogue, session_scope
from sutradhara.hdcache.models import RestoreServerInstance
from sutradhara.jobs.models import Job
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from tests.api.test_u2r_restore import (
    _FOREIGN,
    HEADERS,
    _changed_response,
    _decoded_id,
    _scope_choice,
    _tagged,
    counts,
    post,
)
from tests.test_hdcache_restore_manager import _seed_archived_asset

LABEL = "Morning shoot"
CONTENTS = (b"first recording", b"second recording")


def _path(item_id):
    return f"Clips/{item_id:04}.mov"


@pytest.fixture
def catalogue(api_engine):
    return {"catalogue_id": _decoded_id(Path(api_engine.url.database))}


@pytest.fixture
def folder(catalogue):
    return _scope_choice(catalogue, path="Clips")


@pytest.fixture
def file_choice(catalogue):
    def make(item_id):
        return _tagged(
            catalogue,
            {"kind": "file", "item_id": item_id, "intake_id": "delivery", "path": _path(item_id)},
        )

    return make


@pytest.fixture
def client(api_engine, tmp_path, monkeypatch):
    share = tmp_path / "share"
    restored = share / "restored"
    restored.mkdir(parents=True)
    staging = tmp_path / "staging"
    staging.mkdir()
    monkeypatch.setenv("SUTRA_SHARE_ROOT", str(share))
    monkeypatch.setenv("SUTRA_RESTORED_ROOT", str(restored))
    monkeypatch.setenv("SUTRA_RESTORE_STAGING_ROOT", str(staging))
    monkeypatch.delenv("SUTRA_RESTORED_DISPLAY_ROOT", raising=False)
    with session_scope(api_engine) as session:
        # Distinct occurrences with repeated content and two different sizes.
        _, _, backend = _seed_archived_asset(session, data=CONTENTS[0])
        _seed_archived_asset(session, data=CONTENTS[1])
        backend.add(CONTENTS[1])
        session.add(
            Intake(
                intake_id="delivery",
                label=LABEL,
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
            )
        )
        started = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
        session.add(
            RestoreServerInstance(
                id=1,
                host="fixture",
                pid=1,
                code_version="test",
                started_at=started,
                heartbeat_at=started,
            )
        )
        session.flush()
        for ordinal in range(1000):
            item_id = ordinal + 1
            path = _path(item_id)
            data = CONTENTS[ordinal % 2]
            session.add(
                IngestItem(
                    id=item_id,
                    intake_id="delivery",
                    logical_asset_hash=hashlib.sha256(data).digest(),
                    artifactclass="s-masters",
                    as_received_path=path,
                    virtual_path=path,
                    size_bytes=len(data),
                )
            )
    monkeypatch.setattr("sutradhara.backend.factory.MemoryBackend", lambda name: backend)
    with TestClient(create_app(api_engine)) as client:
        client.headers.update(HEADERS)
        yield client


@pytest.fixture
def peer(api_engine):
    engine = make_engine(str(api_engine.url))
    try:
        yield engine
    finally:
        engine.dispose()


def _heartbeat(peer):
    with peer.begin() as conn:
        result = conn.execute(
            update(RestoreServerInstance)
            .where(RestoreServerInstance.id == 1)
            .values(heartbeat_at=func.now())
        )
        assert result.rowcount == 1


def _assert_queued(response, peer, size):
    assert response.status_code == 201, response.text
    assert counts(peer) == (1, size, 1)
    with session_scope(peer) as session:
        assert session.scalars(select(Job.kind)).one() == "restore-share"


def test_heartbeat_during_eligibility(client, api_engine, peer, monkeypatch, folder):
    check = routes.check_eligibility
    calls = 0
    writes_before_job = 0
    job_insert = False

    def interleave(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 500:
            _heartbeat(peer)
        return check(*args, **kwargs)

    def observe(conn, cursor, statement, params, context, many):
        nonlocal writes_before_job, job_insert
        if job_insert:
            return
        sql = statement.lstrip().upper()
        if sql.startswith("INSERT INTO JOB "):
            job_insert = True
        elif sql.startswith(("INSERT", "UPDATE", "DELETE")):
            writes_before_job += 1

    def log_failure(context):
        print(context.original_exception, context.original_exception.sqlite_errorname)

    monkeypatch.setattr(routes, "check_eligibility", interleave)
    event.listen(api_engine, "before_cursor_execute", observe)
    event.listen(api_engine, "handle_error", log_failure)
    try:
        response = post(client, [folder])
    finally:
        event.remove(api_engine, "handle_error", log_failure)
        event.remove(api_engine, "before_cursor_execute", observe)
    assert calls == 1000
    print("Writes before job insert", writes_before_job)
    assert writes_before_job == 0
    assert job_insert
    _assert_queued(response, peer, 1000)


@contextmanager
def _before_writer(engine, action):
    """Interleave a peer immediately before SQLite takes the writer slot."""
    attempts = 0

    def observe(conn, cursor, statement, params, context, many):
        nonlocal attempts
        if statement == "BEGIN IMMEDIATE":
            attempts += 1
            action()

    event.listen(engine, "before_cursor_execute", observe)
    try:
        yield
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    assert attempts == 1


def test_heartbeat_between_phases(client, api_engine, peer, folder):
    with _before_writer(api_engine, lambda: _heartbeat(peer)):
        response = post(client, [folder])
    _assert_queued(response, peer, 1000)


def test_catalogue_replaced_between_phases(client, api_engine, peer, file_choice):
    selection = file_choice(1)

    def replace_identity():
        old, new = rotate_find_catalogue(api_engine.url.database)
        assert old == selection["catalogue_id"]
        assert new != old

    with _before_writer(api_engine, replace_identity):
        response = post(client, [selection])
    assert response.status_code == 409, response.text
    assert response.json() == _FOREIGN
    assert counts(peer) == (0, 0, 0)


def test_path_changed_between_phases(client, api_engine, peer, file_choice):
    def rename():
        with session_scope(peer) as session:
            session.get(IngestItem, 2).as_received_path = "Clips/renamed.mov"

    with _before_writer(api_engine, rename):
        response = post(client, [file_choice(3), file_choice(2), file_choice(1)])
    assert response.status_code == 409, response.text
    assert response.json() == _changed_response(1, [file_choice(2)["path"]])
    assert counts(peer) == (0, 0, 0)


def test_missing_and_changed_originals_report_first_twenty_by_id(
    client, api_engine, peer, file_choice
):
    def change():
        with session_scope(peer) as session:
            session.execute(delete(IngestItem).where(IngestItem.id == 1))
            session.add(AssetDerivation(derived_item_id=2, source_item_id=23, kind="proxy"))
            session.get(IngestItem, 3).logical_asset_hash = hashlib.sha256(CONTENTS[1]).digest()
            session.get(IngestItem, 4).artifactclass = "other"
            session.execute(
                update(IngestItem).where(IngestItem.id.between(5, 22)).values(size_bytes=1)
            )

    with _before_writer(api_engine, change):
        response = post(client, [file_choice(i) for i in range(23, 0, -1)])
    assert response.status_code == 409, response.text
    assert response.json() == _changed_response(22, [file_choice(i)["path"] for i in range(1, 21)])
    assert counts(peer) == (0, 0, 0)


def test_waits_for_another_writer(client, api_engine, peer, file_choice):
    start = threading.Event()
    locked = threading.Event()

    def hold():
        assert start.wait(20)
        with peer.connect() as conn:
            conn.exec_driver_sql("BEGIN IMMEDIATE")
            locked.set()
            time.sleep(1)
            conn.commit()

    def acquire():
        start.set()
        assert locked.wait(20)

    with ThreadPoolExecutor(max_workers=1) as pool, _before_writer(api_engine, acquire):
        holder = pool.submit(hold)
        response = post(client, [file_choice(1)])
        holder.result(timeout=20)
    _assert_queued(response, peer, 1)


def test_console_responds_during_eligibility(client, peer, monkeypatch, file_choice):
    async def loop_thread():
        return threading.get_ident()

    loop_id = client.portal.call(loop_thread)
    entered = threading.Event()
    release = threading.Event()
    check = routes.check_eligibility
    threads = []

    def paused(*args, **kwargs):
        threads.append(threading.get_ident())
        entered.set()
        assert release.wait(20)
        return check(*args, **kwargs)

    monkeypatch.setattr(routes, "check_eligibility", paused)
    with ThreadPoolExecutor(max_workers=1) as pool:
        admission = pool.submit(post, client, [file_choice(1)])
        try:
            assert entered.wait(20)
            assert loop_id not in threads
            recent = client.get("/api/ui/backup-restores")
            assert recent.status_code == 200, recent.text
            assert recent.json()["requests"] == []
            assert not admission.done()
        finally:
            release.set()
        _assert_queued(admission.result(timeout=20), peer, 1)


def test_file_lookup_cost(client, api_engine, peer, monkeypatch, file_choice):
    expansion = []
    reread = []
    expanding = writing = False
    expand = routes._expand

    def measured_expand(*args):
        nonlocal expanding
        expanding = True
        try:
            return expand(*args)
        finally:
            expanding = False

    def observe(conn, cursor, statement, params, context, many):
        nonlocal writing
        if expanding:
            expansion.append(len(params))
        if statement == "BEGIN IMMEDIATE":
            writing = True
        elif writing and statement.startswith("INSERT"):
            writing = False
        elif writing and statement.startswith("SELECT"):
            reread.append(len(params))

    monkeypatch.setattr(routes, "_expand", measured_expand)
    event.listen(api_engine, "before_cursor_execute", observe)
    try:
        response = post(client, [file_choice(i) for i in range(1, 1001)])
    finally:
        event.remove(api_engine, "before_cursor_execute", observe)
    _assert_queued(response, peer, 1000)
    print("Parameter counts during expansion", expansion, "and re-read", reread)
    assert 0 < len(expansion) <= 3
    assert 0 < len(reread) <= 2
    assert max(expansion + reread) <= 500


def test_adapters_are_local_to_each_search_and_admission(client, file_choice):
    with (
        patch.object(routes, "restore_backends", wraps=routes.restore_backends) as backends,
        patch.object(routes, "RemArchiveExtractor", wraps=routes.RemArchiveExtractor) as extractor,
    ):
        for expected in (1, 2):
            response = client.get("/api/ui/backup-search")
            assert response.status_code == 200, response.text
            assert len(response.json()["items"]) == 50
            assert backends.call_count == extractor.call_count == expected
        response = post(client, [file_choice(1), file_choice(2)])
        assert response.status_code == 201, response.text
        assert backends.call_count == extractor.call_count == 3


def test_batch_lookup_preserves_first_fault(client, peer, file_choice):
    malformed = {**file_choice(2), "item_id": True}
    missing = file_choice(1001)
    too_large = file_choice(2**63)
    for choices, status, detail in (
        ([malformed, missing, too_large], 400, "item_id must be a positive integer"),
        ([missing, malformed, too_large], 400, "item_id must be a positive integer"),
        ([missing, too_large], 404, "selection was not found"),
    ):
        with (
            patch.object(routes, "restore_backends") as backends,
            patch.object(routes, "RemArchiveExtractor") as extractor,
        ):
            response = post(client, [file_choice(1), *choices])
            assert response.status_code == status, response.text
            assert response.json()["detail"]["detail"] == detail
            backends.assert_not_called()
            extractor.assert_not_called()
        assert counts(peer) == (0, 0, 0)


@pytest.mark.parametrize("size", [1, 10, 1000])
def test_queued_values_match_fixture(client, peer, size, folder, file_choice):
    files = [file_choice(i) for i in range(1, size + 1)]
    if size == 1000:
        selections = [folder]
        label = f"{LABEL}: Clips"
    else:
        # The label follows submission order. Frozen items follow occurrence id.
        selections = files[::-1]
        label = "; ".join(f"{LABEL}: {file['path']}" for file in selections)
    response = post(client, selections)
    assert response.status_code == 201, response.text
    payload = response.json()
    assert payload == {
        "request_id": ANY,
        "job_id": ANY,
        "state": "queued",
        "queue_position": ANY,
    }
    with peer.connect() as conn:
        job = conn.execute(select(Job)).mappings().one()
        request = conn.execute(select(ShareRestoreRequest)).mappings().one()
        items = (
            conn.execute(select(ShareRestoreItem).order_by(ShareRestoreItem.ordinal))
            .mappings()
            .all()
        )
    assert job == {
        "id": payload["job_id"],
        "kind": "restore-share",
        "params": {"request_id": payload["request_id"]},
        "required_resources": [{"pool": "restore_share", "count": 1}],
        "prerequisites": [],
        "status": "pending",
        "step_state": {},
        "attempts": 0,
        "kills": 0,
        "stops": 0,
        "not_before": ANY,
        "priority": 0,
        "dedupe_key": None,
        "recon_domain": None,
        "recon_target_key": None,
        "last_error": None,
        "created_at": ANY,
        "started_at": None,
        "finished_at": None,
    }
    assert request == {
        "id": payload["request_id"],
        "job_id": payload["job_id"],
        "requested_at": ANY,
        "selection_label": label,
        "selections": files,
        "state": "queued",
        "files_done": 0,
        "files_total": size,
        "bytes_done": 0,
        "bytes_total": sum(len(CONTENTS[i % 2]) for i in range(size)),
        "current_file": None,
        "output_folders": [],
        "error": None,
    }
    assert len(items) == size
    for ordinal, item in enumerate(items):
        data = CONTENTS[ordinal % 2]
        assert item == {
            "id": ANY,
            "request_id": payload["request_id"],
            "ordinal": ordinal,
            "occurrence_id": ordinal + 1,
            "intake_id": "delivery",
            "label": LABEL,
            "path": files[ordinal]["path"],
            "asset_hash": hashlib.sha256(data).digest(),
            "artifactclass": "s-masters",
            "size_bytes": len(data),
            "published": False,
        }
