"""Registered Find routes with real file SQLite admission and frozen occurrences."""

from __future__ import annotations

import datetime as dt
import errno
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from fastapi.testclient import TestClient
from sqlalchemy import event, func, select

from sutradhara.api import routes_backup_restore as routes
from sutradhara.api.app import create_app
from sutradhara.backend.memory import MemoryBackend
from sutradhara.catalog.models import Copy, IngestItem, Intake
from sutradhara.catalog.session import create_all, make_engine, reset_all, session_scope
from sutradhara.cli.main import cli
from sutradhara.jobs.models import Job
from sutradhara.jobs.worker import JobWorker
from sutradhara.jobs.worker_lock import exclusive_process_lock, process_lockfile_for, worker_lock
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from tests.test_hdcache_restore_manager import _seed_archived_asset

HEADERS = {
    "X-Authentik-Username": "viewer",
    "X-Authentik-Groups": "sutradhara-restore",
    "Origin": "http://testserver",
}


def _seed_catalogue(tmp_path, monkeypatch):
    engine = make_engine(f"sqlite:///{tmp_path / 'catalog.db'}")
    create_all(engine)
    root = tmp_path / "share" / "team" / "restored"
    root.mkdir(parents=True)
    stage = tmp_path / "staging"
    stage.mkdir()
    monkeypatch.setenv("SUTRA_SHARE_ROOT", str(tmp_path / "share"))
    monkeypatch.setenv("SUTRA_RESTORED_ROOT", str(root))
    monkeypatch.setenv("SUTRA_RESTORE_STAGING_ROOT", str(stage))
    monkeypatch.setenv("SUTRA_RESTORED_DISPLAY_ROOT", r"\\host\share\team\restored")
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Asia/Kolkata")
    with session_scope(engine) as session:
        digest, _, backend = _seed_archived_asset(session, data=b"original bytes from tape")
        session.add(
            Intake(
                intake_id="delivery",
                label="Straße Shoot",
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
                receive_started_at=dt.datetime(2026, 12, 4, 20, tzinfo=dt.UTC),
            )
        )
        session.flush()
        for path in ["A/one.mov", "AB/two.mov", "A/100%_!.mov"]:
            session.add(
                IngestItem(
                    intake_id="delivery",
                    logical_asset_hash=digest,
                    artifactclass="s-masters",
                    as_received_path=path,
                    virtual_path=path,
                    size_bytes=len(b"original bytes from tape"),
                )
            )
    monkeypatch.setattr(
        "sutradhara.backend.factory.MemoryBackend",
        lambda name: backend if name == "mem" else MemoryBackend(name),
    )
    return engine, digest, backend, root


@pytest.fixture
def setup(tmp_path, monkeypatch):
    engine, digest, backend, root = _seed_catalogue(tmp_path, monkeypatch)
    try:
        with TestClient(create_app(engine), headers=HEADERS) as client:
            yield client, engine, digest, backend, root
    finally:
        engine.dispose()


@pytest.fixture
def stopped_db(tmp_path, monkeypatch):
    engine, _, _, _ = _seed_catalogue(tmp_path, monkeypatch)
    engine.dispose()
    return Path(engine.url.database)


def counts(engine):
    with session_scope(engine) as session:
        return tuple(
            session.scalar(select(func.count()).select_from(model))
            for model in (ShareRestoreRequest, ShareRestoreItem, Job)
        )


def post(client, selections):
    return client.post("/api/ui/backup-restores", json={"selections": selections})


def _search_files(client, **params):
    response = client.get("/api/ui/backup-search", params=params)
    assert response.status_code == 200, response.text
    hits = response.json()["items"]
    assert hits
    assert all(hit["restorable"] for hit in hits)
    return [_hit_file(hit) for hit in hits]


def _tagged(page, choice, *, raw_path=None):
    current = {**choice, "catalogue_id": page["catalogue_id"]}
    if choice["kind"] == "file":
        current["file_token"] = _digest(
            choice["item_id"],
            choice["intake_id"],
            raw_path if raw_path is not None else choice["path"],
        )
    return current


def _delivery_files(page=None):
    files = [
        {"kind": "file", "item_id": 1, "intake_id": "delivery", "path": "A/one.mov"},
        {"kind": "file", "item_id": 2, "intake_id": "delivery", "path": "AB/two.mov"},
        {"kind": "file", "item_id": 3, "intake_id": "delivery", "path": "A/100%_!.mov"},
    ]
    return files if page is None else [_tagged(page, choice) for choice in files]


def _changed_response(count, paths):
    return {
        "detail": {
            "error": "selection_changed",
            "detail": "Some selected files no longer match the archive's records. "
            "Search again and select the files you want.",
            "count": count,
            "paths": paths,
        }
    }


def _seed_clip(engine, backend, intake_id, data):
    backend.add(data)
    with session_scope(engine) as session:
        digest, _, _ = _seed_archived_asset(session, data=data)
        session.add(
            Intake(
                intake_id=intake_id,
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
            )
        )
        session.flush()
        session.add(
            IngestItem(
                intake_id=intake_id,
                logical_asset_hash=digest,
                artifactclass="s-masters",
                as_received_path="clip.mov",
                virtual_path="clip.mov",
                size_bytes=len(data),
            )
        )


def test_recovered_catalogue_reuses_kept_file_id(setup, tmp_path):
    client, engine, _, backend, root = setup
    path = tmp_path / "recovered.db"
    _backup(engine, path)
    _seed_clip(engine, backend, "Monday", b"Monday bytes")
    (kept,) = _search_files(client, intake_id="Monday")
    with _opened(path) as (other, recovered):
        _refused(other, [kept], _FOREIGN)
        _seed_clip(recovered, backend, "Friday", b"Friday bytes")
        (replacement,) = _search_files(other, intake_id="Friday")
        assert kept["intake_id"] == "Monday"
        assert kept["path"] == "clip.mov"
        assert replacement["intake_id"] == "Friday"
        for key in ("kind", "item_id", "path"):
            assert replacement[key] == kept[key]
        for choice, database in ((kept, Path(engine.url.database)), (replacement, path)):
            assert choice["catalogue_id"] == _decoded_id(database)
            assert choice["file_token"] == _digest(
                choice["item_id"], choice["intake_id"], "clip.mov"
            )
        assert kept["catalogue_id"] != replacement["catalogue_id"]
        _refused(other, [kept], _FOREIGN)
        assert counts(recovered) == (0, 0, 0)
        assert JobWorker(recovered).drain() == []
        assert not any(path.is_file() for path in root.rglob("*"))


def _check_saved_files(client, engine, request_id, expected, *, item_reads):
    statements = []

    def observe(conn, cursor, statement, params, context, many):
        statements.append(statement.strip().lower())

    for url in ("/api/ui/backup-restores/" + request_id, "/api/ui/backup-restores"):
        statements.clear()
        event.listen(engine, "before_cursor_execute", observe)
        try:
            response = client.get(url)
        finally:
            event.remove(engine, "before_cursor_execute", observe)
        assert response.status_code == 200, response.text
        payload = response.json()
        if "requests" in payload:
            (payload,) = [row for row in payload["requests"] if row["request_id"] == request_id]
        assert payload["selections"] == expected
        assert sum("share_restore_item" in sql for sql in statements) == item_reads
        assert not any(sql.startswith(("insert", "update", "delete")) for sql in statements)
    return payload["selections"]


def test_fresh_file_restores_search_identity_and_bytes(setup):
    client, engine, _, _, root = setup
    kept = _search_files(client, q="one.mov")
    assert kept == [_delivery_files(_page_of(client))[0]]
    result = post(client, kept)
    assert result.status_code == 201, result.text
    assert counts(engine) == (1, 1, 1)
    request_id = result.json()["request_id"]
    with session_scope(engine) as session:
        assert session.get(ShareRestoreRequest, request_id).selections == kept
    _check_saved_files(client, engine, request_id, kept, item_reads=0)
    (outcome,) = JobWorker(engine).drain()
    assert outcome.job_id == result.json()["job_id"]
    assert outcome.result.ok, outcome
    (restored,) = root.glob("*/A/one.mov")
    assert restored.read_bytes() == b"original bytes from tape"


def test_old_tab_and_invalid_file_fields(setup):
    client, engine, _, _, _ = setup
    complete = _delivery_files(_page_of(client))[0]
    invalid = []
    for field in ("intake_id", "path"):
        invalid.append({key: value for key, value in complete.items() if key != field})
        invalid.extend([{**complete, field: ""}, {**complete, field: 1}])
    for selection in invalid:
        response = post(client, [selection])
        assert response.status_code == 400, response.text
        assert response.json() == {
            "detail": {"error": "bad_request", "detail": "invalid selection fields"}
        }
        assert counts(engine) == (0, 0, 0)


def _assert_unavailable(client, request_id):
    for url in ("/api/ui/backup-restores/" + request_id, "/api/ui/backup-restores"):
        response = client.get(url)
        assert response.status_code == 503, response.text
        assert response.json()["detail"]["error"] == "unavailable"


def test_old_record_replays_frozen_files_only(setup):
    client, engine, _, _, _ = setup
    result = post(client, [_scope_choice(_page_of(client))])
    assert result.status_code == 201, result.text
    request_id = result.json()["request_id"]
    expected = _delivery_files()
    legacy = [{"kind": "file", "item_id": n} for n in (1, 2, 3)]
    with session_scope(engine) as session:
        session.get(ShareRestoreRequest, request_id).selections = legacy
    with session_scope(engine) as session:
        session.get(IngestItem, 1).as_received_path = "changed.mov"
    saved = _check_saved_files(client, engine, request_id, expected, item_reads=1)
    with session_scope(engine) as session:
        assert session.get(ShareRestoreRequest, request_id).selections == legacy
    _refused(client, saved, _OLD)
    assert counts(engine) == (1, 3, 1)
    with session_scope(engine) as session:
        session.get(IngestItem, 1).as_received_path = "A/one.mov"
    _refused(client, saved, _OLD)
    fresh = _search_files(client)
    replay = post(client, fresh)
    assert replay.status_code == 201, replay.text
    replay_id = replay.json()["request_id"]
    assert replay_id != request_id

    # Two legacy requests share one page read, with distinct frozen row ids.
    with session_scope(engine) as session:
        session.get(ShareRestoreRequest, replay_id).selections = legacy
    _check_saved_files(client, engine, replay_id, expected, item_reads=1)
    for invalid in (
        [],
        legacy[0],
        [None],
        [expected[0], *legacy[1:]],
        [fresh[0], *expected[1:]],
        [{**fresh[0], "catalogue_id": uuid.uuid4().hex}, *fresh[1:]],
        [{**fresh[0], "file_token": "Z" * 64}, *fresh[1:]],
        [{**legacy[0], "item_id": True}, *legacy[1:]],
        [{**expected[0], "item_id": 0}],
        [{**expected[0], "item_id": True}],
        [{**expected[0], "kind": "folder"}],
        [{**expected[0], "extra": 1}],
        [{**expected[0], "path": ""}],
        [{**expected[0], "intake_id": 1}],
    ):
        with session_scope(engine) as session:
            session.get(ShareRestoreRequest, request_id).selections = invalid
        _assert_unavailable(client, request_id)

    first = select(ShareRestoreItem).where(
        ShareRestoreItem.request_id == request_id, ShareRestoreItem.ordinal == 0
    )
    with session_scope(engine) as session:
        session.get(ShareRestoreRequest, request_id).selections = legacy
        session.scalar(first).occurrence_id = 2
    _assert_unavailable(client, request_id)
    with session_scope(engine) as session:
        item = session.scalar(first)
        item.occurrence_id = 1
        session.add(
            ShareRestoreItem(
                request_id=request_id,
                ordinal=3,
                occurrence_id=item.occurrence_id,
                intake_id=item.intake_id,
                label=item.label,
                path=item.path,
                asset_hash=item.asset_hash,
                artifactclass=item.artifactclass,
                size_bytes=item.size_bytes,
                published=False,
            )
        )
    _assert_unavailable(client, request_id)
    with session_scope(engine) as session:
        items = session.scalars(
            select(ShareRestoreItem).where(
                ShareRestoreItem.request_id == request_id, ShareRestoreItem.ordinal >= 2
            )
        )
        for item in items:
            session.delete(item)
    _assert_unavailable(client, request_id)


def test_several_changed_files_preserve_submission_order(setup):
    client, engine, digest, _, _ = setup
    with session_scope(engine) as session:
        for index in range(21):
            path = f"Clips (1)/{index}.mov"
            session.add(
                IngestItem(
                    intake_id="delivery",
                    logical_asset_hash=digest,
                    artifactclass="s-masters",
                    as_received_path=path,
                    virtual_path=path,
                    size_bytes=len(b"original bytes from tape"),
                )
            )
    files = _search_files(client)
    changed = list(reversed(files[3:]))
    assert len(changed) == 21
    with session_scope(engine) as session:
        for kept in changed:
            session.get(IngestItem, kept["item_id"]).as_received_path = kept["path"].lower()
    scope = _scope_choice(files[0])
    with _no_restore_work(client):
        response = post(client, [*changed, files[0], scope])
        assert response.status_code == 409, response.text
        assert response.json() == _changed_response(21, [kept["path"] for kept in changed[:20]])
    assert counts(engine) == (0, 0, 0)

    stale = changed[0]
    path = stale["path"]
    matching = next(row for row in _search_files(client) if row["item_id"] == stale["item_id"])
    assert matching["path"] == path.lower()
    with _no_restore_work(client):
        mixed = post(client, [stale, matching])
        assert mixed.status_code == 409, mixed.text
        assert mixed.json() == _changed_response(1, [path])
    with _no_restore_work(client):
        repeated = post(client, [stale, stale])
        assert repeated.status_code == 409, repeated.text
        assert repeated.json() == _changed_response(2, [path, path])
    missing_file = _tagged(matching, {**matching, "item_id": 9999})
    missing = post(client, [stale, missing_file])
    assert missing.status_code == 404, missing.text
    assert missing.json()["detail"]["error"] == "not_found"
    assert counts(engine) == (0, 0, 0)


@pytest.mark.parametrize("group", ["sutradhara-ingest", "sutradhara-oversight"])
def test_backup_restore_requires_can_restore_without_writing_rows(setup, group):
    """Find refuses non-restoring roles before queuing any restore work."""
    client, engine, _, _, _ = setup
    page = _page_of(client)
    client.headers["X-Authentik-Groups"] = group

    response = post(client, [_delivery_files(page)[1]])

    assert response.status_code == 403, response.text
    assert response.json() == {
        "detail": {"error": "forbidden", "detail": "your group doesn't permit this"}
    }
    assert counts(engine) == (0, 0, 0)


@pytest.mark.parametrize("group", ["sutradhara-ingest", "sutradhara-oversight"])
def test_view_only_login_reads_all_find_gets(setup, group):
    """View-only Find logins can search and read admitted restore requests."""
    client, _, _, _, _ = setup
    page = _page_of(client)
    response = post(client, [_delivery_files(page)[0]])
    assert response.status_code == 201, response.text
    request_id = response.json()["request_id"]

    client.headers["X-Authentik-Groups"] = group

    response = client.get("/api/ui/backup-search")
    assert response.status_code == 200, response.text

    response = client.get("/api/ui/backup-restores")
    assert response.status_code == 200, response.text
    assert request_id in [row["request_id"] for row in response.json()["requests"]], response.text

    response = client.get("/api/ui/backup-restores/" + request_id)
    assert response.status_code == 200, response.text
    assert response.json()["request_id"] == request_id, response.text


@pytest.mark.parametrize("query", ["", "STRASSE"])
def test_search_page_bounds_loaded_copies(setup, query):
    """Eligibility for three hits must not load every copy on their shared backend."""
    client, engine, _, _, _ = setup
    with session_scope(engine) as session:
        for index in range(24):
            _seed_archived_asset(session, data=f"unrelated archived asset {index}".encode())
    loaded = []

    def copy_loaded(copy, context):
        loaded.append(copy.id)

    event.listen(Copy, "load", copy_loaded)
    try:
        response = client.get("/api/ui/backup-search", params={"q": query})
    finally:
        event.remove(Copy, "load", copy_loaded)
    assert response.status_code == 200, response.text
    items = response.json()["items"]
    assert len(items) == 3
    assert all(item["restorable"] for item in items)
    # At most two page-local reads per result; unrelated copies are never needed.
    assert len(loaded) <= 2 * len(items), loaded


def test_search_unicode_literal_scope_dates_and_sql_limit(setup):
    client, engine, _, backend, _ = setup
    statements = []

    def sql(conn, cursor, statement, params, context, many):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", sql)
    try:
        backend.read_range = lambda *a: pytest.fail("search read tape")
        result = client.get("/api/ui/backup-search", params={"q": "STRASSE"})
        assert result.status_code == 200, result.text
        assert len(result.json()["items"]) == 3
        assert all(item["restorable"] for item in result.json()["items"])
        assert result.json()["destination"] == {
            "relative": "team/restored",
            "windows": r"\\host\share\team\restored",
        }
        assert len(client.get("/api/ui/backup-search", params={"q": "%_!"}).json()["items"]) == 1
        scoped = client.get(
            "/api/ui/backup-search", params={"intake_id": "delivery", "path_prefix": "A"}
        )
        assert [x["path"] for x in scoped.json()["items"]] == ["A/one.mov", "A/100%_!.mov"]
        assert (
            len(
                client.get(
                    "/api/ui/backup-search", params={"from": "2026-12-05", "to": "2026-12-06"}
                ).json()["items"]
            )
            == 3
        )
        assert (
            client.get("/api/ui/backup-search", params={"to": "2026-12-05"}).json()["items"] == []
        )
        page_sql = [s for s in statements if "casefold(" in s]
        assert page_sql
        assert all(
            "LIMIT" in s and "ORDER BY ingest_item.id" in s and "NOT (EXISTS" in s for s in page_sql
        )
        assert any("ingest_item.intake_id =" in s and "LIKE" in s for s in page_sql)
    finally:
        event.remove(engine, "before_cursor_execute", sql)


def test_fifty_one_rows_two_pages_and_duplicate_hash_occurrences(setup):
    client, engine, digest, _, _ = setup
    with session_scope(engine) as session:
        for index in range(48):
            session.add(
                IngestItem(
                    intake_id="delivery",
                    logical_asset_hash=digest,
                    artifactclass="s-masters",
                    as_received_path=f"extra/{index}",
                    virtual_path=f"extra/{index}",
                    size_bytes=24,
                )
            )
    first = client.get("/api/ui/backup-search").json()
    second = client.get("/api/ui/backup-search?offset=50").json()
    assert len(first["items"]) == 50
    assert first["next_offset"] == 50
    assert len(second["items"]) == 1
    assert second["next_offset"] is None
    ids = [row["item_id"] for row in first["items"] + second["items"]]
    assert len(set(ids)) == 51
    assert ids == sorted(ids)


def test_atomic_overlap_and_frozen_get_selections(setup):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    result = post(
        client,
        [
            _scope_choice(page, path="A"),
            _delivery_files(page)[0],
            _scope_choice(page),
        ],
    )
    assert result.status_code == 201, result.text
    assert result.json()["queue_position"] == 1
    assert counts(engine) == (1, 3, 1)
    detail = client.get("/api/ui/backup-restores/" + result.json()["request_id"]).json()
    assert detail["selections"] == _delivery_files(page)
    assert detail["files_total"] == 3
    assert detail["files_done"] == 0
    assert detail["bytes_total"] == 3 * len(b"original bytes from tape")
    assert detail["output_folders"] == []
    assert detail["error"] is None
    assert "Straße Shoot" in detail["selection_label"]
    assert "A" in detail["selection_label"]
    assert detail["requested_at"].endswith("+00:00")
    again = post(client, detail["selections"])
    assert again.status_code == 201
    assert again.json()["queue_position"] == 2
    assert again.json()["request_id"] != detail["request_id"]
    recent = client.get("/api/ui/backup-restores").json()
    assert [r["request_id"] for r in recent["requests"]] == [
        again.json()["request_id"],
        detail["request_id"],
    ]


def test_denied_mixed_selection_has_no_rows(setup):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    with session_scope(engine) as session:
        digest, _, _ = _seed_archived_asset(
            session, data=b"private extra bytes", artifactclass="private", privacy="p2"
        )
        session.add(
            IngestItem(
                intake_id="delivery",
                logical_asset_hash=digest,
                artifactclass="private",
                as_received_path="private.mov",
                virtual_path="private.mov",
                size_bytes=len(b"private extra bytes"),
            )
        )
    result = post(client, [_scope_choice(page)])
    assert counts(engine) == (0, 0, 0)
    assert result.status_code == 409, result.text
    assert result.json() == {
        "detail": {
            "error": "unrestorable",
            "detail": "Private: restore by command",
            "count": 1,
            "paths": ["private.mov"],
        }
    }


def test_rollback_after_submit_flush_leaves_zero_rows(setup, monkeypatch):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    observed = []

    def rollback(session):
        observed.append(
            tuple(
                session.scalar(select(func.count()).select_from(model))
                for model in (ShareRestoreRequest, ShareRestoreItem, Job)
            )
        )
        raise ValueError("injected transaction rollback")

    monkeypatch.setattr(routes, "queue_positions", rollback)
    assert post(client, [_scope_choice(page)]).status_code == 503
    assert observed == [(1, 3, 1)]
    independent = make_engine(str(engine.url))
    try:
        assert counts(independent) == (0, 0, 0)
    finally:
        independent.dispose()


@pytest.mark.parametrize(
    ("selection", "status"),
    [
        ([], 400),
        ([{"kind": "file", "item_id": True, "intake_id": "delivery", "path": "A/one.mov"}], 400),
        (
            [
                {
                    "kind": "file",
                    "item_id": 1,
                    "override": True,
                    "intake_id": "delivery",
                    "path": "A/one.mov",
                }
            ],
            400,
        ),
        ([{"kind": "folder", "intake_id": "delivery", "path": "../A"}], 400),
        ([{"kind": "file", "item_id": 9999, "intake_id": "delivery", "path": "A/one.mov"}], 404),
        ([{"kind": "delivery", "intake_id": "missing"}], 404),
        ([{"kind": "folder", "intake_id": "delivery", "path": "missing"}], 404),
    ],
)
def test_malformed_and_unknown_selection(setup, selection, status):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    response = post(client, [_tagged(page, choice) for choice in selection])
    assert response.status_code == status, response.text
    assert set(response.json()) == {"detail"}
    assert counts(engine) == (0, 0, 0)


def test_auth_middleware_config_and_route_envelopes(setup, monkeypatch):
    client, _, _, _, _ = setup
    page = _page_of(client)
    client.headers["X-Authentik-Groups"] = "no-role"
    for path in (
        "/api/ui/backup-search",
        "/api/ui/backup-restores",
        "/api/ui/backup-restores/missing",
    ):
        response = client.get(path)
        assert response.status_code == 403
        assert response.json() == {
            "detail": {"error": "forbidden", "detail": "operator has no sutradhara role"}
        }
    assert post(client, [_delivery_files(page)[0]]).status_code == 403
    client.headers.update(HEADERS)
    assert client.get("/api/ui/backup-restores/missing").status_code == 404
    assert client.get("/api/ui/backup-search?limit=1").status_code == 400
    assert client.get("/api/ui/backup-search?offset=-1").status_code == 400
    assert client.get("/api/ui/backup-search?from=bad").status_code == 400
    assert client.get("/api/ui/backup-search?from=2026-12-06&to=2026-12-05").status_code == 400
    assert client.get("/api/ui/backup-search?path_prefix=A").status_code == 400
    assert (
        client.post(
            "/api/ui/backup-restores", json={"selections": [], "destination": "/tmp"}
        ).status_code
        == 400
    )
    media = client.post("/api/ui/backup-restores", content="{}")
    assert media.status_code == 415
    assert media.json()["error"] == "unsupported_media_type"
    origin = client.post("/api/ui/backup-restores", json={}, headers={"Origin": "http://elsewhere"})
    assert origin.status_code == 403
    assert origin.json()["error"] == "forbidden_origin"
    monkeypatch.delenv("SUTRA_RESTORED_ROOT")
    assert client.get("/api/ui/backup-search").status_code == 503
    assert client.get("/api/ui/backup-restores").status_code == 200


def test_empty_delivery_and_unavailable_staging_refuse_truthfully(setup, monkeypatch):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id="empty",
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
            )
        )
    empty = post(client, [_scope_choice(page, "empty")])
    assert empty.status_code == 400
    assert counts(engine) == (0, 0, 0)
    monkeypatch.setenv("SUTRA_RESTORED_DISPLAY_ROOT", "C:\\restored")
    assert client.get("/api/ui/backup-search").status_code == 503
    monkeypatch.delenv("SUTRA_RESTORED_DISPLAY_ROOT")
    assert client.get("/api/ui/backup-search").json()["destination"]["windows"] is None
    monkeypatch.delenv("SUTRA_RESTORE_STAGING_ROOT")
    assert client.get("/api/ui/backup-search").status_code == 503
    assert post(client, [_delivery_files(page)[0]]).status_code == 503
    assert client.get("/api/ui/backup-restores").status_code == 200
    assert counts(engine) == (0, 0, 0)


def test_find_redacts_original_paths_and_labels_in_all_responses(setup):
    client, engine, _, _, _ = setup
    page = _page_of(client)
    with session_scope(engine) as session:
        session.get(Intake, "delivery").label = "Shoot /srv/private/catalog"
        session.get(IngestItem, 1).as_received_path = "/srv/private/original.mov"
    rows = client.get("/api/ui/backup-search").json()["items"]
    assert rows[0]["path"] == "<path>"
    assert rows[0]["delivery"] == "Shoot <path>"
    assert rows[1]["path"] == "AB/two.mov"
    denied = post(
        client,
        [
            _tagged(
                page,
                {**_delivery_files()[0], "path": "<path>"},
                raw_path="/srv/private/original.mov",
            )
        ],
    )
    assert denied.status_code == 409
    assert denied.json()["detail"]["paths"] == ["<path>"]
    assert counts(engine) == (0, 0, 0)
    admitted = post(client, [_delivery_files(page)[1]])
    assert admitted.status_code == 201
    request_id = admitted.json()["request_id"]
    with session_scope(engine) as session:
        record = session.get(ShareRestoreRequest, request_id)
        assert record.selection_label == "Shoot <path> AB/two.mov"
        # Older frozen metadata must be safe too, without rewriting stored facts.
        record.selection_label = "Old /srv/private/label"
        record.current_file = "/srv/private/old.mov"
        record.output_folders = [
            {
                "relative": "team/restored/ordinary",
                "windows": r"\\host\share\team\restored\ordinary",
            }
        ]
    detail = client.get("/api/ui/backup-restores/" + request_id).json()
    recent = client.get("/api/ui/backup-restores").json()["requests"][0]
    for payload in (detail, recent):
        assert payload["selection_label"] == "Old <path>"
        assert payload["current_file"] == "<path>"
        assert payload["output_folders"] == [
            {
                "relative": "team/restored/ordinary",
                "windows": r"\\host\share\team\restored\ordinary",
            }
        ]


@pytest.mark.parametrize("kind", ["rem_tape", "plain_disk", "s3"])
def test_backend_configuration_errors_have_unavailable_envelope(setup, kind):
    from sutradhara.catalog.models import Backend
    from sutradhara.catalog.types import BackendKind

    client, engine, _, _, _ = setup
    page = _page_of(client)
    with session_scope(engine) as session:
        backend = session.scalar(select(Backend))
        backend.kind = BackendKind(kind)
        backend.config = {"bucket": 42} if kind == "s3" else {}
    response = post(client, [_delivery_files(page)[0]])
    assert response.status_code == 503
    assert response.json()["detail"]["error"] == "unavailable"
    assert set(response.json()) == {"detail"}
    assert counts(engine) == (0, 0, 0)


def test_unmapped_privacy_does_not_suggest_cli(setup):
    from sutradhara.catalog.models import ArtifactClassPolicyRecord
    from sutradhara.share_restore import PRIVACY_UNMAPPED

    client, engine, _, _, _ = setup
    page = _page_of(client)
    with session_scope(engine) as session:
        session.get(ArtifactClassPolicyRecord, "s-masters").hdcache_config = {
            "enabled": True,
            "privacy_level": "p4",
        }
    response = post(client, [_delivery_files(page)[0]])
    assert response.status_code == 409
    assert response.json()["detail"]["detail"] == PRIVACY_UNMAPPED
    assert "command" not in response.text
    assert client.get("/api/ui/backup-search").json()["items"][0]["reason"] == PRIVACY_UNMAPPED
    assert counts(engine) == (0, 0, 0)


@pytest.mark.parametrize("label", [None, ""])
def test_displayed_fallback_delivery_name_is_searchable(setup, label):
    client, engine, _, _, _ = setup
    with session_scope(engine) as session:
        session.get(Intake, "delivery").label = label
    response = client.get("/api/ui/backup-search", params={"q": "DELIVERY"})
    assert response.status_code == 200
    assert len(response.json()["items"]) == 3
    assert {row["delivery"] for row in response.json()["items"]} == {"delivery"}


@pytest.mark.parametrize("absolute", [False, True])
def test_path_fields_preserve_relative_punctuation_and_redact_absolute(setup, absolute):
    from sutradhara.catalog.models import LogicalAsset
    from sutradhara.catalog.types import AssetValidity

    client, engine, digest, _, _ = setup
    page = _page_of(client)
    path = "/srv/private/clip.mov" if absolute else "Shoot (1)/clip.mov"
    shown = "<path>" if absolute else path
    folders = [
        {
            "intake_id": "delivery",
            "relative": "/srv/private/folder" if absolute else "team/restored/Shoot (2)/part",
            "windows": r"C:\private\folder"
            if absolute
            else r"\\host\share\team\restored\Shoot (2)\part",
        }
    ]
    with session_scope(engine) as session:
        session.get(IngestItem, 1).as_received_path = path
    search = client.get("/api/ui/backup-search").json()
    assert search["items"][0]["path"] == shown
    response = post(client, [_delivery_files(page)[1]])
    assert response.status_code == 201
    request_id = response.json()["request_id"]
    with session_scope(engine) as session:
        session.get(LogicalAsset, digest).validity = AssetValidity.SUSPECT
        record = session.get(ShareRestoreRequest, request_id)
        record.current_file = path
        record.output_folders = folders
    denied = post(client, [_tagged(page, {**_delivery_files()[0], "path": shown}, raw_path=path)])
    assert denied.status_code == 409
    assert denied.json()["detail"]["paths"] == [shown]
    detail = client.get("/api/ui/backup-restores/" + request_id).json()
    recent = client.get("/api/ui/backup-restores").json()["requests"][0]
    for payload in (detail, recent):
        assert payload["current_file"] == shown
        assert payload["output_folders"] == (
            [{"intake_id": "delivery", "relative": "<path>", "windows": "<path>"}]
            if absolute
            else folders
        )


_ATTR = "user.sutradhara.catalogue_id"
_SEARCH = "/api/ui/backup-search"
_RESTORES = "/api/ui/backup-restores"


def _conflict(code, text):
    return {"detail": {"error": code, "detail": text}}


_FOREIGN = _conflict(
    "catalogue_changed",
    "This request carries a catalogue identity that does not match the current catalogue. Search again and select the files.",
)
_OLD = _conflict(
    "basket_before_update",
    "This selection lacks the required information. Reload Find and select the files again.",
)
_AMBIGUOUS = {
    "delivery": _conflict(
        "ambiguous_scope",
        "This delivery cannot be identified uniquely. Select its files one by one.",
    ),
    "folder": _conflict(
        "ambiguous_scope", "This folder cannot be identified by name; select its files one by one"
    ),
}


def _page_of(client, **params):
    response = client.get(_SEARCH, params=params)
    assert response.status_code == 200, response.text
    return response.json()


def _hit_file(hit):
    fields = ("item_id", "intake_id", "path", "catalogue_id", "file_token")
    return {"kind": "file", **{key: hit[key] for key in fields if key in hit}}


def _scope_choice(page, intake_id="delivery", path=None):
    choice = {"kind": "delivery", "intake_id": intake_id}
    if path is not None:
        choice.update(kind="folder", path=path)
    if "catalogue_id" in page:
        choice["catalogue_id"] = page["catalogue_id"]
    return choice


def _digest(number, intake_id, path):
    raw = json.dumps([number, intake_id, path], ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _mark(path):
    try:
        return os.getxattr(path, _ATTR)
    except OSError as exc:
        if exc.errno != errno.ENODATA:
            raise
        return None


def _decoded_id(path):
    mark = _mark(path)
    assert mark is not None
    assert len(mark) == 24
    identity = uuid.UUID(bytes=mark[:16])
    assert identity.variant == uuid.RFC_4122
    assert identity.version == 4
    assert int.from_bytes(mark[16:], "big") == path.stat().st_ino
    return identity.hex


def _backup(engine, path):
    assert not path.exists()
    with engine.connect() as source, closing(sqlite3.connect(path)) as target:
        source.connection.driver_connection.backup(target)
    assert _mark(path) is None


def _settled(path):
    for suffix in ("-wal", "-shm", "-journal"):
        assert not Path(str(path) + suffix).exists()
    return path.read_bytes()


@contextmanager
def _opened(path, *, ensure_schema=True):
    engine = make_engine(f"sqlite:///{path}")
    try:
        with TestClient(create_app(engine, ensure_schema=ensure_schema), headers=HEADERS) as client:
            yield client, engine
    finally:
        engine.dispose()


@contextmanager
def _no_restore_work(client):
    engine = client.app.state.engine
    before = counts(engine)
    writes = []

    def observe(conn, cursor, statement, params, context, many):
        if statement.lstrip().upper().startswith(("INSERT", "UPDATE", "DELETE")):
            writes.append(statement)

    event.listen(engine, "before_cursor_execute", observe)
    try:
        with (
            patch.object(routes, "_denial", wraps=routes._denial) as denial,
            patch.object(routes, "submit", wraps=routes.submit) as submit,
        ):
            yield
    finally:
        event.remove(engine, "before_cursor_execute", observe)
    denial.assert_not_called()
    submit.assert_not_called()
    assert writes == []
    assert counts(engine) == before


def _refused(client, choices, expected):
    with _no_restore_work(client):
        response = post(client, choices)
        assert response.status_code == 409, response.text
        assert response.json() == expected
    return response


def _search_refused(client, expected, **params):
    with _no_restore_work(client):
        response = client.get(_SEARCH, params=params)
        assert response.status_code == 409, response.text
        assert response.json() == expected


def test_foreign_catalogue_reuses_identical_public_file(setup, tmp_path):
    client, engine, _, backend, root = setup
    copy = tmp_path / "copy.db"
    _backup(engine, copy)
    _seed_clip(engine, backend, "Monday", b"Monday bytes")
    (original,) = _page_of(client, intake_id="Monday")["items"]
    assert original["restorable"]
    kept = _hit_file(original)
    with _opened(copy) as (other, recovered):
        _seed_clip(recovered, backend, "Monday", b"Friday bytes")
        (replacement,) = _page_of(other, intake_id="Monday")["items"]
        assert replacement["restorable"]
        fresh = _hit_file(replacement)
        for key in ("item_id", "intake_id", "path"):
            assert kept[key] == fresh[key]
        _refused(other, [kept], _FOREIGN)
        assert counts(recovered) == (0, 0, 0)
        assert JobWorker(recovered).drain() == []
        assert not any(path.is_file() for path in root.rglob("*"))
        _refused(other, [kept], _FOREIGN)
        _refused(other, [fresh, kept], _FOREIGN)
        assert kept["catalogue_id"] != fresh["catalogue_id"]
        assert kept["file_token"] == fresh["file_token"]
        result = post(other, [fresh])
        assert result.status_code == 201, result.text
        (outcome,) = JobWorker(recovered).drain()
        assert outcome.result.ok, outcome
        (restored,) = root.glob("*/clip.mov")
        assert restored.read_bytes() == b"Friday bytes"


def test_raw_token_distinguishes_redacted_files(setup):
    client, engine, _, backend, _ = setup
    monday, friday = r"C:\Monday", r"C:\Friday"
    _seed_clip(engine, backend, monday, b"recording")
    before = _page_of(client)
    hit = before["items"][-1]
    assert hit["restorable"]
    assert hit["intake_id"] == "<path>"
    with session_scope(engine) as session:
        session.add(
            Intake(
                intake_id=friday,
                operator="test",
                source_kind="share",
                artifactclass="s-masters",
                status="registered",
            )
        )
        session.flush()
        session.get(IngestItem, hit["item_id"]).intake_id = friday
    after = _page_of(client)
    moved = after["items"][-1]
    assert moved["restorable"]
    assert moved["intake_id"] == "<path>"
    assert moved["item_id"] == hit["item_id"]
    assert moved["path"] == hit["path"] == "clip.mov"
    _refused(client, [_hit_file(hit)], _changed_response(1, ["clip.mov"]))

    def absolute(path):
        with session_scope(engine) as session:
            session.get(IngestItem, 1).as_received_path = path
        return _page_of(client)

    first = absolute("/one.mov")
    second = absolute("/two.mov")
    old, new = first["items"][0], second["items"][0]
    assert old["path"] == new["path"] == "<path>"
    with _no_restore_work(client):
        response = post(client, [_hit_file(old)])
        assert response.status_code == 409, response.text
        assert response.json()["detail"]["error"] == "selection_changed"
        assert response.json() == _changed_response(1, ["<path>"])

    _refused(
        client, [{**_hit_file(moved), "path": "altered.mov"}], _changed_response(1, ["altered.mov"])
    )
    for page, row, intake, path in (
        (before, hit, monday, "clip.mov"),
        (after, moved, friday, "clip.mov"),
        (first, old, "delivery", "/one.mov"),
        (second, new, "delivery", "/two.mov"),
    ):
        assert row["file_token"] == _digest(row["item_id"], intake, path)
        assert row["catalogue_id"] == page["catalogue_id"] == before["catalogue_id"]


def test_pre_update_and_malformed_baskets(setup):
    client, engine, _, _, _ = setup
    plain = _delivery_files()[0]
    _refused(client, [plain], _OLD)
    for old in (
        {"kind": "file", "item_id": 1},
        {"kind": "delivery", "intake_id": "delivery"},
        {"kind": "folder", "intake_id": "delivery", "path": "A"},
    ):
        _refused(client, [old], _OLD)
    page = _page_of(client)
    current = _hit_file(page["items"][0])
    foreign = {**current, "catalogue_id": uuid.uuid4().hex}
    _refused(client, [foreign, plain], _OLD)
    invalid = [
        {**current, "extra": 1},
        {**plain, "item_id": True},
        {**_scope_choice(page), "file_token": current["file_token"]},
        _scope_choice(page, path=""),
        _scope_choice(page, path="../A"),
    ]
    for field in ("catalogue_id", "file_token"):
        invalid.append({k: v for k, v in current.items() if k != field})
        size = len(current[field])
        for bad in ("", None, 1, "z" * size, "A" * size, "a" * (size - 1), "a" * (size + 1)):
            invalid.append({**current, field: bad})
    for choice in invalid:
        with _no_restore_work(client):
            response = post(client, [foreign, plain, choice])
            assert response.status_code == 400, response.text
            assert response.json()["detail"]["error"] == "bad_request"
    assert counts(engine) == (0, 0, 0)


def test_history_survives_backup_and_repeated_placement(stopped_db):
    copy = stopped_db.with_name("history.db")
    with _opened(stopped_db) as (client, engine):
        source = _page_of(client)
        result = post(client, [_scope_choice(source)])
        assert result.status_code == 201, result.text
        request_id = result.json()["request_id"]
        (outcome,) = JobWorker(engine).drain()
        assert outcome.result.ok, outcome
        with session_scope(engine) as session:
            saved = session.get(ShareRestoreRequest, request_id).selections
        _backup(engine, copy)
    settled = _settled(copy)
    with _opened(stopped_db) as (client, _):
        replay = post(client, saved)
        assert replay.status_code == 201, replay.text
    with _opened(copy) as (client, engine):
        detail = client.get(_RESTORES + "/" + request_id).json()
        _refused(client, detail["selections"], _FOREIGN)
        assert saved == [_hit_file(row) for row in source["items"]]
        with session_scope(engine) as session:
            assert session.get(ShareRestoreRequest, request_id).selections == saved
        recent = _check_saved_files(client, engine, request_id, saved, item_reads=0)
        _refused(client, recent, _FOREIGN)
        assert counts(engine) == (1, 3, 1)
        page = _page_of(client)
        ids = [source["catalogue_id"], page["catalogue_id"]]
        assert ids[0] != ids[1]

    for _ in range(2):
        kept = _hit_file(page["items"][0])
        _settled(copy)
        fd, name = tempfile.mkstemp(dir=copy.parent)
        with os.fdopen(fd, "wb") as target:
            target.write(settled)
        os.replace(name, copy)
        with _opened(copy) as (client, _engine):
            page = _page_of(client)
            assert page["catalogue_id"] not in ids
            ids.append(page["catalogue_id"])
            _refused(client, [kept], _FOREIGN)

    with _opened(copy) as (client, engine):
        assert _page_of(client)["catalogue_id"] == ids[-1]
        with session_scope(engine) as session:
            session.get(ShareRestoreRequest, request_id).selections = _delivery_files()
        old = _check_saved_files(client, engine, request_id, _delivery_files(), item_reads=0)
        _refused(client, old, _OLD)
    _settled(copy)


def test_foreign_scopes_and_search_pages(setup, tmp_path):
    client, engine, _, _, _ = setup
    source = _page_of(client)
    path = tmp_path / "another.db"
    _backup(engine, path)
    with _opened(path) as (other, recovered):
        folder = _scope_choice(source, path="A")
        delivery = _scope_choice(source)
        _refused(other, [folder], _FOREIGN)
        _refused(other, [delivery], _FOREIGN)
        page = _page_of(other)
        missing = {
            **_hit_file(page["items"][0]),
            "item_id": 9999,
            "file_token": _digest(9999, "delivery", "A/one.mov"),
        }
        _refused(other, [missing, delivery], _FOREIGN)
        for offset in (0, 50):
            for scope in (
                {"intake_id": "delivery", "path_prefix": "A"},
                {"intake_id": "delivery"},
                {},
            ):
                _search_refused(
                    other, _FOREIGN, catalogue_id=source["catalogue_id"], offset=offset, **scope
                )
        empty = _page_of(other, offset=50, catalogue_id=page["catalogue_id"])
        assert empty["items"] == []
        assert empty["catalogue_id"] == page["catalogue_id"]
        for params in (
            {"catalogue_id": ""},
            {"catalogue_id": "A" * 32},
            {"catalogue_id": "0" * 31},
            {"intake_id": "delivery", "path_prefix": ""},
        ):
            assert other.get(_SEARCH, params=params).status_code == 400
        assert counts(recovered) == (0, 0, 0)


def _startup_line(caplog):
    lines = [
        record.getMessage()
        for record in caplog.records
        if record.name == "sutradhara.api.app"
        and record.levelname == "WARNING"
        and "catalogue" in record.getMessage().lower()
    ]
    assert len(lines) == 1, lines
    return lines[0]


def _unavailable_find(client, choice):
    with _no_restore_work(client):
        search = client.get(_SEARCH)
        assert search.status_code == 503, search.text
        assert search.json()["detail"]["error"] == "unavailable"
    with _no_restore_work(client):
        restore = post(client, [choice])
        assert restore.status_code == 503, restore.text
        assert restore.json()["detail"]["error"] == "unavailable"
    assert client.get(_RESTORES).status_code == 200


def test_catalogue_startup_reset_and_faults(stopped_db, caplog):
    path = stopped_db.with_name("empty.db")
    engine = make_engine(f"sqlite:///{path}")
    try:
        create_all(engine)
    finally:
        engine.dispose()
    if _mark(path) is not None:
        os.removexattr(path, _ATTR)
    caplog.clear()
    with _opened(path, ensure_schema=False) as (client, _):
        first = _page_of(client)
        assert first["items"] == []
        initial = first["catalogue_id"]
        assert initial == _decoded_id(path)
        assert "minted" in _startup_line(caplog)
    for _ in range(2):
        caplog.clear()
        with _opened(path) as (client, engine):
            assert _page_of(client)["catalogue_id"] == initial == _decoded_id(path)
            assert "read" in _startup_line(caplog)
    engine = make_engine(f"sqlite:///{path}")
    try:
        reset_all(engine)
        reset_id = _decoded_id(path)
        assert reset_id != initial
    finally:
        engine.dispose()
    caplog.clear()
    with _opened(path) as (client, engine):
        page = _page_of(client)
        assert page["catalogue_id"] == reset_id
        assert "read" in _startup_line(caplog)
        choice = _scope_choice(page)
        mark = _mark(path)
        for broken in (
            b"bad",
            b"\0" * 16 + mark[16:],
            mark[:6] + b"\x10" + mark[7:],
            mark[:8] + b"\0" + mark[9:],
        ):
            os.setxattr(path, _ATTR, broken)
            engine.dispose()
            _unavailable_find(client, choice)
            assert _mark(path) == broken
        os.setxattr(path, _ATTR, mark)
        os.removexattr(path, _ATTR)
        engine.dispose()
        _unavailable_find(client, choice)
        assert _mark(path) is None
        assert counts(engine) == (0, 0, 0)
    caplog.clear()
    with (
        patch("os.getxattr", side_effect=OSError(errno.ENOTSUP, "sensitive failure")),
        _opened(path) as (client, engine),
    ):
        line = _startup_line(caplog)
        for word in ("Find", "storage", "permissions", "user extended attributes"):
            assert word in line
        assert str(path) not in line
        assert "sensitive failure" not in line
        _unavailable_find(client, choice)
        assert counts(engine) == (0, 0, 0)
    assert _mark(path) is None
    os.setxattr(path, _ATTR, b"broken")
    caplog.clear()
    with _opened(path) as (client, engine):
        assert "Find" in _startup_line(caplog)
        _unavailable_find(client, choice)
        assert _mark(path) == b"broken"
        engine.dispose()
        path.rename(path.with_suffix(".offline"))
        assert client.get(_SEARCH).status_code == 503
        assert _mark(path) is None
    caplog.clear()
    with _opened(stopped_db) as (client, _):
        assert _page_of(client)["catalogue_id"] not in {initial, reset_id}
        assert "read" in _startup_line(caplog)


def test_ambiguous_public_scopes(setup, tmp_path):
    client, engine, _, backend, _ = setup
    pristine = tmp_path / "pristine.db"
    _backup(engine, pristine)
    raw, literal = r"C:\Monday", "<path>"
    _seed_clip(engine, backend, raw, b"recording one")
    _seed_clip(engine, backend, literal, b"recording two")
    with session_scope(engine) as session:
        session.get(Intake, raw).label = "First shoot"
        session.get(Intake, literal).label = "Other shoot"
        for item in session.scalars(
            select(IngestItem).where(IngestItem.intake_id.in_([raw, literal]))
        ):
            item.as_received_path = "Shared/clip.mov"
    page = _page_of(client, q="First shoot")
    (hit,) = page["items"]
    assert hit["restorable"]
    assert hit["intake_id"] == literal
    delivery = _scope_choice(page, literal)
    _refused(client, [delivery], _AMBIGUOUS["delivery"])
    current = page["catalogue_id"]
    _search_refused(
        client, _AMBIGUOUS["delivery"], intake_id=literal, catalogue_id=current, q="First shoot"
    )
    _search_refused(client, _AMBIGUOUS["delivery"], intake_id=literal, offset=50)
    _refused(client, [_hit_file(hit), delivery], _AMBIGUOUS["delivery"])
    _refused(client, [_scope_choice(page, literal, "Shared")], _AMBIGUOUS["folder"])
    _search_refused(client, _AMBIGUOUS["folder"], intake_id=literal, path_prefix="Shared")

    for intake in ("A /one", "A /two"):
        _seed_clip(engine, backend, intake, intake.encode())
    _refused(client, [_scope_choice(page, "A <path>")], _AMBIGUOUS["delivery"])
    _search_refused(client, _AMBIGUOUS["delivery"], intake_id="A <path>")
    with session_scope(engine) as session:
        session.get(IngestItem, 1).as_received_path = "/one x/f"
        session.get(IngestItem, 2).as_received_path = "<path> x/g"
    paths = _page_of(client)["items"]
    assert [row["path"] for row in paths[:2]] == ["<path> x/f", "<path> x/g"]
    assert not paths[0]["restorable"]
    _refused(client, [_scope_choice(page, path="<path> x")], _AMBIGUOUS["folder"])
    _search_refused(client, _AMBIGUOUS["folder"], intake_id="delivery", path_prefix="<path> x")
    assert counts(engine) == (0, 0, 0)
    assert post(client, [_hit_file(hit)]).status_code == 201

    for index, intake in enumerate((raw, literal)):
        path = tmp_path / f"control{index}.db"
        shutil.copyfile(pristine, path)
        with _opened(path) as (control, database):
            _seed_clip(database, backend, intake, b"only clip")
            control_page = _page_of(control)
            own = _hit_file(control_page["items"][-1])
            scoped = _page_of(control, intake_id=literal, catalogue_id=control_page["catalogue_id"])
            assert [_hit_file(row) for row in scoped["items"]] == [own]
            admitted = post(control, [_scope_choice(control_page, literal)])
            assert admitted.status_code == 201, admitted.text
            _check_saved_files(
                control, database, admitted.json()["request_id"], [own], item_reads=0
            )


def _admin(url, command="rotate-catalogue-id", *, confirm=True):
    args = ["admin", command]
    if confirm:
        args.append("--i-mean-it")
    return CliRunner().invoke(cli, args, env={"SUTRADHARA_DB_URL": url}, catch_exceptions=False)


def test_maintenance_refuses_noncanonical_path_before_open(stopped_db, monkeypatch):
    monkeypatch.chdir(stopped_db.parent)
    other = stopped_db.parent / "other"
    (other / "sub").mkdir(parents=True)
    link = stopped_db.parent / "link"
    link.symlink_to(other / "sub", target_is_directory=True)
    decoy = other / stopped_db.name
    shutil.copyfile(stopped_db, decoy)
    via_link = link / ".." / stopped_db.name
    assert via_link.samefile(decoy)
    with _opened(via_link) as (client, engine):
        with engine.connect() as connection:
            main = connection.exec_driver_sql("PRAGMA database_list").one()
            assert Path(main.file).samefile(stopped_db)
        original = _page_of(client)["catalogue_id"]
    assert original == _decoded_id(stopped_db)
    before = _settled(stopped_db)
    alias = stopped_db.with_name("alias.db")
    alias.symlink_to(stopped_db)
    for path in (via_link, alias, f"{stopped_db.parent}/./{stopped_db.name}", "relative.db"):
        for command in ("reset", "rotate-catalogue-id"):
            with patch("sutradhara.cli.admin.make_engine", wraps=make_engine) as opened:
                refused = _admin(f"sqlite:///{path}", command)
            opened.assert_not_called()
            assert refused.exit_code != 0
            assert "Error:" in refused.output
            assert _decoded_id(stopped_db) == original
            assert _settled(stopped_db) == before
            assert _mark(decoy) is None


def test_reset_refuses_query_but_startup_uses_connected_file(stopped_db):
    url = f"sqlite:///{stopped_db}?mode=memory"
    original = _decoded_id(stopped_db)
    with patch("sutradhara.cli.admin.make_engine", wraps=make_engine) as opened:
        refused = _admin(url, "reset")
    assert refused.exit_code != 0
    opened.assert_not_called()
    assert _decoded_id(stopped_db) == original
    canonical = f"sqlite+pysqlite:///{stopped_db}"
    result = _admin(canonical, "reset")
    assert result.exit_code == 0, result.output
    rotated = _decoded_id(stopped_db)
    assert rotated != original
    with worker_lock(f"sqlite:///{stopped_db}"):
        assert _admin(canonical, "reset").exit_code != 0
        assert _decoded_id(stopped_db) == rotated
    engine = make_engine(url)
    try:
        with TestClient(create_app(engine), headers=HEADERS) as client:
            page = _page_of(client)
            assert page["catalogue_id"] == rotated
            assert page["items"] == []
    finally:
        engine.dispose()
    fresh = stopped_db.with_name("fresh.db")
    engine = make_engine(f"sqlite:///{fresh}?mode=memory")
    try:
        with engine.connect():
            _decoded_id(fresh)
    finally:
        engine.dispose()
    for memory in ("sqlite:///:memory:", "sqlite:///file:temporary?mode=memory&uri=true"):
        refused = _admin(memory, "reset")
        assert refused.exit_code != 0
        assert "A memory or temporary database has no catalogue file." in refused.output


def test_reset_probes_before_opening_missing_catalogue(tmp_path):
    missing = tmp_path / "missing.db"
    url = f"sqlite:///{missing}"
    journal = process_lockfile_for(url, namespace="retention-journal-export")
    for holder in (worker_lock(url), exclusive_process_lock(journal, purpose="journal exporter")):
        with holder, patch("sutradhara.cli.admin.make_engine", wraps=make_engine) as opened:
            refused = _admin(url, "reset")
            assert refused.exit_code != 0
            assert not missing.exists()
            opened.assert_not_called()
            engine = make_engine(url)
            try:
                with pytest.raises(ValueError, match="stop catalogue services"):
                    reset_all(engine)
                assert not missing.exists()
            finally:
                engine.dispose()


def test_maintenance_refuses_unsupported_driver_through_click(stopped_db):
    url = f"sqlite+aiosqlite:///{stopped_db}"
    original = _mark(stopped_db)
    for command in ("rotate-catalogue-id", "reset"):
        with patch("sutradhara.cli.admin.make_engine", wraps=make_engine) as opened:
            result = CliRunner().invoke(
                cli, ["admin", command, "--i-mean-it"], env={"SUTRADHARA_DB_URL": url}
            )
        assert isinstance(result.exception, SystemExit), result.exception
        assert result.exit_code != 0
        assert "Error:" in result.output
        assert "Traceback" not in result.output
        opened.assert_not_called()
        assert _mark(stopped_db) == original


def test_maintenance_refuses_different_main_before_writes(stopped_db):
    other = stopped_db.with_name("different.db")
    with closing(sqlite3.connect(other)) as database:
        database.execute("CREATE TABLE untouched (n INTEGER)")
    before = _settled(other)
    original = _mark(stopped_db)
    connect = sqlite3.dbapi2.connect

    def redirect(filename, **kwargs):
        assert filename == str(stopped_db)
        return connect(other, **kwargs)

    for command in ("reset", "rotate-catalogue-id"):
        with patch("sqlite3.dbapi2.connect", side_effect=redirect) as redirected:
            refused = _admin(f"sqlite:///{stopped_db}", command)
        redirected.assert_called_once()
        assert refused.exit_code != 0
        assert _mark(stopped_db) == original
        assert _mark(other) is None
        assert _settled(other) == before


def test_prepared_engine_reconnect_in_another_thread_does_not_mint(stopped_db):
    with _opened(stopped_db, ensure_schema=False) as (client, engine):
        assert _page_of(client)["catalogue_id"] == _decoded_id(stopped_db)
        engine.dispose()
        stopped_db.rename(stopped_db.with_suffix(".offline"))

        def reconnect():
            with client.app.state.engine.connect() as connection:
                return connection.exec_driver_sql("PRAGMA database_list").one().file

        with ThreadPoolExecutor(max_workers=1) as pool:
            assert pool.submit(reconnect).result() == str(stopped_db)
        assert stopped_db.is_file()
        assert _mark(stopped_db) is None


def test_jobs_reconnect_does_not_mint(stopped_db):
    engine = make_engine(f"sqlite:///{stopped_db}")
    try:
        with TestClient(
            create_app(engine), headers=HEADERS, raise_server_exceptions=False
        ) as client:
            assert client.get("/api/ui/jobs").status_code == 200
            engine.dispose()
            stopped_db.rename(stopped_db.with_suffix(".offline"))
            assert client.get("/api/ui/jobs").is_server_error
            assert stopped_db.is_file()
            assert _mark(stopped_db) is None
    finally:
        engine.dispose()


def _verify_rotation(path, old):
    inode = path.stat().st_ino
    data = _settled(path)
    result = _admin(f"sqlite:///{path}")
    assert result.exit_code == 0, result.output
    new = _decoded_id(path)
    assert new != old
    assert result.stdout == f"Catalogue identity rotated old={old} new={new}\n"
    assert path.stat().st_ino == inode
    assert _settled(path) == data
    return new


def _check_restarts(path, identity, kept):
    for _ in range(2):
        with _opened(path) as (client, _engine):
            page = _page_of(client)
            assert page["catalogue_id"] == identity == _decoded_id(path)
            _refused(client, [kept], _FOREIGN)
    return _hit_file(page["items"][0])


def test_explicit_catalogue_rotation(stopped_db):
    path = stopped_db
    url = f"sqlite:///{path}"
    backup = path.with_name("prior.db")
    with _opened(path) as (client, engine):
        page = _page_of(client)
        assert page["items"][0]["restorable"]
        kept = _hit_file(page["items"][0])
        _backup(engine, backup)
        with session_scope(engine) as session:
            session.get(Intake, "delivery").label = "Later label"
    new = _verify_rotation(path, page.get("catalogue_id"))
    kept = _check_restarts(path, new, kept)
    inode, mark = path.stat().st_ino, _mark(path)
    assert _settled(path) != _settled(backup)
    shutil.copyfile(backup, path)
    assert path.stat().st_ino == inode
    assert _mark(path) == mark
    rotated = _verify_rotation(path, new)
    _check_restarts(path, rotated, kept)

    os.removexattr(path, _ATTR)
    _verify_rotation(path, "absent")
    os.setxattr(path, _ATTR, b"bad")
    _verify_rotation(path, "invalid")
    mark = _mark(path)
    missing = path.with_name("missing.db")
    assert _admin(f"sqlite:///{missing}").exit_code != 0
    assert not missing.exists()
    assert _admin(url, confirm=False).exit_code != 0
    for target in (
        "sqlite:///:memory:",
        f"sqlite:///file:{path}?uri=true",
        f"sqlite:///{path.parent}",
        "postgresql://",
    ):
        assert _admin(target).exit_code != 0
    assert _mark(path) == mark

    def blocked():
        for command in ("rotate-catalogue-id", "reset"):
            rejected = _admin(url, command)
            assert rejected.exit_code != 0, rejected.output
            assert _mark(path) == mark
        engine = make_engine(url)
        try:
            with pytest.raises((OSError, ValueError)):
                reset_all(engine)
        finally:
            engine.dispose()
        assert _mark(path) == mark

    with worker_lock(url) as held:
        held.record_stop_request()
        record = held.path.read_bytes()
        blocked()
        assert held.path.read_bytes() == record
    journal = process_lockfile_for(url, namespace="retention-journal-export")
    with exclusive_process_lock(journal, purpose="retention journal exporter"):
        record = journal.read_bytes()
        blocked()
        assert journal.read_bytes() == record
    with patch(
        "sutradhara.jobs.worker_lock.held_process_lock_identity", side_effect=OSError("probe")
    ):
        blocked()
    with patch("os.getxattr", side_effect=OSError("storage")):
        assert _admin(url).exit_code != 0
    assert _mark(path) == mark
    with patch("os.setxattr", side_effect=OSError("storage")):
        blocked()
    with _opened(path) as (client, _):
        assert len(_page_of(client)["items"]) == 3
    _verify_rotation(path, _decoded_id(path))


def test_carried_catalogue_identity(stopped_db, caplog):
    with _opened(stopped_db) as (client, _):
        page = _page_of(client)
        assert page["items"][0]["restorable"]
        kept = _hit_file(page["items"][0])
    _settled(stopped_db)
    copy = stopped_db.with_name("carried.db")
    shutil.copy2(stopped_db, copy)
    assert stopped_db.stat().st_ino != copy.stat().st_ino
    original, carried = _mark(stopped_db), _mark(copy)
    caplog.clear()
    with _opened(copy) as (client, _):
        _refused(client, [kept], _FOREIGN)
        assert original is not None
        assert original == carried == _mark(stopped_db)
        assert page["catalogue_id"] == _decoded_id(stopped_db)
        new = _decoded_id(copy)
        assert new != page["catalogue_id"]
        line = _startup_line(caplog)
        for word in ("carried", "minted", new, page["catalogue_id"]):
            assert word in line
    fresh = _check_restarts(copy, new, kept)
    with _opened(copy) as (client, _):
        os.setxattr(copy, _ATTR, original)
        _unavailable_find(client, fresh)
        assert _mark(copy) == original == _mark(stopped_db)


def test_catalogue_creation_openers(tmp_path):
    def connect(path):
        engine = make_engine(f"sqlite:///{path}")
        try:
            with engine.connect():
                pass
        finally:
            engine.dispose()

    def initialize(path):
        result = CliRunner().invoke(
            cli, ["db", "init"], env={"SUTRADHARA_DB_URL": f"sqlite:///{path}"}
        )
        assert result.exit_code == 0, result.output

    def migrate(path):
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            env={**os.environ, "SUTRADHARA_DB_URL": f"sqlite:///{path}"},
            check=True,
        )

    identities = set()
    for opener in (connect, initialize, migrate):
        path = tmp_path / f"{opener.__name__}.db"
        assert not path.exists()
        opener(path)
        assert _mark(path) is not None, opener.__name__
        identity = _decoded_id(path)
        assert identity not in identities
        identities.add(identity)
        opener(path)
        assert _decoded_id(path) == identity
        with _opened(path):
            assert _decoded_id(path) == identity
        os.removexattr(path, _ATTR)
        opener(path)
        assert _mark(path) is None
