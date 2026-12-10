"""Registered Find routes with real file SQLite admission and frozen occurrences."""

from __future__ import annotations

import datetime as dt

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, func, select

from sutradhara.api import routes_backup_restore as routes
from sutradhara.api.app import create_app
from sutradhara.backend.memory import MemoryBackend
from sutradhara.catalog.models import Copy, IngestItem, Intake
from sutradhara.catalog.session import create_all, make_engine, session_scope
from sutradhara.jobs.models import Job
from sutradhara.share_restore_models import ShareRestoreItem, ShareRestoreRequest
from tests.test_hdcache_restore_manager import _seed_archived_asset

HEADERS = {
    "X-Authentik-Username": "viewer",
    "X-Authentik-Groups": "sutradhara-restore",
    "Origin": "http://testserver",
}


@pytest.fixture
def setup(tmp_path, monkeypatch):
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
    with TestClient(create_app(engine)) as client:
        client.headers.update(HEADERS)
        yield client, engine, digest, backend, root
    engine.dispose()


def counts(engine):
    with session_scope(engine) as session:
        return tuple(
            session.scalar(select(func.count()).select_from(model))
            for model in (ShareRestoreRequest, ShareRestoreItem, Job)
        )


def post(client, selections):
    return client.post("/api/ui/backup-restores", json={"selections": selections})


@pytest.mark.parametrize("group", ["sutradhara-ingest", "sutradhara-oversight"])
def test_backup_restore_requires_can_restore_without_writing_rows(setup, group):
    """Find refuses non-restoring roles before queuing any restore work."""
    client, engine, _, _, _ = setup
    client.headers["X-Authentik-Groups"] = group

    response = post(client, [{"kind": "file", "item_id": 2}])

    assert response.status_code == 403, response.text
    assert response.json() == {
        "detail": {"error": "forbidden", "detail": "your group doesn't permit this"}
    }
    assert counts(engine) == (0, 0, 0)


@pytest.mark.parametrize("group", ["sutradhara-ingest", "sutradhara-oversight"])
def test_view_only_login_reads_all_find_gets(setup, group):
    """View-only Find logins can search and read admitted restore requests."""
    client, _, _, _, _ = setup
    response = post(client, [{"kind": "file", "item_id": 1}])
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
    result = post(
        client,
        [
            {"kind": "folder", "intake_id": "delivery", "path": "A"},
            {"kind": "file", "item_id": 1},
            {"kind": "delivery", "intake_id": "delivery"},
        ],
    )
    assert result.status_code == 201, result.text
    assert result.json()["queue_position"] == 1
    assert counts(engine) == (1, 3, 1)
    detail = client.get("/api/ui/backup-restores/" + result.json()["request_id"]).json()
    assert detail["selections"] == [{"kind": "file", "item_id": n} for n in (1, 2, 3)]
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
    result = post(client, [{"kind": "delivery", "intake_id": "delivery"}])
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
    assert post(client, [{"kind": "delivery", "intake_id": "delivery"}]).status_code == 503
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
        ([{"kind": "file", "item_id": True}], 400),
        ([{"kind": "file", "item_id": 1, "override": True}], 400),
        ([{"kind": "folder", "intake_id": "delivery", "path": "../A"}], 400),
        ([{"kind": "file", "item_id": 9999}], 404),
        ([{"kind": "delivery", "intake_id": "missing"}], 404),
        ([{"kind": "folder", "intake_id": "delivery", "path": "missing"}], 404),
    ],
)
def test_malformed_and_unknown_selection(setup, selection, status):
    client, engine, _, _, _ = setup
    response = post(client, selection)
    assert response.status_code == status, response.text
    assert set(response.json()) == {"detail"}
    assert counts(engine) == (0, 0, 0)


def test_auth_middleware_config_and_route_envelopes(setup, monkeypatch):
    client, _, _, _, _ = setup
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
    assert post(client, [{"kind": "file", "item_id": 1}]).status_code == 403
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
    empty = post(client, [{"kind": "delivery", "intake_id": "empty"}])
    assert empty.status_code == 400
    assert counts(engine) == (0, 0, 0)
    monkeypatch.setenv("SUTRA_RESTORED_DISPLAY_ROOT", "C:\\restored")
    assert client.get("/api/ui/backup-search").status_code == 503
    monkeypatch.delenv("SUTRA_RESTORED_DISPLAY_ROOT")
    assert client.get("/api/ui/backup-search").json()["destination"]["windows"] is None
    monkeypatch.delenv("SUTRA_RESTORE_STAGING_ROOT")
    assert client.get("/api/ui/backup-search").status_code == 503
    assert post(client, [{"kind": "file", "item_id": 1}]).status_code == 503
    assert client.get("/api/ui/backup-restores").status_code == 200
    assert counts(engine) == (0, 0, 0)


def test_find_redacts_original_paths_and_labels_in_all_responses(setup):
    client, engine, _, _, _ = setup
    with session_scope(engine) as session:
        session.get(Intake, "delivery").label = "Shoot /srv/private/catalog"
        session.get(IngestItem, 1).as_received_path = "/srv/private/original.mov"
    rows = client.get("/api/ui/backup-search").json()["items"]
    assert rows[0]["path"] == "<path>"
    assert rows[0]["delivery"] == "Shoot <path>"
    assert rows[1]["path"] == "AB/two.mov"
    denied = post(client, [{"kind": "file", "item_id": 1}])
    assert denied.status_code == 409
    assert denied.json()["detail"]["paths"] == ["<path>"]
    assert counts(engine) == (0, 0, 0)
    admitted = post(client, [{"kind": "file", "item_id": 2}])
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
    with session_scope(engine) as session:
        backend = session.scalar(select(Backend))
        backend.kind = BackendKind(kind)
        backend.config = {"bucket": 42} if kind == "s3" else {}
    response = post(client, [{"kind": "file", "item_id": 1}])
    assert response.status_code == 503
    assert response.json()["detail"]["error"] == "unavailable"
    assert set(response.json()) == {"detail"}
    assert counts(engine) == (0, 0, 0)


def test_unmapped_privacy_does_not_suggest_cli(setup):
    from sutradhara.catalog.models import ArtifactClassPolicyRecord
    from sutradhara.share_restore import PRIVACY_UNMAPPED

    client, engine, _, _, _ = setup
    with session_scope(engine) as session:
        session.get(ArtifactClassPolicyRecord, "s-masters").hdcache_config = {
            "enabled": True,
            "privacy_level": "p4",
        }
    response = post(client, [{"kind": "file", "item_id": 1}])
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
    response = post(client, [{"kind": "file", "item_id": 2}])
    assert response.status_code == 201
    request_id = response.json()["request_id"]
    with session_scope(engine) as session:
        session.get(LogicalAsset, digest).validity = AssetValidity.SUSPECT
        record = session.get(ShareRestoreRequest, request_id)
        record.current_file = path
        record.output_folders = folders
    denied = post(client, [{"kind": "file", "item_id": 1}])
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
