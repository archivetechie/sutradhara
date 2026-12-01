"""Incoming GET contracts: admission, privacy, configuration and ordered settling."""

from __future__ import annotations

import datetime as dt
import errno
import json
import os
import shutil
from pathlib import Path
from urllib.parse import quote

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api import routes_incoming as incoming
from sutradhara.api.app import create_app
from sutradhara.catalog.models import ArtifactClassPolicyRecord
from tests.api.conftest import auth_headers
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

LIST = "/api/ui/incoming-folders"


@pytest.fixture
def site(adopt_site, monkeypatch):
    site = adopt_site
    root = site.share / "incoming"
    root.mkdir()
    site.source = site.source.rename(root / site.source.name)
    site.landing = site.landing.rename(root / site.landing.name)
    for key, value in {
        "SUTRA_INCOMING_ROOT": root,
        "SUTRA_INCOMING_ARTIFACTCLASS": "original",
        "SUTRA_INCOMING_SETTLE_SECONDS": "0",
        "SUTRA_SHARE_ROOT": site.share,
        "SUTRA_RECEIVE_LANDING_ROOT": site.landing,
        "SUTRA_RESTORED_ROOT": site.restored,
        "SUTRADHARA_CACHE_ROOT": site.previews,
    }.items():
        monkeypatch.setenv(key, str(value))
    return site


@pytest.fixture
def app(site):
    return create_app(site.engine, ensure_schema=False)


@pytest.fixture
def client(app):
    with TestClient(app, headers=auth_headers("viewer")) as client:
        yield client


def detail(name):
    return LIST + "/" + quote(name, safe="")


def folder(client, site):
    response = client.get(detail(site.source.name))
    assert response.status_code == 200, response.text
    return response.json()["folder"]


def assert_refused(row, code):
    assert row["state"] == "refused"
    assert row["eligible"] is False
    assert row["refusal"]["code"] == code
    for key in ("size_bytes", "file_count", "last_changed_at", "revision"):
        assert row[key] is None


def test_list_ready_and_hidden_children(client, site):
    root = site.source.parent
    (root / ".hidden").mkdir()
    (root / "file").write_bytes(b"not a folder")
    (root / "link").symlink_to(site.source, target_is_directory=True)
    (root / os.fsdecode(b"bad-\xff")).mkdir()
    for name in ("zeta", "Alpha", "alpha"):
        (root / name).mkdir()
        (root / name / "item").write_bytes(b"item")
    response = client.get(LIST)
    assert response.status_code == 200
    payload = response.json()
    assert set(payload) == {"as_of", "settle_seconds", "adoption", "folders"}
    assert payload["settle_seconds"] == 0
    assert payload["adoption"] is None
    assert dt.datetime.fromisoformat(payload["as_of"]).tzinfo == dt.UTC
    assert [row["id"] for row in payload["folders"]] == ["Alpha", "alpha", site.source.name, "zeta"]
    row = payload["folders"][2]
    assert set(row) == {
        "id",
        "name",
        "path",
        "state",
        "eligible",
        "size_bytes",
        "file_count",
        "last_changed_at",
        "revision",
        "refusal",
    }
    assert row["name"] == site.source.name
    assert row["path"] == "incoming/Finished Folder"
    assert row["state"] == "ready"
    assert row["eligible"] is True
    assert row["refusal"] is None
    assert row["size_bytes"] == 14
    assert row["file_count"] == 1
    assert len(row["revision"]) == 64
    assert dt.datetime.fromisoformat(row["last_changed_at"]).tzinfo == dt.UTC
    for name in (".hidden", "file", "link", site.landing.name, "absent", site.source.name.lower()):
        response = client.get(detail(name))
        assert response.status_code == 404
        assert response.json()["detail"]["error"] == "not_found"
    assert client.get(LIST + "/one/two").json() == {"detail": "Not Found"}
    assert client.get(LIST + "/", follow_redirects=False).status_code == 307


def test_residue_hides_landing_even_when_lstat_fails(client, site, monkeypatch):
    (site.landing / ".adopt-incomplete").mkdir()
    real = incoming._lstat

    def fail_landing(path):
        if Path(path) == site.landing:
            raise PermissionError(errno.EACCES, "landing secret", str(path))
        return real(path)

    monkeypatch.setattr(incoming, "_lstat", fail_landing)
    rows = client.get(LIST).json()["folders"]
    assert [row["id"] for row in rows] == [site.source.name]
    assert_refused(rows[0], "adoption_residue")
    assert rows[0]["refusal"]["problems"] == []
    assert rows[0]["refusal"]["problem_count"] == 0
    assert client.get(detail(site.landing.name)).status_code == 404
    assert client.get(detail(site.source.name)).json()["directories"] == []


def test_folder_contents_redacts_oserror_and_undecodable_name(client, site, monkeypatch, caplog):
    nested = site.source / "nested"
    nested.mkdir()
    bad = os.fsdecode(b"bad-\xff")
    (nested / bad).write_bytes(b"x")
    real = adopt._lstat

    def fail_file(path):
        if path == site.source / "clip.mov":
            raise PermissionError(errno.EACCES, "secret error", str(path))
        return real(path)

    monkeypatch.setattr(adopt, "_lstat", fail_file)
    response = client.get(detail(site.source.name))
    row = response.json()["folder"]
    assert_refused(row, "folder_contents")
    assert row["refusal"]["problems"] == ["clip.mov", "nested/bad-\\xff"]
    assert row["refusal"]["problem_count"] == 2
    assert str(site.base) not in response.text
    assert "secret error" not in response.text
    assert str(site.source) in caplog.text
    assert "secret error" in caplog.text
    json.loads(response.content.decode("utf-8"))


def test_fifty_problems_sorted_before_byte_display(client, site):
    bad = "a" + os.fsdecode(b"\xff")
    (site.source / bad).write_bytes(b"bad")
    for i in range(50):
        (site.source / f"z{i:02}\n").write_bytes(b"bad")
    row = folder(client, site)
    assert_refused(row, "folder_contents")
    assert row["refusal"]["problem_count"] == 51
    assert row["refusal"]["problems"] == ["a\\xff", *[f"z{i:02}\n" for i in range(49)]]


def test_empty_folder_problem(client, site):
    (site.source / "clip.mov").unlink()
    row = folder(client, site)
    assert_refused(row, "folder_contents")
    assert row["refusal"]["problems"] == ["."]
    assert row["refusal"]["problem_count"] == 1


def test_child_lstat_unreadable(client, site, monkeypatch):
    real = incoming._lstat

    def fail_child(path):
        if Path(path) == site.source:
            raise OSError(errno.EIO, "private failure", str(path))
        return real(path)

    monkeypatch.setattr(incoming, "_lstat", fail_child)
    assert_refused(folder(client, site), "unreadable")
    assert_refused(client.get(LIST).json()["folders"][0], "unreadable")


@pytest.mark.parametrize("endpoint", ["list", "detail"])
@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "relative",
        "policy_absent",
        "policy_relative",
        "outside",
        "unreadable",
        "negative_settle",
        "fractional_settle",
        "ancestor",
        "same_share",
    ],
)
def test_configuration_even_empty(client, site, monkeypatch, endpoint, fault):
    # Keep landing outside incoming, allowing the incoming root itself to be empty.
    root = site.source.parent
    site.landing = site.landing.rename(site.share / "landing")
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(site.landing))
    shutil.rmtree(site.source)
    if fault == "missing":
        monkeypatch.delenv("SUTRA_INCOMING_ARTIFACTCLASS")
    elif fault == "relative":
        monkeypatch.setenv("SUTRA_SHARE_ROOT", "relative")
    elif fault == "policy_absent":
        with Session(site.engine) as session, session.begin():
            session.delete(session.get(ArtifactClassPolicyRecord, "original"))
    elif fault == "policy_relative":
        with Session(site.engine) as session, session.begin():
            session.get(ArtifactClassPolicyRecord, "original").handover_team_root = "relative"
    elif fault == "outside":
        monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(site.previews))
    elif fault == "unreadable":
        real = adopt._real_directory

        def fail_root(path, **kwargs):
            if path == root:
                raise PermissionError(errno.EACCES, "private root", str(path))
            return real(path, **kwargs)

        monkeypatch.setattr(adopt, "_real_directory", fail_root)
    elif fault in {"negative_settle", "fractional_settle"}:
        monkeypatch.setenv(
            "SUTRA_INCOMING_SETTLE_SECONDS", "-1" if fault == "negative_settle" else "1.5"
        )
    elif fault == "ancestor":
        monkeypatch.setenv("SUTRA_RESTORED_ROOT", str(site.share))
    elif fault == "same_share":
        monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(site.share))
    response = client.get(LIST if endpoint == "list" else detail("absent"))
    assert response.status_code == 503
    assert response.json()["detail"]["error"] == "incoming_not_configured"
    assert "SUTRA" in response.json()["detail"]["detail"]
    assert str(site.base) not in response.text


@pytest.mark.parametrize("endpoint", ["list", "detail"])
def test_enumeration_unavailable(client, site, monkeypatch, endpoint):
    root = site.source.parent
    site.landing = site.landing.rename(site.share / "landing")
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(site.landing))
    shutil.rmtree(site.source)
    real = os.scandir

    def fail_scan(path):
        if Path(path) == root:
            raise OSError(errno.EIO, "private path", str(path))
        return real(path)

    monkeypatch.setattr(incoming.os, "scandir", fail_scan)
    response = client.get(LIST if endpoint == "list" else detail("absent"))
    assert response.status_code == 503
    assert response.json()["detail"]["error"] == "incoming_unavailable"
    assert str(site.base) not in response.text


@pytest.mark.parametrize("endpoint", [LIST, LIST + "/absent"])
def test_get_requires_can_view(app, endpoint, monkeypatch):
    monkeypatch.delenv("SUTRA_INCOMING_ROOT")
    with TestClient(app) as client:
        response = client.get(endpoint)
    assert response.status_code == 403
    assert response.json()["detail"]["error"] == "forbidden"


def test_settle_change_disappearance_recreation_and_residue(client, site, monkeypatch):
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", "300")
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    monkeypatch.setattr(incoming, "_now", lambda: now)
    row = folder(client, site)
    assert row["state"] == "still_being_written"
    assert row["eligible"] is False
    assert row["size_bytes"] == 14
    assert row["file_count"] == 1
    assert row["last_changed_at"] is not None
    assert row["revision"] is not None
    assert row["refusal"] == {
        "code": "still_being_written",
        "reason": "The server needs to see this folder unchanged for a while longer before receiving it.",
        "next_action": "Check again in 5 minutes.",
        "problems": [],
        "problem_count": 0,
    }
    now += dt.timedelta(seconds=299)
    assert folder(client, site)["state"] == "still_being_written"
    (site.source / "clip.mov").write_bytes(b"changed")
    changed = folder(client, site)
    assert changed["revision"] != row["revision"]
    now += dt.timedelta(seconds=299)
    assert folder(client, site)["state"] == "still_being_written"
    now += dt.timedelta(seconds=1)
    assert folder(client, site)["state"] == "ready"
    residue = site.landing / ".adopt-old"
    residue.mkdir()
    now += dt.timedelta(seconds=100)
    assert_refused(folder(client, site), "adoption_residue")
    residue.rmdir()
    assert folder(client, site)["state"] == "ready"
    moved = site.source.rename(site.share / "temporarily-gone")
    assert client.get(LIST).json()["folders"] == []
    moved.rename(site.source)
    # Exactly the same inventory still restarts after observed disappearance.
    assert folder(client, site)["state"] == "still_being_written"
    now += dt.timedelta(seconds=300)
    assert folder(client, site)["state"] == "ready"


@pytest.mark.parametrize("seconds", [1, 59, 60, 61])
def test_settle_action_rounds_up(client, site, monkeypatch, seconds):
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", str(seconds))
    assert (
        folder(client, site)["refusal"]["next_action"]
        == f"Check again in {max(1, (seconds + 59) // 60)} minutes."
    )


def test_detail_directory_totals_and_times(client, site, monkeypatch):
    rows = (
        ("dir", "directory", 4096, 1000000123000),
        ("dir/a", "file", 2, 2000000456000),
        ("z", "file", 3, 1500000789000),
    )
    monkeypatch.setattr(adopt, "_inventory", lambda *args: rows)
    response = client.get(detail(site.source.name)).json()
    assert response["directories"] == [
        {
            "path": "dir",
            "size_bytes": 2,
            "file_count": 1,
            "last_changed_at": "1970-01-01T00:33:20.000456+00:00",
        }
    ]
    assert response["folder"]["last_changed_at"] == "1970-01-01T00:33:20.000456+00:00"


def test_nested_directory_totals_include_empty_directories(client, site, monkeypatch):
    rows = (
        ("a", "directory", 9, 1000000000),
        ("a/b", "directory", 9, 4000000000),
        ("a/b/x", "file", 7, 3000000000),
        ("empty", "directory", 9, 5000000000),
    )
    monkeypatch.setattr(adopt, "_inventory", lambda *args: rows)
    directories = client.get(detail(site.source.name)).json()["directories"]
    assert directories == [
        {
            "path": "a",
            "size_bytes": 7,
            "file_count": 1,
            "last_changed_at": "1970-01-01T00:00:04.000000+00:00",
        },
        {
            "path": "a/b",
            "size_bytes": 7,
            "file_count": 1,
            "last_changed_at": "1970-01-01T00:00:04.000000+00:00",
        },
        {
            "path": "empty",
            "size_bytes": 0,
            "file_count": 0,
            "last_changed_at": "1970-01-01T00:00:05.000000+00:00",
        },
    ]


@pytest.mark.parametrize("newer", ["change", "disappearance"])
def test_store_reversed_completion(newer):
    store = incoming._SettleStore()
    root = Path("/incoming")
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    key = root, "folder"
    with store.observation(*key) as old, store.observation(*key) as new:
        if newer == "change":
            assert not store.inspected(*key, new, "new", now, 300)
        else:
            store.refused(*key, new, "folder_missing", known=True)
        entry = store.entries[key]
        assert not store.inspected(*key, old, "old", now + dt.timedelta(seconds=400), 300)
        assert store.entries[key] == entry
        assert entry.number == new
        assert entry.revision == ("new" if newer == "change" else None)
    assert store.inflight == {}


def test_store_inflight_observation_absent_from_newer_listing():
    store = incoming._SettleStore()
    key = Path("/incoming"), "folder"
    with store.observation(*key) as first:
        listing = store.reserve_listing()
        store.absent(key[0], set(), listing)
        assert listing > first
        assert store.entries[key] == incoming._Settled(listing, None, None)
        # The first inspection never publishes; the tombstone still remains.
    assert store.entries[key] == incoming._Settled(listing, None, None)
    assert store.inflight == {}


def test_store_late_identical_success_needs_current_settled_revision():
    store = incoming._SettleStore()
    key = Path("/incoming"), "folder"
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    with store.observation(*key) as old, store.observation(*key) as new:
        assert not store.inspected(*key, new, "same", now, 300)
        assert not store.inspected(*key, old, "same", now, 300)
        assert store.inspected(*key, old, "same", now + dt.timedelta(seconds=300), 300)
        assert store.entries[key].number == new
        assert store.entries[key].first_seen == now


def test_failed_partial_enumeration_keeps_settle_entries(client, site, app, monkeypatch):
    folder(client, site)
    store = app.state.incoming.settle
    before = dict(store.entries)
    real = os.scandir
    root = site.source.parent

    class PartialScan:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def __iter__(self):
            with real(root) as entries:
                yield next(entries)
            raise OSError(errno.EIO, "partial enumeration")

    monkeypatch.setattr(
        incoming.os, "scandir", lambda path: PartialScan() if Path(path) == root else real(path)
    )
    response = client.get(LIST)
    assert response.status_code == 503
    assert store.entries == before
    assert store.inflight == {}


def test_unknown_detail_ids_do_not_grow_store(client, app):
    for i in range(4):
        assert client.get(detail(f"missing-{i}")).status_code == 404
    assert app.state.incoming.settle.entries == {}
    assert app.state.incoming.settle.inflight == {}


@pytest.mark.parametrize(
    "code",
    [
        "metadata",
        "configuration",
        "adoption_residue",
        "unreadable",
        "id_collision",
        "folder_changed",
        "busy",
        "refused",
        "name_invalid",
    ],
)
def test_store_transient_refusals_preserve_age(code):
    store = incoming._SettleStore()
    key = Path("/incoming"), "folder"
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    with store.observation(*key) as first:
        store.inspected(*key, first, "same", now, 300)
    entry = store.entries[key]
    with store.observation(*key) as second:
        store.refused(*key, second, code, known=True)
    assert store.entries[key] == entry


@pytest.mark.parametrize("code", ["not_a_folder", "folder_contents", "location", "protected_area"])
def test_store_folder_refusals_reset_age(code):
    store = incoming._SettleStore()
    key = Path("/incoming"), "folder"
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    with store.observation(*key) as first:
        store.inspected(*key, first, "same", now, 300)
    with store.observation(*key) as second:
        store.refused(*key, second, code, known=True)
    assert store.entries[key] == incoming._Settled(second, None, None)
    with store.observation(*key) as third:
        assert not store.inspected(*key, third, "same", now + dt.timedelta(seconds=500), 300)


@pytest.mark.parametrize("stage", ["child_lstat", "protection", "inspection"])
def test_vanished_child_is_omitted(client, site, monkeypatch, stage):
    if stage == "child_lstat":
        real = incoming._lstat

        def vanish(path):
            if Path(path) == site.source:
                shutil.rmtree(site.source)
            return real(path)

        monkeypatch.setattr(incoming, "_lstat", vanish)
    elif stage == "protection":

        def vanish(*args):
            shutil.rmtree(site.source)
            raise OSError("child vanished during protection")

        monkeypatch.setattr(adopt, "_overlaps_protected", vanish)
    else:

        def vanish(*args, **kwargs):
            shutil.rmtree(site.source)
            raise adopt.AdoptionRefused("child vanished during inventory", code="folder_contents")

        monkeypatch.setattr(adopt, "inspect_folder", vanish)
    response = client.get(detail(site.source.name))
    assert response.status_code == 404
    assert response.json()["detail"]["error"] == "not_found"
    assert client.get(LIST).json()["folders"] == []


@pytest.mark.parametrize("stage", ["protection", "inspection"])
def test_failed_probe_child_still_exists(client, site, monkeypatch, stage):
    if stage == "protection":

        def fail(*args):
            raise OSError("could not establish protection")

        monkeypatch.setattr(adopt, "_overlaps_protected", fail)
        assert client.get(detail(site.source.name)).status_code == 404
        assert client.get(LIST).json()["folders"] == []
    else:

        def fail(*args, **kwargs):
            raise OSError(errno.ENOENT, "descendant disappeared", str(site.source / "lost"))

        monkeypatch.setattr(adopt, "inspect_folder", fail)
        assert_refused(folder(client, site), "unreadable")
        assert_refused(client.get(LIST).json()["folders"][0], "unreadable")


@pytest.mark.parametrize("change", ["policy_removed", "team_moved", "database_error"])
def test_policy_reread_inspection_outcome_stands(client, site, monkeypatch, change):
    original = incoming._configuration

    def configure_then_change(engine):
        config = original(engine)
        if change == "database_error":

            def fail(*args, **kwargs):
                raise RuntimeError("private catalogue error")

            monkeypatch.setattr(adopt, "Session", fail)
        else:
            with Session(site.engine) as session, session.begin():
                policy = session.get(ArtifactClassPolicyRecord, "original")
                if change == "policy_removed":
                    session.delete(policy)
                else:
                    policy.handover_team_root = str(site.source)
        return config

    monkeypatch.setattr(incoming, "_configuration", configure_then_change)
    row = folder(client, site)
    assert_refused(
        row,
        {
            "policy_removed": "configuration",
            "team_moved": "protected_area",
            "database_error": "refused",
        }[change],
    )


def test_get_does_not_apply_receive_name_rule(client, site):
    site.source = site.source.rename(site.source.parent / "CON")
    assert not adopt.handover_fs.safe_component(site.source.name)
    assert folder(client, site)["state"] == "ready"


def test_get_uses_viewer_for_operator_id_admission(client, site):
    response = client.get(detail(site.source.name), headers={"X-Authentik-Username": "a" * 159})
    assert_refused(response.json()["folder"], "configuration")


def test_read_engines_are_per_call_and_disposed_off_loop(client, site, monkeypatch, caplog):
    import threading

    real = incoming.make_read_only_engine
    created = []
    main_thread = threading.get_ident()

    def build(url):
        assert url == site.engine.url.render_as_string(hide_password=False)
        assert threading.get_ident() != main_thread
        engine = real(url)
        dispose = engine.dispose
        entry = {"engine": engine, "disposed": False}
        created.append(entry)

        def close():
            assert threading.get_ident() != main_thread
            entry["disposed"] = True
            dispose()
            raise RuntimeError("injected disposal failure")

        monkeypatch.setattr(engine, "dispose", close)
        return engine

    monkeypatch.setattr(incoming, "make_read_only_engine", build)
    assert folder(client, site)["state"] == "ready"
    assert len(created) == 2
    assert all(entry["disposed"] for entry in created)
    assert "injected disposal failure" in caplog.text
