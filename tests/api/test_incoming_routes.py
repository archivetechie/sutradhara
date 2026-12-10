"""Incoming GET contracts: admission, privacy, configuration and ordered settling."""

from __future__ import annotations

import datetime as dt
import errno
import json
import logging
import os
import re
import shutil
import threading
import time
import uuid
from collections import Counter
from contextlib import ExitStack, contextmanager
from pathlib import Path
from queue import Queue
from types import SimpleNamespace
from urllib.parse import quote

import pytest
from fastapi.exceptions import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api import routes_incoming as incoming
from sutradhara.api.app import create_app
from sutradhara.api.receive_queue import start_receive_dispatcher
from sutradhara.api.store import IdempotencyRecord
from sutradhara.catalog.models import ArtifactClassPolicyRecord, Intake
from tests.api.conftest import auth_headers, post_headers
from tests.test_intake_adopt import _tree, _watch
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
    # The production bootstrap registers the queue on the legacy adoption fixture.
    app = create_app(site.engine)
    worker = start_receive_dispatcher(app)
    try:
        yield app
    finally:
        worker.stop()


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
    assert set(payload) == {"as_of", "settle_seconds", "adoption", "parent", "folders"}
    assert payload["parent"] is None
    assert payload["settle_seconds"] == 0
    assert payload["adoption"] is None
    assert dt.datetime.fromisoformat(payload["as_of"]).tzinfo == dt.UTC
    assert [row["id"] for row in payload["folders"]] == ["Alpha", "alpha", site.source.name, "zeta"]
    row = payload["folders"][2]
    assert set(row) == {
        "id",
        "name",
        "path",
        "handover_folder",
        "state",
        "eligible",
        "size_bytes",
        "file_count",
        "subfolder_count",
        "last_changed_at",
        "revision",
        "refusal",
        "status_line",
        "checked_at",
    }
    assert row["name"] == site.source.name
    assert row["path"] == "incoming/Finished Folder"
    assert row["state"] == "unchecked"
    assert row["checked_at"] is None
    row = enrich(client, row["id"])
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
    for path in ("/one/two", "/"):
        response = client.get(LIST + path, follow_redirects=False)
        assert response.status_code == 404
        assert response.json()["detail"]["error"] == "not_found"


def test_residue_hides_landing_even_when_lstat_fails(client, site, monkeypatch):
    (site.landing / ".adopt-incomplete").mkdir()
    ((site.landing / ".adopt-incomplete") / "foreign").write_bytes(b"held")
    real = incoming._lstat

    def fail_landing(path):
        if Path(path) == site.landing:
            raise PermissionError(errno.EACCES, "landing secret", str(path))
        return real(path)

    monkeypatch.setattr(incoming, "_lstat", fail_landing)
    rows = client.get(LIST).json()["folders"]
    assert [row["id"] for row in rows] == [site.source.name]
    assert rows[0]["state"] == "unchecked"
    rows = [enrich(client, rows[0]["id"])]
    assert_refused(rows[0], "adoption_residue")
    assert rows[0]["refusal"]["problems"] == []
    assert rows[0]["refusal"]["problem_count"] == 0
    assert client.get(detail(site.landing.name)).status_code == 404
    assert client.get(detail(site.source.name)).json()["directories"] == []


@pytest.mark.parametrize("extra", [None, "other", "case"])
@pytest.mark.parametrize("purpose", ["listing", "detail"])
def test_uf_s_inspection_during_receive(client, site, app, monkeypatch, extra, purpose):
    """The real queue's live wrapper is harmless to inspection; another leftover is not."""
    body = receive_body(client, site)
    other = other_folder(client, site)
    entered, release = threading.Event(), threading.Event()
    real_stat, real_scan = adopt._lstat, os.scandir
    state = app.state.incoming
    scanned = []

    def pause_at_wrapper(path):
        found = real_stat(path)
        if (
            threading.current_thread().name == "sutra-receive-queue"
            and path.parent == site.landing
            and path.name.startswith(".adopt-")
            and not entered.is_set()
        ):
            entered.set()
            assert release.wait(12), "listing did not release the active receive"
        return found

    def unlocked_scan(path):
        if path == site.landing and threading.current_thread().name != "sutra-receive-queue":
            assert state.state_lock.acquire(blocking=False), "listing holds the receive lock"
            state.state_lock.release()
            scanned.append(path)
        return real_scan(path)

    monkeypatch.setattr(adopt, "_lstat", pause_at_wrapper)
    monkeypatch.setattr(adopt.os, "scandir", unlocked_scan)
    residue = None
    with call_thread(lambda: post(client, body)) as holder:
        try:
            assert entered.wait(10), "receive did not create its wrapper"
            with state.state_lock:
                identifier = state.current["intake_id"]
            assert identifier is not None
            assert (site.landing / f".adopt-{identifier}").is_dir()
            if extra is not None:
                name = ".adopt-other" if extra == "other" else f".ADOPT-{identifier}"
                residue = site.landing / name
                residue.mkdir()
                (residue / "foreign").write_bytes(b"held")
            response = client.get(detail(other["folder_id"]), params={"purpose": purpose})
            assert response.status_code == 200, response.text
            row = response.json()["folder"]
            assert scanned
            if extra is None:
                assert row["state"] == "ready"
                assert row["eligible"] is True
                assert row["refusal"] is None
                assert row["status_line"] == "Ready to receive"
            else:
                assert_refused(row, "adoption_residue")
                assert row["status_line"] == "Receive needs the archive administrator"
        finally:
            if residue is not None:
                (residue / "foreign").unlink()
                residue.rmdir()
            release.set()
    assert queue_result(holder[0])["state"] == "done"
    assert_free(app)


@pytest.mark.parametrize("unminted", [False, True])
@pytest.mark.parametrize("purpose", ["listing", "detail"])
def test_uf_s_inspection_without_running_id_keeps_residue(client, site, app, unminted, purpose):
    """An idle slot or an unminted receive cannot excuse a hidden leftover."""
    (site.landing / ".adopt-X").mkdir()
    ((site.landing / ".adopt-X") / "foreign").write_bytes(b"held")
    state = app.state.incoming
    with state.state_lock:
        assert state.current is None
        if unminted:
            state.current = {"intake_id": None}
    try:
        response = client.get(detail(site.source.name), params={"purpose": purpose})
        assert response.status_code == 200, response.text
        row = response.json()["folder"]
        assert_refused(row, "adoption_residue")
        assert row["status_line"] == "Receive needs the archive administrator"
    finally:
        with state.state_lock:
            state.current = None


def test_folder_contents_redacts_oserror_and_undecodable_name(client, site, monkeypatch, caplog):
    caplog.set_level(logging.INFO, logger="sutradhara.api.routes_incoming")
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


@pytest.mark.parametrize("purpose", ["listing", "detail"])
def test_u3_s2a_mixed_cause_offending_folders(client, site, purpose):
    """Incoming diagnostics retain a native package beneath a badly named parent."""
    package = site.source / "bad?" / "Project.fcpbundle"
    package.mkdir(parents=True)
    (package / "clip.mov").write_bytes(b"bad")
    response = client.get(detail(site.source.name), params={"purpose": purpose})
    assert response.status_code == 200
    row = response.json()["folder"]
    assert_refused(row, "folder_contents")
    assert row["refusal"]["problems"] == [
        "bad?",
        "bad?/Project.fcpbundle",
        "bad?/Project.fcpbundle/clip.mov",
    ]
    assert row["refusal"]["problem_count"] == 3


def test_u3_s2a_empty_problems_are_not_reduced():
    """The empty-folder refusal retains its existing distinct-path diagnostics."""
    refusal = incoming._refusal("empty", problems=("a/b", "a", "a"))
    assert refusal["problems"] == ["a", "a/b"]
    assert refusal["problem_count"] == 2


def test_u3_s2a_metadata_explains_names_and_escalation(client, site):
    """A name with trailing whitespace gets actionable, broadly valid wording."""
    site.source = site.source.rename(site.source.with_name(site.source.name + " "))
    row = folder(client, site)
    assert_refused(row, "metadata")
    expected = (
        "Some text for this delivery cannot be stored by the archive, for example a space "
        "at the end of the folder or delivery name. Check both names; if they look right, "
        "tell the archive administrator."
    )
    assert row["refusal"]["reason"] == expected
    assert row["status_line"] == expected


def test_empty_folder_problem(client, site):
    (site.source / "clip.mov").unlink()
    row = folder(client, site)
    assert_refused(row, "empty")
    assert row["status_line"] == "Empty folder"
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
        "reason": "Waiting for the folder to stay unchanged",
        "next_action": "",
        "problems": [],
        "problem_count": 0,
        "problem_reasons": [],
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
    (residue / "foreign").write_bytes(b"held")
    now += dt.timedelta(seconds=100)
    assert_refused(folder(client, site), "adoption_residue")
    (residue / "foreign").unlink()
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
def test_settle_action_is_empty_for_every_settle_duration(client, site, monkeypatch, seconds):
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", str(seconds))
    assert folder(client, site)["refusal"]["next_action"] == ""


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


def test_store_missing_folder_tombstones_first_inflight_inspection():
    """A newer membership report fences a folder's first unfinished inspection."""
    store = incoming._SettleStore()
    key = Path("/incoming"), "folder"
    t0 = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    with store.observation(*key) as obs:
        listing = store.reserve_listing()
        store.refused(*key, listing, "folder_missing", known=False)
        assert not store.inspected(*key, obs, "A", t0, 300)
        entry = store.entries.get(key)
    with store.observation(*key) as fresh:
        assert not store.inspected(*key, fresh, "A", t0 + dt.timedelta(seconds=300), 300)
    assert entry == incoming._Settled(listing, None, None)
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


@pytest.mark.parametrize(
    "code", ["not_a_folder", "folder_contents", "location", "protected_area", "folder_changed"]
)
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


def test_post_folder_changed_restarts_settle_period(client, site, app, monkeypatch):
    """Adoption's revision refusal resets age even when the original inventory returns."""
    advance = pin_clock(monkeypatch)
    body = receive_body(client, site)
    advance(300)
    assert folder(client, site)["state"] == "ready"
    real_inspect = adopt.inspect_folder
    real_adopt = adopt.adopt_intake
    late = site.source / "late.txt"
    mutations = []
    calls = []

    def change(*args, **kwargs):
        result = real_inspect(*args, **kwargs)
        if not mutations and threading.current_thread().name == "sutra-receive-queue":
            late.write_bytes(b"arrived after inspection")
            mutations.append(late)
        return result

    def receive(*args, **kwargs):
        calls.append(kwargs)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(adopt, "inspect_folder", change)
    monkeypatch.setattr(adopt, "adopt_intake", receive)
    assert_failed(post(client, body), "folder_changed")
    assert len(calls) == 1
    late.unlink()
    assert queue_result(post(client, body)) == short_refusal(
        "still_being_written", "Finished Folder"
    )
    assert len(calls) == 1
    advance(300)
    assert queue_result(post(client, body))["state"] == "done"
    assert len(calls) == 2
    assert_free(app)


def test_post_adoption_failed_restarts_settle_period(client, site, app, monkeypatch, caplog):
    """A real hash-receipt mismatch resets age after the original inventory returns."""
    advance = pin_clock(monkeypatch)
    body = receive_body(client, site)
    advance(300)
    assert folder(client, site)["state"] == "ready"
    real_hash = adopt.hash_payload_tree
    real_adopt = adopt.adopt_intake
    late = site.source / "late.txt"
    hashes = []
    calls = []

    def hash_payload(source, *args, **kwargs):
        if not hashes:
            hashes.append(source)
            late.write_bytes(b"arrived while hashing")
            try:
                return real_hash(source, *args, **kwargs)
            finally:
                late.unlink()
        return real_hash(source, *args, **kwargs)

    def receive(*args, **kwargs):
        calls.append(kwargs)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(adopt, "hash_payload_tree", hash_payload)
    monkeypatch.setattr(adopt, "adopt_intake", receive)
    response = post(client, body)
    assert response.status_code == 202
    assert_failed(response)
    (record,) = [
        record for record in caplog.records if record.getMessage() == "Incoming adoption failed"
    ]
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], adopt.AdoptionFailed)
    assert "hash receipts do not match the complete source inventory" in str(record.exc_info[1])
    assert hashes == [site.source]
    assert len(calls) == 1
    assert queue_result(post(client, body)) == short_refusal(
        "still_being_written", "Finished Folder"
    )
    assert len(calls) == 1
    assert_free(app)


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
        assert children(client)[site.source.name]["state"] == "unchecked"
        assert_refused(enrich(client, site.source.name), "unreadable")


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
    response = client.get(detail(site.source.name), headers={"X-Authentik-Username": "a" * 182})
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


POST = "/api/ui/intake-adoptions"


def receive_body(client, site, **changes):
    return {
        "folder_id": site.source.name,
        "revision": folder(client, site)["revision"],
        "name": "Named delivery",
        **changes,
    }


def post(client, body, *, wait=True, **kwargs):
    """Use the real batch POST and, normally, poll the real committed terminal row."""
    response = client.post(POST, json={"items": [body]}, headers=post_headers(), **kwargs)
    if response.status_code == 202:
        outcome = response.json()["items"][0]
        if wait and outcome["disposition"] == "queued":
            deadline = time.monotonic() + 15
            identifier = outcome["item"]["id"]
            while time.monotonic() < deadline:
                polled = client.get(POST + "/queue")
                assert polled.status_code == 200, polled.text
                snapshot = polled.json()
                assert snapshot["queue_error"] is None, snapshot
                terminal = next(
                    (row for row in snapshot["recent"] if row["id"] == identifier), None
                )
                if terminal is not None:
                    response.extensions["queue_item"] = terminal
                    break
                time.sleep(0.01)
            else:
                pytest.fail(f"queue did not finish {identifier}")
        else:
            response.extensions["queue_item"] = outcome
    return response


def queue_result(response):
    """Read an observed queue item; the HTTP response itself remains the real 202."""
    return response.extensions.get("queue_item", response.json())


def short_refusal(code, folder_id="Finished Folder", *, problems=(), problem_reasons=()):
    result = {
        "folder_id": folder_id,
        "disposition": "refused",
        "item": None,
        "code": code,
        "line": incoming._refusal(code)["reason"],
    }
    if code in {"folder_contents", "empty"}:
        result.update(
            problems=list(problems),
            problem_count=len(problems),
            problem_reasons=list(problem_reasons),
        )
    return result


def assert_failed(response, code="adoption_failed"):
    row = queue_result(response)
    assert row["state"] == "failed"
    assert row["code"] == code
    assert row["line"] == incoming._refusal(code)["reason"]
    assert row["error"] == row["line"]
    assert row["intake_id"] is None


def records(site):
    with Session(site.engine) as session:
        return list(session.scalars(select(IdempotencyRecord)))


def assert_free(app):
    with app.state.incoming.state_lock:
        assert app.state.incoming.current is None


def other_folder(client, site):
    other = site.source.parent / "Other"
    other.mkdir()
    (other / "file").write_bytes(b"other")
    revision = client.get(detail(other.name)).json()["folder"]["revision"]
    return {
        "folder_id": other.name,
        "revision": revision,
        "name": "Other name",
    }


@contextmanager
def call_thread(call):
    """Capture thread failures and always join with a bound, including assertion failures."""
    output = []
    errors = []

    def run():
        try:
            output.append(call())
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run)
    thread.start()
    try:
        yield output
    finally:
        thread.join(15)
        assert not thread.is_alive()
        assert not errors, errors


@pytest.mark.parametrize("warning", [False, True])
def test_post_adopts_named_delivery_and_keeps_durable_result(
    client, site, app, monkeypatch, caplog, warning
):
    from sutradhara_receive import read_bag_info

    body = receive_body(client, site)
    source = str(site.source)
    if warning:

        def unsupported(path):
            raise OSError(errno.ENOTSUP, "injected directory sync unsupported", str(path))

        monkeypatch.setattr(adopt, "_sync_directory", unsupported)
    response = post(client, body)
    assert response.status_code == 202
    payload = queue_result(response)
    assert payload["state"] == "done"
    assert payload["code"] == ("adopted_warning" if warning else "done")
    assert payload["line"] == incoming._refusal(payload["code"])["reason"]
    assert payload["error"] is None
    package = site.landing / payload["intake_id"]
    metadata = read_bag_info(package / "bag-info.txt")
    assert metadata["Label"] == body["name"]
    assert metadata["Source-Ref"] == source
    assert not site.source.exists()
    assert (package / "data" / "clip.mov").read_bytes() == b"original bytes"
    assert records(site) == []
    if warning:
        assert "directory sync unsupported; pathname durability" in caplog.text
        assert "directory sync unsupported" not in response.text
    assert queue_result(post(client, body)) == short_refusal("folder_missing", body["folder_id"])
    monkeypatch.delenv("SUTRA_INCOMING_ROOT")
    assert client.get(POST + "/queue").json()["recent"] == [payload]
    with TestClient(
        create_app(site.engine, ensure_schema=False), headers=auth_headers("viewer")
    ) as restarted:
        assert restarted.get(POST + "/queue").json()["recent"] == [payload]
        assert post(restarted, body).status_code == 503
    assert_free(app)


@pytest.fixture
def computer_zone():
    """Set this process's own time zone (`TZ`), and put it back afterwards."""
    with pytest.MonkeyPatch.context() as patch:

        def apply(name):
            patch.setenv("TZ", name)
            time.tzset()

        yield apply
    time.tzset()


def test_post_dates_the_id_in_site_time(client, site, monkeypatch, computer_zone):
    from sutradhara_receive import slug_operator

    class PinnedClock(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return dt.datetime(2026, 12, 1, 18, 30, tzinfo=dt.UTC)

    computer_zone("UTC")
    monkeypatch.delenv("SUTRA_WINDOW_TIMEZONE", raising=False)
    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, datetime=PinnedClock, timedelta=dt.timedelta)
    )
    body = receive_body(client, site)
    response = post(client, body)
    assert response.status_code == 202
    intake_id = queue_result(response)["intake_id"]
    operator = slug_operator(post_headers()["X-Authentik-Username"])
    assert re.fullmatch(
        rf"20261202-0000-{re.escape(operator)}-[bcdfghjkmnpqrstvwxz]{{4}}", intake_id
    ), intake_id
    assert [entry.name for entry in site.landing.iterdir()] == [intake_id]
    assert (site.landing / intake_id / "data" / "clip.mov").read_bytes() == b"original bytes"
    assert not site.source.exists()


@pytest.mark.parametrize("fault", ["extra", "uuid", "missing", "type", "malformed"])
def test_post_validation_is_flat_and_private(client, site, fault):
    body = receive_body(client, site)
    if fault == "extra":
        body["extra"] = "no"
    elif fault == "uuid":
        body["idempotency_key"] = "bad"
    elif fault == "missing":
        del body["name"]
    elif fault == "type":
        body["folder_id"] = 1
    response = (
        client.post(POST, content="{", headers=post_headers())
        if fault == "malformed"
        else post(client, body)
    )
    assert response.status_code == 400
    assert queue_result(response) == {"error": "validation_error", "detail": "invalid request"}


@pytest.mark.parametrize(
    ("fault", "status", "code"),
    [
        ("media", 415, "unsupported_media_type"),
        ("origin", 403, "forbidden_origin"),
        ("malformed_no_user", 400, "validation_error"),
        ("no_user", 403, "forbidden"),
        ("blank_user", 403, "forbidden"),
        ("viewer", 403, "forbidden"),
        ("configuration", 503, "incoming_not_configured"),
        ("dispatcher_missing", 503, "unavailable"),
    ],
)
def test_post_transport_and_permissions(client, site, app, monkeypatch, fault, status, code):
    body = receive_body(client, site)
    headers = post_headers()
    content = json.dumps({"items": [body]})
    if fault == "media":
        headers["Content-Type"] = "text/plain"
        headers["X-Authentik-Username"] = ""
    elif fault == "origin":
        headers["Origin"] = "http://foreign.test"
        content = "{"
    elif fault in {"no_user", "blank_user", "malformed_no_user"}:
        headers["X-Authentik-Username"] = " " if fault == "blank_user" else ""
        if fault == "malformed_no_user":
            content = "{"
    elif fault == "viewer":
        headers = post_headers("viewer")
    elif fault == "configuration":
        monkeypatch.delenv("SUTRA_INCOMING_ROOT")
    elif fault == "dispatcher_missing":
        app.state.receive_dispatcher.available = False
    calls = []
    monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
    response = client.post(POST, content=content, headers=headers)
    assert response.status_code == status
    error = (
        response.json()
        if fault in {"media", "origin", "malformed_no_user"}
        else response.json()["detail"]
    )
    assert error["error"] == code
    if fault == "dispatcher_missing":
        assert error["detail"] == incoming._refusal("configuration")["reason"]
    assert calls == []
    assert_free(app)


@pytest.mark.parametrize(
    ("case", "code", "calls_expected"),
    [
        ("absent", "folder_missing", 0),
        ("invalid_id", "folder_missing", 0),
        ("symlink", "not_a_folder", 0),
        ("protected", "protected_area", 0),
        ("name", "name_invalid", 0),
        ("metadata", "metadata", 0),
        ("contents", "folder_contents", 0),
        ("settle", "still_being_written", 0),
        ("stale", "folder_changed", 0),
        ("changed_after_inspection", "folder_changed", 1),
        ("location", "location", 0),
        ("residue", "adoption_residue", 0),
        ("collision", "id_collision", 1),
        ("policy", "configuration", 0),
        ("unreadable", "unreadable", 0),
        ("exception", "refused", 0),
        ("invalid_name_protected", "name_invalid", 0),
        ("scan", "unreadable", 0),
        ("descendant", "unreadable", 0),
    ],
)
def test_post_codes(client, site, app, monkeypatch, case, code, calls_expected):
    body = receive_body(client, site)
    real_adopt = adopt.adopt_intake
    calls = []
    changed_tree = []

    def receive(*args, **kwargs):
        calls.append(kwargs)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", receive)
    if case == "absent":
        body["folder_id"] = "absent"
    if case == "invalid_id":
        body["folder_id"] = "../bad"
    if case == "symlink":
        link = site.source.parent / "linked"
        link.symlink_to(site.source, target_is_directory=True)
        body["folder_id"] = link.name
    if case in {"protected", "invalid_name_protected"}:
        body["folder_id"] = site.landing.name
        (site.landing / ".adopt-residue").mkdir()
        ((site.landing / ".adopt-residue") / "foreign").write_bytes(b"held")
    if case in {"name", "invalid_name_protected"}:
        body["name"] = "CON"
    if case == "metadata":
        body["name"] = "Name\u2028bad"
    if case == "contents":
        os.mkfifo(site.source / "pipe")
    if case == "settle":
        monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", "300")
    if case == "stale":
        body["revision"] = "old"
    if case == "changed_after_inspection":
        real_inspect = adopt.inspect_folder

        def change(*args, **kwargs):
            result = real_inspect(*args, **kwargs)
            if threading.current_thread().name == "sutra-receive-queue":
                (site.source / "new").write_bytes(b"new")
                changed_tree.append(_tree(site.share))
            return result

        monkeypatch.setattr(adopt, "inspect_folder", change)
    if case == "location":
        real_device = adopt._device
        monkeypatch.setattr(adopt, "_device", lambda p: -1 if p == site.source else real_device(p))
    if case == "residue":
        (site.landing / ".adopt-residue").mkdir()
        ((site.landing / ".adopt-residue") / "foreign").write_bytes(b"held")
    if case == "collision":
        identifier = "20260101-ada-" + "a" * 32
        monkeypatch.setattr(adopt, "_mint_intake_id", lambda *a: identifier)
        with Session(site.engine) as session, session.begin():
            session.add(
                Intake(
                    intake_id=identifier,
                    operator="op",
                    source_kind="card",
                    artifactclass="original",
                )
            )
    if case == "policy":
        real_config = incoming._configuration

        def remove(engine):
            config = real_config(engine)
            with Session(site.engine) as session, session.begin():
                session.delete(session.get(ArtifactClassPolicyRecord, "original"))
            return config

        monkeypatch.setattr(incoming, "_configuration", remove)
    if case == "unreadable":
        real_stat = adopt._lstat

        def fail(path):
            if path == site.source / "clip.mov":
                raise OSError(errno.EIO, "private", str(path))
            return real_stat(path)

        # Read failure before inventory's aggregation is inspection's OSError.
        real_inspect = adopt.inspect_folder

        def inspect(*args, **kwargs):
            adopt._lstat(site.source / "clip.mov")
            return real_inspect(*args, **kwargs)

        monkeypatch.setattr(adopt, "_lstat", fail)
        monkeypatch.setattr(adopt, "inspect_folder", inspect)
    if case in {"exception", "descendant"}:

        def fail(*args, **kwargs):
            if case == "descendant":
                (site.source / "clip.mov").unlink()
                raise FileNotFoundError("descendant gone")
            raise RuntimeError("private error")

        monkeypatch.setattr(adopt, "inspect_folder", fail)
    if case == "scan":
        real_scan = os.scandir

        def scan(path):
            if Path(path) == site.source.parent:
                raise OSError("private enumeration error")
            return real_scan(path)

        monkeypatch.setattr(incoming.os, "scandir", scan)
    before = _tree(site.share)
    response = post(client, body)
    assert response.status_code == 202
    if calls_expected:
        assert_failed(response, code)
    else:
        assert queue_result(response) == short_refusal(
            code,
            body["folder_id"],
            problems=("pipe",) if case == "contents" else (),
            problem_reasons=("it is a special file, which the archive does not receive",)
            if case == "contents"
            else (),
        )
    assert len(calls) == calls_expected
    assert str(site.base) not in response.text
    if case == "changed_after_inspection":
        assert _tree(site.share) == changed_tree[0]
    elif case != "descendant":
        assert _tree(site.share) == before
    assert records(site) == []
    assert_free(app)


def test_post_failed_second_rename_puts_delivery_back(client, site, app, monkeypatch, caplog):
    body = receive_body(client, site)
    real = adopt._rename
    calls = []

    def rename(source, target):
        calls.append((source, target))
        if len(calls) == 2:
            raise OSError(errno.EPERM, "injected exposure failure", str(source))
        return real(source, target)

    monkeypatch.setattr(adopt, "_rename", rename)
    response = post(client, body)
    assert_failed(response)
    wrapper = calls[0][1].parent
    assert list(site.landing.iterdir()) == []
    assert not wrapper.exists()
    assert (site.source / "clip.mov").read_bytes() == b"original bytes"
    assert "adoption wrapper cleanup" in caplog.text
    assert str(wrapper) in caplog.text
    assert str(site.base) not in response.text
    assert records(site) == []
    assert_free(app)


@pytest.mark.parametrize("after_commit", [False, True])
def test_post_queue_save_failure_keeps_delivery(
    client, site, app, monkeypatch, caplog, after_commit
):
    from sutradhara.api import receive_queue as queue

    body = receive_body(client, site)
    real_writer = queue._writer

    @contextmanager
    def broken(engine):
        terminal = False
        with real_writer(engine) as session:
            yield session
            terminal = any(
                isinstance(row, queue.ReceiveQueueItem) and row.state == "done"
                for row in session.dirty
            )
            if terminal and not after_commit:
                raise RuntimeError("injected before commit")
        if terminal:
            raise RuntimeError("injected after commit")

    monkeypatch.setattr(queue, "_writer", broken)
    response = post(client, body, wait=False)
    assert response.status_code == 202
    deadline = time.monotonic() + 10
    while client.get(POST + "/queue").json()["queue_error"] is None:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert client.get(POST + "/queue").json()["queue_error"] == "Queue could not be saved"
    assert "injected" in caplog.text
    assert records(site) == []
    assert_free(app)
    app.state.receive_dispatcher.stop()
    monkeypatch.setattr(queue, "_writer", real_writer)
    calls = []
    monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
    (package,) = site.landing.iterdir()
    identifier = package.name
    assert (package / "data" / "clip.mov").read_bytes() == b"original bytes"
    assert post(client, body).status_code == 503
    assert calls == []
    result = _watch(site)
    assert [event.event for event in result] == ["intake-registered"]
    with Session(site.engine) as session:
        intake = session.get(Intake, identifier)
        assert intake.label == body["name"]


def test_post_progress_keeps_console_responsive_and_keys_owned(client, site, app, monkeypatch):
    from sutradhara_receive import core

    assert core._native is not None
    body = receive_body(client, site)
    other = other_folder(client, site)
    entered, release = threading.Event(), threading.Event()
    real_hash = adopt.hash_payload_tree

    def hashing(path, *, progress=None, **kwargs):
        def paused(done, total):
            progress(done, total)
            if done > 0 and not entered.is_set():
                entered.set()
                assert release.wait(12)

        return real_hash(path, progress=paused if progress is not None else None, **kwargs)

    monkeypatch.setattr(adopt, "hash_payload_tree", hashing)
    with call_thread(lambda: post(client, body)) as holder:
        try:
            assert entered.wait(10), "No positive callback update reached the console"
            with call_thread(lambda: client.get(LIST)) as listings:
                pass
            progress = queue_result(listings[0])["adoption"]
            assert progress["folder_id"] == body["folder_id"]
            assert progress["name"] == body["name"]
            assert progress["bytes_done"] > 0
            assert progress["bytes_total"] == 14
            with call_thread(lambda: post(client, other, wait=False)) as competitors:
                pass
            accepted = queue_result(competitors[0])
            assert competitors[0].status_code == 202
            assert accepted["disposition"] == "queued"
            removed = client.delete(
                POST + "/queue/" + accepted["item"]["id"], headers=post_headers()
            )
            assert removed.status_code == 200
            assert removed.json()["item"]["state"] == "removed"
            assert queue_result(client.get(LIST))["adoption"] == progress
            same = post(client, body)
            conflict = post(client, body | {"name": "Different"})
            assert same.status_code == conflict.status_code == 202
            assert queue_result(same)["code"] == "already_queued"
            assert queue_result(conflict)["code"] == "already_queued"
        finally:
            release.set()
    assert queue_result(holder[0])["state"] == "done"
    assert len(list(site.landing.iterdir())) == 1
    assert not list(site.landing.glob(".adopt-*"))
    assert not site.source.exists()
    assert (site.source.parent / other["folder_id"]).exists()
    assert_free(app)


@pytest.mark.parametrize("same_body", [True, False])
def test_post_admission_rechecks_active_queue(client, site, app, monkeypatch, same_body):
    body = receive_body(client, site)
    other = other_folder(client, site)
    later = body if same_body else other
    entered, release = threading.Event(), threading.Event()
    real_find = incoming._find
    barrier = threading.Barrier(2)
    calls = []

    def held_find(*args, **kwargs):
        result = real_find(*args, **kwargs)
        if threading.current_thread().name != "sutra-receive-queue":
            barrier.wait(timeout=10)
        return result

    real_adopt = adopt.adopt_intake

    def held_adopt(*args, **kwargs):
        calls.append(args[0])
        entered.set()
        assert release.wait(12)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(incoming, "_find", held_find)
    monkeypatch.setattr(adopt, "adopt_intake", held_adopt)
    try:
        with call_thread(lambda: post(client, later, wait=False)) as delayed:
            winner = post(client, body, wait=False)
    finally:
        release.set()
    assert winner.status_code == delayed[0].status_code == 202
    outcomes = [winner.json()["items"][0], delayed[0].json()["items"][0]]
    assert sorted(row["disposition"] for row in outcomes) == (
        ["queued", "refused"] if same_body else ["queued", "queued"]
    )
    if same_body:
        assert (
            next(row for row in outcomes if row["disposition"] == "refused")["code"]
            == "already_queued"
        )
    deadline = time.monotonic() + 10
    expected = 1 if same_body else 2
    while len(client.get(POST + "/queue").json()["recent"]) < expected:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert len(list(site.landing.iterdir())) == expected
    assert len(calls) == expected
    assert_free(app)


def test_post_adoption_tombstone_beats_older_listing(client, site, app, monkeypatch):
    body = receive_body(client, site)
    entered, release = threading.Event(), threading.Event()
    real = adopt.inspect_folder
    first = True
    guard = threading.Lock()

    def delayed(*args, **kwargs):
        nonlocal first
        result = real(*args, **kwargs)
        with guard:
            hold = first
            first = False
        if hold:
            entered.set()
            assert release.wait(12)
        return result

    monkeypatch.setattr(adopt, "inspect_folder", delayed)
    key = site.source.parent, site.source.name
    with call_thread(
        lambda: client.get(detail(site.source.name), params={"purpose": "listing"})
    ) as listing:
        try:
            assert entered.wait(10)
            assert queue_result(post(client, body))["state"] == "done"
            entry = app.state.incoming.settle.entries[key]
            assert entry.revision is None
        finally:
            release.set()
    assert queue_result(listing[0])["folder"]["state"] == "still_being_written"
    assert app.state.incoming.settle.entries[key] == entry
    assert queue_result(client.get(LIST))["folders"] == []
    assert app.state.incoming.settle.entries[key].revision is None


@pytest.mark.parametrize("status", ["in_progress", "completed"])
def test_post_ignores_legacy_receive_replay_record(client, site, app, status, caplog):
    body = receive_body(client, site)
    with Session(site.engine) as session, session.begin():
        session.add(
            IdempotencyRecord(
                operator_username="ada",
                endpoint="POST /api/ui/intake-adoptions",
                idempotency_key=str(uuid.uuid4()),
                request_hash="other",
                status=status,
            )
        )
    before = [(record.idempotency_key, record.status) for record in records(site)]
    response = post(client, body)
    assert response.status_code == 202
    assert queue_result(response)["state"] == "done"
    assert [(record.idempotency_key, record.status) for record in records(site)] == before
    assert queue_result(post(client, body)) == short_refusal("folder_missing", body["folder_id"])
    assert_free(app)


def test_post_refusal_stores_nothing_and_key_can_retry(client, site):
    body = receive_body(client, site, revision="stale")
    assert queue_result(post(client, body))["code"] == "folder_changed"
    assert records(site) == []
    body["revision"] = folder(client, site)["revision"]
    assert queue_result(post(client, body))["state"] == "done"


def test_post_engine_disposal_failure_still_releases_slot(client, site, app, monkeypatch, caplog):
    body = receive_body(client, site)
    real = incoming.make_read_only_engine
    created = []

    def build(url):
        engine = real(url)
        close = engine.dispose

        def dispose():
            close()
            raise RuntimeError("injected worker disposal failure")

        monkeypatch.setattr(engine, "dispose", dispose)
        created.append(engine)
        return engine

    monkeypatch.setattr(incoming, "make_read_only_engine", build)
    assert queue_result(post(client, body))["state"] == "done"
    assert len(created) == 4  # admission and execution each open configuration/inspection engines
    assert "injected worker disposal failure" in caplog.text
    assert_free(app)


def test_post_response_does_not_own_dispatcher(client, site, app, monkeypatch):
    body = receive_body(client, site)
    entered, release = threading.Event(), threading.Event()
    real = adopt.adopt_intake

    def paused(*args, **kwargs):
        entered.set()
        assert release.wait(12)
        return real(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", paused)
    try:
        response = post(client, body, wait=False)
        assert response.status_code == 202
        assert entered.wait(10)
        assert client.get(POST + "/queue").json()["current"]["folder_id"] == body["folder_id"]
    finally:
        release.set()
    deadline = time.monotonic() + 10
    while not client.get(POST + "/queue").json()["recent"]:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert client.get(POST + "/queue").json()["recent"][0]["state"] == "done"
    assert not site.source.exists()
    assert_free(app)


@pytest.mark.parametrize("field", ["folder_id", "name", "revision"])
def test_post_surrogate_is_transport_validation(client, site, app, monkeypatch, field):
    # Write JSON by hand: sending an actual surrogate through a client encoder
    # could fail before the ASGI request reaches FastAPI's request model.
    values = {"folder_id": '"Folder"', "name": '"Name"', "revision": '"revision"'}
    values[field] = r'"bad\udcff"'
    content = (
        '{"items":[{"folder_id":'
        + values["folder_id"]
        + ',"name":'
        + values["name"]
        + ',"revision":'
        + values["revision"]
        + "}]}"
    )
    calls = []
    monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
    response = client.post(POST, content=content, headers=post_headers())
    assert response.status_code == 400
    assert response.json() == {"error": "validation_error", "detail": "invalid request"}
    assert calls == []
    assert records(site) == []
    assert_free(app)


@pytest.mark.parametrize("fault", ["no_user", "configuration", "admission", "media", "origin"])
def test_post_surrogate_validation_precedence(client, site, app, monkeypatch, fault):
    content = r'{"items":[{"folder_id":"Folder","name":"bad\udcff","revision":"revision"}]}'
    headers = post_headers()
    if fault == "no_user":
        headers["X-Authentik-Username"] = ""
    elif fault == "configuration":
        monkeypatch.delenv("SUTRA_INCOMING_ROOT")
    elif fault == "admission":
        from sutradhara.api import receive_queue

        def unexpected(*args):
            pytest.fail("admission ran before request validation")

        monkeypatch.setattr(receive_queue, "admit", unexpected)
    elif fault == "media":
        headers["Content-Type"] = "text/plain"
    else:
        headers["Origin"] = "http://foreign.test"
    response = client.post(POST, content=content, headers=headers)
    if fault == "media":
        assert response.status_code == 415
        assert response.json()["error"] == "unsupported_media_type"
    elif fault == "origin":
        assert response.status_code == 403
        assert response.json()["error"] == "forbidden_origin"
    else:
        assert response.status_code == 400
        assert response.json() == {"error": "validation_error", "detail": "invalid request"}
    assert records(site) == []
    assert_free(app)


# CLA-2D: a folder id is a path beneath the incoming root (W1-W3, S1-S5).


def batch(site):
    """incoming/Batch/{Disk1/day1/a, Disk2/b, note.txt}: a batch of disk folders."""
    root = site.source.parent / "Batch"
    (root / "Disk1" / "day1").mkdir(parents=True)
    (root / "Disk1" / "day1" / "a").write_bytes(b"day one")
    (root / "Disk2").mkdir()
    (root / "Disk2" / "b").write_bytes(b"disk two")
    (root / "note.txt").write_bytes(b"note")
    return root


def nested(folder_id):
    """The client's form: each segment percent-encoded, the segments joined with "/"."""
    return LIST + "/" + "/".join(quote(part, safe="") for part in folder_id.split("/"))


def escaped(folder_id):
    """Every byte percent-encoded, so the test client cannot normalise dots or slashes."""
    return LIST + "/" + "".join(f"%{byte:02X}" for byte in folder_id.encode())


def children(client, parent=None):
    response = client.get(LIST, params=None if parent is None else {"parent": parent})
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["parent"] == parent
    return {row["id"]: row for row in payload["folders"]}


def enrich(client, folder_id):
    """Explicitly check one listed folder without probing its regular payload files."""
    response = client.get(nested(folder_id), params={"purpose": "listing"})
    assert response.status_code == 200, response.text
    return response.json()["folder"]


def checked_children(client, parent=None):
    """Drain a raw level one folder at a time for tests needing checked rows."""
    return {folder_id: enrich(client, folder_id) for folder_id in children(client, parent)}


def nested_body(folder_id, revision, **changes):
    return {
        "folder_id": folder_id,
        "revision": revision,
        "name": "Named delivery",
        **changes,
    }


def intakes(site):
    with Session(site.engine) as session:
        return list(session.scalars(select(Intake)))


def pin_clock(monkeypatch, settle=300):
    """Pin the route's clock; the returned function moves it on."""
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", str(settle))
    now = [dt.datetime(2026, 1, 1, tzinfo=dt.UTC)]
    monkeypatch.setattr(incoming, "_now", lambda: now[0])

    def advance(seconds):
        now[0] += dt.timedelta(seconds=seconds)

    return advance


def test_nested_listing_fields_and_scoped_absence(client, site, app, monkeypatch):
    batch(site)
    advance = pin_clock(monkeypatch)
    inside = checked_children(client, "Batch")
    assert list(inside) == ["Batch/Disk1", "Batch/Disk2"]
    one, two = inside.values()
    assert (one["name"], one["path"], one["subfolder_count"]) == (
        "Disk1",
        "incoming/Batch/Disk1",
        1,
    )
    assert (two["name"], two["path"], two["subfolder_count"]) == (
        "Disk2",
        "incoming/Batch/Disk2",
        0,
    )
    assert (one["size_bytes"], one["file_count"]) == (7, 1)
    assert one["state"] == two["state"] == "still_being_written"
    # Both spellings of one nested id reach the same folder.
    for url in (nested("Batch/Disk1"), LIST + "/" + quote("Batch/Disk1", safe="")):
        response = client.get(url)
        assert response.status_code == 200, response.text
        assert (
            response.json()["folder"]["checked_at"]
            == one["checked_at"]
            == incoming._iso(incoming._now())
        )
        assert response.json()["folder"] == one
        assert [row["path"] for row in response.json()["directories"]] == ["day1"]
    advance(10)
    top = checked_children(client)
    assert set(top) == {"Batch", site.source.name}
    assert (top["Batch"]["name"], top["Batch"]["path"]) == ("Batch", "incoming/Batch")
    assert top["Batch"]["subfolder_count"] == 2
    assert top[site.source.name]["subfolder_count"] == 1
    # S2: the root's listing said nothing about the folders inside Batch.
    advance(291)
    later = checked_children(client, "Batch")
    assert [row["state"] for row in later.values()] == ["ready", "ready"]
    assert [row["revision"] for row in later.values()] == [one["revision"], two["revision"]]
    assert top["Batch"]["state"] == "still_being_written"
    assert app.state.incoming.settle.inflight == {}


def test_nested_listing_stops_at_eight_levels(client, site, app):
    names = [f"level{depth}" for depth in range(1, 10)]
    deepest = site.source.parent.joinpath(*names)
    deepest.mkdir(parents=True)
    (deepest / "file").write_bytes(b"deep")
    eight, nine = "/".join(names[:8]), "/".join(names)
    row = queue_result(client.get(nested(eight)))["folder"]
    assert (row["id"], row["name"], row["state"]) == (eight, "level8", "ready")
    assert row["subfolder_count"] == 1
    assert list(children(client, "/".join(names[:7]))) == [eight]
    # A ninth level is row 6 on every route: omitted, not found, not selectable.
    assert children(client, eight) == {}
    for response in (client.get(LIST, params={"parent": nine}), client.get(nested(nine))):
        assert response.status_code == 404
        assert queue_result(response)["detail"]["error"] == "not_found"
    assert queue_result(post(client, nested_body(nine, row["revision"]))) == short_refusal(
        "folder_missing", nine
    )
    assert deepest.exists()
    assert (site.source.parent, nine) not in app.state.incoming.settle.entries


ESCAPES = {
    "dot_dot": ("..", "folder_missing"),
    "dot_dot_last": ("Batch/..", "folder_missing"),
    "dot_dot_inner": ("Batch/../Finished Folder", "folder_missing"),
    "leading_slash": ("/Batch", "folder_missing"),
    "doubled_slash": ("Batch//Disk1", "folder_missing"),
    "trailing_slash": ("Batch/", "folder_missing"),
    "backslash": ("Batch\\Disk1", "folder_missing"),
    "nul": ("Batch/Disk1\0", "folder_missing"),
    "hidden_name": ("Batch/.adopt-x", "folder_missing"),
    "nine_segments": ("Batch/Disk1/day1/4/5/6/7/8/9", "folder_missing"),
    "other_case": ("batch/Disk1", "folder_missing"),
    "file_level": ("Batch/note.txt/x", "not_a_folder"),
    "link_itself": ("Batch/link", "not_a_folder"),
    "link_inside": ("Batch/link/day1", "not_a_folder"),
    "link_outside": ("Batch/out/inner", "not_a_folder"),
    "landing_level": ("landing/x", "protected_area"),
    "protected_nested": ("Deep/Other", "protected_area"),
}


@pytest.mark.parametrize("case", list(ESCAPES))
def test_nested_escape_refused_at_every_level(client, site, app, monkeypatch, case):
    folder_id, code = ESCAPES[case]
    incoming_root = site.source.parent
    root = batch(site)
    (root / ".adopt-x").mkdir()
    (root / ".adopt-x" / "f").write_bytes(b"hidden")
    (root / "link").symlink_to(root / "Disk1", target_is_directory=True)
    outside = site.base / "outside"
    (outside / "inner").mkdir(parents=True)
    (outside / "inner" / "f").write_bytes(b"outside the share")
    (root / "out").symlink_to(outside, target_is_directory=True)
    (site.landing / "x").mkdir()
    (site.landing / "x" / "f").write_bytes(b"in the receiving area")
    # Levels at or beneath which nothing may be enumerated for this id.
    barrier = {
        "file_level": root / "note.txt",
        "link_itself": root / "link",
        "link_inside": root / "link",
        "link_outside": root / "out",
        "landing_level": site.landing,
        "protected_nested": incoming_root / "Deep",
    }.get(case)
    if case == "other_case":
        # A case-folding share: the other spelling opens, but is not among the names.
        (incoming_root / "batch" / "Disk1").mkdir(parents=True)
        (incoming_root / "batch" / "Disk1" / "f").write_bytes(b"alias")
        barrier = incoming_root / "batch"
    if case == "protected_nested":
        restored = incoming_root / "Deep" / "restored"
        restored.mkdir(parents=True)
        (incoming_root / "Deep" / "Other").mkdir()
        (incoming_root / "Deep" / "Other" / "f").write_bytes(b"beside a protected root")
        monkeypatch.setenv("SUTRA_RESTORED_ROOT", str(restored))
    real_scan = os.scandir
    scanned = []

    class Scan:
        def __init__(self, path):
            self.path = Path(path)
            self.scan = real_scan(path)

        def __enter__(self):
            self.scan.__enter__()
            return self

        def __exit__(self, *args):
            return self.scan.__exit__(*args)

        def __iter__(self):
            hide = case == "other_case" and self.path == incoming_root
            return (entry for entry in self.scan if not (hide and entry.name == "batch"))

        def close(self):
            self.scan.close()

    def scan(path):
        scanned.append(Path(path))
        return Scan(path)

    calls = []
    monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
    before = _tree(site.share), _tree(outside), sorted(os.listdir(site.landing))
    monkeypatch.setattr(incoming.os, "scandir", scan)
    scanned.clear()
    listing = client.get(LIST, params={"parent": folder_id})
    found = client.get(escaped(folder_id))
    received = post(client, nested_body(folder_id, "revision"))
    seen = list(scanned)
    monkeypatch.setattr(incoming.os, "scandir", real_scan)
    for response in (listing, found):
        assert response.status_code == 404, response.text
        assert queue_result(response)["detail"]["error"] == "not_found"
    assert received.status_code == 202
    assert queue_result(received) == short_refusal(code, folder_id)
    if barrier is not None:
        assert [path for path in seen if path == barrier or barrier in path.parents] == []
    if case == "protected_nested":
        assert set(children(client)) == {"Batch", site.source.name}
        for response in (client.get(LIST, params={"parent": "Deep"}), client.get(nested("Deep"))):
            assert response.status_code == 404
        assert (
            queue_result(post(client, nested_body("Deep", "revision")))["code"] == "protected_area"
        )
    else:
        # The hidden name, the file and both links are omitted from the folder's listing.
        assert list(children(client, "Batch")) == ["Batch/Disk1", "Batch/Disk2"]
    assert (_tree(site.share), _tree(outside), sorted(os.listdir(site.landing))) == before
    assert calls == []
    assert intakes(site) == []
    assert records(site) == []
    store = app.state.incoming.settle
    if case == "link_itself":
        # It names a real entry, so it is remembered as not a folder, never as settled.
        assert store.entries[(incoming_root, folder_id)].revision is None
    else:
        # An id that names no folder is never stored.
        assert (incoming_root, folder_id) not in store.entries
    assert store.inflight == {}
    assert str(site.base) not in listing.text + found.text + received.text
    assert_free(app)


@pytest.mark.parametrize("endpoint", ["list", "detail", "post"])
def test_nested_inner_level_unreadable(client, site, app, monkeypatch, endpoint):
    root = batch(site)
    revision = checked_children(client, "Batch")["Batch/Disk1"]["revision"]
    real = os.scandir

    def fail_inner(path):
        if Path(path) == root:
            raise OSError(errno.EIO, "private inner path", str(path))
        return real(path)

    monkeypatch.setattr(incoming.os, "scandir", fail_inner)
    if endpoint == "list":
        response = client.get(LIST, params={"parent": "Batch/Disk1"})
        assert response.status_code == 503
        assert queue_result(response)["detail"]["error"] == "incoming_unavailable"
    elif endpoint == "detail":
        response = client.get(nested("Batch/Disk1"))
        assert response.status_code == 200
        row = queue_result(response)["folder"]
        assert_refused(row, "unreadable")
        assert (row["id"], row["subfolder_count"]) == ("Batch/Disk1", None)
        assert queue_result(response)["directories"] == []
    else:
        response = post(client, nested_body("Batch/Disk1", revision))
        assert queue_result(response) == short_refusal("unreadable", "Batch/Disk1")
    assert str(site.base) not in response.text
    # A level that could not be read keeps what was known of the folders inside it.
    entry = app.state.incoming.settle.entries[(site.source.parent, "Batch/Disk1")]
    assert entry.revision == revision
    assert (root / "Disk1" / "day1" / "a").exists()
    assert_free(app)


def test_nested_receive_in_either_order(client, site, app, monkeypatch):
    from sutradhara_receive import read_bag_info

    root = batch(site)
    inode = root.stat().st_ino
    incoming_root = site.source.parent
    store = app.state.incoming.settle
    advance = pin_clock(monkeypatch)
    whole = checked_children(client)["Batch"]
    checked_children(client, "Batch")
    advance(300)
    disks = checked_children(client, "Batch")
    assert [row["state"] for row in disks.values()] == ["ready", "ready"]
    first = nested_body("Batch/Disk1", disks["Batch/Disk1"]["revision"], name="Kailash disk one")
    response = queue_result(post(client, first))
    assert response["state"] == "done", response
    package = site.landing / response["intake_id"]
    assert (package / "data" / "day1" / "a").read_bytes() == b"day one"
    assert read_bag_info(package / "bag-info.txt")["Label"] == "Kailash disk one"
    assert root.stat().st_ino == inode
    assert sorted(os.listdir(root)) == ["Disk2", "note.txt"]
    # The folder that left is forgotten; the one beside it keeps its age.
    assert store.entries[(incoming_root, "Batch/Disk1")].revision is None
    rest = checked_children(client, "Batch")
    assert list(rest) == ["Batch/Disk2"]
    assert rest["Batch/Disk2"]["state"] == "ready"
    # Parent after child: the parent holds what is left, under a new revision.
    left = checked_children(client)["Batch"]
    assert left["revision"] != whole["revision"]
    assert left["state"] == "still_being_written"
    second = nested_body("Batch", whole["revision"], name="Kailash the rest")
    assert queue_result(post(client, second)) == short_refusal(
        "folder_changed", second["folder_id"]
    )
    assert queue_result(post(client, second | {"revision": left["revision"]}))["code"] == (
        "still_being_written"
    )
    advance(300)
    response = queue_result(post(client, second | {"revision": left["revision"]}))
    assert response["state"] == "done", response
    package = site.landing / response["intake_id"]
    assert (package / "data" / "Disk2" / "b").read_bytes() == b"disk two"
    assert (package / "data" / "note.txt").read_bytes() == b"note"
    assert not (package / "data" / "Disk1").exists()
    assert not root.exists()
    # Child after parent: the child is gone, and so is everything known beneath the parent.
    assert store.entries[(incoming_root, "Batch")].revision is None
    assert store.entries[(incoming_root, "Batch/Disk2")].revision is None
    late = nested_body("Batch/Disk2", disks["Batch/Disk2"]["revision"])
    assert queue_result(post(client, late)) == short_refusal("folder_missing", late["folder_id"])
    assert len(intakes(site)) == 0  # adoption exposes; the watcher registers
    assert records(site) == []
    assert_free(app)


def test_nested_folder_receivable_beside_a_refused_one(client, site, app, monkeypatch):
    root = batch(site)
    (root / "Disk3").mkdir()
    (root / "Disk3" / "c").write_bytes(b"disk three")
    os.mkfifo(root / "Disk3" / "pipe")
    advance = pin_clock(monkeypatch)
    first = checked_children(client, "Batch")
    assert_refused(first["Batch/Disk3"], "folder_contents")
    assert first["Batch/Disk3"]["refusal"]["problems"] == ["pipe"]
    assert first["Batch/Disk3"]["subfolder_count"] is None
    advance(300)
    # The batch is refused for one item in Disk 3; that does not reset Disk 1's age.
    whole = checked_children(client)["Batch"]
    assert_refused(whole, "folder_contents")
    assert whole["refusal"]["problems"] == ["Disk3/pipe"]
    disks = checked_children(client, "Batch")
    assert disks["Batch/Disk1"]["state"] == "ready"
    body = nested_body("Batch/Disk1", disks["Batch/Disk1"]["revision"])
    response = queue_result(post(client, body))
    assert response["state"] == "done", response
    assert (site.landing / response["intake_id"] / "data" / "day1" / "a").exists()
    assert sorted(os.listdir(root)) == ["Disk2", "Disk3", "note.txt"]
    assert_free(app)


def test_nested_revision_guards_at_depth(client, site, app, monkeypatch):
    root = batch(site)

    def revisions():
        inside = checked_children(client, "Batch")
        return (
            checked_children(client)["Batch"]["revision"],
            inside["Batch/Disk1"]["revision"],
            inside["Batch/Disk2"]["revision"],
        )

    before = revisions()
    (root / "Disk1" / "day1" / "a").write_bytes(b"day one, with more")
    after = revisions()
    assert after[0] != before[0]
    assert after[1] != before[1]
    assert after[2] == before[2]
    real_adopt = adopt.adopt_intake
    calls = []

    def receive(*args, **kwargs):
        calls.append(kwargs)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", receive)
    changed = short_refusal("folder_changed", "Batch/Disk1")
    # The route's guard: the revision seen before the change.
    assert queue_result(post(client, nested_body("Batch/Disk1", before[1]))) == changed
    assert calls == []
    # Adoption's guard: the folder changes after the route's inspection of it.
    real_inventory = adopt._inventory
    inspected = []

    def inventory(source, payload_root):
        rows = real_inventory(source, payload_root)
        if (
            source == root / "Disk1"
            and not inspected
            and threading.current_thread().name == "sutra-receive-queue"
        ):
            inspected.append(source)
            (source / "day1" / "late").write_bytes(b"late")
        return rows

    monkeypatch.setattr(adopt, "_inventory", inventory)
    assert_failed(post(client, nested_body("Batch/Disk1", after[1])), "folder_changed")
    assert len(calls) == 1
    assert calls[0]["expected_revision"] == after[1]
    assert (root / "Disk1" / "day1" / "late").exists()
    assert sorted(os.listdir(site.landing)) == []
    assert records(site) == []
    assert_free(app)


def test_store_unknown_nested_detail_racing_a_listing_leaves_no_entry(
    client, site, app, monkeypatch
):
    batch(site)
    store = app.state.incoming.settle
    key = site.source.parent, "Batch/ghost"
    entered, release = threading.Event(), threading.Event()
    real = store.refused

    def held(root, name, number, code, *, known):
        if name == key[1]:
            entered.set()
            assert release.wait(12)
        return real(root, name, number, code, known=known)

    monkeypatch.setattr(store, "refused", held)
    with call_thread(lambda: client.get(nested(key[1]))) as response:
        try:
            assert entered.wait(10)
            # The detail has answered membership; a listing now enumerates without the id.
            assert list(children(client, "Batch")) == ["Batch/Disk1", "Batch/Disk2"]
        finally:
            release.set()
    assert response[0].status_code == 404
    assert key not in store.entries
    assert store.inflight == {}


def test_store_detail_enumerated_before_folder_appeared_keeps_newer_inspection(
    client, site, app, monkeypatch
):
    root = batch(site)
    store = app.state.incoming.settle
    key = site.source.parent, "Batch/late"
    entered, release = threading.Event(), threading.Event()
    real = incoming._enumerate
    first = []

    def held(config, parent=()):
        names = real(config, parent)
        if parent == ("Batch",) and not first:
            first.append(names)
            entered.set()
            assert release.wait(12)
        return names

    monkeypatch.setattr(incoming, "_enumerate", held)
    with call_thread(lambda: client.get(nested(key[1]))) as response:
        try:
            assert entered.wait(10)
            (root / "late").mkdir()
            (root / "late" / "f").write_bytes(b"arrived")
            row = client.get(nested(key[1])).json()["folder"]
            assert row["state"] == "ready"
            published = store.entries[key]
        finally:
            release.set()
    assert response[0].status_code == 404
    assert "late" not in first[0]
    assert store.entries[key] == published
    assert published.revision == row["revision"]
    assert store.inflight == {}


def test_store_adoption_refusal_keeps_inspection_published_meanwhile(
    client, site, app, monkeypatch
):
    batch(site)
    store = app.state.incoming.settle
    key = site.source.parent, "Batch/Disk1"
    revision = checked_children(client, "Batch")[key[1]]["revision"]
    entered, release = threading.Event(), threading.Event()

    def refuse(*args, **kwargs):
        entered.set()
        assert release.wait(12)
        raise adopt.AdoptionRefused("injected refusal", code="folder_contents")

    monkeypatch.setattr(adopt, "adopt_intake", refuse)
    with call_thread(lambda: post(client, nested_body(key[1], revision))) as response:
        try:
            assert entered.wait(10)
            assert queue_result(client.get(nested(key[1])))["folder"]["state"] == "ready"
            published = store.entries[key]
        finally:
            release.set()
    assert_failed(response[0], "folder_contents")
    assert published.revision == revision
    assert store.entries[key] == published
    assert store.inflight == {}
    assert_free(app)


def test_store_scopes_absence_and_vanishing_to_the_subtree():
    store = incoming._SettleStore()
    root = Path("/incoming")
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    ids = ["Batch", "Batch/Disk1", "Batch/Disk1/day1", "Batch/Disk2", "Batchelor", "Other/Disk1"]
    for name in ids:
        with store.observation(root, name) as number:
            store.inspected(root, name, number, "revision", now, 300)
    settled = dict(store.entries)

    def tombstones():
        return {key[1] for key, entry in store.entries.items() if entry.revision is None}

    # A listing speaks only for the folders directly inside the parent it listed.
    store.absent(root, {"Batch", "Batchelor", "Other"}, store.reserve_listing())
    store.absent(root, {"Disk1", "Disk2"}, store.reserve_listing(), "Batch")
    store.absent(root, {"day1"}, store.reserve_listing(), "Batch/Disk1")
    assert store.entries == settled
    # A refusal about the folder itself covers its id only.
    with store.observation(root, "Batch") as number:
        store.refused(root, "Batch", number, "folder_contents", known=True)
    assert tombstones() == {"Batch"}
    # A folder absent from its parent's listing has vanished, with all beneath it.
    store.absent(root, {"Disk2"}, store.reserve_listing(), "Batch")
    assert tombstones() == {"Batch", "Batch/Disk1", "Batch/Disk1/day1"}
    # So has one that was adopted or found missing, whether or not it was itself known.
    store.refused(root, "Other", store.reserve_listing(), "folder_missing", known=False)
    assert tombstones() == {"Batch", "Batch/Disk1", "Batch/Disk1/day1", "Other/Disk1"}
    assert (root, "Other") not in store.entries
    assert store.entries[(root, "Batch/Disk2")] == settled[(root, "Batch/Disk2")]
    assert store.entries[(root, "Batchelor")] == settled[(root, "Batchelor")]
    # An older number never replaces a newer observation.
    with store.observation(root, "Batch/Disk2") as number:
        store.inspected(root, "Batch/Disk2", number, "newer", now, 300)
    store.absent(root, set(), 1, "Batch")
    store.refused(root, "Batch", 1, "folder_missing", known=True)
    assert store.entries[(root, "Batch/Disk2")].revision == "newer"
    assert store.inflight == {}


# CLA-2D-S1: the listing leaves out the per-file open probe; the detail and a Receive keep it.


def spy_opens(monkeypatch, site, deny=None):
    """Record every `os.open` inside the incoming folder; `deny` cannot be opened."""
    real = os.open
    opened = []

    def spy(path, *args, **kwargs):
        if site.source.parent in Path(path).parents:
            opened.append(Path(path))
            if Path(path) == deny:
                raise PermissionError(errno.EACCES, "private open denial", str(path))
        return real(path, *args, **kwargs)

    monkeypatch.setattr(adopt.os, "open", spy)
    return opened


def test_listing_opens_no_file_and_detail_still_does(client, site, monkeypatch):
    root = batch(site)
    opened = spy_opens(monkeypatch, site)
    assert all(row["state"] == "unchecked" for row in children(client).values())
    assert all(row["state"] == "unchecked" for row in children(client, "Batch").values())
    assert opened == []
    top = checked_children(client)
    inside = checked_children(client, "Batch")
    assert opened == []
    assert set(top) == {"Batch", site.source.name}
    assert (top["Batch"]["state"], top["Batch"]["file_count"], top["Batch"]["size_bytes"]) == (
        "ready",
        3,
        19,
    )
    assert [row["state"] for row in inside.values()] == ["ready", "ready"]
    # The detail of the same folder probes its file and reports the same row.
    found = client.get(nested("Batch/Disk1")).json()
    assert opened == [root / "Disk1" / "day1" / "a"]
    checked_at = found["folder"].pop("checked_at")
    enriched_at = inside["Batch/Disk1"].pop("checked_at")
    assert dt.datetime.fromisoformat(checked_at) >= dt.datetime.fromisoformat(enriched_at)
    assert found["folder"] == inside["Batch/Disk1"]
    opened.clear()
    received = post(client, nested_body("Batch/Disk1", found["folder"]["revision"]))
    assert received.status_code == 202
    assert received.json()["items"][0]["disposition"] == "queued"
    assert queue_result(received)["state"] == "done"
    assert root / "Disk1" / "day1" / "a" in opened


def test_unopenable_file_listing_ready_detail_and_receive_refuse(client, site, app, monkeypatch):
    root = batch(site)
    advance = pin_clock(monkeypatch)
    spy_opens(monkeypatch, site, deny=root / "Disk1" / "day1" / "a")
    assert children(client)["Batch"]["state"] == "unchecked"
    checked_children(client)
    checked_children(client, "Batch")
    advance(300)
    assert checked_children(client)["Batch"]["state"] == "ready"
    listed = checked_children(client, "Batch")["Batch/Disk1"]
    assert listed["state"] == "ready"
    found = client.get(nested("Batch/Disk1"))
    assert found.status_code == 200
    assert_refused(queue_result(found)["folder"], "folder_contents")
    assert queue_result(found)["folder"]["refusal"]["problems"] == ["day1/a"]
    assert "private open denial" not in found.text
    # Accepted: that refusal resets the folder's settle age for the listing.
    again = checked_children(client, "Batch")["Batch/Disk1"]
    assert (again["state"], again["revision"]) == ("still_being_written", listed["revision"])
    advance(300)
    assert checked_children(client, "Batch")["Batch/Disk1"]["state"] == "ready"
    real_adopt = adopt.adopt_intake
    calls = []

    def receive(*args, **kwargs):
        calls.append(kwargs)
        return real_adopt(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", receive)
    before = _tree(site.share)
    response = post(client, nested_body("Batch/Disk1", listed["revision"]))
    assert queue_result(response) == short_refusal(
        "folder_contents",
        "Batch/Disk1",
        problems=("day1/a",),
        problem_reasons=("the archive could not open it for reading",),
    )
    assert calls == []
    assert _tree(site.share) == before
    assert sorted(os.listdir(site.landing)) == []
    assert records(site) == []
    assert_free(app)


def test_a12_post_retries_exposure_without_power_loss_warning(client, site, app, monkeypatch):
    """A transient exposure refusal stays in one Receive and records an adopted result."""
    body = receive_body(client, site)
    real = adopt._rename
    exposure_calls = []

    def rename(source, destination):
        if source.parent == site.landing:
            exposure_calls.append((source, destination))
            if len(exposure_calls) == 1:
                raise OSError(errno.EIO, "transient exposure refusal", str(source))
        real(source, destination)

    monkeypatch.setattr(adopt, "_rename", rename)
    response = queue_result(post(client, body))
    assert response["state"] == "done"
    assert response["code"] == "done"
    assert response["line"] == "Received"
    assert records(site) == []
    assert client.get(POST + "/queue").json()["recent"] == [response]
    assert_free(app)
    assert len(exposure_calls) == 2


def test_w6_post_failure_logs_hidden_folder(client, site, app, monkeypatch, caplog):
    """Receive journals and removes owned partial metadata, with a fixed failure response."""
    body = receive_body(client, site)
    real_open = Path.open
    wrapper = None

    def opened(path, mode="r", *args, **kwargs):
        nonlocal wrapper
        if mode == "xb" and path.name == "manifest-sha256.txt":
            wrapper = path.parent
            raise OSError(errno.EIO, "injected")
        return real_open(path, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", opened)
    response = post(client, body)
    assert wrapper is not None
    assert not wrapper.exists()
    assert list(site.landing.iterdir()) == []
    assert "adoption wrapper cleanup" in caplog.text
    assert str(wrapper) in caplog.text
    assert response.status_code == 202
    assert_failed(response)
    assert str(site.base) not in response.text
    (record,) = [
        record for record in caplog.records if record.getMessage() == "Incoming adoption failed"
    ]
    assert record.exc_info is not None
    error = record.exc_info[1]
    assert isinstance(error, adopt.AdoptionFailed)
    assert "left in place" not in str(error)
    assert intakes(site) == []
    assert records(site) == []
    assert_free(app)


def test_u11_list_refusal_logs_one_info_line(client, site, caplog):
    """The Receive list treats a folder-content refusal as an ordinary answer."""
    (site.source / "data").mkdir()
    caplog.set_level(logging.INFO, logger="sutradhara.api.routes_incoming")
    response = client.get(detail(site.source.name), params={"purpose": "listing"})
    assert response.status_code == 200
    row = response.json()["folder"]
    assert_refused(row, "folder_contents")
    records = [record for record in caplog.records if record.name == incoming.LOG.name]
    assert not any(record.levelno >= logging.ERROR for record in records)
    (record,) = [record for record in records if record.levelno == logging.INFO]
    assert "folder_contents" in record.getMessage()
    assert record.exc_info is None
    assert "\n" not in record.getMessage()


def test_u11_post_refusal_logs_one_info_line(client, site, monkeypatch, caplog):
    """Receive keeps a refusal's code and multiline detail in one INFO record."""
    body = receive_body(client, site)

    def refuse(*args, **kwargs):
        raise adopt.AdoptionRefused("first line\nsecond line", code="name_taken")

    monkeypatch.setattr(adopt, "adopt_intake", refuse)
    caplog.set_level(logging.INFO, logger="sutradhara.api.routes_incoming")
    caplog.clear()
    response = post(client, body)
    assert response.status_code == 202
    assert queue_result(response)["state"] == "failed"
    assert queue_result(response)["code"] == "name_taken"
    records = [record for record in caplog.records if record.name == incoming.LOG.name]
    assert not any(record.levelno >= logging.ERROR for record in records)
    (record,) = [record for record in records if record.levelno == logging.INFO]
    assert all(text in record.getMessage() for text in ("name_taken", "first line", "second line"))
    assert record.exc_info is None
    assert "\n" not in record.getMessage()


@pytest.mark.parametrize("endpoint", ["list", "post"])
@pytest.mark.parametrize("kind", ["cause", "configuration", "adoption_residue"])
def test_u11_fault_refusal_keeps_traceback(client, site, monkeypatch, caplog, endpoint, kind):
    """A refusal backed by a fault, configuration or residue keeps its traceback."""
    body = receive_body(client, site) if endpoint == "post" else None
    code = "folder_contents" if kind == "cause" else kind

    def refuse(*args, **kwargs):
        if kind == "cause":
            try:
                raise OSError(errno.EIO, "injected")
            except OSError as exc:
                raise adopt.AdoptionRefused("injected refusal", code=code) from exc
        raise adopt.AdoptionRefused("injected refusal", code=code)

    monkeypatch.setattr(adopt, "inspect_folder" if endpoint == "list" else "adopt_intake", refuse)
    caplog.set_level(logging.INFO, logger="sutradhara.api.routes_incoming")
    caplog.clear()
    response = (
        client.get(detail(site.source.name), params={"purpose": "listing"})
        if endpoint == "list"
        else post(client, body)
    )
    assert response.status_code == (200 if endpoint == "list" else 202)
    if endpoint == "list":
        row = queue_result(response)["folder"]
        assert_refused(row, code)
    else:
        assert queue_result(response)["state"] == "failed"
        assert queue_result(response)["code"] == code
    records = [record for record in caplog.records if record.name == incoming.LOG.name]
    (record,) = records
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], adopt.AdoptionRefused)


def test_u11_inspection_fault_keeps_traceback(client, site, monkeypatch, caplog):
    """An unexpected inspection exception remains an ERROR with a traceback."""

    def fail(*args, **kwargs):
        raise RuntimeError("injected")

    monkeypatch.setattr(adopt, "inspect_folder", fail)
    caplog.set_level(logging.INFO, logger="sutradhara.api.routes_incoming")
    response = client.get(detail(site.source.name), params={"purpose": "listing"})
    assert response.status_code == 200
    row = response.json()["folder"]
    assert_refused(row, "refused")
    (record,) = [record for record in caplog.records if record.name == incoming.LOG.name]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], RuntimeError)


# INCOMING-WARM: production-loop samples, controlled only after publication or at waits.


@pytest.fixture
def watch_site(site, monkeypatch):
    """Keep the incoming test tree free of the fixture's protected landing directory."""
    site.landing = site.landing.rename(site.share / site.landing.name)
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(site.landing))
    return site


def _iw_thread():
    return threading.current_thread().name == "sutra-incoming-watch"


@contextmanager
def _iw_loop(monkeypatch, app, *, depth=2, pause=0, interval=60, wait=None):
    """Hold each real pass after its record; tests explicitly release the next pass."""
    driver = SimpleNamespace(passes=Queue(), releases=Queue(), waits=[], errors=[])

    def controlled(stop, seconds):
        driver.waits.append(seconds)
        try:
            if wait is not None:
                answer = wait(stop, seconds)
                if answer is not None:
                    return answer
            if seconds == interval:
                driver.passes.put(len(driver.waits))
                driver.releases.get(timeout=15)
            return stop.is_set()
        except BaseException as exc:
            driver.errors.append(exc)
            raise

    monkeypatch.setattr(incoming, "_watch_wait", controlled)
    driver.stop, driver.thread = incoming.start_incoming_watch_loop(
        app, incoming._WatchSettings(depth, pause, interval)
    )
    try:
        yield driver
    finally:
        driver.stop.set()
        driver.releases.put(None)
        driver.thread.join(10)
        assert not driver.thread.is_alive()
        assert not driver.errors, driver.errors


def _iw_pass(driver):
    """A positive witness: the pass has published all samples and logged its outcome."""
    return driver.passes.get(timeout=10)


def _iw_records(caplog, prefix="Incoming watch pass:"):
    return [
        record
        for record in caplog.records
        if record.name == incoming.LOG.name and record.getMessage().startswith(prefix)
    ]


def _iw_publications(monkeypatch, app):
    store = app.state.incoming.settle
    original = store.inspected
    publications = []

    def inspected(root, name, number, revision, now, seconds):
        ready = original(root, name, number, revision, now, seconds)
        publications.append(("watch" if _iw_thread() else "request", name, revision, now, ready))
        return ready

    monkeypatch.setattr(store, "inspected", inspected)
    return publications


def _iw_policy(site, team):
    with Session(site.engine) as session, session.begin():
        session.get(ArtifactClassPolicyRecord, "original").handover_team_root = str(team)


def _iw_levels(monkeypatch, *, trace=None):
    levels = []
    original = incoming._sample_level

    def sample(config, store, above, *args, **kwargs):
        if _iw_thread():
            levels.append(above)
            if trace is not None:
                trace.append(("sample", above))
        return original(config, store, above, *args, **kwargs)

    monkeypatch.setattr(incoming, "_sample_level", sample)
    return levels


def _iw_preflights(monkeypatch, *, trace=None):
    calls = [] if trace is None else trace
    configure, dates = incoming._configuration, incoming._check_handover_date_settings

    def configuration(engine, *, log=True):
        if _iw_thread():
            assert log is False
            calls.append("configuration")
        return configure(engine, log=log)

    def date_settings(*, log=True):
        if _iw_thread():
            assert log is False
            calls.append("date")
        return dates(log=log)

    monkeypatch.setattr(incoming, "_configuration", configuration)
    monkeypatch.setattr(incoming, "_check_handover_date_settings", date_settings)
    return calls


def test_fr1_watcher_inspects_after_receive_starts(watch_site, app, monkeypatch, caplog):
    """A receive starting after the watcher's idle check must not poison its sample."""
    site = watch_site
    state = app.state.incoming
    original = incoming._resolve
    results = []
    publications = _iw_publications(monkeypatch, app)
    wrapper = site.landing / ".adopt-X"

    def receive_starts(config, child, *args, **kwargs):
        assert _iw_thread()
        with state.state_lock:
            assert state.current is None
            state.current = {"intake_id": "X"}
        wrapper.mkdir()
        (wrapper / "foreign").write_bytes(b"held")
        try:
            result = original(config, child, *args, **kwargs)
            results.append(result)
            return result
        finally:
            (wrapper / "foreign").unlink()
            wrapper.rmdir()
            with state.state_lock:
                state.current = None

    monkeypatch.setattr(incoming, "_resolve", receive_starts)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
    assert len(results) == 1
    assert results[0].ready
    assert results[0].code is None
    assert [(owner, name) for owner, name, *_ in publications] == [("watch", site.source.name)]
    assert not any(record.exc_info for record in caplog.records)


def test_iw_t1_first_console_listing_is_warm(watch_site, app, client, monkeypatch, caplog):
    """T1: the watcher seeds depth two; enrichment still inventories and Receive still adopts."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    root = site.source.parent
    dated = root / "Date"
    dated.mkdir()
    delivery = site.source.rename(dated / "Delivery")
    sibling = root / "Sibling"
    sibling.mkdir()
    (sibling / "clip.mov").write_bytes(b"finished sibling")
    cold_root = site.share / "cold-incoming"
    shutil.copytree(root, cold_root)
    cold_app = create_app(site.engine, ensure_schema=False)
    real_inventory = adopt._inventory
    inventories = []

    def inventory(source, *args, **kwargs):
        inventories.append(Path(source))
        return real_inventory(source, *args, **kwargs)

    monkeypatch.setattr(adopt, "_inventory", inventory)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        (record,) = _iw_records(caplog)
        assert "end=complete" in record.getMessage()
        print("T1 pass record: " + record.getMessage())
        advance(60)
        assert inventories.count(sibling) == 1
        assert inventories.count(delivery) == 1
        inventories.clear()
        assert children(client)["Sibling"]["state"] == "unchecked"
        assert inventories == []
        top = checked_children(client)
        assert inventories.count(sibling) == 1
        assert top["Sibling"]["state"] == "ready"
        assert top["Sibling"]["eligible"] is True
        inventories.clear()
        assert children(client, "Date")["Date/Delivery"]["state"] == "unchecked"
        assert inventories == []
        inside = checked_children(client, "Date")
        assert inventories.count(delivery) == 1
        selected = inside["Date/Delivery"]
        assert selected["state"] == "ready"
        assert selected["eligible"] is True
        assert (
            queue_result(post(client, nested_body(selected["id"], selected["revision"])))["state"]
            == "done"
        )
        assert not delivery.exists()
    monkeypatch.setenv("SUTRA_INCOMING_ROOT", str(cold_root))
    with TestClient(cold_app, headers=auth_headers("viewer")) as cold:
        cold_top = checked_children(cold)
        cold_inside = checked_children(cold, "Date")
    assert cold_top["Sibling"]["state"] == "still_being_written"
    assert cold_inside["Date/Delivery"]["state"] == "still_being_written"
    assert cold_top["Sibling"]["eligible"] is False
    assert cold_inside["Date/Delivery"]["eligible"] is False


def test_iw_t2_growing_copy_never_borrows_an_old_clock(watch_site, app, client, monkeypatch):
    """T2: all five samples are timed; both POSTs take their own fresh revision."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    publications = _iw_publications(monkeypatch, app)
    calls = []
    monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
    payload = site.source / "clip.mov"
    payload.write_bytes(b"copy at t")
    advance(1)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        first = app.state.incoming.settle.entries[site.source.parent, site.source.name]
        advance(29)
        payload.write_bytes(b"copy grew at t+30")
        advance(31)
        driver.releases.put(None)
        _iw_pass(driver)
        second = app.state.incoming.settle.entries[site.source.parent, site.source.name]
        assert second.revision != first.revision
        assert (second.first_seen - first.first_seen).total_seconds() == 60
        advance(1)
        row = checked_children(client)[site.source.name]
        assert row["state"] == "still_being_written"
        first_body = nested_body(site.source.name, second.revision)
        first_post = queue_result(post(client, first_body))
        assert first_post["code"] == "still_being_written"
        advance(33)
        second_body = nested_body(site.source.name, second.revision)
        assert "idempotency_key" not in second_body
        assert queue_result(post(client, second_body))["code"] == "still_being_written"
        assert calls == []
        assert [(actor, name) for actor, name, *_ in publications] == [
            ("watch", site.source.name),
            ("watch", site.source.name),
            ("request", site.source.name),
            ("request", site.source.name),
            ("request", site.source.name),
        ]
        origin = first.first_seen - dt.timedelta(seconds=1)
        assert [(stamp - origin).total_seconds() for _, _, _, stamp, _ in publications] == [
            1,
            61,
            62,
            62,
            95,
        ]
        for left in publications:
            for right in publications:
                if left[2] == right[2]:
                    assert abs((left[3] - right[3]).total_seconds()) < 60
        assert all(not ready for *_, ready in publications)


@pytest.mark.parametrize(
    ("arm", "code"),
    [("old", "folder_changed"), ("new", "still_being_written"), ("denied", "folder_contents")],
)
def test_iw_t2_post_first_after_change(watch_site, app, client, monkeypatch, arm, code):
    """The first request after a change is the POST, even when the watcher had made it ready."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    publications = _iw_publications(monkeypatch, app)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        advance(60)
        driver.releases.put(None)
        _iw_pass(driver)
        assert publications[-1][-1] is True
        old_revision = publications[-1][2]
        (site.source / "clip.mov").write_bytes(b"changed after ready")
        # Compute the selected new revision without taking a route/store observation.
        new_revision = adopt.inspect_folder(
            site.source, label=site.source.name, **site.kwargs()
        ).revision
        if arm == "denied":
            spy_opens(monkeypatch, site, deny=site.source / "clip.mov")
        calls = []
        monkeypatch.setattr(adopt, "adopt_intake", lambda *a, **k: calls.append(k))
        before = len(publications)
        result = queue_result(
            post(
                client,
                nested_body(site.source.name, old_revision if arm == "old" else new_revision),
            )
        )
        assert result["code"] == code
        assert calls == []
        assert len(publications) == before + (arm != "denied")
        entry = app.state.incoming.settle.entries[site.source.parent, site.source.name]
        assert entry.revision == (None if arm == "denied" else new_revision)


def test_iw_t3_receive_interrupts_after_pacing(watch_site, app, client, monkeypatch, caplog):
    """T3(i), T4(f): a Receive wins inside pacing; retry follows disposal in this pass."""
    site = watch_site
    pin_clock(monkeypatch, settle=0)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    site.source = site.source.rename(site.source.parent / "Z-receive")
    survivor = site.source.parent / "A-survivor"
    survivor.mkdir()
    (survivor / "f").write_bytes(b"survives")
    body = receive_body(client, site)
    entered, release = threading.Event(), threading.Event()
    real_adopt = adopt.adopt_intake
    state = app.state.incoming
    trace, resolutions, during_receive, enumerations, level_engines = [], [], [], [], []
    received = []
    real_sample, real_engine, real_resolve, real_enumerate = (
        incoming._sample_level,
        incoming.make_read_only_engine,
        incoming._resolve,
        incoming._enumerate,
    )
    sampling = [False]
    attempts = []

    def adoption(*args, **kwargs):
        entered.set()
        assert release.wait(12)
        return real_adopt(*args, **kwargs)

    def sample(config, store, above, *args, **kwargs):
        sampling[0] = _iw_thread()
        if sampling[0]:
            attempts.append(("sample", above))
        try:
            return real_sample(config, store, above, *args, **kwargs)
        finally:
            sampling[0] = False

    def engine(url):
        built = real_engine(url)
        if _iw_thread() and sampling[0]:
            level_engines.append(built)
            original = built.dispose

            def dispose():
                original()
                trace.append(("dispose", built))

            monkeypatch.setattr(built, "dispose", dispose)
        return built

    def resolve(config, segments, *args, **kwargs):
        if _iw_thread():
            resolutions.append(segments)
            with state.state_lock:
                if state.current is not None:
                    during_receive.append(segments)
        return real_resolve(config, segments, *args, **kwargs)

    def enumerate_level(config, parent=()):
        if _iw_thread():
            enumerations.append(parent)
        return real_enumerate(config, parent)

    monkeypatch.setattr(adopt, "adopt_intake", adoption)
    monkeypatch.setattr(incoming, "_sample_level", sample)
    monkeypatch.setattr(incoming, "make_read_only_engine", engine)
    monkeypatch.setattr(incoming, "_resolve", resolve)
    monkeypatch.setattr(incoming, "_enumerate", enumerate_level)
    _iw_preflights(monkeypatch, trace=attempts)
    started_receive = [False]
    slot_witness = []
    with ExitStack() as requests:

        def wait(stop, seconds):
            trace.append(("wait", seconds))
            if seconds == 7 and not started_receive[0]:
                started_receive[0] = True
                assert resolutions == [(survivor.name,)]
                received.append(requests.enter_context(call_thread(lambda: post(client, body))))
                assert entered.wait(10)
                with state.state_lock:
                    assert state.current is not None
                return False
            if seconds == 1:
                slot_witness.append(True)
                assert level_engines
                assert trace[-2] == ("dispose", level_engines[0])
                with state.state_lock:
                    assert state.current is not None
                assert during_receive == [], (
                    "watcher resolved a child while the POST owned the slot"
                )
                release.set()
                requests.close()
                assert_free(app)
                return False
            return None

        try:
            with _iw_loop(monkeypatch, app, depth=1, pause=7, wait=wait) as driver:
                _iw_pass(driver)
                assert during_receive == [], (
                    "watcher resolved a child while the POST owned the slot"
                )
                assert slot_witness == [True]
                assert queue_result(received[0][0])["state"] == "done"
                assert enumerations == [(), ()]
                assert resolutions == [(survivor.name,), (survivor.name,)]
                assert driver.waits == [7, 1, 60]
                assert len(level_engines) == 2
                assert attempts == [
                    "configuration",
                    "date",
                    ("sample", ()),
                    "configuration",
                    "date",
                    ("sample", ()),
                ]
                assert state.settle.entries[site.source.parent, site.source.name].revision is None
                (record,) = _iw_records(caplog)
                assert "end=complete" in record.getMessage()
                assert "receive_restarts=1" in record.getMessage()
        finally:
            release.set()


def test_iw_t3_zero_pause_still_waits_each_busy_poll(watch_site, app, monkeypatch):
    """T3(ii): a zero pacing setting cannot spin on an occupied Receive slot."""
    pin_clock(monkeypatch, settle=60)
    state = app.state.incoming
    with state.state_lock:
        state.current = {"test": "occupied"}
    actual_lock = state.state_lock
    busy_polls = []

    class ObservedLock:
        def __enter__(self):
            actual_lock.acquire()
            if _iw_thread():
                busy_polls.append(state.current is not None)

        def __exit__(self, *args):
            actual_lock.release()

    monkeypatch.setattr(state, "state_lock", ObservedLock())
    polls = []
    preflights = _iw_preflights(monkeypatch)

    def wait(stop, seconds):
        if seconds == 1:
            assert preflights == []
            with actual_lock:
                assert state.current is not None
                polls.append(True)
                if len(polls) == 3:
                    state.current = None
            return False
        return None

    try:
        with _iw_loop(monkeypatch, app, depth=1, pause=0, wait=wait) as driver:
            _iw_pass(driver)
            assert len(polls) == 3
            assert driver.waits == [1, 1, 1, 60]
            assert busy_polls.count(True) == driver.waits.count(1)
            assert busy_polls == [True, True, True, False, False, False]
            assert preflights == ["configuration", "date"]
            assert (watch_site.source.parent, watch_site.source.name) in state.settle.entries
    finally:
        with state.state_lock:
            state.current = None


@pytest.mark.parametrize(("kind", "seconds"), [("slot", 1), ("pacing", 7), ("interval", 60)])
def test_iw_t3_stop_alone_releases_wait(watch_site, app, monkeypatch, caplog, kind, seconds):
    """T3(iii): witness wait entry, then release it only through the loop's stop event."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    another = site.source.parent / "Another"
    another.mkdir()
    (another / "f").write_bytes(b"another")
    state = app.state.incoming
    if kind == "slot":
        with state.state_lock:
            state.current = {"test": "occupied"}
    entered = threading.Event()
    levels = _iw_levels(monkeypatch)
    publications = _iw_publications(monkeypatch, app)
    returned = []
    real_wait = incoming._watch_wait

    def wait(stop, duration):
        if duration == seconds:
            entered.set()
            returned.append(real_wait(stop, duration))
            return returned[-1]
        return False

    try:
        with _iw_loop(monkeypatch, app, depth=1, pause=7, wait=wait) as driver:
            assert entered.wait(10)
            snapshot = list(levels), list(publications), list(driver.waits)
            driver.stop.set()
            driver.thread.join(5)
            assert not driver.thread.is_alive()
            assert returned == [True]
            assert (levels, publications, driver.waits) == snapshot
            records = _iw_records(caplog)
            assert len(records) == 1
            assert ("end=complete" if kind == "interval" else "end=stop") in records[0].getMessage()
    finally:
        with state.state_lock:
            state.current = None


def _iw_tree(site, *, nested_b=True):
    """Two sorted parents; A's grandchild witnesses breadth-first traversal."""
    root = site.source.parent
    shutil.rmtree(site.source)
    (root / "A" / "A1").mkdir(parents=True)
    (root / "A" / "A1" / "f").write_bytes(b"first delivery")
    target = root / "B" / "B1" if nested_b else root / "B"
    target.mkdir(parents=True)
    (target / "f").write_bytes(b"later delivery")
    return root


def test_iw_t4a_queued_link_is_refused_before_scanning(watch_site, app, monkeypatch, caplog):
    """A queued id is re-located; replacing it with a link cannot enter its target."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    root = _iw_tree(site)
    publications = _iw_publications(monkeypatch, app)
    real_sample, real_scan, real_locate = incoming._sample_level, os.scandir, incoming._locate
    moved, scans, located = [], [], []

    def sample(config, store, above, *args, **kwargs):
        outcome = real_sample(config, store, above, *args, **kwargs)
        if above == () and not moved:
            target = (root / "A").rename(site.share / "outside")
            (root / "A").symlink_to(target, target_is_directory=True)
            moved.append(target)
        return outcome

    def scan(path):
        if moved:
            scans.append(Path(path))
        return real_scan(path)

    def locate(config, above, *args):
        result = real_locate(config, above, *args)
        located.append((above, result))
        return result

    monkeypatch.setattr(incoming, "_sample_level", sample)
    monkeypatch.setattr(incoming.os, "scandir", scan)
    monkeypatch.setattr(incoming, "_locate", locate)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        assert moved
        assert located[0][0] == ("A",)
        assert located[0][1].code == "not_a_folder"
        assert located[0][1].hidden is True
        assert not any(
            path == root / "A"
            or (root / "A") in path.parents
            or path == moved[0]
            or moved[0] in path.parents
            for path in scans
        )
        assert any(actor == "watch" and name == "B/B1" for actor, name, *_ in publications)
        assert "end=complete" in _iw_records(caplog)[0].getMessage()


def test_iw_t4b1_configuration_change_ends_pass(watch_site, app, monkeypatch, caplog):
    """Red proof 1: a queued ordinary level is protected before its own config read."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    root = _iw_tree(site)
    real_sample, real_config, real_scan = (
        incoming._sample_level,
        incoming._configuration,
        os.scandir,
    )
    moved, reads, scans = [], [], []

    def sample(config, store, above, *args, **kwargs):
        outcome = real_sample(config, store, above, *args, **kwargs)
        if above == ():
            _iw_policy(site, root / "A")
            moved.append(True)
        return outcome

    def configure(engine, *, log=True):
        config = real_config(engine, log=log)
        reads.append((bool(moved), config.team))
        return config

    def scan(path):
        if moved:
            scans.append(Path(path))
        return real_scan(path)

    monkeypatch.setattr(incoming, "_sample_level", sample)
    monkeypatch.setattr(incoming, "_configuration", configure)
    monkeypatch.setattr(incoming.os, "scandir", scan)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        assert reads == [(False, site.team), (True, root / "A")], (
            "configuration must be read anew for the queued level"
        )
        assert scans == [], "no level may be scanned after the observed configuration change"
        (record,) = _iw_records(caplog)
        assert "end=configuration_change" in record.getMessage()
        assert len(_iw_records(caplog, "Incoming watch configuration_change")) == 1


def test_iw_t4b2_protected_result_is_never_queued(watch_site, app, monkeypatch, caplog):
    """Red proof 2: inspection refuses after preflight; restoring policy must not queue it."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    root = _iw_tree(site)
    publications = _iw_publications(monkeypatch, app)
    inspect, resolve, sample, locate = (
        adopt.inspect_folder,
        incoming._resolve,
        incoming._sample_level,
        incoming._locate,
    )
    refusals, located, restored = [], [], []

    def inspect_changed(path, **kwargs):
        if _iw_thread() and Path(path) == root / "A":
            _iw_policy(site, root / "A")
        return inspect(path, **kwargs)

    def resolve_child(config, child, *args, **kwargs):
        result = resolve(config, child, *args, **kwargs)
        if _iw_thread() and child == ("A",):
            refusals.append(result)
        return result

    def sample_level(config, store, above, *args, **kwargs):
        outcome = sample(config, store, above, *args, **kwargs)
        if above == ():
            _iw_policy(site, site.team)
            restored.append(True)
        return outcome

    def locate_level(config, above, *args):
        located.append(above)
        return locate(config, above, *args)

    monkeypatch.setattr(adopt, "inspect_folder", inspect_changed)
    monkeypatch.setattr(incoming, "_resolve", resolve_child)
    monkeypatch.setattr(incoming, "_sample_level", sample_level)
    monkeypatch.setattr(incoming, "_locate", locate_level)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        assert restored == [True]
        (refusal,) = refusals
        assert refusal.code == "protected_area"
        assert refusal.hidden is False
        assert ("A",) not in located, (
            "_locate must never be attempted for a child refused protected_area"
        )
        assert ("B",) in located
        assert any(actor == "watch" and name == "B/B1" for actor, name, *_ in publications)
        assert "end=complete" in _iw_records(caplog)[0].getMessage()


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (HTTPException(409, {"error": "injected"}), "http_409_injected"),
        (RuntimeError("injected level failure"), "exception_RuntimeError"),
    ],
)
def test_iw_t4c_level_exception_keeps_later_sibling(
    watch_site, app, monkeypatch, caplog, error, code
):
    """Red proof 3: exceptions escape sampling but a later sibling's child is published."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    _iw_tree(site)
    publications = _iw_publications(monkeypatch, app)
    original = incoming._sample_level
    raised = []

    def sample(config, store, above, *args, **kwargs):
        if above == ("A",):
            raised.append(len(publications))
            raise error
        return original(config, store, above, *args, **kwargs)

    monkeypatch.setattr(incoming, "_sample_level", sample)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        assert len(raised) == 1
        assert any(
            actor == "watch" and name == "B/B1" for actor, name, *_ in publications[raised[0] :]
        ), "later sibling child must be published before the inter-pass wait"
        warnings = _iw_records(caplog, "Incoming watch level")
        assert len(warnings) == 1
        assert warnings[0].levelno == logging.WARNING
        assert code in warnings[0].getMessage()
        assert bool(warnings[0].exc_info) is isinstance(error, RuntimeError)
        assert _iw_records(caplog, "Incoming watch pass_failure") == []
        assert "end=complete" in _iw_records(caplog)[0].getMessage()


def test_iw_t4c_later_configuration_failure_ends_pass(watch_site, app, monkeypatch, caplog):
    """Preflight failures end the pass, and a failed configuration skips the date check."""
    site = watch_site
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    _iw_tree(site)
    publications = _iw_publications(monkeypatch, app)
    config, date = incoming._configuration, incoming._check_handover_date_settings
    calls = []

    def configure(engine, *, log=True):
        assert log is False
        calls.append("configuration")
        if calls.count("configuration") == 2:
            raise HTTPException(
                503, {"error": "incoming_not_configured", "detail": "Check SUTRA_INCOMING_ROOT."}
            )
        return config(engine, log=log)

    def dates(*, log=True):
        assert log is False
        calls.append("date")
        return date(log=log)

    monkeypatch.setattr(incoming, "_configuration", configure)
    monkeypatch.setattr(incoming, "_check_handover_date_settings", dates)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        assert calls == ["configuration", "date", "configuration"]
        assert [name for _, name, *_ in publications] == ["A", "B"]
        assert "end=configuration_failure" in _iw_records(caplog)[0].getMessage()
        assert len(_iw_records(caplog, "Incoming watch configuration_failure")) == 1
        assert not _iw_records(caplog, "Incoming watch level")


@pytest.mark.parametrize("seam", ["_configuration", "_check_handover_date_settings"])
def test_iw_t4c_unexpected_preflight_failure_recovers(watch_site, app, monkeypatch, caplog, seam):
    """The outer pass handler alone logs unexpected preflight failures, then retries."""
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    publications = _iw_publications(monkeypatch, app)
    original = getattr(incoming, seam)
    calls = []

    def fail_once(*args, **kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            raise RuntimeError("unexpected preflight failure")
        return original(*args, **kwargs)

    monkeypatch.setattr(incoming, seam, fail_once)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        assert publications == []
        assert "end=pass_failure" in _iw_records(caplog)[0].getMessage()
        (warning,) = _iw_records(caplog, "Incoming watch pass_failure")
        assert warning.levelno == logging.WARNING
        assert warning.exc_info
        assert not _iw_records(caplog, "Incoming watch level")
        driver.releases.put(None)
        _iw_pass(driver)
        assert any(actor == "watch" for actor, *_ in publications)
        assert "end=complete" in _iw_records(caplog)[-1].getMessage()
        assert calls == [{"log": False}, {"log": False}]


def test_iw_t4d_failure_suppression_resets_after_recovery(watch_site, app, monkeypatch, caplog):
    """Identical failed levels log once until that level completes successfully."""
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    _iw_tree(watch_site)
    original = incoming._sample_level
    failing = [True]

    def sample(config, store, above, *args, **kwargs):
        if above == ("A",) and failing[0]:
            raise RuntimeError("repeat level failure")
        return original(config, store, above, *args, **kwargs)

    monkeypatch.setattr(incoming, "_sample_level", sample)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        driver.releases.put(None)
        _iw_pass(driver)
        assert len(_iw_records(caplog, "Incoming watch level")) == 1
        failing[0] = False
        driver.releases.put(None)
        _iw_pass(driver)
        assert (watch_site.source.parent, "A/A1") in app.state.incoming.settle.entries
        failing[0] = True
        driver.releases.put(None)
        _iw_pass(driver)
        assert len(_iw_records(caplog, "Incoming watch level")) == 2
        assert len(_iw_records(caplog)) == 4


@pytest.mark.parametrize(
    ("setting", "bad"),
    [
        ("SUTRA_INCOMING_ARTIFACTCLASS", "missing-class"),
        ("SUTRA_HANDOVER_DATE_FORMAT", "%Q"),
        ("SUTRA_WINDOW_TIMEZONE", "Invalid/Zone"),
    ],
)
def test_iw_t4e_invalid_configuration_seeds_nothing(
    watch_site, app, client, monkeypatch, caplog, setting, bad
):
    """Two invalid passes span the settle period; repair's first GET still starts cold."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    previous = os.environ.get(setting)
    monkeypatch.setenv(setting, bad)
    publications = _iw_publications(monkeypatch, app)
    key = site.source.parent, site.source.name
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        advance(60)
        driver.releases.put(None)
        _iw_pass(driver)
        assert key not in app.state.incoming.settle.entries
        assert publications == []
        records = _iw_records(caplog)
        assert len(records) == 2
        assert all("end=configuration_failure" in record.getMessage() for record in records)
        (warning,) = _iw_records(caplog, "Incoming watch configuration_failure")
        assert warning.levelno == logging.WARNING
        assert setting in warning.getMessage()
        assert not any(
            "Incoming configuration failed" in record.getMessage() for record in caplog.records
        )
        if previous is None:
            monkeypatch.delenv(setting)
        else:
            monkeypatch.setenv(setting, previous)
        row = checked_children(client)[site.source.name]
        assert row["state"] == "still_being_written"
        assert row["eligible"] is False
        assert len(publications) == 1
        assert publications[0][0] == "request"
        driver.releases.put(None)
        _iw_pass(driver)
        assert publications[-1][0] == "watch"
        assert "end=complete" in _iw_records(caplog)[-1].getMessage()
        assert len(_iw_records(caplog, "Incoming watch configuration_failure")) == 1


@pytest.mark.parametrize(
    ("depth", "expected"), [(3, [(), ("A",), ("B",), ("A", "A1")]), (2, [(), ("A",), ("B",)])]
)
def test_iw_t4g_breadth_first_depth_and_preflight_order(
    watch_site, app, monkeypatch, depth, expected
):
    """T4(f,g): one configuration/date pair per level, in breadth-first order."""
    pin_clock(monkeypatch, settle=60)
    _iw_tree(watch_site, nested_b=False)
    attempts = []
    levels = _iw_levels(monkeypatch, trace=attempts)
    _iw_preflights(monkeypatch, trace=attempts)
    with _iw_loop(monkeypatch, app, depth=depth) as driver:
        _iw_pass(driver)
        assert levels == expected
        assert attempts == [
            item for above in expected for item in ("configuration", "date", ("sample", above))
        ]
        assert driver.waits == [60]


def test_iw_t4h_refused_enterable_parent_is_sampled(watch_site, app, monkeypatch):
    """A refused parent inventory does not hide an ordinary delivery inside it."""
    pin_clock(monkeypatch, settle=60)
    root = _iw_tree(watch_site)
    (root / "A" / "bad-link").symlink_to(root / "B" / "B1" / "f")
    original = incoming._resolve
    results = []
    publications = _iw_publications(monkeypatch, app)

    def resolve(config, child, *args, **kwargs):
        result = original(config, child, *args, **kwargs)
        if child == ("A",):
            results.append(result)
        return result

    monkeypatch.setattr(incoming, "_resolve", resolve)
    with _iw_loop(monkeypatch, app) as driver:
        _iw_pass(driver)
        (result,) = results
        assert result.code == "folder_contents"
        assert result.hidden is False
        assert any(actor == "watch" and name == "A/A1" for actor, name, *_ in publications)


def test_iw_t4i_restart_has_its_own_clock_and_zero_is_immediate(watch_site, app, monkeypatch):
    """Each app starts without settle history, and zero retains first-sample readiness."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    publications = _iw_publications(monkeypatch, app)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        assert publications[-1][-1] is False
        advance(60)
        driver.releases.put(None)
        _iw_pass(driver)
        assert publications[-1][-1] is True
    restarted = create_app(site.engine, ensure_schema=False)
    assert restarted.state.incoming.settle.entries == {}
    new_publications = _iw_publications(monkeypatch, restarted)
    with _iw_loop(monkeypatch, restarted, depth=1) as driver:
        _iw_pass(driver)
        assert new_publications[-1][-1] is False
        advance(60)
        driver.releases.put(None)
        _iw_pass(driver)
        assert new_publications[-1][-1] is True
    monkeypatch.setenv("SUTRA_INCOMING_SETTLE_SECONDS", "0")
    immediate = create_app(site.engine, ensure_schema=False)
    immediate_publications = _iw_publications(monkeypatch, immediate)
    with _iw_loop(monkeypatch, immediate, depth=1) as driver:
        _iw_pass(driver)
        assert len(immediate_publications) == 1
        assert immediate_publications[0][-1] is True


def test_iw_t5_operator_refusal_preserves_viewer_clock(watch_site, app, client, monkeypatch):
    """A real operator-dependent refusal publishes no inspection and cannot reset the age."""
    site = watch_site
    advance = pin_clock(monkeypatch, settle=60)
    row = checked_children(client)[site.source.name]
    assert row["state"] == "still_being_written"
    key = site.source.parent, site.source.name
    seeded = app.state.incoming.settle.entries[key]
    advance(30)
    monkeypatch.setattr(incoming, "_WATCH_OPERATOR", "a" * 182)
    publications = _iw_publications(monkeypatch, app)
    resolve, inspect = incoming._resolve, adopt.inspect_folder
    results, refusals = [], []

    def resolve_child(config, child, *args, **kwargs):
        result = resolve(config, child, *args, **kwargs)
        if _iw_thread() and child == (site.source.name,):
            results.append(result)
        return result

    def inspect_child(path, **kwargs):
        try:
            return inspect(path, **kwargs)
        except adopt.AdoptionRefused as exc:
            if _iw_thread():
                refusals.append((Path(path), kwargs["operator"], exc.code))
            raise

    monkeypatch.setattr(incoming, "_resolve", resolve_child)
    monkeypatch.setattr(adopt, "inspect_folder", inspect_child)
    with _iw_loop(monkeypatch, app, depth=1) as driver:
        _iw_pass(driver)
        (result,) = results
        assert result.code == "configuration"
        assert result.inspection is None
        assert refusals == [(site.source, "a" * 182, "configuration")]
        assert publications == []
        stored = app.state.incoming.settle.entries[key]
        assert stored.first_seen == seeded.first_seen
        assert stored.revision == seeded.revision
        advance(30)
        valid = checked_children(client)[site.source.name]
        assert valid["state"] == "ready"
        assert valid["eligible"] is True
        assert publications[-1][0] == "request"


def test_iw_f1_preflight_stop_wins_pass_reason(watch_site, app, monkeypatch, caplog):
    """An in-pass stop wins over a configuration failure without hiding its diagnostic."""
    pin_clock(monkeypatch, settle=60)
    caplog.set_level(logging.INFO, logger=incoming.LOG.name)
    monkeypatch.delenv("SUTRA_INCOMING_ROOT")
    original = incoming._configuration
    stops = Queue()
    reads = []

    def configuration(engine, *, log=True):
        reads.append(log)
        stops.get(timeout=10).set()
        return original(engine, log=log)

    monkeypatch.setattr(incoming, "_configuration", configuration)
    with _iw_loop(monkeypatch, app, depth=1, wait=lambda stop, seconds: stop.is_set()) as driver:
        stops.put(driver.stop)
        driver.thread.join(5)
        assert not driver.thread.is_alive()
        assert reads == [False]
        (record,) = _iw_records(caplog)
        assert "end=stop" in record.getMessage()
        (warning,) = _iw_records(caplog, "Incoming watch configuration_failure")
        assert warning.levelno == logging.WARNING
        assert "Check SUTRA_INCOMING_ROOT." in warning.getMessage()
        assert driver.waits == []


# R128: real request work, including protection and recursive inventories.


@pytest.fixture
def r128_tree(watch_site):
    """Identical stable siblings at root and nested level for pinned/drained evidence."""
    site = watch_site
    batch(site)
    for parent in (site.source.parent, site.source.parent / "Batch"):
        for name in (
            ("Alpha", "alpha", "zeta")
            if parent == site.source.parent
            else ("Alpha", "beta", "zeta")
        ):
            child = parent / name
            child.mkdir()
            (child / "item").write_bytes(b"item")
    return site


def r128_grow(site):
    """Grow descendants without changing either level's candidate names."""
    root = site.source.parent
    for folder_id in (
        "Alpha",
        "alpha",
        "zeta",
        site.source.name,
        "Batch/Alpha",
        "Batch/beta",
        "Batch/zeta",
        "Batch/Disk1",
        "Batch/Disk2",
    ):
        child = root / folder_id
        for number in range(4):
            nested_dir = child / f"more{number}" / "deep"
            nested_dir.mkdir(parents=True)
            (nested_dir / "payload").write_bytes(b"expanded")


@pytest.fixture
def r128_trace(monkeypatch, r128_tree):
    """Delegate every seam; attribute operations to one request or watcher traffic."""
    site = r128_tree
    trace = SimpleNamespace(active=None, events=[], inventories=[], watcher=[])

    def relative(path):
        path = Path(path)
        if path.is_relative_to(site.share):
            return path.relative_to(site.share).as_posix()
        if path.is_relative_to(site.base):
            return "@fixture/" + path.relative_to(site.base).as_posix()
        return "@ancestor/" + str(len(path.parts))

    def record(operation, path):
        event = (operation, relative(path))
        if _iw_thread():
            trace.watcher.append(event)
        elif trace.active is not None:
            trace.events.append(event)

    def wrap(module, name, operation, position=0):
        original = getattr(module, name)

        def delegated(*args, **kwargs):
            path = args[position]
            if not isinstance(path, int):
                record(operation, path)
            return original(*args, **kwargs)

        monkeypatch.setattr(module, name, delegated)

    wrap(os, "scandir", "scan")
    wrap(incoming, "_lstat", "route_stat")
    wrap(adopt, "_lstat", "adopt_stat")
    wrap(incoming, "_check_level", "guard", 1)
    wrap(adopt, "_overlaps_protected", "protection")
    wrap(adopt, "inspect_folder", "inspect")
    wrap(adopt, "_residue", "residue")
    original_open = os.open

    def opened(path, *args, **kwargs):
        if not isinstance(path, int) and Path(path).is_relative_to(site.source.parent):
            record("open", path)
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(os, "open", opened)
    original_inventory = adopt._inventory

    def inventory(source, *args, **kwargs):
        record("inventory", source)
        rows = original_inventory(source, *args, **kwargs)
        if trace.active is not None and not _iw_thread():
            trace.inventories.append((relative(source), [row[0] for row in rows]))
        return rows

    monkeypatch.setattr(adopt, "_inventory", inventory)

    def get(client, url, **kwargs):
        trace.events = []
        trace.inventories = []
        trace.active = url
        try:
            response = client.get(url, **kwargs)
        finally:
            trace.active = None
        assert response.status_code == 200, response.text
        return response.json()

    trace.get = get
    trace.counts = lambda: Counter(trace.events)
    return trace


def r128_evidence(parent, warm, expanded, rows, trace, phase):
    """Print normalized request evidence, independent of temporary fixture paths."""
    print(
        "R128 "
        + json.dumps(
            {
                "phase": phase,
                "parent": parent,
                "warm": warm,
                "expanded": expanded,
                "ids": [row["id"] for row in rows],
                "eligible": [row["id"] for row in rows if row["eligible"]],
                "measurements": [
                    [row["id"], row["file_count"], row["size_bytes"], row["subfolder_count"]]
                    for row in rows
                ],
                "inventories": trace.inventories,
                "counts": [[*key, value] for key, value in sorted(trace.counts().items())],
            },
            sort_keys=True,
        )
    )


@pytest.mark.parametrize("parent", [None, "Batch"])
@pytest.mark.parametrize("warm", [False, True])
def test_r128_names_count(client, app, r128_tree, r128_trace, monkeypatch, parent, warm):
    """Names cost is independent of descendants; each enrichment inventories only itself."""
    site, trace = r128_tree, r128_trace
    pin_clock(monkeypatch, settle=0)
    previous_counts = None
    for expanded in (False, True):
        if expanded:
            r128_grow(site)
        if warm:
            with _iw_loop(monkeypatch, app) as driver:
                _iw_pass(driver)
            assert any(op == "inventory" for op, _ in trace.watcher)
        payload = trace.get(client, LIST, params={} if parent is None else {"parent": parent})
        # First assertion must fail on real recursive work in the pinned production.
        assert not any(op == "inspect" for op, _ in trace.events), trace.events
        counts = trace.counts()
        assert not any(op in {"inventory", "residue", "open"} for op, _ in counts)
        root = site.source.parent.relative_to(site.share).as_posix()
        expected_scans = {("scan", root): 1}
        if parent is not None:
            expected_scans[("scan", root + "/" + parent)] = 1
        assert {key: value for key, value in counts.items() if key[0] == "scan"} == expected_scans
        rows = payload["folders"]
        expected_ids = (
            ["Alpha", "alpha", "Batch", site.source.name, "zeta"]
            if parent is None
            else ["Batch/Alpha", "Batch/beta", "Batch/Disk1", "Batch/Disk2", "Batch/zeta"]
        )
        assert [row["id"] for row in rows] == expected_ids
        for row in rows:
            assert row["path"] == root + "/" + row["id"]
            assert counts["guard", row["path"]] == 1
            assert counts["route_stat", row["path"]] > 0
            assert counts["protection", row["path"]] > 0
            assert row["state"] == "unchecked"
            assert row["eligible"] is False
            assert row["status_line"] == "Checking folder"
            for key in (
                "size_bytes",
                "file_count",
                "subfolder_count",
                "last_changed_at",
                "revision",
                "handover_folder",
                "refusal",
                "checked_at",
            ):
                assert row[key] is None
        if previous_counts is not None:
            assert counts == previous_counts
        previous_counts = counts
        r128_evidence(parent, warm, expanded, rows, trace, "names")
        checked = []
        for folder_id in expected_ids:
            response = trace.get(client, nested(folder_id), params={"purpose": "listing"})
            row = response["folder"]
            checked.append(row)
            assert row["state"] == "ready"
            assert row["eligible"] is True
            assert len(row["revision"]) == 64
            assert dt.datetime.fromisoformat(row["checked_at"]).tzinfo == dt.UTC
            assert [path for op, path in trace.events if op == "inventory"] == [
                root + "/" + folder_id
            ]
            assert not any(op == "open" for op, _ in trace.events)
            assert [path for path, _ in trace.inventories] == [root + "/" + folder_id]
            r128_evidence(parent, warm, expanded, [row], trace, "enrichment")
        assert [row["id"] for row in checked if row["eligible"]] == expected_ids


def test_r128_completion_clock_and_names_do_not_publish(client, site, app, monkeypatch):
    """Inspection completion supplies both the settle origin and checked_at."""
    advance = pin_clock(monkeypatch, settle=60)
    store = app.state.incoming.settle
    key = site.source.parent, site.source.name
    assert children(client)[site.source.name]["checked_at"] is None
    assert key not in store.entries
    advance(100)
    original = incoming._inspect_child

    def inspect(*args, **kwargs):
        result = original(*args, **kwargs)
        advance(20)
        return result

    monkeypatch.setattr(incoming, "_inspect_child", inspect)
    row = enrich(client, site.source.name)
    completed = incoming._now()
    assert row["state"] == "still_being_written"
    assert row["checked_at"] == incoming._iso(completed)
    entry = store.entries[key]
    assert entry.first_seen == completed
    assert entry.revision == row["revision"]
    advance(40)
    assert children(client)[site.source.name]["state"] == "unchecked"
    assert store.entries[key] == entry
    # The next twenty seconds of inspection count toward age, not before first seen.
    checked = enrich(client, site.source.name)
    assert checked["state"] == "ready"
    assert checked["checked_at"] == incoming._iso(completed + dt.timedelta(seconds=60))
    warmed = store.entries[key]
    (site.source / "clip.mov").write_bytes(b"new revision")
    children(client)
    assert store.entries[key] == warmed
    changed = enrich(client, site.source.name)
    assert changed["state"] == "still_being_written"
    assert changed["revision"] != checked["revision"]
    assert store.entries[key].first_seen == dt.datetime.fromisoformat(changed["checked_at"])


@pytest.mark.parametrize("purpose", [None, "detail", "listing"])
def test_r128_detail_purpose(client, site, monkeypatch, purpose):
    """Both detail spellings probe; listing alone skips opens and retains totals."""
    pin_clock(monkeypatch, settle=0)
    opened = spy_opens(monkeypatch, site)
    params = {} if purpose is None else {"purpose": purpose}
    response = client.get(detail(site.source.name), params=params)
    assert response.status_code == 200
    result = response.json()
    assert set(result) == {"folder", "directories"}
    row = result["folder"]
    assert row["state"] == "ready"
    assert (row["file_count"], row["size_bytes"], row["subfolder_count"]) == (1, 14, 1)
    assert [row["path"] for row in result["directories"]] == ["empty"]
    assert row["handover_folder"] is not None
    assert row["checked_at"] == incoming._iso(incoming._now())
    assert opened == ([] if purpose == "listing" else [site.source / "clip.mov"])


def test_r128_invalid_purpose_is_query_validation(client, site, monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("invalid purpose reached filesystem configuration")

    monkeypatch.setattr(incoming, "_configuration", forbidden)
    response = client.get(detail(site.source.name), params={"purpose": "unknown"})
    assert response.status_code == 400
    assert response.json() == {"error": "validation_error", "detail": "invalid request"}


@pytest.mark.parametrize(
    "fault", ["empty", "contents", "residue", "child_stat", "parent_stat", "parent_scan"]
)
def test_r128_visible_refusal_timestamp(client, site, monkeypatch, fault):
    """Visible failures, including guarded-walk failures, carry an observation time."""
    advance = pin_clock(monkeypatch)
    root = batch(site)
    folder_id = "Batch/Disk1"
    if fault == "empty":
        (root / "Disk1" / "day1" / "a").unlink()
    elif fault == "contents":
        (root / "Disk1" / "bad?").write_bytes(b"bad")
    elif fault == "residue":
        (site.landing / ".adopt-incomplete").mkdir()
        ((site.landing / ".adopt-incomplete") / "foreign").write_bytes(b"held")
    elif fault in {"child_stat", "parent_stat"}:
        original = incoming._lstat
        target = root / "Disk1" if fault == "child_stat" else root

        def fail(path):
            if Path(path) == target:
                advance(5)
                raise PermissionError("private stat error")
            return original(path)

        monkeypatch.setattr(incoming, "_lstat", fail)
    else:
        original = os.scandir

        def fail(path):
            if Path(path) == root:
                advance(5)
                raise PermissionError("private enumeration error")
            return original(path)

        monkeypatch.setattr(os, "scandir", fail)
    response = client.get(nested(folder_id), params={"purpose": "listing"})
    assert response.status_code == 200
    row = response.json()["folder"]
    code = {"empty": "empty", "contents": "folder_contents", "residue": "adoption_residue"}.get(
        fault, "unreadable"
    )
    assert_refused(row, code)
    assert row["checked_at"] == incoming._iso(incoming._now())
    assert response.json()["directories"] == []
    assert "private" not in response.text


def test_r128_shallow_failures_and_hidden_outcomes(client, site, app, monkeypatch):
    """Shallow refusals have no checked fields; hidden guards publish tombstones."""
    pin_clock(monkeypatch, settle=0)
    root = site.source.parent
    row = enrich(client, site.source.name)
    assert row["eligible"]
    for name in (".hidden", "bad\\name", os.fsdecode(b"bad-\xff")):
        (root / name).mkdir()
    (root / "plain-file").write_bytes(b"file")
    (root / "link").symlink_to(site.source, target_is_directory=True)
    original = incoming._lstat

    def fail(path):
        if Path(path) == site.source:
            raise PermissionError("private child stat")
        return original(path)

    monkeypatch.setattr(incoming, "_lstat", fail)
    rows = children(client)
    assert list(rows) == [site.source.name]
    refused = rows[site.source.name]
    assert_refused(refused, "unreadable")
    assert refused["status_line"] == "Folder could not be read"
    for key in ("checked_at", "subfolder_count", "handover_folder"):
        assert refused[key] is None
    key = root, site.source.name
    entry = app.state.incoming.settle.entries[key]
    assert entry.revision == row["revision"]  # Transient unreadability preserves age.
    monkeypatch.setattr(incoming, "_lstat", original)
    shutil.rmtree(site.source)
    site.source.write_bytes(b"now a file")
    assert children(client) == {}
    assert app.state.incoming.settle.entries[key].revision is None


def test_r128_worker_probes_source_changed_after_admission(client, site, app, monkeypatch):
    """The real queued worker probes again after a successful admission inspection."""
    row = enrich(client, site.source.name)
    body = nested_body(row["id"], row["revision"])
    entered, release = threading.Event(), threading.Event()
    original_find, original_open = incoming._find, os.open
    payload = site.source / "clip.mov"
    probes, adoptions = [], []
    original_adopt = adopt.adopt_intake

    def find(*args, **kwargs):
        if threading.current_thread().name == "sutra-receive-queue":
            entered.set()
            assert release.wait(12)
        return original_find(*args, **kwargs)

    def opened(path, *args, **kwargs):
        if Path(path) == payload:
            worker = threading.current_thread().name == "sutra-receive-queue"
            probes.append("worker" if worker else "admission")
            if worker:
                raise PermissionError("private later denial")
        return original_open(path, *args, **kwargs)

    def adopted(*args, **kwargs):
        adoptions.append(args[0])
        return original_adopt(*args, **kwargs)

    monkeypatch.setattr(incoming, "_find", find)
    monkeypatch.setattr(os, "open", opened)
    monkeypatch.setattr(adopt, "adopt_intake", adopted)
    with call_thread(lambda: post(client, body)) as responses:
        try:
            assert entered.wait(10)
            assert probes == ["admission"]
            payload.write_bytes(b"changed after admission")
        finally:
            release.set()
    response = responses[0]
    assert response.status_code == 202
    assert response.json()["items"][0]["disposition"] == "queued"
    assert probes == ["admission", "worker"]
    assert_failed(response, "folder_contents")
    assert adoptions == []
    assert payload.read_bytes() == b"changed after admission"
    assert list(site.landing.iterdir()) == []
    assert records(site) == []
    assert_free(app)


def test_r128_depth_eight_publishes_absence_using_all_names(client, site, app, monkeypatch):
    """Even a terminal names level publishes scoped absence before filtering names."""
    pin_clock(monkeypatch, settle=0)
    parent = "/".join(f"level{i}" for i in range(8))
    root = site.source.parent
    level = root / parent
    level.mkdir(parents=True)
    (level / ".hidden").mkdir()
    store = app.state.incoming.settle
    keys = [parent + "/.hidden", parent + "/gone", site.source.name]
    for key in keys:
        with store.observation(root, key) as number:
            store.inspected(root, key, number, "revision", incoming._now(), 0)
    before = dict(store.entries)
    assert children(client, parent) == {}
    assert store.entries[root, keys[0]] == before[root, keys[0]]
    assert store.entries[root, keys[1]].revision is None
    assert store.entries[root, keys[2]] == before[root, keys[2]]
