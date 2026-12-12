"""Durable queue HTTP, real-adopter and restart contracts on temporary folders."""

from __future__ import annotations

import datetime as dt
import errno
import logging
import sqlite3
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from queue import Queue
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, select
from sqlalchemy.orm import Session

from sutradhara import intake_adopt as adopt
from sutradhara.api import receive_queue as queue
from sutradhara.api import routes_incoming as incoming
from sutradhara.api.app import create_app
from sutradhara.catalog.receive_queue import ReceiveQueueItem
from tests.api.conftest import auth_headers, post_headers
from tests.api.test_incoming_routes import pin_clock
from tests.api.test_incoming_routes import site as site
from tests.test_intake_adopt import adopt_site as adopt_site
from tests.test_intake_adopt import adopt_template as adopt_template

POST = "/api/ui/intake-adoptions"
QUEUE = POST + "/queue"


@pytest.fixture
def app(site):
    # The existing adoption fixture deliberately migrates only its legacy tables.
    return create_app(site.engine)


@pytest.fixture
def client(app):
    with TestClient(app, headers=auth_headers("viewer")) as client:
        yield client


def item(client, folder_id, *, revision=None, name=""):
    row = client.get("/api/ui/incoming-folders/" + folder_id).json()["folder"]
    return {
        "folder_id": folder_id,
        "revision": revision if revision is not None else row["revision"] or "unreceivable",
        "name": name,
    }


def submit(client, *items):
    return client.post(POST, json={"items": list(items)}, headers=post_headers())


def wait_for(client, predicate):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        response = client.get(QUEUE)
        assert response.status_code == 200, response.text
        snapshot = response.json()
        if predicate(snapshot):
            return snapshot
        time.sleep(0.01)
    pytest.fail(f"queue did not reach expected state: {snapshot}")


@contextmanager
def dispatcher(app, monkeypatch, *, paused=False):
    release = threading.Event()
    original = queue.ReceiveDispatcher._run

    def run(self):
        assert release.wait(10)
        original(self)

    if paused:
        monkeypatch.setattr(queue.ReceiveDispatcher, "_run", run)
    else:
        release.set()
    worker = queue.start_receive_dispatcher(app)
    try:
        yield worker, release
    finally:
        release.set()
        worker.stop()


def make_folder(site, name, data=b"payload"):
    folder = site.source.parent / name
    folder.mkdir()
    (folder / "clip.mov").write_bytes(data)
    return folder


@pytest.mark.parametrize(
    ("folder_id", "paths"),
    [
        ("Card", ("clip.mov",)),
        ("Batch/Card", ("Day 2/z.mov", "Day 1/a.mov")),
        ("Card", tuple(f"clip-{number:02}.mov" for number in reversed(range(60)))),
    ],
    ids=["unreadable", "nested", "sixty"],
)
def test_receive_press_names_unreadable_items(app, client, site, monkeypatch, folder_id, paths):
    """A ready folder refused at the press names paths using the folder-view funnel."""
    folder = site.source.parent / folder_id
    for relative in paths:
        path = folder / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"payload")
    ready = client.get("/api/ui/incoming-folders/" + folder_id).json()["folder"]
    assert ready["state"] == "ready"
    body = {"folder_id": folder_id, "revision": ready["revision"], "name": ""}
    denied = {folder / relative for relative in paths}
    real_open = adopt.os.open

    def deny_open(path, *args, **kwargs):
        if Path(path) in denied:
            raise PermissionError(errno.EACCES, "private open denial", str(path))
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(adopt.os, "open", deny_open)
    expected = incoming._refusal(
        "folder_contents",
        problems=paths,
        problem_reasons={path: "the archive could not open it for reading" for path in paths},
    )
    found = client.get("/api/ui/incoming-folders/" + folder_id).json()["folder"]
    assert found["refusal"] == expected
    with dispatcher(app, monkeypatch, paused=True):
        response = submit(client, body)
        assert response.status_code == 202
        outcome = response.json()["items"][0]
        assert outcome == {
            "folder_id": folder_id,
            "disposition": "refused",
            "item": None,
            "code": "folder_contents",
            "line": "Some items cannot be received",
            "problems": expected["problems"],
            "problem_count": expected["problem_count"],
            "problem_reasons": ["the archive could not open it for reading"] * min(50, len(paths)),
        }
        assert outcome["problems"] == sorted(paths)[:50]
        assert outcome["problem_count"] == len(paths)
        assert client.get(QUEUE).json()["waiting"] == []
        assert "private open denial" not in response.text
        assert str(site.base) not in response.text


@pytest.mark.parametrize("code", ["empty", "folder_contents"])
def test_receive_press_logs_only_refused_item(app, client, site, monkeypatch, caplog, code):
    """A mixed press logs the refusal and its inspection count, never the queued item."""
    refused = make_folder(site, "Refused")
    (refused / "clip.mov").unlink()
    if code == "folder_contents":
        (refused / "link-a").symlink_to("missing")
        (refused / "link-b").symlink_to("missing")
    bodies = [item(client, path.name) for path in (site.source, refused)]
    with dispatcher(app, monkeypatch, paused=True):
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=queue.LOG.name):
            response = submit(client, *bodies)
        assert response.status_code == 202
        queued, outcome = response.json()["items"]
        assert set(queued) == {"folder_id", "disposition", "item", "code", "line"}
        assert queued["disposition"] == "queued"
        assert outcome["disposition"] == "refused"
        assert outcome["code"] == code
        # With no regular files, the folder itself is a problem alongside its links.
        count = 1 if code == "empty" else 3
        assert outcome["problems"] == (["."] if code == "empty" else [".", "link-a", "link-b"])
        assert outcome["problem_count"] == count
        assert [r for r in caplog.record_tuples if r[0] == queue.LOG.name] == [
            (
                queue.LOG.name,
                logging.INFO,
                f"Receive press refused for ada: {refused.name!r} ({code}): "
                f"{outcome['line']} · {count} items",
            )
        ]


def test_receive_press_logs_nothing_when_all_queued(app, client, site, monkeypatch, caplog):
    """Successful admission of multiple items produces no Receive press log."""
    other = make_folder(site, "Other")
    bodies = [item(client, path.name) for path in (site.source, other)]
    with dispatcher(app, monkeypatch, paused=True):
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=queue.LOG.name):
            response = submit(client, *bodies)
        assert response.status_code == 202
        assert [row["disposition"] for row in response.json()["items"]] == ["queued", "queued"]
        assert not [r for r in caplog.records if r.getMessage().startswith("Receive press")]


def test_receive_press_logs_already_queued(app, client, site, monkeypatch, caplog):
    """A second press is logged once with the final duplicate refusal."""
    body = item(client, site.source.name)
    with dispatcher(app, monkeypatch, paused=True):
        first = submit(client, body)
        assert first.status_code == 202
        assert first.json()["items"][0]["disposition"] == "queued"
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=queue.LOG.name):
            response = submit(client, body)
        assert response.status_code == 202
        outcome = response.json()["items"][0]
        assert outcome["disposition"] == "refused"
        assert outcome["code"] == "already_queued"
        assert [r for r in caplog.record_tuples if r[0] == queue.LOG.name] == [
            (
                queue.LOG.name,
                logging.INFO,
                f"Receive press refused for ada: {site.source.name!r} (already_queued): "
                f"{outcome['line']}",
            )
        ]


@pytest.mark.parametrize(
    "fault",
    ["missing_dispatcher", "unavailable", "configuration", "queue_read", "queue_write", "guard"],
)
def test_receive_press_logs_whole_failure(app, client, site, monkeypatch, caplog, fault):
    """Every escaping admission HTTP error has one WARNING with the response detail."""
    body = item(client, site.source.name)

    def fail_read(*args, **kwargs):
        raise RuntimeError("queue read failed")

    def fail_commit(session):
        if any(isinstance(row, ReceiveQueueItem) for row in session.identity_map.values()):
            raise RuntimeError("queue write failed")

    def press():
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=queue.LOG.name):
            response = submit(client, body)
        assert response.status_code == 503
        detail = response.json()["detail"]
        records = [
            (r.name, r.levelno, r.getMessage())
            for r in caplog.records
            if r.getMessage().startswith("Receive press")
        ]
        assert records == [
            (
                queue.LOG.name,
                logging.WARNING,
                f"Receive press failed for ada: {detail['error']}: {detail['detail']}",
            )
        ]

    if fault == "missing_dispatcher":
        press()
        return
    with dispatcher(app, monkeypatch, paused=True) as (worker, _):
        if fault == "unavailable":
            worker.available = False
        elif fault == "configuration":
            monkeypatch.delenv("SUTRA_INCOMING_ROOT")
        elif fault == "queue_read":
            monkeypatch.setattr(Session, "scalars", fail_read)
        elif fault == "guard":
            real = incoming._find

            def become_unavailable(*args, **kwargs):
                result = real(*args, **kwargs)
                worker.available = False
                return result

            monkeypatch.setattr(incoming, "_find", become_unavailable)
        if fault == "queue_write":
            event.listen(Session, "before_commit", fail_commit)
        try:
            press()
        finally:
            if fault == "queue_write":
                event.remove(Session, "before_commit", fail_commit)


def test_receive_press_logs_refusals_in_input_order(app, client, site, monkeypatch, caplog):
    """Multiple pre-guard refusals each produce one line, including quoted folder IDs."""
    bodies = [
        {"folder_id": "missing'folder", "revision": "x", "name": ""},
        {"folder_id": "../invalid", "revision": "x", "name": ""},
        item(client, site.source.name, name="../invalid"),
    ]
    with dispatcher(app, monkeypatch, paused=True):
        caplog.clear()
        with caplog.at_level(logging.INFO, logger=queue.LOG.name):
            response = submit(client, *bodies)
        assert response.status_code == 202
        outcomes = response.json()["items"]
        assert [row["code"] for row in outcomes] == [
            "folder_missing",
            "folder_missing",
            "name_invalid",
        ]
        assert all(row["disposition"] == "refused" for row in outcomes)
        assert [r for r in caplog.record_tuples if r[0] == queue.LOG.name] == [
            (
                queue.LOG.name,
                logging.INFO,
                f"Receive press refused for ada: {row['folder_id']!r} ({row['code']}): "
                f"{row['line']}",
            )
            for row in outcomes
        ]


def test_batch_commits_waiting_snapshots_and_moves_in_order(app, client, site, monkeypatch):
    b = make_folder(site, "B")
    (b / "clip.mov").unlink()
    c = make_folder(site, "C", b"C bytes")
    requests = [item(client, path.name) for path in (site.source, b, c)]
    calls = []
    real = adopt.adopt_intake

    def record(path, **kwargs):
        with Session(site.engine) as session:
            running = session.scalar(
                select(ReceiveQueueItem).where(ReceiveQueueItem.folder_id == path.name)
            )
            assert running.state == "running"
        calls.append(path.name)
        return real(path, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", record)
    with dispatcher(app, monkeypatch, paused=True) as (_, release):
        response = submit(client, *requests)
        assert response.status_code == 202, response.text
        outcomes = response.json()["items"]
        assert [row["folder_id"] for row in outcomes] == [path.name for path in (site.source, b, c)]
        assert [row["disposition"] for row in outcomes] == ["queued", "refused", "queued"]
        assert outcomes[1] == {
            "folder_id": "B",
            "disposition": "refused",
            "item": None,
            "code": "empty",
            "line": "Empty folder",
            "problems": ["."],
            "problem_count": 1,
            "problem_reasons": ["the folder holds no files"],
        }
        accepted = [outcomes[i]["item"] for i in (0, 2)]
        assert [row["position"] for row in accepted] == [1, 2]
        assert all(row["state"] == "waiting" and row["intake_id"] is None for row in accepted)
        with Session(site.engine) as session:
            assert [
                queue._snapshot(row)
                for row in session.scalars(
                    select(ReceiveQueueItem).order_by(ReceiveQueueItem.position)
                )
            ] == accepted
        with TestClient(app, headers=auth_headers("viewer")) as second:
            assert second.get(QUEUE).json()["waiting"] == accepted
        assert str(site.base) not in response.text
        release.set()
        final = wait_for(client, lambda value: len(value["recent"]) == 2)
        assert calls == [site.source.name, "C"]
        assert all(row["state"] == "done" and row["line"] == "Received" for row in final["recent"])
        assert not site.source.exists()
        assert not c.exists()
        assert b.exists()
        contents = {
            row["folder_id"]: (site.landing / row["intake_id"] / "data" / "clip.mov").read_bytes()
            for row in final["recent"]
        }
        assert contents == {site.source.name: b"original bytes", "C": b"C bytes"}
        assert app.state.incoming.adoption() is None


def test_failed_folder_allows_later_folder(app, client, site, monkeypatch):
    c = make_folder(site, "C")
    requests = [item(client, path.name) for path in (site.source, c)]
    real = adopt.adopt_intake

    def fail_first(path, **kwargs):
        if path == site.source:
            raise adopt.AdoptionFailed(f"private error at {path}")
        return real(path, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", fail_first)
    with dispatcher(app, monkeypatch):
        assert submit(client, *requests).status_code == 202
        final = wait_for(client, lambda value: len(value["recent"]) == 2)
        states = {row["folder_id"]: row for row in final["recent"]}
        assert states[site.source.name]["state"] == "failed"
        assert states[site.source.name]["error"] == "Receive needs the archive administrator"
        assert states["C"]["state"] == "done"
        assert site.source.exists()
        assert not c.exists()
        assert app.state.incoming.adoption() is None
        assert str(site.base) not in client.get(QUEUE).text


@pytest.mark.parametrize("extra", [None, "other"])
def test_fr1_admission_during_receive(app, client, site, monkeypatch, extra):
    """Add to the real running queue, but never overlook an unrelated leftover."""
    other = make_folder(site, "Other")
    bodies = [item(client, path.name) for path in (site.source, other)]
    entered, release = threading.Event(), threading.Event()
    real_stat = adopt._lstat

    def pause_at_wrapper(path):
        found = real_stat(path)
        if (
            threading.current_thread().name == "sutra-receive-queue"
            and path.parent == site.landing
            and path.name.startswith(".adopt-")
            and not entered.is_set()
        ):
            entered.set()
            assert release.wait(12), "admission did not release the active receive"
        return found

    monkeypatch.setattr(adopt, "_lstat", pause_at_wrapper)
    residue = None
    with dispatcher(app, monkeypatch):
        try:
            first = submit(client, bodies[0])
            assert first.status_code == 202, first.text
            assert first.json()["items"][0]["disposition"] == "queued"
            assert entered.wait(10), "receive did not create its wrapper"
            with app.state.incoming.state_lock:
                identifier = app.state.incoming.current["intake_id"]
            assert identifier is not None
            assert (site.landing / f".adopt-{identifier}").is_dir()
            if extra is not None:
                residue = site.landing / ".adopt-other"
                residue.mkdir()
                (residue / "foreign").write_bytes(b"held")
            response = submit(client, bodies[1])
            assert response.status_code == 202, response.text
            outcome = response.json()["items"][0]
            if extra is None:
                assert outcome["disposition"] == "queued", outcome
                assert outcome["item"]["state"] == "waiting"
                assert client.get(QUEUE).json()["current"]["folder_id"] == site.source.name
            else:
                assert outcome["disposition"] == "refused"
                assert outcome["code"] == "adoption_residue"
                assert outcome["line"] == "Receive needs the archive administrator"
        finally:
            if residue is not None:
                (residue / "foreign").unlink()
                residue.rmdir()
            release.set()
        count = 2 if extra is None else 1
        final = wait_for(client, lambda value: len(value["recent"]) == count)
        assert all(row["state"] == "done" for row in final["recent"])
        assert other.exists() is (extra is not None)


def test_fr1_admission_without_receive_keeps_residue(app, client, site, monkeypatch):
    """The same hidden wrapper is an admission refusal when nothing is running."""
    body = item(client, site.source.name)
    (site.landing / ".adopt-X").mkdir()
    ((site.landing / ".adopt-X") / "foreign").write_bytes(b"held")
    with dispatcher(app, monkeypatch):
        assert app.state.incoming.current is None
        response = submit(client, body)
        assert response.status_code == 202, response.text
        outcome = response.json()["items"][0]
        assert outcome["disposition"] == "refused"
        assert outcome["code"] == "adoption_residue"
        assert outcome["line"] == "Receive needs the archive administrator"
        assert client.get(QUEUE).json()["waiting"] == []


def test_fr1_worker_refuses_residue_left_by_failed_receive(app, client, site, monkeypatch):
    """A queued successor must refuse at execution after its predecessor leaves residue."""
    other = make_folder(site, "Other")
    bodies = [item(client, path.name) for path in (site.source, other)]
    real_stat, real_adopt, real_find = adopt._lstat, adopt.adopt_intake, incoming._find
    leftovers, adoptions, worker_checks = [], [], []

    def fail_after_wrapper_creation(path):
        found = real_stat(path)
        if path.parent == site.landing and path.name.startswith(".adopt-") and not leftovers:
            leftovers.append(path)
            (path / "foreign").write_bytes(b"held")
            raise OSError("injected failure after wrapper creation")
        return found

    def record_adoption(path, **kwargs):
        adoptions.append(path)
        return real_adopt(path, **kwargs)

    def record_inspection(config, segments, *args, **kwargs):
        if threading.current_thread().name == "sutra-receive-queue":
            worker_checks.append((segments, kwargs.get("running_intake_id")))
        return real_find(config, segments, *args, **kwargs)

    monkeypatch.setattr(adopt, "_lstat", fail_after_wrapper_creation)
    monkeypatch.setattr(adopt, "adopt_intake", record_adoption)
    monkeypatch.setattr(incoming, "_find", record_inspection)
    with dispatcher(app, monkeypatch, paused=True) as (_, release):
        response = submit(client, *bodies)
        assert response.status_code == 202, response.text
        assert [row["disposition"] for row in response.json()["items"]] == ["queued", "queued"]
        release.set()
        final = wait_for(client, lambda value: len(value["recent"]) == 2)
        rows = {row["folder_id"]: row for row in final["recent"]}
        assert rows[site.source.name]["state"] == "failed"
        assert rows[site.source.name]["code"] == "adoption_failed"
        assert rows[other.name]["state"] == "failed"
        assert rows[other.name]["code"] == "adoption_residue"
        assert rows[other.name]["line"] == "Receive needs the archive administrator"
        assert adoptions == [site.source]
        assert worker_checks == [((site.source.name,), None), ((other.name,), None)]
        assert len(leftovers) == 1
        assert leftovers[0].is_dir()
        assert (site.source / "clip.mov").read_bytes() == b"original bytes"
        assert (other / "clip.mov").read_bytes() == b"payload"


def test_active_duplicate_precedes_readiness_and_is_rechecked(app, client, site, monkeypatch):
    body = item(client, site.source.name)
    with dispatcher(app, monkeypatch, paused=True):
        first = submit(client, body).json()["items"][0]
        assert first["disposition"] == "queued"
        inspections = []
        real = incoming._find

        def inspect(*args, **kwargs):
            inspections.append(args)
            return real(*args, **kwargs)

        monkeypatch.setattr(incoming, "_find", inspect)
        response = submit(client, body)
        assert response.status_code == 202
        assert response.json()["items"] == [
            {
                "folder_id": site.source.name,
                "disposition": "refused",
                "item": None,
                "code": "already_queued",
                "line": "Already in the queue",
            }
        ]
        assert inspections == []
        assert len(client.get(QUEUE).json()["waiting"]) == 1


def test_removed_early_duplicate_is_refused_as_changed(app, client, site, monkeypatch):
    other = make_folder(site, "B")
    bodies = [item(client, path.name) for path in (site.source, other)]
    with dispatcher(app, monkeypatch, paused=True):
        first = submit(client, bodies[0]).json()["items"][0]["item"]
        real = incoming._find
        inspected = []

        def remove_during_sibling_inspection(config, segments, *args, **kwargs):
            inspected.append(segments)
            result = real(config, segments, *args, **kwargs)
            assert (
                client.delete(QUEUE + "/" + first["id"], headers=post_headers()).status_code == 200
            )
            return result

        monkeypatch.setattr(incoming, "_find", remove_during_sibling_inspection)
        response = submit(client, *bodies)
        assert response.status_code == 202
        outcomes = response.json()["items"]
        assert outcomes[0] == {
            "folder_id": site.source.name,
            "disposition": "refused",
            "item": None,
            "code": "folder_changed",
            "line": "Folder changed; check it again",
        }
        assert outcomes[1]["disposition"] == "queued"
        assert inspected == [(other.name,)]
        assert [row["folder_id"] for row in client.get(QUEUE).json()["waiting"]] == [other.name]
        assert site.source.exists()


def test_remove_and_swap_waiting_only(app, client, site, monkeypatch):
    folders = [site.source, make_folder(site, "B"), make_folder(site, "C")]
    with dispatcher(app, monkeypatch, paused=True):
        result = submit(client, *[item(client, path.name) for path in folders]).json()["items"]
        ids = [row["item"]["id"] for row in result]
        headers = post_headers()
        removed = client.delete(QUEUE + "/" + ids[1], headers=headers)
        assert removed.status_code == 200
        assert removed.json()["item"]["state"] == "removed"
        assert removed.json()["item"]["line"] == "Removed"
        assert [r["id"] for r in client.get(QUEUE).json()["waiting"]] == [ids[0], ids[2]]
        for direction, expected in (("down", [ids[2], ids[0]]), ("up", [ids[0], ids[2]])):
            response = client.patch(
                QUEUE + "/" + ids[0], json={"direction": direction}, headers=headers
            )
            assert response.status_code == 200
            assert [r["id"] for r in client.get(QUEUE).json()["waiting"]] == expected
            assert client.get(QUEUE).json()["recent"] == [removed.json()["item"]]
        assert (
            client.patch(
                QUEUE + "/" + ids[0], json={"direction": "up"}, headers=headers
            ).status_code
            == 200
        )
        assert (
            client.patch(
                QUEUE + "/" + ids[2], json={"direction": "down"}, headers=headers
            ).status_code
            == 200
        )
        assert [r["id"] for r in client.get(QUEUE).json()["waiting"]] == [ids[0], ids[2]]
        for method in ("delete", "patch"):
            options = {"json": {"direction": "up"}} if method == "patch" else {}
            response = getattr(client, method)(QUEUE + "/" + ids[1], headers=headers, **options)
            assert response.status_code == 409
            assert response.json()["detail"] == {
                "error": "not_waiting",
                "detail": "Only waiting folders can be changed",
            }
            assert (
                getattr(client, method)(QUEUE + "/missing", headers=headers, **options).status_code
                == 404
            )
        assert all(path.exists() for path in folders)


def test_claim_wins_over_remove_and_move(app, client, site, monkeypatch):
    entered, release = threading.Event(), threading.Event()
    real = adopt.adopt_intake

    def pause(*args, **kwargs):
        entered.set()
        assert release.wait(10)
        return real(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", pause)
    with dispatcher(app, monkeypatch):
        try:
            identifier = submit(client, item(client, site.source.name)).json()["items"][0]["item"][
                "id"
            ]
            assert entered.wait(10)
            path = QUEUE + "/" + identifier
            assert client.delete(path, headers=post_headers()).status_code == 409
            assert (
                client.patch(path, json={"direction": "down"}, headers=post_headers()).status_code
                == 409
            )
            assert client.get(QUEUE).json()["current"]["state"] == "running"
        finally:
            release.set()
        assert wait_for(client, lambda value: bool(value["recent"]))["recent"][0]["state"] == "done"


@pytest.mark.parametrize("guard", ["revision", "protected"])
def test_worker_rechecks_source_before_any_move(app, client, site, monkeypatch, guard):
    body = item(client, site.source.name)
    with dispatcher(app, monkeypatch, paused=True) as (_, release):
        assert submit(client, body).status_code == 202
        if guard == "revision":
            (site.source / "clip.mov").write_bytes(b"new bytes")
        else:
            monkeypatch.setenv("SUTRA_RESTORED_ROOT", str(site.source))
        release.set()
        row = wait_for(client, lambda value: bool(value["recent"]))["recent"][0]
        assert site.source.exists(), "execution must leave the refused source in place"
        assert row["state"] == "failed"
        assert row["code"] == ("folder_changed" if guard == "revision" else "protected_area")
        assert (site.source / "clip.mov").read_bytes() == (
            b"new bytes" if guard == "revision" else b"original bytes"
        )
        assert list(site.landing.iterdir()) == []


def test_dispatcher_reports_failed_adoption_reload_but_not_shutdown(app, client, site, monkeypatch):
    # A file in place of the lock directory makes the real adopter fail after minting.
    adopt.adoption_lock_directory(site.engine).touch(exist_ok=False)
    real_get = Session.get
    faults = []
    with monkeypatch.context() as patch, dispatcher(app, patch) as (worker, _):

        def fail_reload_once(session, entity, ident, *args, **kwargs):
            # Observation and completion already hold BEGIN IMMEDIATE. Only the
            # adoption_failed reload reads this row in a fresh session.
            if (
                threading.current_thread() is worker.thread
                and entity is ReceiveQueueItem
                and not session.in_transaction()
                and not faults
            ):
                faults.append(ident)
                raise sqlite3.OperationalError("database is locked")
            return real_get(session, entity, ident, *args, **kwargs)

        patch.setattr(Session, "get", fail_reload_once)
        response = submit(client, item(client, site.source.name))
        assert response.status_code == 202, response.text
        accepted = response.json()["items"][0]["item"]
        worker.thread.join(10)
        assert not worker.thread.is_alive()
        assert faults == [accepted["id"]]
        assert len(app.state.incoming.share_receive()["failed"]) == 1
        status = client.get(QUEUE)
        assert status.status_code == 200, status.text
        snapshot = status.json()
        assert snapshot["current"]["id"] == accepted["id"]
        assert snapshot["current"]["state"] == "running"
        assert snapshot["current"]["started_at"] is not None
        assert snapshot["queue_error"] is not None

    restarted = create_app(site.engine, ensure_schema=False)
    with TestClient(restarted, headers=auth_headers("viewer")) as fresh:
        replacement = queue.start_receive_dispatcher(restarted)
        replacement.stop()
        assert not replacement.thread.is_alive()
        snapshot = fresh.get(QUEUE).json()
        assert snapshot["queue_error"] is None
        assert snapshot["recent"][0]["id"] == accepted["id"]
        assert snapshot["recent"][0]["code"] == "interrupted"


def test_failed_claim_commit_does_not_adopt(app, client, site, monkeypatch):
    body = item(client, site.source.name)
    adopted = []
    real = adopt.adopt_intake

    def observe(*args, **kwargs):
        adopted.append(args)
        return real(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", observe)

    def fail_claim(session):
        if any(
            isinstance(row, ReceiveQueueItem) and row.state == "running" for row in session.dirty
        ):
            raise RuntimeError("claim commit failed")

    with dispatcher(app, monkeypatch, paused=True) as (_, release):
        assert submit(client, body).status_code == 202
        event.listen(Session, "before_commit", fail_claim)
        try:
            release.set()
            final = wait_for(client, lambda value: value["queue_error"] is not None)
            assert final["queue_error"] == "Queue could not be saved"
            assert final["current"] is None
            assert len(final["waiting"]) == 1
            assert site.source.exists(), "a failed claim must leave the original source"
            assert (site.source / "clip.mov").read_bytes() == b"original bytes"
            assert adopted == []
            assert submit(client, body).status_code == 503
        finally:
            event.remove(Session, "before_commit", fail_claim)


@pytest.mark.parametrize("mutation", ["admit", "remove", "move"])
def test_failed_write_disables_claims_before_releasing_condition(
    app, client, site, monkeypatch, mutation
):
    folders = [site.source, make_folder(site, "B"), make_folder(site, "C")]
    bodies = [item(client, path.name) for path in folders]
    failed = threading.Event()
    released = []

    def fail_commit(session):
        # Admission has already flushed its new rows before commit.
        if any(isinstance(row, ReceiveQueueItem) for row in session.identity_map.values()):
            failed.set()
            raise RuntimeError("queue write failed")

    with dispatcher(app, monkeypatch, paused=True) as (worker, release):
        accepted = submit(client, *bodies[:2]).json()["items"]
        waiting = [row["item"] for row in accepted]

        class ObservedCondition(threading.Condition):
            def __exit__(self, *args):
                # Observe the earliest unlock after the failed write, before a
                # contender could acquire it. No scheduler timing is required.
                if failed.is_set() and not released:
                    released.append((worker.error, worker.available))
                return super().__exit__(*args)

        worker.condition = ObservedCondition()
        event.listen(Session, "before_commit", fail_commit)
        try:
            path = QUEUE + "/" + waiting[0]["id"]
            if mutation == "admit":
                response = submit(client, bodies[2])
            elif mutation == "remove":
                response = client.delete(path, headers=post_headers())
            else:
                response = client.patch(path, json={"direction": "down"}, headers=post_headers())
        finally:
            event.remove(Session, "before_commit", fail_commit)
        assert response.status_code == 503
        assert response.json()["detail"] == {
            "error": "unavailable",
            "detail": "Queue could not be saved",
        }
        assert released == [("Queue could not be saved", False)]
        release.set()
        worker.thread.join(10)
        assert not worker.thread.is_alive()
        snapshot = client.get(QUEUE).json()
        assert snapshot["waiting"] == waiting
        assert snapshot["current"] is None
        assert snapshot["queue_error"] == "Queue could not be saved"
        assert all(path.exists() for path in folders)


@pytest.mark.parametrize("fault", ["view", "receive", "username", "origin", "media"])
def test_capability_and_transport_gates_write_nothing(app, client, site, monkeypatch, fault):
    body = item(client, site.source.name)
    with dispatcher(app, monkeypatch, paused=True):
        headers = post_headers()
        if fault == "view":
            response = client.get(QUEUE, headers=auth_headers("no-capabilities"))
        else:
            if fault == "receive":
                headers = post_headers("viewer")
            elif fault == "username":
                headers["X-Authentik-Username"] = " "
            elif fault == "origin":
                headers["Origin"] = "https://elsewhere.invalid"
            else:
                headers["Content-Type"] = "text/plain"
            response = client.post(POST, json={"items": [body]}, headers=headers)
        assert response.status_code == (415 if fault == "media" else 403), response.text
        assert client.get(QUEUE).json()["waiting"] == []
        assert (site.source / "clip.mov").read_bytes() == b"original bytes"


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"items": []},
        {"items": [None]},
        {"items": [{"folder_id": 4, "revision": "x", "name": ""}]},
        {"items": [{"folder_id": "x", "revision": "x", "name": "", "operator": "someone"}]},
        {"items": [{"folder_id": "x", "revision": "x", "name": ""}] * 101},
    ],
)
def test_envelope_validation_precedes_admission(app, client, site, monkeypatch, body):
    with dispatcher(app, monkeypatch, paused=True):
        response = client.post(POST, json=body, headers=post_headers())
        assert response.status_code == 400
        assert response.json() == {"error": "validation_error", "detail": "invalid request"}
        assert client.get(QUEUE).json()["waiting"] == []


def test_bare_api_refuses_mutations(app, client, site):
    assert submit(client, item(client, site.source.name)).status_code == 503
    assert client.get(QUEUE).json()["waiting"] == []
    assert site.source.exists()


def test_status_lines_and_empty_only(client, site):
    row = client.get("/api/ui/incoming-folders/" + site.source.name).json()["folder"]
    assert row["status_line"] == "Ready to receive"
    (site.source / "clip.mov").unlink()
    row = client.get("/api/ui/incoming-folders/" + site.source.name).json()["folder"]
    assert row["refusal"]["code"] == "empty"
    assert row["status_line"] == "Empty folder"
    assert row["refusal"]["problems"] == ["."]
    assert row["refusal"]["next_action"] == ""
    (site.source / "link").symlink_to("missing")
    row = client.get("/api/ui/incoming-folders/" + site.source.name).json()["folder"]
    assert row["refusal"]["code"] == "folder_contents"
    assert row["status_line"] == "Some items cannot be received"


def test_protected_folder_refuses_without_mutation(app, client, site, monkeypatch):
    with dispatcher(app, monkeypatch):
        response = submit(client, {"folder_id": site.landing.name, "revision": "x", "name": ""})
        assert response.status_code == 202
        outcome = response.json()["items"][0]
        assert outcome["disposition"] == "refused"
        assert outcome["code"] == "protected_area"
        assert list(site.landing.iterdir()) == []
        assert site.source.exists()


def _submit_before_restart(app, client, monkeypatch, sources, advance):
    def detail(source):
        return client.get("/api/ui/incoming-folders/" + source.name).json()["folder"]

    for source in sources:
        assert detail(source)["state"] == "still_being_written"
    advance(301)
    bodies = []
    for source in sources:
        ready = detail(source)
        assert ready["state"] == "ready"
        bodies.append({"folder_id": source.name, "revision": ready["revision"], "name": ""})

    with monkeypatch.context() as patch, dispatcher(app, patch, paused=True) as (worker, _):
        try:
            response = submit(client, *bodies)
            assert response.status_code == 202, response.text
            outcomes = response.json()["items"]
            assert [outcome["folder_id"] for outcome in outcomes] == [s.name for s in sources]
            assert all(outcome["disposition"] == "queued" for outcome in outcomes)
            accepted = [outcome["item"] for outcome in outcomes]
            assert all(row["id"] and row["state"] == "waiting" for row in accepted)
        finally:
            # dispatcher releases its pause before calling stop.
            patch.setattr(worker, "stop_requested", lambda: True)
    assert client.get(QUEUE).json()["waiting"] == accepted
    return accepted, bodies


def _retry_after_restart(app, client, site, monkeypatch, sources, *, edit=None):
    advance = pin_clock(monkeypatch)
    monkeypatch.delenv("SUTRA_INCOMING_SETTLE_SECONDS")
    config = incoming._configuration(site.engine)
    assert config.settle_seconds == 300
    accepted, bodies = _submit_before_restart(app, client, monkeypatch, sources, advance)
    ids = [row["id"] for row in accepted]
    payloads = {source: (source / "clip.mov").read_bytes() for source in sources}
    advance(1)  # Distinguish the retry's updated_at from admission's created_at.
    restart_time = incoming._now()
    restarted = create_app(site.engine, ensure_schema=False)
    store = restarted.state.incoming.settle
    waits = Queue()
    executions, adoptions = [], []

    def next_wait():
        timeout = waits.get(timeout=10)
        if isinstance(timeout, BaseException):
            raise timeout
        return timeout

    def forward(call, *args, **kwargs):
        try:
            return call(*args, **kwargs)
        except BaseException as exc:
            # Surface thread failures even when the dispatcher handles the exception.
            waits.put(exc)
            raise

    with (
        monkeypatch.context() as patch,
        TestClient(restarted, headers=auth_headers("viewer")) as fresh,
        dispatcher(restarted, patch, paused=True) as (worker, release),
    ):
        real_wait = worker.condition.wait
        real_execute = worker._execute
        real_adopt = adopt.adopt_intake

        def wait(timeout=None):
            waits.put(timeout)
            return forward(real_wait)  # Only the test clock or stop wakes this wait.

        def execute(row):
            executions.append(row.id)
            return forward(real_execute, row)

        def receive(source, **kwargs):
            adoptions.append(source)
            return forward(real_adopt, source, **kwargs)

        patch.setattr(worker.condition, "wait", wait)
        patch.setattr(worker, "_execute", execute)
        patch.setattr(adopt, "adopt_intake", receive)
        release.set()
        timeout = next_wait()
        first = fresh.get(QUEUE).json()
        assert [row["id"] for row in first["waiting"]] == ids
        assert executions == ids
        assert first["current"] is None
        assert first["recent"] == []
        assert first["queue_error"] is None
        assert adoptions == []
        with Session(site.engine) as session:
            for row, original, body, source in zip(
                first["waiting"], accepted, bodies, sources, strict=True
            ):
                assert row == {**original, "updated_at": incoming._iso(restart_time)}
                assert row["state"] == row["code"] == "waiting"
                assert row["line"] == "Waiting"
                assert row["error"] is row["intake_id"] is None
                assert row["started_at"] is row["finished_at"] is None
                saved = session.get(ReceiveQueueItem, row["id"])
                assert saved.revision == body["revision"]
                assert saved.source_ref == str(source)
                assert saved.artifactclass == config.artifactclass
                assert (source / "clip.mov").read_bytes() == payloads[source]
                with store.lock:
                    entry = store.entries.get((config.incoming, body["folder_id"]))
                    first_seen = (
                        entry.first_seen if entry and entry.revision == body["revision"] else None
                    )
                assert first_seen == restart_time
        assert timeout == 300

        with worker.condition:
            advance(150)
            if edit is not None:
                (site.source / "clip.mov").write_bytes(edit)
                payloads[site.source] = edit
            advance(149)
            worker.condition.notify_all()
        assert next_wait() == 1
        early = fresh.get(QUEUE).json()
        assert early == {**first, "as_of": incoming._iso(incoming._now())}
        assert executions == ids
        assert adoptions == []
        for source in sources:
            assert (source / "clip.mov").read_bytes() == payloads[source]

        with worker.condition:
            advance(2)
            worker.condition.notify_all()
        assert next_wait() is None
        final = fresh.get(QUEUE).json()
        assert executions == ids + ids
        assert final["waiting"] == []
        assert final["current"] is None
        assert final["queue_error"] is None
        assert sorted(row["id"] for row in final["recent"]) == sorted(ids)
        return accepted, adoptions, final["recent"]


def test_restart_rechecks_waiting_folders_in_order(app, client, site, monkeypatch):
    sources = [site.source, make_folder(site, "Second", b"second payload")]
    accepted, adoptions, recent = _retry_after_restart(app, client, site, monkeypatch, sources)
    assert adoptions == sources
    by_id = {row["id"]: row for row in recent}
    for original, source, payload in zip(
        accepted, sources, (b"original bytes", b"second payload"), strict=True
    ):
        row = by_id[original["id"]]
        assert row["folder_id"] == source.name
        assert row["state"] == row["code"] == "done"
        assert row["line"] == "Received"
        assert row["intake_id"]
        assert row["error"] is None
        assert not source.exists()
        assert (site.landing / row["intake_id"] / "data" / "clip.mov").read_bytes() == payload


def test_restart_refuses_changed_waiting_folder(app, client, site, monkeypatch):
    changed = b"changed payload with a different size"
    accepted, adoptions, recent = _retry_after_restart(
        app, client, site, monkeypatch, [site.source], edit=changed
    )
    assert adoptions == []
    (row,) = recent
    assert row["id"] == accepted[0]["id"]
    assert row["state"] == "failed"
    assert row["code"] == "folder_changed"
    assert row["intake_id"] is None
    assert (site.source / "clip.mov").read_bytes() == changed
    assert list(site.landing.iterdir()) == []


def test_restart_requires_this_attempts_delivery_and_preserves_waiting(
    app, client, site, monkeypatch
):
    """One restart: exposed unregistered, missing, old same-path, and waiting work."""
    adopted_source = site.source
    real = adopt.adopt_intake
    deliveries = []

    def record_delivery(source, **kwargs):
        result = real(source, **kwargs)
        deliveries.append(result)
        return result

    def fail_terminal_write(session):
        if any(isinstance(row, ReceiveQueueItem) and row.state == "done" for row in session.dirty):
            raise RuntimeError("terminal write failed after exposure")

    monkeypatch.setattr(adopt, "adopt_intake", record_delivery)
    with dispatcher(app, monkeypatch):
        event.listen(Session, "before_commit", fail_terminal_write)
        try:
            response = submit(client, item(client, adopted_source.name))
            assert response.status_code == 202
            accepted = response.json()["items"][0]["item"]
            interrupted = wait_for(client, lambda value: value["queue_error"] is not None)
            assert interrupted["queue_error"] == "Queue could not be saved"
            assert interrupted["current"]["id"] == accepted["id"]
            assert interrupted["current"]["state"] == "running"
            assert interrupted["current"]["intake_id"] is None
            assert interrupted["recent"] == []
            assert not adopted_source.exists()
            assert len(deliveries) == 1
        finally:
            event.remove(Session, "before_commit", fail_terminal_write)
    adopted = deliveries[0]
    assert (
        site.landing / adopted.intake_id / "data" / "clip.mov"
    ).read_bytes() == b"original bytes"
    streaming = site.landing / "Streaming desk receive"
    streaming.mkdir()
    (streaming / ".receiving.json").write_text("{}", encoding="utf-8")

    starts = []
    old_source = make_folder(site, "Old")
    old = real(
        old_source, **site.kwargs(), minted=lambda identifier, started: starts.append(started)
    )
    make_folder(site, "Old", b"reused path")
    missing = make_folder(site, "Unadopted")
    waiting = [make_folder(site, "Waiting A"), make_folder(site, "Waiting C")]
    now = dt.datetime.now(dt.UTC)
    with Session(site.engine) as session, session.begin():
        for position, source, started in (
            (2, missing, now),
            (3, old_source, starts[0] + dt.timedelta(seconds=1)),
        ):
            session.add(
                ReceiveQueueItem(
                    id=str(uuid4()),
                    folder_id=source.name,
                    name=source.name,
                    operator="Ada Human",
                    position=position,
                    state="running",
                    code="running",
                    line="Receiving now",
                    error=None,
                    intake_id=None,
                    created_at=now,
                    updated_at=now,
                    started_at=started,
                    finished_at=None,
                    source_ref=str(source),
                    revision="previous revision",
                    artifactclass="original",
                )
            )
        for position, source in zip((8, 11), waiting, strict=True):
            inspection = adopt.inspect_folder(source, **site.kwargs(), label=source.name)
            session.add(
                ReceiveQueueItem(
                    id=str(uuid4()),
                    folder_id=source.name,
                    name=source.name,
                    operator="Ada Human",
                    position=position,
                    state="waiting",
                    code="waiting",
                    line="Waiting",
                    error=None,
                    intake_id=None,
                    created_at=now,
                    updated_at=now,
                    started_at=None,
                    finished_at=None,
                    source_ref=str(source),
                    revision=inspection.revision,
                    artifactclass="original",
                )
            )
    calls = []

    def observe(source, **kwargs):
        calls.append(source)
        return real(source, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", observe)
    restarted = create_app(site.engine, ensure_schema=False)
    with (
        TestClient(restarted, headers=auth_headers("viewer")) as client,
        dispatcher(restarted, monkeypatch, paused=True) as (_, release),
    ):
        recovered = client.get(QUEUE).json()
        assert recovered["current"] is None
        terminal = {row["folder_id"]: row for row in recovered["recent"]}
        assert terminal[adopted_source.name]["state"] == "done"
        assert terminal[adopted_source.name]["intake_id"] == adopted.intake_id
        assert terminal[adopted_source.name]["id"] == accepted["id"]
        for source in (missing, old_source):
            assert terminal[source.name]["state"] == "failed"
            assert terminal[source.name]["intake_id"] is None
            assert terminal[source.name]["line"] == (
                "Interrupted when the console restarted; check Deliveries before receiving it again"
            )
        assert [row["position"] for row in recovered["waiting"]] == [8, 11]
        assert calls == []
        assert (site.landing / old.intake_id / "data" / "clip.mov").read_bytes() == b"payload"
        assert (old_source / "clip.mov").read_bytes() == b"reused path"
        release.set()
        wait_for(client, lambda value: len(value["recent"]) == 5)
        assert calls == waiting
        assert missing.exists()
        assert old_source.exists()


def test_shutdown_while_claim_waits_for_sqlite_writer(app, client, site, monkeypatch):
    requested, blocked = threading.Event(), threading.Event()
    calls = []
    real = adopt.adopt_intake

    def observe(source, **kwargs):
        calls.append(source)
        return real(source, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", observe)
    with dispatcher(app, monkeypatch, paused=True) as (worker, release):
        worker.stop_requested = requested.is_set
        accepted = submit(client, item(client, site.source.name)).json()["items"][0]["item"]

        def waiting_for_writer(connection, cursor, statement, parameters, context, many):
            if threading.current_thread() is worker.thread and statement == "BEGIN IMMEDIATE":
                blocked.set()

        with site.engine.connect() as blocker:
            blocker.exec_driver_sql("BEGIN IMMEDIATE")
            event.listen(site.engine, "before_cursor_execute", waiting_for_writer)
            try:
                release.set()
                assert blocked.wait(10)
                requested.set()
                blocker.rollback()
                worker.thread.join(10)
                assert not worker.thread.is_alive(), "stop after acquiring the writer, never wait"
            finally:
                blocker.rollback()
                event.remove(site.engine, "before_cursor_execute", waiting_for_writer)
        snapshot = client.get(QUEUE).json()
        assert snapshot["waiting"] == [accepted], "shutdown must leave the unclaimed row waiting"
        assert snapshot["current"] is None
        assert snapshot["recent"] == []
        assert snapshot["queue_error"] is None
        assert calls == []
        assert (site.source / "clip.mov").read_bytes() == b"original bytes"


def test_shutdown_stops_claims_and_joins_active_adopter(app, client, site, monkeypatch):
    entered, release, joined = threading.Event(), threading.Event(), threading.Event()
    requested = threading.Event()
    c = make_folder(site, "C")
    bodies = [item(client, path.name) for path in (site.source, c)]
    real = adopt.adopt_intake
    calls = []

    def pause(source, **kwargs):
        calls.append(source)
        entered.set()
        assert release.wait(10)
        return real(source, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", pause)
    worker = queue.start_receive_dispatcher(app, stop_requested=requested.is_set)

    def stop():
        worker.stop()
        joined.set()

    stopping = threading.Thread(target=stop)
    try:
        assert submit(client, *bodies).status_code == 202
        assert entered.wait(10)
        requested.set()
        stopping.start()
        assert not joined.wait(0.05)
        assert submit(client, bodies[1]).status_code == 503
    finally:
        release.set()
        if stopping.ident is not None:
            stopping.join(10)
        worker.stop()
    assert joined.is_set()
    assert not worker.thread.is_alive()
    assert calls == [site.source]
    snapshot = client.get(QUEUE).json()
    assert snapshot["current"] is None
    assert snapshot["recent"][0]["state"] == "done"
    assert [row["folder_id"] for row in snapshot["waiting"]] == ["C"]
    assert c.exists()


def test_queue_read_uses_one_database_snapshot(app, client, site, monkeypatch):
    """A claim between the GET's SQL reads must not make its folder disappear."""
    body = item(client, site.source.name)
    with dispatcher(app, monkeypatch, paused=True):
        assert submit(client, body).status_code == 202
        changed = []

        def claim_after_current_read(connection, cursor, statement, parameters, context, many):
            if not changed and statement.startswith("SELECT") and parameters == ("running",):
                changed.append(True)
                with queue._writer(site.engine) as session:
                    row = session.scalar(select(ReceiveQueueItem))
                    row.state, row.code, row.line = "running", "running", "Receiving now"

        event.listen(site.engine, "after_cursor_execute", claim_after_current_read)
        try:
            snapshot = client.get(QUEUE).json()
        finally:
            event.remove(site.engine, "after_cursor_execute", claim_after_current_read)
        assert changed == [True]
        assert snapshot["current"] is None
        assert len(snapshot["waiting"]) == 1
        assert snapshot["waiting"][0]["state"] == "waiting"
        assert snapshot["recent"] == []


def test_control_gates_do_not_change_waiting_item(app, client, site, monkeypatch):
    with dispatcher(app, monkeypatch, paused=True):
        accepted = submit(client, item(client, site.source.name)).json()["items"][0]["item"]
        path = QUEUE + "/" + accepted["id"]
        for method in ("delete", "patch"):
            options = {"json": {"direction": "up"}} if method == "patch" else {}
            for fault in ("receive", "username", "origin", "media"):
                headers = post_headers("viewer" if fault == "receive" else "operator")
                if fault == "username":
                    headers["X-Authentik-Username"] = " "
                elif fault == "origin":
                    headers["Origin"] = "https://elsewhere.invalid"
                elif fault == "media":
                    headers["Content-Type"] = "text/plain"
                response = getattr(client, method)(path, headers=headers, **options)
                assert response.status_code == (415 if fault == "media" else 403)
                assert client.get(QUEUE).json()["waiting"] == [accepted]
