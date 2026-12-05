"""Durable queue HTTP, real-adopter and restart contracts on temporary folders."""

from __future__ import annotations

import datetime as dt
import threading
import time
from contextlib import contextmanager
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


def test_remove_and_swap_waiting_only(app, client, site, monkeypatch):
    folders = [site.source, make_folder(site, "B"), make_folder(site, "C")]
    with dispatcher(app, monkeypatch, paused=True):
        result = submit(client, *[item(client, path.name) for path in folders]).json()["items"]
        ids = [row["item"]["id"] for row in result]
        headers = post_headers()
        for direction in ("down", "up"):
            response = client.patch(
                QUEUE + "/" + ids[0], json={"direction": direction}, headers=headers
            )
            assert response.status_code == 200
        assert [r["id"] for r in client.get(QUEUE).json()["waiting"]] == ids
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
        removed = client.delete(QUEUE + "/" + ids[1], headers=headers)
        assert removed.status_code == 200
        assert removed.json()["item"]["state"] == "removed"
        assert removed.json()["item"]["line"] == "Removed"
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


def test_restart_requires_this_attempts_delivery_and_preserves_waiting(app, site, monkeypatch):
    """One restart: exposed unregistered, missing, old same-path, and waiting work."""
    starts = []
    adopted_source = site.source
    adopted = adopt.adopt_intake(
        adopted_source, **site.kwargs(), minted=lambda identifier, started: starts.append(started)
    )
    old_source = make_folder(site, "Old")
    old = adopt.adopt_intake(
        old_source, **site.kwargs(), minted=lambda identifier, started: starts.append(started)
    )
    make_folder(site, "Old", b"reused path")
    missing = make_folder(site, "Unadopted")
    waiting = [make_folder(site, "Waiting A"), make_folder(site, "Waiting C")]
    now = dt.datetime.now(dt.UTC)
    with Session(site.engine) as session, session.begin():
        for position, source, started in (
            (1, adopted_source, starts[0]),
            (2, missing, now),
            (3, old_source, starts[1] + dt.timedelta(seconds=1)),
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
    real = adopt.adopt_intake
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
