"""U4-8 wrapper inspection, administrator recovery, and real Receive queue outcomes.

HTTP execution belongs to the supervisor; the sandbox collects these tests.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager

import pytest

from sutradhara import intake_adopt as adopt
from sutradhara.api import receive_queue as queue
from tests.api.conftest import auth_headers, post_headers
from tests.api.test_incoming_routes import adopt_site as adopt_site
from tests.api.test_incoming_routes import adopt_template as adopt_template
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import post, queue_result, receive_body
from tests.api.test_incoming_routes import site as site


def assert_exposed_failure_done(client, site, app, monkeypatch):
    """Fail just the exposure identity check, then observe the committed queue result."""
    body = receive_body(client, site)
    identity = adopt._identity
    exposed = []

    def fail_one_identity(path):
        found = identity(path)
        if not exposed and path.parent == site.landing and not path.name.startswith("."):
            exposed.append(path)
            raise OSError("injected post-exposure identity failure")
        return found

    monkeypatch.setattr(adopt, "_identity", fail_one_identity)
    response = post(client, body)
    assert response.status_code == 202, response.text
    assert len(exposed) == 1
    delivery = exposed[0]
    completed = queue_result(response)
    assert completed["state"] == completed["code"] == "done"
    assert completed["intake_id"] == delivery.name
    assert completed["error"] is None
    assert completed["started_at"] is not None
    assert not site.source.exists()
    assert (delivery / "data" / "clip.mov").read_bytes() == b"original bytes"
    assert not list(site.landing.glob(".adopt-*"))
    assert delivery.name not in {
        entry["intake_id"] for entry in app.state.incoming.share_receive()["failed"]
    }
    return delivery


def test_t7_exposed_failure_reloads_start_and_clears_failed_before_writer(
    client, site, app, monkeypatch
):
    """Recovery reads a fresh start outside both guards and clears failure before done."""
    local = threading.local()
    deliveries = []
    writes_after_recovery = []
    delivery = queue._delivery
    writer = queue._writer
    guard = queue.ReceiveDispatcher._write_guard

    @contextmanager
    def tracked_guard(worker):
        with guard(worker):
            local.guard = True
            try:
                yield
            finally:
                local.guard = False

    @contextmanager
    def tracked_writer(engine):
        recovered = getattr(local, "recovered", None)
        if recovered is not None:
            failures = app.state.incoming.share_receive()["failed"]
            assert recovered not in {entry["intake_id"] for entry in failures}
            writes_after_recovery.append(recovered)
        with writer(engine) as session:
            local.writer = True
            try:
                yield session
            finally:
                local.writer = False

    def checked_delivery(engine, row):
        assert not getattr(local, "guard", False)
        assert not getattr(local, "writer", False)
        assert row.started_at is not None, "the claimed snapshot has no observed start"
        result = delivery(engine, row)
        assert result is not None
        assert result in {
            entry["intake_id"] for entry in app.state.incoming.share_receive()["failed"]
        }, "the worker's failure must precede reconciliation"
        deliveries.append(result)
        local.recovered = result
        return result

    monkeypatch.setattr(queue.ReceiveDispatcher, "_write_guard", tracked_guard)
    monkeypatch.setattr(queue, "_writer", tracked_writer)
    monkeypatch.setattr(queue, "_delivery", checked_delivery)
    recovered = assert_exposed_failure_done(client, site, app, monkeypatch)
    assert deliveries == [recovered.name]
    assert writes_after_recovery
    assert set(writes_after_recovery) == {recovered.name}


WRAPPERS = "/api/ui/intake-adoptions/wrappers"


@pytest.mark.parametrize("kind", ["A", "B", "held", "case"])
def test_t7_listing_is_read_only(client, site, kind):
    from sutradhara.intake_adopt import adoption_lock_directory
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    waiting = wrapper(site, moved=kind == "B")
    if kind == "held":
        (waiting / "foreign").write_bytes(b"held")
    elif kind == "case":
        waiting = waiting.rename(waiting.with_name(".ADOPT-waiting"))
    before = _tree(site.share)
    locks = adoption_lock_directory(site.ro)
    assert not locks.exists()
    response = client.get(WRAPPERS)
    assert response.status_code == 200, response.text
    result = response.json()
    (entry,) = result["wrappers"]
    assert entry["name"] == waiting.name
    assert entry["intake_id"] == (None if kind == "case" else "waiting")
    assert entry["source_ref"] == str(site.source)
    assert (
        entry["state"] == {"A": "removable", "B": "put-back", "held": "held", "case": "held"}[kind]
    )
    assert entry["listing"] == result["listing"]
    assert str(waiting) in "\n".join(entry["listing"])
    assert _tree(site.share) == before
    assert not locks.exists()


def test_t7_listing_reads_held_lock_without_acquiring(client, site, monkeypatch):
    from sutradhara.intake_adopt import adoption_lock_directory
    from sutradhara.jobs.worker_lock import exclusive_process_lock
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    wrapper(site)
    locks = adoption_lock_directory(site.ro)
    with exclusive_process_lock(locks / "waiting.lock", purpose="adoption"):
        before = _tree(locks)

        def forbidden(*args, **kwargs):
            pytest.fail("listing must not acquire a lock")

        monkeypatch.setattr(adopt, "exclusive_process_lock", forbidden)
        response = client.get(WRAPPERS)
        assert response.status_code == 200, response.text
        assert response.json()["wrappers"][0]["state"] == "running"
        assert _tree(locks) == before
    response = client.get(WRAPPERS)
    assert response.json()["wrappers"][0]["state"] == "removable"
    assert _tree(locks) == before


@pytest.mark.parametrize("role", ["viewer", "operator"])
def test_t7_put_back_requires_admin(client, site, role):
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    waiting = wrapper(site, moved=True)
    before = _tree(waiting)
    response = client.post(
        WRAPPERS + f"/{waiting.name}/put-back", headers=post_headers(role), json={}
    )
    assert response.status_code == 403
    assert response.json()["detail"]["error"] == "forbidden"
    assert _tree(waiting) == before
    assert not site.source.exists()


def test_t7_admin_put_back_is_idempotent(client, site):
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    url = WRAPPERS + f"/{waiting.name}/put-back"
    response = client.post(url, headers=post_headers("admin"), json={})
    assert response.status_code == 200, response.text
    assert response.json()["status"] == "put-back"
    assert response.json()["listing"] == []
    assert _tree(site.source) == before
    assert not waiting.exists()
    again = client.post(url, headers=post_headers("admin"), json={})
    assert again.status_code == 200
    assert again.json()["status"] == "nothing"


def test_t7_wrapper_get_requires_viewer(client):
    response = client.get(WRAPPERS, headers=auth_headers("unknown"))
    assert response.status_code == 403
    assert response.json()["detail"]["error"] == "forbidden"


def test_r3_route_cleanup_failure_reports_put_back(client, site, monkeypatch):
    """The administrator sees a successful delivery move when wrapper cleanup fails."""
    from tests.test_adoption_wrappers import wrapper
    from tests.test_intake_adopt import _tree

    before = _tree(site.source)
    waiting = wrapper(site, moved=True)

    def fail_cleanup(*args, **kwargs):
        raise OSError("cleanup denied")

    url = WRAPPERS + f"/{waiting.name}/put-back"
    with monkeypatch.context() as patch:
        patch.setattr(adopt, "_remove_wrapper", fail_cleanup)
        response = client.post(url, headers=post_headers("admin"), json={})
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["status"] == "put-back"
    assert result["line"] == (
        f"Delivery put back at {site.source}. The holding folder {waiting.name} "
        "could not be removed: cleanup denied"
    )
    assert str(waiting) in "\n".join(result["listing"])
    assert _tree(site.source) == before
    assert not (waiting / "data").exists()
    again = client.post(url, headers=post_headers("admin"), json={})
    assert again.status_code == 200, again.text
    assert again.json()["status"] == "removed"
    assert _tree(site.source) == before


def test_r4_route_lock_exit_after_move_reports_put_back(client, site, monkeypatch):
    """The route keeps the successful move and appends the lock-release diagnostic."""
    from tests.test_adoption_wrappers import fail_put_back_lock_exit, wrapper
    from tests.test_intake_adopt import _tree

    before = _tree(site.source)
    waiting = wrapper(site, moved=True)
    with monkeypatch.context() as patch:
        fail_put_back_lock_exit(patch)
        response = client.post(
            WRAPPERS + f"/{waiting.name}/put-back", headers=post_headers("admin"), json={}
        )
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["status"] == "put-back"
    assert result["line"] == (
        f"Delivery put back at {site.source}\n"
        "Releasing the put-back lock reported an error: lock exit failed"
    )
    assert result["listing"] == []
    assert _tree(site.source) == before
    assert not waiting.exists()
