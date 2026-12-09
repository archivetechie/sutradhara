"""U4-8 exposed-delivery recovery through the real Receive queue.

HTTP execution belongs to the supervisor; the sandbox collects these tests.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager

from sutradhara import intake_adopt as adopt
from sutradhara.api import receive_queue as queue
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
