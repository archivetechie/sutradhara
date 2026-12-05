"""DELIV-S2: share Receive continuity through the production activity endpoint.

The base run separates missing share rows from independent absence/nonmutation
controls. Generated folders use the production BagIt and progress writers.
"""

from __future__ import annotations

import datetime as dt
import errno
import json
import os
import shutil
import stat
import sys
import threading
import traceback
from collections import deque
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, func, select
from sqlalchemy.orm import Session
from sqlalchemy.sql import operators, visitors
from sqlalchemy.sql.selectable import CompoundSelect, Select, Subquery

from sutradhara import intake_adopt as adopt
from sutradhara import intake_watch
from sutradhara.api import activity
from sutradhara.api import routes_incoming as incoming
from sutradhara.catalog.models import Base, Intake
from sutradhara.intake_watch import TERMINAL_MARKERS
from sutradhara.verification_progress import (
    read_verification_progress,
    write_verification_progress,
)
from sutradhara_receive.core import bag_info_text
from tests.api.conftest import auth_headers, make_api_app
from tests.api.test_activity_route import _insert_intake
from tests.api.test_delivery_journey import _catalogue_snapshot, _receive_events
from tests.api.test_incoming_routes import adopt_site as adopt_site
from tests.api.test_incoming_routes import adopt_template as adopt_template
from tests.api.test_incoming_routes import app as app
from tests.api.test_incoming_routes import call_thread, post, receive_body
from tests.api.test_incoming_routes import client as client
from tests.api.test_incoming_routes import site as site
from tests.test_receive_started_at import _sentinel_time, _start, _watch

NOW = dt.datetime(2026, 12, 4, 12, tzinfo=dt.UTC)
ADOPTION = NOW + dt.timedelta(seconds=17, microseconds=123456)
ID = "20261204-ada-001"
OTHER = "20261204-ada-healthy"
CURRENT = "/api/ui/intake-adoptions/current"
FAILURE = {
    "code": "adoption_failed",
    "reason": "Receiving stopped; the delivery may or may not be in the receiving area. None of the folder's own files were deleted.",
    "next_action": "Tell the archive administrator before receiving it again.",
}
CHECK_FAILURE = {
    "code": "receive_check_failed",
    "reason": "The second check of this delivery failed; it is retried automatically.",
    "next_action": "If it keeps failing, ask the archive administrator.",
}


@pytest.fixture
def world(api_engine, tmp_path, monkeypatch):
    root = tmp_path / "landing"
    root.mkdir()
    monkeypatch.setenv("SUTRA_RECEIVE_LANDING_ROOT", str(root))
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    app = make_api_app(api_engine)
    app.state.activity_now = NOW
    with TestClient(app, headers=auth_headers("viewer")) as client:
        yield app, client, root, api_engine


def feed(client, **params):
    response = client.get("/api/activity", params=params)
    assert response.status_code == 200, response.text
    return response.json()


def rows(client, **params):
    return feed(client, **params)["intakes"]


def plant(root, identifier=ID, *, state="running", labels=None, created=NOW):
    child = root / identifier
    child.mkdir()
    metadata = {
        "Source-Kind": "share",
        "Intake-Id": identifier,
        "Label": "Batch",
        "Operator": "ada",
        "Artifact-Class": "original",
    }
    if labels is not None:
        for key, value in labels.items():
            if value is None:
                metadata.pop(key, None)
            else:
                metadata[key] = value
    (child / "bag-info.txt").write_text(bag_info_text(metadata), encoding="utf-8")
    (child / "intake.json").write_text(
        json.dumps(
            {
                "intake_id": identifier,
                "status": "complete",
                "bag_profile": adopt.BAG_PROFILE,
                "created_at": created.isoformat(),
            }
        )
        + "\n",
        encoding="utf-8",
    )
    write_verification_progress(child, state=state, bytes_verified=4, bytes_total=14)
    return child


def expected(
    identifier=ID,
    *,
    check=2,
    failed=False,
    started=NOW.isoformat(),
    label="Batch",
    operator="ada",
    artifactclass="original",
    done=4,
    total=14,
    completed=None,
):
    attempt = failed and check == 1
    return {
        "intakeId": identifier,
        "batchLabel": label,
        "sourceLabel": "share",
        "deviceId": None,
        "operator": operator,
        "artifactclass": artifactclass,
        "status": "receive_failed" if attempt else "check_failed" if failed else "verifying",
        "startedAt": started,
        "completedAt": completed,
        "bytesTotal": None if attempt else total,
        "bytesReceived": None,
        "errors": [],
        "journeyStage": "needs_attention" if failed else "checking",
        "checkPass": check,
        "progress": None
        if failed
        else {
            "bytesReceived": None,
            "bytesTotal": None,
            "verificationBytesVerified": done,
            "verificationBytesTotal": total,
        },
        "attention": FAILURE if attempt else CHECK_FAILURE if failed else None,
    }


def memory(app, identifier=ID, *, failures=()):
    state = app.state.incoming
    with state.state_lock:
        state.current = (
            None
            if identifier is None
            else {
                "token": object(),
                "started": True,
                "folder_id": "Selected",
                "name": "Live",
                "intake_id": identifier,
                "operator": "ada",
                "artifactclass": "original",
                "started_at": NOW.isoformat(),
                "bytes_done": 4,
                "bytes_total": 14,
            }
        )
        state.failed = deque(
            (
                {
                    "intake_id": key,
                    "name": "Failed",
                    "operator": "ada",
                    "artifactclass": "original",
                    "started_at": NOW.isoformat(),
                    "failed_at": (NOW + dt.timedelta(seconds=index)).isoformat(),
                }
                for index, key in enumerate(failures)
            ),
            maxlen=20,
        )


def owner(engine, identifier=ID):
    with Session(engine) as session, session.begin():
        session.add(
            Intake(
                intake_id=identifier,
                operator="ada",
                source_kind="share",
                artifactclass="s-masters",
                label="Owned",
            )
        )


def grpc(engine, root, identifier=ID, *, age=0, state="committed"):
    _insert_intake(
        engine,
        root,
        intake_id=identifier,
        created_at=NOW - dt.timedelta(days=age),
        state=state,
        device_id="test-device",
        card_id="test-card",
    )


def callback_spy(monkeypatch):
    real = adopt.adopt_intake
    calls, published = [], []

    def delegate(*args, **kwargs):
        calls.append(dict(kwargs))
        callback = kwargs.get("minted")
        if callback is not None:

            def minted(*args, **kwargs):
                published.append(args[0])
                callback(*args, **kwargs)

            kwargs["minted"] = minted
        return real(*args, **kwargs)

    monkeypatch.setattr(adopt, "adopt_intake", delegate)
    return calls, published


@contextmanager
def paused_hash(monkeypatch, *, fail=False):
    """Pause only after the real hasher has reported positive progress."""
    entered, release = threading.Event(), threading.Event()
    real_hash = adopt.hash_payload_tree

    def hashing(path, *, progress=None, **kwargs):
        def paused(done, total):
            if progress is not None:
                progress(done, total)
            if done > 0 and not entered.is_set():
                entered.set()
                assert release.wait(12)

        result = real_hash(path, progress=paused, **kwargs)
        if fail:
            raise OSError("injected hash failure after mint")
        return result

    monkeypatch.setattr(adopt, "hash_payload_tree", hashing)
    try:
        yield entered, release
    finally:
        release.set()


def pin_clocks(monkeypatch, *, adoption=ADOPTION, reservation=NOW):
    """Pin independent clock reads; never obtain the expected start from the callback."""

    class Pinned(dt.datetime):
        @classmethod
        def now(cls, tz=None):
            return adoption

    monkeypatch.setattr(
        adopt, "dt", SimpleNamespace(UTC=dt.UTC, timedelta=dt.timedelta, datetime=Pinned)
    )
    monkeypatch.setattr(incoming, "_now", lambda: reservation)


def observe_gets(engine, root, proofs, read):
    """Save complete row values and delivery-tree snapshots while writers are paused."""
    before = _catalogue_snapshot(engine), files_snapshot(root)
    result = read()
    after = _catalogue_snapshot(engine), files_snapshot(root)
    proofs.append((before, after))
    return result


def adoption_starts(client):
    """Collect all three identified live views before allowing adoption to continue."""
    live = rows(client)
    assert len(live) == 1
    current = client.get(CURRENT).json()["adoption"]
    listing = client.get("/api/ui/incoming-folders").json()["adoption"]
    identifier = live[0]["intakeId"]
    assert current["intake_id"] == listing["intake_id"] == identifier
    return identifier, {
        "live": live[0]["startedAt"],
        "current": current["started_at"],
        "listing": listing["started_at"],
    }


def catalogue_starts(client, identifier):
    """Keep absent events visible to the aggregate comparison on both GETs."""
    listing = client.get("/api/ui/intakes").json()["intakes"]
    detail = client.get(f"/api/ui/intakes/{identifier}").json()
    events = {
        "catalogue-list": _receive_events(
            next(row for row in listing if row["intake_id"] == identifier)
        ),
        "catalogue-detail": _receive_events(detail),
    }
    assert all(len(starts) <= 1 for starts in events.values()), events
    return {route: starts[0] if starts else None for route, starts in events.items()}


def finish_share_watch(site, monkeypatch, identifier, proofs):
    """Use the locking CLI watcher and a fresh API app after its real running write."""
    entered, release = threading.Event(), threading.Event()
    real_write = intake_watch._VerificationProgressWriter.write

    def write(writer, state, verified, total):
        real_write(writer, state, verified, total)
        if state == "running" and writer.intake_dir.name == identifier and not entered.is_set():
            written = read_verification_progress(writer.intake_dir)
            assert written is not None
            assert written.state == "running"
            assert (written.bytes_verified, written.bytes_total) == (verified, total)
            entered.set()
            assert release.wait(12)

    fresh = make_api_app(site.engine)
    fresh.state.activity_now = ADOPTION + dt.timedelta(minutes=1)
    assert fresh.state.incoming.share_receive() == {"live": None, "failed": []}
    with monkeypatch.context() as patch:
        patch.setattr(intake_watch._VerificationProgressWriter, "write", write)
        with call_thread(lambda: _watch(site.landing, site.previews)) as output:
            try:
                assert entered.wait(10), "the CLI watcher did not publish running progress"
                with TestClient(fresh, headers=auth_headers("viewer")) as client:
                    pass2 = observe_gets(site.engine, site.landing, proofs, lambda: rows(client))
                assert len(pass2) == 1
                assert pass2[0]["intakeId"] == identifier
                assert pass2[0]["checkPass"] == 2
                assert pass2[0]["status"] == "verifying"
            finally:
                release.set()
    assert [event["event"] for event in output[0]] == ["intake-registered"]
    with TestClient(fresh, headers=auth_headers("viewer")) as client:
        catalogue = observe_gets(
            site.engine, site.landing, proofs, lambda: catalogue_starts(client, identifier)
        )
    return {"pass2": pass2[0]["startedAt"], **catalogue}


def assert_start_observations(label, observations, expected):
    """Report every observed instant together, including missing catalogue events."""
    parsed = {
        name: dt.datetime.fromisoformat(value) if value is not None else None
        for name, value in observations.items()
    }
    targets = expected if isinstance(expected, dict) else dict.fromkeys(parsed, expected)
    mismatches = {name: value for name, value in parsed.items() if value != targets[name]}
    print(
        f"DELIV_S3_{label}",
        {"observations": parsed, "expected": expected, "mismatches": mismatches},
    )
    assert not mismatches, f"{label}: {len(mismatches)} start mismatches: {mismatches}"


def test_s3_ta_one_start_through_catalogue(client, site, monkeypatch):
    """Report six API starts plus sentinel and column against adoption's instant."""
    pin_clocks(monkeypatch)
    body = receive_body(client, site)
    proofs = []
    with (
        paused_hash(monkeypatch) as (entered, release),
        call_thread(lambda: post(client, body)) as output,
    ):
        try:
            assert entered.wait(10)
            identifier, observations = observe_gets(
                site.engine, site.landing, proofs, lambda: adoption_starts(client)
            )
        finally:
            release.set()
    assert output[0].json()["status"] == "adopted"
    observations.update(finish_share_watch(site, monkeypatch, identifier, proofs))
    observations["sentinel"] = _sentinel_time(site.landing / identifier).isoformat()
    stored = _start(site.engine, identifier)
    observations["stored"] = stored.isoformat() if stored is not None else None
    assert len(observations) == 8
    assert all(before == after for before, after in proofs), "GETs changed rows or delivery files"
    assert_start_observations("TA", observations, ADOPTION)


def test_t1a_live_id_and_single_callback(client, site, monkeypatch):
    body = receive_body(client, site)
    calls, published = callback_spy(monkeypatch)
    with (
        paused_hash(monkeypatch) as (entered, release),
        call_thread(lambda: post(client, body)) as out,
    ):
        try:
            assert entered.wait(10)
            live = rows(client)
            assert len(live) == 1, "T1(a): live share id missing"
            slot = client.get(CURRENT).json()["adoption"]
            assert set(slot) == {
                "folder_id",
                "name",
                "started_at",
                "bytes_done",
                "bytes_total",
                "intake_id",
            }
            assert slot["bytes_done"] > 0
            assert live == [
                expected(
                    slot["intake_id"],
                    check=1,
                    label=body["name"],
                    started=slot["started_at"],
                    done=slot["bytes_done"],
                    total=14,
                )
            ]
        finally:
            release.set()
    result = out[0].json()
    assert result["status"] == "adopted"
    assert result["intake_id"] == live[0]["intakeId"]
    assert len(calls) == 1
    assert published == [result["intake_id"]]


@pytest.mark.parametrize("refusal", ["name_taken", "folder_changed"])
def test_t1b_admission_refusal_does_not_publish(client, site, monkeypatch, refusal):
    body = receive_body(client, site)
    calls, published = callback_spy(monkeypatch)
    if refusal == "name_taken":
        with Session(site.engine) as session, session.begin():
            session.add(
                Intake(
                    intake_id="held-name",
                    operator="ada",
                    source_kind="share",
                    artifactclass="original",
                    label=body["name"],
                )
            )
    else:
        real_inspect = adopt.inspect_folder
        changed = []

        def inspect(*args, **kwargs):
            result = real_inspect(*args, **kwargs)
            if not changed:
                (site.source / "late.txt").write_bytes(b"arrived after inspection")
                changed.append(True)
            return result

        monkeypatch.setattr(adopt, "inspect_folder", inspect)
    result = post(client, body).json()
    assert result == {"status": "refused", **incoming._refusal(refusal)}
    assert published == []
    if refusal == "folder_changed":
        assert len(calls) == 1, "real adoption revision check must be reached"


def test_t1c_failed_hash_and_retry(client, site, app, monkeypatch):
    pin_clocks(monkeypatch)
    body = receive_body(client, site)
    calls, published = callback_spy(monkeypatch)
    with (
        paused_hash(monkeypatch, fail=True) as (entered, release),
        call_thread(lambda: post(client, body)) as out,
    ):
        try:
            assert entered.wait(10)
            live = rows(client)
            assert len(live) == 1, "T1(c): live share id missing"
        finally:
            release.set()
    assert out[0].json() == {"status": "failed", **FAILURE}
    assert client.get(CURRENT).json()["adoption"] is None
    failed = app.state.incoming.share_receive()["failed"][0]
    failed_rows = rows(client)
    assert failed_rows == [
        expected(
            live[0]["intakeId"],
            check=1,
            failed=True,
            label=body["name"],
            started=live[0]["startedAt"],
            completed=failed["failed_at"],
        )
    ]
    assert post(client, body).json() == {"status": "failed", **FAILURE}
    assert len(calls) == 2
    assert len(published) == 2
    assert_start_observations(
        "T1c", {"live": live[0]["startedAt"], "failed": failed_rows[0]["startedAt"]}, ADOPTION
    )


def test_t1d_exposed_failure_resolves_to_pass2(client, site, app, monkeypatch):
    pin_clocks(monkeypatch)
    body = receive_body(client, site)
    real_move, real_stat = adopt._rename, adopt._lstat
    exposed = []

    def move(src, dst):
        real_move(src, dst)
        if dst.parent == site.landing and not dst.name.startswith("."):
            exposed.append(dst)

    def lstat(path):
        found = real_stat(path)
        if exposed and Path(path) == exposed[0]:
            values = list(found)
            values[1] += 1
            return os.stat_result(values)
        return found

    monkeypatch.setattr(adopt, "_rename", move)
    monkeypatch.setattr(adopt, "_lstat", lstat)
    with (
        paused_hash(monkeypatch) as (entered, release),
        call_thread(lambda: post(client, body)) as output,
    ):
        try:
            assert entered.wait(10)
            live = rows(client)
            assert len(live) == 1
        finally:
            release.set()
    assert output[0].json() == {"status": "failed", **FAILURE}
    initial = rows(client)
    assert len(initial) == 1, "T1(d): initial failure missing"
    assert initial[0]["status"] == "receive_failed"
    assert initial[0]["intakeId"] == exposed[0].name
    write_verification_progress(exposed[0], state="running", bytes_verified=4, bytes_total=14)
    second = rows(client)
    assert len(second) == 1
    assert second[0]["intakeId"] == initial[0]["intakeId"]
    assert second[0]["checkPass"] == 2
    assert second[0]["status"] == "verifying"
    assert_start_observations(
        "T1d",
        {
            "live": live[0]["startedAt"],
            "failed": initial[0]["startedAt"],
            "sentinel": _sentinel_time(exposed[0]).isoformat(),
            "pass2": second[0]["startedAt"],
        },
        ADOPTION,
    )


def test_t1e_republished_id_removes_old_failure(client, site, app, monkeypatch):
    body = receive_body(client, site)
    monkeypatch.setattr(adopt, "_mint_intake_id", lambda *args: ID)
    original_hash = adopt.hash_payload_tree

    def fail(*args, **kwargs):
        raise OSError("post-mint failure")

    monkeypatch.setattr(adopt, "hash_payload_tree", fail)
    assert post(client, body).json() == {"status": "failed", **FAILURE}
    first = rows(client)
    assert len(first) == 1, "T1(e): initial failure missing"
    assert first[0]["status"] == "receive_failed"
    assert first[0]["intakeId"] == ID
    first_time = first[0]["completedAt"]
    monkeypatch.setattr(adopt, "hash_payload_tree", original_hash)
    with (
        paused_hash(monkeypatch, fail=True) as (entered, release),
        call_thread(lambda: post(client, body)) as out,
    ):
        try:
            assert entered.wait(10)
            snapshot = app.state.incoming.share_receive()
            assert snapshot["live"]["intake_id"] == ID
            assert snapshot["failed"] == []
        finally:
            release.set()
    assert out[0].json() == {"status": "failed", **FAILURE}
    failed = app.state.incoming.share_receive()["failed"]
    assert len(failed) == 1
    assert failed[0]["intake_id"] == ID
    assert failed[0]["failed_at"] > first_time


def test_t1e_successful_retry_has_its_own_start(client, site, app, monkeypatch):
    """A reused id publishes a new attempt instant and carries it through real registration."""
    # Both attempts must stay on the forced ID's 4 December day.
    monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "UTC")
    pin_clocks(monkeypatch)
    body = receive_body(client, site)
    monkeypatch.setattr(adopt, "_mint_intake_id", lambda *args: ID)
    real_hash = adopt.hash_payload_tree

    def fail(*args, **kwargs):
        raise OSError("first attempt fails after publication")

    monkeypatch.setattr(adopt, "hash_payload_tree", fail)
    assert post(client, body).json() == {"status": "failed", **FAILURE}
    first = rows(client)
    assert len(first) == 1
    assert first[0]["status"] == "receive_failed"
    assert first[0]["intakeId"] == ID
    first_start = first[0]["startedAt"]
    monkeypatch.setattr(adopt, "hash_payload_tree", real_hash)
    retry_start = ADOPTION + dt.timedelta(seconds=20)
    pin_clocks(monkeypatch, adoption=retry_start, reservation=NOW + dt.timedelta(seconds=5))
    proofs = []
    with (
        paused_hash(monkeypatch) as (entered, release),
        call_thread(lambda: post(client, body)) as output,
    ):
        try:
            assert entered.wait(10)
            identifier, observations = observe_gets(
                site.engine, site.landing, proofs, lambda: adoption_starts(client)
            )
            snapshot = app.state.incoming.share_receive()
            assert identifier == snapshot["live"]["intake_id"] == ID
            assert snapshot["failed"] == []
            observations["snapshot"] = snapshot["live"]["started_at"]
        finally:
            release.set()
    assert output[0].json()["status"] == "adopted"
    observations.update(finish_share_watch(site, monkeypatch, ID, proofs))
    observations["sentinel"] = _sentinel_time(site.landing / ID).isoformat()
    observations["stored"] = _start(site.engine, ID).isoformat()
    assert all(before == after for before, after in proofs)
    # One report retains both attempts even when the first instant is wrong at the base.
    assert_start_observations(
        "T1e",
        {"first-failure": first_start, **observations},
        {"first-failure": ADOPTION, **dict.fromkeys(observations, retry_start)},
    )


def test_t1f_twenty_newest_failures(client, site, app, monkeypatch):
    pin_clocks(monkeypatch, adoption=ADOPTION + dt.timedelta(seconds=21))
    body = receive_body(client, site)
    identifiers = [f"20261204-ada-{index:03d}" for index in range(21)]
    draws = iter(identifiers)
    monkeypatch.setattr(adopt, "_mint_intake_id", lambda *args: next(draws))

    def fail(*args, **kwargs):
        raise OSError("post-mint failure")

    monkeypatch.setattr(adopt, "hash_payload_tree", fail)
    assert post(client, body).json() == {"status": "failed", **FAILURE}
    first = rows(client)
    assert len(first) == 1, "T1(f): initial failure missing"
    assert first[0]["status"] == "receive_failed"
    assert first[0]["intakeId"] == identifiers[0]
    for index in range(1, 21):
        # Adoption starts run backwards; failures run forwards. The API sorts by failure.
        pin_clocks(
            monkeypatch,
            adoption=ADOPTION + dt.timedelta(seconds=21 - index),
            reservation=NOW + dt.timedelta(seconds=index),
        )
        assert post(client, body).json() == {"status": "failed", **FAILURE}
    failed = app.state.incoming.share_receive()["failed"]
    assert [entry["intake_id"] for entry in failed] == identifiers[1:]
    actual = rows(client)
    assert [row["intakeId"] for row in actual] == list(reversed(identifiers[1:]))
    assert len(actual) == 20
    assert all(row["status"] == "receive_failed" for row in actual)


@pytest.mark.parametrize(
    ("kind", "state"),
    [
        pytest.param("normal", "running", id="running"),
        pytest.param("normal", "failed", id="failed"),
        pytest.param("nullable", "running", id="nullable"),
        pytest.param("off-day", "running", id="off-day"),
        pytest.param("stale", "running", id="stale"),
        pytest.param("notes", "running", id="notes"),
        pytest.param("nullable", "failed", id="nullable-failed"),
        pytest.param("off-day", "failed", id="off-day-failed"),
        pytest.param("stale", "failed", id="stale-failed"),
        pytest.param("notes", "failed", id="notes-failed"),
        pytest.param("missing", "running", id="missing-running"),
        pytest.param("missing", "failed", id="missing-failed"),
    ],
)
def test_t2_positive_rows(world, kind, state):
    app, client, root, engine = world
    assert app.state.incoming.share_receive() == {"live": None, "failed": []}
    identifier = "notes" if kind == "notes" else ID
    labels = (
        {key: None for key in ("Label", "Operator", "Artifact-Class")}
        if kind == "nullable"
        else None
    )
    child = plant(
        root,
        identifier,
        state=state,
        labels=labels,
        created=NOW - dt.timedelta(days=1) if kind == "off-day" else NOW,
    )
    if kind == "missing":
        (child / "intake.json").unlink()
    if kind == "stale":
        path = child / ".verification-progress.json"
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["updatedAt"] = (NOW - dt.timedelta(days=30)).isoformat()
        path.write_text(json.dumps(payload), encoding="utf-8")
    proofs = []
    actual = observe_gets(engine, root, proofs, lambda: rows(client, days=1))
    assert all(before == after for before, after in proofs)
    assert len(actual) == 1, "T2 positive: share row missing"
    assert actual == [
        expected(
            identifier,
            failed=state == "failed",
            started=None if kind in {"off-day", "notes", "missing"} else NOW.isoformat(),
            **(
                {"label": None, "operator": None, "artifactclass": None}
                if kind == "nullable"
                else {}
            ),
        )
    ]


ABSENT = [
    "completed",
    "no-bag",
    "no-source",
    "non-share",
    "wrong-id",
    *TERMINAL_MARKERS,
    "intake-owner",
    "grpc-owner",
    "hidden",
    "symlink",
    "old-grpc",
]


@pytest.mark.parametrize("kind", ABSENT)
def test_t2_absence_controls(world, kind):
    _, client, root, engine = world
    identifier = ".hidden" if kind == "hidden" else ID
    child = plant(root, identifier)
    if kind == "completed":
        write_verification_progress(child, state="completed", bytes_verified=14, bytes_total=14)
    elif kind == "no-bag":
        (child / "bag-info.txt").unlink()
    elif kind in {"no-source", "non-share", "wrong-id"}:
        labels = (
            {"Source-Kind": "device"}
            if kind == "non-share"
            else {"Source-Kind": None}
            if kind == "no-source"
            else {"Intake-Id": "different"}
        )
        shutil.rmtree(child)
        plant(root, identifier, labels=labels)
    elif kind in TERMINAL_MARKERS:
        (child / kind).write_text("{}", encoding="utf-8")
    elif kind == "intake-owner":
        owner(engine, identifier)
    elif kind in {"grpc-owner", "old-grpc"}:
        grpc(engine, root, identifier, age=20 if kind == "old-grpc" else 0)
    elif kind == "symlink":
        target = child.rename(root.parent / "outside")
        child.symlink_to(target, target_is_directory=True)
    actual = rows(client)
    assert all(row["sourceLabel"] != "share" for row in actual)
    if kind == "grpc-owner":
        assert [row["intakeId"] for row in actual] == [identifier]
    else:
        assert actual == []


def test_t2g_grpc_new_wire_keys(world):
    _, client, root, engine = world
    plant(root)
    grpc(engine, root)
    actual = rows(client)
    assert len(actual) == 1
    assert "checkPass" in actual[0]
    assert actual[0]["checkPass"] is None
    assert actual[0]["attention"] is None


@pytest.mark.parametrize(
    ("damage", "state"),
    [
        pytest.param(damage, state, id=damage if state == "running" else f"{damage}-failed")
        for damage in (
            "no-bag",
            "overflow-sidecar",
            "array-sentinel",
            "deep-sentinel",
            "overflow-start",
            "fifo-sidecar",
            "fifo-bag",
            "fifo-sentinel",
        )
        for state in ("running", "failed")
    ],
)
def test_t2_damaged_child_keeps_healthy_sibling(world, monkeypatch, caplog, damage, state):
    app, client, root, engine = world
    assert app.state.incoming.share_receive() == {"live": None, "failed": []}
    identifier = "00010101-ada-001" if damage == "overflow-start" else ID
    bad = plant(
        root,
        identifier,
        state=state,
        created=dt.datetime(1, 1, 1, tzinfo=dt.UTC) if damage == "overflow-start" else NOW,
    )
    plant(root, OTHER)
    attempted = []
    path = bad / (
        ".verification-progress.json"
        if "sidecar" in damage
        else "bag-info.txt"
        if "bag" in damage
        else "intake.json"
    )
    if damage.startswith("fifo"):
        path.unlink()
        os.mkfifo(path)
        real_open = Path.open

        def guarded_open(candidate, *args, **kwargs):
            if candidate == path:
                attempted.append(candidate)
            assert candidate != path, f"attempted FIFO read: {candidate}"
            return real_open(candidate, *args, **kwargs)

        monkeypatch.setattr(Path, "open", guarded_open)
        # The native bag reader opens outside Path.open, so guard its entry too.
        from sutradhara_receive import core

        real_bag = core.read_bag_info

        def guarded_bag(candidate):
            if Path(candidate) == path:
                attempted.append(Path(candidate))
            assert Path(candidate) != path, "attempted native FIFO read"
            return real_bag(candidate)

        if hasattr(activity, "read_bag_info"):
            monkeypatch.setattr(activity, "read_bag_info", guarded_bag)
    elif damage == "no-bag":
        path.unlink()
    elif damage == "overflow-sidecar":
        path.write_text('{"bytesTotal":1e309}', encoding="utf-8")
    elif damage == "array-sentinel":
        path.write_text("[]", encoding="utf-8")
    elif damage == "deep-sentinel":
        path.write_text("[" * 2000 + "0" + "]" * 2000, encoding="utf-8")
    elif damage == "overflow-start":
        # A UTC start on the id's day underflows when converted one hour west.
        monkeypatch.setenv("SUTRA_WINDOW_TIMEZONE", "Etc/GMT+1")
        caplog.set_level("DEBUG", logger=activity.__name__)
    proofs = []
    actual = observe_gets(engine, root, proofs, lambda: rows(client))
    assert all(before == after for before, after in proofs)
    by_id = {row["intakeId"]: row for row in actual}
    assert OTHER in by_id, "T2 damage: healthy sibling missing"
    assert by_id[OTHER] == expected(OTHER)
    assert attempted == [], "a guarded reader attempted to open the FIFO"
    if damage in {"no-bag", "overflow-sidecar", "fifo-sidecar", "fifo-bag"}:
        assert identifier not in by_id
    else:
        assert by_id[identifier] == expected(identifier, failed=state == "failed", started=None)
    if damage == "overflow-start":
        errors = [
            record.exc_info
            for record in caplog.records
            if record.name == activity.__name__
            and record.args == (bad,)
            and record.exc_info
            and isinstance(record.exc_info[1], OverflowError)
        ]
        assert len(errors) == 1, "the real sentinel zone conversion must overflow"
        assert any(
            frame.name == "_sentinel_receive_start" and "parsed.astimezone(zone)" in frame.line
            for frame in traceback.extract_tb(errors[0][2])
        )


def test_t2l_marker_lookup_errors_are_indeterminate(world, monkeypatch, caplog):
    app, client, root, _ = world
    plant(root, OTHER)
    plant(root)
    keep, terminal = "memory-keep", "memory-terminal"
    memory(app, keep, failures=(terminal,))
    for identifier in (keep, terminal):
        (root / identifier).mkdir()
    (root / terminal / TERMINAL_MARKERS[1]).write_text("{}", encoding="utf-8")
    assert OTHER in {row["intakeId"] for row in rows(client)}, "T2(l): healthy sibling missing"
    real_stat = Path.stat
    fired = set()
    injected, received = {}, {}
    real_debug = activity.logger.debug

    def handler(message, *args, **kwargs):
        if message == "indeterminate share marker at %s" and kwargs.get("exc_info"):
            identifier = args[0].parent.name
            error = sys.exc_info()[1]
            if identifier in injected and error is injected[identifier]:
                received[identifier] = error
        return real_debug(message, *args, **kwargs)

    def loop(path, *args, **kwargs):
        if path.parent.name in {ID, keep, terminal} and path.name == TERMINAL_MARKERS[0]:
            fired.add(path.parent.name)
            error = OSError(errno.ELOOP, "loop", str(path))
            injected[path.parent.name] = error
            raise error
        return real_stat(path, *args, **kwargs)

    caplog.set_level("DEBUG", logger=activity.__name__)
    monkeypatch.setattr(activity.logger, "debug", handler)
    monkeypatch.setattr(Path, "stat", loop)
    actual = {row["intakeId"]: row for row in rows(client)}
    assert OTHER in actual
    assert ID not in actual
    assert keep in actual
    assert terminal not in actual
    assert fired == {ID, keep, terminal}
    assert set(received) == {ID, keep, terminal}
    assert received == injected, "each marker error must reach its own handler"
    handled = [record.exc_info[1] for record in caplog.records if record.exc_info]
    assert any(isinstance(exc, OSError) and exc.errno == errno.ELOOP for exc in handled)


def test_t2l_directory_identity_errors_at_all_steps(world, monkeypatch, caplog):
    """One shared lstat helper: opening, positive closing and final absent closing."""
    app, client, root, _ = world
    plant(root, OTHER)
    assert OTHER in {row["intakeId"] for row in rows(client)}, "T2(l): healthy sibling missing"
    # Separate ids in one GET exercise the shared helper's disk and memory dispositions.
    cases = {
        "open2": (1, 0),
        "close6": (2, 1),
        "close7a": (2, 2),
        "absent7a": (2, 0),
        "close8": (4, 3),
        "open8": (2, 0),
    }
    for identifier in cases:
        if identifier == "open8":
            (root / identifier).mkdir()
        else:
            plant(root, identifier)
    memory(app, "open8", failures=("close6", "close7a", "close8", "memory-unaffected"))
    real_lstat, real_stat = Path.lstat, Path.stat
    directory_calls, marker_rounds, fired = {}, {}, set()
    injected, received = {}, {}
    real_debug = activity.logger.debug
    handlers = {
        "open2": "failed to identify share directory %s",
        "close6": "failed share marker identity at %s",
        "close7a": "failed final share directory check at %s",
        "absent7a": "failed final share directory check at %s",
        "close8": "failed memory share directory check at %s",
        "open8": "failed memory share directory check at %s",
    }

    def handler(message, *args, **kwargs):
        if args and isinstance(args[0], Path) and kwargs.get("exc_info"):
            path = args[0]
            error = sys.exc_info()[1]
            if (
                path.parent == root
                and path.name in injected
                and message == handlers[path.name]
                and error is injected[path.name]
            ):
                received[path.name] = error
        return real_debug(message, *args, **kwargs)

    def directory(path, *args, **kwargs):
        if path.parent == root and path.name in cases:
            count = directory_calls.get(path.name, 0) + 1
            directory_calls[path.name] = count
            if count == cases[path.name][0]:
                fired.add(path.name)
                error = OSError(errno.ELOOP, "loop", str(path))
                injected[path.name] = error
                raise error
        return real_lstat(path, *args, **kwargs)

    def marker(path, *args, **kwargs):
        if path.parent.name in cases and path.name in TERMINAL_MARKERS:
            if path.name == TERMINAL_MARKERS[0]:
                marker_rounds[path.parent.name] = marker_rounds.get(path.parent.name, 0) + 1
                if marker_rounds[path.parent.name] == cases[path.parent.name][1]:
                    return os.stat_result((stat.S_IFREG, 0, 0, 1, 0, 0, 0, 0, 0, 0))
            raise FileNotFoundError(str(path))
        return real_stat(path, *args, **kwargs)

    caplog.set_level("DEBUG", logger=activity.__name__)
    monkeypatch.setattr(activity.logger, "debug", handler)
    monkeypatch.setattr(Path, "lstat", directory)
    monkeypatch.setattr(Path, "stat", marker)
    raw = rows(client)
    assert sum(row["intakeId"] == "close8" for row in raw) == 1
    actual = {row["intakeId"]: row for row in raw}
    assert OTHER in actual
    assert fired == set(cases)
    assert set(received) == set(cases)
    assert received == injected, "each directory error must reach its step handler"
    assert "open2" not in actual
    assert "absent7a" not in actual
    assert actual["open8"]["checkPass"] == 1
    assert actual["close6"]["status"] == "receive_failed"
    assert actual["close7a"]["status"] == "receive_failed"
    assert actual["close8"] == expected("close8", started=None)
    handled = [record.exc_info[1] for record in caplog.records if record.exc_info]
    assert sum(isinstance(exc, OSError) and exc.errno == errno.ELOOP for exc in handled) >= len(
        cases
    )


def test_t2m_501_candidates_bound_and_both_owner_tables(world, tmp_path, monkeypatch):
    """Check every ownership execution before crediting its ids to either table."""
    app, client, root, engine = world
    identifiers = [f"20261204-ada-{index:04d}" for index in range(501)]
    for identifier in identifiers:
        plant(root, identifier)
    with Session(engine) as session, session.begin():
        session.add_all(
            [
                Intake(
                    intake_id=identifier,
                    operator="ada",
                    source_kind="share",
                    artifactclass="s-masters",
                )
                for identifier in identifiers[:499]
            ]
        )
    grpc(engine, root, identifiers[499], age=20)
    statements = []
    ownership_active = False
    real_owned = activity._owned_share_ids

    def ownership(*args, **kwargs):
        nonlocal ownership_active
        ownership_active = True
        try:
            return real_owned(*args, **kwargs)
        finally:
            ownership_active = False

    def observe(conn, cursor, statement, parameters, context, executemany):
        if ownership_active:
            assert not executemany
            assert context.compiled is not None
            statements.append((statement, tuple(parameters), context.compiled.statement))

    monkeypatch.setattr(activity, "_owned_share_ids", ownership)
    event.listen(app.state.engine, "before_cursor_execute", observe)
    try:
        actual = rows(client)
    finally:
        event.remove(app.state.engine, "before_cursor_execute", observe)
    assert [row["intakeId"] for row in actual] == [identifiers[-1]], (
        "T2(m): sole unowned survivor missing"
    )
    assert actual[0]["checkPass"] == 2
    assert statements
    coverage = {"intake": set(), "grpc_intake": set()}
    evidence = []
    for statement, parameters, query in statements:
        candidates = set(parameters) & set(identifiers)
        assert len(parameters) <= 500
        assert statement.lstrip().upper().startswith("SELECT")
        assert isinstance(query, Select)
        sources = query.get_final_froms()
        assert len(sources) == 1
        assert isinstance(sources[0], Subquery)
        owners = sources[0]
        assert isinstance(owners.element, CompoundSelect)
        assert owners.element.keyword.value == "UNION ALL"
        arms = owners.element.selects
        assert len(arms) == 2
        # Compare complete qualified names: intake is a suffix of grpc_intake.
        assert [tuple(str(column) for column in arm.selected_columns) for arm in arms] == [
            ("intake.intake_id",),
            ("grpc_intake.intake_id",),
        ]
        predicates = [
            node
            for node in visitors.iterate(query)
            if getattr(node, "operator", None) is operators.in_op
        ]
        assert len(predicates) == 1, "T2(m): ownership must have exactly one IN predicate"
        assert tuple(query._where_criteria) == (predicates[0],), (
            "T2(m): ownership IN must be the single outer predicate over both owner tables"
        )
        assert all(not arm._where_criteria for arm in arms)
        assert predicates[0].left.compare(owners.c.intake_id)
        assert len(query.selected_columns) == 1
        assert next(iter(query.selected_columns)).compare(owners.c.intake_id)
        # Only the validated outer predicate checks every bound id in both arms.
        for table in coverage:
            coverage[table].update(candidates)
        evidence.append(
            {
                "sql": statement,
                "distinct_candidates": len(candidates),
                "bind_positions": len(parameters),
            }
        )
    assert coverage["intake"] == set(identifiers)
    assert coverage["grpc_intake"] == set(identifiers)
    evidence_path = tmp_path / "t2m.json"
    evidence_path.write_text(
        json.dumps(
            {
                "executions": evidence,
                "coverage": {key: len(value) for key, value in coverage.items()},
                "unowned": identifiers[-1],
            }
        ),
        encoding="utf-8",
    )
    print(f"T2(m) evidence: {evidence_path}")


@pytest.mark.parametrize(
    "race",
    [
        "commit-after-sidecar",
        "marker-after-query",
        "remove-after-bag",
        "replace-before-open",
        "remove-at-7a",
        "commit-before-sidecar",
    ],
)
def test_t3_disk_races(world, monkeypatch, race):
    _, client, root, engine = world
    child = plant(root)
    assert rows(client) == [expected()], "T3: initial qualifying row missing"
    fired = []
    if race in {"commit-after-sidecar", "replace-before-open", "commit-before-sidecar"}:
        real = activity.read_verification_progress

        def progress(path):
            if path == child and not fired:
                if race == "replace-before-open":
                    (path / ".verification-progress.json").write_text("{broken", encoding="utf-8")
                elif race == "commit-before-sidecar":
                    owner(engine)
                result = real(path)
                if race == "commit-after-sidecar":
                    owner(engine)
                fired.append(True)
                return result
            return real(path)

        monkeypatch.setattr(activity, "read_verification_progress", progress)
    elif race == "remove-after-bag":
        real = activity.read_bag_info

        def bag(path):
            result = real(path)
            if Path(path).parent == child and not fired:
                shutil.rmtree(child)
                fired.append(True)
            return result

        monkeypatch.setattr(activity, "read_bag_info", bag)
    elif race == "marker-after-query":
        real = activity._owned_share_ids

        def owned(*args, **kwargs):
            result = real(*args, **kwargs)
            assert result == set()
            (child / TERMINAL_MARKERS[0]).write_text("{}", encoding="utf-8")
            fired.append(True)
            return result

        monkeypatch.setattr(activity, "_owned_share_ids", owned)
    else:
        real = Path.stat
        rounds = []

        def marker(path, *args, **kwargs):
            if path == child / TERMINAL_MARKERS[0]:
                rounds.append(True)
                if len(rounds) == 2:
                    shutil.rmtree(child)
                    fired.append(True)
            return real(path, *args, **kwargs)

        monkeypatch.setattr(Path, "stat", marker)
    actual = rows(client)
    assert fired == [True]
    assert actual == []


@pytest.mark.parametrize(
    "kind", ["live-owner", "live-marker", "failed-marker", "listing-error-owner"]
)
def test_t3_memory_exclusions(world, monkeypatch, kind):
    app, client, root, engine = world
    memory(
        app,
        None if kind == "failed-marker" else ID,
        failures=(ID,) if kind == "failed-marker" else (),
    )
    initial = rows(client)
    assert len(initial) == 1, "T3: initial memory row missing"
    assert initial[0]["intakeId"] == ID
    fired = []
    if kind in {"live-owner", "listing-error-owner"}:
        owner(engine)
    else:
        child = root / ID
        child.mkdir()
        (child / TERMINAL_MARKERS[0]).write_text("{}", encoding="utf-8")
    if kind == "listing-error-owner":
        real = Path.iterdir

        def listing(path):
            if path == root:
                fired.append(True)
                raise OSError("listing failed")
            return real(path)

        monkeypatch.setattr(Path, "iterdir", listing)
    assert rows(client) == []
    if kind == "listing-error-owner":
        assert fired == [True]


def test_t3k_open_running_handle_replaced_with_completed(world, monkeypatch):
    _, client, root, _ = world
    child = plant(root)
    assert rows(client) == [expected()], "T3(k): initial row missing"
    real_open = Path.open
    fired = []

    def opened(path, *args, **kwargs):
        handle = real_open(path, *args, **kwargs)
        if (
            path == child / ".verification-progress.json"
            and not fired
            and "r" in (args[0] if args else kwargs.get("mode", "r"))
        ):
            fired.append(True)
            write_verification_progress(child, state="completed", bytes_verified=14, bytes_total=14)
        return handle

    monkeypatch.setattr(Path, "open", opened)
    race_rows = rows(client)
    assert race_rows in ([], [expected()])
    assert fired == [True]
    assert rows(client) == []


def test_t3m_listing_error_preserves_symlink_memory_but_suppresses_marked_real_id(
    world, monkeypatch
):
    app, client, root, _ = world
    failed_id = "failed-memory"
    memory(app, ID, failures=(failed_id,))
    initial = rows(client)
    assert {row["intakeId"] for row in initial} == {ID, failed_id}, (
        "T3(m): initial memory rows missing"
    )
    target = root.parent / "outside-marked"
    target.mkdir()
    (target / TERMINAL_MARKERS[0]).write_text("{}", encoding="utf-8")
    (root / ID).symlink_to(target, target_is_directory=True)
    (root / failed_id).mkdir()
    (root / failed_id / TERMINAL_MARKERS[0]).write_text("{}", encoding="utf-8")
    real, fired = Path.iterdir, []

    def listing(path):
        if path == root:
            fired.append(True)
            raise OSError("listing failed")
        return real(path)

    monkeypatch.setattr(Path, "iterdir", listing)
    assert rows(client) == [initial[0]]
    assert fired == [True]


def files_snapshot(root):
    result = {}
    for path in [root, *root.rglob("*")]:
        found = path.lstat()
        result[path.relative_to(root).as_posix()] = (
            found.st_mtime_ns,
            (found.st_size, path.read_bytes()) if stat.S_ISREG(found.st_mode) else None,
        )
    return result


def table_counts(engine):
    with engine.connect() as conn:
        return {
            name: conn.scalar(select(func.count()).select_from(table))
            for name, table in Base.metadata.tables.items()
        }


def readonly_get(world):
    _, client, root, engine = world
    plant(root)
    before_counts, before_files = table_counts(engine), files_snapshot(root)
    actual = feed(client)
    after_files, after_counts = files_snapshot(root), table_counts(engine)
    assert after_files == before_files
    assert after_counts == before_counts
    return actual, {
        "files_equal": after_files == before_files,
        "counts_equal": after_counts == before_counts,
        "root_included": "." in before_files,
    }


def test_t4_positive_pass2_get_is_read_only(world, tmp_path):
    actual, evidence = readonly_get(world)
    assert actual["intakes"] == [expected()], "T4: positive pass-2 row missing"
    evidence_path = tmp_path / "t4.json"
    evidence_path.write_text(
        json.dumps({"row": actual["intakes"][0], **evidence}), encoding="utf-8"
    )
    print(f"T4 evidence: {evidence_path}")


def test_pass2_get_preserves_catalogue_counts_and_share_files(world):
    readonly_get(world)


def progress_spy(monkeypatch):
    real, calls = activity._receive_progress_payload, []

    def progress(row, *args):
        calls.append(row.intake_id)
        return real(row, *args)

    monkeypatch.setattr(activity, "_receive_progress_payload", progress)
    return calls


@pytest.mark.parametrize("kind", ["same-id", "displace-grpc", "shared-and-grpc", "saturation"])
def test_t5_share_winners_and_progress_after_cap(world, monkeypatch, kind):
    app, client, root, engine = world
    monkeypatch.setattr(activity, "MAX_ACTIVITY_ROWS", 2)
    calls = progress_spy(monkeypatch)
    memory(app, ID)
    if kind in {"same-id", "shared-and-grpc"}:
        plant(root)
    if kind in {"displace-grpc", "saturation"}:
        plant(root, "A")
    if kind == "saturation":
        plant(root, "B")
    if kind in {"displace-grpc", "shared-and-grpc"}:
        grpc(engine, root, "grpc-B")
    actual = rows(client)
    assert actual, "T5: live-id winner missing"
    assert actual[0]["intakeId"] == ID, "T5: live-id winner missing"
    assert actual[0]["checkPass"] == (2 if kind in {"same-id", "shared-and-grpc"} else 1)
    if kind == "same-id":
        assert len(actual) == 1
    else:
        assert len(actual) == 2
        assert actual[1]["intakeId"] == ("grpc-B" if kind == "shared-and-grpc" else "A")
    assert calls == (["grpc-B"] if kind == "shared-and-grpc" else [])


@pytest.mark.parametrize("reserve", ["live", "failed"])
def test_t5d_pass2_winner_gets_memory_reservation(world, monkeypatch, reserve):
    app, client, root, _ = world
    for identifier in ("A", "B", "Z"):
        plant(root, identifier)
    memory(app, "Z" if reserve == "live" else None, failures=("Z",) if reserve == "failed" else ())
    monkeypatch.setattr(activity, "MAX_ACTIVITY_ROWS", 2)
    actual = rows(client)
    assert [row["intakeId"] for row in actual] == ["Z", "A"]
    assert all(row["checkPass"] == 2 for row in actual)


def seed_grpc_cap(world, monkeypatch):
    app, _, root, engine = world
    monkeypatch.setattr(activity, "MAX_ACTIVITY_ROWS", 2)
    for index, identifier in enumerate(("A", "B", "Z")):
        _insert_intake(
            engine,
            root,
            intake_id=identifier,
            created_at=NOW - dt.timedelta(minutes=index),
            device_id=f"device-{identifier}",
            card_id=f"card-{identifier}",
        )
        app.state.grpc_progress_registry.start(identifier, planned_bytes_total=14)
        app.state.grpc_progress_registry.update_file(
            identifier, relpath="file", bytes_received=4, bytes_total=14
        )


def test_t5e_grpc_resolves_retained_failure_before_cap(world, monkeypatch):
    app, client, _, _ = world
    seed_grpc_cap(world, monkeypatch)
    memory(app, None, failures=("Z",))
    calls = progress_spy(monkeypatch)
    actual = rows(client)
    assert [row["intakeId"] for row in actual] == ["Z", "A"]
    z = actual[0]
    assert z["deviceId"] == "device-Z"
    assert z["sourceLabel"] == "card-Z"
    assert z["status"] == "streaming"
    assert z["journeyStage"] == "copying_in"
    assert z["progress"] == {
        "bytesReceived": 4,
        "bytesTotal": 14,
        "verificationBytesVerified": None,
        "verificationBytesTotal": None,
    }
    assert z["checkPass"] is None
    assert z["attention"] is None
    assert calls == ["Z", "A"]


def test_t5_summary_unchanged_independently(world, monkeypatch):
    app, client, root, _ = world
    seed_grpc_cap(world, monkeypatch)
    before = feed(client)["summary"]
    memory(app, ID, failures=("Z",))
    plant(root)
    assert feed(client)["summary"] == before
