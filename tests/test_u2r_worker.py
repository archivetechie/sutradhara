"""HTTP-admitted restores executed by the real worker, including durable failure."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event

import pytest
from sqlalchemy import event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from sutradhara.backend.port import BackendNotFoundError
from sutradhara.catalog.models import IngestItem, Intake
from sutradhara.catalog.session import session_scope
from sutradhara.jobs.config import RetryPolicy, WorkerConfig
from sutradhara.jobs.engine import apply_retry_policy
from sutradhara.jobs.models import Job, JobStatus
from sutradhara.jobs.registry import HandlerNotRegistered
from sutradhara.jobs.worker import JobWorker
from sutradhara.share_restore import MISSING, STOPPED
from sutradhara.share_restore_models import ShareRestoreRequest
from tests.api.test_u2r_restore import post
from tests.api.test_u2r_restore import setup as api_setup


@pytest.fixture(name="setup")
def worker_setup(tmp_path, monkeypatch):
    yield from api_setup.__wrapped__(tmp_path, monkeypatch)


def admitted(client, selections=None):
    response = post(client, selections or [{"kind": "delivery", "intake_id": "delivery"}])
    assert response.status_code == 201, response.text
    return response.json()


def progress(client, request):
    response = client.get("/api/ui/backup-restores/" + request["request_id"])
    assert response.status_code == 200, response.text
    return response.json()


def pair(engine, request):
    with session_scope(engine) as session:
        return session.get(Job, request["job_id"]).status, session.get(
            ShareRestoreRequest, request["request_id"]
        ).state


def test_capacity_order_blocked_reader_progress_and_restore_again(setup, monkeypatch):
    client, engine, _, backend, root = setup
    monkeypatch.setattr("sutradhara.jobs.handlers.restore_share._today", lambda: "2026-12-05")
    first = admitted(client)
    entered, release = Event(), Event()
    original = backend.open_materialized_range_chunks
    observations = []

    @contextmanager
    def blocked(*args, **kwargs):
        observations.append(progress(client, first))
        if len(observations) == 1:
            entered.set()
            assert release.wait(20)
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", blocked)
    worker = JobWorker(engine)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(worker.drain)
        try:
            assert entered.wait(20)
            live = progress(client, first)
            assert live["state"] == "running"
            assert live["files_done"] == 0
            assert live["current_file"] == "A/one.mov"
            assert live["output_folders"] == [
                {
                    "intake_id": "delivery",
                    "relative": "team/restored/2026-12-05 Straße Shoot",
                    "windows": r"\\host\share\team\restored\2026-12-05 Straße Shoot",
                }
            ]
            second = admitted(client, [{"kind": "file", "item_id": 1}])
            assert progress(client, second)["state"] == "queued"
            assert progress(client, second)["queue_position"] == 1
        finally:
            release.set()
        outcomes = future.result(timeout=30)
    assert [outcome.job_id for outcome in outcomes] == [first["job_id"], second["job_id"]]
    assert all(outcome.result.ok for outcome in outcomes), outcomes
    assert [observation["files_done"] for observation in observations[:3]] == [0, 1, 2]
    assert pair(engine, first) == (JobStatus.SUCCEEDED, "done")
    assert pair(engine, second) == (JobStatus.SUCCEEDED, "done")
    assert (
        root / "2026-12-05 Straße Shoot" / "A/one.mov"
    ).read_bytes() == b"original bytes from tape"
    assert (root / "2026-12-05 Straße Shoot (2)" / "A/one.mov").exists()
    finished = progress(client, first)
    assert finished["files_done"] == finished["files_total"] == 3
    assert finished["bytes_done"] == finished["bytes_total"] == 72
    assert finished["current_file"] is None
    third = admitted(client, finished["selections"])
    assert third["request_id"] != first["request_id"]
    assert all(outcome.result.ok for outcome in JobWorker(engine).drain())
    assert " (3)" in progress(client, third)["output_folders"][0]["relative"]


def test_first_failure_preserves_completed_file_and_stops(setup, monkeypatch):
    client, engine, _, backend, root = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def fail_second(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise BackendNotFoundError("missing transport object")
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", fail_second)
    JobWorker(engine).drain()
    state = progress(client, request)
    assert state["files_done"] == 1
    assert state["bytes_done"] == 24
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert state["error"] == MISSING
    folder = root.parent.parent / state["output_folders"][0]["relative"]
    assert (folder / "A/one.mov").read_bytes() == b"original bytes from tape"
    assert not (folder / "AB/two.mov").exists()
    assert len(calls) == 2
    assert JobWorker(engine).drain() == []
    with session_scope(engine) as session:
        apply_retry_policy(
            session,
            session.get(Job, request["job_id"]),
            config=WorkerConfig(retry=RetryPolicy(max_attempts=100)),
        )
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


@pytest.mark.parametrize("requested_stop", [False, True])
def test_restart_after_one_file_fails_pair_without_second_read(setup, monkeypatch, requested_stop):
    client, engine, _, backend, _ = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def interrupted(*args, **kwargs):
        calls.append(1)
        if len(calls) == 2:
            raise SystemExit("simulated lost worker")
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", interrupted)
    with pytest.raises(SystemExit, match="simulated lost worker"):
        JobWorker(engine).drain()
    before = progress(client, request)
    assert before["files_done"] == 1
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    fresh = JobWorker(engine, previous_worker_stop_requested=requested_stop)
    fresh.recover_orphans()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert fresh.drain() == []
    assert len(calls) == 2
    after = progress(client, request)
    assert after["files_done"] == 1
    assert after["bytes_done"] == 24
    assert after["output_folders"] == before["output_folders"]
    assert after["error"] == STOPPED


def test_terminal_transaction_rollback_keeps_pair_together(setup):
    client, engine, _, _, _ = setup
    request = admitted(client, [{"kind": "file", "item_id": 1}])
    snapshots = []

    def fail_terminal(session):
        if any(
            isinstance(row, Job) and row.status == JobStatus.SUCCEEDED
            for row in session.identity_map.values()
        ):
            snapshots.append(pair(engine, request))
            raise RuntimeError("terminal rollback probe")

    event.listen(Session, "before_commit", fail_terminal)
    try:
        with pytest.raises(RuntimeError, match="terminal rollback probe"):
            JobWorker(engine).drain()
    finally:
        event.remove(Session, "before_commit", fail_terminal)
    assert snapshots == [(JobStatus.RUNNING, "running")]
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    assert progress(client, request)["files_done"] == 1
    JobWorker(engine).recover_orphans()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


@pytest.mark.parametrize("fault", ["binding", "missing-handler", "never-fit", "frozen"])
def test_prehandler_or_admission_failure_projects_only_bound_request(setup, monkeypatch, fault):
    client, engine, _, backend, _ = setup
    first = admitted(client, [{"kind": "file", "item_id": 1}])
    other = admitted(client, [{"kind": "file", "item_id": 2}])
    with session_scope(engine) as session:
        second_job = session.get(Job, other["job_id"])
        second_job.not_before = second_job.not_before.replace(year=2099)
        if fault == "binding":
            session.get(Job, first["job_id"]).params = {"request_id": other["request_id"]}
        if fault == "frozen":
            session.get(IngestItem, 1).size_bytes += 1
    if fault == "missing-handler":

        def absent(kind):
            raise HandlerNotRegistered(kind)

        monkeypatch.setattr("sutradhara.jobs.engine.get_handler", absent)
    monkeypatch.setattr(backend, "read_range", lambda *a: pytest.fail("must not read"))
    config = WorkerConfig.defaults()
    if fault == "never-fit":
        config = config.with_pool_overrides({"restore_share": 0})
    JobWorker(engine, config=config).drain()
    assert pair(engine, first) == (JobStatus.FAILED, "failed")
    assert pair(engine, other) == (JobStatus.PENDING, "queued")
    assert progress(client, first)["error"] == STOPPED


def test_sqlite_lock_failure_does_not_replay_publication(setup, monkeypatch):
    client, engine, _, backend, _ = setup
    request = admitted(client)
    original = backend.open_materialized_range_chunks
    calls = []

    @contextmanager
    def locked(*args, **kwargs):
        calls.append(1)
        if len(calls) >= 2:
            raise OperationalError("test", {}, Exception("database is locked"))
        with original(*args, **kwargs) as chunks:
            yield chunks

    monkeypatch.setattr(backend, "open_materialized_range_chunks", locked)
    JobWorker(engine).drain()
    assert len(calls) == 2
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert progress(client, request)["files_done"] == 1


def test_equal_labels_and_invalid_label_fallback_get_distinct_folders(setup, monkeypatch):
    client, engine, digest, _, _ = setup
    monkeypatch.setattr("sutradhara.jobs.handlers.restore_share._today", lambda: "2026-12-05")
    with session_scope(engine) as session:
        for intake_id, label in (("same", "Straße Shoot"), ("fallback", "../unsafe")):
            session.add(
                Intake(
                    intake_id=intake_id,
                    label=label,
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
                    as_received_path=".hidden/file",
                    virtual_path=".hidden/file",
                    size_bytes=24,
                )
            )
    request = admitted(
        client,
        [
            {"kind": "file", "item_id": 1},
            {"kind": "delivery", "intake_id": "same"},
            {"kind": "delivery", "intake_id": "fallback"},
        ],
    )
    outcomes = JobWorker(engine).drain()
    assert all(outcome.result.ok for outcome in outcomes), outcomes
    assert [row["relative"] for row in progress(client, request)["output_folders"]] == [
        "team/restored/2026-12-05 Straße Shoot",
        "team/restored/2026-12-05 Straße Shoot (2)",
        "team/restored/2026-12-05 fallback",
    ]


def test_capacity_above_one_refused():
    with pytest.raises(ValueError, match="restore_share"):
        WorkerConfig.defaults().with_pool_overrides({"restore_share": 2})


def test_terminal_lock_exhaustion_defers_failure_without_handler_replay(setup, monkeypatch):
    import sutradhara.jobs.engine as job_engine
    import sutradhara.jobs.worker as job_worker

    client, engine, _, _, _ = setup
    request = admitted(client, [{"kind": "file", "item_id": 1}])
    handler = job_engine.get_handler("restore-share")
    calls = []

    def counted(ctx):
        calls.append(ctx.job.id)
        return handler(ctx)

    monkeypatch.setattr(job_engine, "get_handler", lambda kind: counted)
    injected = []

    def fail_terminal(session):
        if not injected and any(
            isinstance(row, Job) and row.status == JobStatus.SUCCEEDED
            for row in session.identity_map.values()
        ):
            injected.append(True)
            raise OperationalError("test", {}, Exception("database is locked"))

    persist = job_worker._persist_lock_failure
    monkeypatch.setattr(job_worker, "_persist_lock_failure", lambda *a: False)
    event.listen(Session, "before_commit", fail_terminal)
    worker = JobWorker(engine)
    try:
        outcomes = worker.drain()
    finally:
        event.remove(Session, "before_commit", fail_terminal)
    assert injected == [True]
    assert calls == [request["job_id"]]
    assert outcomes[0].failure_record_pending
    assert pair(engine, request) == (JobStatus.RUNNING, "running")
    monkeypatch.setattr(job_worker, "_persist_lock_failure", persist)
    assert worker.drain() == []
    assert pair(engine, request) == (JobStatus.FAILED, "failed")
    assert progress(client, request)["files_done"] == 1


def test_config_failure_is_public_and_terminal_request_never_executes(setup, monkeypatch):
    client, engine, _, backend, _ = setup
    request = admitted(client, [{"kind": "file", "item_id": 1}])
    monkeypatch.delenv("SUTRA_RESTORE_STAGING_ROOT")
    JobWorker(engine).drain()
    assert progress(client, request)["error"] == STOPPED
    with session_scope(engine) as session:
        session.get(Job, request["job_id"]).status = JobStatus.PENDING
    monkeypatch.setattr(backend, "read_range", lambda *a: pytest.fail("terminal request read tape"))
    JobWorker(engine).drain()
    assert pair(engine, request) == (JobStatus.FAILED, "failed")


def test_folder_scope_preserves_case_and_rejects_windows_absolute_paths(setup):
    client, engine, digest, _, _ = setup
    with session_scope(engine) as session:
        session.add(
            IngestItem(
                intake_id="delivery",
                logical_asset_hash=digest,
                artifactclass="s-masters",
                as_received_path="a/other.mov",
                virtual_path="a/other.mov",
                size_bytes=24,
            )
        )
    request = admitted(client, [{"kind": "folder", "intake_id": "delivery", "path": "A"}])
    assert progress(client, request)["files_total"] == 2
    invalid = post(client, [{"kind": "folder", "intake_id": "delivery", "path": "C:/outside"}])
    assert invalid.status_code == 400
